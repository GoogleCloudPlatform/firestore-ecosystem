// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package collector

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/inspector"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/mongoclient"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

const (
	maxIndexStatsRPCs          = 1000
	indexStatsMaxConcurrency   = 4
	maxTotalDocSamplesBudget   = 40000
	minScaledDocSamplesPerColl = 20
	metadataRPCTimeout         = 15 * time.Second
	maxListCollectionsBatches  = 1000
)

func boolPtr(v bool) *bool { return &v }

func discoverDatabases(ctx context.Context, client mongoclient.Client, include, exclude []string) ([]string, error) {
	if len(include) > 0 {
		return include, nil
	}
	dctx, cancel := context.WithTimeout(ctx, metadataRPCTimeout)
	defer cancel()
	all, err := client.ListDatabaseNames(dctx)
	if err != nil {
		return nil, err
	}
	skip := map[string]bool{"admin": true, "local": true, "config": true}
	for _, ex := range exclude {
		skip[ex] = true
	}
	var out []string
	for _, name := range all {
		if !skip[name] {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	return out, nil
}

type collStorageStats struct {
	Count       int64
	Size        int64
	StorageSize int64
	AvgObjSize  float64
	Capped      bool
	IndexSizes  map[string]int64
	ShardStats  map[string]schema.ShardCollectionShare
}

// fetchCollectionStats prefers the non-deprecated $collStats aggregation stage (MongoDB 3.4-9.0+,
// summing across shards on sharded clusters) and falls back to the legacy collStats command
// (MongoDB 2.6-3.2) before degrading to EstimatedDocumentCount.
func fetchCollectionStats(ctx context.Context, client mongoclient.Client, dbName, collName string) (collStorageStats, error) {
	out := collStorageStats{IndexSizes: make(map[string]int64)}

	// 1. Preferred: $collStats aggregation stage (3.4 through 9.0+; non-deprecated).
	pipe := [][]mongoclient.KV{
		{{Key: "$collStats", Value: []mongoclient.KV{
			{Key: "storageStats", Value: []mongoclient.KV{{Key: "scale", Value: 1}}},
		}}},
	}
	sctx, cancel := context.WithTimeout(ctx, metadataRPCTimeout)
	docs, err := client.AggregateRaw(sctx, dbName, collName, pipe)
	cancel()
	if err == nil && len(docs) > 0 {
		var valid int
		var lastAvg float64
		for _, raw := range docs {
			var doc struct {
				Shard        string `bson:"shard"`
				StorageStats *struct {
					Count       int64            `bson:"count,truncate"`
					Size        int64            `bson:"size,truncate"`
					StorageSize int64            `bson:"storageSize,truncate"`
					AvgObjSize  float64          `bson:"avgObjSize"`
					Capped      bool             `bson:"capped"`
					IndexSizes  map[string]int64 `bson:"indexSizes"`
				} `bson:"storageStats"`
			}
			if bson.Unmarshal(raw, &doc) == nil && doc.StorageStats != nil {
				valid++
				out.Count += doc.StorageStats.Count
				out.Size += doc.StorageStats.Size
				out.StorageSize += doc.StorageStats.StorageSize
				out.Capped = out.Capped || doc.StorageStats.Capped
				lastAvg = doc.StorageStats.AvgObjSize
				for k, v := range doc.StorageStats.IndexSizes {
					out.IndexSizes[k] += v
				}
				if doc.Shard != "" {
					if out.ShardStats == nil {
						out.ShardStats = make(map[string]schema.ShardCollectionShare)
					}
					sh := out.ShardStats[doc.Shard]
					sh.DocumentCount += doc.StorageStats.Count
					sh.LogicalBSONBytes += doc.StorageStats.Size
					out.ShardStats[doc.Shard] = sh
				}
			}
		}
		if valid > 0 {
			if out.Count > 0 && out.Size > 0 {
				out.AvgObjSize = float64(out.Size) / float64(out.Count)
			} else {
				out.AvgObjSize = lastAvg
			}
			return out, nil
		}
	}

	// 2. Fallback: legacy collStats command (MongoDB 2.6-3.2 or restricted $collStats).
	lctx, lcancel := context.WithTimeout(ctx, metadataRPCTimeout)
	raw, err := client.RunCommandRaw(lctx, dbName, []mongoclient.KV{
		{Key: "collStats", Value: collName},
		{Key: "scale", Value: 1},
	})
	lcancel()
	if err != nil {
		return out, err
	}
	var legacy struct {
		Count       int64            `bson:"count,truncate"`
		Size        int64            `bson:"size,truncate"`
		StorageSize int64            `bson:"storageSize,truncate"`
		AvgObjSize  float64          `bson:"avgObjSize"`
		Capped      bool             `bson:"capped"`
		IndexSizes  map[string]int64 `bson:"indexSizes"`
	}
	if err := bson.Unmarshal(raw, &legacy); err != nil {
		return out, err
	}
	out.Count = legacy.Count
	out.Size = legacy.Size
	out.StorageSize = legacy.StorageSize
	out.AvgObjSize = legacy.AvgObjSize
	out.Capped = legacy.Capped
	if legacy.IndexSizes != nil {
		out.IndexSizes = legacy.IndexSizes
	}
	return out, nil
}

// CollectionMeta describes a MongoDB collection's name, type ("collection", "view", "timeseries"),
// and whether changeStreamPreAndPostImages is enabled on the collection.
type CollectionMeta struct {
	Name                string
	Type                string
	HasPreAndPostImages bool
	HasValidator        bool
	HasCollation        bool
	IsClustered         bool
}

type listCollectionEntry struct {
	Name    string `bson:"name"`
	Type    string `bson:"type"`
	Options struct {
		ChangeStreamPreAndPostImages struct {
			Enabled bool `bson:"enabled"`
		} `bson:"changeStreamPreAndPostImages"`
		Validator bson.Raw `bson:"validator"`
		Collation *struct {
			Locale string `bson:"locale"`
		} `bson:"collation"`
		ClusteredIndex bson.Raw `bson:"clusteredIndex"`
	} `bson:"options"`
}

func hasNonEmptyBSONDoc(raw bson.Raw) bool {
	if len(raw) == 0 {
		return false
	}
	elems, err := raw.Elements()
	return err == nil && len(elems) > 0
}

func isReservedDunderCollectionName(name string) bool {
	return len(name) >= 4 && strings.HasPrefix(name, "__") && strings.HasSuffix(name, "__")
}

func isGridFSCollectionName(name string) bool {
	return strings.HasSuffix(name, ".files") || strings.HasSuffix(name, ".chunks")
}

func decodeCollectionMeta(item listCollectionEntry) (CollectionMeta, bool) {
	if item.Name == "" {
		return CollectionMeta{}, false
	}
	ct := strings.ToLower(strings.TrimSpace(item.Type))
	if ct == "" {
		ct = "collection"
	}
	hasCollation := item.Options.Collation != nil &&
		item.Options.Collation.Locale != "" &&
		!strings.EqualFold(item.Options.Collation.Locale, "simple")
	return CollectionMeta{
		Name:                item.Name,
		Type:                ct,
		HasPreAndPostImages: item.Options.ChangeStreamPreAndPostImages.Enabled,
		HasValidator:        hasNonEmptyBSONDoc(item.Options.Validator),
		HasCollation:        hasCollation,
		IsClustered:         hasNonEmptyBSONDoc(item.Options.ClusteredIndex),
	}, true
}

func killCursorBestEffort(ctx context.Context, client mongoclient.Client, dbName, collName string, cursorID int64) {
	if client == nil || cursorID == 0 {
		return
	}
	kctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	_, _ = client.RunCommandRaw(kctx, dbName, []mongoclient.KV{
		{Key: "killCursors", Value: collName},
		{Key: "cursors", Value: []any{cursorID}},
	})
}

func listCollectionsInfoWithFallback(ctx context.Context, client mongoclient.Client, dbName string) ([]CollectionMeta, bool, string, error) {
	// 1. Preferred: server-pinned native driver cursor (avoids pooled getMore routing mismatches).
	if cl, ok := client.(mongoclient.CollectionLister); ok {
		lctx, cancel := context.WithTimeout(ctx, metadataRPCTimeout)
		rawDocs, err := cl.ListCollectionsRaw(lctx, dbName)
		cancel()
		if err == nil {
			metas := make([]CollectionMeta, 0, len(rawDocs))
			for _, rawDoc := range rawDocs {
				var item listCollectionEntry
				if bson.Unmarshal(rawDoc, &item) != nil {
					continue
				}
				if cm, valid := decodeCollectionMeta(item); valid {
					metas = append(metas, cm)
				}
			}
			sort.Slice(metas, func(i, j int) bool { return metas[i].Name < metas[j].Name })
			return metas, false, "", nil
		}
	}

	// 2. Command fallback for clients without CollectionLister (for example, test doubles or restricted drivers).
	lctx, cancel := context.WithTimeout(ctx, metadataRPCTimeout)
	raw, err := client.RunCommandRaw(lctx, dbName, []mongoclient.KV{{Key: "listCollections", Value: 1}})
	cancel()
	if err == nil && len(raw) > 0 {
		var resp struct {
			Cursor struct {
				ID         int64                 `bson:"id"`
				FirstBatch []listCollectionEntry `bson:"firstBatch"`
			} `bson:"cursor"`
		}
		if bson.Unmarshal(raw, &resp) == nil && resp.Cursor.FirstBatch != nil {
			metas := make([]CollectionMeta, 0, len(resp.Cursor.FirstBatch))
			appendBatch := func(items []listCollectionEntry) {
				for _, item := range items {
					if cm, valid := decodeCollectionMeta(item); valid {
						metas = append(metas, cm)
					}
				}
			}
			appendBatch(resp.Cursor.FirstBatch)
			cursorID := resp.Cursor.ID
			var paginationWarn string
			for batches := 0; cursorID != 0; batches++ {
				if batches >= maxListCollectionsBatches {
					killCursorBestEffort(ctx, client, dbName, "$cmd.listCollections", cursorID)
					paginationWarn = fmt.Sprintf("listCollections exceeded %d getMore batches; collection inventory may be truncated.", maxListCollectionsBatches)
					break
				}
				gctx, gcancel := context.WithTimeout(ctx, metadataRPCTimeout)
				moreRaw, merr := client.RunCommandRaw(gctx, dbName, []mongoclient.KV{
					{Key: "getMore", Value: cursorID},
					{Key: "collection", Value: "$cmd.listCollections"},
				})
				gcancel()
				if merr != nil {
					killCursorBestEffort(ctx, client, dbName, "$cmd.listCollections", cursorID)
					paginationWarn = fmt.Sprintf("listCollections getMore failed (collection inventory may be incomplete): %v", merr)
					break
				}
				var moreResp struct {
					Cursor struct {
						ID        int64                 `bson:"id"`
						NextBatch []listCollectionEntry `bson:"nextBatch"`
					} `bson:"cursor"`
				}
				if uerr := bson.Unmarshal(moreRaw, &moreResp); uerr != nil {
					killCursorBestEffort(ctx, client, dbName, "$cmd.listCollections", cursorID)
					paginationWarn = fmt.Sprintf("listCollections getMore decode failed (collection inventory may be incomplete): %v", uerr)
					break
				}
				appendBatch(moreResp.Cursor.NextBatch)
				cursorID = moreResp.Cursor.ID
			}
			sort.Slice(metas, func(i, j int) bool { return metas[i].Name < metas[j].Name })
			return metas, false, paginationWarn, nil
		}
	}

	nctx, ncancel := context.WithTimeout(ctx, metadataRPCTimeout)
	names, lerr := client.ListCollectionNames(nctx, dbName)
	ncancel()
	if lerr != nil {
		return nil, false, "", lerr
	}
	sort.Strings(names)
	metas := make([]CollectionMeta, 0, len(names))
	for _, n := range names {
		metas = append(metas, CollectionMeta{Name: n, Type: "collection"})
	}
	return metas, true, "", nil
}

func scaleSampleLimit(requested, totalNonViewColls int) (int, string) {
	if requested <= 0 || totalNonViewColls <= 0 || totalNonViewColls*requested <= maxTotalDocSamplesBudget {
		return requested, ""
	}
	scaled := maxTotalDocSamplesBudget / totalNonViewColls
	minFloor := minScaledDocSamplesPerColl
	if requested < minFloor {
		minFloor = requested
	}
	if scaled < minFloor {
		scaled = minFloor
	}
	if scaled >= requested {
		return requested, ""
	}
	warn := fmt.Sprintf("Scaled per-collection $sample limit from %d to %d across %d collections to keep capture size within the %d total document sample budget.", requested, scaled, totalNonViewColls, maxTotalDocSamplesBudget)
	return scaled, warn
}

func sampleCollectionDocuments(ctx context.Context, client mongoclient.Client, dbName, collName, redNS string, effectiveSampleDocs int, statsKnown bool, opts Options, prof *schema.CollectionCapture, indexRawFields [][]string) []string {
	var warnings []string
	if effectiveSampleDocs <= 0 || (statsKnown && prof.DocumentCount <= 0) {
		return warnings
	}
	sampleCtx, cancel := context.WithTimeout(ctx, opts.MaxSampleTime)
	sampleDocs, sampleErr := client.AggregateRaw(sampleCtx, dbName, collName, [][]mongoclient.KV{
		{{Key: "$sample", Value: []mongoclient.KV{{Key: "size", Value: effectiveSampleDocs}}}},
	})
	cancel()
	if sampleErr != nil || (len(sampleDocs) == 0 && (!statsKnown || prof.DocumentCount > 0)) {
		// Fallback for MongoDB 2.6/3.0 (no $sample stage), MongoDB 4.4 empty $sample
		// on freshly populated collections, or timed-out/restricted $sample:
		// use a fresh bounded context so a $sample timeout does not immediately expire FindRaw.
		fbCtx, fbCancel := context.WithTimeout(ctx, opts.MaxSampleTime)
		if fallbackDocs, ferr := client.FindRaw(fbCtx, dbName, collName, "", false, int64(effectiveSampleDocs)); ferr == nil && len(fallbackDocs) > 0 {
			sampleDocs = fallbackDocs
			sampleErr = nil
			warnings = append(warnings, fmt.Sprintf("$sample unavailable or returned 0 docs on %s (fell back to bounded sequential Find of %d docs)", redNS, len(fallbackDocs)))
		}
		fbCancel()
	}
	if sampleErr != nil {
		return append(warnings, fmt.Sprintf("$sample skipped/timed out on %s: %v", redNS, sampleErr))
	}

	for _, rawDoc := range sampleDocs {
		docRaw := bson.Raw(rawDoc)
		rep := inspector.InspectRawDocumentWithOptions(docRaw, inspector.InspectOptions{
			CheckCompatibility: opts.CheckCompatibility,
		})
		for idxPos, idx := range prof.Indexes {
			rawFields := indexRawFields[idxPos]
			if len(rawFields) == 0 || (len(rawFields) == 1 && rawFields[0] == "_id") {
				continue
			}
			rep.Sample.IndexSamples = append(rep.Sample.IndexSamples,
				inspector.InspectIndexOnDocument(docRaw, idx.Name, rawFields, idx.KeyTypes, idx.Sparse))
		}
		recordDocInspectionIntoProfile(prof, rep)
	}
	return warnings
}

func recordDocInspectionIntoProfile(prof *schema.CollectionCapture, rep inspector.DocInspectionReport) {
	prof.DocSamples = append(prof.DocSamples, rep.Sample)
	prof.SampledDocs++
	if rep.Sample.RawBSONBytes > prof.MaxSampledBSONBytes {
		prof.MaxSampledBSONBytes = rep.Sample.RawBSONBytes
	}
	if rep.Sample.MaxNestingDepth > prof.MaxNestingDepth {
		prof.MaxNestingDepth = rep.Sample.MaxNestingDepth
	}
	if rep.MaxFieldNameBytes > prof.MaxFieldNameBytes {
		prof.MaxFieldNameBytes = rep.MaxFieldNameBytes
	}
	if rep.MaxFieldPathBytes > prof.MaxFieldPathBytes {
		prof.MaxFieldPathBytes = rep.MaxFieldPathBytes
	}
	if rep.MaxFieldValueBytes > prof.MaxFieldValueBytes {
		prof.MaxFieldValueBytes = rep.MaxFieldValueBytes
	}
	prof.EmptyFieldNameHits += rep.EmptyFieldNameHits
	prof.InvalidUTF8FieldHits += rep.InvalidUTF8FieldHits
	prof.DunderFieldNameHits += rep.DunderFieldNameHits
	prof.DBRefHits += rep.DBRefHits
	prof.NestedLongFieldNameHits += rep.NestedLongFieldNameHits
	prof.ReservedFieldNameHits += rep.ReservedFieldNameHits
	prof.InvalidCompositeIDHits += rep.InvalidCompositeIDHits
	prof.OutOfRangeDateHits += rep.OutOfRangeDateHits
	prof.InvalidRegexOptionHits += rep.InvalidRegexOptionHits
	if rep.IDRawBytes > prof.MaxIDBytes {
		prof.MaxIDBytes = rep.IDRawBytes
	}
	if rep.IDInvalidUTF8 {
		prof.IDInvalidUTF8Hits++
	}
	if rep.IDDunder {
		prof.IDDunderHits++
	}
	if rep.Sample.IDType != "" {
		prof.IDTypeCounts[rep.Sample.IDType]++
	}
	for bt, cnt := range rep.BSONTypeCounts {
		prof.BSONTypeCounts[bt] += cnt
	}
}

func collectCollectionsWithNodes(ctx context.Context, client mongoclient.Client, directDataClients []mongoclient.Client, allDataNodesReachable bool, topologyType string, dbs []string, opts Options, redactor *anonymize.Redactor) ([]schema.CollectionCapture, map[string]string, map[string][]string, []string) {
	var profiles []schema.CollectionCapture
	var warnings []string
	rawToRedactedNS := make(map[string]string)
	rawKeyFieldsByNSIdx := make(map[string][]string)

	type dbColls struct {
		dbName string
		metas  []CollectionMeta
	}
	var listed []dbColls
	totalNonViewColls := 0
	for _, dbName := range dbs {
		collMetas, usedNameFallback, pageWarn, err := listCollectionsInfoWithFallback(ctx, client, dbName)
		if err != nil {
			warnings = append(warnings, fmt.Sprintf("listCollections failed on %s: %v", redactor.DB(dbName), err))
			continue
		}
		if pageWarn != "" {
			warnings = append(warnings, fmt.Sprintf("%s on %s", pageWarn, redactor.DB(dbName)))
		}
		if usedNameFallback {
			warnings = append(warnings, fmt.Sprintf("listCollections command unavailable on %s (fell back to ListCollectionNames); view and time-series collection types could not be distinguished.", redactor.DB(dbName)))
		}
		for _, cm := range collMetas {
			if !strings.HasPrefix(cm.Name, "system.") && !strings.EqualFold(cm.Type, "view") {
				totalNonViewColls++
			}
		}
		listed = append(listed, dbColls{dbName: dbName, metas: collMetas})
	}

	effectiveSampleDocs, scaleWarn := scaleSampleLimit(opts.SampleDocsPerColl, totalNonViewColls)
	if scaleWarn != "" {
		warnings = append(warnings, scaleWarn)
	}

	idxState := indexCollectionState{
		pooledClient:          client,
		directDataClients:     directDataClients,
		allDataNodesReachable: allDataNodesReachable,
		topologyType:          topologyType,
		remainingRPCBudget:    maxIndexStatsRPCs,
		checkCompatibility:    opts.CheckCompatibility,
		redactor:              redactor,
	}

	for _, entry := range listed {
		dbName := entry.dbName
		for _, cm := range entry.metas {
			collName := cm.Name
			if strings.HasPrefix(collName, "system.") {
				continue
			}
			collType := cm.Type
			if collType == "" {
				collType = "collection"
			}
			redDB := redactor.DB(dbName)
			redColl := redactor.Collection(collName)
			rawNS := dbName + "." + collName
			redNS := redDB + "." + redColl
			rawToRedactedNS[rawNS] = redNS

			prof := schema.CollectionCapture{
				Database:              redDB,
				Collection:            redColl,
				CollectionType:        collType,
				CollectionNameUTF8Len: len(collName),
				HasPreAndPostImages:   cm.HasPreAndPostImages,
				BSONTypeCounts:        make(map[string]int),
				IDTypeCounts:          make(map[string]int),
			}
			if opts.CheckCompatibility {
				prof.HasValidator = cm.HasValidator
				prof.HasCollation = cm.HasCollation
				prof.IsClustered = cm.IsClustered
				prof.HasReservedName = isReservedDunderCollectionName(collName)
				prof.IsGridFS = isGridFSCollectionName(collName)
			}

			// Views are virtual aggregation pipelines: never run collStats, listIndexes, $indexStats, or $sample on them.
			if collType == "view" {
				warnings = append(warnings, fmt.Sprintf("Skipped storage stats, index inspection, and $sample on MongoDB view %s", redNS))
				profiles = append(profiles, prof)
				continue
			}
			if collType == "timeseries" {
				warnings = append(warnings, fmt.Sprintf("Time-series collection %s detected: MongoDB collStats.count reports compressed bucket count while $sample inspects unpacked measurements; verify actual measurement cardinality separately.", redNS))
			}

			statsKnown := false
			stats, serr := fetchCollectionStats(ctx, client, dbName, collName)
			if serr == nil {
				statsKnown = true
				prof.DocumentCount = stats.Count
				prof.LogicalBSONBytes = stats.Size
				prof.CompressedStorageBytes = stats.StorageSize
				prof.AvgBSONBytes = stats.AvgObjSize
				prof.Capped = stats.Capped
				if len(stats.ShardStats) > 0 {
					prof.ShardDistribution = make(map[string]schema.ShardCollectionShare, len(stats.ShardStats))
					for rawShard, share := range stats.ShardStats {
						redShard := redactor.Shard(rawShard)
						cur := prof.ShardDistribution[redShard]
						cur.DocumentCount += share.DocumentCount
						cur.LogicalBSONBytes += share.LogicalBSONBytes
						prof.ShardDistribution[redShard] = cur
					}
				}
			} else {
				ectx, ecancel := context.WithTimeout(ctx, metadataRPCTimeout)
				cnt, cerr := client.EstimatedDocumentCount(ectx, dbName, collName)
				ecancel()
				if cerr == nil {
					statsKnown = true
					prof.DocumentCount = cnt
				}
				warnings = append(warnings, fmt.Sprintf("$collStats/collStats failed on %s: %v", redNS, serr))
			}

			indexRawFields, idxWarnings := idxState.collectForCollection(ctx, dbName, collName, rawNS, redNS, stats.IndexSizes, &prof, rawKeyFieldsByNSIdx)
			warnings = append(warnings, idxWarnings...)

			sampleWarnings := sampleCollectionDocuments(ctx, client, dbName, collName, redNS, effectiveSampleDocs, statsKnown, opts, &prof, indexRawFields)
			warnings = append(warnings, sampleWarnings...)

			profiles = append(profiles, prof)
		}
	}

	return profiles, rawToRedactedNS, rawKeyFieldsByNSIdx, warnings
}
