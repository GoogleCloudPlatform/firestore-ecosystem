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
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/gather/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/gather/inspector"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/gather/mongoclient"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/gather/schema"
)

const (
	maxIndexStatsRPCs          = 1000
	indexStatsMaxConcurrency   = 4
	maxTotalDocSamplesBudget   = 40000
	minScaledDocSamplesPerColl = 20
)

func boolPtr(v bool) *bool { return &v }

const (
	metadataRPCTimeout        = 15 * time.Second
	maxListCollectionsBatches = 1000
)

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
}

type listCollectionEntry struct {
	Name    string `bson:"name"`
	Type    string `bson:"type"`
	Options struct {
		ChangeStreamPreAndPostImages struct {
			Enabled bool `bson:"enabled"`
		} `bson:"changeStreamPreAndPostImages"`
	} `bson:"options"`
}

func decodeCollectionMeta(item listCollectionEntry) (CollectionMeta, bool) {
	if item.Name == "" {
		return CollectionMeta{}, false
	}
	ct := strings.ToLower(strings.TrimSpace(item.Type))
	if ct == "" {
		ct = "collection"
	}
	return CollectionMeta{
		Name:                item.Name,
		Type:                ct,
		HasPreAndPostImages: item.Options.ChangeStreamPreAndPostImages.Enabled,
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

func runSingleIndexStats(ctx context.Context, c mongoclient.Client, dbName, collName string) (map[string]int64, error) {
	isCtx, isCancel := context.WithTimeout(ctx, metadataRPCTimeout)
	idocs, ierr := c.AggregateRaw(isCtx, dbName, collName, [][]mongoclient.KV{{{Key: "$indexStats", Value: []mongoclient.KV{}}}})
	isCancel()
	if ierr != nil {
		return nil, ierr
	}
	ops := make(map[string]int64, len(idocs))
	for _, rawIS := range idocs {
		var is struct {
			Name     string `bson:"name"`
			Accesses struct {
				Ops int64 `bson:"ops,truncate"`
			} `bson:"accesses"`
		}
		if bson.Unmarshal(rawIS, &is) == nil {
			ops[is.Name] += is.Accesses.Ops
		}
	}
	return ops, nil
}

func collectIndexStatsAcrossNodes(
	ctx context.Context,
	pooledClient mongoclient.Client,
	directDataClients []mongoclient.Client,
	allDataNodesReachable bool,
	topologyType string,
	dbName, collName string,
	remainingRPCBudget *int,
	budgetWarned *bool,
) (idxOps map[string]int64, known bool, warn string) {
	idxOps = make(map[string]int64)
	if len(directDataClients) == 0 {
		ops, err := runSingleIndexStats(ctx, pooledClient, dbName, collName)
		if err != nil {
			return idxOps, false, fmt.Sprintf("$indexStats unavailable on %s.%s (index access_ops unknown): %v", dbName, collName, err)
		}
		// On a multi-node replica set or sharded cluster without direct node connections,
		// pooled SecondaryPreferred $indexStats reflects only one member and cannot prove
		// an index is unused cluster-wide.
		return ops, topologyType == "standalone" && allDataNodesReachable, ""
	}
	if len(directDataClients) == 1 {
		ops, err := runSingleIndexStats(ctx, directDataClients[0], dbName, collName)
		if err != nil {
			return idxOps, false, fmt.Sprintf("$indexStats unavailable on %s.%s (index access_ops unknown): %v", dbName, collName, err)
		}
		return ops, allDataNodesReachable, ""
	}
	if remainingRPCBudget != nil && *remainingRPCBudget < len(directDataClients) {
		ops, err := runSingleIndexStats(ctx, pooledClient, dbName, collName)
		if err == nil {
			idxOps = ops
		}
		if budgetWarned != nil && !*budgetWarned {
			*budgetWarned = true
			return idxOps, false, fmt.Sprintf("$indexStats multi-node RPC budget (%d) reached; remaining collections mark access_ops_known=false to avoid excessive cluster load.", maxIndexStatsRPCs)
		}
		return idxOps, false, ""
	}
	if remainingRPCBudget != nil {
		*remainingRPCBudget -= len(directDataClients)
	}
	var mu sync.Mutex
	var wg sync.WaitGroup
	sem := make(chan struct{}, indexStatsMaxConcurrency)
	allSucceeded := true
	var firstErr error
	for _, dc := range directDataClients {
		if dc == nil {
			continue
		}
		wg.Add(1)
		sem <- struct{}{}
		go func(c mongoclient.Client) {
			defer wg.Done()
			defer func() { <-sem }()
			ops, err := runSingleIndexStats(ctx, c, dbName, collName)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				allSucceeded = false
				if firstErr == nil {
					firstErr = err
				}
				return
			}
			for k, v := range ops {
				idxOps[k] += v
			}
		}(dc)
	}
	wg.Wait()
	if !allSucceeded {
		return idxOps, false, fmt.Sprintf("$indexStats partially failed across data nodes on %s.%s (access_ops_known=false): %v", dbName, collName, firstErr)
	}
	return idxOps, allDataNodesReachable, ""
}

func isSearchIndexUnsupportedErr(err error) bool {
	if err == nil {
		return false
	}
	lower := strings.ToLower(err.Error())
	return strings.Contains(lower, "unrecognized pipeline stage") ||
		strings.Contains(lower, "commandnotfound") ||
		strings.Contains(lower, "command not found") ||
		strings.Contains(lower, "atlas search") ||
		strings.Contains(lower, "not supported") ||
		strings.Contains(lower, "unauthorized") ||
		strings.Contains(lower, "not authorized")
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

	effectiveSampleDocs := opts.SampleDocsPerColl
	if effectiveSampleDocs > 0 && totalNonViewColls > 0 && totalNonViewColls*effectiveSampleDocs > maxTotalDocSamplesBudget {
		scaled := maxTotalDocSamplesBudget / totalNonViewColls
		minFloor := minScaledDocSamplesPerColl
		if effectiveSampleDocs < minFloor {
			minFloor = effectiveSampleDocs
		}
		if scaled < minFloor {
			scaled = minFloor
		}
		if scaled < effectiveSampleDocs {
			warnings = append(warnings, fmt.Sprintf("Scaled per-collection $sample limit from %d to %d across %d collections to keep capture size within the %d total document sample budget.", effectiveSampleDocs, scaled, totalNonViewColls, maxTotalDocSamplesBudget))
			effectiveSampleDocs = scaled
		}
	}

	remainingIndexStatsBudget := maxIndexStatsRPCs
	indexStatsBudgetWarned := false
	searchIndexesUnsupported := false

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

			idxOps, idxOpsKnown, idxWarn := collectIndexStatsAcrossNodes(
				ctx, client, directDataClients, allDataNodesReachable, topologyType, dbName, collName,
				&remainingIndexStatsBudget, &indexStatsBudgetWarned,
			)
			if idxWarn != "" {
				warnings = append(warnings, strings.ReplaceAll(idxWarn, rawNS, redNS))
			}

			// Track raw key fields per index slice element so an Atlas Search index sharing a
			// name with a B-tree index never overwrites the B-tree index's raw field paths.
			var indexRawFields [][]string
			liCtx, liCancel := context.WithTimeout(ctx, metadataRPCTimeout)
			idxDocs, lerr := client.ListIndexesRaw(liCtx, dbName, collName)
			liCancel()
			if lerr == nil {
				for _, rawIdx := range idxDocs {
					idxProf, rawFields, hasWildcardProj, perr := parseIndexSpecWithMeta(bson.Raw(rawIdx), idxOps, stats.IndexSizes, redactor)
					idxProf.AccessOpsKnown = boolPtr(idxOpsKnown)
					if perr != nil {
						warnings = append(warnings, fmt.Sprintf("Index spec decode warning on %s (%s): %v", redNS, idxProf.Name, perr))
					}
					indexRawFields = append(indexRawFields, rawFields)
					rawKeyFieldsByNSIdx[redNS+"|"+idxProf.Name] = rawFields
					prof.Indexes = append(prof.Indexes, idxProf)
					if hasWildcardProj {
						warnings = append(warnings, fmt.Sprintf("Wildcard index %s on %s specifies wildcardProjection; wildcard inspection covers full document scope.", idxProf.Name, redNS))
					}
				}
			} else {
				warnings = append(warnings, fmt.Sprintf("listIndexes failed on %s (secondary indexes omitted from capture): %v", redNS, lerr))
			}

			// Probe Atlas Search / Atlas Vector Search definitions ($listSearchIndexes, MongoDB 7.0+ / Atlas).
			if !searchIndexesUnsupported {
				lsCtx, lsCancel := context.WithTimeout(ctx, metadataRPCTimeout)
				sdocs, serr := client.AggregateRaw(lsCtx, dbName, collName, [][]mongoclient.KV{{{Key: "$listSearchIndexes", Value: []mongoclient.KV{}}}})
				lsCancel()
				if serr == nil {
					for _, rawS := range sdocs {
						if sIdx, rawFields, ok := parseAtlasSearchIndex(bson.Raw(rawS), redactor); ok {
							indexRawFields = append(indexRawFields, rawFields)
							if _, exists := rawKeyFieldsByNSIdx[redNS+"|"+sIdx.Name]; !exists {
								rawKeyFieldsByNSIdx[redNS+"|"+sIdx.Name] = rawFields
							}
							prof.Indexes = append(prof.Indexes, sIdx)
						}
					}
				} else if isSearchIndexUnsupportedErr(serr) {
					searchIndexesUnsupported = true
				}
			}

			shouldSample := effectiveSampleDocs > 0 && (!statsKnown || prof.DocumentCount > 0)
			if shouldSample {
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
				if sampleErr == nil {
					for _, rawDoc := range sampleDocs {
						docRaw := bson.Raw(rawDoc)
						rep := inspector.InspectRawDocument(docRaw)
						for idxPos, idx := range prof.Indexes {
							rawFields := indexRawFields[idxPos]
							if len(rawFields) == 0 || (len(rawFields) == 1 && rawFields[0] == "_id") {
								continue
							}
							rep.Sample.IndexSamples = append(rep.Sample.IndexSamples,
								inspector.InspectIndexOnDocument(docRaw, idx.Name, rawFields, idx.KeyTypes, idx.Sparse))
						}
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
				} else {
					warnings = append(warnings, fmt.Sprintf("$sample skipped/timed out on %s: %v", redNS, sampleErr))
				}
			}

			profiles = append(profiles, prof)
		}
	}

	return profiles, rawToRedactedNS, rawKeyFieldsByNSIdx, warnings
}

func parseAtlasSearchIndex(raw bson.Raw, redactor *anonymize.Redactor) (schema.IndexCapture, []string, bool) {
	var spec struct {
		Name             string   `bson:"name"`
		Type             string   `bson:"type"`
		LatestDefinition bson.Raw `bson:"latestDefinition"`
	}
	if bson.Unmarshal(raw, &spec) != nil || spec.Name == "" {
		return schema.IndexCapture{}, nil, false
	}

	isVector := strings.EqualFold(spec.Type, "vectorSearch")
	var rawFields []string
	var fields []string
	var lens []int
	var types []string

	if len(spec.LatestDefinition) > 0 {
		if isVector {
			var def struct {
				Fields []struct {
					Type string `bson:"type"`
					Path string `bson:"path"`
				} `bson:"fields"`
			}
			if bson.Unmarshal(spec.LatestDefinition, &def) == nil {
				for _, f := range def.Fields {
					if f.Path == "" {
						continue
					}
					kt := "vector"
					if strings.EqualFold(f.Type, "filter") {
						kt = "asc"
					}
					rawFields = append(rawFields, f.Path)
					fields = append(fields, redactor.Field(f.Path))
					lens = append(lens, len(f.Path))
					types = append(types, kt)
				}
			}
		} else {
			var def struct {
				Mappings struct {
					Dynamic bson.RawValue `bson:"dynamic"`
					Fields  bson.Raw      `bson:"fields"`
				} `bson:"mappings"`
			}
			if bson.Unmarshal(spec.LatestDefinition, &def) == nil {
				seen := make(map[string]bool)
				if len(def.Mappings.Fields) > 0 {
					collectAtlasSearchMappingFields(def.Mappings.Fields, "", seen, &rawFields)
				}
				if def.Mappings.Dynamic.Type == bson.TypeBoolean && def.Mappings.Dynamic.Boolean() && !seen["$**"] {
					seen["$**"] = true
					rawFields = append(rawFields, "$**")
				}
				sort.Strings(rawFields)
				for _, path := range rawFields {
					fields = append(fields, redactor.Field(path))
					lens = append(lens, len(path))
					types = append(types, "text")
				}
			}
		}
	}

	if len(rawFields) == 0 {
		if isVector {
			// Vector search index definition omitted explicit paths; record index type without
			// synthesizing a bogus field path from the index name.
			types = []string{"vector"}
		} else {
			fallbackPath := "$**"
			rawFields = []string{fallbackPath}
			fields = []string{redactor.Field(fallbackPath)}
			lens = []int{len(fallbackPath)}
			types = []string{"text"}
		}
	}
	return schema.IndexCapture{
		Name:             redactor.Index(spec.Name),
		KeyFields:        fields,
		KeyFieldUTF8Lens: lens,
		KeyTypes:         types,
	}, rawFields, true
}

func collectAtlasSearchMappingFields(fieldsRaw bson.Raw, prefix string, seen map[string]bool, out *[]string) {
	elems, err := fieldsRaw.Elements()
	if err != nil {
		return
	}
	addPath := func(p string) {
		if p != "" && !seen[p] {
			seen[p] = true
			*out = append(*out, p)
		}
	}
	for _, e := range elems {
		k := e.Key()
		if k == "" {
			continue
		}
		path := k
		if prefix != "" {
			path = prefix + "." + k
		}
		collectAtlasSearchFieldValue(e.Value(), path, seen, out, addPath)
	}
}

func collectAtlasSearchFieldValue(val bson.RawValue, path string, seen map[string]bool, out *[]string, addPath func(string)) {
	switch val.Type {
	case bson.TypeEmbeddedDocument:
		subDoc := val.Document()
		if nested, err := subDoc.LookupErr("fields"); err == nil && nested.Type == bson.TypeEmbeddedDocument {
			collectAtlasSearchMappingFields(nested.Document(), path, seen, out)
			return
		}
		addPath(path)
	case bson.TypeArray:
		vals, err := val.Array().Values()
		if err != nil || len(vals) == 0 {
			addPath(path)
			return
		}
		for _, item := range vals {
			collectAtlasSearchFieldValue(item, path, seen, out, addPath)
		}
	default:
		addPath(path)
	}
}

func parseIndexSpecWithMeta(raw bson.Raw, idxOps, idxSizes map[string]int64, redactor *anonymize.Redactor) (schema.IndexCapture, []string, bool, error) {
	var spec struct {
		Name               string   `bson:"name"`
		Key                bson.Raw `bson:"key"`
		Weights            bson.Raw `bson:"weights"`
		WildcardProjection bson.Raw `bson:"wildcardProjection"`
		Unique             bool     `bson:"unique"`
		Sparse             bool     `bson:"sparse"`
		Hidden             bool     `bson:"hidden"`
		ExpireAfterSeconds *int64   `bson:"expireAfterSeconds,truncate"`
		PartialFilter      bson.Raw `bson:"partialFilterExpression"`
		Collation          *struct {
			Strength int `bson:"strength,truncate"`
		} `bson:"collation"`
	}
	unmarshalErr := bson.Unmarshal(raw, &spec)

	prof := schema.IndexCapture{
		Name:                        redactor.Index(spec.Name),
		Unique:                      spec.Unique,
		Sparse:                      spec.Sparse,
		Hidden:                      spec.Hidden,
		HasPartialFilter:            len(spec.PartialFilter) > 0,
		HasCaseInsensitiveCollation: spec.Collation != nil && (spec.Collation.Strength == 1 || spec.Collation.Strength == 2),
		IsTTL:                       spec.ExpireAfterSeconds != nil,
		ExpireAfterSeconds:          spec.ExpireAfterSeconds,
		AccessOps:                   idxOps[spec.Name],
		MongoStorageBytes:           idxSizes[spec.Name],
	}

	var rawFields []string
	hasFTSKey := false
	keyElems, _ := spec.Key.Elements()
	for _, ke := range keyElems {
		rawField := ke.Key()
		kv := ke.Value()
		if rawField == "_fts" && kv.Type == bson.TypeString && strings.EqualFold(kv.StringValue(), "text") {
			hasFTSKey = true
			continue
		}
		if rawField == "_ftsx" {
			continue
		}
		rawFields = append(rawFields, rawField)
		prof.KeyFields = append(prof.KeyFields, redactor.Field(rawField))
		prof.KeyFieldUTF8Lens = append(prof.KeyFieldUTF8Lens, len(rawField))

		switch {
		case strings.Contains(rawField, "$**"):
			prof.KeyTypes = append(prof.KeyTypes, "wildcard")
		case kv.Type == bson.TypeString:
			prof.KeyTypes = append(prof.KeyTypes, strings.ToLower(kv.StringValue()))
		case kv.Type == bson.TypeInt32 && kv.Int32() < 0, kv.Type == bson.TypeInt64 && kv.Int64() < 0, kv.Type == bson.TypeDouble && kv.Double() < 0:
			prof.KeyTypes = append(prof.KeyTypes, "desc")
		default:
			prof.KeyTypes = append(prof.KeyTypes, "asc")
		}
	}

	// MongoDB listIndexes encodes $text index keys as {_fts: "text", _ftsx: 1} and stores the
	// actual indexed text field paths in the "weights" subdocument.
	if hasFTSKey {
		addedFromWeights := false
		if len(spec.Weights) > 0 {
			weightElems, _ := spec.Weights.Elements()
			for _, we := range weightElems {
				wf := we.Key()
				if wf == "" {
					continue
				}
				addedFromWeights = true
				rawFields = append(rawFields, wf)
				prof.KeyFields = append(prof.KeyFields, redactor.Field(wf))
				prof.KeyFieldUTF8Lens = append(prof.KeyFieldUTF8Lens, len(wf))
				prof.KeyTypes = append(prof.KeyTypes, "text")
			}
		}
		if !addedFromWeights {
			rawFields = append(rawFields, "_fts")
			prof.KeyFields = append(prof.KeyFields, redactor.Field("_fts"))
			prof.KeyFieldUTF8Lens = append(prof.KeyFieldUTF8Lens, len("_fts"))
			prof.KeyTypes = append(prof.KeyTypes, "text")
		}
	}
	return prof, rawFields, len(spec.WildcardProjection) > 0, unmarshalErr
}
