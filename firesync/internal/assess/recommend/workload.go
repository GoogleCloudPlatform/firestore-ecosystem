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

package recommend

import (
	"fmt"
	"math"
	"regexp"
	"sort"
	"strings"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/capturefile"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/firesyncrules"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

const (
	maxCollectionNameBytes = 1500
	defaultMaxIndexFields  = 100
	defaultAvgDocBytes     = int64(1024)
	minEffectiveDocBytes   = int64(256)
	maxEffectiveDocBytes   = int64(16 * 1024 * 1024)
)

var dunderCollRe = regexp.MustCompile(`^__.*__$`)

type dbPlan struct {
	name                  string
	migratableCollections []collPlan
	excludedCollections   []excludedColl
	hasExcludedOrRenamed  bool
	supportedIndexByColl  map[string][]string
	unsupportedIndexNotes []string
	hasUniqueIndexes      bool
	totalSecondaryIndexes int
	totalDocs             int64
	totalLogicalBytes     int64
}

type collPlan struct {
	sourceName   string
	targetName   string
	needsRename  bool
	renameReason string
}

type excludedColl struct {
	name   string
	reason string
}

type extractedWorkload struct {
	summary            WorkloadSummary
	dbPlans            []dbPlan
	excludedAdvisories []string
}

func defaultIsSupportedIDType(bsonType string) bool {
	switch bsonType {
	case "ObjectID", "String", "Int32", "Int64", "Double", "Binary", "Document", "Boolean":
		return true
	default:
		return false
	}
}

func defaultIsSupportedIndex(idx schema.IndexCapture) (bool, string) {
	if idx.IsAtlasSearch {
		return false, "Atlas Search index is not supported"
	}
	if len(idx.KeyFields) > defaultMaxIndexFields {
		return false, fmt.Sprintf("index has %d fields (limit %d)", len(idx.KeyFields), defaultMaxIndexFields)
	}
	for _, kt := range idx.KeyTypes {
		switch strings.ToLower(strings.TrimSpace(kt)) {
		case "2d", "hashed", "wildcard", "vector", "atlas_search":
			return false, fmt.Sprintf("index type %q is not supported directly", kt)
		}
	}
	if idx.HasPartialFilter {
		return false, "partialFilterExpression is not supported"
	}
	if idx.Hidden {
		return false, "hidden index option is not supported"
	}
	if idx.HasCollation || idx.HasCaseInsensitiveCollation {
		return false, "non-simple index collation is not supported"
	}
	if idx.HasStorageEngine {
		return false, "storageEngine index option is not supported"
	}
	if idx.HasDropDups {
		return false, "dropDups index option is not supported"
	}
	return true, ""
}

func extractWorkload(cap *schema.WorkloadCapture, opts Options) extractedWorkload {
	idSupported := opts.IDTypeSupportedFn
	if idSupported == nil {
		idSupported = defaultIsSupportedIDType
	}
	indexSupported := opts.IndexSupportFn
	if indexSupported == nil {
		indexSupported = defaultIsSupportedIndex
	}

	var ew extractedWorkload
	if cap == nil {
		ew.summary.EffectiveDocBytes = defaultAvgDocBytes
		ew.summary.WeightedAvgDocBytes = defaultAvgDocBytes
		ew.summary.WriteQPSSource = WriteQPSSourceUnobserved
		ew.summary.DesignWriteQPS = 100
		ew.summary.TopologyType = "unknown"
		return ew
	}

	sum := &ew.summary
	sum.TopologyType = strings.ToLower(strings.TrimSpace(cap.Cluster.TopologyType))
	if sum.TopologyType == "" {
		sum.TopologyType = "unknown"
	}
	sum.MongoDBVersion = cap.Cluster.MongoDBVersion
	sum.IsAtlas = cap.Cluster.IsAtlas
	sum.ShardCount = cap.Cluster.ShardCount
	sum.OplogWindowSeconds = cap.Cluster.OplogWindowSeconds

	// Source cluster capacity & secondary count (live in-memory/report capacity when available).
	sum.SecondaryCount = inferSecondaryCount(cap, opts.SourceCapacity)
	if opts.SourceCapacity != nil {
		sc := opts.SourceCapacity
		sum.SourceMinCPUCores = sc.MinNodeCPUCores
		sum.SourceMinMemoryBytes = sc.MinNodeMemoryBytes
		sum.SourceMinConnectionsAvail = sc.MinConnectionsAvailable
		sum.HasSourceConnectionsAvail = sc.HasConnHeadroom()
		sum.SourceMinWiredTigerCache = sc.MinWiredTigerCacheBytes
		sum.SourceMaxWTCacheFillRatio = sc.MaxWiredTigerCacheFillRatio
		sum.SourceMaxWTDirtyRatio = sc.MaxWiredTigerDirtyRatio
		sum.SourceMinReadTicketsAvail = sc.MinReadTicketsAvailable
		sum.HasSourceReadTicketsAvail = sc.HasReadTickets()
	}
	if cap.ChangeStreamUsage != nil && cap.ChangeStreamUsage.MaxConcurrentConsumers > 0 {
		sum.ExistingChangeStreams = cap.ChangeStreamUsage.MaxConcurrentConsumers
	}

	// Group collections by database.
	dbOrder := make([]string, 0, len(cap.Cluster.DatabasesScanned))
	dbByName := make(map[string]*dbPlan)
	ensureDB := func(name string) *dbPlan {
		if p, ok := dbByName[name]; ok {
			return p
		}
		p := &dbPlan{
			name:                 name,
			supportedIndexByColl: make(map[string][]string),
		}
		dbByName[name] = p
		dbOrder = append(dbOrder, name)
		return p
	}
	for _, dbName := range cap.Cluster.DatabasesScanned {
		if strings.TrimSpace(dbName) != "" {
			ensureDB(dbName)
		}
	}

	var sampledRawBytes []int64
	var sumSampleBytes int64
	var countSamples int64
	var weightedIdxMutSum float64
	var weightedIdxMutDocs float64
	allPrePost := true
	seenMigratable := 0

	for _, c := range cap.Collections {
		dbName := c.Database
		if dbName == "" {
			dbName = PlaceholderSourceDatabase
		}
		dp := ensureDB(dbName)
		ns := dbName + "." + c.Collection

		if exclReason := nonMigratableReason(cap, c); exclReason != "" {
			dp.excludedCollections = append(dp.excludedCollections, excludedColl{name: c.Collection, reason: exclReason})
			dp.hasExcludedOrRenamed = true
			sum.ExcludedCollections++
			continue
		}

		seenMigratable++
		if !c.HasPreAndPostImages {
			allPrePost = false
		}

		targetName := c.Collection
		needsRename := false
		renameReason := ""
		if c.CollectionNameUTF8Len > maxCollectionNameBytes {
			needsRename = true
			renameReason = fmt.Sprintf("collection name length %d exceeds %d-byte limit", c.CollectionNameUTF8Len, maxCollectionNameBytes)
			targetName = "<RENAME_REQUIRED_TOO_LONG>"
		} else if c.HasReservedName || (!cap.Anonymized && dunderCollRe.MatchString(c.Collection)) {
			needsRename = true
			renameReason = "collection name matches reserved __.*__ pattern"
			targetName = "<RENAME_REQUIRED_" + strings.Trim(c.Collection, "_") + ">"
		}
		if needsRename {
			dp.hasExcludedOrRenamed = true
			sum.RenameRequiredCollections++
		}

		avgDoc := int64(math.Round(c.AvgBSONBytes))
		if avgDoc <= 0 && c.DocumentCount > 0 && c.LogicalBSONBytes > 0 {
			avgDoc = c.LogicalBSONBytes / c.DocumentCount
		}
		dp.migratableCollections = append(dp.migratableCollections, collPlan{
			sourceName:   c.Collection,
			targetName:   targetName,
			needsRename:  needsRename,
			renameReason: renameReason,
		})
		dp.totalDocs += c.DocumentCount
		dp.totalLogicalBytes += c.LogicalBSONBytes

		sum.MigratableCollections++
		sum.TotalDocuments += c.DocumentCount
		sum.TotalLogicalBSONBytes += c.LogicalBSONBytes
		if c.DocumentCount > sum.MaxCollectionDocs {
			sum.MaxCollectionDocs = c.DocumentCount
		}
		if c.LogicalBSONBytes > sum.MaxCollectionBytes {
			sum.MaxCollectionBytes = c.LogicalBSONBytes
		}
		if c.MaxSampledBSONBytes > sum.MaxDocBytes {
			sum.MaxDocBytes = c.MaxSampledBSONBytes
		}
		if avgDoc > sum.MaxDocBytes {
			sum.MaxDocBytes = avgDoc
		}

		for _, ds := range c.DocSamples {
			if ds.RawBSONBytes > 0 {
				sampledRawBytes = append(sampledRawBytes, ds.RawBSONBytes)
				sumSampleBytes += ds.RawBSONBytes
				countSamples++
				if ds.RawBSONBytes > sum.MaxDocBytes {
					sum.MaxDocBytes = ds.RawBSONBytes
				}
			}
		}

		// Transform needs.
		if c.EmptyFieldNameHits > 0 {
			sum.HasEmptyFieldNames = true
		}
		if c.NestedLongFieldNameHits > 0 || (!cap.CompatibilityCollected && c.MaxFieldNameBytes > firesyncrules.MaxNestedFieldNameBytes) {
			sum.HasNestedLongFieldNames = true
		}
		if c.InvalidCompositeIDHits > 0 {
			sum.HasUnsupportedIDTypes = true
		}
		if c.MaxIDBytes > 1500 {
			sum.HasOversizedIDs = true
		}
		if c.IDDunderHits > 0 {
			sum.HasReservedIDs = true
		}
		distinctIDTypes := 0
		for idt, cnt := range c.IDTypeCounts {
			if cnt <= 0 {
				continue
			}
			distinctIDTypes++
			if !strings.EqualFold(idt, "ObjectID") {
				sum.HasNonObjectIDKeys = true
			}
			if !idSupported(idt) {
				sum.HasUnsupportedIDTypes = true
			}
		}
		if distinctIDTypes > 1 {
			sum.HasMixedIDTypes = true
		}

		// Secondary index compatibility inventory and per-doc index write amplification.
		collSecIndexes := 0
		for _, idx := range c.Indexes {
			if idx.Name == "_id_" {
				continue
			}
			collSecIndexes++
			dp.totalSecondaryIndexes++
			sum.SecondaryIndexesTotal++
			if idx.Unique {
				dp.hasUniqueIndexes = true
				sum.UniqueSecondaryIndexes++
			}
			if ok, reason := indexSupported(idx); ok {
				sum.SupportedSecondaryIndexes++
				dp.supportedIndexByColl[c.Collection] = append(dp.supportedIndexByColl[c.Collection], idx.Name)
			} else {
				sum.UnsupportedSecondaryIndexes++
				dp.unsupportedIndexNotes = append(dp.unsupportedIndexNotes, fmt.Sprintf("%s.%s (%s)", ns, idx.Name, reason))
			}
		}
		collIdxMutPerDoc := float64(collSecIndexes)
		if len(c.DocSamples) > 0 {
			var entrySum int64
			var samplesWithIdx int64
			for _, ds := range c.DocSamples {
				if len(ds.IndexSamples) > 0 {
					samplesWithIdx++
					for _, is := range ds.IndexSamples {
						entrySum += int64(max(1, is.EntryCount))
					}
				}
			}
			if samplesWithIdx > 0 {
				sampledAvg := float64(entrySum) / float64(samplesWithIdx)
				if sampledAvg > collIdxMutPerDoc {
					collIdxMutPerDoc = sampledAvg
				}
			}
		}
		docWeight := float64(max(int64(1), c.DocumentCount))
		weightedIdxMutSum += collIdxMutPerDoc * docWeight
		weightedIdxMutDocs += docWeight
	}
	if weightedIdxMutDocs > 0 {
		sum.AvgIndexMutationsPerDoc = weightedIdxMutSum / weightedIdxMutDocs
	}

	sum.AllPrePostImagesEnabled = seenMigratable > 0 && allPrePost

	// Finalize sorted dbPlans: collect exclusion advisories for ALL databases (including
	// excluded-only DBs), and keep only databases with migratable collections (or empty
	// scanned DBs when the capture itself contained 0 collections at all).
	hasAnyCollections := len(cap.Collections) > 0
	sort.Strings(dbOrder)
	for _, name := range dbOrder {
		dp := dbByName[name]
		for _, ex := range dp.excludedCollections {
			ew.excludedAdvisories = append(ew.excludedAdvisories, fmt.Sprintf("Excluded %s.%s from recommended collections: %s.", dp.name, ex.name, ex.reason))
		}
		if len(dp.migratableCollections) == 0 && (hasAnyCollections || len(dp.excludedCollections) > 0) {
			if len(dp.excludedCollections) > 0 {
				ew.excludedAdvisories = append(ew.excludedAdvisories, fmt.Sprintf("Database %q has no migratable collections (all %d collection(s) excluded); omitted from databasePairs.", dp.name, len(dp.excludedCollections)))
			}
			continue
		}
		sort.Slice(dp.migratableCollections, func(i, j int) bool {
			return dp.migratableCollections[i].sourceName < dp.migratableCollections[j].sourceName
		})
		for coll := range dp.supportedIndexByColl {
			sort.Strings(dp.supportedIndexByColl[coll])
		}
		sort.Strings(dp.unsupportedIndexNotes)
		ew.dbPlans = append(ew.dbPlans, *dp)
	}
	sum.DatabasesCount = len(ew.dbPlans)
	if sum.DatabasesCount == 0 && !hasAnyCollections && len(cap.Cluster.DatabasesScanned) > 0 {
		sum.DatabasesCount = len(cap.Cluster.DatabasesScanned)
	}

	if sum.TotalLogicalBSONBytes > 0 {
		sum.LargestCollectionShare = float64(sum.MaxCollectionBytes) / float64(sum.TotalLogicalBSONBytes)
	} else if sum.TotalDocuments > 0 {
		sum.LargestCollectionShare = float64(sum.MaxCollectionDocs) / float64(sum.TotalDocuments)
	}

	// Effective document sizing bytes: protect against heavy-tailed collections via P95.
	if sum.TotalDocuments > 0 && sum.TotalLogicalBSONBytes > 0 {
		sum.WeightedAvgDocBytes = sum.TotalLogicalBSONBytes / sum.TotalDocuments
	} else if countSamples > 0 {
		sum.WeightedAvgDocBytes = sumSampleBytes / countSamples
	} else {
		sum.WeightedAvgDocBytes = defaultAvgDocBytes
	}
	if len(sampledRawBytes) > 0 {
		sort.Slice(sampledRawBytes, func(i, j int) bool { return sampledRawBytes[i] < sampledRawBytes[j] })
		p95Idx := int(math.Ceil(0.95*float64(len(sampledRawBytes)))) - 1
		if p95Idx < 0 {
			p95Idx = 0
		}
		if p95Idx >= len(sampledRawBytes) {
			p95Idx = len(sampledRawBytes) - 1
		}
		sum.P95SampledDocBytes = sampledRawBytes[p95Idx]
	}
	effDoc := sum.WeightedAvgDocBytes
	if halfP95 := sum.P95SampledDocBytes / 2; halfP95 > effDoc {
		effDoc = halfP95
	}
	if effDoc < minEffectiveDocBytes {
		effDoc = minEffectiveDocBytes
	}
	if effDoc > maxEffectiveDocBytes {
		effDoc = maxEffectiveDocBytes
	}
	sum.EffectiveDocBytes = effDoc

	// Write QPS and update/replace mix.
	extractWriteRate(cap, opts.ExpectedWriteQPS, sum)
	return ew
}

func nonMigratableReason(cap *schema.WorkloadCapture, c schema.CollectionCapture) string {
	switch strings.ToLower(strings.TrimSpace(c.CollectionType)) {
	case "view":
		return "MongoDB view (not supported; materialize or move pipeline to application)"
	case "timeseries":
		return "time-series collection (not supported; migrate into standard collection)"
	}
	if c.Capped {
		return "capped collection (not supported; use standard collection + TTL)"
	}
	if c.IsGridFS || (!cap.Anonymized && (strings.HasSuffix(c.Collection, ".files") || strings.HasSuffix(c.Collection, ".chunks"))) {
		return "GridFS collection (not supported; offload blobs to Cloud Storage)"
	}
	if c.HasCollation {
		return "collection uses non-simple collation (not supported)"
	}
	return ""
}

func inferSecondaryCount(cap *schema.WorkloadCapture, sc *SourceClusterCapacity) int {
	if sc != nil && sc.SecondaryCount > 0 {
		return sc.SecondaryCount
	}
	if cap == nil {
		return 0
	}
	// Check distinct secondary nodes from snapshots.
	secNodes := make(map[string]bool)
	for _, s := range cap.Snapshots {
		role := strings.ToLower(strings.TrimSpace(s.Role))
		if role == "secondary" || role == "shard-secondary" {
			secNodes[s.NodeID] = true
		}
	}
	if len(secNodes) > 0 {
		return len(secNodes)
	}
	topo := strings.ToLower(strings.TrimSpace(cap.Cluster.TopologyType))
	switch topo {
	case "replicaset":
		if cap.Cluster.NodeCount > 1 {
			return cap.Cluster.NodeCount - 1
		}
	case "sharded":
		shards := max(1, cap.Cluster.ShardCount)
		if cap.Cluster.NodeCount > shards {
			return cap.Cluster.NodeCount - shards
		}
	}
	return 0
}

func extractWriteRate(cap *schema.WorkloadCapture, override *float64, sum *WorkloadSummary) {
	avgSnap, peakSnap, snapUpdFrac, hasSnapRate := computeSnapshotWriteRate(cap.Snapshots)
	burstRate, burstUpdFrac, hasBurstRate := computeBurstWriteRate(cap.ChangeStreamBursts)

	if hasBurstRate {
		sum.UpdateReplaceFraction = burstUpdFrac
	} else if hasSnapRate {
		sum.UpdateReplaceFraction = snapUpdFrac
	}

	if hasSnapRate {
		sum.ObservedAvgWriteQPS = round1(avgSnap)
		sum.ObservedPeakWriteQPS = round1(peakSnap)
	} else if hasBurstRate {
		sum.ObservedAvgWriteQPS = round1(burstRate)
		sum.ObservedPeakWriteQPS = round1(burstRate)
	}

	if override != nil && *override > 0 {
		sum.WriteQPSSource = WriteQPSSourceOverride
		sum.DesignWriteQPS = round1(*override)
		return
	}
	if hasSnapRate {
		sum.WriteQPSSource = WriteQPSSourceSnapshots
		design := math.Max(peakSnap, avgSnap*1.5)
		sum.DesignWriteQPS = round1(design)
		return
	}
	if hasBurstRate {
		sum.WriteQPSSource = WriteQPSSourceCSBurst
		sum.DesignWriteQPS = round1(burstRate * 1.5)
		return
	}

	// Unobserved (instant duration=0s capture without --expected-write-qps):
	// choose a reasonable baseline write-rate tier from total dataset size.
	sum.WriteQPSSource = WriteQPSSourceUnobserved
	const giB = int64(1 << 30)
	switch {
	case sum.TotalLogicalBSONBytes >= 500*giB || sum.TotalDocuments >= 250_000_000:
		sum.DesignWriteQPS = 5000
	case sum.TotalLogicalBSONBytes >= 100*giB || sum.TotalDocuments >= 50_000_000:
		sum.DesignWriteQPS = 2000
	case sum.TotalLogicalBSONBytes >= 10*giB || sum.TotalDocuments >= 5_000_000:
		sum.DesignWriteQPS = 500
	default:
		sum.DesignWriteQPS = 100
	}
}

func computeSnapshotWriteRate(snaps []schema.NodeCounterSnapshot) (avgQPS, peakQPS, updFrac float64, ok bool) {
	if len(snaps) < 2 {
		return 0, 0, 0, false
	}

	// Prefer data-bearing primary snapshots (primary/shard-primary/standalone) so
	// sharded clusters with both mongos and shard-primary snapshots do not double-count
	// writes, and secondaries do not duplicate primary writes. Fall back to mongos only
	// when no data-bearing primaries exist, then to remaining snapshots as a last resort.
	hasDataPrimary := false
	hasMongos := false
	for _, s := range snaps {
		switch strings.ToLower(strings.TrimSpace(s.Role)) {
		case "primary", "shard-primary", "standalone":
			hasDataPrimary = true
		case "mongos":
			hasMongos = true
		}
	}
	roleEligible := func(rawRole string) bool {
		role := strings.ToLower(strings.TrimSpace(rawRole))
		switch {
		case hasDataPrimary:
			return role == "primary" || role == "shard-primary" || role == "standalone"
		case hasMongos:
			return role == "mongos"
		default:
			return true
		}
	}

	// Group ALL snapshots by NodeID in chronological order before filtering roles so a node
	// stepping down to secondary and later stepping back up never bridges replicated writes
	// across the intervening secondary interval.
	byNode := make(map[string][]schema.NodeCounterSnapshot)
	for _, s := range snaps {
		byNode[s.NodeID] = append(byNode[s.NodeID], s)
	}

	type shardWriteBucket struct {
		writes  int64
		updates int64
		secs    float64
		peak    float64
	}
	buckets := make(map[string]*shardWriteBucket)
	for _, list := range byNode {
		if len(list) < 2 {
			continue
		}
		sort.Slice(list, func(i, j int) bool { return list[i].Timestamp.Before(list[j].Timestamp) })
		maxGap := capturefile.AdaptiveSnapshotGap(list)

		for i := 1; i < len(list); i++ {
			prev, curr := list[i-1], list[i]
			if !roleEligible(prev.Role) || !roleEligible(curr.Role) {
				continue
			}
			dtDur := curr.Timestamp.Sub(prev.Timestamp)
			dt := dtDur.Seconds()
			if dt < 1.0 || (maxGap > 0 && dtDur > maxGap) {
				continue
			}
			// Skip across restarts where elapsed active duration before/after reboot is unknown.
			if curr.UptimeSeconds > 0 && prev.UptimeSeconds > 0 && curr.UptimeSeconds < prev.UptimeSeconds {
				continue
			}
			dDocIns := capturefile.PositiveCounterDelta(curr.DocInserted, prev.DocInserted, false)
			dDocUpd := capturefile.PositiveCounterDelta(curr.DocUpdated, prev.DocUpdated, false)
			dDocDel := capturefile.PositiveCounterDelta(curr.DocDeleted, prev.DocDeleted, false)
			docWrites := dDocIns + dDocUpd + dDocDel

			dOpIns := capturefile.PositiveCounterDelta(curr.OpInsert, prev.OpInsert, false)
			dOpUpd := capturefile.PositiveCounterDelta(curr.OpUpdate, prev.OpUpdate, false)
			dOpDel := capturefile.PositiveCounterDelta(curr.OpDelete, prev.OpDelete, false)
			opWrites := dOpIns + dOpUpd + dOpDel

			w := docWrites
			u := dDocUpd
			if opWrites > w {
				w = opWrites
				u = dOpUpd
			}

			// Aggregate replica-set failovers into a single shard bucket (time-weighted average
			// and max peak) rather than summing across former and current primaries.
			shardKey := strings.TrimSpace(curr.ShardID)
			if shardKey == "" {
				role := strings.ToLower(strings.TrimSpace(curr.Role))
				if role == "shard-primary" || (!hasDataPrimary && hasMongos) {
					shardKey = curr.NodeID
				}
			}
			b := buckets[shardKey]
			if b == nil {
				b = &shardWriteBucket{}
				buckets[shardKey] = b
			}
			b.writes += w
			b.updates += u
			b.secs += dt
			rate := float64(w) / dt
			if rate > b.peak {
				b.peak = rate
			}
		}
	}

	var totalAvg, totalPeak float64
	var totalWrites, totalUpdates int64
	for _, b := range buckets {
		if b.secs >= 1.0 {
			totalAvg += float64(b.writes) / b.secs
			totalPeak += b.peak
			totalWrites += b.writes
			totalUpdates += b.updates
			ok = true
		}
	}
	if !ok {
		return 0, 0, 0, false
	}
	if totalWrites > 0 {
		updFrac = float64(totalUpdates) / float64(totalWrites)
	}
	return totalAvg, totalPeak, updFrac, true
}

func computeBurstWriteRate(bursts []schema.ChangeStreamBurst) (rate, updFrac float64, ok bool) {
	var totalEvents, totalUpdRepl int
	var totalDur float64
	for _, b := range bursts {
		if b.DurationSeconds <= 0 {
			continue
		}
		totalEvents += b.TotalEvents
		totalUpdRepl += b.UpdateEvents + b.ReplaceEvents
		totalDur += b.DurationSeconds
	}
	if totalDur <= 0 {
		return 0, 0, false
	}
	rate = float64(totalEvents) / totalDur
	if totalEvents > 0 {
		updFrac = float64(totalUpdRepl) / float64(totalEvents)
	}
	return rate, updFrac, true
}

func round1(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) || math.Abs(v) >= 1e15 {
		return v
	}
	return math.Round(v*10) / 10
}
