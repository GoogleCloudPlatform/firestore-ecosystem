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

package capturefile

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

const (
	defaultMaxSessionGap   = 15 * time.Minute
	maxMergedQuerySamples  = 2000
	defaultPollGapMultiple = 10
)

// OpDeltaTotals holds cumulative serverStatus operation and document counter deltas
// summed across contiguous snapshot intervals (ignoring offline gaps between sessions).
type OpDeltaTotals struct {
	InsertOps    int64
	QueryOps     int64
	UpdateOps    int64
	DeleteOps    int64
	GetMoreOps   int64
	DocsReturned int64
	DocsInserted int64
	DocsUpdated  int64
	DocsDeleted  int64
}

func maxGapForPollInterval(pollInterval time.Duration) time.Duration {
	if pollInterval <= 0 {
		return defaultMaxSessionGap
	}
	scaled := pollInterval * defaultPollGapMultiple
	if scaled > defaultMaxSessionGap {
		return scaled
	}
	return defaultMaxSessionGap
}

// ObservedDuration computes the active wall-clock capture duration covered by snapshots.
// It groups snapshots by NodeID, sums consecutive intervals <= maxGap (so offline pauses
// between resumed sessions are not counted as captured time), and returns the maximum
// active duration across nodes.
func ObservedDuration(snapshots []schema.NodeCounterSnapshot, pollInterval time.Duration) time.Duration {
	if len(snapshots) < 2 {
		return 0
	}
	maxGap := maxGapForPollInterval(pollInterval)
	byNode := make(map[string][]schema.NodeCounterSnapshot)
	for _, s := range snapshots {
		if s.Timestamp.IsZero() {
			continue
		}
		byNode[s.NodeID] = append(byNode[s.NodeID], s)
	}
	var maxDur time.Duration
	for _, list := range byNode {
		if len(list) < 2 {
			continue
		}
		sort.Slice(list, func(i, j int) bool {
			return list[i].Timestamp.Before(list[j].Timestamp)
		})
		var nodeDur time.Duration
		for i := 1; i < len(list); i++ {
			dt := list[i].Timestamp.Sub(list[i-1].Timestamp)
			if dt > 0 && dt <= maxGap {
				nodeDur += dt
			}
		}
		if nodeDur > maxDur {
			maxDur = nodeDur
		}
	}
	return maxDur
}

// PositiveCounterDelta computes the non-negative delta between consecutive monotonic
// serverStatus counter values, treating a node restart (lower uptime) as resetting from 0.
func PositiveCounterDelta(cur, prev int64, restarted bool) int64 {
	if restarted {
		if cur > 0 {
			return cur
		}
		return 0
	}
	if cur > prev {
		return cur - prev
	}
	return 0
}

// SnapshotWindowSummary summarizes active capture window duration, observed read/write ops,
// and observed node IDs across serverStatus snapshots while excluding cross-session offline gaps.
type SnapshotWindowSummary struct {
	WindowSeconds float64
	ReadOps       int64
	WriteOps      int64
	NodesObserved []string
}

// AdaptiveSnapshotGap infers the maximum contiguous inter-snapshot interval for one
// node's sorted snapshot series, returning 0 for 2-snapshot series so their single span
// is preserved, and max(15m, 10*lowerMedianStep) for >= 3 snapshots.
func AdaptiveSnapshotGap(list []schema.NodeCounterSnapshot) time.Duration {
	if len(list) < 3 {
		return 0
	}
	dts := make([]time.Duration, 0, len(list)-1)
	for i := 1; i < len(list); i++ {
		if list[i-1].Timestamp.IsZero() || list[i].Timestamp.IsZero() {
			continue
		}
		if dt := list[i].Timestamp.Sub(list[i-1].Timestamp); dt > 0 {
			dts = append(dts, dt)
		}
	}
	if len(dts) == 0 {
		return defaultMaxSessionGap
	}
	sort.Slice(dts, func(i, j int) bool { return dts[i] < dts[j] })
	// Use the lower median step so a single short finalization interval on --poll-interval > 15m
	// captures never drags maxGap down to 15m, while a single long offline gap still sits above it.
	return maxGapForPollInterval(dts[(len(dts)-1)/2])
}

// SummarizeSnapshotWindow computes active capture duration, observed read/write ops, and
// sorted node IDs from snapshots. For multi-snapshot captures (>= 3 points per node), it
// skips cross-session offline pauses exceeding max(15m, 10*medianStep); 2-snapshot captures
// preserve their full single interval.
func SummarizeSnapshotWindow(snapshots []schema.NodeCounterSnapshot) SnapshotWindowSummary {
	var out SnapshotWindowSummary
	if len(snapshots) == 0 {
		return out
	}
	nodeSet := make(map[string]bool)
	byNode := make(map[string][]schema.NodeCounterSnapshot)
	for _, s := range snapshots {
		if s.NodeID != "" {
			nodeSet[s.NodeID] = true
		}
		byNode[s.NodeID] = append(byNode[s.NodeID], s)
	}
	for n := range nodeSet {
		out.NodesObserved = append(out.NodesObserved, n)
	}
	sort.Strings(out.NodesObserved)

	if len(snapshots) < 2 {
		return out
	}
	var maxDur time.Duration
	for _, list := range byNode {
		if len(list) < 2 {
			continue
		}
		sort.Slice(list, func(i, j int) bool {
			return list[i].Timestamp.Before(list[j].Timestamp)
		})
		maxGap := AdaptiveSnapshotGap(list)
		var nodeDur time.Duration
		for i := 1; i < len(list); i++ {
			prev, cur := list[i-1], list[i]
			if !prev.Timestamp.IsZero() && !cur.Timestamp.IsZero() {
				dt := cur.Timestamp.Sub(prev.Timestamp)
				if dt <= 0 || (maxGap > 0 && dt > maxGap) {
					continue
				}
				nodeDur += dt
			}
			restarted := cur.UptimeSeconds < prev.UptimeSeconds
			out.ReadOps += PositiveCounterDelta(cur.OpQuery, prev.OpQuery, restarted) +
				PositiveCounterDelta(cur.OpGetMore, prev.OpGetMore, restarted)
			out.WriteOps += PositiveCounterDelta(cur.OpInsert, prev.OpInsert, restarted) +
				PositiveCounterDelta(cur.OpUpdate, prev.OpUpdate, restarted) +
				PositiveCounterDelta(cur.OpDelete, prev.OpDelete, restarted)
		}
		if nodeDur > maxDur {
			maxDur = nodeDur
		}
	}
	out.WindowSeconds = maxDur.Seconds()
	return out
}

// ObservedOpTotals sums cumulative per-node serverStatus counter deltas across contiguous
// snapshot intervals (skipping cross-session gaps > maxGap and handling node restarts).
func ObservedOpTotals(snapshots []schema.NodeCounterSnapshot, pollInterval time.Duration) OpDeltaTotals {
	var out OpDeltaTotals
	if len(snapshots) < 2 {
		return out
	}
	maxGap := maxGapForPollInterval(pollInterval)
	byNode := make(map[string][]schema.NodeCounterSnapshot)
	for _, s := range snapshots {
		byNode[s.NodeID] = append(byNode[s.NodeID], s)
	}
	for _, list := range byNode {
		if len(list) < 2 {
			continue
		}
		sort.Slice(list, func(i, j int) bool {
			return list[i].Timestamp.Before(list[j].Timestamp)
		})
		for i := 1; i < len(list); i++ {
			prev, cur := list[i-1], list[i]
			if !prev.Timestamp.IsZero() && !cur.Timestamp.IsZero() {
				dt := cur.Timestamp.Sub(prev.Timestamp)
				if dt <= 0 || dt > maxGap {
					continue
				}
			}
			restarted := cur.UptimeSeconds < prev.UptimeSeconds
			out.InsertOps += PositiveCounterDelta(cur.OpInsert, prev.OpInsert, restarted)
			out.QueryOps += PositiveCounterDelta(cur.OpQuery, prev.OpQuery, restarted)
			out.UpdateOps += PositiveCounterDelta(cur.OpUpdate, prev.OpUpdate, restarted)
			out.DeleteOps += PositiveCounterDelta(cur.OpDelete, prev.OpDelete, restarted)
			out.GetMoreOps += PositiveCounterDelta(cur.OpGetMore, prev.OpGetMore, restarted)
			out.DocsReturned += PositiveCounterDelta(cur.DocReturned, prev.DocReturned, restarted)
			out.DocsInserted += PositiveCounterDelta(cur.DocInserted, prev.DocInserted, restarted)
			out.DocsUpdated += PositiveCounterDelta(cur.DocUpdated, prev.DocUpdated, restarted)
			out.DocsDeleted += PositiveCounterDelta(cur.DocDeleted, prev.DocDeleted, restarted)
		}
	}
	return out
}

// DefaultCheckpointPath derives the automatic append-only JSONL checkpoint sidecar path
// for a given capture output path (e.g. "workload_capture.json" -> "workload_capture.checkpoint.jsonl").
func DefaultCheckpointPath(outputPath string) string {
	trimmed := strings.TrimSpace(outputPath)
	if trimmed == "" {
		return ""
	}
	clean := filepath.Clean(trimmed)
	if strings.HasSuffix(strings.ToLower(clean), ".json") {
		return clean[:len(clean)-len(".json")] + ".checkpoint.jsonl"
	}
	return clean + ".checkpoint.jsonl"
}

// LoadExistingCapture inspects checkpointPath and outputPath for an existing non-empty
// prior capture to resume from. When both exist and parse cleanly, it selects whichever
// covers more active observed duration (tie-breaking on snapshot count, preferring checkpointPath).
func LoadExistingCapture(checkpointPath, outputPath string, pollInterval time.Duration, stderr io.Writer) (*schema.WorkloadCapture, string, time.Duration) {
	if stderr == nil {
		stderr = io.Discard
	}
	type candidate struct {
		path string
		cap  *schema.WorkloadCapture
		dur  time.Duration
	}
	tryLoad := func(rawPath string) *candidate {
		if rawPath == "" {
			return nil
		}
		clean := filepath.Clean(rawPath)
		fi, err := os.Stat(clean)
		if err != nil || fi.IsDir() || fi.Size() == 0 {
			return nil
		}
		c, err := Load(clean, stderr)
		if err != nil || c == nil {
			if err != nil {
				fmt.Fprintf(stderr, "[firesync assess] note: ignoring existing file %s (%v); starting fresh capture\n", clean, err)
			}
			return nil
		}
		if c.SchemaVersion == "" && len(c.Snapshots) == 0 && len(c.Collections) == 0 && len(c.ChangeStreamBursts) == 0 {
			return nil
		}
		return &candidate{
			path: clean,
			cap:  c,
			dur:  ObservedDuration(c.Snapshots, pollInterval),
		}
	}

	cpCand := tryLoad(checkpointPath)
	outCand := tryLoad(outputPath)
	if cpCand == nil && outCand == nil {
		return nil, "", 0
	}
	if cpCand == nil {
		return outCand.cap, outCand.path, outCand.dur
	}
	if outCand == nil {
		return cpCand.cap, cpCand.path, cpCand.dur
	}
	if outCand.dur > cpCand.dur || (outCand.dur == cpCand.dur && len(outCand.cap.Snapshots) > len(cpCand.cap.Snapshots)) {
		return outCand.cap, outCand.path, outCand.dur
	}
	return cpCand.cap, cpCand.path, cpCand.dur
}

// MergeCaptures additively combines prior and current WorkloadCapture sessions into a single
// mongo-capture/1.0 document, preserving all snapshots, Change Stream bursts, query profile
// counts, per-collection observed ops, and warnings across resumed runs.
func MergeCaptures(prior, current *schema.WorkloadCapture) *schema.WorkloadCapture {
	if prior == nil {
		return current
	}
	if current == nil {
		return prior
	}
	out := *current
	if out.SchemaVersion == "" {
		out.SchemaVersion = prior.SchemaVersion
	}
	if out.ToolVersion == "" {
		out.ToolVersion = prior.ToolVersion
	}
	if out.GeneratedAt.IsZero() {
		out.GeneratedAt = prior.GeneratedAt
	}
	if out.Label == "" {
		out.Label = prior.Label
	}
	if out.WindowWeightHours == 0 {
		out.WindowWeightHours = prior.WindowWeightHours
	}
	out.Anonymized = prior.Anonymized || current.Anonymized
	out.CompatibilityCollected = prior.CompatibilityCollected || current.CompatibilityCollected
	out.Cluster = mergeClusterMetadata(prior.Cluster, current.Cluster)
	out.Collections = mergeCollectionsWithMode(prior.Collections, current.Collections, prior.CompatibilityCollected, current.CompatibilityCollected, true)
	out.Snapshots = mergeSnapshots(prior.Snapshots, current.Snapshots)
	out.ChangeStreamBursts = mergeChangeStreamBursts(prior.ChangeStreamBursts, current.ChangeStreamBursts)
	out.ChangeStreamUsage = mergeChangeStreamUsage(prior.ChangeStreamUsage, current.ChangeStreamUsage)
	out.QueryProfile = mergeQueryProfiles(prior.QueryProfile, current.QueryProfile)
	if out.SourceScan == nil {
		out.SourceScan = prior.SourceScan
	}
	out.Warnings = mergeUniqueStrings(prior.Warnings, current.Warnings)
	return &out
}

func mergeSnapshots(prior, current []schema.NodeCounterSnapshot) []schema.NodeCounterSnapshot {
	if len(prior) == 0 {
		return current
	}
	if len(current) == 0 {
		return prior
	}
	type snapKey struct {
		nodeID string
		tsNano int64
	}
	seen := make(map[snapKey]bool, len(prior)+len(current))
	out := make([]schema.NodeCounterSnapshot, 0, len(prior)+len(current))
	for _, s := range prior {
		k := snapKey{nodeID: s.NodeID, tsNano: s.Timestamp.UnixNano()}
		if !seen[k] {
			seen[k] = true
			out = append(out, s)
		}
	}
	for _, s := range current {
		k := snapKey{nodeID: s.NodeID, tsNano: s.Timestamp.UnixNano()}
		if !seen[k] {
			seen[k] = true
			out = append(out, s)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].Timestamp.Equal(out[j].Timestamp) {
			return out[i].Timestamp.Before(out[j].Timestamp)
		}
		return out[i].NodeID < out[j].NodeID
	})
	return out
}

func mergeChangeStreamBursts(prior, current []schema.ChangeStreamBurst) []schema.ChangeStreamBurst {
	if len(prior) == 0 {
		return current
	}
	if len(current) == 0 {
		return prior
	}
	type burstKey struct {
		startedNano int64
		totalEvents int
		durMillis   int64
	}
	seen := make(map[burstKey]bool, len(prior)+len(current))
	out := make([]schema.ChangeStreamBurst, 0, len(prior)+len(current))
	for _, b := range prior {
		k := burstKey{startedNano: b.StartedAt.UnixNano(), totalEvents: b.TotalEvents, durMillis: int64(b.DurationSeconds * 1000)}
		if !seen[k] {
			seen[k] = true
			out = append(out, b)
		}
	}
	for _, b := range current {
		k := burstKey{startedNano: b.StartedAt.UnixNano(), totalEvents: b.TotalEvents, durMillis: int64(b.DurationSeconds * 1000)}
		if !seen[k] {
			seen[k] = true
			out = append(out, b)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].StartedAt.Before(out[j].StartedAt)
	})
	return out
}

func mergeCollectionsWithMode(prior, current []schema.CollectionCapture, priorCompat, currentCompat, additive bool) []schema.CollectionCapture {
	if len(prior) == 0 {
		return current
	}
	if len(current) == 0 {
		return prior
	}
	idxByNS := make(map[string]int, len(prior))
	out := make([]schema.CollectionCapture, len(prior))
	copy(out, prior)
	for i, c := range out {
		idxByNS[c.Database+"."+c.Collection] = i
	}
	mergeOp := func(cur, prev int64) int64 {
		if additive {
			return cur + prev
		}
		if cur == 0 && prev > 0 {
			return prev
		}
		return cur
	}
	for _, c := range current {
		ns := c.Database + "." + c.Collection
		if pos, ok := idxByNS[ns]; ok {
			prev := out[pos]
			c.ObservedReadOps = mergeOp(c.ObservedReadOps, prev.ObservedReadOps)
			c.ObservedWriteOps = mergeOp(c.ObservedWriteOps, prev.ObservedWriteOps)
			c.ObservedInsertOps = mergeOp(c.ObservedInsertOps, prev.ObservedInsertOps)
			c.ObservedUpdateOps = mergeOp(c.ObservedUpdateOps, prev.ObservedUpdateOps)
			c.ObservedDeleteOps = mergeOp(c.ObservedDeleteOps, prev.ObservedDeleteOps)
			c.ShardDistribution = mergeShardDistributionsWithMode(prev.ShardDistribution, c.ShardDistribution, additive)
			preservePriorDocAndCompatMetrics(&c, prev, priorCompat, currentCompat)
			if len(c.IndexUpdateFreq) == 0 && len(prev.IndexUpdateFreq) > 0 {
				c.IndexUpdateFreq = prev.IndexUpdateFreq
			}
			c.HasPreAndPostImages = c.HasPreAndPostImages || prev.HasPreAndPostImages
			c.HasValidator = c.HasValidator || prev.HasValidator
			c.HasCollation = c.HasCollation || prev.HasCollation
			c.IsClustered = c.IsClustered || prev.IsClustered
			c.HasReservedName = c.HasReservedName || prev.HasReservedName
			c.IsGridFS = c.IsGridFS || prev.IsGridFS
			out[pos] = c
		} else {
			idxByNS[ns] = len(out)
			out = append(out, c)
		}
	}
	return out
}

func preservePriorDocAndCompatMetrics(dst *schema.CollectionCapture, prev schema.CollectionCapture, priorCompat, currentCompat bool) {
	if len(dst.DocSamples) == 0 && len(prev.DocSamples) > 0 {
		dst.DocSamples = prev.DocSamples
		dst.SampledDocs = prev.SampledDocs
		dst.MaxSampledBSONBytes = prev.MaxSampledBSONBytes
		dst.MaxNestingDepth = prev.MaxNestingDepth
		dst.MaxFieldNameBytes = prev.MaxFieldNameBytes
		dst.MaxFieldPathBytes = prev.MaxFieldPathBytes
		dst.MaxFieldValueBytes = prev.MaxFieldValueBytes
		dst.EmptyFieldNameHits = prev.EmptyFieldNameHits
		dst.InvalidUTF8FieldHits = prev.InvalidUTF8FieldHits
		dst.DunderFieldNameHits = prev.DunderFieldNameHits
		dst.DBRefHits = prev.DBRefHits
		dst.NestedLongFieldNameHits = prev.NestedLongFieldNameHits
		dst.ReservedFieldNameHits = prev.ReservedFieldNameHits
		dst.InvalidCompositeIDHits = prev.InvalidCompositeIDHits
		dst.OutOfRangeDateHits = prev.OutOfRangeDateHits
		dst.InvalidRegexOptionHits = prev.InvalidRegexOptionHits
		dst.BSONTypeCounts = prev.BSONTypeCounts
		dst.IDTypeCounts = prev.IDTypeCounts
		dst.MaxIDBytes = prev.MaxIDBytes
		dst.IDInvalidUTF8Hits = prev.IDInvalidUTF8Hits
		dst.IDDunderHits = prev.IDDunderHits
	} else if priorCompat && !currentCompat {
		if dst.DBRefHits == 0 {
			dst.DBRefHits = prev.DBRefHits
		}
		if dst.NestedLongFieldNameHits == 0 {
			dst.NestedLongFieldNameHits = prev.NestedLongFieldNameHits
		}
		if dst.ReservedFieldNameHits == 0 {
			dst.ReservedFieldNameHits = prev.ReservedFieldNameHits
		}
		if dst.InvalidCompositeIDHits == 0 {
			dst.InvalidCompositeIDHits = prev.InvalidCompositeIDHits
		}
		if dst.OutOfRangeDateHits == 0 {
			dst.OutOfRangeDateHits = prev.OutOfRangeDateHits
		}
		if dst.InvalidRegexOptionHits == 0 {
			dst.InvalidRegexOptionHits = prev.InvalidRegexOptionHits
		}
	}
	if len(prev.Indexes) > 0 && len(dst.Indexes) > 0 && priorCompat && !currentCompat {
		prevIdxByName := make(map[string]schema.IndexCapture, len(prev.Indexes))
		for _, idx := range prev.Indexes {
			prevIdxByName[idx.Name] = idx
		}
		for i := range dst.Indexes {
			if pidx, ok := prevIdxByName[dst.Indexes[i].Name]; ok {
				dst.Indexes[i].HasCollation = dst.Indexes[i].HasCollation || pidx.HasCollation
				dst.Indexes[i].HasStorageEngine = dst.Indexes[i].HasStorageEngine || pidx.HasStorageEngine
				dst.Indexes[i].HasDropDups = dst.Indexes[i].HasDropDups || pidx.HasDropDups
				dst.Indexes[i].IsAtlasSearch = dst.Indexes[i].IsAtlasSearch || pidx.IsAtlasSearch
			}
		}
	}
}

func weightedAvg(c1 int, a1 float64, c2 int, a2 float64) float64 {
	total := c1 + c2
	if total <= 0 {
		return 0
	}
	return (float64(c1)*a1 + float64(c2)*a2) / float64(total)
}

func mergeShardDistributionsWithMode(prior, current map[string]schema.ShardCollectionShare, additive bool) map[string]schema.ShardCollectionShare {
	if len(prior) == 0 {
		return current
	}
	if len(current) == 0 {
		return prior
	}
	mergeOp := func(cur, prev int64) int64 {
		if additive {
			return cur + prev
		}
		if cur == 0 && prev > 0 {
			return prev
		}
		return cur
	}
	out := make(map[string]schema.ShardCollectionShare, len(prior)+len(current))
	for sh, v := range prior {
		out[sh] = v
	}
	for sh, cur := range current {
		if prev, ok := out[sh]; ok {
			if cur.DocumentCount == 0 {
				cur.DocumentCount = prev.DocumentCount
			}
			if cur.LogicalBSONBytes == 0 {
				cur.LogicalBSONBytes = prev.LogicalBSONBytes
			}
			cur.ObservedReadOps = mergeOp(cur.ObservedReadOps, prev.ObservedReadOps)
			cur.ObservedWriteOps = mergeOp(cur.ObservedWriteOps, prev.ObservedWriteOps)
			cur.ObservedInsertOps = mergeOp(cur.ObservedInsertOps, prev.ObservedInsertOps)
			cur.ObservedUpdateOps = mergeOp(cur.ObservedUpdateOps, prev.ObservedUpdateOps)
			cur.ObservedDeleteOps = mergeOp(cur.ObservedDeleteOps, prev.ObservedDeleteOps)
		}
		out[sh] = cur
	}
	return out
}

func mergeDMLByColl(a, b map[string]schema.CollectionDMLStats) map[string]schema.CollectionDMLStats {
	if len(a) == 0 && len(b) == 0 {
		return nil
	}
	out := make(map[string]schema.CollectionDMLStats, len(a)+len(b))
	for k, v := range a {
		out[k] = v
	}
	for k, v := range b {
		cur := out[k]
		cur.DMLSampled += v.DMLSampled
		cur.NonIDFilterCount += v.NonIDFilterCount
		cur.UpdateSampled += v.UpdateSampled
		cur.UpdateNoOpCount += v.UpdateNoOpCount
		cur.ShrinkOps += v.ShrinkOps
		cur.KeysInsertedSum += v.KeysInsertedSum
		cur.KeysDeletedSum += v.KeysDeletedSum
		out[k] = cur
	}
	return out
}

func mergeIntMaps(a, b map[string]int) map[string]int {
	if len(a) == 0 && len(b) == 0 {
		return nil
	}
	out := make(map[string]int, len(a)+len(b))
	for k, v := range a {
		out[k] += v
	}
	for k, v := range b {
		out[k] += v
	}
	return out
}

func mergeQueryProfiles(a, b schema.QueryProfileCapture) schema.QueryProfileCapture {
	aEmpty := a.TotalSampledOps == 0 && a.DMLTotalSampled == 0 && len(a.OperatorsSeen) == 0 && len(a.CommandsSeen) == 0
	bEmpty := b.TotalSampledOps == 0 && b.DMLTotalSampled == 0 && len(b.OperatorsSeen) == 0 && len(b.CommandsSeen) == 0
	if aEmpty {
		return b
	}
	if bEmpty {
		return a
	}
	out := schema.QueryProfileCapture{
		Source:                   b.Source,
		TotalSampledOps:          a.TotalSampledOps + b.TotalSampledOps,
		PointLookupCount:         a.PointLookupCount + b.PointLookupCount,
		IXScanCount:              a.IXScanCount + b.IXScanCount,
		CollScanCount:            a.CollScanCount + b.CollScanCount,
		CountOnlyCount:           a.CountOnlyCount + b.CountOnlyCount,
		UnfilteredCountOnlyCount: a.UnfilteredCountOnlyCount + b.UnfilteredCountOnlyCount,
		DistinctScanCount:        a.DistinctScanCount + b.DistinctScanCount,
		TextSearchCount:          a.TextSearchCount + b.TextSearchCount,
		GeoSearchCount:           a.GeoSearchCount + b.GeoSearchCount,
		AvgIXScanKeysExamined:    weightedAvg(a.IXScanCount, a.AvgIXScanKeysExamined, b.IXScanCount, b.AvgIXScanKeysExamined),
		AvgIXScanDocsExamined:    weightedAvg(a.IXScanCount, a.AvgIXScanDocsExamined, b.IXScanCount, b.AvgIXScanDocsExamined),
		AvgCollScanDocs:          weightedAvg(a.CollScanCount, a.AvgCollScanDocs, b.CollScanCount, b.AvgCollScanDocs),
		AvgCountKeysExamined:     weightedAvg(max(0, a.CountOnlyCount-a.UnfilteredCountOnlyCount), a.AvgCountKeysExamined, max(0, b.CountOnlyCount-b.UnfilteredCountOnlyCount), b.AvgCountKeysExamined),
		AvgDistinctScanKeys:      weightedAvg(a.DistinctScanCount, a.AvgDistinctScanKeys, b.DistinctScanCount, b.AvgDistinctScanKeys),
		AvgTextSearchKeys:        weightedAvg(a.TextSearchCount, a.AvgTextSearchKeys, b.TextSearchCount, b.AvgTextSearchKeys),
		AvgTextSearchDocs:        weightedAvg(a.TextSearchCount, a.AvgTextSearchDocs, b.TextSearchCount, b.AvgTextSearchDocs),
		AvgTextSearchTerms:       weightedAvg(a.TextSearchCount, a.AvgTextSearchTerms, b.TextSearchCount, b.AvgTextSearchTerms),
		TextScoredFraction:       weightedAvg(a.TextSearchCount, a.TextScoredFraction, b.TextSearchCount, b.TextScoredFraction),
		AvgGeoSearchKeys:         weightedAvg(a.GeoSearchCount, a.AvgGeoSearchKeys, b.GeoSearchCount, b.AvgGeoSearchKeys),
		AvgGeoSearchDocs:         weightedAvg(a.GeoSearchCount, a.AvgGeoSearchDocs, b.GeoSearchCount, b.AvgGeoSearchDocs),
		DMLTotalSampled:          a.DMLTotalSampled + b.DMLTotalSampled,
		DMLNonIDFilterCount:      a.DMLNonIDFilterCount + b.DMLNonIDFilterCount,
		DMLIDInBulkCount:         a.DMLIDInBulkCount + b.DMLIDInBulkCount,
		AvgDMLNonIDKeys:          weightedAvg(a.DMLNonIDFilterCount, a.AvgDMLNonIDKeys, b.DMLNonIDFilterCount, b.AvgDMLNonIDKeys),
		AvgDMLNonIDDocs:          weightedAvg(a.DMLNonIDFilterCount, a.AvgDMLNonIDDocs, b.DMLNonIDFilterCount, b.AvgDMLNonIDDocs),
		DMLUpdateSampled:         a.DMLUpdateSampled + b.DMLUpdateSampled,
		DMLUpdateMatchedNoOp:     a.DMLUpdateMatchedNoOp + b.DMLUpdateMatchedNoOp,
		DMLUpdateUnmatched:       a.DMLUpdateUnmatched + b.DMLUpdateUnmatched,
		DMLUpdateUpserted:        a.DMLUpdateUpserted + b.DMLUpdateUpserted,
		DMLUpdateShrinkOps:       a.DMLUpdateShrinkOps + b.DMLUpdateShrinkOps,
		DMLUpdateArrayIncr:       a.DMLUpdateArrayIncr + b.DMLUpdateArrayIncr,
		AvgDMLKeysInserted:       weightedAvg(a.DMLKeyWriteSampled, a.AvgDMLKeysInserted, b.DMLKeyWriteSampled, b.AvgDMLKeysInserted),
		AvgDMLKeysDeleted:        weightedAvg(a.DMLKeyWriteSampled, a.AvgDMLKeysDeleted, b.DMLKeyWriteSampled, b.AvgDMLKeysDeleted),
		DMLKeyWriteSampled:       a.DMLKeyWriteSampled + b.DMLKeyWriteSampled,
		DMLFindAndModifyCount:    a.DMLFindAndModifyCount + b.DMLFindAndModifyCount,
		DMLFindAndModifyIDCount:  a.DMLFindAndModifyIDCount + b.DMLFindAndModifyIDCount,
		DMLDeleteSampled:         a.DMLDeleteSampled + b.DMLDeleteSampled,
		DMLDeleteNoOp:            a.DMLDeleteNoOp + b.DMLDeleteNoOp,
		SlowQueryLogOnly:         a.SlowQueryLogOnly && b.SlowQueryLogOnly,
		ProfileCollectionWrapped: a.ProfileCollectionWrapped || b.ProfileCollectionWrapped,
		OperatorsSeen:            mergeIntMaps(a.OperatorsSeen, b.OperatorsSeen),
		CommandsSeen:             mergeIntMaps(a.CommandsSeen, b.CommandsSeen),
		CommandOptionsSeen:       mergeIntMaps(a.CommandOptionsSeen, b.CommandOptionsSeen),
		CollScanNamespaces:       mergeUniqueStrings(a.CollScanNamespaces, b.CollScanNamespaces),
		ReadOpsByColl:            mergeIntMaps(a.ReadOpsByColl, b.ReadOpsByColl),
		WriteOpsByColl:           mergeIntMaps(a.WriteOpsByColl, b.WriteOpsByColl),
		DMLByColl:                mergeDMLByColl(a.DMLByColl, b.DMLByColl),
	}
	if out.Source == "" || out.Source == "none" {
		out.Source = a.Source
	}
	if len(a.QuerySamples) > 0 || len(b.QuerySamples) > 0 {
		combined := make([]schema.QueryScanSample, 0, min(maxMergedQuerySamples, len(a.QuerySamples)+len(b.QuerySamples)))
		combined = append(combined, a.QuerySamples...)
		if len(combined) < maxMergedQuerySamples {
			remain := maxMergedQuerySamples - len(combined)
			if len(b.QuerySamples) > remain {
				combined = append(combined, b.QuerySamples[:remain]...)
			} else {
				combined = append(combined, b.QuerySamples...)
			}
		} else if len(combined) > maxMergedQuerySamples {
			combined = combined[:maxMergedQuerySamples]
		}
		out.QuerySamples = combined
	}
	return out
}
