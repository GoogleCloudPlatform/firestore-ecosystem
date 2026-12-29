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

package mongotest

import (
	"context"
	"math/rand/v2"
	"sort"
	"testing"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/bsonutil"
	"go.mongodb.org/mongo-driver/bson"
)

// BTreeCollection simulates a MongoDB collection's _id_ B-tree index in memory
// using canonical BSON type and value comparison order, with deterministic
// sampling and fault-injection toggles for partitioning tests.
//
// IDs must remain sorted in canonical B-tree order (as produced by
// NewBTreeCollection), and all fields must be configured before concurrent
// Respond calls begin.
type BTreeCollection struct {
	IDs                []any
	FailStage2         bool
	FailSample         bool
	FailMidpointProbes bool
}

// NewBTreeCollection copies and sorts rawIDs in MongoDB canonical B-tree order.
func NewBTreeCollection(rawIDs []any, failSample, failMidpointProbes bool) *BTreeCollection {
	sorted := make([]any, len(rawIDs))
	copy(sorted, rawIDs)
	sort.SliceStable(sorted, func(i, j int) bool {
		return compareAnyBTreeOrder(sorted[i], sorted[j]) < 0
	})
	return &BTreeCollection{
		IDs:                sorted,
		FailSample:         failSample,
		FailMidpointProbes: failMidpointProbes,
	}
}

func compareAnyBTreeOrder(a, b any) int {
	rankA := bsonTypeRank(a)
	rankB := bsonTypeRank(b)
	if rankA != rankB {
		return rankA - rankB
	}
	aNaN := bsonutil.IsNaN(a)
	bNaN := bsonutil.IsNaN(b)
	if aNaN || bNaN {
		if aNaN && bNaN {
			return 0
		}
		if aNaN {
			return -1
		}
		return 1
	}
	cmpVal, err := bsonutil.Compare(a, b)
	if err != nil {
		return 0
	}
	return cmpVal
}

var btreeTypeOrder = bsonutil.DiscoverableTypes()

func bsonTypeRank(v any) int {
	t := bsonutil.TypeOf(v)
	for i, cand := range btreeTypeOrder {
		if cand == t {
			return i + 1
		}
	}
	return 100
}

// Respond emulates MongoDB count, find (endpoint/midpoint seeks), and aggregate
// ($sample and CountDocuments $group pipelines) commands against m.
func (m *BTreeCollection) Respond(dbName, cmdName string, cmd bson.Raw) bson.D {
	switch cmdName {
	case "count":
		return bson.D{
			{Key: "ok", Value: 1},
			{Key: "n", Value: int64(len(m.IDs))},
		}

	case "find":
		collName, _ := cmd.Lookup("find").StringValueOK()
		ns := dbName + "." + collName
		var filter bson.D
		if fVal, err := cmd.LookupErr("filter"); err == nil {
			_ = fVal.Unmarshal(&filter)
		}
		if m.FailMidpointProbes && IsMidpointProbeFilter(filter) {
			return CommandError(50, "MaxTimeMSExpired", "simulated midpoint probe timeout")
		}
		if m.FailStage2 && !IsMidpointProbeFilter(filter) {
			return CommandError(50, "MaxTimeMSExpired", "simulated stage 2 endpoint probe timeout")
		}

		sortDir := 1
		if sVal, err := cmd.LookupErr("sort", "_id"); err == nil {
			if d, ok := sVal.AsInt64OK(); ok && d < 0 {
				sortDir = -1
			}
		}

		batch := []bson.D{}
		if matched, ok := m.findExtremeMatching(filter, sortDir); ok {
			batch = append(batch, bson.D{{Key: "_id", Value: matched}})
		}
		return FirstBatchCursor(ns, batch)

	case "aggregate":
		collName, _ := cmd.Lookup("aggregate").StringValueOK()
		ns := dbName + "." + collName
		pipeline := ParsePipeline(cmd)
		if isCountAggregatePipeline(pipeline) {
			count := m.countMatchingPipeline(pipeline)
			if count == 0 {
				return FirstBatchCursor(ns, []bson.D{})
			}
			return FirstBatchCursor(ns, []bson.D{{{Key: "_id", Value: int32(1)}, {Key: "n", Value: count}}})
		}
		if m.FailSample {
			return CommandError(50, "MaxTimeMSExpired", "simulated $sample timeout")
		}
		sampleSize := extractSampleSizeFromPipeline(pipeline)
		sampled := m.deterministicSample(sampleSize)
		batch := make([]bson.D, len(sampled))
		for i, id := range sampled {
			batch[i] = bson.D{{Key: "_id", Value: id}}
		}
		return FirstBatchCursor(ns, batch)

	default:
		return bson.D{{Key: "ok", Value: 1}}
	}
}

// AssertExactPartitionCoverage fails t unless every seeded document in m matches
// strictly one split filter (zero drops, zero overlaps).
func (m *BTreeCollection) AssertExactPartitionCoverage(t testing.TB, splits []bson.D) {
	t.Helper()
	for idx, id := range m.IDs {
		matchedSplits := 0
		for _, f := range splits {
			ok, err := EvalIDFilter(id, f)
			if err != nil {
				t.Fatalf("EvalIDFilter(doc[%d], %v) failed: %v", idx, f, err)
			}
			if ok {
				matchedSplits++
			}
		}
		if matchedSplits != 1 {
			t.Fatalf("seed doc[%d] (_id=%v, %T) matched %d splits (want 1)", idx, id, id, matchedSplits)
		}
	}
}

// NewScanCursorHandler returns an OP_MSG Handler that serves full range-scan find
// cursors (and optional getMore errors) over ids while delegating limit=1 probes,
// counts, and aggregations to an in-memory BTreeCollection.
func NewScanCursorHandler(dbName, collName string, ids []any, failGetMore bool, onGetMore func()) Handler {
	store := NewBTreeCollection(ids, false, false)
	ns := dbName + "." + collName
	return func(_ context.Context, cmdName string, cmd bson.Raw, _ int) bson.D {
		switch cmdName {
		case "find":
			if limitVal, hasLimit := cmd.Lookup("limit").AsInt64OK(); !hasLimit || limitVal != 1 {
				var filter bson.D
				if fVal, err := cmd.LookupErr("filter"); err == nil {
					_ = fVal.Unmarshal(&filter)
				}
				batch := make([]bson.D, 0, len(store.IDs))
				for _, id := range store.IDs {
					if MatchesIDFilter(id, filter) {
						batch = append(batch, bson.D{{Key: "_id", Value: id}})
					}
				}
				if failGetMore {
					return bson.D{{Key: "ok", Value: 1}, {Key: "cursor", Value: bson.D{
						{Key: "id", Value: int64(42)}, {Key: "ns", Value: ns}, {Key: "firstBatch", Value: batch},
					}}}
				}
				return FirstBatchCursor(ns, batch)
			}
		case "getMore":
			if onGetMore != nil {
				onGetMore()
			}
			if failGetMore {
				return CommandError(43, "CursorNotFound", "simulated cursor error")
			}
		}
		return store.Respond(dbName, cmdName, cmd)
	}
}

func extractSampleSizeFromPipeline(pipeline []bson.D) int {
	for _, stage := range pipeline {
		for _, elem := range stage {
			if elem.Key == "$sample" {
				if sub, ok := elem.Value.(bson.D); ok {
					for _, sElem := range sub {
						if sElem.Key == "size" {
							if v, ok := bsonutil.ToInt64(sElem.Value); ok {
								return int(v)
							}
						}
					}
				}
			}
		}
	}
	return 0
}

func isCountAggregatePipeline(pipeline []bson.D) bool {
	for _, stage := range pipeline {
		for _, elem := range stage {
			if elem.Key == "$group" {
				return true
			}
		}
	}
	return false
}

func (m *BTreeCollection) countMatchingPipeline(pipeline []bson.D) int64 {
	var matchFilter bson.D
	var skip, limit int64
	hasLimit := false

	for _, stage := range pipeline {
		for _, elem := range stage {
			switch elem.Key {
			case "$match":
				if f, ok := elem.Value.(bson.D); ok {
					matchFilter = f
				}
			case "$skip":
				if v, ok := bsonutil.ToInt64(elem.Value); ok && v > 0 {
					skip = v
				}
			case "$limit":
				if v, ok := bsonutil.ToInt64(elem.Value); ok && v >= 0 {
					limit = v
					hasLimit = true
				}
			}
		}
	}

	if hasLimit && limit == 0 {
		return 0
	}

	var count int64
	var skipped int64
	for _, id := range m.IDs {
		if !MatchesIDFilter(id, matchFilter) {
			continue
		}
		if skipped < skip {
			skipped++
			continue
		}
		count++
		if hasLimit && count >= limit {
			break
		}
	}
	return count
}

func (m *BTreeCollection) deterministicSample(size int) []any {
	if size <= 0 || len(m.IDs) == 0 {
		return nil
	}
	if size >= len(m.IDs) {
		out := make([]any, len(m.IDs))
		copy(out, m.IDs)
		return out
	}

	rng := rand.New(rand.NewPCG(0xF15E594C, 0x20261116))
	perm := rng.Perm(len(m.IDs))[:size]
	sort.Ints(perm)
	out := make([]any, size)
	for i, idx := range perm {
		out[i] = m.IDs[idx]
	}
	return out
}

func (m *BTreeCollection) findExtremeMatching(filter bson.D, sortDir int) (any, bool) {
	if sortDir >= 0 {
		for _, id := range m.IDs {
			if MatchesIDFilter(id, filter) {
				return id, true
			}
		}
		return nil, false
	}
	for i := len(m.IDs) - 1; i >= 0; i-- {
		if MatchesIDFilter(m.IDs[i], filter) {
			return m.IDs[i], true
		}
	}
	return nil, false
}
