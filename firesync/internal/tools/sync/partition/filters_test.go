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

package partition

import (
	"bytes"
	"fmt"
	"math"
	"testing"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/bsonutil"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/mongotest"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

func TestBuildTypeScopedPartitionFilters_StringAndNumericIDs(t *testing.T) {
	t.Run("string_quantiles", func(t *testing.T) {
		sampledIDs := make([]any, 1000)
		for i := 0; i < 1000; i++ {
			sampledIDs[i] = fmt.Sprintf("id_%04d", i)
		}

		filters := buildTypeScopedPartitionFilters(sampledIDs, 8, "string", "id_0000")
		if len(filters) != 8 {
			t.Fatalf("buildTypeScopedPartitionFilters() len = %d, want 8", len(filters))
		}

		type0, err := mongotest.GetBSONValue(filters[0], "_id", "$type")
		if err != nil || type0 != "string" {
			t.Fatalf("filter[0] $type = %v (err=%v), want %q", type0, err, "string")
		}
		val0, err := mongotest.GetBSONValue(filters[0], "_id", "$lt")
		if err != nil || val0 != "id_0125" {
			t.Errorf("filter[0] $lt = %v (err=%v), want %q", val0, err, "id_0125")
		}

		start1, err := mongotest.GetBSONValue(filters[1], "_id", "$gte")
		if err != nil {
			t.Fatal(err)
		}
		end1, err := mongotest.GetBSONValue(filters[1], "_id", "$lt")
		if err != nil {
			t.Fatal(err)
		}
		if start1 != "id_0125" || end1 != "id_0250" {
			t.Errorf("filter[1] bounds = [%v, %v), want [id_0125, id_0250)", start1, end1)
		}

		start7, err := mongotest.GetBSONValue(filters[7], "_id", "$gte")
		if err != nil || start7 != "id_0875" {
			t.Errorf("filter[7] $gte = %v (err=%v), want %q", start7, err, "id_0875")
		}
	})

	t.Run("numeric_quantiles", func(t *testing.T) {
		sampledIDs := make([]any, 12)
		for i := 0; i < 12; i++ {
			sampledIDs[i] = i * 10
		}

		filters := buildTypeScopedPartitionFilters(sampledIDs, 3, "number", 0)
		if len(filters) != 3 {
			t.Fatalf("buildTypeScopedPartitionFilters() len = %d, want 3", len(filters))
		}

		val0, err := mongotest.GetBSONValue(filters[0], "_id", "$lt")
		if err != nil || val0 != 40 {
			t.Errorf("filter[0] $lt = %v (err=%v), want 40", val0, err)
		}
		start1, err := mongotest.GetBSONValue(filters[1], "_id", "$gte")
		if err != nil {
			t.Fatalf("filter[1] $gte error = %v", err)
		}
		end1, err := mongotest.GetBSONValue(filters[1], "_id", "$lt")
		if err != nil {
			t.Fatalf("filter[1] $lt error = %v", err)
		}
		if start1 != 40 || end1 != 80 {
			t.Errorf("filter[1] bounds = [%v, %v), want [40, 80)", start1, end1)
		}
		start2, err := mongotest.GetBSONValue(filters[2], "_id", "$gte")
		if err != nil || start2 != 80 {
			t.Errorf("filter[2] $gte = %v (err=%v), want 80", start2, err)
		}
	})
}

func TestBuildQuantileBoundaries_NoRemainderSkewAndDedup(t *testing.T) {
	sampledIDs := make([]any, 1000)
	for i := 0; i < 1000; i++ {
		sampledIDs[i] = i
	}

	boundaries := buildQuantileBoundaries(sampledIDs, 64)
	if len(boundaries) != 63 {
		t.Fatalf("buildQuantileBoundaries() len = %d, want 63", len(boundaries))
	}

	prev := 0
	for i, b := range boundaries {
		cur := b.(int)
		span := cur - prev
		if span < 15 || span > 16 {
			t.Fatalf("slice %d span = %d (bounds [%d, %d)), want 15 or 16", i, span, prev, cur)
		}
		prev = cur
	}
	lastSpan := 1000 - prev
	if lastSpan < 15 || lastSpan > 16 {
		t.Fatalf("final slice span = %d, want 15 or 16", lastSpan)
	}

	dupSample := []any{"a", "a", "a", "b", "b", "b", "c", "c", "c"}
	dupFilters := buildTypeScopedPartitionFilters(dupSample, 10, "string", "a")
	if len(dupFilters) != 3 {
		t.Fatalf("buildTypeScopedPartitionFilters(dupSample) len = %d, want 3", len(dupFilters))
	}
}

func TestMergeAndDeduplicateSamples_MixedInt64Float64Transitivity(t *testing.T) {
	// Above 2^53 (9007199254740992), int64(9007199254740993) must sort strictly after
	// float64(9007199254740992.0) and int64(9007199254740992), while equal values deduplicate.
	merged := mergeAndDeduplicateSamples(
		int64(9007199254740993),
		[]any{float64(9007199254740992.0), int64(9007199254740992)},
		int64(9007199254740995),
	)
	if len(merged) != 3 {
		t.Fatalf("mergeAndDeduplicateSamples() len = %d (%v), want 3", len(merged), merged)
	}
	for i := 1; i < len(merged); i++ {
		cmpVal, err := bsonutil.Compare(merged[i-1], merged[i])
		if err != nil || cmpVal >= 0 {
			t.Fatalf("merged[%d]=%v (%T) not strictly less than merged[%d]=%v (%T)", i-1, merged[i-1], merged[i-1], i, merged[i], merged[i])
		}
	}
}

func TestBuildSingleTypeFallbackSlices_PreservesInteriorAnchors(t *testing.T) {
	// Outlier from 2020 + 59 anchors inside a recent 2026 burst, requesting 128 splits (> len(merged)).
	// Subdividing existing intervals must keep burst density instead of reverting to linear [2020..2026].
	oldOID := mongotest.MustMakeOID(t, 1577836800, "1111111111", 1) // 2020-01-01
	const burstStartSec uint32 = 1770000000
	samples := make([]any, 0, 60)
	for i := 0; i < 59; i++ {
		samples = append(samples, mongotest.MustMakeOID(t, burstStartSec+uint32(i*60), "1111111111", uint32(i+1)))
	}
	maxOID := mongotest.MustMakeOID(t, burstStartSec+60*60, "1111111111", 999)

	splits := emitTypeScopedRangeFilters(
		[]typeBounds{{bsonType: bsonutil.TypeObjectID, minKey: oldOID, maxKey: maxOID}},
		map[bsonutil.Type][]any{bsonutil.TypeObjectID: samples},
		map[bsonutil.Type]int{bsonutil.TypeObjectID: 128},
	)
	if len(splits) != 128 {
		t.Fatalf("emitTypeScopedRangeFilters(skewed ObjectId fallback) len = %d, want 128", len(splits))
	}

	burstFloor := mongotest.MustMakeOID(t, burstStartSec, "1111111111", 0)
	burstSplits := 0
	var prevOID primitive.ObjectID
	for i, s := range splits {
		if gteVal, err := mongotest.GetBSONValue(s, "_id", "$gte"); err == nil {
			oid := gteVal.(primitive.ObjectID)
			if i > 1 && bytes.Compare(oid[:], prevOID[:]) <= 0 {
				t.Fatalf("split %d $gte %s not strictly greater than previous %s", i, oid.Hex(), prevOID.Hex())
			}
			prevOID = oid
			if bytes.Compare(oid[:], burstFloor[:]) >= 0 {
				burstSplits++
			}
		}
	}
	if burstSplits < 100 {
		t.Errorf("burstSplits = %d, want >= 100 (interior burst anchors must not be discarded)", burstSplits)
	}

	// Verify the same interior-anchor preservation for Number, Date, and Timestamp.
	numAnchors := []any{int64(1), int64(1_000_000), int64(1_000_100), int64(1_000_200)}
	numSplits := buildSingleTypeFallbackSlices(bsonutil.TypeNumber, int64(1), int64(1_000_200), numAnchors, 6)
	if len(numSplits) != 6 {
		t.Fatalf("buildSingleTypeFallbackSlices(number) len = %d, want 6", len(numSplits))
	}
	highNumSplits := 0
	for _, s := range numSplits {
		if gteVal, err := mongotest.GetBSONValue(s, "_id", "$gte"); err == nil {
			if v, ok := bsonutil.ToInt64(gteVal); ok && v >= 1_000_000 {
				highNumSplits++
			}
		}
	}
	if highNumSplits < 4 {
		t.Errorf("highNumSplits = %d, want >= 4 (must preserve high cluster anchors)", highNumSplits)
	}

	dateAnchors := []any{primitive.DateTime(1000), primitive.DateTime(1_000_000_000), primitive.DateTime(1_000_001_000)}
	dateSplits := buildSingleTypeFallbackSlices(bsonutil.TypeDate, dateAnchors[0], dateAnchors[2], dateAnchors, 4)
	if len(dateSplits) != 4 {
		t.Fatalf("buildSingleTypeFallbackSlices(date) len = %d, want 4", len(dateSplits))
	}
	if gteVal, err := mongotest.GetBSONValue(dateSplits[2], "_id", "$gte"); err != nil || gteVal != primitive.DateTime(1_000_000_000) {
		t.Errorf("dateSplits[2] $gte = %v (err=%v), want exact anchor 1000000000", gteVal, err)
	}

	tsAnchors := []any{primitive.Timestamp{T: 10, I: 1}, primitive.Timestamp{T: 1_000_000, I: 1}, primitive.Timestamp{T: 1_000_100, I: 1}}
	tsSplits := buildSingleTypeFallbackSlices(bsonutil.TypeTimestamp, tsAnchors[0], tsAnchors[2], tsAnchors, 4)
	if len(tsSplits) != 4 {
		t.Fatalf("buildSingleTypeFallbackSlices(timestamp) len = %d, want 4", len(tsSplits))
	}
	if gteVal, err := mongotest.GetBSONValue(tsSplits[2], "_id", "$gte"); err != nil || gteVal != (primitive.Timestamp{T: 1_000_000, I: 1}) {
		t.Errorf("tsSplits[2] $gte = %v (err=%v), want exact anchor {T:1000000 I:1}", gteVal, err)
	}

	boolSplits := buildSingleTypeFallbackSlices(bsonutil.TypeBool, false, true, nil, 1)
	if len(boolSplits) != 1 {
		t.Fatalf("buildSingleTypeFallbackSlices(bool) len = %d, want 1", len(boolSplits))
	}
}

func TestProbedNumberSlices_ContiguousAndExactInt64(t *testing.T) {
	minLarge := int64(1<<53) + 1
	maxLarge := int64(1<<53) + 101
	slices := createProbedNumberSlices(minLarge, maxLarge, 4)
	if len(slices) != 4 {
		t.Fatalf("createProbedNumberSlices() len = %d, want 4", len(slices))
	}

	for i, s := range slices {
		if _, modErr := mongotest.GetBSONValue(s, "_id", "$mod"); modErr == nil {
			t.Fatalf("slice %d unexpectedly used $mod: %v", i, s)
		}
	}

	end0, err := mongotest.GetBSONValue(slices[0], "_id", "$lt")
	if err != nil {
		t.Fatalf("missing $lt on slice 0: %v", err)
	}
	if end0 != minLarge+25 {
		t.Errorf("slice[0] $lt = %v (%T), want exact int64 %d", end0, end0, minLarge+25)
	}

	extreme := createProbedNumberSlices(int64(math.MinInt64), int64(math.MaxInt64), 4)
	if len(extreme) != 4 {
		t.Fatalf("createProbedNumberSlices(MinInt64, MaxInt64) len = %d, want 4", len(extreme))
	}

	infSlices := createProbedNumberSlices(math.Inf(-1), math.Inf(1), 8)
	if len(infSlices) != 1 {
		t.Fatalf("createProbedNumberSlices(-Inf, +Inf) len = %d, want 1", len(infSlices))
	}
}
