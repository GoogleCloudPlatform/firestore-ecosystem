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

package migration

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"go.mongodb.org/mongo-driver/bson"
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

		type0, err := getBSONValue(filters[0], "_id", "$type")
		if err != nil || type0 != "string" {
			t.Fatalf("filter[0] $type = %v (err=%v), want %q", type0, err, "string")
		}
		val0, err := getBSONValue(filters[0], "_id", "$lt")
		if err != nil || val0 != "id_0125" {
			t.Errorf("filter[0] $lt = %v (err=%v), want %q", val0, err, "id_0125")
		}

		start1, err := getBSONValue(filters[1], "_id", "$gte")
		if err != nil {
			t.Fatal(err)
		}
		end1, err := getBSONValue(filters[1], "_id", "$lt")
		if err != nil {
			t.Fatal(err)
		}
		if start1 != "id_0125" || end1 != "id_0250" {
			t.Errorf("filter[1] bounds = [%v, %v), want [id_0125, id_0250)", start1, end1)
		}

		start7, err := getBSONValue(filters[7], "_id", "$gte")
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

		val0, err := getBSONValue(filters[0], "_id", "$lt")
		if err != nil || val0 != 40 {
			t.Errorf("filter[0] $lt = %v (err=%v), want 40", val0, err)
		}
		start1, _ := getBSONValue(filters[1], "_id", "$gte")
		end1, _ := getBSONValue(filters[1], "_id", "$lt")
		if start1 != 40 || end1 != 80 {
			t.Errorf("filter[1] bounds = [%v, %v), want [40, 80)", start1, end1)
		}
		start2, _ := getBSONValue(filters[2], "_id", "$gte")
		if start2 != 80 {
			t.Errorf("filter[2] $gte = %v, want 80", start2)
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
		cmpVal, err := CompareBSONValues(merged[i-1], merged[i])
		if err != nil || cmpVal >= 0 {
			t.Fatalf("merged[%d]=%v (%T) not strictly less than merged[%d]=%v (%T)", i-1, merged[i-1], merged[i-1], i, merged[i], merged[i])
		}
	}
}

func TestObjectIDSplits_MidpointGapProbesAndInterpolation(t *testing.T) {
	makeOID := func(sec uint32, proc string, ctr uint32) primitive.ObjectID {
		oid, err := primitive.ObjectIDFromHex(fmt.Sprintf("%08x%s%06x", sec, proc, ctr&0xFFFFFF))
		if err != nil {
			t.Fatalf("ObjectIDFromHex failed: %v", err)
		}
		return oid
	}

	procs := []string{
		"1111111111", "2222222222", "3333333333", "4444444444", "5555555555",
		"6666666666", "7777777777", "8888888888", "9999999999", "aaaaaaaaaa",
	}
	minID := makeOID(1000, procs[0], 1)
	var sampled []primitive.ObjectID
	for i := 0; i < 20; i++ {
		sampled = append(sampled, makeOID(uint32(1000+i), procs[i%len(procs)], uint32(i+1)))
	}
	maxID := makeOID(5000, procs[9], 999)

	var tailTree []primitive.ObjectID
	for i := 0; i < 200; i++ {
		sec := uint32(4000 + i*5)
		tailTree = append(tailTree, makeOID(sec, procs[i%len(procs)], uint32(100+i)))
	}

	var midpointCalls int
	probeMidpoint := func(_ context.Context, lo, hi, midProbe primitive.ObjectID) (primitive.ObjectID, bool, error) {
		midpointCalls++
		for _, cand := range tailTree {
			if bytes.Compare(cand[:], midProbe[:]) >= 0 && bytes.Compare(cand[:], hi[:]) < 0 {
				return cand, true, nil
			}
		}
		for i := len(tailTree) - 1; i >= 0; i-- {
			cand := tailTree[i]
			if bytes.Compare(cand[:], lo[:]) > 0 && bytes.Compare(cand[:], midProbe[:]) < 0 {
				return cand, true, nil
			}
		}
		return primitive.NilObjectID, false, nil
	}

	initialPoints := sortAndDedupObjectIDs(append(append([]primitive.ObjectID{minID}, sampled...), maxID))
	refinedPoints, err := refineObjectIDGapsWithMidpointProbes(t.Context(), initialPoints, 16, probeMidpoint)
	if err != nil {
		t.Fatalf("refineObjectIDGapsWithMidpointProbes() unexpected error: %v", err)
	}
	anyRefined := make([]any, len(refinedPoints))
	for i, oid := range refinedPoints {
		anyRefined[i] = oid
	}
	splits := emitTypeScopedRangeFilters(
		[]typeBounds{{bsonType: BSONTypeObjectID, minKey: minID, maxKey: maxID}},
		map[BSONType][]any{BSONTypeObjectID: anyRefined},
		map[BSONType]int{BSONTypeObjectID: 16},
	)
	if len(splits) != 16 {
		t.Fatalf("emitTypeScopedRangeFilters() len = %d, want 16", len(splits))
	}
	if midpointCalls == 0 || midpointCalls > maxObjectIDGapProbes {
		t.Errorf("midpointCalls = %d, want in [1, %d]", midpointCalls, maxObjectIDGapProbes)
	}

	tailThreshold := makeOID(4000, "0000000000", 0)
	tailSplits := 0
	var prev primitive.ObjectID
	for i, f := range splits {
		if gteVal, err := getBSONValue(f, "_id", "$gte"); err == nil {
			oid := gteVal.(primitive.ObjectID)
			if i > 1 && bytes.Compare(oid[:], prev[:]) <= 0 {
				t.Fatalf("split %d $gte %s not strictly greater than previous %s", i, oid.Hex(), prev.Hex())
			}
			prev = oid
			if bytes.Compare(oid[:], tailThreshold[:]) >= 0 {
				tailSplits++
			}
		}
	}
	if tailSplits < 4 {
		t.Errorf("tailSplits = %d, want >= 4", tailSplits)
	}

	// Same-second, same-process interpolation fallback without samples bisects the 24-bit counter cleanly.
	sameSecLo := makeOID(1715000000, "9988776655", 1000)
	sameSecHi := makeOID(1715000000, "9988776655", 16000)
	sameSecSplits := emitTypeScopedRangeFilters(
		[]typeBounds{{bsonType: BSONTypeObjectID, minKey: sameSecLo, maxKey: sameSecHi}},
		nil,
		map[BSONType]int{BSONTypeObjectID: 6},
	)
	if len(sameSecSplits) != 6 {
		t.Fatalf("emitTypeScopedRangeFilters(sameSec) len = %d, want 6", len(sameSecSplits))
	}

	loOID, _ := primitive.ObjectIDFromHex("60000000ffffffffffffffff")
	hiOID, _ := primitive.ObjectIDFromHex("600000020000000000000001")
	midOID := interpolateObjectID(loOID, hiOID, 1, 2)
	if bytes.Compare(midOID[:], loOID[:]) <= 0 || bytes.Compare(midOID[:], hiOID[:]) >= 0 {
		t.Errorf("interpolateObjectID(%s, %s, 1/2) = %s; not strictly between bounds", loOID.Hex(), hiOID.Hex(), midOID.Hex())
	}

	// Regression check: even when $sample already returned >= 256 points, wide unprobed gaps
	// (> totalSpan / numSplits) continue bisecting across multiple midpoint probes instead of
	// exiting after the first found point.
	largeSample := make([]primitive.ObjectID, 0, 300)
	for i := 0; i < 299; i++ {
		largeSample = append(largeSample, makeOID(uint32(1000+i), procs[i%len(procs)], uint32(i+1)))
	}
	largeSample = append(largeSample, makeOID(50000, procs[0], 999))
	largeSample = sortAndDedupObjectIDs(largeSample)

	hiddenBursts := []primitive.ObjectID{
		makeOID(20000, procs[1], 10),
		makeOID(35000, procs[2], 20),
	}
	var largeSampleProbes int
	refinedLarge, err := refineObjectIDGapsWithMidpointProbes(t.Context(), largeSample, 8, func(_ context.Context, lo, hi, midProbe primitive.ObjectID) (primitive.ObjectID, bool, error) {
		largeSampleProbes++
		for _, cand := range hiddenBursts {
			if bytes.Compare(cand[:], midProbe[:]) >= 0 && bytes.Compare(cand[:], hi[:]) < 0 {
				return cand, true, nil
			}
		}
		for i := len(hiddenBursts) - 1; i >= 0; i-- {
			cand := hiddenBursts[i]
			if bytes.Compare(cand[:], lo[:]) > 0 && bytes.Compare(cand[:], midProbe[:]) < 0 {
				return cand, true, nil
			}
		}
		return primitive.NilObjectID, false, nil
	})
	if err != nil {
		t.Fatalf("refineObjectIDGapsWithMidpointProbes(largeSample) unexpected error: %v", err)
	}
	if largeSampleProbes < 3 {
		t.Errorf("largeSampleProbes = %d, want >= 3 to bisect multiple wide gaps when sample >= 256", largeSampleProbes)
	}
	if len(refinedLarge) != len(largeSample)+len(hiddenBursts) {
		t.Errorf("len(refinedLarge) = %d, want %d (both hidden bursts discovered)", len(refinedLarge), len(largeSample)+len(hiddenBursts))
	}

	// Uniform small/mixed ObjectId sample (<= 192 points) must early-exit with 0 probes
	// once len(points) >= numSplits*8 and no gap exceeds totalSpan/numSplits.
	uniformSmall := make([]primitive.ObjectID, 100)
	for i := 0; i < 100; i++ {
		uniformSmall[i] = makeOID(uint32(1000+i*10), procs[i%len(procs)], uint32(i+1))
	}
	var uniformSmallProbes int
	refinedSmall, err := refineObjectIDGapsWithMidpointProbes(t.Context(), uniformSmall, 4, func(_ context.Context, _, _, _ primitive.ObjectID) (primitive.ObjectID, bool, error) {
		uniformSmallProbes++
		return primitive.NilObjectID, false, nil
	})
	if err != nil {
		t.Fatalf("refineObjectIDGapsWithMidpointProbes(uniformSmall) unexpected error: %v", err)
	}
	if uniformSmallProbes != 0 {
		t.Errorf("uniformSmallProbes = %d, want 0 (early exit without 256-point floor)", uniformSmallProbes)
	}
	if len(refinedSmall) != len(uniformSmall) {
		t.Errorf("len(refinedSmall) = %d, want %d", len(refinedSmall), len(uniformSmall))
	}

	// Non-ErrNoDocuments DB errors during probing must abort Stage 4 immediately instead of continuing.
	var errProbeCalls int
	probeErr := errors.New("simulated MaxTimeMSExpired")
	_, gotProbeErr := refineObjectIDGapsWithMidpointProbes(t.Context(), initialPoints, 16, func(_ context.Context, _, _, _ primitive.ObjectID) (primitive.ObjectID, bool, error) {
		errProbeCalls++
		return primitive.NilObjectID, false, probeErr
	})
	if !errors.Is(gotProbeErr, probeErr) {
		t.Fatalf("refineObjectIDGapsWithMidpointProbes(error) err = %v, want %v", gotProbeErr, probeErr)
	}
	if errProbeCalls != 1 {
		t.Errorf("errProbeCalls = %d, want 1 (must stop on first DB error)", errProbeCalls)
	}
}

func TestBuildSingleTypeFallbackSlices_PreservesInteriorAnchors(t *testing.T) {
	makeOID := func(sec uint32, ctr uint32) primitive.ObjectID {
		oid, err := primitive.ObjectIDFromHex(fmt.Sprintf("%08x1111111111%06x", sec, ctr&0xFFFFFF))
		if err != nil {
			t.Fatalf("ObjectIDFromHex failed: %v", err)
		}
		return oid
	}

	// Outlier from 2020 + 59 anchors inside a recent 2026 burst, requesting 128 splits (> len(merged)).
	// Subdividing existing intervals must keep burst density instead of reverting to linear [2020..2026].
	oldOID := makeOID(1577836800, 1) // 2020-01-01
	const burstStartSec uint32 = 1770000000
	samples := make([]any, 0, 60)
	for i := 0; i < 59; i++ {
		samples = append(samples, makeOID(burstStartSec+uint32(i*60), uint32(i+1)))
	}
	maxOID := makeOID(burstStartSec+60*60, 999)

	splits := emitTypeScopedRangeFilters(
		[]typeBounds{{bsonType: BSONTypeObjectID, minKey: oldOID, maxKey: maxOID}},
		map[BSONType][]any{BSONTypeObjectID: samples},
		map[BSONType]int{BSONTypeObjectID: 128},
	)
	if len(splits) != 128 {
		t.Fatalf("emitTypeScopedRangeFilters(skewed ObjectId fallback) len = %d, want 128", len(splits))
	}

	burstFloor := makeOID(burstStartSec, 0)
	burstSplits := 0
	var prevOID primitive.ObjectID
	for i, s := range splits {
		if gteVal, err := getBSONValue(s, "_id", "$gte"); err == nil {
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
	numSplits := buildSingleTypeFallbackSlices(BSONTypeNumber, int64(1), int64(1_000_200), numAnchors, 6)
	if len(numSplits) != 6 {
		t.Fatalf("buildSingleTypeFallbackSlices(number) len = %d, want 6", len(numSplits))
	}
	highNumSplits := 0
	for _, s := range numSplits {
		if gteVal, err := getBSONValue(s, "_id", "$gte"); err == nil {
			if v, ok := toInt64(gteVal); ok && v >= 1_000_000 {
				highNumSplits++
			}
		}
	}
	if highNumSplits < 4 {
		t.Errorf("highNumSplits = %d, want >= 4 (must preserve high cluster anchors)", highNumSplits)
	}

	dateAnchors := []any{primitive.DateTime(1000), primitive.DateTime(1_000_000_000), primitive.DateTime(1_000_001_000)}
	dateSplits := buildSingleTypeFallbackSlices(BSONTypeDate, dateAnchors[0], dateAnchors[2], dateAnchors, 4)
	if len(dateSplits) != 4 {
		t.Fatalf("buildSingleTypeFallbackSlices(date) len = %d, want 4", len(dateSplits))
	}
	if gteVal, err := getBSONValue(dateSplits[2], "_id", "$gte"); err != nil || gteVal != primitive.DateTime(1_000_000_000) {
		t.Errorf("dateSplits[2] $gte = %v (err=%v), want exact anchor 1000000000", gteVal, err)
	}

	tsAnchors := []any{primitive.Timestamp{T: 10, I: 1}, primitive.Timestamp{T: 1_000_000, I: 1}, primitive.Timestamp{T: 1_000_100, I: 1}}
	tsSplits := buildSingleTypeFallbackSlices(BSONTypeTimestamp, tsAnchors[0], tsAnchors[2], tsAnchors, 4)
	if len(tsSplits) != 4 {
		t.Fatalf("buildSingleTypeFallbackSlices(timestamp) len = %d, want 4", len(tsSplits))
	}
	if gteVal, err := getBSONValue(tsSplits[2], "_id", "$gte"); err != nil || gteVal != (primitive.Timestamp{T: 1_000_000, I: 1}) {
		t.Errorf("tsSplits[2] $gte = %v (err=%v), want exact anchor {T:1000000 I:1}", gteVal, err)
	}
}

func TestProbedNumberSlices_ContiguousAndCheckpointCompatible(t *testing.T) {
	minLarge := int64(1<<53) + 1
	maxLarge := int64(1<<53) + 101
	slices := createProbedNumberSlices(minLarge, maxLarge, 4)
	if len(slices) != 4 {
		t.Fatalf("createProbedNumberSlices() len = %d, want 4", len(slices))
	}

	for i, s := range slices {
		if _, modErr := getBSONValue(s, "_id", "$mod"); modErr == nil {
			t.Fatalf("slice %d unexpectedly used $mod: %v", i, s)
		}
		boundaries := ExtractTypeRangeBoundariesFromFilter(s)
		cp := &PartitionCheckpoint{
			PartitionIndex: i,
			TotalSplits:    len(slices),
			TypeProgress:   boundaries,
		}
		rebuilt, err := BuildPartitionFilterFromCheckpoint(cp)
		if err != nil {
			t.Fatalf("slice %d failed BuildPartitionFilterFromCheckpoint: %v (filter=%v)", i, err, s)
		}
		if len(rebuilt) == 0 {
			t.Fatalf("slice %d rebuilt empty filter", i)
		}
	}

	end0, err := getBSONValue(slices[0], "_id", "$lt")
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

func TestAllocateTypeIsolatedSplits_ProportionalAndRoundingReconciliation(t *testing.T) {
	now := primitive.NewDateTimeFromTime(time.Unix(1700000000, 0))
	oidMin, _ := primitive.ObjectIDFromHex("600000000000000000000001")
	oidMax, _ := primitive.ObjectIDFromHex("650000000000000000000099")

	active := []typeBounds{
		{bsonType: BSONTypeString, minKey: "a", maxKey: "z", weight: 900},
		{bsonType: BSONTypeObjectID, minKey: oidMin, maxKey: oidMax, weight: 8100},
		{bsonType: BSONTypeBool, minKey: false, maxKey: true, weight: 2},
		{bsonType: BSONTypeDate, minKey: now, maxKey: now, weight: 1},
	}

	alloc := allocateSplitsAcrossTypes(active, 20)
	if alloc[BSONTypeBool] != 1 {
		t.Errorf("bool splits = %d, want 1", alloc[BSONTypeBool])
	}
	if alloc[BSONTypeDate] != 1 {
		t.Errorf("single-key date splits = %d, want 1", alloc[BSONTypeDate])
	}
	if alloc[BSONTypeString] < 1 || alloc[BSONTypeString] > 3 {
		t.Errorf("string splits = %d, want ~2", alloc[BSONTypeString])
	}
	if alloc[BSONTypeObjectID] < 15 || alloc[BSONTypeObjectID] > 17 {
		t.Errorf("objectId splits = %d, want ~16", alloc[BSONTypeObjectID])
	}
	total := alloc[BSONTypeBool] + alloc[BSONTypeDate] + alloc[BSONTypeString] + alloc[BSONTypeObjectID]
	if total != 20 {
		t.Errorf("total allocated splits = %d, want 20", total)
	}

	fiveTypes := []typeBounds{
		{bsonType: BSONTypeNumber, minKey: int64(1), maxKey: int64(100), weight: 10},
		{bsonType: BSONTypeString, minKey: "a", maxKey: "z", weight: 9},
		{bsonType: BSONTypeBinary, minKey: primitive.Binary{Data: []byte{1}}, maxKey: primitive.Binary{Data: []byte{1, 2}}, weight: 9},
		{bsonType: BSONTypeObjectID, minKey: oidMin, maxKey: oidMax, weight: 9},
		{bsonType: BSONTypeDate, minKey: primitive.DateTime(1), maxKey: primitive.DateTime(100), weight: 9},
	}
	fiveAlloc := allocateSplitsAcrossTypes(fiveTypes, 8)
	sumFive := 0
	for bType, n := range fiveAlloc {
		if n < 1 {
			t.Errorf("type %s got %d splits, want >= 1", bType, n)
		}
		sumFive += n
	}
	if sumFive != 8 {
		t.Errorf("allocateSplitsAcrossTypes(5 types, 8) sum = %d, want 8 (map=%v)", sumFive, fiveAlloc)
	}

	boolSlices := buildSingleTypeFallbackSlices(BSONTypeBool, false, true, nil, alloc[BSONTypeBool])
	if len(boolSlices) != 1 {
		t.Fatalf("buildSingleTypeFallbackSlices(bool) len = %d, want 1", len(boolSlices))
	}
	cp := &PartitionCheckpoint{
		PartitionIndex: 18,
		TotalSplits:    20,
		TypeProgress:   ExtractTypeRangeBoundariesFromFilter(boolSlices[0]),
	}
	if _, err := BuildPartitionFilterFromCheckpoint(cp); err != nil {
		t.Fatalf("BuildPartitionFilterFromCheckpoint(bool) failed: %v", err)
	}
}

func getBSONValue(filter bson.D, key, op string) (any, error) {
	for _, elem := range filter {
		if elem.Key == key {
			subD, ok := elem.Value.(bson.D)
			if !ok {
				return nil, fmt.Errorf("value for key %q is not bson.D", key)
			}
			for _, subElem := range subD {
				if subElem.Key == op {
					return subElem.Value, nil
				}
			}
			return nil, fmt.Errorf("operator %q not found inside key %q", op, key)
		}
	}
	return nil, fmt.Errorf("key %q not found in filter", key)
}

func TestCollectionPartitioner_FallbackForRegexAndMaxKey(t *testing.T) {
	oid1, err := primitive.ObjectIDFromHex("60a000000000000000000001")
	if err != nil {
		t.Fatalf("ObjectIDFromHex(oid1) error = %v", err)
	}
	oid2, err := primitive.ObjectIDFromHex("60a000000000000000000099")
	if err != nil {
		t.Fatalf("ObjectIDFromHex(oid2) error = %v", err)
	}

	tests := []struct {
		name      string
		minID     any
		maxID     any
		sampleIDs []any
	}{
		{
			name:  "homogeneous_regex_endpoints",
			minID: primitive.Regex{Pattern: "^a", Options: ""},
			maxID: primitive.Regex{Pattern: "^z", Options: ""},
		},
		{
			name:  "mixed_objectId_and_maxKey_endpoints",
			minID: oid1,
			maxID: primitive.MaxKey{},
		},
		{
			name:      "stage3_sample_discovers_regex",
			minID:     oid1,
			maxID:     oid2,
			sampleIDs: []any{oid1, primitive.Regex{Pattern: "^mid", Options: "i"}, oid2},
		},
		{
			name:      "stage3_sample_discovers_maxKey",
			minID:     oid1,
			maxID:     oid2,
			sampleIDs: []any{oid1, primitive.MaxKey{}},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			coll := newMockCollection(t, "src", "items", func(_ context.Context, cmdName string, cmd bson.Raw, _ int) bson.D {
				switch cmdName {
				case "count":
					return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int64(200)}}
				case "find":
					sortDir := 1
					if sVal, err := cmd.LookupErr("sort", "_id"); err == nil {
						if d, ok := sVal.AsInt64OK(); ok && d < 0 {
							sortDir = -1
						}
					}
					id := tc.minID
					if sortDir < 0 {
						id = tc.maxID
					}
					return mockFirstBatchCursor("src.items", []bson.D{{{Key: "_id", Value: id}}})
				case "aggregate":
					batch := make([]bson.D, len(tc.sampleIDs))
					for i, id := range tc.sampleIDs {
						batch[i] = bson.D{{Key: "_id", Value: id}}
					}
					return mockFirstBatchCursor("src.items", batch)
				default:
					return bson.D{{Key: "ok", Value: 1}}
				}
			})

			p := NewCollectionPartitioner(coll, newDiscardLogger(), 4, 10, 64, "auto")
			got, err := p.Partition(t.Context())
			if err != nil {
				t.Fatalf("Partition() error = %v", err)
			}
			want := []bson.D{{}}
			if diff := cmp.Diff(want, got); diff != "" {
				t.Errorf("Partition() fallback mismatch (-want +got):\n%s", diff)
			}
		})
	}
}
