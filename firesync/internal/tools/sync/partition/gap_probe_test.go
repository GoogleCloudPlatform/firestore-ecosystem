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
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/bsonutil"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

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
		[]typeBounds{{bsonType: bsonutil.TypeObjectID, minKey: minID, maxKey: maxID}},
		map[bsonutil.Type][]any{bsonutil.TypeObjectID: anyRefined},
		map[bsonutil.Type]int{bsonutil.TypeObjectID: 16},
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
		[]typeBounds{{bsonType: bsonutil.TypeObjectID, minKey: sameSecLo, maxKey: sameSecHi}},
		nil,
		map[bsonutil.Type]int{bsonutil.TypeObjectID: 6},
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
