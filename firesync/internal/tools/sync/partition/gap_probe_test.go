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

func makeTestOID(t *testing.T, sec uint32, proc string, ctr uint32) primitive.ObjectID {
	t.Helper()
	oid, err := primitive.ObjectIDFromHex(fmt.Sprintf("%08x%s%06x", sec, proc, ctr&0xFFFFFF))
	if err != nil {
		t.Fatalf("ObjectIDFromHex failed: %v", err)
	}
	return oid
}

func TestRefineObjectIDGapsWithMidpointProbes(t *testing.T) {
	procs := []string{
		"1111111111", "2222222222", "3333333333", "4444444444", "5555555555",
		"6666666666", "7777777777", "8888888888", "9999999999", "aaaaaaaaaa",
	}

	t.Run("discovers_tail_burst_within_probe_cap", func(t *testing.T) {
		minID := makeTestOID(t, 1000, procs[0], 1)
		sampled := make([]primitive.ObjectID, 0, 20)
		for i := 0; i < 20; i++ {
			sampled = append(sampled, makeTestOID(t, uint32(1000+i), procs[i%len(procs)], uint32(i+1)))
		}
		maxID := makeTestOID(t, 5000, procs[9], 999)

		tailTree := make([]primitive.ObjectID, 0, 200)
		for i := 0; i < 200; i++ {
			tailTree = append(tailTree, makeTestOID(t, uint32(4000+i*5), procs[i%len(procs)], uint32(100+i)))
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

		tailThreshold := makeTestOID(t, 4000, "0000000000", 0)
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
	})

	t.Run("same_second_counter_interpolation_fallback", func(t *testing.T) {
		sameSecLo := makeTestOID(t, 1715000000, "9988776655", 1000)
		sameSecHi := makeTestOID(t, 1715000000, "9988776655", 16000)
		sameSecSplits := emitTypeScopedRangeFilters(
			[]typeBounds{{bsonType: bsonutil.TypeObjectID, minKey: sameSecLo, maxKey: sameSecHi}},
			nil,
			map[bsonutil.Type]int{bsonutil.TypeObjectID: 6},
		)
		if len(sameSecSplits) != 6 {
			t.Fatalf("emitTypeScopedRangeFilters(sameSec) len = %d, want 6", len(sameSecSplits))
		}
	})

	t.Run("continues_bisecting_wide_gaps_for_large_sample", func(t *testing.T) {
		// Even when $sample already returned >= 256 points, wide unprobed gaps
		// (> totalSpan / numSplits) continue bisecting across multiple midpoint probes.
		largeSample := make([]primitive.ObjectID, 0, 300)
		for i := 0; i < 299; i++ {
			largeSample = append(largeSample, makeTestOID(t, uint32(1000+i), procs[i%len(procs)], uint32(i+1)))
		}
		largeSample = append(largeSample, makeTestOID(t, 50000, procs[0], 999))
		largeSample = sortAndDedupObjectIDs(largeSample)

		hiddenBursts := []primitive.ObjectID{
			makeTestOID(t, 20000, procs[1], 10),
			makeTestOID(t, 35000, procs[2], 20),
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
	})

	t.Run("uniform_small_sample_early_exits_with_zero_probes", func(t *testing.T) {
		uniformSmall := make([]primitive.ObjectID, 100)
		for i := 0; i < 100; i++ {
			uniformSmall[i] = makeTestOID(t, uint32(1000+i*10), procs[i%len(procs)], uint32(i+1))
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
	})

	t.Run("aborts_immediately_on_probe_error", func(t *testing.T) {
		points := []primitive.ObjectID{
			makeTestOID(t, 1000, procs[0], 1),
			makeTestOID(t, 5000, procs[9], 999),
		}
		var errProbeCalls int
		probeErr := errors.New("simulated MaxTimeMSExpired")
		_, gotErr := refineObjectIDGapsWithMidpointProbes(t.Context(), points, 16, func(_ context.Context, _, _, _ primitive.ObjectID) (primitive.ObjectID, bool, error) {
			errProbeCalls++
			return primitive.NilObjectID, false, probeErr
		})
		if !errors.Is(gotErr, probeErr) {
			t.Fatalf("refineObjectIDGapsWithMidpointProbes(error) err = %v, want %v", gotErr, probeErr)
		}
		if errProbeCalls != 1 {
			t.Errorf("errProbeCalls = %d, want 1 (must stop on first DB error)", errProbeCalls)
		}
	})

	t.Run("pre_canceled_context_returns_immediately", func(t *testing.T) {
		points := []primitive.ObjectID{
			makeTestOID(t, 1000, procs[0], 1),
			makeTestOID(t, 5000, procs[9], 999),
		}
		canceledCtx, cancel := context.WithCancel(t.Context())
		cancel()
		var canceledCalls int
		_, gotErr := refineObjectIDGapsWithMidpointProbes(canceledCtx, points, 16, func(_ context.Context, _, _, _ primitive.ObjectID) (primitive.ObjectID, bool, error) {
			canceledCalls++
			return primitive.NilObjectID, false, nil
		})
		if !errors.Is(gotErr, context.Canceled) {
			t.Errorf("refineObjectIDGapsWithMidpointProbes(canceled) err = %v, want context.Canceled", gotErr)
		}
		if canceledCalls != 0 {
			t.Errorf("canceledCalls = %d, want 0", canceledCalls)
		}
	})
}

func TestInterpolateObjectID(t *testing.T) {
	loOID, err := primitive.ObjectIDFromHex("60000000ffffffffffffffff")
	if err != nil {
		t.Fatalf("ObjectIDFromHex(loOID) failed: %v", err)
	}
	hiOID, err := primitive.ObjectIDFromHex("600000020000000000000001")
	if err != nil {
		t.Fatalf("ObjectIDFromHex(hiOID) failed: %v", err)
	}

	t.Run("second_boundary_carry_midpoint", func(t *testing.T) {
		midOID := interpolateObjectID(loOID, hiOID, 1, 2)
		if bytes.Compare(midOID[:], loOID[:]) <= 0 || bytes.Compare(midOID[:], hiOID[:]) >= 0 {
			t.Errorf("interpolateObjectID(%s, %s, 1/2) = %s; not strictly between bounds", loOID.Hex(), hiOID.Hex(), midOID.Hex())
		}
	})

	t.Run("boundary_ratios_and_inverted_bounds", func(t *testing.T) {
		tests := []struct {
			name string
			lo   primitive.ObjectID
			hi   primitive.ObjectID
			num  int
			den  int
			want primitive.ObjectID
		}{
			{name: "num_zero_returns_lo", lo: loOID, hi: hiOID, num: 0, den: 2, want: loOID},
			{name: "num_equals_den_returns_hi", lo: loOID, hi: hiOID, num: 2, den: 2, want: hiOID},
			{name: "den_zero_returns_lo", lo: loOID, hi: hiOID, num: 1, den: 0, want: loOID},
			{name: "lo_greater_than_hi_returns_lo", lo: hiOID, hi: loOID, num: 1, den: 2, want: hiOID},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				if got := interpolateObjectID(tc.lo, tc.hi, tc.num, tc.den); got != tc.want {
					t.Errorf("interpolateObjectID(%s, %s, %d, %d) = %s, want %s",
						tc.lo.Hex(), tc.hi.Hex(), tc.num, tc.den, got.Hex(), tc.want.Hex())
				}
			})
		}
	})
}

func TestSortAndDedupObjectIDs(t *testing.T) {
	oidA, _ := primitive.ObjectIDFromHex("600000000000000000000001")
	oidB, _ := primitive.ObjectIDFromHex("600000010000000000000002")
	oidC, _ := primitive.ObjectIDFromHex("600000020000000000000003")

	t.Run("empty_and_single", func(t *testing.T) {
		if got := sortAndDedupObjectIDs(nil); len(got) != 0 {
			t.Errorf("sortAndDedupObjectIDs(nil) len = %d, want 0", len(got))
		}
		if got := sortAndDedupObjectIDs([]primitive.ObjectID{oidA}); len(got) != 1 || got[0] != oidA {
			t.Errorf("sortAndDedupObjectIDs([A]) = %v, want [%s]", got, oidA.Hex())
		}
	})

	t.Run("unsorted_with_duplicates", func(t *testing.T) {
		got := sortAndDedupObjectIDs([]primitive.ObjectID{oidC, oidA, oidC, oidB, oidA})
		want := []primitive.ObjectID{oidA, oidB, oidC}
		if len(got) != len(want) {
			t.Fatalf("sortAndDedupObjectIDs() len = %d, want %d", len(got), len(want))
		}
		for i := range want {
			if got[i] != want[i] {
				t.Errorf("got[%d] = %s, want %s", i, got[i].Hex(), want[i].Hex())
			}
		}
	})
}
