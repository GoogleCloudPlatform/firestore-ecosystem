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

package telemetry

import (
	"fmt"
	"math"
	"sync"
	"testing"

	"github.com/google/go-cmp/cmp"
)

func TestLogLinearHistogramEmptyAndNil(t *testing.T) {
	t.Parallel()

	var zeroHist LogLinearHistogram
	if got := zeroHist.Count(); got != 0 {
		t.Fatalf("zeroHist.Count() = %d, want 0", got)
	}

	h := NewLogLinearHistogram()
	if got := h.Count(); got != 0 {
		t.Fatalf("h.Count() = %d, want 0", got)
	}
	snap := h.SwapAndReset()
	if snap.TotalCount() != 0 || snap.Max() != 0 {
		t.Fatalf("empty snap = (total=%d, max=%d), want (0, 0)", snap.TotalCount(), snap.Max())
	}

	if diff := cmp.Diff([]int{-1, -1, -1, -1}, snap.Percentiles([]float64{0.50, 0.90, 0.99, 1.00})); diff != "" {
		t.Errorf("empty Percentiles mismatch (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff([]int{-1}, snap.Percentiles([]float64{math.NaN()})); diff != "" {
		t.Errorf("Percentiles([NaN]) mismatch (-want +got):\n%s", diff)
	}
	if got := snap.Percentiles(nil); got != nil {
		t.Fatalf("Percentiles(nil) = %v, want nil", got)
	}
	if got := snap.Percentiles([]float64{}); got != nil {
		t.Fatalf("Percentiles([]) = %v, want nil", got)
	}

	var nilHist *LogLinearHistogram
	nilHist.Record(42)
	if got := nilHist.Count(); got != 0 {
		t.Fatalf("nilHist.Count() = %d, want 0", got)
	}
	if nilSnap := nilHist.SwapAndReset(); nilSnap.TotalCount() != 0 || nilSnap.Max() != 0 {
		t.Fatalf("nilHist.SwapAndReset() = (total=%d, max=%d), want (0, 0)", nilSnap.TotalCount(), nilSnap.Max())
	}

	var nilSnapPtr *HistogramSnapshot
	nilSnapPtr.Merge(snap)
}

func TestLogLinearHistogramExactLowRange(t *testing.T) {
	t.Parallel()

	all := NewLogLinearHistogram()
	for v := int64(0); v < 32; v++ {
		idx := bucketIndex(v)
		if idx != int(v) || bucketLowerBound(idx) != v || bucketValue(idx) != v {
			t.Fatalf("bucket(%d): idx=%d lower=%d val=%d, want all %d", v, idx, bucketLowerBound(idx), bucketValue(idx), v)
		}

		single := NewLogLinearHistogram()
		single.Record(v)
		want := []int{int(v), int(v), int(v), int(v)}
		if diff := cmp.Diff(want, single.SwapAndReset().Percentiles([]float64{0.0, 0.50, 0.99, 1.00})); diff != "" {
			t.Fatalf("single value %d Percentiles mismatch (-want +got):\n%s", v, diff)
		}
		all.Record(v)
	}

	wantAll := []int{0, 15, 28, 31, 31}
	if diff := cmp.Diff(wantAll, all.SwapAndReset().Percentiles([]float64{0.0, 0.50, 0.90, 0.99, 1.00})); diff != "" {
		t.Errorf("0..31 Percentiles mismatch (-want +got):\n%s", diff)
	}
}

func TestLogLinearHistogramRelativeErrorBound(t *testing.T) {
	t.Parallel()

	for v := int64(32); v <= maxTrackedVal; v++ {
		idx := bucketIndex(v)
		if idx < 32 || idx >= overflowBucket {
			t.Fatalf("bucketIndex(%d) = %d, want in [32, %d)", v, idx, overflowBucket)
		}
		if lo := bucketLowerBound(idx); v < lo {
			t.Fatalf("v=%d < bucketLowerBound(%d)=%d", v, idx, lo)
		}
		if idx+1 < overflowBucket {
			if nextLo := bucketLowerBound(idx + 1); v >= nextLo {
				t.Fatalf("v=%d >= next bucketLowerBound(%d)=%d", v, idx+1, nextLo)
			}
		}
		if relErr := math.Abs(float64(bucketValue(idx)-v)) / float64(v); relErr >= 0.03125 {
			t.Fatalf("v=%d idx=%d bucketValue=%d relErr=%g >= 0.03125", v, idx, bucketValue(idx), relErr)
		}
	}

	for _, v := range []int64{131072, 250000, 1000000} {
		if idx := bucketIndex(v); idx != overflowBucket {
			t.Fatalf("bucketIndex(%d) = %d, want %d", v, idx, overflowBucket)
		}
	}
	if bucketLowerBound(overflowBucket) != overflowVal || bucketValue(overflowBucket) != overflowVal {
		t.Fatalf("overflow bucket = (lower=%d, val=%d), want (%d, %d)",
			bucketLowerBound(overflowBucket), bucketValue(overflowBucket), overflowVal, overflowVal)
	}

	// Use a high-max sentinel so max clamping does not mask bucket midpoints.
	for _, sample := range []int64{32, 33, 64, 67, 1000, 16384, 65536, 131071} {
		h := NewLogLinearHistogram()
		for range 99 {
			h.Record(sample)
		}
		h.Record(overflowVal)
		got := h.SwapAndReset().Percentiles([]float64{0.50, 1.00})
		if relErr := math.Abs(float64(int64(got[0])-sample)) / float64(sample); relErr >= 0.03125 {
			t.Fatalf("sample=%d p50=%d relErr=%g >= 0.03125", sample, got[0], relErr)
		}
		if got[1] != overflowVal {
			t.Fatalf("sample=%d p100=%d, want %d", sample, got[1], overflowVal)
		}
	}
}

func TestLogLinearHistogramPercentiles(t *testing.T) {
	t.Parallel()

	type sampleCount struct {
		val   int64
		count int
	}
	tests := []struct {
		name      string
		samples   []sampleCount
		wantCount int64
		wantMax   int64
		qs        []float64
		want      []int
	}{
		{
			name:      "negative_and_zero_clamped",
			samples:   []sampleCount{{-100, 1}, {-1, 1}, {math.MinInt64, 1}, {0, 1}},
			wantCount: 4, wantMax: 0,
			qs: []float64{0.0, 0.50, 0.99, 1.00}, want: []int{0, 0, 0, 0},
		},
		{
			name:      "overflow_and_exact_max",
			samples:   []sampleCount{{131072, 1}, {250000, 1}, {1000000, 1}},
			wantCount: 3, wantMax: 1000000,
			qs: []float64{0.50, 0.99, 1.00, 1.50}, want: []int{131072, 131072, 1000000, 1000000},
		},
		{
			// Midpoint 67583 > 65536 must clamp to s.max so p50 <= p90 <= p99 <= p100.
			name:      "single_sample_midpoint_clamped_to_max",
			samples:   []sampleCount{{65536, 1}},
			wantCount: 1, wantMax: 65536,
			qs: []float64{0.50, 0.90, 0.99, 1.00}, want: []int{65536, 65536, 65536, 65536},
		},
		{
			name:      "high_skew_distribution",
			samples:   []sampleCount{{0, 10}, {1, 20}, {2, 70}},
			wantCount: 100, wantMax: 2,
			qs: []float64{0.50, 0.90, 0.99, 1.00}, want: []int{2, 2, 2, 2},
		},
		{
			name:      "low_skew_sorted",
			samples:   []sampleCount{{0, 50}, {1, 40}, {2, 10}},
			wantCount: 100, wantMax: 2,
			qs: []float64{0.50, 0.90, 0.99}, want: []int{0, 1, 2},
		},
		{
			name:      "low_skew_unsorted_with_nan_and_negative_q",
			samples:   []sampleCount{{0, 50}, {1, 40}, {2, 10}},
			wantCount: 100, wantMax: 2,
			qs: []float64{0.99, 0.50, 1.00, 0.0, math.NaN(), -0.5}, want: []int{2, 0, 2, 0, -1, 0},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			h := NewLogLinearHistogram()
			for _, s := range tc.samples {
				for range s.count {
					h.Record(s.val)
				}
			}
			if got := h.Count(); got != tc.wantCount {
				t.Fatalf("h.Count() = %d, want %d", got, tc.wantCount)
			}

			snap := h.SwapAndReset()
			if got := h.Count(); got != 0 {
				t.Fatalf("after SwapAndReset h.Count() = %d, want 0", got)
			}
			if snap.TotalCount() != tc.wantCount || snap.Max() != tc.wantMax {
				t.Fatalf("snap = (total=%d, max=%d), want (%d, %d)", snap.TotalCount(), snap.Max(), tc.wantCount, tc.wantMax)
			}
			if diff := cmp.Diff(tc.want, snap.Percentiles(tc.qs)); diff != "" {
				t.Errorf("snap.Percentiles(%v) mismatch (-want +got):\n%s", tc.qs, diff)
			}
			if empty := h.SwapAndReset(); empty.TotalCount() != 0 || empty.Max() != 0 {
				t.Fatalf("second SwapAndReset = (total=%d, max=%d), want (0, 0)", empty.TotalCount(), empty.Max())
			}
		})
	}
}

func TestLogLinearHistogramMerge(t *testing.T) {
	t.Parallel()

	combined, h1, h2 := NewLogLinearHistogram(), NewLogLinearHistogram(), NewLogLinearHistogram()
	for _, v := range []int64{0, 5, 100, 5000} {
		h1.Record(v)
		combined.Record(v)
	}
	for _, v := range []int64{10, 200, 250000} {
		h2.Record(v)
		combined.Record(v)
	}

	s1, s2 := h1.SwapAndReset(), h2.SwapAndReset()
	empty := NewLogLinearHistogram().SwapAndReset()

	var merged, mergedRev HistogramSnapshot
	merged.Merge(empty)
	merged.Merge(s1)
	merged.Merge(empty)
	merged.Merge(s2)

	mergedRev.Merge(s2)
	mergedRev.Merge(s1)

	want := combined.SwapAndReset()
	qs := []float64{0.0, 0.50, 0.90, 0.99, 1.00}
	wantP := want.Percentiles(qs)

	for _, tc := range []struct {
		name string
		got  HistogramSnapshot
	}{
		{name: "s1_then_s2", got: merged},
		{name: "s2_then_s1", got: mergedRev},
	} {
		if tc.got.TotalCount() != want.TotalCount() || tc.got.Max() != want.Max() {
			t.Fatalf("%s = (total=%d, max=%d), want (%d, %d)", tc.name, tc.got.TotalCount(), tc.got.Max(), want.TotalCount(), want.Max())
		}
		if diff := cmp.Diff(wantP, tc.got.Percentiles(qs)); diff != "" {
			t.Errorf("%s Percentiles() mismatch (-want +got):\n%s", tc.name, diff)
		}
	}
}

func TestLogLinearHistogramSwapAndResetTornRaceRepair(t *testing.T) {
	t.Parallel()

	t.Run("leftover_max_on_empty_window", func(t *testing.T) {
		t.Parallel()

		h := NewLogLinearHistogram()
		h.maxVal.Store(5000)
		snap := h.SwapAndReset()
		if snap.TotalCount() != 0 || snap.Max() != 0 || h.maxVal.Load() != 0 {
			t.Fatalf("got (total=%d, snapMax=%d, storedMax=%d), want (0, 0, 0)", snap.TotalCount(), snap.Max(), h.maxVal.Load())
		}
		if diff := cmp.Diff([]int{-1, -1}, snap.Percentiles([]float64{0.50, 1.00})); diff != "" {
			t.Errorf("snap.Percentiles() mismatch (-want +got):\n%s", diff)
		}
	})

	midIdx := bucketIndex(1000)
	for _, tc := range []struct {
		name   string
		idx    int
		rawMax int64
	}{
		{name: "mid_bucket_zero_max", idx: midIdx, rawMax: 0},
		{name: "mid_bucket_stale_low_max", idx: midIdx, rawMax: 10},
		{name: "overflow_bucket_stale_low_max", idx: overflowBucket, rawMax: 10},
	} {
		t.Run("delayed_max_"+tc.name, func(t *testing.T) {
			t.Parallel()

			if tc.rawMax >= bucketLowerBound(tc.idx) {
				t.Fatalf("test setup invalid: rawMax %d >= bucketLowerBound(%d) %d", tc.rawMax, tc.idx, bucketLowerBound(tc.idx))
			}
			h := NewLogLinearHistogram()
			h.buckets[tc.idx].Store(1)
			h.maxVal.Store(tc.rawMax)

			snap := h.SwapAndReset()
			wantVal := bucketValue(tc.idx)
			if snap.TotalCount() != 1 || snap.Max() != wantVal || h.maxVal.Load() != 0 {
				t.Fatalf("got (total=%d, snapMax=%d, storedMax=%d), want (1, %d, 0)", snap.TotalCount(), snap.Max(), h.maxVal.Load(), wantVal)
			}
			wantP := []int{int(wantVal), int(wantVal)}
			if diff := cmp.Diff(wantP, snap.Percentiles([]float64{0.50, 1.00})); diff != "" {
				t.Errorf("snap.Percentiles() mismatch (-want +got):\n%s", diff)
			}
		})
	}

	for _, tc := range []struct {
		name    string
		idx     int
		rawMax  int64
		wantMax int64
		wantP   []int
	}{
		{
			name:    "exact_low_bucket_repaired",
			idx:     10,
			rawMax:  5000,
			wantMax: 10,
			wantP:   []int{10, 10},
		},
		{
			name:    "exact_low_boundary_repaired",
			idx:     31,
			rawMax:  32,
			wantMax: 31,
			wantP:   []int{31, 31},
		},
		{
			// bucketIndex(1000) == 111 covers [992, 1023] with midpoint 1007.
			name:    "mid_octave_upper_bound_plus_one_repaired",
			idx:     midIdx,
			rawMax:  1024,
			wantMax: 1007,
			wantP:   []int{1007, 1007},
		},
		{
			name:    "mid_octave_far_above_repaired",
			idx:     midIdx,
			rawMax:  5000,
			wantMax: 1007,
			wantP:   []int{1007, 1007},
		},
		{
			name:    "mid_octave_exact_upper_bound_preserved",
			idx:     midIdx,
			rawMax:  1023,
			wantMax: 1023,
			wantP:   []int{1007, 1023},
		},
		{
			// overflowBucket-1 == 223 covers [126976, 131071] with midpoint 129023.
			name:    "highest_tracked_bucket_repaired",
			idx:     overflowBucket - 1,
			rawMax:  131072,
			wantMax: 129023,
			wantP:   []int{129023, 129023},
		},
		{
			// overflowBucket (224) covers [131072, +inf) with no upper bound, preserving rawMax (500000).
			// p50 returns bucketValue(overflowBucket) (131072), while p100 returns exact snap.Max() (500000).
			name:    "overflow_bucket_unbounded_above_preserved",
			idx:     overflowBucket,
			rawMax:  500000,
			wantMax: 500000,
			wantP:   []int{131072, 500000},
		},
	} {
		t.Run("upper_bound_"+tc.name, func(t *testing.T) {
			t.Parallel()

			h := NewLogLinearHistogram()
			h.buckets[tc.idx].Store(1)
			h.maxVal.Store(tc.rawMax)

			snap := h.SwapAndReset()
			if snap.TotalCount() != 1 || snap.Max() != tc.wantMax || h.maxVal.Load() != 0 {
				t.Fatalf("got (total=%d, snapMax=%d, storedMax=%d), want (1, %d, 0)", snap.TotalCount(), snap.Max(), h.maxVal.Load(), tc.wantMax)
			}
			if diff := cmp.Diff(tc.wantP, snap.Percentiles([]float64{0.50, 1.00})); diff != "" {
				t.Errorf("snap.Percentiles() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestLogLinearHistogramConcurrentRace(t *testing.T) {
	t.Parallel()

	validateAndMergeSnap := func(dst *HistogramSnapshot, snap HistogramSnapshot) error {
		if snap.TotalCount() == 0 {
			if snap.Max() != 0 {
				return fmt.Errorf("empty snapshot has non-zero Max() = %d", snap.Max())
			}
			return nil
		}
		p := snap.Percentiles([]float64{0.50, 0.99, 1.00})
		if p[0] > p[1] || p[1] > p[2] {
			return fmt.Errorf("non-monotonic percentiles in snapshot: %v", p)
		}
		dst.Merge(snap)
		return nil
	}

	h := NewLogLinearHistogram()
	const writers = 8
	const samplesPerWriter = 5000
	expectedTotal := int64(writers * samplesPerWriter)

	var wg sync.WaitGroup
	var merged HistogramSnapshot
	done := make(chan struct{})

	for w := range writers {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for i := range samplesPerWriter {
				h.Record(int64(((workerID*samplesPerWriter + i) * 5) % 200000))
			}
		}(w)
	}

	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		for {
			_ = h.Count()
			if err := validateAndMergeSnap(&merged, h.SwapAndReset()); err != nil {
				t.Error(err)
			}
			select {
			case <-done:
				return
			default:
			}
		}
	}()

	wg.Wait()
	close(done)
	<-readerDone

	if err := validateAndMergeSnap(&merged, h.SwapAndReset()); err != nil {
		t.Fatal(err)
	}
	if merged.TotalCount() != expectedTotal {
		t.Fatalf("merged.TotalCount() = %d, want %d", merged.TotalCount(), expectedTotal)
	}
	if merged.Max() < overflowVal || merged.Max() >= 200000 {
		t.Fatalf("merged.Max() = %d, want in [%d, 200000)", merged.Max(), overflowVal)
	}
}

func TestLogLinearHistogramRecordZeroAllocs(t *testing.T) {
	h := NewLogLinearHistogram()
	if allocs := testing.AllocsPerRun(100, func() { h.Record(12345) }); allocs != 0 {
		t.Fatalf("Record allocs = %v, want 0", allocs)
	}
}

func BenchmarkLogLinearHistogramRecord(b *testing.B) {
	b.Run("Serial", func(b *testing.B) {
		h := NewLogLinearHistogram()
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			h.Record(int64(i & 0xffff))
		}
	})

	b.Run("Parallel", func(b *testing.B) {
		h := NewLogLinearHistogram()
		b.ReportAllocs()
		b.ResetTimer()
		b.RunParallel(func(pb *testing.PB) {
			var i int64
			for pb.Next() {
				h.Record(i & 0xffff)
				i++
			}
		})
	})
}
