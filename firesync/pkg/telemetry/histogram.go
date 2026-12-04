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
	"math"
	"math/bits"
	"sync/atomic"
)

const (
	subBucketBits  = 4
	subBucketCount = 1 << subBucketBits                          // 16 sub-buckets per octave
	numOctaves     = 14                                          // octaves 0..13 covering 0..131071
	overflowBucket = numOctaves * subBucketCount                 // 224
	numBuckets     = overflowBucket + 1                          // 225 total buckets
	maxTrackedVal  = (1 << (numOctaves - 1 + subBucketBits)) - 1 // 131071 ((1<<17)-1)
	overflowVal    = maxTrackedVal + 1                           // 131072 (1<<17)
)

// LogLinearHistogram is a lock-free, compact base-2 log-linear histogram
// (225 atomic.Int64 buckets + exact atomic max, ~1.8 KB). The zero value is ready to use.
type LogLinearHistogram struct {
	buckets [numBuckets]atomic.Int64
	maxVal  atomic.Int64
}

// HistogramSnapshot is an immutable-style point-in-time snapshot of a LogLinearHistogram.
type HistogramSnapshot struct {
	buckets [numBuckets]int64
	total   int64
	max     int64
}

// NewLogLinearHistogram returns a new empty LogLinearHistogram.
func NewLogLinearHistogram() *LogLinearHistogram {
	return &LogLinearHistogram{}
}

// Record records a single non-negative observation v into the histogram.
// Negative values are clamped to 0.
func (h *LogLinearHistogram) Record(v int64) {
	if h == nil {
		return
	}
	if v < 0 {
		v = 0
	}
	h.buckets[bucketIndex(v)].Add(1)
	for {
		cur := h.maxVal.Load()
		if v <= cur {
			break
		}
		if h.maxVal.CompareAndSwap(cur, v) {
			break
		}
	}
}

// SwapAndReset snapshots and resets the histogram by atomically swapping each
// bucket and the tracked max to zero. Because buckets and maxVal are swapped
// per element without a global lock, a concurrent Record can tear across windows:
// an empty snapshot discards any leftover max, and a non-empty snapshot whose
// raw max falls outside lastActiveIdx's bounds falls back to bucketValue(lastActiveIdx).
func (h *LogLinearHistogram) SwapAndReset() HistogramSnapshot {
	if h == nil {
		return HistogramSnapshot{}
	}
	var snap HistogramSnapshot
	lastActiveIdx := -1
	for i := range h.buckets {
		c := h.buckets[i].Swap(0)
		if c > 0 {
			snap.buckets[i] = c
			snap.total += c
			lastActiveIdx = i
		}
	}
	rawMax := h.maxVal.Swap(0)
	if snap.total == 0 {
		// Discard any leftover maxVal from a concurrent Record whose bucket increment
		// landed in the previous window.
		snap.max = 0
	} else if rawMax < bucketLowerBound(lastActiveIdx) ||
		(lastActiveIdx < overflowBucket && rawMax >= bucketLowerBound(lastActiveIdx+1)) {
		// Recover if a concurrent Record tore across windows, leaving rawMax
		// below lastActiveIdx's lower bound or above its upper bound (from a
		// higher bucket in an adjacent window).
		snap.max = bucketValue(lastActiveIdx)
	} else {
		snap.max = rawMax
	}
	return snap
}

// Count returns the current total number of recorded observations across all buckets.
func (h *LogLinearHistogram) Count() int64 {
	if h == nil {
		return 0
	}
	var total int64
	for i := range h.buckets {
		total += h.buckets[i].Load()
	}
	return total
}

// Merge combines other into s in place.
func (s *HistogramSnapshot) Merge(other HistogramSnapshot) {
	if s == nil || other.total == 0 {
		return
	}
	for i := range s.buckets {
		s.buckets[i] += other.buckets[i]
	}
	s.total += other.total
	if other.max > s.max {
		s.max = other.max
	}
}

// TotalCount returns the total number of samples in the snapshot.
func (s HistogramSnapshot) TotalCount() int64 {
	return s.total
}

// Max returns the maximum observed value in the snapshot (0 when empty).
// It is exact under serial use and falls back to bucketValue(lastActiveIdx)
// if SwapAndReset observes a torn race with a concurrent Record.
func (s HistogramSnapshot) Max() int64 {
	return s.max
}

// Percentiles computes approximate percentile values for each quantile in qs.
// Returns nil if len(qs) == 0, and -1 for entries when the snapshot is empty or q is NaN.
func (s HistogramSnapshot) Percentiles(qs []float64) []int {
	if len(qs) == 0 {
		return nil
	}
	res := make([]int, len(qs))
	for i := range res {
		res[i] = -1
	}
	if s.total <= 0 {
		return res
	}

	targets := make([]int64, len(qs))
	remaining := 0
	for i, q := range qs {
		switch {
		case math.IsNaN(q):
			// Stays -1.
		case q >= 1.0:
			res[i] = clampToInt(s.max)
		case q <= 0.0:
			targets[i] = 1
			remaining++
		default:
			f := math.Ceil(float64(s.total) * q)
			var t int64
			if f >= float64(s.total) {
				t = s.total
			} else {
				t = int64(f)
				if t < 1 {
					t = 1
				}
			}
			targets[i] = t
			remaining++
		}
	}

	if remaining == 0 {
		return res
	}

	var cum int64
	for idx := range s.buckets {
		c := s.buckets[idx]
		if c <= 0 {
			continue
		}
		cum += c
		val := bucketValue(idx)
		if val > s.max {
			val = s.max
		}
		intVal := clampToInt(val)
		for i, t := range targets {
			if t > 0 && cum >= t {
				res[i] = intVal
				targets[i] = 0
				remaining--
			}
		}
		if remaining == 0 {
			break
		}
	}
	return res
}

// bucketIndex maps a non-negative observation v to its bucket index in [0, overflowBucket].
// Values 0..31 map 1:1 to buckets 0..31, values 32..maxTrackedVal use 16 equal-width
// sub-buckets per base-2 octave, and values > maxTrackedVal map to overflowBucket.
func bucketIndex(v int64) int {
	if v <= 0 {
		return 0
	}
	if v < 2*subBucketCount {
		return int(v)
	}
	if v > maxTrackedVal {
		return overflowBucket
	}
	exp := bits.Len64(uint64(v)) - 1
	shift := exp - subBucketBits
	octave := shift + 1
	sub := int((uint64(v) >> shift) - subBucketCount)
	return octave*subBucketCount + sub
}

// bucketLowerBound returns the inclusive minimum observation represented by bucket idx.
func bucketLowerBound(idx int) int64 {
	if idx <= 0 {
		return 0
	}
	if idx < 2*subBucketCount {
		return int64(idx)
	}
	if idx >= overflowBucket {
		return overflowVal
	}
	octave := idx / subBucketCount
	sub := idx % subBucketCount
	shift := octave - 1
	return int64(subBucketCount+sub) << shift
}

// bucketValue returns the representative value for bucket idx: exact for 0..31,
// the integer midpoint lo+(step-1)/2 for octaves 2..13 (< 3.125% relative error),
// and overflowVal for overflowBucket.
func bucketValue(idx int) int64 {
	if idx <= 0 {
		return 0
	}
	if idx < 2*subBucketCount {
		return int64(idx)
	}
	if idx >= overflowBucket {
		return overflowVal
	}
	octave := idx / subBucketCount
	sub := idx % subBucketCount
	shift := octave - 1
	step := int64(1) << shift
	lo := int64(subBucketCount+sub) << shift
	return lo + (step-1)/2
}

func clampToInt(v int64) int {
	if v > math.MaxInt {
		return math.MaxInt
	}
	return int(v)
}
