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

import "sync/atomic"

const (
	workerChunkShift = 9
	workerChunkSize  = 1 << workerChunkShift              // 512 counters = 4 KB per chunk
	workerChunkCount = 128                                // 128 chunks
	MaxWorkers       = workerChunkCount * workerChunkSize // 65,536 workers (valid IDs 0..65535)
)

type workerChunk [workerChunkSize]atomic.Int64

// WorkerCounterTable tracks per-worker counts lock-freely for up to MaxWorkers (65,536)
// using lazily allocated 4 KB chunks. The zero value is ready to use.
type WorkerCounterTable struct {
	chunks [workerChunkCount]atomic.Pointer[workerChunk]
}

// Add increments the counter for workerID by delta. Out-of-range worker IDs,
// zero deltas, and calls on a nil receiver are no-ops and do not allocate chunks.
func (t *WorkerCounterTable) Add(workerID int, delta int64) {
	if t == nil || workerID < 0 || workerID >= MaxWorkers || delta == 0 {
		return
	}

	chunkIdx := workerID >> workerChunkShift
	offset := workerID & (workerChunkSize - 1)

	chunk := t.chunks[chunkIdx].Load()
	if chunk == nil {
		newChunk := new(workerChunk)
		if t.chunks[chunkIdx].CompareAndSwap(nil, newChunk) {
			chunk = newChunk
		} else {
			// Another goroutine won the CAS race; reuse the published chunk.
			chunk = t.chunks[chunkIdx].Load()
		}
	}

	chunk[offset].Add(delta)
}

// SwapAndReset atomically swaps every non-zero counter to zero and returns a
// non-nil map of worker IDs to their previous non-zero counts.
func (t *WorkerCounterTable) SwapAndReset() map[int]int64 {
	return t.collect(true)
}

// Snapshot returns a non-destructive point-in-time map of worker IDs to their
// current non-zero counts.
func (t *WorkerCounterTable) Snapshot() map[int]int64 {
	return t.collect(false)
}

func (t *WorkerCounterTable) collect(reset bool) map[int]int64 {
	res := map[int]int64{}
	if t == nil {
		return res
	}

	for chunkIdx := range workerChunkCount {
		// Never store nil back into chunks during reset; concurrent Add calls may
		// hold a loaded *workerChunk and would otherwise lose updates.
		chunk := t.chunks[chunkIdx].Load()
		if chunk == nil {
			continue
		}

		base := chunkIdx << workerChunkShift
		for offset := range workerChunkSize {
			var v int64
			if reset {
				v = chunk[offset].Swap(0)
			} else {
				v = chunk[offset].Load()
			}
			if v != 0 {
				res[base+offset] = v
			}
		}
	}

	return res
}
