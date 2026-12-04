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
	"sync"
	"testing"

	"github.com/google/go-cmp/cmp"
)

func allocatedChunkIndices(t *WorkerCounterTable) []int {
	var indices []int
	for i := range workerChunkCount {
		if t.chunks[i].Load() != nil {
			indices = append(indices, i)
		}
	}
	return indices
}

func TestWorkerCounterTableBoundariesAndLazyAlloc(t *testing.T) {
	t.Parallel()

	var table WorkerCounterTable

	// Zero-delta write on untouched chunk 2 (workerID 1024) must not allocate.
	table.Add(1024, 0)
	if got := table.chunks[2].Load(); got != nil {
		t.Fatalf("expected chunk 2 to remain nil after zero-delta Add(1024, 0), got %p", got)
	}

	for id, delta := range map[int]int64{0: 11, 511: 22, 512: 33, 4096: 44, 25000: 55, 65535: 66} {
		table.Add(id, delta)
	}
	// Accumulate a second write on boundary workers.
	table.Add(0, 9)
	table.Add(65535, 4)

	if diff := cmp.Diff([]int{0, 1, 8, 48, 127}, allocatedChunkIndices(&table)); diff != "" {
		t.Errorf("allocatedChunkIndices() mismatch (-want +got):\n%s", diff)
	}

	want := map[int]int64{0: 20, 511: 22, 512: 33, 4096: 44, 25000: 55, 65535: 70}
	if diff := cmp.Diff(want, table.Snapshot()); diff != "" {
		t.Errorf("Snapshot() mismatch (-want +got):\n%s", diff)
	}
}

func TestWorkerCounterTableOutOfRangeAndNil(t *testing.T) {
	t.Parallel()

	var nilTable *WorkerCounterTable
	nilTable.Add(0, 10)
	if diff := cmp.Diff(map[int]int64{}, nilTable.Snapshot()); diff != "" {
		t.Errorf("nil Snapshot() mismatch (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(map[int]int64{}, nilTable.SwapAndReset()); diff != "" {
		t.Errorf("nil SwapAndReset() mismatch (-want +got):\n%s", diff)
	}

	var table WorkerCounterTable
	for _, id := range []int{-1, -100, MaxWorkers, 100000} {
		table.Add(id, 42)
	}
	table.Add(1024, 0)

	if got := allocatedChunkIndices(&table); len(got) != 0 {
		t.Fatalf("allocatedChunkIndices() = %v, want empty", got)
	}
	if diff := cmp.Diff(map[int]int64{}, table.Snapshot()); diff != "" {
		t.Errorf("empty Snapshot() mismatch (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(map[int]int64{}, table.SwapAndReset()); diff != "" {
		t.Errorf("empty SwapAndReset() mismatch (-want +got):\n%s", diff)
	}
}

func TestWorkerCounterTableSnapshotVsSwapAndReset(t *testing.T) {
	t.Parallel()

	var table WorkerCounterTable
	table.Add(10, 7)
	table.Add(512, 15)
	table.Add(512, -15) // Net zero should be omitted from returned maps.
	table.Add(4096, 99)

	want := map[int]int64{10: 7, 4096: 99}

	// Snapshot must be non-destructive across repeated calls.
	for call := range 2 {
		if diff := cmp.Diff(want, table.Snapshot()); diff != "" {
			t.Errorf("Snapshot() call %d mismatch (-want +got):\n%s", call, diff)
		}
	}

	if diff := cmp.Diff(want, table.SwapAndReset()); diff != "" {
		t.Errorf("SwapAndReset() mismatch (-want +got):\n%s", diff)
	}

	// Chunks must remain allocated after SwapAndReset.
	if diff := cmp.Diff([]int{0, 1, 8}, allocatedChunkIndices(&table)); diff != "" {
		t.Errorf("allocatedChunkIndices() after SwapAndReset mismatch (-want +got):\n%s", diff)
	}

	if diff := cmp.Diff(map[int]int64{}, table.Snapshot()); diff != "" {
		t.Errorf("Snapshot() after reset mismatch (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(map[int]int64{}, table.SwapAndReset()); diff != "" {
		t.Errorf("SwapAndReset() after reset mismatch (-want +got):\n%s", diff)
	}
}

func TestWorkerCounterTableConcurrentRace(t *testing.T) {
	t.Parallel()

	var table WorkerCounterTable
	workerIDs := []int{0, 511, 512, 4096, 25000, 65535}
	const writersPerWorker = 8
	const addsPerWriter = 500
	const deltaPerAdd = int64(3)

	start := make(chan struct{})
	var writerWG sync.WaitGroup

	for _, id := range workerIDs {
		for range writersPerWorker {
			writerWG.Add(1)
			go func(workerID int) {
				defer writerWG.Done()
				<-start
				for range addsPerWriter {
					table.Add(workerID, deltaPerAdd)
				}
			}(id)
		}
	}

	stopReaders := make(chan struct{})
	totalsCh := make(chan map[int]int64, 1)
	var readerWG sync.WaitGroup
	readerWG.Add(1)
	go func() {
		defer readerWG.Done()
		totals := map[int]int64{}
		<-start
		for {
			select {
			case <-stopReaders:
				totalsCh <- totals
				return
			default:
				_ = table.Snapshot()
				for id, count := range table.SwapAndReset() {
					totals[id] += count
				}
			}
		}
	}()

	close(start)
	writerWG.Wait()
	close(stopReaders)
	readerWG.Wait()

	totals := <-totalsCh
	for id, count := range table.SwapAndReset() {
		totals[id] += count
	}

	wantPerWorker := int64(writersPerWorker*addsPerWriter) * deltaPerAdd
	want := make(map[int]int64, len(workerIDs))
	for _, id := range workerIDs {
		want[id] = wantPerWorker
	}
	if diff := cmp.Diff(want, totals); diff != "" {
		t.Errorf("concurrent totals mismatch (-want +got):\n%s", diff)
	}
}
