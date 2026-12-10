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
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/telemetry"
	"github.com/google/go-cmp/cmp"
	"go.mongodb.org/mongo-driver/event"
)

func TestIncrementalStatsManagerEventCounting(t *testing.T) {
	log := logger.New()
	sm := NewIncrementalStatsManager(log, 5*time.Minute)

	now := time.Now()

	// Record batch of 5 operations of different types (SuccessTime must be set to count them as processed)
	ops5 := []WriteOperation{
		{OpType: "insert", SuccessTime: now},
		{OpType: "update", SuccessTime: now},
		{OpType: "delete", SuccessTime: now},
		{OpType: "replace", SuccessTime: now},
		{OpType: "insert", SuccessTime: now},
	}
	sm.RecordLags(ops5)

	totalProcessed5 := sm.GetProcessedCount("insert") + sm.GetProcessedCount("update") + sm.GetProcessedCount("replace") + sm.GetProcessedCount("delete")
	if totalProcessed5 != 5 {
		t.Errorf("expected total processed 5, got %d", totalProcessed5)
	}
	if sm.GetProcessedCount("insert") != 2 {
		t.Errorf("expected inserts processed count 2, got %d", sm.GetProcessedCount("insert"))
	}
	if sm.GetProcessedCount("update")+sm.GetProcessedCount("replace") != 2 {
		t.Errorf("expected updates+replaces processed count 2, got %d", sm.GetProcessedCount("update")+sm.GetProcessedCount("replace"))
	}
	if sm.GetProcessedCount("delete") != 1 {
		t.Errorf("expected deletes processed count 1, got %d", sm.GetProcessedCount("delete"))
	}

	// Record batch of 10 operations
	ops10 := make([]WriteOperation, 10)
	for i := range ops10 {
		ops10[i].OpType = "insert"
		ops10[i].SuccessTime = now
	}
	sm.RecordLags(ops10)

	totalProcessed15 := sm.GetProcessedCount("insert") + sm.GetProcessedCount("update") + sm.GetProcessedCount("replace") + sm.GetProcessedCount("delete")
	if totalProcessed15 != 15 {
		t.Errorf("expected total processed 15, got %d", totalProcessed15)
	}
	if sm.GetProcessedCount("insert") != 12 {
		t.Errorf("expected inserts processed count 12, got %d", sm.GetProcessedCount("insert"))
	}
}

func TestIncrementalStatsManagerReportStats(t *testing.T) {
	log := logger.New()
	sm := NewIncrementalStatsManager(log, 5*time.Minute)

	now := time.Now()
	ops := []WriteOperation{
		{EventTime: now.Add(-250 * time.Millisecond), OpType: "insert", SuccessTime: now},
	}
	sm.RecordLags(ops)

	// Call ReportStats
	sm.ReportStats()

	// Counters should reset to 0 after report
	if sm.GetProcessedCount("insert") != 0 {
		t.Errorf("expected inserts processed count to reset to 0, got %d", sm.GetProcessedCount("insert"))
	}

	res := sm.lagTracker.Flush()
	if res.EndToEndLag != 0 {
		t.Errorf("expected lagTracker metrics to reset to 0, got %v", res.EndToEndLag)
	}
}

type statsReportWatcher struct {
	once     sync.Once
	reported chan struct{}
}

func (w *statsReportWatcher) Write(p []byte) (int, error) {
	if bytes.Contains(p, []byte("Change stream statistics")) {
		w.once.Do(func() {
			close(w.reported)
		})
	}
	return len(p), nil
}

func TestIncrementalStatsManagerRecordLagsAndStart(t *testing.T) {
	log := logger.New()
	watcher := &statsReportWatcher{reported: make(chan struct{})}
	log.Logger.SetOutput(watcher)

	// Use a very small interval for testing Start
	sm := NewIncrementalStatsManager(log, 10*time.Millisecond)

	now := time.Now()
	ops := []WriteOperation{
		{EventTime: now.Add(-100 * time.Millisecond), SuccessTime: now},
		{EventTime: now.Add(-200 * time.Millisecond), SuccessTime: now},
	}

	// Record lags before Start so the first periodic report is guaranteed to flush them
	sm.RecordLags(ops)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sm.Start(ctx)

	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case <-watcher.reported:
	case <-timer.C:
		t.Fatal("timed out waiting for periodic stats report")
	}

	cancel()

	// The counters should have been flushed/reset to 0 by ReportStats inside the ticker goroutine
	sm.mu.Lock()
	res := sm.lagTracker.Flush()
	sm.mu.Unlock()

	if res.EndToEndLag != 0 {
		t.Errorf("expected lag count to reset to 0 after periodic ticker, got %v", res.EndToEndLag)
	}
}

func TestIncrementalStatsManagerConcurrency(t *testing.T) {
	log := logger.New()
	sm := NewIncrementalStatsManager(log, 5*time.Minute)

	var wg sync.WaitGroup
	workersCount := 25
	iterations := 150
	now := time.Now()

	for i := 0; i < workersCount; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				sm.RecordLags([]WriteOperation{
					{EventTime: now.Add(-1 * time.Millisecond), OpType: "insert", SuccessTime: now},
				})
			}
		}()
	}

	wg.Wait()

	expectedEvents := workersCount * iterations
	processedEvents := sm.GetProcessedCount("insert")
	if processedEvents != expectedEvents {
		t.Errorf("expected %d events, got %d", expectedEvents, processedEvents)
	}

	res := sm.lagTracker.Flush()
	if res.EndToEndLag != 1*time.Millisecond {
		t.Errorf("expected EndToEndLag 1ms, got %v", res.EndToEndLag)
	}

	res2 := sm.lagTracker.Flush()
	if res2.EndToEndLag != 0 {
		t.Errorf("expected lagTracker to reset to 0, got %v", res2.EndToEndLag)
	}
}

func TestIncrementalStatsManagerMetrics(t *testing.T) {
	log := logger.New()
	sm := NewIncrementalStatsManager(log, 5*time.Minute)

	// Test single increment for all three
	sm.IncrementUpdatedThenDeleted(0)
	sm.IncrementEventsWorkerReceived("insert")
	sm.IncrementEventsFailed("insert", false, nil)
	sm.IncrementSequentialRetries("insert", 3)
	sm.RecordBulkWrite(42, true)
	sm.RecordBulkWrite(10, false)
	sm.IncrementTimeoutFlushes()
	sm.IncrementDuplicateKeys(5)

	missingCount := sm.GetUpdatedThenDeleted()
	inputCount := sm.GetWorkerReceivedCount("insert")
	failedCount := sm.GetFailedCount("insert")
	seqRetriesCount := sm.GetSequentialRetries()
	orderedWritesCount := sm.GetOrderedBulkWrites()
	orderedWritesSize := sm.GetOrderedBulkWritesSize()
	unorderedWritesCount := sm.GetUnorderedBulkWrites()
	unorderedWritesSize := sm.GetUnorderedBulkWritesSize()
	timeoutFlushesCount := sm.GetTimeoutFlushes()
	duplicateKeysCount := sm.GetDuplicateKeys()

	if missingCount != 1 {
		t.Errorf("expected updatedThenDeletedSinceLastStats 1, got %d", missingCount)
	}
	if inputCount != 1 {
		t.Errorf("expected insertsWorkerReceivedSinceLastStats 1, got %d", inputCount)
	}
	if failedCount != 1 {
		t.Errorf("expected insertsFailedSinceLastStats 1, got %d", failedCount)
	}
	if seqRetriesCount != 3 {
		t.Errorf("expected sequential retries 3, got %d", seqRetriesCount)
	}
	if orderedWritesCount != 1 {
		t.Errorf("expected ordered bulk writes 1, got %d", orderedWritesCount)
	}
	if orderedWritesSize != 42 {
		t.Errorf("expected ordered bulk writes size 42, got %d", orderedWritesSize)
	}
	if unorderedWritesCount != 1 {
		t.Errorf("expected unordered bulk writes 1, got %d", unorderedWritesCount)
	}
	if unorderedWritesSize != 10 {
		t.Errorf("expected unordered bulk writes size 10, got %d", unorderedWritesSize)
	}
	if timeoutFlushesCount != 1 {
		t.Errorf("expected timeout flushes 1, got %d", timeoutFlushesCount)
	}
	if duplicateKeysCount != 5 {
		t.Errorf("expected duplicate keys 5, got %d", duplicateKeysCount)
	}

	// Test concurrent increments
	var wg sync.WaitGroup
	workersCount := 10
	iterations := 100
	for i := 0; i < workersCount; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				sm.IncrementUpdatedThenDeleted(0)
				sm.IncrementEventsWorkerReceived("insert")
				sm.IncrementEventsFailed("insert", false, nil)
			}
		}()
	}
	wg.Wait()

	missingCount = sm.GetUpdatedThenDeleted()
	inputCount = sm.GetWorkerReceivedCount("insert")
	failedCount = sm.GetFailedCount("insert")

	expectedCount := 1 + workersCount*iterations
	if missingCount != expectedCount {
		t.Errorf("expected updatedThenDeletedSinceLastStats %d, got %d", expectedCount, missingCount)
	}
	if inputCount != expectedCount {
		t.Errorf("expected insertsWorkerReceivedSinceLastStats %d, got %d", expectedCount, inputCount)
	}
	if failedCount != expectedCount {
		t.Errorf("expected insertsFailedSinceLastStats %d, got %d", expectedCount, failedCount)
	}

	// Verify ReportStats logs without panic
	sm.ReportStats()

	// Counters should reset after ReportStats
	missingCountAfter := sm.GetUpdatedThenDeleted()

	if missingCountAfter != 0 {
		t.Errorf("expected updatedThenDeletedSinceLastStats to reset to 0, got %d", missingCountAfter)
	}
	if sm.GetSequentialRetries() != 0 {
		t.Errorf("expected sequential retries to reset to 0, got %d", sm.GetSequentialRetries())
	}
	if sm.GetOrderedBulkWrites() != 0 {
		t.Errorf("expected ordered bulk writes to reset to 0, got %d", sm.GetOrderedBulkWrites())
	}
	if sm.GetOrderedBulkWritesSize() != 0 {
		t.Errorf("expected ordered bulk writes size to reset to 0, got %d", sm.GetOrderedBulkWritesSize())
	}
	if sm.GetUnorderedBulkWrites() != 0 {
		t.Errorf("expected unordered bulk writes to reset to 0, got %d", sm.GetUnorderedBulkWrites())
	}
	if sm.GetUnorderedBulkWritesSize() != 0 {
		t.Errorf("expected unordered bulk writes size to reset to 0, got %d", sm.GetUnorderedBulkWritesSize())
	}
	if sm.GetTimeoutFlushes() != 0 {
		t.Errorf("expected timeout flushes to reset to 0, got %d", sm.GetTimeoutFlushes())
	}
	if sm.GetDuplicateKeys() != 0 {
		t.Errorf("expected duplicate keys to reset to 0, got %d", sm.GetDuplicateKeys())
	}
	if sm.GetWorkerReceivedCount("insert") != 0 || sm.GetWorkerReceivedCount("update") != 0 || sm.GetWorkerReceivedCount("delete") != 0 {
		t.Errorf("expected workerReceived counters to reset to 0")
	}
	if sm.GetProcessedCount("insert") != 0 || sm.GetProcessedCount("update") != 0 || sm.GetProcessedCount("delete") != 0 {
		t.Errorf("expected processed counters to reset to 0")
	}
	if sm.GetFailedCount("insert") != 0 || sm.GetFailedCount("update") != 0 || sm.GetFailedCount("delete") != 0 {
		t.Errorf("expected failed counters to reset to 0")
	}
}

func TestIncrementalStatsManagerLatencies(t *testing.T) {
	log := logger.New()
	sm := NewIncrementalStatsManager(log, 5*time.Minute)

	// Test RecordLatency for insert
	now := time.Now()
	// For ops1: ReadTime = now - 150ms, WorkerReceiveTime = now - 100ms (transit lag: 50ms, buffering lag: 100ms)
	ops1 := []WriteOperation{
		{ReadTime: now.Add(-150 * time.Millisecond), WorkerReceiveTime: now.Add(-100 * time.Millisecond), SuccessTime: now},
		{ReadTime: now.Add(-120 * time.Millisecond), WorkerReceiveTime: now.Add(-50 * time.Millisecond), SuccessTime: now},
	}
	// For ops2: ReadTime = now - 350ms, WorkerReceiveTime = now - 200ms (transit lag: 150ms, buffering lag: 200ms)
	ops2 := []WriteOperation{
		{ReadTime: now.Add(-350 * time.Millisecond), WorkerReceiveTime: now.Add(-200 * time.Millisecond), SuccessTime: now},
		{ReadTime: now.Add(-300 * time.Millisecond), WorkerReceiveTime: now.Add(-150 * time.Millisecond), SuccessTime: now},
	}

	sm.RecordLatency("insert", ops1, 50*time.Millisecond, 0, true)
	sm.RecordLatency("insert", ops2, 150*time.Millisecond, 0, true)

	sm.RecordLags(ops1)
	sm.RecordLags(ops2)

	lagRes := sm.lagTracker.Flush()

	// Expected average transit: (50ms + 150ms) / 2 = 100ms
	if lagRes.ReadToWorkerReceiveLag < 90*time.Millisecond || lagRes.ReadToWorkerReceiveLag > 110*time.Millisecond {
		t.Errorf("expected average transit latency around 100ms, got %v", lagRes.ReadToWorkerReceiveLag)
	}

	// Expected average buffering: (100ms + 50ms + 200ms + 150ms) / 4 = 125ms
	if lagRes.ReceiveToApplyLag < 115*time.Millisecond || lagRes.ReceiveToApplyLag > 135*time.Millisecond {
		t.Errorf("expected average buffering latency around 125ms, got %v", lagRes.ReceiveToApplyLag)
	}

	avgBulkOpInsert := sm.GetAvgBulkWriteLatency("insert")
	// Expected average bulk op latency: (50ms + 150ms) / 2 = 100ms
	if avgBulkOpInsert < 90*time.Millisecond || avgBulkOpInsert > 110*time.Millisecond {
		t.Errorf("expected average insert bulkwrite latency around 100ms, got %v", avgBulkOpInsert)
	}

	// Test RecordLatency for update
	ops3 := []WriteOperation{
		{ReadTime: now.Add(-500 * time.Millisecond), WorkerReceiveTime: now.Add(-400 * time.Millisecond), SuccessTime: now},
	}
	sm.RecordLatency("update", ops3, 300*time.Millisecond, 0, true)
	sm.RecordLags(ops3)

	lagResUpdate := sm.lagTracker.Flush()

	if lagResUpdate.ReadToWorkerReceiveLag != 100*time.Millisecond {
		t.Errorf("expected update transit latency 100ms, got %v", lagResUpdate.ReadToWorkerReceiveLag)
	}

	if lagResUpdate.ReceiveToApplyLag != 400*time.Millisecond {
		t.Errorf("expected update buffering latency 400ms, got %v", lagResUpdate.ReceiveToApplyLag)
	}

	avgBulkOpUpdate := sm.GetAvgBulkWriteLatency("update")
	if avgBulkOpUpdate != 300*time.Millisecond {
		t.Errorf("expected update bulkwrite latency 300ms, got %v", avgBulkOpUpdate)
	}

	// Test group flushes by reason metrics
	if sm.GetGroupFlushReasonCount("optype") != 0 {
		t.Errorf("expected initial optype flushes count to be 0, got %d", sm.GetGroupFlushReasonCount("optype"))
	}
	sm.IncrementGroupFlushReason("optype")
	sm.IncrementGroupFlushReason("optype")
	sm.IncrementGroupFlushReason("batchfull")
	if sm.GetGroupFlushReasonCount("optype") != 2 {
		t.Errorf("expected optype flushes count to be 2, got %d", sm.GetGroupFlushReasonCount("optype"))
	}
	if sm.GetGroupFlushReasonCount("batchfull") != 1 {
		t.Errorf("expected batchfull flushes count to be 1, got %d", sm.GetGroupFlushReasonCount("batchfull"))
	}

	// Verify ReportStats resets them
	sm.ReportStats()

	if sm.GetAvgBulkWriteLatency("insert") != 0 {
		t.Errorf("expected avg insert bulkwrite latency to reset to 0, got %v", sm.GetAvgBulkWriteLatency("insert"))
	}
	if sm.GetGroupFlushReasonCount("optype") != 0 {
		t.Errorf("expected optype flushes count to reset to 0, got %d", sm.GetGroupFlushReasonCount("optype"))
	}
	if sm.GetGroupFlushReasonCount("batchfull") != 0 {
		t.Errorf("expected batchfull flushes count to reset to 0, got %d", sm.GetGroupFlushReasonCount("batchfull"))
	}
}

// BenchmarkIncrementalStatsManagerRecordLatency measures stats gathering hot-path latency under high concurrent load
func BenchmarkIncrementalStatsManagerRecordLatency(b *testing.B) {
	log := logger.New()
	log.SetLevel("error")
	sm := NewIncrementalStatsManager(log, 5*time.Minute)
	now := time.Now()
	ops := []WriteOperation{{ReadTime: now.Add(-20 * time.Millisecond), WorkerReceiveTime: now.Add(-10 * time.Millisecond), OpType: "mixed"}}

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			sm.RecordLatency("mixed", ops, 5*time.Millisecond, i%8, true)
			i++
		}
	})
}

// BenchmarkIncrementalStatsManagerIncrementWorkerReceived measures simple counter increment performance under high concurrent load
func BenchmarkIncrementalStatsManagerIncrementWorkerReceived(b *testing.B) {
	log := logger.New()
	log.SetLevel("error")
	sm := NewIncrementalStatsManager(log, 5*time.Minute)

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			sm.IncrementEventsWorkerReceived("insert")
		}
	})
}

// TestIncrementalStatsManagerDLQAndFailureBreakdownNormalization verifies that connection failure strings are normalized and DLQ metrics increments correctly.
func TestIncrementalStatsManagerDLQAndFailureBreakdownNormalization(t *testing.T) {
	log := logger.New()
	sm := NewIncrementalStatsManager(log, 5*time.Minute)

	err1 := fmt.Errorf("connection(00000000-0000-4000-8000-000000000000.us-east4.firestore.goog:443[-27608]) socket was unexpectedly closed: EOF")
	err2 := fmt.Errorf("connection(other-conn.us-east4.firestore.goog:443[-28000]) socket was unexpectedly closed: EOF")
	err3 := fmt.Errorf("Document already exists")

	// Act: record failures
	sm.IncrementEventsFailed("insert", true, err1)
	sm.IncrementEventsFailed("insert", true, err2)
	sm.IncrementEventsFailed("update", false, err3)

	// Assert
	sm.failureMu.Lock()
	dlqCountInsert := sm.GetDLQCount("insert")
	dlqCountUpdate := sm.GetDLQCount("update")
	breakdownInsertEOF := sm.failureBreakdown["insert"]["connection(...) socket was unexpectedly closed: EOF"]
	breakdownUpdateDup := sm.failureBreakdown["update"]["Document already exists"]
	sm.failureMu.Unlock()

	if dlqCountInsert != 2 {
		t.Errorf("expected DLQ'ed inserts 2, got %d", dlqCountInsert)
	}
	if dlqCountUpdate != 0 {
		t.Errorf("expected DLQ'ed updates 0, got %d", dlqCountUpdate)
	}
	if breakdownInsertEOF != 2 {
		t.Errorf("expected normalized and grouped insert EOF count 2, got %d", breakdownInsertEOF)
	}
	if breakdownUpdateDup != 1 {
		t.Errorf("expected update duplicate count 1, got %d", breakdownUpdateDup)
	}
}

// TestIncrementalStatsManagerDLQAndFailureBreakdownReportStatsReset verifies that ReportStats resets all internal failure metrics state.
func TestIncrementalStatsManagerDLQAndFailureBreakdownReportStatsReset(t *testing.T) {
	log := logger.New()
	sm := NewIncrementalStatsManager(log, 5*time.Minute)

	err1 := fmt.Errorf("connection(00000000-0000-4000-8000-000000000000.us-east4.firestore.goog:443[-27608]) socket was unexpectedly closed: EOF")
	sm.IncrementEventsFailed("insert", true, err1)

	// Act: run telemetry report reset
	sm.ReportStats()

	// Assert: verify cleared/reset states
	sm.failureMu.Lock()
	if sm.GetDLQCount("insert") != 0 || len(sm.failureBreakdown) != 0 {
		t.Errorf("expected DLQ stats and failure breakdown to reset after ReportStats")
	}
	sm.failureMu.Unlock()
}

// TestIncrementalStatsManagerPartitionReadMetrics validates that the IncrementalStatsManager correctly records, grows, and snapshots performance telemetry for individual stream partitions.
func TestIncrementalStatsManagerPartitionReadMetrics(t *testing.T) {
	log := logger.New()
	sm := NewIncrementalStatsManager(log, 5*time.Minute)

	// Act 1: Record read metrics for Partition 0
	sm.RecordReadMetric(0, 10*time.Millisecond, 1024)
	sm.RecordReadMetric(0, 20*time.Millisecond, 2048)

	// Act 2: Record read metrics for Partition 2 (should trigger dynamic grow checks)
	sm.RecordReadMetric(2, 5*time.Millisecond, 512)

	// Assert 1: Verify the dynamic slice has grown to accommodate partition index 2 (length 3)
	p0 := &sm.partitionReadStats[0]
	p1 := &sm.partitionReadStats[1]
	p2 := &sm.partitionReadStats[2]

	// Partition 0 stats assertions
	if p0.ReadCount.Load() != 2 {
		t.Errorf("expected Partition 0 read count 2, got %d", p0.ReadCount.Load())
	}
	if p0.TotalReadSizeBytes.Load() != 3072 {
		t.Errorf("expected Partition 0 total size 3072, got %d", p0.TotalReadSizeBytes.Load())
	}

	// Partition 1 stats assertions (should be initialized to zero fields)
	if p1.ReadCount.Load() != 0 {
		t.Errorf("expected Partition 1 read count 0, got %d", p1.ReadCount.Load())
	}

	// Partition 2 stats assertions
	if p2.ReadCount.Load() != 1 {
		t.Errorf("expected Partition 2 read count 1, got %d", p2.ReadCount.Load())
	}
	if p2.TotalReadSizeBytes.Load() != 512 {
		t.Errorf("expected Partition 2 total size 512, got %d", p2.TotalReadSizeBytes.Load())
	}

	// Assert 2: Verify legacy/global backward compatibility counter values are updated
	globalReadCount := sm.readCount.Load()
	globalSize := sm.totalReadSizeBytes.Load()
	if globalReadCount != 3 {
		t.Errorf("expected legacy global read count to be 3, got %d", globalReadCount)
	}
	if globalSize != 3584 {
		t.Errorf("expected legacy global size to be 3584, got %d", globalSize)
	}

	// Act 3: Call ReportStats and check that partition stats are reported and reset
	sm.ReportStats()

	// Assert 3: Verification post reset
	p0ResetCount := sm.partitionReadStats[0].ReadCount.Load()
	p2ResetCount := sm.partitionReadStats[2].ReadCount.Load()

	if p0ResetCount != 0 {
		t.Errorf("expected Partition 0 read count to be reset to 0, got %d", p0ResetCount)
	}
	if p2ResetCount != 0 {
		t.Errorf("expected Partition 2 read count to be reset to 0, got %d", p2ResetCount)
	}
}

func TestPartitionReadStatsCacheLineSize(t *testing.T) {
	if got := unsafe.Sizeof(PartitionReadStats{}); got != 64 {
		t.Fatalf("unsafe.Sizeof(PartitionReadStats{}) = %d, want 64", got)
	}
}

func TestIncrementalStatsManagerPoolMonitorStats(t *testing.T) {
	t.Run("nil_receiver", func(t *testing.T) {
		var nilSM *IncrementalStatsManager
		if got := nilSM.GetSourcePoolMonitor(); got != nil {
			t.Errorf("nil GetSourcePoolMonitor() = %v, want nil", got)
		}
		if got := nilSM.GetTargetPoolMonitor(); got != nil {
			t.Errorf("nil GetTargetPoolMonitor() = %v, want nil", got)
		}
		if got := nilSM.GetSourcePoolStatsString(time.Second); got != "Source: Pool stats unavailable" {
			t.Errorf("nil GetSourcePoolStatsString() = %q, want %q", got, "Source: Pool stats unavailable")
		}
		if got := nilSM.GetTargetPoolStatsString(time.Second); got != "Target: Pool stats unavailable" {
			t.Errorf("nil GetTargetPoolStatsString() = %q, want %q", got, "Target: Pool stats unavailable")
		}
	})

	t.Run("callbacks_and_gauge_persistence", func(t *testing.T) {
		sm := NewIncrementalStatsManager(newDiscardLogger(), 5*time.Minute)
		srcMon := sm.GetSourcePoolMonitor()
		tgtMon := sm.GetTargetPoolMonitor()
		if srcMon == nil || srcMon.Event == nil {
			t.Fatalf("GetSourcePoolMonitor() returned nil monitor or Event callback")
		}
		if tgtMon == nil || tgtMon.Event == nil {
			t.Fatalf("GetTargetPoolMonitor() returned nil monitor or Event callback")
		}

		for i := 0; i < 3; i++ {
			srcMon.Event(&event.PoolEvent{Type: event.ConnectionCreated})
		}
		srcMon.Event(&event.PoolEvent{Type: event.ConnectionClosed})
		srcMon.Event(&event.PoolEvent{Type: event.GetSucceeded, Duration: 10 * time.Millisecond})
		srcMon.Event(&event.PoolEvent{Type: event.GetSucceeded, Duration: 20 * time.Millisecond})
		srcMon.Event(&event.PoolEvent{Type: event.GetFailed, Duration: 30 * time.Millisecond})
		srcMon.Event(&event.PoolEvent{Type: event.ConnectionReturned})

		for i := 0; i < 2; i++ {
			tgtMon.Event(&event.PoolEvent{Type: event.ConnectionCreated})
		}
		tgtMon.Event(&event.PoolEvent{Type: event.GetSucceeded, Duration: 4 * time.Millisecond})
		tgtMon.Event(&event.PoolEvent{Type: event.GetFailed, Duration: 6 * time.Millisecond})

		const interval = 2 * time.Second
		wantSrc1 := "Source: Connections: [Opened: 3 (1.50/sec), Closed: 1 (0.50/sec), Open: 2, In-Use: 1, Idle: 1] Checkouts: [Succeeded: 2 (1.00/sec), Failed: 1 (0.50/sec), Returned: 1 (0.50/sec), Avg Wait: 20ms]"
		if gotSrc1 := sm.GetSourcePoolStatsString(interval); gotSrc1 != wantSrc1 {
			t.Errorf("first GetSourcePoolStatsString() =\n  %q\nwant:\n  %q", gotSrc1, wantSrc1)
		}

		wantTgt1 := "Target: Connections: [Opened: 2 (1.00/sec), Closed: 0 (0.00/sec), Open: 2, In-Use: 1, Idle: 1] Checkouts: [Succeeded: 1 (0.50/sec), Failed: 1 (0.50/sec), Returned: 0 (0.00/sec), Avg Wait: 5ms]"
		if gotTgt1 := sm.GetTargetPoolStatsString(interval); gotTgt1 != wantTgt1 {
			t.Errorf("first GetTargetPoolStatsString() =\n  %q\nwant:\n  %q", gotTgt1, wantTgt1)
		}

		// Second report preserves Open/In-Use/Idle gauges while resetting interval counters.
		wantSrc2 := "Source: Connections: [Opened: 0 (0.00/sec), Closed: 0 (0.00/sec), Open: 2, In-Use: 1, Idle: 1] Checkouts: [Succeeded: 0 (0.00/sec), Failed: 0 (0.00/sec), Returned: 0 (0.00/sec), Avg Wait: N/A]"
		if gotSrc2 := sm.GetSourcePoolStatsString(interval); gotSrc2 != wantSrc2 {
			t.Errorf("second GetSourcePoolStatsString() =\n  %q\nwant:\n  %q", gotSrc2, wantSrc2)
		}

		wantTgt2 := "Target: Connections: [Opened: 0 (0.00/sec), Closed: 0 (0.00/sec), Open: 2, In-Use: 1, Idle: 1] Checkouts: [Succeeded: 0 (0.00/sec), Failed: 0 (0.00/sec), Returned: 0 (0.00/sec), Avg Wait: N/A]"
		if gotTgt2 := sm.GetTargetPoolStatsString(interval); gotTgt2 != wantTgt2 {
			t.Errorf("second GetTargetPoolStatsString() =\n  %q\nwant:\n  %q", gotTgt2, wantTgt2)
		}
	})

	t.Run("concurrent_events_and_reporting", func(t *testing.T) {
		sm := NewIncrementalStatsManager(newDiscardLogger(), 5*time.Minute)
		srcMon := sm.GetSourcePoolMonitor()
		tgtMon := sm.GetTargetPoolMonitor()

		const numWriters = 4
		const cyclesPerWriter = 50
		const numReporters = 2

		var wg sync.WaitGroup
		for w := 0; w < numWriters; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < cyclesPerWriter; i++ {
					for _, mon := range []*event.PoolMonitor{srcMon, tgtMon} {
						mon.Event(&event.PoolEvent{Type: event.ConnectionCreated})
						mon.Event(&event.PoolEvent{Type: event.GetSucceeded, Duration: 2 * time.Millisecond})
						mon.Event(&event.PoolEvent{Type: event.GetFailed, Duration: time.Millisecond})
						mon.Event(&event.PoolEvent{Type: event.ConnectionReturned})
						mon.Event(&event.PoolEvent{Type: event.ConnectionClosed})
					}
				}
			}()
		}

		for r := 0; r < numReporters; r++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < cyclesPerWriter; i++ {
					_ = sm.GetSourcePoolStatsString(time.Second)
					_ = sm.GetTargetPoolStatsString(time.Second)
				}
			}()
		}

		wg.Wait()

		// Drain any remaining interval counters and verify balanced gauges returned to 0.
		if gotSrcDrain := sm.GetSourcePoolStatsString(time.Second); !strings.Contains(gotSrcDrain, "Open: 0, In-Use: 0, Idle: 0") {
			t.Errorf("post-wait source stats = %q, want Open: 0, In-Use: 0, Idle: 0", gotSrcDrain)
		}
		if gotTgtDrain := sm.GetTargetPoolStatsString(time.Second); !strings.Contains(gotTgtDrain, "Open: 0, In-Use: 0, Idle: 0") {
			t.Errorf("post-wait target stats = %q, want Open: 0, In-Use: 0, Idle: 0", gotTgtDrain)
		}

		wantZeroSrc := "Source: Connections: [Opened: 0 (0.00/sec), Closed: 0 (0.00/sec), Open: 0, In-Use: 0, Idle: 0] Checkouts: [Succeeded: 0 (0.00/sec), Failed: 0 (0.00/sec), Returned: 0 (0.00/sec), Avg Wait: N/A]"
		if gotSrcAfter := sm.GetSourcePoolStatsString(time.Second); gotSrcAfter != wantZeroSrc {
			t.Errorf("drained source stats = %q, want %q", gotSrcAfter, wantZeroSrc)
		}
		wantZeroTgt := "Target: Connections: [Opened: 0 (0.00/sec), Closed: 0 (0.00/sec), Open: 0, In-Use: 0, Idle: 0] Checkouts: [Succeeded: 0 (0.00/sec), Failed: 0 (0.00/sec), Returned: 0 (0.00/sec), Avg Wait: N/A]"
		if gotTgtAfter := sm.GetTargetPoolStatsString(time.Second); gotTgtAfter != wantZeroTgt {
			t.Errorf("drained target stats = %q, want %q", gotTgtAfter, wantZeroTgt)
		}
	})
}

// TestIncrementalStatsManagerQueueObservability verifies queue timing, stalling, and snapshot registration interfaces
func TestIncrementalStatsManagerQueueObservability(t *testing.T) {
	log := logger.New()
	sm := NewIncrementalStatsManager(log, 5*time.Minute)

	// Test recording delays and stalls
	sm.RecordBatchingQueueStall(15 * time.Millisecond)
	sm.RecordBatchWriteQueueStall(35 * time.Millisecond)
	sm.RecordQueueDelays(5*time.Millisecond, 12*time.Millisecond)

	// Register empty/nil channels to verify no panics
	sm.RegisterQueues(nil, nil)

	// Read and reset stats
	batchingStall := sm.batchingQueueStallNs.Load()
	batchWriteStall := sm.batchWriteQueueStallNs.Load()
	ingestDelay := sm.ingestQueueWaitNs.Load()
	batchingDelay := sm.batchingQueueWaitNs.Load()

	if batchingStall != int64(15*time.Millisecond) {
		t.Errorf("expected batching queue stall 15ms, got %v", time.Duration(batchingStall))
	}
	if batchWriteStall != int64(35*time.Millisecond) {
		t.Errorf("expected batch write queue stall 35ms, got %v", time.Duration(batchWriteStall))
	}
	if ingestDelay != int64(5*time.Millisecond) {
		t.Errorf("expected ingest queue wait delay 5ms, got %v", time.Duration(ingestDelay))
	}
	if batchingDelay != int64(12*time.Millisecond) {
		t.Errorf("expected batching queue wait delay 12ms, got %v", time.Duration(batchingDelay))
	}

	// Trigger ReportStats to verify formatting runs without panic and resets fields
	sm.ReportStats()

	if sm.batchingQueueStallNs.Load() != 0 {
		t.Errorf("expected batchingQueueStallNs to be reset to 0")
	}
}

func TestIncrementalStatsManagerSkippedEvents(t *testing.T) {
	log := logger.New()
	sm := NewIncrementalStatsManager(log, 0, false)

	// Record some skipped events by type
	sm.RecordSkippedEvent("dropIndexes")
	sm.RecordSkippedEvent("dropIndexes")
	sm.RecordSkippedEvent("rename")
	sm.RecordSkippedEvent("update-doc-missing")

	// Verify counts are correct
	if sm.GetSkippedEventsCount("dropIndexes") != 2 {
		t.Errorf("expected 2 skipped dropIndexes, got %d", sm.GetSkippedEventsCount("dropIndexes"))
	}
	if sm.GetSkippedEventsCount("rename") != 1 {
		t.Errorf("expected 1 skipped rename, got %d", sm.GetSkippedEventsCount("rename"))
	}
	if sm.GetSkippedEventsCount("update-doc-missing") != 1 {
		t.Errorf("expected 1 skipped update-doc-missing, got %d", sm.GetSkippedEventsCount("update-doc-missing"))
	}
	if sm.GetSkippedEventsCount("non-existent") != 0 {
		t.Errorf("expected 0 skipped non-existent, got %d", sm.GetSkippedEventsCount("non-existent"))
	}

	// Verify that ReportStats resets the interval skipped counts
	sm.skippedEventsMu.Lock()
	intervalSkipped := sm.skippedEvents
	sm.skippedEvents = make(map[string]int64)
	sm.skippedEventsMu.Unlock()

	if intervalSkipped["dropIndexes"] != 2 || intervalSkipped["rename"] != 1 || intervalSkipped["update-doc-missing"] != 1 {
		t.Errorf("expected correct interval skipped values, got %+v", intervalSkipped)
	}

	// Verify they are reset to 0 in active tracker
	if sm.GetSkippedEventsCount("dropIndexes") != 0 {
		t.Errorf("expected 0 skipped dropIndexes after reset, got %d", sm.GetSkippedEventsCount("dropIndexes"))
	}
}

func TestIncrementalStatsManagerDryRunLag(t *testing.T) {
	log := logger.New()
	sm := NewIncrementalStatsManager(log, 5*time.Minute)
	sm.DryRun = true

	now := time.Now()
	// Simulate dry-run lag recording
	sm.RecordDryRunLag(now.Add(-100*time.Millisecond), now)
	sm.RecordDryRunLag(now.Add(-200*time.Millisecond), now)

	// Simulate next latency recordings
	sm.RecordReadMetric(0, 10*time.Millisecond, 1024)
	sm.RecordReadMetric(0, 100*time.Millisecond, 2048)

	// Call ReportDryRunStats to output the stats and flush
	sm.ReportDryRunStats()

	// Verify that lag tracker is flushed/reset
	sm.mu.Lock()
	res := sm.lagTracker.Flush()
	sm.mu.Unlock()
	if res.EventToReadLag != 0 {
		t.Errorf("expected EventToReadLag to be reset to 0, got %v", res.EventToReadLag)
	}

	// Verify that readNextLatenciesHistogram is reset to 0
	if count := sm.readNextLatenciesHistogram.Count(); count != 0 {
		t.Errorf("expected readNextLatenciesHistogram.Count() to be reset to 0, got %d", count)
	}

	// Verify that readSizesHistogram is reset to 0
	if count := sm.readSizesHistogram.Count(); count != 0 {
		t.Errorf("expected readSizesHistogram.Count() to be reset to 0, got %d", count)
	}
}

func TestIncrementalStatsManagerDLQWarning(t *testing.T) {
	log := logger.New()
	var logBuf bytes.Buffer
	log.Logger.SetOutput(&logBuf)

	sm := NewIncrementalStatsManager(log, 5*time.Minute)

	// 1. DLQ is nil -> no warning
	sm.ReportStats()
	if strings.Contains(logBuf.String(), "DLQ WARNING") {
		t.Errorf("did not expect DLQ WARNING with nil DLQ, got log: %s", logBuf.String())
	}
	logBuf.Reset()

	// 2. DLQ count <= 100 -> no warning
	mock := &mockDLQ{count: 100}
	sm.SetDLQ(mock)
	sm.ReportStats()
	if strings.Contains(logBuf.String(), "DLQ WARNING") {
		t.Errorf("did not expect DLQ WARNING with count 100, got log: %s", logBuf.String())
	}
	logBuf.Reset()

	// 3. DLQ count > 100 -> warning
	atomic.StoreInt64(&mock.count, 101)
	sm.ReportStats()
	if !strings.Contains(logBuf.String(), "DLQ WARNING") {
		t.Errorf("expected DLQ WARNING with count 101, got log: %s", logBuf.String())
	}
}

func TestIncrementalStatsManagerHighWorkerIDs(t *testing.T) {
	log, logBuf := newBufferedLogger()

	sm := NewIncrementalStatsManager(log, 5*time.Minute)
	sm.lastStatsTime = time.Now().Add(-time.Second)

	ops := []WriteOperation{{OpType: "insert"}}
	sm.IncrementWorkerProcessed(0, 2)
	sm.RecordLatency("insert", ops, 10*time.Millisecond, 4096, true)
	sm.IncrementUpdatedThenDeleted(10000)
	sm.IncrementWorkerProcessed(telemetry.MaxWorkers-1, 3)

	// Out-of-range worker IDs must be ignored cleanly by the worker table.
	sm.IncrementWorkerProcessed(-1, 5)
	sm.RecordLatency("insert", ops, 10*time.Millisecond, telemetry.MaxWorkers, true)
	sm.IncrementUpdatedThenDeleted(-2)
	sm.IncrementUpdatedThenDeleted(telemetry.MaxWorkers)

	sm.ReportStats()
	if missing := missingSubstrings(logBuf.String(), "Worker QPS: [Active: 4]"); len(missing) > 0 {
		t.Errorf("report missing %v, got:\n%s", missing, logBuf.String())
	}

	// Zero or negative duration must guard only the QPS division so [Active: N] remains deterministic.
	logBuf.Reset()
	sm.IncrementWorkerProcessed(4096, 5)
	sm.IncrementWorkerProcessed(5000, 7)
	sm.lastStatsTime = time.Now().Add(time.Second)
	sm.ReportStats()
	if missing := missingSubstrings(logBuf.String(), "Worker QPS: [Active: 2] [p50: 0.00, p90: 0.00, p99: 0.00, p100: 0.00]"); len(missing) > 0 {
		t.Errorf("zero-duration Worker QPS output missing %v, got:\n%s", missing, logBuf.String())
	}
}

func TestIncrementalStatsManagerCompactHistogramsAndReport(t *testing.T) {
	// Nil receiver safety for ReportStats and ReportDryRunStats
	var nilSM *IncrementalStatsManager
	nilSM.ReportStats()
	nilSM.ReportDryRunStats()

	t.Run("empty histograms print N/A", func(t *testing.T) {
		log, logBuf := newBufferedLogger()

		sm := NewIncrementalStatsManager(log, 5*time.Minute)
		sm.lastStatsTime = time.Now().Add(-time.Second)
		sm.ReportStats()
		if missing := missingSubstrings(logBuf.String(),
			"BulkWrite Latency: [p50: N/A, p90: N/A, p99: N/A, p100: N/A]",
			"Global Next Latency: avg 0s (p50: N/A, p99: N/A, p100: N/A)",
			"Event Size: avg 0.0 bytes (total 0 B, rate 0 B/sec) (p50: N/A, p90: N/A, p100: N/A)",
		); len(missing) > 0 {
			t.Errorf("ReportStats() missing %v, got:\n%s", missing, logBuf.String())
		}

		logBuf.Reset()
		sm.lastStatsTime = time.Now().Add(-time.Second)
		sm.ReportDryRunStats()
		if missing := missingSubstrings(logBuf.String(),
			"Global Next Latency: avg 0s (p50: N/A, p99: N/A, p100: N/A)",
			"Event Size: avg 0.0 bytes (total 0 B, rate 0 B/sec) (p50: N/A, p90: N/A, p100: N/A)",
		); len(missing) > 0 {
			t.Errorf("ReportDryRunStats() missing %v, got:\n%s", missing, logBuf.String())
		}
	})

	t.Run("non-positive duration guards non-zero read byte rate", func(t *testing.T) {
		log, logBuf := newBufferedLogger()

		sm := NewIncrementalStatsManager(log, 5*time.Minute)
		sm.RecordReadMetric(0, 10*time.Millisecond, 2048)
		sm.lastStatsTime = time.Now().Add(time.Second)
		sm.ReportStats()
		if missing := missingSubstrings(logBuf.String(),
			"Read:           1 (0.00 events/sec)",
			"Event Size: avg 2048.0 bytes (total 2.00 KB, rate 0 B/sec)",
		); len(missing) > 0 {
			t.Errorf("ReportStats() missing %v, got:\n%s", missing, logBuf.String())
		}

		logBuf.Reset()
		sm.RecordReadMetric(0, 10*time.Millisecond, 2048)
		sm.lastStatsTime = time.Now().Add(time.Second)
		sm.ReportDryRunStats()
		if missing := missingSubstrings(logBuf.String(),
			"Read: 1 (0.00 events/sec)",
			"Event Size: avg 2048.0 bytes (total 2.00 KB, rate 0 B/sec)",
		); len(missing) > 0 {
			t.Errorf("ReportDryRunStats() missing %v, got:\n%s", missing, logBuf.String())
		}
	})

	t.Run("negative read size clamps to zero in periodic and dry-run reports", func(t *testing.T) {
		log, logBuf := newBufferedLogger()

		sm := NewIncrementalStatsManager(log, 5*time.Minute)
		sm.lastStatsTime = time.Now().Add(-2 * time.Second)
		sm.RecordReadMetric(0, 10*time.Millisecond, 2048)
		sm.RecordReadMetric(0, 5*time.Millisecond, -512)

		if got, _ := sm.TelemetryCounters(); got.BytesRead != 2048 {
			t.Fatalf("TelemetryCounters().BytesRead = %d, want 2048", got.BytesRead)
		}
		if got := sm.partitionReadStats[0].TotalReadSizeBytes.Load(); got != 2048 {
			t.Fatalf("partitionReadStats[0].TotalReadSizeBytes = %d, want 2048", got)
		}

		sm.ReportStats()
		if missing := missingSubstrings(logBuf.String(),
			"Read:           2",
			"Event Size: avg 1024.0 bytes (total 2.00 KB,",
		); len(missing) > 0 {
			t.Errorf("ReportStats() missing %v, got:\n%s", missing, logBuf.String())
		}

		logBuf.Reset()
		sm.lastStatsTime = time.Now().Add(-2 * time.Second)
		sm.RecordReadMetric(0, 10*time.Millisecond, 2048)
		sm.RecordReadMetric(0, 5*time.Millisecond, -512)

		if got := sm.partitionReadStats[0].TotalReadSizeBytes.Load(); got != 2048 {
			t.Fatalf("partitionReadStats[0].TotalReadSizeBytes before dry-run = %d, want 2048", got)
		}

		sm.ReportDryRunStats()
		if missing := missingSubstrings(logBuf.String(),
			"Read: 2",
			"Event Size: avg 1024.0 bytes (total 2.00 KB,",
		); len(missing) > 0 {
			t.Errorf("ReportDryRunStats() missing %v, got:\n%s", missing, logBuf.String())
		}
		if got, _ := sm.TelemetryCounters(); got.BytesRead != 4096 {
			t.Fatalf("TelemetryCounters().BytesRead after dry-run = %d, want 4096", got.BytesRead)
		}
	})

	t.Run("populates and resets all 5 compact histograms", func(t *testing.T) {
		log, logBuf := newBufferedLogger()

		sm := NewIncrementalStatsManager(log, 5*time.Minute)
		sm.lastStatsTime = time.Now().Add(-2 * time.Second)

		ops := []WriteOperation{{OpType: "insert"}}
		sm.RecordLatency("insert", ops, 15*time.Millisecond, 0, true)
		sm.RecordLatency("insert", ops, 40000*time.Millisecond, 1, true)
		sm.RecordBulkWrite(10, true)
		sm.RecordBulkWrite(5000, true)
		sm.RecordBulkWrite(20, false)
		sm.RecordBulkWrite(6000, false)
		sm.RecordReadMetric(0, 12*time.Millisecond, 2048)
		sm.RecordReadMetric(0, 35000*time.Millisecond, 4096)

		histograms := []*telemetry.LogLinearHistogram{
			&sm.bulkWriteLatenciesHistogram,
			&sm.orderedSizesHistogram,
			&sm.unorderedSizesHistogram,
			&sm.readNextLatenciesHistogram,
			&sm.readSizesHistogram,
		}
		gotPre := make([]int64, len(histograms))
		for i, h := range histograms {
			gotPre[i] = h.Count()
		}
		if diff := cmp.Diff([]int64{2, 2, 2, 2, 2}, gotPre); diff != "" {
			t.Fatalf("histogram counts before ReportStats mismatch (-want +got):\n%s", diff)
		}

		sm.ReportStats()
		if missing := missingSubstrings(logBuf.String(), "p100: 40s", "p100: 35s", "p100: 5000", "p100: 6000", "p100: 4.00 KB"); len(missing) > 0 {
			t.Errorf("ReportStats() missing %v, got:\n%s", missing, logBuf.String())
		}

		gotPost := make([]int64, len(histograms))
		for i, h := range histograms {
			gotPost[i] = h.Count()
		}
		if diff := cmp.Diff([]int64{0, 0, 0, 0, 0}, gotPost); diff != "" {
			t.Errorf("histogram counts after ReportStats mismatch (-want +got):\n%s", diff)
		}
	})
}

func TestIncrementalStatsManagerTelemetryCounters(t *testing.T) {
	// Nil receiver safety
	var nilSM *IncrementalStatsManager
	gotNilCounters, gotNilLag := nilSM.TelemetryCounters()
	if diff := cmp.Diff(telemetry.CDCCounters{}, gotNilCounters); diff != "" {
		t.Fatalf("nil TelemetryCounters() counters mismatch (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(telemetry.LagAccumulators{}, gotNilLag); diff != "" {
		t.Fatalf("nil TelemetryCounters() lag mismatch (-want +got):\n%s", diff)
	}
	if got := nilSM.DLQ(); got != nil {
		t.Fatalf("nil DLQ() = %v, want nil", got)
	}
	if got := nilSM.ResolvedCount(); got != 0 {
		t.Fatalf("nil ResolvedCount() = %d, want 0", got)
	}

	sm := NewIncrementalStatsManager(newDiscardLogger(), 5*time.Minute)
	mock := &mockDLQ{count: 3}
	sm.SetDLQ(mock)
	if sm.DLQ() != mock {
		t.Fatalf("DLQ() = %v, want %v", sm.DLQ(), mock)
	}

	ingestQueue := make(chan QueueEvent, 5)
	ingestQueue <- QueueEvent{}
	ingestQueue <- QueueEvent{}

	w1 := &Worker{id: 0, batchingQueue: make(chan interface{}, 5)}
	w1.batchingQueue <- struct{}{}
	w1.batchingQueue <- struct{}{}
	w1.batchingQueue <- struct{}{}
	w2 := &Worker{id: 1, batchingQueue: nil}
	sm.RegisterQueues([]*Worker{nil, w1, w2}, ingestQueue)

	// Record reads (negative sizeBytes clamps to 0)
	sm.RecordReadMetric(0, 10*time.Millisecond, 1000)
	sm.RecordReadMetric(1, 20*time.Millisecond, 2500)
	sm.RecordReadMetric(0, 5*time.Millisecond, -128)

	// 5 events received by workers: 2 applied, 1 failed, 1 updatedThenDeleted => 1 worker in-flight
	for i := 0; i < 3; i++ {
		sm.IncrementEventsWorkerReceived("insert")
	}
	sm.IncrementEventsWorkerReceived("update")
	sm.IncrementEventsWorkerReceived("delete")

	now := time.Now()
	sm.RecordLags([]WriteOperation{
		{
			OpType:            "insert",
			EventTime:         now.Add(-100 * time.Millisecond),
			ReadTime:          now.Add(-80 * time.Millisecond),
			WorkerReceiveTime: now.Add(-50 * time.Millisecond),
			SuccessTime:       now,
		},
		{
			OpType:            "delete",
			EventTime:         now.Add(-200 * time.Millisecond),
			ReadTime:          now.Add(-150 * time.Millisecond),
			WorkerReceiveTime: now.Add(-100 * time.Millisecond),
			SuccessTime:       now,
			SuccessAfterRetry: true,
		},
		{OpType: "insert", DLQed: true},
	})
	sm.IncrementUpdatedThenDeleted(0)
	sm.IncrementDuplicateKeys(4)
	sm.RecordBulkWrite(2, true)
	sm.RecordBulkWrite(1, false)
	sm.IncrementSequentialRetries("update", 3)
	sm.RecordDLQResolution(2)

	// InFlight = 2 (ingestQueue) + 3 (w1.batchingQueue) + (5 - (2 + 1 + 1)) = 6
	wantCounters := telemetry.CDCCounters{
		EventsRead:         3,
		EventsReceived:     5,
		EventsApplied:      2,
		EventsFailed:       1,
		DuplicatesSkipped:  4,
		UpdatedThenDeleted: 1,
		BytesRead:          3500,
		BatchesFlushed:     2,
		SequentialRetries:  3,
		InFlightEvents:     6,
	}

	gotCounters, gotLag := sm.TelemetryCounters()
	if diff := cmp.Diff(wantCounters, gotCounters); diff != "" {
		t.Fatalf("TelemetryCounters() counters mismatch (-want +got):\n%s", diff)
	}
	gotLagCounts := []int64{
		gotLag.EventToRead.Count,
		gotLag.ReadToWorkerReceive.Count,
		gotLag.ReceiveToApply.Count,
		gotLag.EndToEnd.Count,
		gotLag.EndToEndWithRetry.Count,
	}
	if diff := cmp.Diff([]int64{2, 2, 1, 1, 1}, gotLagCounts); diff != "" {
		t.Fatalf("lag counts mismatch (-want +got):\n%s", diff)
	}
	if sm.ResolvedCount() != 2 {
		t.Fatalf("ResolvedCount() = %d, want 2", sm.ResolvedCount())
	}

	// Cumulative counters and lag accumulators must survive ReportStats() untouched.
	sm.ReportStats()
	gotAfterReport, gotLagAfterReport := sm.TelemetryCounters()
	if diff := cmp.Diff(wantCounters, gotAfterReport); diff != "" {
		t.Fatalf("TelemetryCounters() changed after ReportStats() (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(gotLag, gotLagAfterReport); diff != "" {
		t.Fatalf("lag accumulators changed after ReportStats() (-want +got):\n%s", diff)
	}
	if sm.ResolvedCount() != 2 {
		t.Fatalf("ResolvedCount() changed after ReportStats(): got %d, want 2", sm.ResolvedCount())
	}

	// If terminal counts exceed eventsReceived, worker in-flight clamps at 0 instead of subtracting from queues.
	sm.IncrementEventsProcessed("insert", 10)
	clampedCounters, _ := sm.TelemetryCounters()
	if clampedCounters.InFlightEvents != 5 {
		t.Fatalf("InFlightEvents with terminal > received = %d, want 5 (queue depths only)", clampedCounters.InFlightEvents)
	}
}

func TestIncrementalStatsManagerTelemetryCountersConcurrent(t *testing.T) {
	sm := NewIncrementalStatsManager(newDiscardLogger(), 5*time.Minute)
	mock := &mockDLQ{count: 5}
	sm.SetDLQ(mock)

	ingestQueue := make(chan QueueEvent, 16)
	workers := []*Worker{
		{id: 0, batchingQueue: make(chan interface{}, 16)},
		{id: 1, batchingQueue: make(chan interface{}, 16)},
	}
	sm.RegisterQueues(workers, ingestQueue)

	const numWriters = 8
	const opsPerWriter = 100

	var wg sync.WaitGroup
	for w := 0; w < numWriters; w++ {
		wg.Add(1)
		workerID := 4096 + w*100
		go func(id int) {
			defer wg.Done()
			now := time.Now()
			for i := 0; i < opsPerWriter; i++ {
				sm.RecordReadMetric(id%4, time.Millisecond, 256)
				sm.IncrementEventsWorkerReceived("insert")
				sm.RecordBulkWrite(1, i%2 == 0)
				sm.RecordLatency("insert", []WriteOperation{{OpType: "insert"}}, 2*time.Millisecond, id, true)
				sm.RecordLags([]WriteOperation{{
					OpType:            "insert",
					EventTime:         now.Add(-5 * time.Millisecond),
					ReadTime:          now.Add(-3 * time.Millisecond),
					WorkerReceiveTime: now.Add(-1 * time.Millisecond),
					SuccessTime:       now,
				}})
				sm.IncrementEventsFailed("update", false, nil)
				sm.IncrementUpdatedThenDeleted(id)
				sm.IncrementDuplicateKeys(1)
				sm.IncrementSequentialRetries("insert", 1)
				sm.RecordDLQResolution(1)
			}
		}(workerID)
	}

	const numReporters = 4
	for r := 0; r < numReporters; r++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				if idx%2 == 0 {
					sm.ReportStats()
				} else {
					sm.ReportDryRunStats()
				}
				c, _ := sm.TelemetryCounters()
				if c.InFlightEvents < 0 {
					t.Errorf("negative InFlightEvents: %d", c.InFlightEvents)
				}
				_ = sm.DLQ()
				_ = sm.ResolvedCount()
				sm.RegisterQueues(workers, ingestQueue)
				sm.SetDLQ(mock)
			}
		}(r)
	}

	wg.Wait()

	const expectedOps = int64(numWriters * opsPerWriter)
	want := telemetry.CDCCounters{
		EventsRead:         expectedOps,
		EventsReceived:     expectedOps,
		EventsApplied:      expectedOps,
		EventsFailed:       expectedOps,
		DuplicatesSkipped:  expectedOps,
		UpdatedThenDeleted: expectedOps,
		BytesRead:          expectedOps * 256,
		BatchesFlushed:     expectedOps,
		SequentialRetries:  expectedOps,
	}
	got, gotLag := sm.TelemetryCounters()
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("TelemetryCounters() mismatch (-want +got):\n%s", diff)
	}
	if gotLag.EndToEnd.Count != expectedOps {
		t.Errorf("EndToEnd.Count = %d, want %d", gotLag.EndToEnd.Count, expectedOps)
	}
	if sm.ResolvedCount() != expectedOps {
		t.Errorf("ResolvedCount() = %d, want %d", sm.ResolvedCount(), expectedOps)
	}
}

func TestIncrementalStatsManagerActiveFailedCount(t *testing.T) {
	var nilSM *IncrementalStatsManager
	if got, ok := nilSM.ActiveFailedCount(); got != 0 || ok {
		t.Errorf("nil.ActiveFailedCount() = (%d, %v), want (0, false)", got, ok)
	}

	sm := NewIncrementalStatsManager(newDiscardLogger(), time.Hour)
	if got, ok := sm.ActiveFailedCount(); got != 0 || ok {
		t.Errorf("unset ActiveFailedCount() = (%d, %v), want (0, false)", got, ok)
	}

	var mu sync.RWMutex
	active := make(map[string]string)
	sm.SetActiveFailedIDs(active, &mu)
	if got, ok := sm.ActiveFailedCount(); got != 0 || !ok {
		t.Errorf("empty ledger ActiveFailedCount() = (%d, %v), want (0, true)", got, ok)
	}

	mu.Lock()
	active["db:col:s:d1"] = "incremental"
	active["db:col:s:d2"] = "incremental"
	mu.Unlock()
	if got, ok := sm.ActiveFailedCount(); got != 2 || !ok {
		t.Errorf("populated ledger ActiveFailedCount() = (%d, %v), want (2, true)", got, ok)
	}

	mu.Lock()
	delete(active, "db:col:s:d1")
	mu.Unlock()
	if got, ok := sm.ActiveFailedCount(); got != 1 || !ok {
		t.Errorf("after delete ActiveFailedCount() = (%d, %v), want (1, true)", got, ok)
	}

	// Verify concurrent ledger updates and reads are race-free under -race.
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := range 50 {
			mu.Lock()
			if i%2 == 0 {
				active["db:col:s:race"] = "incremental"
			} else {
				delete(active, "db:col:s:race")
			}
			mu.Unlock()
		}
	}()
	go func() {
		defer wg.Done()
		for range 50 {
			count, ok := sm.ActiveFailedCount()
			if !ok || count < 0 {
				t.Errorf("concurrent ActiveFailedCount() = (%d, %v), want (>=0, true)", count, ok)
			}
		}
	}()
	wg.Wait()

	sm.SetActiveFailedIDs(nil, nil)
	if got, ok := sm.ActiveFailedCount(); got != 0 || ok {
		t.Errorf("cleared ledger ActiveFailedCount() = (%d, %v), want (0, false)", got, ok)
	}
}
