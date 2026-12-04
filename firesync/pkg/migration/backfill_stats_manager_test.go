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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/telemetry"
	"github.com/google/go-cmp/cmp"
)

func TestBackfillStatsManager(t *testing.T) {
	log := logger.New()
	sm := NewBackfillStatsManager(log, 100*time.Millisecond, nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sm.Start(ctx)

	// Record some reads
	sm.RecordRead(10*time.Millisecond, 500)
	sm.RecordRead(20*time.Millisecond, 1500)   // 1.5 KB
	sm.RecordRead(100*time.Millisecond, 10240) // 10 KB

	sm.AddTargetCount(10)
	sm.RecordIngestQueueStall(100 * time.Millisecond)

	// Record worker received
	sm.RecordWorkerReceived(3)

	// Record some writes
	sm.RecordBulkWrite(50 * time.Millisecond)
	sm.RecordWriteResult(2, 1, 1, 1, 0)
	sm.IncrementSequentialRetries("replace", 1)

	// Trigger manual stats report
	sm.ReportStats(false)

	// Test stats manager with a throttler (active)
	cfgActive := config.BackfillRampUpConfig{
		Enabled:          true,
		StartQps:         500.0,
		RampRatePerMin:   0,
		UpdateIntervalMs: 100,
	}
	wtActive := NewWriteThrottler(cfgActive, 100)
	sm.SetThrottler(wtActive)
	sm.ReportStats(false)

	// Test stats manager with a throttler (inactive/Inf QPS)
	cfgHigh := config.BackfillRampUpConfig{
		Enabled:          true,
		StartQps:         100000.0,
		RampRatePerMin:   0,
		UpdateIntervalMs: 100,
	}
	wtHigh := NewWriteThrottler(cfgHigh, 100)
	sm.SetThrottler(wtHigh)
	sm.ReportStats(false)

	// Wait a bit to ensure ticker fires (doesn't fail/panic)
	time.Sleep(150 * time.Millisecond)

	// Final report
	sm.ReportStats(true)
}

func TestBackfillStatsManagerDLQWarning(t *testing.T) {
	log := logger.New()
	var logBuf bytes.Buffer
	log.Logger.SetOutput(&logBuf)

	sm := NewBackfillStatsManager(log, 5*time.Minute, nil)

	// 1. DLQ is nil -> no warning
	sm.ReportStats(false)
	if strings.Contains(logBuf.String(), "DLQ WARNING") {
		t.Errorf("did not expect DLQ WARNING with nil DLQ, got log: %s", logBuf.String())
	}
	logBuf.Reset()

	// 2. DLQ count <= 100 -> no warning
	mock := &mockDLQ{count: 100}
	sm.SetDLQ(mock)
	sm.ReportStats(false)
	if strings.Contains(logBuf.String(), "DLQ WARNING") {
		t.Errorf("did not expect DLQ WARNING with count 100, got log: %s", logBuf.String())
	}
	logBuf.Reset()

	// 3. DLQ count > 100 -> warning
	atomic.StoreInt64(&mock.count, 101)
	sm.ReportStats(false)
	if !strings.Contains(logBuf.String(), "DLQ WARNING") {
		t.Errorf("expected DLQ WARNING with count 101, got log: %s", logBuf.String())
	}
}

func TestBackfillStatsManagerExactReadBytes(t *testing.T) {
	log, logBuf := newBufferedLogger()

	sm := NewBackfillStatsManager(log, 5*time.Minute, nil)
	sm.lastStatsTime = time.Now().Add(-2 * time.Second)

	sm.RecordRead(5*time.Millisecond, 500)
	sm.RecordRead(15*time.Millisecond, 1500)
	sm.RecordRead(25*time.Millisecond, 10240)
	// Negative sizeBytes must clamp to 0 without reducing total read bytes.
	sm.RecordRead(5*time.Millisecond, -256)

	const wantBytes int64 = 500 + 1500 + 10240
	if got := sm.TelemetryCounters().BytesRead; got != wantBytes {
		t.Fatalf("TelemetryCounters().BytesRead = %d, want %d", got, wantBytes)
	}

	sm.ReportStats(false)
	// 12240 bytes = 11.95 KB; avg across 4 reads = 3060.0 bytes
	if missing := missingSubstrings(logBuf.String(), "Read:           4", "avg 3060.0 bytes", "total 11.95 KB"); len(missing) > 0 {
		t.Errorf("log missing %v, got:\n%s", missing, logBuf.String())
	}
}

func TestBackfillStatsManagerFinalReportCumulative(t *testing.T) {
	t.Run("aggregates multiple intervals and merged percentiles", func(t *testing.T) {
		log, logBuf := newBufferedLogger()

		sm := NewBackfillStatsManager(log, 5*time.Minute, nil)
		sm.startTime = time.Now().Add(-10 * time.Second)
		sm.lastStatsTime = time.Now().Add(-5 * time.Second)

		// Interval 1
		sm.AddTargetCount(5)
		sm.RecordRead(10*time.Millisecond, 2000)
		sm.RecordRead(20*time.Millisecond, 3000)
		sm.RecordWorkerReceived(2)
		sm.RecordBulkWrite(40 * time.Millisecond)
		sm.RecordWriteResult(2, 0, 0, 0, 0)
		sm.IncrementSequentialRetries("insert", 1)
		sm.RecordDLQResolution(1)
		sm.RecordIngestQueueStall(50 * time.Millisecond)
		sm.ReportStats(false)

		// Interval 2
		sm.lastStatsTime = time.Now().Add(-2 * time.Second)
		sm.RecordRead(100*time.Millisecond, 5000)
		sm.RecordWorkerReceived(1)
		sm.RecordBulkWrite(200 * time.Millisecond)
		sm.RecordWriteResult(0, 1, 1, 1, 1)
		sm.IncrementSequentialRetries("update", 2)
		sm.RecordIngestQueueStall(150 * time.Millisecond)
		sm.ReportStats(false)

		// Empty Interval 3 followed by final report
		logBuf.Reset()
		sm.ReportStats(true)

		if missing := missingSubstrings(logBuf.String(),
			"Initial Backfill FINAL statistics summary",
			"Read:           3",
			"WorkerReceived: 3",
			"Processed (Total): 4",
			"Applied: 2",
			"Skipped Duplicates: 1",
			"Failed:         1",
			"p100: 200ms",
			"Sequential Retries:   3",
			"[Inserts: 1, Updates: 2, Deletes: 0, Replaces: 0]",
			"Worker QPS: [Active: 2]",
			"DLQ'ed: 1 (Resolved: 1)",
			"p100: 100ms",
			"total 9.77 KB",
			"p100: 4.00 KB",
			"Cursor blocked waiting for workers: 200ms",
		); len(missing) > 0 {
			t.Errorf("FINAL report missing %v, got:\n%s", missing, logBuf.String())
		}
	})

	t.Run("zero duration and empty histograms do not skip or print negative latencies", func(t *testing.T) {
		log, logBuf := newBufferedLogger()

		sm := NewBackfillStatsManager(log, 5*time.Minute, nil)
		sm.RecordWriteResult(3, 0, 0, 0, 0)
		sm.RecordWriteResult(2, 0, 0, 0, 1)
		future := time.Now().Add(time.Second)
		sm.lastStatsTime = future
		sm.startTime = future

		sm.ReportStats(true)
		if missing := missingSubstrings(logBuf.String(),
			"Initial Backfill FINAL statistics summary",
			"Worker QPS: [Active: 2] [p50: 0.00, p90: 0.00, p99: 0.00, p100: 0.00]",
			"Fetch Latency: avg 0s (p50: N/A, p99: N/A, p100: N/A)",
			"BulkWrite Latency:    [p50: N/A, p90: N/A, p99: N/A, p100: N/A]",
		); len(missing) > 0 {
			t.Errorf("zero-duration FINAL report missing %v, got:\n%s", missing, logBuf.String())
		}
	})

	t.Run("non-positive duration guards non-zero read byte rate", func(t *testing.T) {
		log, logBuf := newBufferedLogger()

		sm := NewBackfillStatsManager(log, 5*time.Minute, nil)
		sm.RecordRead(10*time.Millisecond, 2048)
		future := time.Now().Add(time.Second)
		sm.lastStatsTime = future
		sm.startTime = future

		sm.ReportStats(false)
		if missing := missingSubstrings(logBuf.String(),
			"Read:           1 (0.00 docs/sec)",
			"Document Size: avg 2048.0 bytes (total 2.00 KB, rate 0 B/sec)",
		); len(missing) > 0 {
			t.Errorf("interval ReportStats(false) missing %v, got:\n%s", missing, logBuf.String())
		}

		logBuf.Reset()
		sm.startTime = time.Now().Add(time.Second)
		sm.ReportStats(true)
		if missing := missingSubstrings(logBuf.String(),
			"Initial Backfill FINAL statistics summary",
			"Read:           1 (0.00 docs/sec)",
			"Document Size: avg 2048.0 bytes (total 2.00 KB, rate 0 B/sec)",
		); len(missing) > 0 {
			t.Errorf("final ReportStats(true) missing %v, got:\n%s", missing, logBuf.String())
		}
	})
}

func TestBackfillStatsManagerHighWorkerIDs(t *testing.T) {
	log, logBuf := newBufferedLogger()

	sm := NewBackfillStatsManager(log, 5*time.Minute, nil)
	sm.lastStatsTime = time.Now().Add(-time.Second)

	sm.RecordWriteResult(1, 0, 0, 0, 0)
	sm.RecordWriteResult(2, 0, 0, 0, 4096)
	sm.RecordWriteResult(3, 0, 0, 0, 10000)
	sm.RecordWriteResult(4, 0, 0, 0, telemetry.MaxWorkers-1)
	// Out-of-range worker IDs must be ignored cleanly by the worker table.
	sm.RecordWriteResult(5, 0, 0, 0, -1)
	sm.RecordWriteResult(6, 0, 0, 0, telemetry.MaxWorkers)

	sm.ReportStats(false)
	if missing := missingSubstrings(logBuf.String(), "Worker QPS: [Active: 4]"); len(missing) > 0 {
		t.Errorf("interval report missing %v, got:\n%s", missing, logBuf.String())
	}

	logBuf.Reset()
	sm.startTime = time.Now().Add(-2 * time.Second)
	sm.ReportStats(true)
	if missing := missingSubstrings(logBuf.String(), "Worker QPS: [Active: 4]"); len(missing) > 0 {
		t.Errorf("FINAL report missing %v, got:\n%s", missing, logBuf.String())
	}
}

func TestBackfillStatsManagerTelemetryCountersAndDiscarded(t *testing.T) {
	// Nil receiver safety
	var nilSM *BackfillStatsManager
	nilSM.RecordDiscarded(5)
	nilSM.ReportStats(true)
	nilSM.SetDLQ(&mockDLQ{count: 1})
	nilSM.SetThrottler(nil)
	if diff := cmp.Diff(telemetry.BackfillCounters{}, nilSM.TelemetryCounters()); diff != "" {
		t.Fatalf("nil TelemetryCounters() mismatch (-want +got):\n%s", diff)
	}
	if got := nilSM.DLQ(); got != nil {
		t.Fatalf("nil DLQ() = %v, want nil", got)
	}
	if got := nilSM.ResolvedCount(); got != 0 {
		t.Fatalf("nil ResolvedCount() = %d, want 0", got)
	}

	sm := NewBackfillStatsManager(newDiscardLogger(), 5*time.Minute, nil)

	mock := &mockDLQ{count: 7}
	sm.SetDLQ(mock)
	if sm.DLQ() != mock {
		t.Fatalf("DLQ() = %v, want %v", sm.DLQ(), mock)
	}

	sm.AddTargetCount(100)
	sm.RecordRead(10*time.Millisecond, 1234)
	sm.RecordRead(20*time.Millisecond, 5678)
	sm.RecordBulkWrite(30 * time.Millisecond)
	sm.RecordBulkWrite(40 * time.Millisecond)
	sm.RecordWriteResult(10, 2, 3, 1, 5000)
	sm.IncrementSequentialRetries("insert", 2)
	sm.IncrementSequentialRetries("delete", 3)
	sm.RecordDLQResolution(4)

	// Zero and negative discarded counts are ignored.
	sm.RecordDiscarded(0)
	sm.RecordDiscarded(-5)
	sm.RecordDiscarded(6)

	want := telemetry.BackfillCounters{
		TargetDocs:        100,
		DocsRead:          2,
		DocsApplied:       10,
		DocsFailed:        2,
		DuplicatesSkipped: 3,
		DocsDiscarded:     6,
		BytesRead:         1234 + 5678,
		BatchesFlushed:    2,
		SequentialRetries: 5,
	}

	if diff := cmp.Diff(want, sm.TelemetryCounters()); diff != "" {
		t.Fatalf("TelemetryCounters() before ReportStats mismatch (-want +got):\n%s", diff)
	}
	if got := sm.ResolvedCount(); got != 4 {
		t.Fatalf("ResolvedCount() = %d, want 4", got)
	}

	// TelemetryCounters and ResolvedCount must remain non-destructive across ReportStats.
	sm.ReportStats(false)
	if diff := cmp.Diff(want, sm.TelemetryCounters()); diff != "" {
		t.Fatalf("TelemetryCounters() after ReportStats(false) mismatch (-want +got):\n%s", diff)
	}
	sm.ReportStats(true)
	if diff := cmp.Diff(want, sm.TelemetryCounters()); diff != "" {
		t.Fatalf("TelemetryCounters() after ReportStats(true) mismatch (-want +got):\n%s", diff)
	}
	if got := sm.ResolvedCount(); got != 4 {
		t.Fatalf("ResolvedCount() after ReportStats(true) = %d, want 4", got)
	}
}

func TestBackfillStatsManagerConcurrentReportAndTelemetry(t *testing.T) {
	sm := NewBackfillStatsManager(newDiscardLogger(), 5*time.Minute, nil)
	mock := &mockDLQ{count: 5}
	sm.SetDLQ(mock)

	const numWriters = 8
	const opsPerWriter = 100

	var wg sync.WaitGroup
	for w := 0; w < numWriters; w++ {
		wg.Add(1)
		workerID := 4096 + w*100
		go func(id int) {
			defer wg.Done()
			for i := 0; i < opsPerWriter; i++ {
				sm.RecordRead(time.Duration(i+1)*time.Millisecond, 512)
				sm.RecordWorkerReceived(1)
				sm.RecordBulkWrite(2 * time.Millisecond)
				sm.RecordWriteResult(1, 0, 0, 0, id)
				sm.IncrementSequentialRetries("replace", 1)
				sm.RecordDiscarded(1)
				sm.RecordDLQResolution(1)
				sm.RecordIngestQueueStall(time.Millisecond)
			}
		}(workerID)
	}

	const numReporters = 4
	for r := 0; r < numReporters; r++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for i := 0; i < 20; i++ {
				sm.ReportStats(i%5 == 0)
				_ = sm.TelemetryCounters()
				_ = sm.DLQ()
				_ = sm.ResolvedCount()
				if idx%2 == 0 {
					sm.SetDLQ(mock)
				}
			}
		}(r)
	}

	wg.Wait()

	const expectedOps = int64(numWriters * opsPerWriter)
	want := telemetry.BackfillCounters{
		DocsRead:          expectedOps,
		DocsApplied:       expectedOps,
		DocsDiscarded:     expectedOps,
		BytesRead:         expectedOps * 512,
		BatchesFlushed:    expectedOps,
		SequentialRetries: expectedOps,
	}
	if diff := cmp.Diff(want, sm.TelemetryCounters()); diff != "" {
		t.Errorf("TelemetryCounters() mismatch (-want +got):\n%s", diff)
	}
	if got := sm.ResolvedCount(); got != expectedOps {
		t.Errorf("ResolvedCount() = %d, want %d", got, expectedOps)
	}
}
