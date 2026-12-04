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
	"context"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/telemetry"
	"golang.org/x/time/rate"
)

// BackfillStatsManager tracks and logs performance metrics specifically for the one-time backfill phase.
type BackfillStatsManager struct {
	mu            sync.Mutex // Protects throttler and dlq (lock order: reportMu -> mu)
	reportMu      sync.Mutex // Serializes ReportStats; protects lastStatsTime and cumulative histogram snapshots
	log           *logger.Logger
	lastStatsTime time.Time
	startTime     time.Time
	interval      time.Duration
	DryRun        bool
	incStats      *IncrementalStatsManager // Reference to connection pool monitor
	stopped       atomic.Bool

	// Read metrics (atomically tracked; readCount and totalReadLatencyNs are read by tests)
	readCount                  atomic.Int64
	readSizeBytes              atomic.Int64
	totalReadLatencyNs         atomic.Int64
	readNextLatenciesHistogram telemetry.LogLinearHistogram // fetch latency in ms
	readSizesHistogram         telemetry.LogLinearHistogram // document size in KB

	// Write metrics (atomically tracked)
	workerReceived atomic.Int64
	successCount   atomic.Int64
	failedCount    atomic.Int64
	duplicateKeys  atomic.Int64
	dlqCount       atomic.Int64
	resolvedCount  atomic.Int64

	// Bulk write latency
	totalBulkWriteLatencyNs   atomic.Int64
	bulkWriteCount            atomic.Int64
	bulkWriteLatencyHistogram telemetry.LogLinearHistogram // bulk write latency in ms

	// Retry metrics (atomically tracked)
	sequentialRetries         atomic.Int64
	sequentialRetriesInserts  atomic.Int64
	sequentialRetriesUpdates  atomic.Int64
	sequentialRetriesDeletes  atomic.Int64
	sequentialRetriesReplaces atomic.Int64

	// Worker metrics
	workerProcessedSinceLastStats telemetry.WorkerCounterTable

	// Progress & ETC
	targetCount         atomic.Int64
	cumulativeProcessed atomic.Int64

	// Ingestion backpressure
	ingestQueueStallNs atomic.Int64

	// Non-destructive cumulative metrics (never reset by ReportStats)
	cumulativeReadCount                 atomic.Int64
	cumulativeReadBytes                 atomic.Int64
	cumulativeReadLatencyNs             atomic.Int64
	cumulativeWorkerReceived            atomic.Int64
	cumulativeApplied                   atomic.Int64
	cumulativeFailed                    atomic.Int64
	cumulativeDuplicates                atomic.Int64
	cumulativeDLQCount                  atomic.Int64
	cumulativeDiscarded                 atomic.Int64
	cumulativeResolvedCount             atomic.Int64
	cumulativeBatchesFlushed            atomic.Int64
	cumulativeBulkWriteLatencyNs        atomic.Int64
	cumulativeSequentialRetries         atomic.Int64
	cumulativeSequentialRetriesInserts  atomic.Int64
	cumulativeSequentialRetriesUpdates  atomic.Int64
	cumulativeSequentialRetriesDeletes  atomic.Int64
	cumulativeSequentialRetriesReplaces atomic.Int64
	cumulativeIngestQueueStallNs        atomic.Int64
	cumulativeWorkerProcessed           telemetry.WorkerCounterTable

	// Cumulative merged histogram snapshots (protected by reportMu)
	cumulativeReadNextLatencies  telemetry.HistogramSnapshot
	cumulativeReadSizes          telemetry.HistogramSnapshot
	cumulativeBulkWriteLatencies telemetry.HistogramSnapshot

	// Write Throttler and DLQ (protected by mu)
	throttler *WriteThrottler
	dlq       DLQ
}

// NewBackfillStatsManager creates a new BackfillStatsManager
func NewBackfillStatsManager(log *logger.Logger, interval time.Duration, incStats *IncrementalStatsManager) *BackfillStatsManager {
	now := time.Now()
	return &BackfillStatsManager{
		log:           log,
		interval:      interval,
		startTime:     now,
		lastStatsTime: now,
		incStats:      incStats,
	}
}

// SetDLQ sets the DLQ reference for monitoring.
func (sm *BackfillStatsManager) SetDLQ(dlq DLQ) {
	if sm == nil {
		return
	}
	sm.mu.Lock()
	defer sm.mu.Unlock()
	sm.dlq = dlq
}

// DLQ returns the configured DLQ reference, or nil if unset or on a nil receiver.
func (sm *BackfillStatsManager) DLQ() DLQ {
	if sm == nil {
		return nil
	}
	sm.mu.Lock()
	defer sm.mu.Unlock()
	return sm.dlq
}

// SetThrottler sets the write throttler reference for metrics reporting.
func (sm *BackfillStatsManager) SetThrottler(wt *WriteThrottler) {
	if sm == nil {
		return
	}
	sm.mu.Lock()
	defer sm.mu.Unlock()
	sm.throttler = wt
}

// Start runs the periodic statistics reporting loop.
// Calling Start after Stop resets the stopped flag under reportMu so the manager can be restarted,
// provided any prior Start's context was canceled first (stale ticks from a canceled run are
// rejected on ctx.Err() under reportMu).
func (sm *BackfillStatsManager) Start(ctx context.Context) {
	if sm == nil || sm.interval <= 0 || ctx.Err() != nil {
		return
	}
	sm.reportMu.Lock()
	sm.stopped.Store(false)
	sm.reportMu.Unlock()

	ticker := time.NewTicker(sm.interval)
	go func() {
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				if sm.stopped.Load() || ctx.Err() != nil {
					return
				}
				sm.reportStats(ctx, false)
			case <-ctx.Done():
				return
			}
		}
	}()
}

// Stop stops the background reporting loop and prevents further non-final prints until a
// subsequent Start call. Acquiring and releasing reportMu waits for any in-flight non-final
// report to finish before returning, preventing post-Stop pool-counter swaps once CDC begins.
func (sm *BackfillStatsManager) Stop() {
	if sm == nil {
		return
	}
	sm.stopped.Store(true)
	sm.reportMu.Lock()
	sm.reportMu.Unlock()
}

// RecordRead records metrics for a document fetched from the source database cursor.
func (sm *BackfillStatsManager) RecordRead(latency time.Duration, sizeBytes int) {
	if sm == nil {
		return
	}
	b := int64(sizeBytes)
	if b < 0 {
		b = 0
	}

	sm.readCount.Add(1)
	sm.cumulativeReadCount.Add(1)
	sm.readSizeBytes.Add(b)
	sm.cumulativeReadBytes.Add(b)
	sm.totalReadLatencyNs.Add(int64(latency))
	sm.cumulativeReadLatencyNs.Add(int64(latency))

	latencyMs := int64(latency / time.Millisecond)
	sm.readNextLatenciesHistogram.Record(latencyMs)

	sizeKb := b / 1024
	sm.readSizesHistogram.Record(sizeKb)
}

// RecordWorkerReceived increments the count of documents received by write workers.
func (sm *BackfillStatsManager) RecordWorkerReceived(count int64) {
	if sm == nil {
		return
	}
	sm.workerReceived.Add(count)
	sm.cumulativeWorkerReceived.Add(count)
}

// RecordWriteResult records document write result counts.
func (sm *BackfillStatsManager) RecordWriteResult(succeeded, failed, duplicates, dlq int64, workerID int) {
	if sm == nil {
		return
	}
	sm.successCount.Add(succeeded)
	sm.failedCount.Add(failed)
	sm.duplicateKeys.Add(duplicates)
	sm.dlqCount.Add(dlq)

	sm.cumulativeApplied.Add(succeeded)
	sm.cumulativeFailed.Add(failed)
	sm.cumulativeDuplicates.Add(duplicates)
	sm.cumulativeDLQCount.Add(dlq)

	processed := succeeded + failed + duplicates
	sm.cumulativeProcessed.Add(processed)
	sm.workerProcessedSinceLastStats.Add(workerID, processed)
	sm.cumulativeWorkerProcessed.Add(workerID, processed)
}

// RecordDiscarded records documents discarded before or during backfill.
func (sm *BackfillStatsManager) RecordDiscarded(count int64) {
	if sm == nil || count <= 0 {
		return
	}
	sm.cumulativeDiscarded.Add(count)
}

// RecordDLQResolution records document DLQ resolution counts.
func (sm *BackfillStatsManager) RecordDLQResolution(count int64) {
	if sm == nil {
		return
	}
	sm.resolvedCount.Add(count)
	sm.cumulativeResolvedCount.Add(count)
}

// ResolvedCount returns the cumulative count of resolved DLQ records.
func (sm *BackfillStatsManager) ResolvedCount() int64 {
	if sm == nil {
		return 0
	}
	return sm.cumulativeResolvedCount.Load()
}

// RecordBulkWrite records bulk write latency.
func (sm *BackfillStatsManager) RecordBulkWrite(latency time.Duration) {
	if sm == nil {
		return
	}
	sm.totalBulkWriteLatencyNs.Add(int64(latency))
	sm.bulkWriteCount.Add(1)
	sm.cumulativeBulkWriteLatencyNs.Add(int64(latency))
	sm.cumulativeBatchesFlushed.Add(1)

	latencyMs := int64(latency / time.Millisecond)
	sm.bulkWriteLatencyHistogram.Record(latencyMs)
}

// IncrementSequentialRetries increments the count of sequential retries thread-safely and lock-freely
func (sm *BackfillStatsManager) IncrementSequentialRetries(opType string, count int64) {
	if sm == nil {
		return
	}
	sm.sequentialRetries.Add(count)
	sm.cumulativeSequentialRetries.Add(count)
	switch opType {
	case "insert":
		sm.sequentialRetriesInserts.Add(count)
		sm.cumulativeSequentialRetriesInserts.Add(count)
	case "update":
		sm.sequentialRetriesUpdates.Add(count)
		sm.cumulativeSequentialRetriesUpdates.Add(count)
	case "delete":
		sm.sequentialRetriesDeletes.Add(count)
		sm.cumulativeSequentialRetriesDeletes.Add(count)
	case "replace":
		sm.sequentialRetriesReplaces.Add(count)
		sm.cumulativeSequentialRetriesReplaces.Add(count)
	}
}

// AddTargetCount increases the expected total document count of the backfill.
func (sm *BackfillStatsManager) AddTargetCount(count int64) {
	if sm == nil {
		return
	}
	sm.targetCount.Add(count)
}

// RecordIngestQueueStall records time spent waiting for worker channels to accept batches.
func (sm *BackfillStatsManager) RecordIngestQueueStall(d time.Duration) {
	if sm == nil {
		return
	}
	ns := d.Nanoseconds()
	sm.ingestQueueStallNs.Add(ns)
	sm.cumulativeIngestQueueStallNs.Add(ns)
}

// TelemetryCounters returns a non-destructive snapshot of cumulative backfill counters.
// Terminal counters are loaded before DocsRead so in-flight counts never undercount.
func (sm *BackfillStatsManager) TelemetryCounters() telemetry.BackfillCounters {
	if sm == nil {
		return telemetry.BackfillCounters{}
	}
	applied := sm.cumulativeApplied.Load()
	failed := sm.cumulativeFailed.Load()
	duplicates := sm.cumulativeDuplicates.Load()
	discarded := sm.cumulativeDiscarded.Load()
	readCount := sm.cumulativeReadCount.Load()
	targetCount := sm.targetCount.Load()
	bytesRead := sm.cumulativeReadBytes.Load()
	batchesFlushed := sm.cumulativeBatchesFlushed.Load()
	sequentialRetries := sm.cumulativeSequentialRetries.Load()

	return telemetry.BackfillCounters{
		TargetDocs:        targetCount,
		DocsRead:          readCount,
		DocsApplied:       applied,
		DocsFailed:        failed,
		DuplicatesSkipped: duplicates,
		DocsDiscarded:     discarded,
		BytesRead:         bytesRead,
		BatchesFlushed:    batchesFlushed,
		SequentialRetries: sequentialRetries,
	}
}

// ReportStats logs the metrics, resetting interval counters.
// When isFinal is true, it logs full-run cumulative metrics over the lifetime since startTime.
func (sm *BackfillStatsManager) ReportStats(isFinal bool) {
	sm.reportStats(context.Background(), isFinal)
}

func (sm *BackfillStatsManager) reportStats(ctx context.Context, isFinal bool) {
	if sm == nil {
		return
	}

	sm.reportMu.Lock()
	defer sm.reportMu.Unlock()
	if !isFinal && (sm.stopped.Load() || (ctx != nil && ctx.Err() != nil)) {
		return
	}

	// Always swap interval counters, histograms, and worker table so every interval is drained cleanly.
	readCount := sm.readCount.Swap(0)
	totalReadSizeBytes := sm.readSizeBytes.Swap(0)
	totalReadLatencyNs := sm.totalReadLatencyNs.Swap(0)
	workerReceived := sm.workerReceived.Swap(0)
	successCount := sm.successCount.Swap(0)
	failedCount := sm.failedCount.Swap(0)
	duplicateKeys := sm.duplicateKeys.Swap(0)
	dlqCount := sm.dlqCount.Swap(0)
	resolvedCount := sm.resolvedCount.Swap(0)
	ingestQueueStall := time.Duration(sm.ingestQueueStallNs.Swap(0))

	totalBulkWriteLatencyNs := sm.totalBulkWriteLatencyNs.Swap(0)
	bulkWriteCount := sm.bulkWriteCount.Swap(0)
	sequentialRetries := sm.sequentialRetries.Swap(0)
	sequentialRetriesInserts := sm.sequentialRetriesInserts.Swap(0)
	sequentialRetriesUpdates := sm.sequentialRetriesUpdates.Swap(0)
	sequentialRetriesDeletes := sm.sequentialRetriesDeletes.Swap(0)
	sequentialRetriesReplaces := sm.sequentialRetriesReplaces.Swap(0)

	targetCount := sm.targetCount.Load()
	cumulativeProcessed := sm.cumulativeProcessed.Load()

	readNextLatenciesSnap := sm.readNextLatenciesHistogram.SwapAndReset()
	sm.cumulativeReadNextLatencies.Merge(readNextLatenciesSnap)

	readSizesSnap := sm.readSizesHistogram.SwapAndReset()
	sm.cumulativeReadSizes.Merge(readSizesSnap)

	bulkWriteLatenciesSnap := sm.bulkWriteLatencyHistogram.SwapAndReset()
	sm.cumulativeBulkWriteLatencies.Merge(bulkWriteLatenciesSnap)

	workerProcessed := sm.workerProcessedSinceLastStats.SwapAndReset()

	now := time.Now()
	duration := now.Sub(sm.lastStatsTime)
	sm.lastStatsTime = now

	header := "Initial Backfill statistics"
	if isFinal {
		header = "Initial Backfill FINAL statistics summary"
		duration = now.Sub(sm.startTime)

		readCount = sm.cumulativeReadCount.Load()
		totalReadSizeBytes = sm.cumulativeReadBytes.Load()
		totalReadLatencyNs = sm.cumulativeReadLatencyNs.Load()
		workerReceived = sm.cumulativeWorkerReceived.Load()
		successCount = sm.cumulativeApplied.Load()
		failedCount = sm.cumulativeFailed.Load()
		duplicateKeys = sm.cumulativeDuplicates.Load()
		dlqCount = sm.cumulativeDLQCount.Load()
		resolvedCount = sm.cumulativeResolvedCount.Load()
		ingestQueueStall = time.Duration(sm.cumulativeIngestQueueStallNs.Load())

		totalBulkWriteLatencyNs = sm.cumulativeBulkWriteLatencyNs.Load()
		bulkWriteCount = sm.cumulativeBatchesFlushed.Load()
		sequentialRetries = sm.cumulativeSequentialRetries.Load()
		sequentialRetriesInserts = sm.cumulativeSequentialRetriesInserts.Load()
		sequentialRetriesUpdates = sm.cumulativeSequentialRetriesUpdates.Load()
		sequentialRetriesDeletes = sm.cumulativeSequentialRetriesDeletes.Load()
		sequentialRetriesReplaces = sm.cumulativeSequentialRetriesReplaces.Load()

		readNextLatenciesSnap = sm.cumulativeReadNextLatencies
		readSizesSnap = sm.cumulativeReadSizes
		bulkWriteLatenciesSnap = sm.cumulativeBulkWriteLatencies
		workerProcessed = sm.cumulativeWorkerProcessed.Snapshot()
	}

	sm.mu.Lock()
	wt := sm.throttler
	dlq := sm.dlq
	sm.mu.Unlock()

	var rateRead, rateReceived, rateSuccess, rateFailed, rateDuplicates, rateProcessed, rateSequentialRetries, rateBytesRead float64
	if durationSec := duration.Seconds(); durationSec > 0 {
		rateRead = float64(readCount) / durationSec
		rateReceived = float64(workerReceived) / durationSec
		rateSuccess = float64(successCount) / durationSec
		rateFailed = float64(failedCount) / durationSec
		rateDuplicates = float64(duplicateKeys) / durationSec
		rateProcessed = float64(successCount+failedCount+duplicateKeys) / durationSec
		rateSequentialRetries = float64(sequentialRetries) / durationSec
		rateBytesRead = float64(totalReadSizeBytes) / durationSec
	}

	sequentialRetriesBreakdown := ""
	if sequentialRetries > 0 {
		sequentialRetriesBreakdown = fmt.Sprintf(" [Inserts: %d, Updates: %d, Deletes: %d, Replaces: %d]",
			sequentialRetriesInserts, sequentialRetriesUpdates, sequentialRetriesDeletes, sequentialRetriesReplaces)
	}

	// Calculate read fetch latency percentiles (p50, p99, p100)
	readLatencyRes := readNextLatenciesSnap.Percentiles([]float64{0.50, 0.99, 1.00})
	p50Read := formatMs(readLatencyRes[0])
	p99Read := formatMs(readLatencyRes[1])
	p100Read := formatMs(readLatencyRes[2])

	// Calculate read sizes percentiles (p50, p90, p100)
	readSizesRes := readSizesSnap.Percentiles([]float64{0.50, 0.90, 1.00})
	formatSize := func(kb int) string {
		if kb == -1 {
			return "N/A"
		}
		return formatBytes(int64(kb) * 1024)
	}
	p50Size := formatSize(readSizesRes[0])
	p90Size := formatSize(readSizesRes[1])
	p100Size := formatSize(readSizesRes[2])

	// Calculate bulk write latency percentiles (p50, p90, p99, p100)
	bulkWriteLatencyRes := bulkWriteLatenciesSnap.Percentiles([]float64{0.50, 0.90, 0.99, 1.00})
	p50BulkWrite := formatMs(bulkWriteLatencyRes[0])
	p90BulkWrite := formatMs(bulkWriteLatencyRes[1])
	p99BulkWrite := formatMs(bulkWriteLatencyRes[2])
	p100BulkWrite := formatMs(bulkWriteLatencyRes[3])

	// Calculate worker QPS stats
	var workerQps []float64
	for _, count := range workerProcessed {
		if count > 0 {
			var qps float64
			if duration.Seconds() > 0 {
				qps = float64(count) / duration.Seconds()
			}
			workerQps = append(workerQps, qps)
		}
	}
	activeWorkers := len(workerQps)
	var wQpsP50, wQpsP90, wQpsP99, wQpsP100 float64
	if activeWorkers > 0 {
		sort.Float64s(workerQps)
		wQpsP50 = workerQps[int(float64(activeWorkers)*0.50)]
		wQpsP90 = workerQps[int(float64(activeWorkers)*0.90)]
		wQpsP99 = workerQps[int(float64(activeWorkers)*0.99)]
		wQpsP100 = workerQps[activeWorkers-1]
	}

	// Calculate read fetch latency, document size, and bulk write latency averages
	avgReadLatency := time.Duration(0)
	if readCount > 0 {
		avgReadLatency = time.Duration(totalReadLatencyNs / readCount)
	}
	avgReadSize := 0.0
	if readCount > 0 {
		avgReadSize = float64(totalReadSizeBytes) / float64(readCount)
	}
	avgBulkWriteLatency := time.Duration(0)
	if bulkWriteCount > 0 {
		avgBulkWriteLatency = time.Duration(totalBulkWriteLatencyNs / bulkWriteCount)
	}

	progressStr := ""
	if targetCount > 0 {
		pct := float64(cumulativeProcessed) / float64(targetCount) * 100.0
		if pct > 100.0 {
			pct = 100.0
		}

		remainingStr := "N/A"
		totalDuration := now.Sub(sm.startTime)
		if totalDuration.Seconds() > 0 {
			overallRate := float64(cumulativeProcessed) / totalDuration.Seconds()
			if overallRate > 0 {
				remainingDocs := targetCount - cumulativeProcessed
				if remainingDocs < 0 {
					remainingDocs = 0
				}
				remainingDuration := time.Duration(float64(remainingDocs)/overallRate) * time.Second
				remainingStr = remainingDuration.Round(time.Second).String()
			}
		}

		progressStr = fmt.Sprintf("  - Progress:         %.1f%% (%d / %d docs) [Remaining: %s]\n",
			pct, cumulativeProcessed, targetCount, remainingStr)
	}

	throttlerStr := ""
	if wt != nil {
		limit := wt.Limit()
		if limit == rate.Inf {
			throttlerStr = "  - Throttler:      Inactive (Limit: Inf QPS)\n"
		} else {
			throttlerStr = fmt.Sprintf("  - Throttler:      Active (Limit: %.2f QPS)\n", float64(limit))
		}
	}

	backpressureStr := fmt.Sprintf("  - Ingestion Stalls: [Cursor blocked waiting for workers: %s]\n",
		formatLag(ingestQueueStall))

	poolStatsStr := ""
	if sm.incStats != nil {
		poolStatsStr = fmt.Sprintf("\n  - Connection Pool:\n      * %s\n      * %s",
			sm.incStats.GetSourcePoolStatsString(duration),
			sm.incStats.GetTargetPoolStatsString(duration),
		)
	}

	msg := fmt.Sprintf(header+" (duration: %v):\n"+
		"%s"+
		"%s"+
		"  - Read:           %d (%.2f docs/sec)\n"+
		"  - WorkerReceived: %d (%.2f docs/sec)\n"+
		"  - Processed (Total): %d (%.2f docs/sec) [Applied: %d (%.2f/sec), Skipped Duplicates: %d (%.2f/sec)]\n"+
		"  - Failed:         %d (%.2f docs/sec)\n"+
		"  - BulkWrite Latency:    [p50: %s, p90: %s, p99: %s, p100: %s] (avg: %s)\n"+
		"  - Sequential Retries:   %d (%.2f/sec)%s\n"+
		"  - Worker QPS: [Active: %d] [p50: %.2f, p90: %.2f, p99: %.2f, p100: %.2f]\n"+
		"  - Errors\n"+
		"      * Duplicate Key Errors: %d (%.2f/sec)\n"+
		"      * DLQ'ed: %d (Resolved: %d)\n"+
		"  - Read Performance:\n"+
		"      * Fetch Latency: avg %s (p50: %s, p99: %s, p100: %s)\n"+
		"      * Document Size: avg %.1f bytes (total %s, rate %s/sec) (p50: %s, p90: %s, p100: %s)\n"+
		"%s%s",
		duration.Round(time.Second),
		progressStr,
		throttlerStr,
		readCount, rateRead,
		workerReceived, rateReceived,
		successCount+failedCount+duplicateKeys, rateProcessed, successCount, rateSuccess, duplicateKeys, rateDuplicates,
		failedCount, rateFailed,
		p50BulkWrite, p90BulkWrite, p99BulkWrite, p100BulkWrite, avgBulkWriteLatency.Round(time.Millisecond),
		sequentialRetries, rateSequentialRetries, sequentialRetriesBreakdown,
		activeWorkers, wQpsP50, wQpsP90, wQpsP99, wQpsP100,
		duplicateKeys, rateDuplicates,
		dlqCount, resolvedCount,
		avgReadLatency.Round(time.Microsecond), p50Read, p99Read, p100Read,
		avgReadSize, formatBytes(totalReadSizeBytes), formatBytes(int64(rateBytesRead)), p50Size, p90Size, p100Size,
		backpressureStr,
		poolStatsStr,
	)

	sm.log.Info(msg)

	if dlq != nil {
		count := dlq.Count()
		if count > 100 {
			sm.log.Warnf("DLQ WARNING: The Dead Letter Queue contains %d failed documents! Please check the DLQ file.", count)
		}
	}
}

func formatMs(ms int) string {
	if ms == -1 {
		return "N/A"
	}
	return (time.Duration(ms) * time.Millisecond).String()
}
