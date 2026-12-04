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
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/telemetry"
	"go.mongodb.org/mongo-driver/event"
)

const (
	opInsert  = 0
	opUpdate  = 1
	opDelete  = 2
	opReplace = 3
	opMixed   = 4
)

func opIndex(opType string) int {
	switch opType {
	case "insert":
		return opInsert
	case "update":
		return opUpdate
	case "delete":
		return opDelete
	case "replace":
		return opReplace
	case "mixed":
		return opMixed
	}
	return -1
}

type opStats struct {
	workerReceived        atomic.Int64
	processed             atomic.Int64
	failed                atomic.Int64
	dlq                   atomic.Int64
	totalBulkWriteLatency atomic.Int64
	bulkWriteLatencyCount atomic.Int64
	sequentialRetries     atomic.Int64
}

type opStatsSnapshot struct {
	workerReceived        int64
	processed             int64
	failed                int64
	dlq                   int64
	totalBulkWriteLatency int64
	bulkWriteLatencyCount int64
	sequentialRetries     int64
}

type poolMonitorStats struct {
	opened       atomic.Int64
	closed       atomic.Int64
	open         atomic.Int64
	inUse        atomic.Int64
	succeeded    atomic.Int64
	failed       atomic.Int64
	returned     atomic.Int64
	waitDuration atomic.Int64
}

// PartitionReadStats stores incremental read latency and byte metrics for a specific thread partition.
// It includes manual struct alignment padding to exactly 64 bytes to prevent CPU Cache Line Bouncing (False Sharing)
// when multiple reader goroutines are concurrently writing to adjacent memory sectors!
type PartitionReadStats struct {
	TotalReadLatencyNs atomic.Int64 // 8 bytes
	ReadCount          atomic.Int64 // 8 bytes
	TotalReadSizeBytes atomic.Int64 // 8 bytes
	_                  [40]byte     // Padding to align to exactly 64-byte CPU cache lines
}

type partitionReadSnapshot struct {
	totalReadLatencyNs int64
	readCount          int64
	totalReadSizeBytes int64
}

// IncrementalStatsManager coordinates statistics and replication lag tracking thread-safely
type IncrementalStatsManager struct {
	mu                   sync.Mutex
	lastStatsTime        time.Time
	lagTracker           *LagTracker
	log                  *logger.Logger
	statsInterval        time.Duration
	groupOpsByDistinctId bool
	DryRun               bool

	activeFailedIDs map[string]string
	activeFailedMu  *sync.RWMutex

	bulkWriteLatenciesHistogram telemetry.LogLinearHistogram

	// Partition-level read performance statistics (flat array of size 128 for lock-free max speeds!)
	partitionReadStats [128]PartitionReadStats

	// Unified operation statistics
	opsStats [5]opStats

	// Scalar counters updated lock-freely via atomic package
	updatedThenDeletedSinceLastStats      atomic.Int64
	sequentialRetriesSinceLastStats       atomic.Int64
	orderedBulkWritesSinceLastStats       atomic.Int64
	orderedBulkWritesSizeSinceLastStats   atomic.Int64
	unorderedBulkWritesSinceLastStats     atomic.Int64
	unorderedBulkWritesSizeSinceLastStats atomic.Int64
	timeoutFlushesSinceLastStats          atomic.Int64
	duplicateKeysSinceLastStats           atomic.Int64
	resolvedCount                         atomic.Int64
	resolvedCountSinceLastStats           atomic.Int64

	// Non-destructive cumulative counters (never reset by ReportStats)
	cumulativeEventsRead         atomic.Int64
	cumulativeBytesRead          atomic.Int64
	cumulativeEventsReceived     atomic.Int64
	cumulativeEventsApplied      atomic.Int64
	cumulativeEventsFailed       atomic.Int64
	cumulativeUpdatedThenDeleted atomic.Int64
	cumulativeDuplicatesSkipped  atomic.Int64
	cumulativeBatchesFlushed     atomic.Int64
	cumulativeSequentialRetries  atomic.Int64

	// Read latency and size tracking (atomically updated)
	totalReadLatencyNs atomic.Int64
	readCount          atomic.Int64
	totalReadSizeBytes atomic.Int64

	// Group flush reasons (atomically tracked)
	groupFlushesOpType    atomic.Int64
	groupFlushesBatchFull atomic.Int64
	groupFlushesNamespace atomic.Int64
	groupFlushesCollision atomic.Int64

	// Histograms (atomically tracked using compact log-linear histograms)
	orderedSizesHistogram      telemetry.LogLinearHistogram
	unorderedSizesHistogram    telemetry.LogLinearHistogram
	readNextLatenciesHistogram telemetry.LogLinearHistogram
	readSizesHistogram         telemetry.LogLinearHistogram

	// Worker processed tracking (lock-free chunked table)
	workerProcessedSinceLastStats telemetry.WorkerCounterTable

	// DLQ and failure breakdown tracking
	failureMu        sync.Mutex
	failureBreakdown map[string]map[string]int64 // opType -> simplified error message -> count

	skippedEventsMu sync.Mutex
	skippedEvents   map[string]int64 // opType -> count (resets every reporting interval)

	// Connection Pool stats (atomically tracked)
	sourcePool poolMonitorStats
	targetPool poolMonitorStats

	// Queue snapshot support (protected by mu lock)
	workers     []*Worker
	ingestQueue chan QueueEvent
	dlq         DLQ

	// Stall / Backpressure stats (atomically tracked)
	batchingQueueStallNs   atomic.Int64
	batchWriteQueueStallNs atomic.Int64

	// Queue latency delays (atomically tracked)
	ingestQueueWaitNs      atomic.Int64
	ingestQueueWaitCount   atomic.Int64
	batchingQueueWaitNs    atomic.Int64
	batchingQueueWaitCount atomic.Int64
}

// SetDLQ sets the DLQ reference for monitoring.
func (sm *IncrementalStatsManager) SetDLQ(dlq DLQ) {
	if sm == nil {
		return
	}
	sm.mu.Lock()
	defer sm.mu.Unlock()
	sm.dlq = dlq
}

// DLQ returns the configured DLQ reference, or nil if unset or on a nil receiver.
func (sm *IncrementalStatsManager) DLQ() DLQ {
	if sm == nil {
		return nil
	}
	sm.mu.Lock()
	defer sm.mu.Unlock()
	return sm.dlq
}

// ResolvedCount returns the cumulative count of resolved DLQ records.
func (sm *IncrementalStatsManager) ResolvedCount() int64 {
	if sm == nil {
		return 0
	}
	return sm.resolvedCount.Load()
}

// ActiveFailedCount returns the current number of unresolved documents in the
// active-failed ledger and true when the ledger has been registered via SetActiveFailedIDs.
func (sm *IncrementalStatsManager) ActiveFailedCount() (int64, bool) {
	if sm == nil {
		return 0, false
	}
	sm.mu.Lock()
	activeIDs := sm.activeFailedIDs
	activeMu := sm.activeFailedMu
	sm.mu.Unlock()
	if activeIDs == nil || activeMu == nil {
		return 0, false
	}
	activeMu.RLock()
	count := int64(len(activeIDs))
	activeMu.RUnlock()
	return count, true
}

// TelemetryCounters returns a non-destructive snapshot of cumulative CDC counters and lag accumulators.
// It follows a strict 4-step read order so InFlightEvents never undercounts events moving between stages:
//  1. Load terminal counters (eventsApplied, eventsFailed, updatedThenDeleted).
//  2. Lock sm.mu to read ingestQueue length, copy registered workers, and snapshot lag accumulators.
//  3. Sum batchingQueue lengths across non-nil workers.
//  4. Load cumulativeEventsReceived last (alongside remaining cumulative counters).
func (sm *IncrementalStatsManager) TelemetryCounters() (telemetry.CDCCounters, telemetry.LagAccumulators) {
	if sm == nil {
		return telemetry.CDCCounters{}, telemetry.LagAccumulators{}
	}

	// Step 1: Load terminal counters before reading queues or EventsReceived.
	eventsApplied := sm.cumulativeEventsApplied.Load()
	eventsFailed := sm.cumulativeEventsFailed.Load()
	updatedThenDeleted := sm.cumulativeUpdatedThenDeleted.Load()

	// Step 2: Lock sm.mu -> read ingestQueue length, copy workers slice, snapshot lagTracker -> unlock.
	sm.mu.Lock()
	var ingestQueueLen int64
	if sm.ingestQueue != nil {
		ingestQueueLen = int64(len(sm.ingestQueue))
	}
	var workers []*Worker
	if len(sm.workers) > 0 {
		workers = make([]*Worker, len(sm.workers))
		copy(workers, sm.workers)
	}
	lag := sm.lagTracker.CumulativeSnapshot()
	sm.mu.Unlock()

	// Step 3: Sum batchingQueue lengths across non-nil registered workers.
	var batchingQueuesLen int64
	for _, w := range workers {
		if w != nil && w.batchingQueue != nil {
			batchingQueuesLen += int64(len(w.batchingQueue))
		}
	}

	// Step 4: Load cumulativeEventsReceived last (and remaining cumulative counters).
	eventsReceived := sm.cumulativeEventsReceived.Load()
	eventsRead := sm.cumulativeEventsRead.Load()
	duplicatesSkipped := sm.cumulativeDuplicatesSkipped.Load()
	bytesRead := sm.cumulativeBytesRead.Load()
	batchesFlushed := sm.cumulativeBatchesFlushed.Load()
	sequentialRetries := sm.cumulativeSequentialRetries.Load()

	workerInFlight := eventsReceived - (eventsApplied + eventsFailed + updatedThenDeleted)
	if workerInFlight < 0 {
		workerInFlight = 0
	}

	return telemetry.CDCCounters{
		EventsRead:         eventsRead,
		EventsReceived:     eventsReceived,
		EventsApplied:      eventsApplied,
		EventsFailed:       eventsFailed,
		DuplicatesSkipped:  duplicatesSkipped,
		UpdatedThenDeleted: updatedThenDeleted,
		BytesRead:          bytesRead,
		BatchesFlushed:     batchesFlushed,
		SequentialRetries:  sequentialRetries,
		InFlightEvents:     ingestQueueLen + batchingQueuesLen + workerInFlight,
	}, lag
}

// RegisterQueues registers the worker pool and ingest queue for monitoring in the IncrementalStatsManager
func (sm *IncrementalStatsManager) RegisterQueues(workers []*Worker, ingestQueue chan QueueEvent) {
	if sm == nil {
		return
	}
	sm.mu.Lock()
	defer sm.mu.Unlock()
	sm.workers = workers
	sm.ingestQueue = ingestQueue
}

// RecordBatchingQueueStall increments the cumulative distributor channel block stall duration
func (sm *IncrementalStatsManager) RecordBatchingQueueStall(d time.Duration) {
	if sm == nil {
		return
	}
	sm.batchingQueueStallNs.Add(int64(d))
}

// RecordBatchWriteQueueStall increments the cumulative worker batch write queue block stall duration
func (sm *IncrementalStatsManager) RecordBatchWriteQueueStall(d time.Duration) {
	if sm == nil {
		return
	}
	sm.batchWriteQueueStallNs.Add(int64(d))
}

// RecordQueueDelays tracks individual ingest and batching queue wait latencies
func (sm *IncrementalStatsManager) RecordQueueDelays(ingestDelay time.Duration, batchingDelay time.Duration) {
	if sm == nil {
		return
	}
	sm.ingestQueueWaitNs.Add(int64(ingestDelay))
	sm.ingestQueueWaitCount.Add(1)
	sm.batchingQueueWaitNs.Add(int64(batchingDelay))
	sm.batchingQueueWaitCount.Add(1)
}

// getQueueDepthsSnapshot returns a formatted string of queue depths and utilization percentages safely
func (sm *IncrementalStatsManager) getQueueDepthsSnapshot() string {
	if sm == nil {
		return "N/A"
	}
	sm.mu.Lock()
	workers := sm.workers
	ingestQueue := sm.ingestQueue
	sm.mu.Unlock()

	if len(workers) == 0 {
		return "N/A"
	}

	var totalBatchingLen, totalBatchingCap int64
	var totalBatchWriteLen, totalBatchWriteCap int64
	var maxBatchingUtil float64
	var maxBatchingWorkerID int

	for _, w := range workers {
		if w == nil {
			continue
		}
		incLen := int64(len(w.batchingQueue))
		incCap := int64(cap(w.batchingQueue))
		procLen := int64(len(w.batchWriteQueue))
		procCap := int64(cap(w.batchWriteQueue))

		totalBatchingLen += incLen
		totalBatchingCap += incCap
		totalBatchWriteLen += procLen
		totalBatchWriteCap += procCap

		if incCap > 0 {
			util := float64(incLen) / float64(incCap)
			if util > maxBatchingUtil {
				maxBatchingUtil = util
				maxBatchingWorkerID = w.id
			}
		}
	}

	ingestUtil := 0.0
	if ingestQueue != nil && cap(ingestQueue) > 0 {
		ingestUtil = float64(len(ingestQueue)) / float64(cap(ingestQueue)) * 100
	}

	avgBatchingUtil := 0.0
	if totalBatchingCap > 0 {
		avgBatchingUtil = float64(totalBatchingLen) / float64(totalBatchingCap) * 100
	}

	avgBatchWriteUtil := 0.0
	if totalBatchWriteCap > 0 {
		avgBatchWriteUtil = float64(totalBatchWriteLen) / float64(totalBatchWriteCap) * 100
	}

	return fmt.Sprintf(
		"Ingest: %.1f%% | Batching: [avg: %.1f%%, max: %.1f%% on Worker %d] | Batch Write: [avg: %.1f%%]",
		ingestUtil, avgBatchingUtil, maxBatchingUtil*100, maxBatchingWorkerID, avgBatchWriteUtil,
	)
}

// NewIncrementalStatsManager creates a new IncrementalStatsManager
func NewIncrementalStatsManager(log *logger.Logger, interval time.Duration, groupOpsByDistinctId ...bool) *IncrementalStatsManager {
	distinctId := false
	if len(groupOpsByDistinctId) > 0 {
		distinctId = groupOpsByDistinctId[0]
	}
	return &IncrementalStatsManager{
		lastStatsTime:        time.Now(),
		lagTracker:           NewLagTracker(),
		log:                  log,
		statsInterval:        interval,
		groupOpsByDistinctId: distinctId,
		failureBreakdown:     make(map[string]map[string]int64),
		skippedEvents:        make(map[string]int64),
	}
}

// RecordLags records processing lag for a batch of operations and increments processed events count
func (sm *IncrementalStatsManager) RecordLags(ops []WriteOperation) {
	if sm == nil {
		return
	}
	sm.mu.Lock()
	if sm.lagTracker != nil {
		sm.lagTracker.RecordLags(ops)
	}
	sm.mu.Unlock()

	for _, op := range ops {
		if !op.SuccessTime.IsZero() {
			sm.IncrementEventsProcessed(op.OpType, 1)
		} else {
			sm.IncrementEventsFailed(op.OpType, op.DLQed, op.Error)
		}
	}
}

// Start begins the periodic statistics reporting loop
func (sm *IncrementalStatsManager) Start(ctx context.Context) {
	ticker := time.NewTicker(sm.statsInterval)
	go func() {
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				if sm.DryRun {
					sm.ReportDryRunStats()
				} else {
					sm.ReportStats()
				}
			case <-ctx.Done():
				return
			}
		}
	}()
}

// IncrementUpdatedThenDeleted increments the count of updates skipped due to missing fullDocument thread-safely and lock-freely, and counts it in worker processed QPS.
func (sm *IncrementalStatsManager) IncrementUpdatedThenDeleted(workerID int) {
	if sm == nil {
		return
	}
	sm.updatedThenDeletedSinceLastStats.Add(1)
	sm.cumulativeUpdatedThenDeleted.Add(1)
	sm.workerProcessedSinceLastStats.Add(workerID, 1)
}

// GetUpdatedThenDeleted returns the updatedThenDeleted count thread-safely and lock-freely
func (sm *IncrementalStatsManager) GetUpdatedThenDeleted() int {
	if sm == nil {
		return 0
	}
	return int(sm.updatedThenDeletedSinceLastStats.Load())
}

// GetGroupFlushReasonCount returns the count of group flushes for a specific reason thread-safely and lock-freely
func (sm *IncrementalStatsManager) GetGroupFlushReasonCount(reason string) int {
	if sm == nil {
		return 0
	}
	var count int64
	switch reason {
	case "optype":
		count = sm.groupFlushesOpType.Load()
	case "batchfull":
		count = sm.groupFlushesBatchFull.Load()
	case "namespace":
		count = sm.groupFlushesNamespace.Load()
	case "collision":
		count = sm.groupFlushesCollision.Load()
	}
	return int(count)
}

// IncrementSequentialRetries increments the count of sequential retries thread-safely and lock-freely
func (sm *IncrementalStatsManager) IncrementSequentialRetries(opType string, count int) {
	if sm == nil {
		return
	}
	sm.sequentialRetriesSinceLastStats.Add(int64(count))
	sm.cumulativeSequentialRetries.Add(int64(count))

	idx := opIndex(opType)
	if idx >= 0 {
		sm.opsStats[idx].sequentialRetries.Add(int64(count))
	}
}

// GetSequentialRetries returns the sequential retries count thread-safely and lock-freely
func (sm *IncrementalStatsManager) GetSequentialRetries() int {
	if sm == nil {
		return 0
	}
	return int(sm.sequentialRetriesSinceLastStats.Load())
}

// GetOrderedBulkWrites returns the ordered bulk writes count thread-safely and lock-freely
func (sm *IncrementalStatsManager) GetOrderedBulkWrites() int {
	if sm == nil {
		return 0
	}
	return int(sm.orderedBulkWritesSinceLastStats.Load())
}

// GetOrderedBulkWritesSize returns the ordered bulk writes total size thread-safely and lock-freely
func (sm *IncrementalStatsManager) GetOrderedBulkWritesSize() int {
	if sm == nil {
		return 0
	}
	return int(sm.orderedBulkWritesSizeSinceLastStats.Load())
}

// GetUnorderedBulkWrites returns the unordered bulk writes count thread-safely and lock-freely
func (sm *IncrementalStatsManager) GetUnorderedBulkWrites() int {
	if sm == nil {
		return 0
	}
	return int(sm.unorderedBulkWritesSinceLastStats.Load())
}

// GetUnorderedBulkWritesSize returns the unordered bulk writes total size thread-safely and lock-freely
func (sm *IncrementalStatsManager) GetUnorderedBulkWritesSize() int {
	if sm == nil {
		return 0
	}
	return int(sm.unorderedBulkWritesSizeSinceLastStats.Load())
}

// RecordBulkWrite records a bulk write execution with the given size and ordered status thread-safely and lock-freely
func (sm *IncrementalStatsManager) RecordBulkWrite(size int, isOrdered bool) {
	if sm == nil {
		return
	}

	sm.cumulativeBatchesFlushed.Add(1)

	if isOrdered {
		sm.orderedBulkWritesSinceLastStats.Add(1)
		sm.orderedBulkWritesSizeSinceLastStats.Add(int64(size))
		sm.orderedSizesHistogram.Record(int64(size))
	} else {
		sm.unorderedBulkWritesSinceLastStats.Add(1)
		sm.unorderedBulkWritesSizeSinceLastStats.Add(int64(size))
		sm.unorderedSizesHistogram.Record(int64(size))
	}
}

// RecordLatency records operation execution latency metrics thread-safely and lock-freely
func (sm *IncrementalStatsManager) RecordLatency(opType string, ops []WriteOperation, bulkOpLatency time.Duration, workerID int, success bool) {
	if sm == nil || len(ops) == 0 {
		return
	}

	latencyMs := int64(bulkOpLatency / time.Millisecond)
	sm.bulkWriteLatenciesHistogram.Record(latencyMs)

	dbLatency := int64(bulkOpLatency)
	if sm.groupOpsByDistinctId {
		sm.opsStats[opMixed].totalBulkWriteLatency.Add(dbLatency)
		sm.opsStats[opMixed].bulkWriteLatencyCount.Add(1)
	} else {
		idx := opIndex(opType)
		if idx >= 0 {
			sm.opsStats[idx].totalBulkWriteLatency.Add(dbLatency)
			sm.opsStats[idx].bulkWriteLatencyCount.Add(1)
		}
	}

	if success {
		sm.workerProcessedSinceLastStats.Add(workerID, int64(len(ops)))
	}
}

// GetAvgBulkWriteLatency returns the average bulk write execution latency for a specific operation type thread-safely and lock-freely
func (sm *IncrementalStatsManager) GetAvgBulkWriteLatency(opType string) time.Duration {
	if sm == nil {
		return 0
	}
	var total, count int64
	idx := opIndex(opType)
	if idx >= 0 {
		total = sm.opsStats[idx].totalBulkWriteLatency.Load()
		count = sm.opsStats[idx].bulkWriteLatencyCount.Load()
	}
	if count == 0 {
		return 0
	}
	return time.Duration(total / count)
}

// IncrementTimeoutFlushes increments the count of timeout flushes thread-safely and lock-freely
func (sm *IncrementalStatsManager) IncrementTimeoutFlushes() {
	if sm == nil {
		return
	}
	sm.timeoutFlushesSinceLastStats.Add(1)
}

// GetTimeoutFlushes returns the timeout flushes count thread-safely and lock-freely
func (sm *IncrementalStatsManager) GetTimeoutFlushes() int {
	if sm == nil {
		return 0
	}
	return int(sm.timeoutFlushesSinceLastStats.Load())
}

// IncrementDuplicateKeys increments the count of duplicate key errors thread-safely and lock-freely
func (sm *IncrementalStatsManager) IncrementDuplicateKeys(count int64) {
	if sm == nil {
		return
	}
	sm.duplicateKeysSinceLastStats.Add(count)
	sm.cumulativeDuplicatesSkipped.Add(count)
}

// GetDuplicateKeys returns the duplicate keys count thread-safely and lock-freely
func (sm *IncrementalStatsManager) GetDuplicateKeys() int {
	if sm == nil {
		return 0
	}
	return int(sm.duplicateKeysSinceLastStats.Load())
}

// IncrementGroupFlushReason increments the count of group flushes by reason thread-safely and lock-freely
func (sm *IncrementalStatsManager) IncrementGroupFlushReason(reason string) {
	if sm == nil {
		return
	}
	switch reason {
	case "optype":
		sm.groupFlushesOpType.Add(1)
	case "batchfull":
		sm.groupFlushesBatchFull.Add(1)
	case "namespace":
		sm.groupFlushesNamespace.Add(1)
	case "collision":
		sm.groupFlushesCollision.Add(1)
	}
}

// IncrementWorkerProcessed increments the count of successfully processed events by a specific worker thread-safely
func (sm *IncrementalStatsManager) IncrementWorkerProcessed(workerID int, count int) {
	if sm == nil {
		return
	}
	sm.workerProcessedSinceLastStats.Add(workerID, int64(count))
}

// IncrementEventsWorkerReceived increments the count of worker received input events by operation type thread-safely and lock-freely
func (sm *IncrementalStatsManager) IncrementEventsWorkerReceived(opType string) {
	if sm == nil {
		return
	}
	idx := opIndex(opType)
	if idx >= 0 {
		sm.opsStats[idx].workerReceived.Add(1)
		sm.cumulativeEventsReceived.Add(1)
	}
}

// RecordReadMetric records changeStream.Next latency and document size metrics thread-safely and lock-freely by partition stream index.
func (sm *IncrementalStatsManager) RecordReadMetric(streamIndex int, latency time.Duration, sizeBytes int) {
	if sm == nil {
		return
	}

	b := int64(sizeBytes)
	if b < 0 {
		b = 0
	}

	// Update legacy/global counters first to maintain full global telemetry compatibility
	sm.totalReadLatencyNs.Add(int64(latency))
	sm.readCount.Add(1)
	sm.cumulativeEventsRead.Add(1)
	sm.totalReadSizeBytes.Add(b)
	sm.cumulativeBytesRead.Add(b)

	latencyMs := int64(latency / time.Millisecond)
	sm.readNextLatenciesHistogram.Record(latencyMs)

	sizeKb := b / 1024
	sm.readSizesHistogram.Record(sizeKb)

	// Guard boundaries to protect the fixed-size partition array allocation limits
	if streamIndex >= 0 && streamIndex < 128 {
		stats := &sm.partitionReadStats[streamIndex]
		stats.TotalReadLatencyNs.Add(int64(latency))
		stats.ReadCount.Add(1)
		stats.TotalReadSizeBytes.Add(b)
	}
}

// RecordDryRunLag records only the event-to-read lag in dry-run mode.
func (sm *IncrementalStatsManager) RecordDryRunLag(eventTime, readTime time.Time) {
	if sm == nil {
		return
	}
	sm.mu.Lock()
	if sm.lagTracker != nil {
		sm.lagTracker.RecordEventToRead(eventTime, readTime)
	}
	sm.mu.Unlock()
}

// IncrementEventsProcessed increments the count of successfully processed events by operation type thread-safely and lock-freely
func (sm *IncrementalStatsManager) IncrementEventsProcessed(opType string, count int64) {
	if sm == nil {
		return
	}
	idx := opIndex(opType)
	if idx >= 0 {
		sm.opsStats[idx].processed.Add(count)
		sm.cumulativeEventsApplied.Add(count)
	}
}

// RecordSkippedEvent records a skipped change event of a specific type thread-safely.
// This supports tracking skipped DDL, non-DML, or unprocessable events.
func (sm *IncrementalStatsManager) RecordSkippedEvent(opType string) {
	if sm == nil {
		return
	}
	sm.skippedEventsMu.Lock()
	defer sm.skippedEventsMu.Unlock()
	if sm.skippedEvents == nil {
		sm.skippedEvents = make(map[string]int64)
	}
	sm.skippedEvents[opType]++
}

// RecordDLQResolution records document DLQ resolution counts.
func (sm *IncrementalStatsManager) RecordDLQResolution(count int64) {
	if sm == nil {
		return
	}
	sm.resolvedCount.Add(count)
	sm.resolvedCountSinceLastStats.Add(count)
}

// SetActiveFailedIDs sets the reference to the shared active failed document IDs map and its lock
func (sm *IncrementalStatsManager) SetActiveFailedIDs(m map[string]string, mu *sync.RWMutex) {
	if sm == nil {
		return
	}
	sm.mu.Lock()
	sm.activeFailedIDs = m
	sm.activeFailedMu = mu
	sm.mu.Unlock()
}

// GetSkippedEventsCount returns the count of skipped events of the given type thread-safely
func (sm *IncrementalStatsManager) GetSkippedEventsCount(opType string) int64 {
	if sm == nil {
		return 0
	}
	sm.skippedEventsMu.Lock()
	defer sm.skippedEventsMu.Unlock()
	if sm.skippedEvents == nil {
		return 0
	}
	return sm.skippedEvents[opType]
}

func simplifyError(errStr string) string {
	if strings.Contains(errStr, "connection(") && strings.Contains(errStr, "socket was unexpectedly closed: EOF") {
		start := strings.Index(errStr, "connection(")
		if start != -1 {
			end := strings.Index(errStr[start:], ")")
			if end != -1 {
				return "connection(...)" + errStr[start+end+1:]
			}
		}
	}
	return errStr
}

// IncrementEventsFailed increments the count of failed write operations by operation type thread-safely and lock-freely
func (sm *IncrementalStatsManager) IncrementEventsFailed(opType string, dlqed bool, err error) {
	if sm == nil {
		return
	}
	idx := opIndex(opType)
	if idx >= 0 {
		sm.opsStats[idx].failed.Add(1)
		sm.cumulativeEventsFailed.Add(1)
		if dlqed {
			sm.opsStats[idx].dlq.Add(1)
		}
	}

	sm.failureMu.Lock()
	defer sm.failureMu.Unlock()

	if sm.failureBreakdown == nil {
		sm.failureBreakdown = make(map[string]map[string]int64)
	}

	if err != nil {
		errMsg := simplifyError(err.Error())
		if sm.failureBreakdown[opType] == nil {
			sm.failureBreakdown[opType] = make(map[string]int64)
		}
		sm.failureBreakdown[opType][errMsg]++
	}
}

// GetDLQCount returns the count of DLQ'ed documents of the given type thread-safely and lock-freely
func (sm *IncrementalStatsManager) GetDLQCount(opType string) int {
	if sm == nil {
		return 0
	}
	idx := opIndex(opType)
	if idx >= 0 {
		return int(sm.opsStats[idx].dlq.Load())
	}
	return 0
}

// GetSourcePoolMonitor returns a MongoDB client PoolMonitor for the source connection pool.
func (sm *IncrementalStatsManager) GetSourcePoolMonitor() *event.PoolMonitor {
	if sm == nil {
		return nil
	}
	return sm.createPoolMonitor(&sm.sourcePool)
}

// GetTargetPoolMonitor returns a MongoDB client PoolMonitor for the target connection pool.
func (sm *IncrementalStatsManager) GetTargetPoolMonitor() *event.PoolMonitor {
	if sm == nil {
		return nil
	}
	return sm.createPoolMonitor(&sm.targetPool)
}

func (sm *IncrementalStatsManager) createPoolMonitor(stats *poolMonitorStats) *event.PoolMonitor {
	return &event.PoolMonitor{
		Event: func(evt *event.PoolEvent) {
			switch evt.Type {
			case event.ConnectionCreated:
				stats.opened.Add(1)
				stats.open.Add(1)
			case event.ConnectionClosed:
				stats.closed.Add(1)
				stats.open.Add(-1)
			case event.GetSucceeded:
				stats.inUse.Add(1)
				stats.succeeded.Add(1)
				stats.waitDuration.Add(int64(evt.Duration))
			case event.GetFailed:
				stats.failed.Add(1)
				stats.waitDuration.Add(int64(evt.Duration))
			case event.ConnectionReturned:
				stats.inUse.Add(-1)
				stats.returned.Add(1)
			}
		},
	}
}

func (sm *IncrementalStatsManager) formatPoolStats(stats *poolMonitorStats, name string, duration time.Duration) string {
	opened := stats.opened.Swap(0)
	closed := stats.closed.Swap(0)
	open := stats.open.Load()
	inUse := stats.inUse.Load()
	succeeded := stats.succeeded.Swap(0)
	failed := stats.failed.Swap(0)
	returned := stats.returned.Swap(0)
	waitDuration := stats.waitDuration.Swap(0)

	var rateOpened, rateClosed, rateSucceeded, rateFailed, rateReturned float64
	if duration.Seconds() > 0 {
		rateOpened = float64(opened) / duration.Seconds()
		rateClosed = float64(closed) / duration.Seconds()
		rateSucceeded = float64(succeeded) / duration.Seconds()
		rateFailed = float64(failed) / duration.Seconds()
		rateReturned = float64(returned) / duration.Seconds()
	}

	attempts := succeeded + failed
	avgWaitStr := "N/A"
	if attempts > 0 {
		avgWaitStr = (time.Duration(waitDuration) / time.Duration(attempts)).Round(time.Microsecond).String()
	}

	idle := open - inUse
	if idle < 0 {
		idle = 0
	}

	return fmt.Sprintf("%s: Connections: [Opened: %d (%.2f/sec), Closed: %d (%.2f/sec), Open: %d, In-Use: %d, Idle: %d] Checkouts: [Succeeded: %d (%.2f/sec), Failed: %d (%.2f/sec), Returned: %d (%.2f/sec), Avg Wait: %s]",
		name, opened, rateOpened, closed, rateClosed, open, inUse, idle,
		succeeded, rateSucceeded, failed, rateFailed, returned, rateReturned, avgWaitStr)
}

// GetProcessedCount returns the count of processed events of the given type thread-safely and lock-freely
func (sm *IncrementalStatsManager) GetProcessedCount(opType string) int {
	if sm == nil {
		return 0
	}
	idx := opIndex(opType)
	if idx >= 0 {
		return int(sm.opsStats[idx].processed.Load())
	}
	return 0
}

// GetWorkerReceivedCount returns the count of worker received events of the given type thread-safely and lock-freely
func (sm *IncrementalStatsManager) GetWorkerReceivedCount(opType string) int {
	if sm == nil {
		return 0
	}
	idx := opIndex(opType)
	if idx >= 0 {
		return int(sm.opsStats[idx].workerReceived.Load())
	}
	return 0
}

// GetFailedCount returns the count of failed events of the given type thread-safely and lock-freely
func (sm *IncrementalStatsManager) GetFailedCount(opType string) int {
	if sm == nil {
		return 0
	}
	idx := opIndex(opType)
	if idx >= 0 {
		return int(sm.opsStats[idx].failed.Load())
	}
	return 0
}

// ReportStats logs the accumulated change stream and lag statistics, resetting internal counters
func (sm *IncrementalStatsManager) ReportStats() {
	if sm == nil {
		return
	}

	// Reset and load atomic counters atomically using Swap(0)
	updatedThenDeleted := sm.updatedThenDeletedSinceLastStats.Swap(0)
	sequentialRetries := sm.sequentialRetriesSinceLastStats.Swap(0)
	orderedWrites := sm.orderedBulkWritesSinceLastStats.Swap(0)
	orderedWritesSize := sm.orderedBulkWritesSizeSinceLastStats.Swap(0)
	unorderedWrites := sm.unorderedBulkWritesSinceLastStats.Swap(0)
	unorderedWritesSize := sm.unorderedBulkWritesSizeSinceLastStats.Swap(0)
	timeoutFlushes := sm.timeoutFlushesSinceLastStats.Swap(0)
	duplicateKeys := sm.duplicateKeysSinceLastStats.Swap(0)
	resolvedCount := sm.resolvedCountSinceLastStats.Swap(0)

	netFailedCount := 0
	sm.mu.Lock()
	if sm.activeFailedIDs != nil && sm.activeFailedMu != nil {
		sm.activeFailedMu.RLock()
		netFailedCount = len(sm.activeFailedIDs)
		sm.activeFailedMu.RUnlock()
	}
	sm.mu.Unlock()

	totalReadLatencyNs := sm.totalReadLatencyNs.Swap(0)
	readCount := sm.readCount.Swap(0)
	totalReadSizeBytes := sm.totalReadSizeBytes.Swap(0)

	batchingQueueStall := time.Duration(sm.batchingQueueStallNs.Swap(0))
	batchWriteQueueStall := time.Duration(sm.batchWriteQueueStallNs.Swap(0))

	ingestQueueWaitNs := sm.ingestQueueWaitNs.Swap(0)
	ingestQueueWaitCount := sm.ingestQueueWaitCount.Swap(0)
	batchingQueueWaitNs := sm.batchingQueueWaitNs.Swap(0)
	batchingQueueWaitCount := sm.batchingQueueWaitCount.Swap(0)

	bulkWriteLatenciesSnap := sm.bulkWriteLatenciesHistogram.SwapAndReset()

	groupFlushesOpType := sm.groupFlushesOpType.Swap(0)
	groupFlushesBatchFull := sm.groupFlushesBatchFull.Swap(0)
	groupFlushesNamespace := sm.groupFlushesNamespace.Swap(0)
	groupFlushesCollision := sm.groupFlushesCollision.Swap(0)

	sm.failureMu.Lock()
	breakdown := sm.failureBreakdown
	sm.failureBreakdown = make(map[string]map[string]int64)
	sm.failureMu.Unlock()

	sm.skippedEventsMu.Lock()
	intervalSkipped := sm.skippedEvents
	sm.skippedEvents = make(map[string]int64)
	sm.skippedEventsMu.Unlock()

	var swapped [5]opStatsSnapshot
	for i := 0; i < 5; i++ {
		swapped[i].workerReceived = sm.opsStats[i].workerReceived.Swap(0)
		swapped[i].processed = sm.opsStats[i].processed.Swap(0)
		swapped[i].failed = sm.opsStats[i].failed.Swap(0)
		swapped[i].dlq = sm.opsStats[i].dlq.Swap(0)
		swapped[i].totalBulkWriteLatency = sm.opsStats[i].totalBulkWriteLatency.Swap(0)
		swapped[i].bulkWriteLatencyCount = sm.opsStats[i].bulkWriteLatencyCount.Swap(0)
		swapped[i].sequentialRetries = sm.opsStats[i].sequentialRetries.Swap(0)
	}

	// Extract worker processed metrics atomically without locks
	workerProcessed := sm.workerProcessedSinceLastStats.SwapAndReset()

	// Swap ordered/unordered bulk size histograms
	orderedSizesSnap := sm.orderedSizesHistogram.SwapAndReset()
	unorderedSizesSnap := sm.unorderedSizesHistogram.SwapAndReset()

	sm.mu.Lock()
	now := time.Now()
	duration := now.Sub(sm.lastStatsTime)
	sm.lastStatsTime = now

	var lagRes LagFlushResult
	if sm.lagTracker != nil {
		lagRes = sm.lagTracker.Flush()
	}
	sm.mu.Unlock()

	avgIngestQueueDelay := time.Duration(0)
	if ingestQueueWaitCount > 0 {
		avgIngestQueueDelay = time.Duration(ingestQueueWaitNs / ingestQueueWaitCount)
	}
	avgBatchingQueueDelay := time.Duration(0)
	if batchingQueueWaitCount > 0 {
		avgBatchingQueueDelay = time.Duration(batchingQueueWaitNs / batchingQueueWaitCount)
	}
	queueDepthsStr := sm.getQueueDepthsSnapshot()

	eventsWorkerReceived := swapped[opInsert].workerReceived + swapped[opUpdate].workerReceived + swapped[opDelete].workerReceived + swapped[opReplace].workerReceived + swapped[opMixed].workerReceived
	eventsFailed := swapped[opInsert].failed + swapped[opUpdate].failed + swapped[opDelete].failed + swapped[opReplace].failed + swapped[opMixed].failed

	insertsWorkerReceived := swapped[opInsert].workerReceived
	updatesWorkerReceived := swapped[opUpdate].workerReceived + swapped[opReplace].workerReceived
	deletesWorkerReceived := swapped[opDelete].workerReceived

	insertsFailed := swapped[opInsert].failed
	updatesFailed := swapped[opUpdate].failed + swapped[opReplace].failed
	deletesFailed := swapped[opDelete].failed

	var eventsProcessed, eventsApplied int64
	var insertsProcessed, updatesProcessed, deletesProcessed int64

	eventsProcessed = swapped[opInsert].processed + swapped[opUpdate].processed + swapped[opDelete].processed + swapped[opReplace].processed + swapped[opMixed].processed + updatedThenDeleted
	eventsApplied = swapped[opInsert].processed + swapped[opUpdate].processed + swapped[opDelete].processed + swapped[opReplace].processed + swapped[opMixed].processed

	insertsProcessed = swapped[opInsert].processed
	updatesProcessed = swapped[opUpdate].processed + swapped[opReplace].processed
	deletesProcessed = swapped[opDelete].processed
	avgReadLatency := time.Duration(0)
	avgReadSize := 0.0
	if readCount > 0 {
		avgReadLatency = time.Duration(totalReadLatencyNs / readCount)
		avgReadSize = float64(totalReadSizeBytes) / float64(readCount)
	}

	// Swap read next latencies histogram
	readNextLatenciesSnap := sm.readNextLatenciesHistogram.SwapAndReset()

	// Calculate next latency percentiles (p50, p99, p100)
	readLatencyRes := readNextLatenciesSnap.Percentiles([]float64{0.50, 0.99, 1.00})
	p50ReadNext := formatMs(readLatencyRes[0])
	p99ReadNext := formatMs(readLatencyRes[1])
	p100ReadNext := formatMs(readLatencyRes[2])

	// Swap read sizes histogram
	readSizesSnap := sm.readSizesHistogram.SwapAndReset()

	// Calculate read sizes percentiles (p50, p90, p100)
	readSizesRes := readSizesSnap.Percentiles([]float64{0.50, 0.90, 1.00})
	formatSize := func(kb int) string {
		if kb == -1 {
			return "N/A"
		}
		return formatBytes(int64(kb) * 1024)
	}
	p50ReadSize := formatSize(readSizesRes[0])
	p90ReadSize := formatSize(readSizesRes[1])
	p100ReadSize := formatSize(readSizesRes[2])

	// Reset partition-specific metrics to avoid memory accumulation
	for i := 0; i < 128; i++ {
		stats := &sm.partitionReadStats[i]
		stats.TotalReadLatencyNs.Store(0)
		stats.ReadCount.Store(0)
		stats.TotalReadSizeBytes.Store(0)
	}

	var rateWorkerReceived, rateProcessed, rateApplied, rateFailed, rateUpdatedThenDeleted float64
	var rateInsertsProcessed, rateUpdatesProcessed, rateDeletesProcessed float64
	var rateInsertsFailed, rateUpdatesFailed, rateDeletesFailed float64
	var rateSequentialRetries, rateOrderedWrites, rateUnorderedWrites float64
	var rateTimeoutFlushes, rateGroupFlushesOpType, rateGroupFlushesBatchFull, rateGroupFlushesNamespace, rateGroupFlushesCollision float64
	var rateDuplicateKeys float64

	var rateInsertsWorkerReceived, rateUpdatesWorkerReceived, rateDeletesWorkerReceived float64

	if duration.Seconds() > 0 {
		rateWorkerReceived = float64(eventsWorkerReceived) / duration.Seconds()
		rateProcessed = float64(eventsProcessed) / duration.Seconds()
		rateApplied = float64(eventsApplied) / duration.Seconds()
		rateFailed = float64(eventsFailed) / duration.Seconds()
		rateUpdatedThenDeleted = float64(updatedThenDeleted) / duration.Seconds()
		rateSequentialRetries = float64(sequentialRetries) / duration.Seconds()
		rateOrderedWrites = float64(orderedWrites) / duration.Seconds()
		rateUnorderedWrites = float64(unorderedWrites) / duration.Seconds()
		rateTimeoutFlushes = float64(timeoutFlushes) / duration.Seconds()
		rateDuplicateKeys = float64(duplicateKeys) / duration.Seconds()

		rateGroupFlushesOpType = float64(groupFlushesOpType) / duration.Seconds()
		rateGroupFlushesBatchFull = float64(groupFlushesBatchFull) / duration.Seconds()
		rateGroupFlushesNamespace = float64(groupFlushesNamespace) / duration.Seconds()
		rateGroupFlushesCollision = float64(groupFlushesCollision) / duration.Seconds()

		rateInsertsWorkerReceived = float64(insertsWorkerReceived) / duration.Seconds()
		rateUpdatesWorkerReceived = float64(updatesWorkerReceived) / duration.Seconds()
		rateDeletesWorkerReceived = float64(deletesWorkerReceived) / duration.Seconds()

		rateInsertsProcessed = float64(insertsProcessed) / duration.Seconds()
		rateUpdatesProcessed = float64(updatesProcessed) / duration.Seconds()
		rateDeletesProcessed = float64(deletesProcessed) / duration.Seconds()

		rateInsertsFailed = float64(insertsFailed) / duration.Seconds()
		rateUpdatesFailed = float64(updatesFailed) / duration.Seconds()
		rateDeletesFailed = float64(deletesFailed) / duration.Seconds()
	}

	// Calculate ordered and unordered write percentiles lock-freely and allocation-freely
	orderedRes := orderedSizesSnap.Percentiles([]float64{0.50, 0.90, 1.00})
	p50Ordered, p90Ordered, p100Ordered := orderedRes[0], orderedRes[1], orderedRes[2]

	unorderedRes := unorderedSizesSnap.Percentiles([]float64{0.50, 0.90, 1.00})
	p50Unordered, p90Unordered, p100Unordered := unorderedRes[0], unorderedRes[1], unorderedRes[2]

	avgOrderedSizeStr := ""
	if orderedWrites > 0 {
		avgOrderedSizeStr = fmt.Sprintf(" (avg size: %.1f, p50: %d, p90: %d, p100: %d)", float64(orderedWritesSize)/float64(orderedWrites), p50Ordered, p90Ordered, p100Ordered)
	}
	avgUnorderedSizeStr := ""
	if unorderedWrites > 0 {
		avgUnorderedSizeStr = fmt.Sprintf(" (avg size: %.1f, p50: %d, p90: %d, p100: %d)", float64(unorderedWritesSize)/float64(unorderedWrites), p50Unordered, p90Unordered, p100Unordered)
	}

	getLatencyStr := func(total int64, count int64) string {
		if count > 0 {
			avg := time.Duration(total / count)
			return avg.Round(time.Millisecond).String()
		}
		return "N/A"
	}

	var avgInsertDb, avgUpdateDb, avgDeleteDb, avgReplaceDb, avgMixedDb string

	avgMixedDb = getLatencyStr(swapped[opMixed].totalBulkWriteLatency, swapped[opMixed].bulkWriteLatencyCount)

	if !sm.groupOpsByDistinctId {
		avgInsertDb = getLatencyStr(swapped[opInsert].totalBulkWriteLatency, swapped[opInsert].bulkWriteLatencyCount)
		avgUpdateDb = getLatencyStr(swapped[opUpdate].totalBulkWriteLatency, swapped[opUpdate].bulkWriteLatencyCount)
		avgDeleteDb = getLatencyStr(swapped[opDelete].totalBulkWriteLatency, swapped[opDelete].bulkWriteLatencyCount)
		avgReplaceDb = getLatencyStr(swapped[opReplace].totalBulkWriteLatency, swapped[opReplace].bulkWriteLatencyCount)
	}

	// Calculate active workers and percentiles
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

	// Calculate bulk write latency percentiles (p50/p90/p99/p100)
	latencyRes := bulkWriteLatenciesSnap.Percentiles([]float64{0.50, 0.90, 0.99, 1.00})
	p50Latency := formatMs(latencyRes[0])
	p90Latency := formatMs(latencyRes[1])
	p99Latency := formatMs(latencyRes[2])
	p100Latency := formatMs(latencyRes[3])

	var dbLatencyMsg string
	if sm.groupOpsByDistinctId {
		dbLatencyMsg = avgMixedDb
	} else {
		dbLatencyMsg = fmt.Sprintf("[insert: %s, update: %s, delete: %s, replace: %s, mixed: %s]",
			avgInsertDb, avgUpdateDb, avgDeleteDb, avgReplaceDb, avgMixedDb)
	}

	sequentialRetriesBreakdown := ""
	if sequentialRetries > 0 {
		sequentialRetriesBreakdown = fmt.Sprintf(" [Inserts: %d, Updates: %d, Deletes: %d, Replaces: %d]",
			swapped[opInsert].sequentialRetries, swapped[opUpdate].sequentialRetries, swapped[opDelete].sequentialRetries, swapped[opReplace].sequentialRetries)
	}

	// Format DLQ stats
	dlqOpsStr := "0"
	var dlqOps []string
	opNames := []string{"insert", "update", "delete", "replace", "mixed"}
	for _, op := range opNames {
		idx := opIndex(op)
		if idx >= 0 && swapped[idx].dlq > 0 {
			dlqOps = append(dlqOps, fmt.Sprintf("%s: %d", op, swapped[idx].dlq))
		}
	}
	if len(dlqOps) > 0 {
		dlqOpsStr = "[" + strings.Join(dlqOps, ", ") + "]"
	}
	dlqStatsStr := fmt.Sprintf("      * DLQ'ed: %s (Resolved: %d) [Active Failed: %d]", dlqOpsStr, resolvedCount, netFailedCount)

	// Extract and format connection pool stats for source and target
	sourcePoolStr := sm.formatPoolStats(&sm.sourcePool, "Source", duration)
	targetPoolStr := sm.formatPoolStats(&sm.targetPool, "Target", duration)

	poolStatsStr := fmt.Sprintf("  - Connection Pool:\n"+
		"      * %s\n"+
		"      * %s", sourcePoolStr, targetPoolStr)

	// Format Failure Breakdown succinctly
	failureBreakdownStr := "      * Failure Details (Error/Op):"
	var opBreakdowns []string
	var opsSorted []string
	for op := range breakdown {
		opsSorted = append(opsSorted, op)
	}
	sort.Strings(opsSorted)

	for _, op := range opsSorted {
		errors := breakdown[op]
		if len(errors) > 0 {
			var errParts []string
			var errTextsSorted []string
			for errText := range errors {
				errTextsSorted = append(errTextsSorted, errText)
			}
			sort.Strings(errTextsSorted)

			for _, errText := range errTextsSorted {
				count := errors[errText]
				errParts = append(errParts, fmt.Sprintf("%s: %d", errText, count))
			}
			opBreakdowns = append(opBreakdowns, fmt.Sprintf("%s: {%s}", op, strings.Join(errParts, ", ")))
		}
	}
	if len(opBreakdowns) > 0 {
		failureBreakdownStr += " [" + strings.Join(opBreakdowns, ", ") + "]"
	} else {
		failureBreakdownStr += " 0"
	}

	_ = intervalSkipped

	headerStr := "Change stream statistics"

	processedLine := fmt.Sprintf("  - Processed:      %d (%.2f events/sec) (applied: %d (%.2f/sec)) [Inserts: %d (%.2f/sec), Deletes: %d (%.2f/sec), Updates: %d (%.2f/sec), updatedThenDeleted: %d (%.2f/sec)]",
		eventsProcessed, rateProcessed,
		eventsApplied, rateApplied,
		insertsProcessed, rateInsertsProcessed,
		deletesProcessed, rateDeletesProcessed,
		updatesProcessed, rateUpdatesProcessed,
		updatedThenDeleted, rateUpdatedThenDeleted)

	var rateRead, rateBytesRead float64
	if duration.Seconds() > 0 {
		rateRead = float64(readCount) / duration.Seconds()
		rateBytesRead = float64(totalReadSizeBytes) / duration.Seconds()
	}

	msg := fmt.Sprintf(headerStr+" (last %v):\n"+
		"  - Read:           %d (%.2f events/sec)\n"+
		"  - WorkerReceived: %d (%.2f events/sec) [Inserts: %d (%.2f/sec), Deletes: %d (%.2f/sec), Updates: %d (%.2f/sec)]\n"+
		"%s\n"+
		"  - Failed:         %d (%.2f events/sec) [Inserts: %d (%.2f/sec), Deletes: %d (%.2f/sec), Updates: %d (%.2f/sec)]\n"+
		"  - BulkWrite Latency: [p50: %s, p90: %s, p99: %s, p100: %s] (avg detail: %s)\n"+
		"  - Worker QPS: [Active: %d] [p50: %.2f, p90: %.2f, p99: %.2f, p100: %.2f]\n"+
		"  - Lags:\n"+
		"      * Event-to-Read:         %s\n"+
		"      * Read-to-worker-receive: %s\n"+
		"      * Receive-to-Apply:      %s\n"+
		"      * End-to-end:            %s\n"+
		"      * End-to-end-with-retry: %s\n"+
		"  - Ordered BulkWrites: %d (%.2f/sec)%s\n"+
		"  - Unordered BulkWrites: %d (%.2f/sec)%s\n"+
		"  - Group Flushes: [optype: %d (%.2f/sec), namespace: %d (%.2f/sec), batchfull: %d (%.2f/sec), id collision: %d (%.2f/sec), timeout: %d (%.2f/sec)]\n"+
		"  - Sequential Retries: %d (%.2f/sec)%s\n"+
		"  - Errors\n"+
		"      * Duplicate Key Errors: %d (%.2f/sec)\n"+
		"%s\n"+
		"%s\n"+
		"  - Queue Performance:\n"+
		"      * Queue Fullness: %s\n"+
		"      * Queue Delays: [Ingest Queue: %s, Batching Queue: %s]\n"+
		"      * Queue Stalls (Backpressure): [Batching Queue Stall (Distributor blocked): %s, Batch Write Queue Stall (Worker blocked): %s]\n"+
		"  - ChangeStream Read Performance:\n"+
		"      * Global Next Latency: avg %s (p50: %s, p99: %s, p100: %s)\n"+
		"      * Event Size: avg %.1f bytes (total %s, rate %s/sec) (p50: %s, p90: %s, p100: %s)\n"+
		"%s",
		duration.Round(time.Second),
		readCount, rateRead,
		eventsWorkerReceived, rateWorkerReceived, insertsWorkerReceived, rateInsertsWorkerReceived, deletesWorkerReceived, rateDeletesWorkerReceived, updatesWorkerReceived, rateUpdatesWorkerReceived,
		processedLine,
		eventsFailed, rateFailed, insertsFailed, rateInsertsFailed, deletesFailed, rateDeletesFailed, updatesFailed, rateUpdatesFailed,
		p50Latency, p90Latency, p99Latency, p100Latency, dbLatencyMsg,
		activeWorkers,
		wQpsP50, wQpsP90, wQpsP99, wQpsP100,
		formatLag(lagRes.EventToReadLag),
		formatLag(lagRes.ReadToWorkerReceiveLag),
		formatLag(lagRes.ReceiveToApplyLag),
		formatLag(lagRes.EndToEndLag),
		formatLag(lagRes.EndToEndWithRetryLag),
		orderedWrites, rateOrderedWrites, avgOrderedSizeStr,
		unorderedWrites, rateUnorderedWrites, avgUnorderedSizeStr,
		groupFlushesOpType, rateGroupFlushesOpType, groupFlushesNamespace, rateGroupFlushesNamespace, groupFlushesBatchFull, rateGroupFlushesBatchFull, groupFlushesCollision, rateGroupFlushesCollision, timeoutFlushes, rateTimeoutFlushes,
		sequentialRetries, rateSequentialRetries, sequentialRetriesBreakdown,
		duplicateKeys, rateDuplicateKeys,
		failureBreakdownStr,
		dlqStatsStr,
		queueDepthsStr,
		formatLag(avgIngestQueueDelay),
		formatLag(avgBatchingQueueDelay),
		formatLag(batchingQueueStall),
		formatLag(batchWriteQueueStall),
		avgReadLatency.Round(time.Microsecond),
		p50ReadNext, p99ReadNext, p100ReadNext,
		avgReadSize,
		formatBytes(totalReadSizeBytes),
		formatBytes(int64(rateBytesRead)),
		p50ReadSize, p90ReadSize, p100ReadSize,
		poolStatsStr)

	sm.log.Info(msg)

	sm.mu.Lock()
	dlq := sm.dlq
	sm.mu.Unlock()

	if dlq != nil {
		count := dlq.Count()
		if count > 100 {
			sm.log.Warnf("DLQ WARNING: The Dead Letter Queue contains %d failed documents! Please check the DLQ file.", count)
		}
	}
}

// ReportDryRunStats logs the dry-run statistics, resetting dry-run specific counters.
func (sm *IncrementalStatsManager) ReportDryRunStats() {
	if sm == nil {
		return
	}

	// Reset and load dry-run atomic counters atomically
	totalReadLatencyNs := sm.totalReadLatencyNs.Swap(0)
	readCount := sm.readCount.Swap(0)
	totalReadSizeBytes := sm.totalReadSizeBytes.Swap(0)

	// Swap read next latencies histogram
	readNextLatenciesSnap := sm.readNextLatenciesHistogram.SwapAndReset()

	// Calculate next latency percentiles (p50, p99, p100)
	latencyRes := readNextLatenciesSnap.Percentiles([]float64{0.50, 0.99, 1.00})
	p50ReadNext := formatMs(latencyRes[0])
	p99ReadNext := formatMs(latencyRes[1])
	p100ReadNext := formatMs(latencyRes[2])

	// Swap read sizes histogram
	readSizesSnap := sm.readSizesHistogram.SwapAndReset()

	// Calculate read sizes percentiles (p50, p90, p100)
	readSizesRes := readSizesSnap.Percentiles([]float64{0.50, 0.90, 1.00})
	formatSize := func(kb int) string {
		if kb == -1 {
			return "N/A"
		}
		return formatBytes(int64(kb) * 1024)
	}
	p50ReadSize := formatSize(readSizesRes[0])
	p90ReadSize := formatSize(readSizesRes[1])
	p100ReadSize := formatSize(readSizesRes[2])

	// Reset partition-specific metrics to avoid memory accumulation
	for i := 0; i < 128; i++ {
		stats := &sm.partitionReadStats[i]
		stats.TotalReadLatencyNs.Store(0)
		stats.ReadCount.Store(0)
		stats.TotalReadSizeBytes.Store(0)
	}

	sm.mu.Lock()
	now := time.Now()
	duration := now.Sub(sm.lastStatsTime)
	sm.lastStatsTime = now
	var lagRes LagFlushResult
	if sm.lagTracker != nil {
		lagRes = sm.lagTracker.Flush()
	}
	sm.mu.Unlock()

	var rateProcessed float64
	if duration.Seconds() > 0 {
		rateProcessed = float64(readCount) / duration.Seconds()
	}

	avgLatency := time.Duration(0)
	avgSize := 0.0
	if readCount > 0 {
		avgLatency = time.Duration(totalReadLatencyNs / readCount)
		avgSize = float64(totalReadSizeBytes) / float64(readCount)
	}

	// Format connection pool stats
	sourcePoolStr := sm.formatPoolStats(&sm.sourcePool, "Source", duration)
	targetPoolStr := sm.formatPoolStats(&sm.targetPool, "Target", duration)

	var dryRunByteRate float64
	if duration.Seconds() > 0 {
		dryRunByteRate = float64(totalReadSizeBytes) / duration.Seconds()
	}

	msg := fmt.Sprintf("Change stream statistics in dry-run cdc-only mode (last %v):\n"+
		"  - Read: %d (%.2f events/sec)\n"+
		"  - ChangeStream Read Performance:\n"+
		"      * Global Next Latency: avg %s (p50: %s, p99: %s, p100: %s)\n"+
		"      * Event Size: avg %.1f bytes (total %s, rate %s/sec) (p50: %s, p90: %s, p100: %s)\n"+
		"  - Lags:\n"+
		"      * Event-to-Read: %s\n"+
		"  - Connection Pool:\n"+
		"      * %s\n"+
		"      * %s",
		duration.Round(time.Second),
		readCount, rateProcessed,
		avgLatency.Round(time.Microsecond),
		p50ReadNext, p99ReadNext, p100ReadNext,
		avgSize,
		formatBytes(totalReadSizeBytes),
		formatBytes(int64(dryRunByteRate)),
		p50ReadSize, p90ReadSize, p100ReadSize,
		formatLag(lagRes.EventToReadLag),
		sourcePoolStr,
		targetPoolStr)

	sm.log.Info(msg)
}

func formatBytes(bytes int64) string {
	const unit = 1024
	if bytes < unit {
		return fmt.Sprintf("%d B", bytes)
	}
	div, exp := int64(unit), 0
	for n := bytes / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.2f %cB", float64(bytes)/float64(div), "KMGTPE"[exp])
}

// swapPartitionStats atomically swaps and returns active partition statistics snapshot and indices lock-freely
func (sm *IncrementalStatsManager) swapPartitionStats() ([]partitionReadSnapshot, []int) {
	var partitionSnapshot []partitionReadSnapshot
	var partitionIndices []int
	for i := 0; i < 128; i++ {
		stats := &sm.partitionReadStats[i]
		latency := stats.TotalReadLatencyNs.Swap(0)
		count := stats.ReadCount.Swap(0)
		size := stats.TotalReadSizeBytes.Swap(0)
		if count > 0 {
			partitionSnapshot = append(partitionSnapshot, partitionReadSnapshot{
				totalReadLatencyNs: latency,
				readCount:          count,
				totalReadSizeBytes: size,
			})
			partitionIndices = append(partitionIndices, i)
		}
	}
	return partitionSnapshot, partitionIndices
}

// formatPartitionStats builds a detailed partition-scoped read statistics telemetry log block string
func formatPartitionStats(snapshot []partitionReadSnapshot, indices []int, duration time.Duration, roundResolution time.Duration) string {
	var partitionReadStr string
	for idx, stats := range snapshot {
		i := indices[idx]
		avgLatency := time.Duration(0)
		avgSize := 0.0
		if stats.readCount > 0 {
			avgLatency = time.Duration(stats.totalReadLatencyNs / stats.readCount)
			avgSize = float64(stats.totalReadSizeBytes) / float64(stats.readCount)
		}
		var qps float64
		if duration.Seconds() > 0 {
			qps = float64(stats.readCount) / duration.Seconds()
		}
		partitionReadStr += fmt.Sprintf("      * [Partition %d] Next Latency: %s | Event Size: avg %.1f bytes (reads: %d, %.2f events/sec, total %s)\n",
			i, avgLatency.Round(roundResolution).String(), avgSize, stats.readCount, qps, formatBytes(stats.totalReadSizeBytes))
	}
	if len(partitionReadStr) > 0 {
		partitionReadStr = "\n" + strings.TrimSuffix(partitionReadStr, "\n")
	}
	return partitionReadStr
}

func formatLag(d time.Duration) string {
	if d == 0 {
		return "N/A"
	}
	return d.Round(time.Millisecond).String()
}

// GetSourcePoolStatsString returns the formatted pool stats for source database
func (sm *IncrementalStatsManager) GetSourcePoolStatsString(duration time.Duration) string {
	if sm == nil {
		return "Source: Pool stats unavailable"
	}
	return sm.formatPoolStats(&sm.sourcePool, "Source", duration)
}

// GetTargetPoolStatsString returns the formatted pool stats for target database
func (sm *IncrementalStatsManager) GetTargetPoolStatsString(duration time.Duration) string {
	if sm == nil {
		return "Target: Pool stats unavailable"
	}
	return sm.formatPoolStats(&sm.targetPool, "Target", duration)
}
