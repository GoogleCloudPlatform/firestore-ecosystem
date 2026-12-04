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
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/db"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
)

// BackfillBatchItem carries a document batch and its split tracking metadata from
// backfill readers to collection writers.
type BackfillBatchItem struct {
	batch      []any
	seq        uint64
	splitState *splitExecutionState
}

// splitExecutionState coordinates non-blocking reader work-stealing and out-of-order
// shared writer acknowledgments for a single backfill range split.
type splitExecutionState struct {
	partitionIndex int
	tracker        *BackfillPartitionTracker
	cancelSplit    context.CancelFunc
	proactiveSkip  *atomic.Bool
	pendingOps     atomic.Int64
	aborted        atomic.Bool
	migratedDocs   atomic.Int64
	log            *logger.Logger
}

func newSplitExecutionState(partitionIndex int, tracker *BackfillPartitionTracker, cancelSplit context.CancelFunc, log *logger.Logger) *splitExecutionState {
	s := &splitExecutionState{
		partitionIndex: partitionIndex,
		tracker:        tracker,
		cancelSplit:    cancelSplit,
		proactiveSkip:  &atomic.Bool{},
		log:            log,
	}
	s.pendingOps.Store(1) // Held by the reader until its cursor reaches EOF
	return s
}

func (s *splitExecutionState) retainBatch() {
	s.pendingOps.Add(1)
}

func (s *splitExecutionState) release(ctxErr error, failed bool) {
	if failed || ctxErr != nil {
		s.aborted.Store(true)
	}
	if s.pendingOps.Add(-1) == 0 {
		if !s.aborted.Load() && ctxErr == nil {
			s.tracker.MarkCompleted()
			if s.log != nil {
				s.log.Debugf("Partition %d completed: %d documents", s.partitionIndex, s.migratedDocs.Load())
			}
		}
		s.tracker.Close()
		if s.cancelSplit != nil {
			s.cancelSplit()
		}
	}
}

func effectiveMaxBackfillSplits(maxReadPartitions, maxBackfillSplits int) int {
	if maxReadPartitions <= 0 {
		maxReadPartitions = 8
	}
	if maxBackfillSplits > 0 {
		return maxBackfillSplits
	}
	return maxReadPartitions * 16
}

func buildFreshPartitionCheckpoint(dbName, collName string, partitionIndex, totalSplits, configMaxSplits int, filter bson.D, fallbackTypes []BSONType) *PartitionCheckpoint {
	typeProgress := ExtractTypeRangeBoundariesFromFilter(filter)
	// Only populate discovered fallback types when the filter has no explicit type range clauses.
	if len(typeProgress) == 0 {
		for _, t := range fallbackTypes {
			typeProgress[t] = &TypeRangeBoundary{BSONType: t}
		}
	}
	return &PartitionCheckpoint{
		Database:                dbName,
		Collection:              collName,
		PartitionIndex:          partitionIndex,
		TotalSplits:             totalSplits,
		ConfigMaxSplits:         configMaxSplits,
		ApproximateDocsMigrated: 0,
		TypeProgress:            typeProgress,
		UpdatedAt:               time.Now().UTC(),
	}
}

func persistInitialSplitCheckpoints(checkpointDir, dbName, collName string, checkpoints []*PartitionCheckpoint) error {
	total := len(checkpoints)
	for i, cp := range checkpoints {
		cpPath := GetPartitionCheckpointPath(checkpointDir, dbName, collName, i, total)
		if err := SavePartitionCheckpoint(cpPath, cp); err != nil {
			return fmt.Errorf("saving initial checkpoint for split %d/%d: %w", i, total, err)
		}
	}
	return nil
}

// buildStripedSplitOrder returns uncompleted split indices interleaved by stride across numReaders
// so concurrent readers spread evenly across cold and hot B-tree regions while preserving sorted
// PartitionIndex numbering on disk.
func buildStripedSplitOrder(totalSplits int, checkpoints []*PartitionCheckpoint, numReaders int) []int {
	if totalSplits <= 0 {
		return nil
	}
	if numReaders <= 0 {
		numReaders = 1
	}
	stride := (totalSplits + numReaders - 1) / numReaders
	if stride < 1 {
		stride = 1
	}

	order := make([]int, 0, totalSplits)
	for offset := 0; offset < stride; offset++ {
		for idx := offset; idx < totalSplits; idx += stride {
			if idx < len(checkpoints) && checkpoints[idx] != nil && checkpoints[idx].IsCompleted() {
				continue
			}
			order = append(order, idx)
		}
	}
	return order
}

// migrateCollectionParallel executes a parallel one-time backfill for a single
// collection across 5 chronological stages:
//
//   - Stage 1. - Checkpoint inspection & direct resumption: Check disk
//     checkpoints first to skip already-completed collections or reload saved
//     split filters directly from disk (ResumptionModeDirect) without querying
//     MongoDB for new partitions.
//   - Stage 2. - Partition generation & watermark clamping: Generate
//     fine-grained $type range splits via CollectionPartitioner.Partition
//     (default 16x maxReadPartitions), clamping lower bounds to GlobalMinSafeIDs
//     if split counts changed since an interrupted run.
//   - Stage 3. - Upfront checkpoint initialization: Persist all 0..TotalSplits-1
//     initial split checkpoints to disk before starting readers so any mid-run
//     interruption leaves a complete checkpoint set for ResumptionModeDirect.
//   - Stage 4. - Striped split queue & shared batch writers: Interleave
//     uncompleted split indices across maxReaders to spread load across shards
//     and B-tree pages, and launch the shared collection writer pool.
//   - Stage 5. - Work-stealing split readers & async watermark commits: Drain
//     splitQueue across concurrent MongoDB cursors while splitExecutionState
//     refcounts in-flight batches and flushes monotonic checkpoints.
func (m *Migrator) migrateCollectionParallel(ctx context.Context, sourceDB, targetDB *db.MongoDB, collConfig config.CollectionConfig, totalCount int64, opts MigrateOptions) (int64, int64, error) {
	sourceCollection := sourceDB.GetCollection(collConfig.SourceCollection)
	targetCollection := targetDB.GetCollection(collConfig.TargetCollection)
	checkpointDir := m.getCheckpointDir()
	return m.migrateCollectionParallelWithCollections(ctx, sourceDB.GetDatabaseName(), collConfig.SourceCollection, sourceCollection, targetCollection, checkpointDir, totalCount, opts)
}

func (m *Migrator) migrateCollectionParallelWithCollections(ctx context.Context, dbName, sourceCollName string, sourceCollection, targetCollection *mongo.Collection, checkpointDir string, totalCount int64, opts MigrateOptions) (int64, int64, error) {
	// Execute Stages 1-3 (checkpoint inspection, partitioning/clamping, and upfront checkpoint persistence).
	partitions, partitionCheckpoints, previouslyMigratedDocs, alreadyCompleted, err := m.prepareParallelBackfillState(ctx, dbName, sourceCollName, sourceCollection, checkpointDir, totalCount, opts)
	if err != nil {
		return 0, 0, err
	}
	if alreadyCompleted {
		return previouslyMigratedDocs, 0, nil
	}

	retryManager := NewRetryManagerFromConfig(m.config, m.log)
	checkpointInterval := time.Duration(m.config.CheckpointIntervalMinutes) * time.Minute
	saveThreshold := m.config.SaveThreshold
	doneChan := make(chan struct{})

	var successCount, failedCount, migratedCount int64
	var mu sync.Mutex
	lastLoggedPercentage := -1

	progressCtx, cancelProgress := context.WithCancel(ctx)
	defer cancelProgress()

	var progressWg sync.WaitGroup
	progressWg.Add(1)
	go func() {
		defer progressWg.Done()
		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-ticker.C:
				mu.Lock()
				currentSuccess := successCount
				currentFailed := failedCount
				cumulativeCount := previouslyMigratedDocs + migratedCount
				if totalCount > 0 && cumulativeCount > totalCount {
					cumulativeCount = totalCount
				}
				currentPercentage := 0
				if totalCount > 0 {
					currentPercentage = int(float64(cumulativeCount) / float64(totalCount) * 10)
				}
				if currentPercentage > lastLoggedPercentage {
					if failedCount > 0 {
						m.log.Infof("Collection %s progress: ~%d/%d documents (%.0f%%) [This run: %d successful, %d failed]",
							sourceCollName, cumulativeCount, totalCount, float64(currentPercentage)*10, currentSuccess, currentFailed)
					} else {
						m.log.Infof("Collection %s progress: ~%d/%d documents (%.0f%%)",
							sourceCollName, cumulativeCount, totalCount, float64(currentPercentage)*10)
					}
					lastLoggedPercentage = currentPercentage
				}
				mu.Unlock()
			case <-progressCtx.Done():
				return
			case <-doneChan:
				mu.Lock()
				cumulativeCount := previouslyMigratedDocs + migratedCount
				if totalCount > 0 && cumulativeCount > totalCount {
					cumulativeCount = totalCount
				}
				m.log.Infof("Collection %s completed: ~%d/%d documents (100%%)", sourceCollName, cumulativeCount, totalCount)
				mu.Unlock()
				return
			}
		}
	}()

	maxReaders := max(1, m.config.MaxReadPartitions)
	for i, cp := range partitionCheckpoints {
		if cp != nil && cp.IsCompleted() {
			m.log.Infof("[%s.%s] Split %d/%d already completed in previous run (~%d documents). Skipping.",
				dbName, sourceCollName, i+1, len(partitions), cp.ApproximateDocsMigrated)
		}
	}

	// Stage 4. - Build striped split queue and start the shared collection batch writer pool.
	splitOrder := buildStripedSplitOrder(len(partitions), partitionCheckpoints, maxReaders)
	if len(splitOrder) == 0 {
		close(doneChan)
		progressWg.Wait()
		return previouslyMigratedDocs, 0, nil
	}

	numReaders := min(maxReaders, len(splitOrder))
	totalWriters := numReaders * max(1, m.config.WorkersPerPartition)
	chanBuf := numReaders * max(1, m.config.InitialChannelBufferSize)
	collectionBatchChan := make(chan BackfillBatchItem, chanBuf)

	workCtx, cancelWork := context.WithCancel(ctx)
	defer cancelWork()

	var firstErr error
	var errOnce sync.Once
	recordFatalErr := func(err error) {
		if err == nil {
			return
		}
		errOnce.Do(func() {
			firstErr = err
			cancelWork()
		})
	}

	splitQueue := make(chan int, len(splitOrder))
	for _, idx := range splitOrder {
		splitQueue <- idx
	}
	close(splitQueue)

	m.log.Infof("[%s.%s] Starting work-stealing backfill: %d splits, %d concurrent readers, %d shared writers",
		dbName, sourceCollName, len(splitOrder), numReaders, totalWriters)

	var writerWg sync.WaitGroup
	for w := 0; w < totalWriters; w++ {
		writerWg.Add(1)
		go func(workerID int) {
			defer writerWg.Done()
			for item := range collectionBatchChan {
				if workCtx.Err() != nil {
					if opts.BackfillStatsManager != nil {
						opts.BackfillStatsManager.RecordDiscarded(int64(len(item.batch)))
					}
					if item.splitState != nil {
						item.splitState.release(workCtx.Err(), true)
					}
					continue
				}
				if opts.BackfillStatsManager != nil {
					opts.BackfillStatsManager.RecordWorkerReceived(int64(len(item.batch)))
				}

				var proactiveSkip *atomic.Bool
				partIdx := 0
				if item.splitState != nil {
					proactiveSkip = item.splitState.proactiveSkip
					partIdx = item.splitState.partitionIndex
				}

				succeeded, failed, writeErr := m.writeBatch(workCtx, targetCollection, item.batch, dbName, sourceCollName, opts, retryManager, workerID, proactiveSkip)
				if writeErr != nil {
					if item.splitState != nil {
						item.splitState.release(writeErr, true)
					}
					recordFatalErr(fmt.Errorf("shared writer %d failed in split %d: %w", workerID, partIdx, writeErr))
					continue
				}

				// Preserve watermark progress for already-written batches on shutdown, while avoiding
				// acking DLQ-mode batches that recorded failures due to cancellation.
				if item.splitState != nil && (workCtx.Err() == nil || failed == 0) {
					item.splitState.tracker.AckBatch(item.seq, succeeded)
					item.splitState.migratedDocs.Add(int64(len(item.batch)))
				}

				mu.Lock()
				successCount += succeeded
				failedCount += failed
				migratedCount += int64(len(item.batch))
				mu.Unlock()

				if item.splitState != nil {
					item.splitState.release(workCtx.Err(), false)
				}
			}
		}(w)
	}

	// Stage 5. - Drain splitQueue with work-stealing readers while writers commit watermarks asynchronously.
	reader := NewBackfillSplitReader(BackfillSplitReaderConfig{
		SourceCollection:   sourceCollection,
		DBName:             dbName,
		CollectionName:     sourceCollName,
		CheckpointDir:      checkpointDir,
		Partitions:         partitions,
		Checkpoints:        partitionCheckpoints,
		SplitQueue:         splitQueue,
		NumReaders:         numReaders,
		ReadBatchSize:      m.config.InitialReadBatchSize,
		WriteBatchSize:     m.config.InitialWriteBatchSize,
		CheckpointInterval: checkpointInterval,
		SaveThreshold:      saveThreshold,
		BatchChan:          collectionBatchChan,
		OnError:            recordFatalErr,
		Stats:              opts.BackfillStatsManager,
		Log:                m.log,
	})
	reader.Run(workCtx)

	close(collectionBatchChan)
	writerWg.Wait()

	if firstErr != nil {
		cancelProgress()
		progressWg.Wait()
		if ctx.Err() != nil && errors.Is(firstErr, ctx.Err()) {
			return successCount, failedCount, ctx.Err()
		}
		return successCount, failedCount, firstErr
	}
	if ctx.Err() != nil {
		cancelProgress()
		progressWg.Wait()
		return successCount, failedCount, ctx.Err()
	}

	close(doneChan)
	progressWg.Wait()

	if failedCount > 0 {
		m.log.Warnf("Parallel migration for %s completed with %d failures! Successful: %d, Failed: %d, Total: %d",
			sourceCollName, failedCount, successCount, failedCount, migratedCount)
	} else {
		m.log.Infof("Parallel migration for %s completed successfully! Total documents: %d", sourceCollName, migratedCount)
	}

	return successCount, failedCount, nil
}

func (m *Migrator) prepareParallelBackfillState(ctx context.Context, dbName, collName string, sourceCollection *mongo.Collection, checkpointDir string, totalCount int64, opts MigrateOptions) ([]bson.D, []*PartitionCheckpoint, int64, bool, error) {
	// Stage 1. - Inspect disk checkpoints to skip completed collections or resume splits directly.
	maxSplits := effectiveMaxBackfillSplits(m.config.MaxReadPartitions, m.config.MaxBackfillSplits)
	expectedPartitions := CalculatePartitionCount(totalCount, m.config.MinDocsPerPartition, maxSplits)

	plan, err := DetermineBackfillResumptionPlan(checkpointDir, dbName, collName, expectedPartitions)
	if err != nil {
		m.log.Warnf("[%s.%s] Error determining backfill resumption plan: %v. Starting fresh.", dbName, collName, err)
		plan = &BackfillResumptionPlan{Mode: ResumptionModeFresh}
	}

	if plan.IsCompleted() {
		docs := plan.TotalDocsMigrated()
		m.log.Infof("[%s.%s] Parallel initial backfill already completed in previous run (~%d documents). Skipping.", dbName, collName, docs)
		return nil, nil, docs, true, nil
	}

	if opts.BackfillStatsManager != nil {
		opts.BackfillStatsManager.AddTargetCount(totalCount)
	}

	var partitions []bson.D
	var partitionCheckpoints []*PartitionCheckpoint
	var previouslyMigratedDocs int64

	if plan.Mode == ResumptionModeDirect {
		allLoaded := true
		loadedCheckpoints := make([]*PartitionCheckpoint, len(plan.PartitionFilters))
		for i := range plan.PartitionFilters {
			cpPath := GetPartitionCheckpointPath(checkpointDir, dbName, collName, i, len(plan.PartitionFilters))
			cp, loadErr := LoadPartitionCheckpoint(cpPath)
			if loadErr != nil || cp == nil {
				m.log.Warnf("[%s.%s] Failed to reload partition %d checkpoint from %s: %v. Falling back to fresh start.", dbName, collName, i, cpPath, loadErr)
				allLoaded = false
				plan.Mode = ResumptionModeFresh
				break
			}
			loadedCheckpoints[i] = cp
		}
		if allLoaded {
			partitions = plan.PartitionFilters
			partitionCheckpoints = loadedCheckpoints
			previouslyMigratedDocs = plan.TotalDocsMigrated()
			m.log.Infof("[%s.%s] Resuming parallel initial backfill directly with %d partitions: ~%d docs previously migrated", dbName, collName, len(partitions), previouslyMigratedDocs)
			return partitions, partitionCheckpoints, previouslyMigratedDocs, false, nil
		}
	}

	// Stage 2. - Generate fine-grained range splits via CollectionPartitioner.Partition and clamp bounds if re-sliced.
	partitioner := NewCollectionPartitioner(sourceCollection, m.log, maxSplits, m.config.MinDocsPerPartition, m.config.SampleSize, m.config.IDTypeForPartition)

	if plan.Mode == ResumptionModeResampleWithGlobalMin {
		previouslyMigratedDocs = plan.TotalDocsMigrated()
		rawPartitions, partErr := partitioner.Partition(ctx)
		if partErr != nil {
			return nil, nil, 0, false, fmt.Errorf("failed to create partitions: %w", partErr)
		}

		var fallbackTypes []BSONType
		for t := range plan.GlobalMinSafeIDs {
			fallbackTypes = append(fallbackTypes, t)
		}
		for t := range plan.CompletedTypes {
			fallbackTypes = append(fallbackTypes, t)
		}
		sort.Slice(fallbackTypes, func(i, j int) bool {
			return fallbackTypes[i] < fallbackTypes[j]
		})

		partitions = ClampPartitionsWithResumptionPlan(rawPartitions, plan.GlobalMinSafeIDs, plan.CompletedTypes)
		partitionCheckpoints = make([]*PartitionCheckpoint, len(partitions))
		for i := range partitions {
			skipped := IsFilterSkipped(partitions[i])
			sourceFilter := partitions[i]
			if skipped {
				sourceFilter = rawPartitions[i]
			}
			cp := buildFreshPartitionCheckpoint(dbName, collName, i, len(partitions), expectedPartitions, sourceFilter, fallbackTypes)
			cp.Completed = skipped
			if skipped {
				for _, boundary := range cp.TypeProgress {
					boundary.SavedLastID = boundary.RangeEndID
					if boundary.SavedLastID == nil {
						boundary.SavedLastID = plan.GlobalMinSafeIDs[boundary.BSONType]
					}
				}
			}
			if i == 0 {
				cp.ApproximateDocsMigrated = previouslyMigratedDocs
			}
			partitionCheckpoints[i] = cp
		}
		m.log.Infof("[%s.%s] Resuming parallel initial backfill with fresh sampling across %d partitions (clamped with global min safe IDs): ~%d docs previously migrated", dbName, collName, len(partitions), previouslyMigratedDocs)
	} else {
		var partErr error
		partitions, partErr = partitioner.Partition(ctx)
		if partErr != nil {
			return nil, nil, 0, false, fmt.Errorf("failed to create partitions: %w", partErr)
		}

		var types []BSONType
		if len(partitions) == 1 && len(partitions[0]) == 0 {
			var discErr error
			types, discErr = DiscoverPresentBSONTypes(ctx, sourceCollection)
			if discErr != nil {
				m.log.Warnf("[%s.%s] Failed to discover BSON types for parallel backfill: %v", dbName, collName, discErr)
			}
		}

		partitionCheckpoints = make([]*PartitionCheckpoint, len(partitions))
		for i := range partitions {
			partitionCheckpoints[i] = buildFreshPartitionCheckpoint(dbName, collName, i, len(partitions), expectedPartitions, partitions[i], types)
		}
		previouslyMigratedDocs = 0
		m.log.Infof("Created %d fine-grained splits for fresh parallel backfill of collection %s", len(partitions), collName)
	}

	// Stage 3. - Clean up stale checkpoint files after Partition(ctx) succeeds, then persist all 0..TotalSplits-1
	// initial split checkpoints before starting readers so mid-run interruptions preserve a complete checkpoint set.
	if err := DeletePartitionCheckpoints(checkpointDir, dbName, collName); err != nil {
		m.log.Warnf("[%s.%s] Failed to delete stale/corrupted checkpoint files: %v", dbName, collName, err)
	}
	if err := persistInitialSplitCheckpoints(checkpointDir, dbName, collName, partitionCheckpoints); err != nil {
		return nil, nil, 0, false, err
	}
	return partitions, partitionCheckpoints, previouslyMigratedDocs, false, nil
}
