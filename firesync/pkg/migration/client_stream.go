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
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/db"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/telemetry"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
)

// ClientLevelReplicator handles replication using a client-level change stream
type ClientLevelReplicator struct {
	sourceDB                *db.MongoDB
	targetDB                *db.MongoDB
	config                  *config.Config
	log                     *logger.Logger
	collectionMap           map[string]map[string]string                  // Map of database -> source collection -> target collection
	collectionConfigs       map[string]map[string]config.CollectionConfig // Map of database -> source collection -> full config
	mu                      sync.Mutex                                    // Mutex for thread-safe operations
	dlq                     DLQ                                           // Dead Letter Queue for failed documents
	incrementalStatsManager *IncrementalStatsManager                      // Statistics manager
	backfillStatsManager    *BackfillStatsManager                         // Backfill statistics manager
	pairIndex               int                                           // Database pair index for telemetry
	DryRun                  bool                                          // Dry run flag
}

// NewClientLevelReplicator creates a new client-level replicator
func NewClientLevelReplicator(sourceDB, targetDB *db.MongoDB, cfg *config.Config, log *logger.Logger) *ClientLevelReplicator {
	return &ClientLevelReplicator{
		sourceDB:          sourceDB,
		targetDB:          targetDB,
		config:            cfg,
		log:               log,
		collectionMap:     make(map[string]map[string]string),
		collectionConfigs: make(map[string]map[string]config.CollectionConfig),
	}
}

// SetIncrementalStatsManager sets the stats manager for this replicator
func (r *ClientLevelReplicator) SetIncrementalStatsManager(sm *IncrementalStatsManager) {
	r.incrementalStatsManager = sm
}

// SetBackfillStatsManager sets the backfill stats manager for this replicator
func (r *ClientLevelReplicator) SetBackfillStatsManager(sm *BackfillStatsManager) {
	r.backfillStatsManager = sm
}

// SetPairIndex sets the database pair index for telemetry phase tracking.
func (r *ClientLevelReplicator) SetPairIndex(pairIndex int) {
	r.pairIndex = pairIndex
}

// SetDLQ sets the Dead Letter Queue writer for this replicator
func (r *ClientLevelReplicator) SetDLQ(dlq DLQ) {
	r.dlq = dlq
}

func isRealDLQ(dlq DLQ) bool {
	if dlq == nil {
		return false
	}
	_, isNop := dlq.(*NopDLQWriter)
	return !isNop
}

type collectionTask struct {
	sourceDB         string
	sourceCollection string
	collConfig       config.CollectionConfig
}

func (r *ClientLevelReplicator) allCollectionConfigs() []config.CollectionConfig {
	var collections []config.CollectionConfig
	for _, colls := range r.collectionConfigs {
		for _, collConfig := range colls {
			collections = append(collections, collConfig)
		}
	}
	return collections
}

// AddCollection adds a collection to be watched
func (r *ClientLevelReplicator) AddCollection(sourceDB, targetDB string, collConfig config.CollectionConfig) {
	r.mu.Lock()
	defer r.mu.Unlock()

	// Initialize maps if needed
	if r.collectionMap[sourceDB] == nil {
		r.collectionMap[sourceDB] = make(map[string]string)
	}
	if r.collectionConfigs == nil {
		r.collectionConfigs = make(map[string]map[string]config.CollectionConfig)
	}
	if r.collectionConfigs[sourceDB] == nil {
		r.collectionConfigs[sourceDB] = make(map[string]config.CollectionConfig)
	}

	// Add collection mapping
	r.collectionMap[sourceDB][collConfig.SourceCollection] = collConfig.TargetCollection
	r.collectionConfigs[sourceDB][collConfig.SourceCollection] = collConfig

	r.log.Infof("Added collection mapping: %s.%s -> %s.%s (UpsertMode: %t)",
		sourceDB, collConfig.SourceCollection, targetDB, collConfig.TargetCollection, collConfig.UpsertMode)
}

// StartReplication starts the client-level replication
func (r *ClientLevelReplicator) StartReplication(ctx context.Context, globalResumeToken interface{}, globalResumeTokenPath string, initialMigrationState *InitialMigrationState, initialMigrationStatePath string, pair config.DatabasePair, liveOnly bool, liveStartTime *primitive.Timestamp, migrator *Migrator) error {
	return r.startReplication(ctx, globalResumeToken, globalResumeTokenPath, initialMigrationState, initialMigrationStatePath, pair, liveOnly, liveStartTime, migrator, false)
}

func (r *ClientLevelReplicator) startReplication(ctx context.Context, globalResumeToken interface{}, globalResumeTokenPath string, initialMigrationState *InitialMigrationState, initialMigrationStatePath string, pair config.DatabasePair, liveOnly bool, liveStartTime *primitive.Timestamp, migrator *Migrator, historyRecoveryAttempted bool) error {
	if r.log == nil {
		r.log = logger.New()
	}
	partitions := 1
	if r.config != nil {
		partitions = r.config.IncrementalStreamPartitions
	}

	var err error
	globalResumeToken, err = r.resolveStartupCheckpoints(globalResumeToken, globalResumeTokenPath, partitions)
	if err != nil {
		return err
	}

	// Abort if the initial migration state was completed with failures, or if DLQ has entries
	if initialMigrationState != nil && initialMigrationState.Status == StatusCompletedWithFailures {
		return fmt.Errorf("cannot start replication: initial migration completed with failures in a previous run")
	}
	if isRealDLQ(r.dlq) && r.dlq.Count() > 0 {
		return fmt.Errorf("cannot start replication: DLQ contains failed documents")
	}

	// Enforce safety invariants between Initial Migration State and Resume Token Checkpoint
	if liveStartTime != nil && globalResumeToken != nil {
		return fmt.Errorf("safety violation: a custom cdc-start-timestamp is specified, but a global resume token checkpoint already exists. Clean up checkpoint file or omit cdc-start-timestamp to resume from the last checkpoint")
	}
	if liveStartTime == nil && initialMigrationState == nil && globalResumeToken != nil {
		return fmt.Errorf("safety violation: initial migration state file does not exist, but a global resume token checkpoint exists. Clean up checkpoint file or ensure state is in sync before proceeding")
	}
	if liveStartTime == nil && initialMigrationState != nil && (initialMigrationState.Status == StatusCompleted || initialMigrationState.Status == StatusSkipped) && globalResumeToken == nil {
		return fmt.Errorf("safety violation: initial migration state is marked as %s, but no global resume token checkpoint was found. Clean up state file or restore checkpoint before proceeding", initialMigrationState.Status)
	}

	var needsInitialMigration bool
	// We need to run initial migration if no state file exists OR if it is not marked completed
	if (initialMigrationState == nil || !initialMigrationState.IsCompleted()) && liveOnly {
		r.log.Info("cdc-only mode enabled. Skipping initial migration phase.")
		// Critical File-System State Checkpoint:
		// If we cannot persist the StatusSkipped state to disk, we exit with a terminal error.
		// Continuing silently would cause subsequent startup runs to attempt the backfill again,
		// leading to massive duplicate processing or index-recreation errors.
		if !r.DryRun {
			if err := SaveInitialMigrationState(initialMigrationStatePath, StatusSkipped, 0); err != nil {
				return fmt.Errorf("failed to save initial migration state as skipped: %w", err)
			}
		}
		initialMigrationState = &InitialMigrationState{Status: StatusSkipped}
	} else if initialMigrationState == nil || !initialMigrationState.IsCompleted() {
		needsInitialMigration = true
	}

	// If no resume token is available, and no custom liveStartTime is specified, we need to capture the
	// current cursor state of the database so that we have a valid checkpoint to resume replication from.
	// Note: If liveStartTime is provided, we don't capture a startup resume token, as the client-level
	// change stream will be configured to start replication directly from the specified liveStartTime.
	if globalResumeToken == nil && liveStartTime == nil {
		if liveOnly {
			r.log.Info("No global resume token found in cdc-only mode. Obtaining current resume token to start incremental replication.")
		} else {
			r.log.Info("No global resume token found. Creating a new one and will perform initial migration.")
		}

		var tokenDoc bson.M
		if r.DryRun {
			tokenDoc, err = captureInitialResumeToken(ctx, r.sourceDB, r.log)
		} else {
			tokenDoc, err = CaptureAndSaveInitialResumeToken(ctx, r.sourceDB, r.config.IncrementalStreamPartitions, globalResumeTokenPath, r.log)
		}
		if err != nil {
			return err
		}
		globalResumeToken = tokenDoc
	} else if liveStartTime != nil {
		r.log.Infof("No resume token available. Starting replication from -cdc-start-timestamp: %s", time.Unix(int64(liveStartTime.T), 0).UTC().Format(time.RFC3339))
	} else {
		r.log.Info("Global resume token available. Starting incremental replication.")
	}

	// Perform initial migration if needed
	if needsInitialMigration {
		finished, err := r.runInitialMigration(ctx, initialMigrationStatePath, pair, migrator)
		if err != nil {
			return err
		}
		if finished {
			return nil
		}
	} else {
		r.log.Info("Initial migration already marked as completed. Skipping.")
	}

	// Index-Only mode: sync indexes (if not already done during initial migration) and exit
	if pair.Target.IndexOnly {
		if !needsInitialMigration && (pair.Target.SyncAllIndexes || len(pair.Target.Indexes) > 0) {
			// Resume token exists, so initial migration was skipped — sync indexes now
			r.log.Info("IndexOnly mode: resume token exists, performing index sync directly")
			if migrator.config.IndexConcurrency > 0 {
				r.targetDB.SetIndexConcurrency(migrator.config.IndexConcurrency)
			}
			if err := migrator.syncIndexes(ctx, r.sourceDB, r.targetDB, pair, r.allCollectionConfigs()); err != nil {
				r.log.Warnf("Index sync encountered issues: %v", err)
			}
			r.log.Info("IndexOnly mode: waiting for all async index creation to complete...")
			r.targetDB.WaitForIndexCreation()
			migrator.logFailedIndexes(r.targetDB)
		}
		r.log.Info("IndexOnly mode: skipping change stream. Index replication complete.")
		if migrator != nil {
			migrator.markPairDone(r.pairIndex)
		}
		return nil
	}

	// Load partition-level resume tokens from their independent files.
	// Suffix path names are generated using partition indices (e.g. resumeToken-pair0-0.json, resumeToken-pair0-1.json).
	var partitionTokens []interface{}
	for i := 0; i < r.config.IncrementalStreamPartitions; i++ {
		partitionPath := GetPartitionResumeTokenPath(globalResumeTokenPath, i, r.config.IncrementalStreamPartitions)
		token, err := loadResumeToken(partitionPath, r.DryRun)
		if err != nil || token == nil {
			// When starting from liveStartTime (e.g. cdc-only mode after out-of-band backfill), no partition
			// checkpoints exist on disk initially. This is safe because each stream starts from
			// StartAtOperationTime(liveStartTime) and checkpoints are saved as replication progresses.
			if !r.DryRun && r.config.IncrementalStreamPartitions > 1 && liveStartTime == nil {
				return fmt.Errorf("fatal: partition checkpoint file %s exists but is empty or unreadable: %v", partitionPath, err)
			}
			// Fallback is allowed in legacy single-stream mode or dry-run mode
			if liveStartTime == nil {
				r.log.Warnf("[Partition %d] No valid partition checkpoint found at %s (falling back to global checkpoint: %v, token: %v)", i, partitionPath, err, token)
			}
			token = globalResumeToken
		}
		partitionTokens = append(partitionTokens, token)
	}

	var changeStreams []*mongo.ChangeStream
	var openError error

	// Open the partitioned change streams in parallel. Each change stream aggregates with a
	// server-side BSON aggregation pipeline stage filtering for its corresponding deterministic partition index.
	r.log.Infof("Starting %d client-level change streams for all databases and collections", r.config.IncrementalStreamPartitions)
	for i := 0; i < r.config.IncrementalStreamPartitions; i++ {
		var token interface{}
		if len(partitionTokens) > i {
			token = partitionTokens[i]
		}

		// Build a zero-JS, loopless FNV-inspired BSON aggregation pipeline stage with server-side database & collection filtering
		pipeline := BuildPartitionPipelineWithExcludes(i, r.config.IncrementalStreamPartitions, pair.Source.Database, pair.Target.Collections, pair.Target.ExcludeCollections)
		r.log.Infof("[Partition %d/%d] Creating client-level change stream (ResumeToken: %v)", i+1, r.config.IncrementalStreamPartitions, token != nil)

		stream, err := r.sourceDB.CreateClientLevelChangeStream(
			ctx,
			token,
			liveStartTime,
			r.config.IncrementalReadBatchSize,
			pipeline,
		)
		if err != nil {
			openError = err
			break
		}
		changeStreams = append(changeStreams, stream)
	}

	if openError != nil {
		// Close any successfully opened change streams first before fallback
		for _, stream := range changeStreams {
			if stream != nil {
				stream.Close(ctx)
			}
		}

		if isChangeStreamHistoryLostError(openError) {
			return r.handleChangeStreamHistoryLost(ctx, openError, globalResumeTokenPath, initialMigrationStatePath, pair, liveOnly, migrator, historyRecoveryAttempted)
		}

		return fmt.Errorf("failed to create client-level change stream partition: %w", openError)
	}

	defer func() {
		for _, stream := range changeStreams {
			if stream != nil {
				stream.Close(ctx)
			}
		}
	}()

	// Create event distributor for parallel processing
	r.log.Infof("Starting parallel change stream processing with %d workers", r.config.IncrementalWorkerCount)
	distributor := NewEventDistributor(
		ctx,
		r.sourceDB,
		r.targetDB,
		r.collectionConfigs,
		changeStreams,
		r.log,
		globalResumeTokenPath,
		time.Duration(r.config.CheckpointIntervalMinutes)*time.Minute,
		r.config.SaveThreshold,
		r.config.IncrementalWorkerCount,
		r.config.IncrementalWriteBatchSize,
		r.config.ForceOrderedOperations,
		time.Duration(r.config.FlushIntervalMs)*time.Millisecond,
		r.config,
		r.dlq,
		r.incrementalStatsManager,
		r.DryRun,
	)
	if len(pair.Target.RenameCollections) > 0 {
		distributor.SetRenameCollections(pair.Source.Database, pair.Target.RenameCollections)
	}

	if migrator != nil && ctx.Err() == nil {
		migrator.setPairPhase(r.pairIndex, telemetry.PhaseStreamingCDC)
	}

	// Start event distribution
	err = distributor.Start()
	// Don't propagate context.Canceled as an error
	if errors.Is(err, context.Canceled) {
		r.log.Info("Replication stopped due to context cancellation")
		return nil
	}
	return err
}

func (r *ClientLevelReplicator) resolveStartupCheckpoints(globalResumeToken interface{}, globalResumeTokenPath string, partitions int) (interface{}, error) {
	// Scan for any files matching: resumeToken-<db>-<coll>-partition-*-of-*.json
	dir := filepath.Dir(globalResumeTokenPath)
	files, err := os.ReadDir(dir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("failed to read checkpoint directory %s: %w", dir, err)
	}

	diskCheckpoints := ScanPartitionCheckpoints(files, globalResumeTokenPath)
	historicalTotal, existingPaths, usingCurrentPartitionFormat := ResolveActiveCheckpoints(diskCheckpoints)

	if historicalTotal == 0 {
		// --- CASE C: LEGACY NAMING (NON-PARTITIONED) UPGRADE ---
		if globalResumeToken == nil {
			return nil, nil
		}
		r.log.Infof("[Startup] Legacy single change stream checkpoint detected: %s. Upgrading to partitioned change stream (%d partitions configured).", filepath.Base(globalResumeTokenPath), partitions)
		var targetSource string
		var targetTime time.Time
		if rt, exists, err := readResumeTokenMetadataReadOnly(globalResumeTokenPath); err == nil && exists {
			switch {
			case rt.Source == ResumeTokenSourceInitialCapture:
				targetSource = ResumeTokenSourceInitialCapture
			case isResumeTokenAdvanced(rt):
				targetSource = ResumeTokenSourceCDCCheckpoint
				targetTime = rt.Timestamp
			}
		}
		if !r.DryRun {
			for i := 0; i < partitions; i++ {
				partitionPath := GetPartitionResumeTokenPath(globalResumeTokenPath, i, partitions)
				if err := SaveResumeTokenWithSource(partitionPath, globalResumeToken, targetSource, targetTime); err != nil {
					return nil, fmt.Errorf("[Partition %d] failed to initialize partition checkpoint: %w", i+1, err)
				}
				r.log.Infof("[Startup] Initialized partition checkpoint %d/%d: %s", i+1, partitions, filepath.Base(partitionPath))
			}
		}
		return globalResumeToken, nil
	}

	if historicalTotal == partitions && !usingCurrentPartitionFormat {
		// --- NORMAL STARTUP / RESUME PATH ---
		r.log.Infof("[Startup] Normal resume path active. Verifying all %d partition checkpoints are healthy on disk.", partitions)

		// Verify all partition files exist and are valid, and find oldest watermark in one pass.
		var minToken interface{}
		var minTime time.Time
		for i := 0; i < partitions; i++ {
			oldPath, exists := existingPaths[i]
			if !exists {
				expectedPath := GetPartitionResumeTokenPath(globalResumeTokenPath, i, partitions)
				// CRITICAL SAFETY EXCEPTION: Missing checkpoint detected on normal resume
				return nil, fmt.Errorf("safety violation: expected partition checkpoint file %s (partition %d of %d) is missing on disk. Fallback aborted to prevent data loss", filepath.Base(expectedPath), i+1, partitions)
			}

			token, err := loadResumeToken(oldPath, r.DryRun)
			if err != nil || token == nil {
				return nil, fmt.Errorf("fatal: partition checkpoint file %s exists but is empty or unreadable: %v", oldPath, err)
			}
			r.log.Infof("[Startup] Verified healthy partition checkpoint %d/%d: %s", i+1, partitions, filepath.Base(oldPath))

			rt, metaExists, metaErr := readResumeTokenMetadataReadOnly(oldPath)
			if metaErr != nil || !metaExists {
				continue
			}
			eventTime := rt.Timestamp
			if eventTime.IsZero() {
				eventTime = time.Unix(0, 0)
			}
			if minTime.IsZero() || eventTime.Before(minTime) {
				minTime = eventTime
				minToken = token
			}
		}
		if minToken != nil {
			return minToken, nil
		}
		return globalResumeToken, nil
	}

	// --- PARTITION TRANSITION OR FORMAT UPGRADE PATH ---
	r.log.Infof("[Startup] Partition scaling/upgrade transition detected: historical partitions = %d, configured partitions = %d. Safe watermark resolution active.", historicalTotal, partitions)

	var minToken interface{}
	var minTime time.Time
	var minFile string
	allInitialCapture := true
	anyAdvanced := false

	// Assert that all historical checkpoints are present to prevent silent data loss
	for i := 0; i < historicalTotal; i++ {
		oldPath, exists := existingPaths[i]
		if !exists {
			// CRITICAL SAFETY EXCEPTION: Abort immediately if any historical checkpoint is missing
			return nil, fmt.Errorf("safety violation: historical partition checkpoint file for partition %d of %d is missing on disk. Recovery aborted to prevent silent data loss. Please restore the file or start fresh", i+1, historicalTotal)
		}

		r.log.Infof("[Startup] [Watermark Assessment] Loading historical checkpoint %d/%d: %s", i+1, historicalTotal, filepath.Base(oldPath))
		token, err := loadResumeToken(oldPath, r.DryRun)
		if err != nil || token == nil {
			return nil, fmt.Errorf("failed to load historical partition checkpoint %s: %w", oldPath, err)
		}

		// Load JSON metadata read-only (falls back to backups if needed)
		rt, metaExists, metaErr := readResumeTokenMetadataReadOnly(oldPath)
		if metaErr != nil || !metaExists || rt.Source != ResumeTokenSourceInitialCapture {
			allInitialCapture = false
		}
		if metaErr != nil || !metaExists {
			continue
		}
		if isResumeTokenAdvanced(rt) {
			anyAdvanced = true
		}
		eventTime := rt.Timestamp
		if eventTime.IsZero() {
			eventTime = time.Unix(0, 0) // Fallback for untimestamped tokens
		}
		if minTime.IsZero() || eventTime.Before(minTime) {
			minTime = eventTime
			minToken = token
			minFile = oldPath
		}
	}

	if minToken == nil {
		return nil, fmt.Errorf("safety violation: cannot transition partition count because no valid event timestamps were found in checkpoint files")
	}

	r.log.Infof("[Startup] [Watermark Resolution] Safe unified minimum watermark resolved from %s (timestamp: %s).", filepath.Base(minFile), minTime.UTC().Format(time.RFC3339))
	r.log.Infof("[Startup] [Watermark Resolution] Initializing all %d new partition checkpoints with resolved watermark.", partitions)

	targetSource := ""
	targetTime := minTime
	if allInitialCapture {
		targetSource = ResumeTokenSourceInitialCapture
		targetTime = time.Time{}
	} else if anyAdvanced {
		targetSource = ResumeTokenSourceCDCCheckpoint
	}

	if !r.DryRun {
		// 1. Initialize all new partition checkpoints
		for i := 0; i < partitions; i++ {
			newPath := GetPartitionResumeTokenPath(globalResumeTokenPath, i, partitions)
			if err := SaveResumeTokenWithSource(newPath, minToken, targetSource, targetTime); err != nil {
				return nil, fmt.Errorf("[Partition %d] failed to save converted partition checkpoint: %w", i+1, err)
			}
			r.log.Infof("[Startup] [Watermark Resolution] Saved new partition checkpoint: %s", filepath.Base(newPath))
		}

		// 2. Clean up the historical partition checkpoints
		r.log.Info("[Startup] [Watermark Resolution] Cleaning up stale historical partition checkpoints from disk.")
		for _, oldPath := range existingPaths {
			if err := DeleteResumeToken(oldPath); err != nil {
				r.log.Warnf("Failed to clean up stale partition checkpoint %s: %v", oldPath, err)
			} else {
				r.log.Infof("[Startup] [Watermark Resolution] Deleted stale checkpoint: %s", filepath.Base(oldPath))
			}
		}
	}

	return minToken, nil
}

func (r *ClientLevelReplicator) completeIndexOnlyMigration(initialMigrationStatePath string, migrator *Migrator) {
	if !r.DryRun {
		if err := SaveInitialMigrationState(initialMigrationStatePath, StatusCompleted, 0); err != nil {
			r.log.Errorf("Error saving initial migration state as complete: %v", err)
		}
	}
	if migrator != nil {
		migrator.markPairDone(r.pairIndex)
	}
}

// runInitialMigration syncs indexes and runs the initial backfill; finished == true indicates IndexOnly completion so the caller skips change-stream startup.
func (r *ClientLevelReplicator) runInitialMigration(ctx context.Context, initialMigrationStatePath string, pair config.DatabasePair, migrator *Migrator) (finished bool, err error) {
	if !r.DryRun {
		if err := SaveInitialMigrationState(initialMigrationStatePath, StatusInProgress, 0); err != nil {
			return false, fmt.Errorf("failed to save initial migration state as incomplete: %w", err)
		}
	}
	initialMigrationStart := time.Now()
	r.log.Info("Performing initial migration for all collections")

	// Sync indexes before migrating data if configured
	if pair.Target.SyncAllIndexes || len(pair.Target.Indexes) > 0 {
		r.log.Info("Syncing indexes before initial migration")

		// Configure index build concurrency before launching any async builds
		if migrator.config.IndexConcurrency > 0 {
			r.targetDB.SetIndexConcurrency(migrator.config.IndexConcurrency)
		}

		if err := migrator.syncIndexes(ctx, r.sourceDB, r.targetDB, pair, r.allCollectionConfigs()); err != nil {
			r.log.Warnf("Index sync encountered issues: %v (continuing with migration)", err)
		}

		// Index-Only mode: wait for all async index builds then return without migrating data
		if pair.Target.IndexOnly {
			r.log.Info("IndexOnly mode enabled. Waiting for all async index creation to complete...")
			r.targetDB.WaitForIndexCreation()
			migrator.logFailedIndexes(r.targetDB)
			r.log.Info("IndexOnly mode: all indexes synced successfully. Skipping data migration and change stream.")
			r.log.Info("IndexOnly mode: all indexes synced successfully. Skipping data migration.")

			r.completeIndexOnlyMigration(initialMigrationStatePath, migrator)
			return true, nil
		}

		// Wait for all async index creation to complete before starting data migration
		// This prevents "schema change" errors from Firestore when indexes are being built
		// concurrently with data writes
		r.log.Info("Waiting for all async index creation to complete before starting data migration...")
		r.targetDB.WaitForIndexCreation()
		migrator.logFailedIndexes(r.targetDB)
		r.log.Info("All indexes created. Proceeding with data migration.")
	} else if pair.Target.IndexOnly {
		r.log.Info("IndexOnly mode enabled with no indexes configured. Skipping data migration.")
		r.completeIndexOnlyMigration(initialMigrationStatePath, migrator)
		return true, nil
	}

	if migrator != nil && ctx.Err() == nil {
		migrator.setPairPhase(r.pairIndex, telemetry.PhaseBackfill)
	}

	throttlerCtx, throttlerCancel := context.WithCancel(ctx)
	defer throttlerCancel()

	// Initialize the throttler for backfill traffic writes
	burstSize := 2 * r.config.InitialWriteBatchSize
	throttler := NewWriteThrottler(r.config.BackfillRampUp, burstSize)
	if throttler != nil {
		throttler.StartRampUp(throttlerCtx)
		if r.backfillStatsManager != nil {
			r.backfillStatsManager.SetThrottler(throttler)
		}
	}

	var cancelBackfillStats context.CancelFunc
	if r.backfillStatsManager != nil {
		var backfillStatsCtx context.Context
		backfillStatsCtx, cancelBackfillStats = context.WithCancel(ctx)
		defer func() {
			r.backfillStatsManager.Stop()
			cancelBackfillStats()
		}()
		r.backfillStatsManager.Start(backfillStatsCtx)
	}

	// Use a semaphore to limit the number of concurrent collection migrations
	concurrentCollections := r.config.ConcurrentCollections
	if concurrentCollections <= 0 {
		concurrentCollections = 4
	}
	r.log.Infof("Processing up to %d collections concurrently", concurrentCollections)
	semaphore := make(chan struct{}, concurrentCollections)
	var wg sync.WaitGroup

	// Track overall statistics and critical errors
	var totalMigratedCount int64
	var totalFailedCount int64
	var completedCollections int64
	var criticalErr error
	var mu sync.Mutex // Mutex for thread-safe updates to statistics

	var tasks []collectionTask
	for sourceDB, colls := range r.collectionConfigs {
		for sourceCollection, collConfig := range colls {
			tasks = append(tasks, collectionTask{
				sourceDB:         sourceDB,
				sourceCollection: sourceCollection,
				collConfig:       collConfig,
			})
		}
	}
	totalCollections := len(tasks)

	for _, task := range tasks {
		wg.Add(1)
		semaphore <- struct{}{}

		go func(t collectionTask) {
			defer wg.Done()
			defer func() { <-semaphore }()

			r.log.Infof("Starting initial migration for %s.%s to %s", t.sourceDB, t.sourceCollection, t.collConfig.TargetCollection)

			opts := MigrateOptions{
				DLQ:                  r.dlq,
				StatsManager:         r.incrementalStatsManager,
				BackfillStatsManager: r.backfillStatsManager,
				UpsertMode:           true, // resilient mode always performs upserts on duplicates
				Throttler:            throttler,
			}

			succeeded, failed, err := migrator.migrateCollection(ctx, r.sourceDB, r.targetDB, t.collConfig, opts)
			if err != nil && migrator != nil && !errors.Is(err, context.Canceled) && ctx.Err() == nil {
				migrator.RecordFailure()
			}

			// Update overall statistics and log overall progress
			mu.Lock()
			if err != nil && criticalErr == nil {
				criticalErr = fmt.Errorf("critical error during migration of collection %s.%s: %w", t.sourceDB, t.sourceCollection, err)
			}
			totalMigratedCount += succeeded + failed
			totalFailedCount += failed
			completedCollections++
			r.log.Infof("Overall progress: %d/%d collections completed", completedCollections, totalCollections)
			mu.Unlock()
		}(task)
	}

	// Wait for all collection migrations to complete
	wg.Wait()
	if r.backfillStatsManager != nil {
		r.backfillStatsManager.Stop()
		cancelBackfillStats()
		r.backfillStatsManager.ReportStats(true)
	}

	if criticalErr != nil {
		return false, criticalErr
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}

	if migrator != nil && len(pair.Target.AfterBackfillIndexes) > 0 {
		if err := migrator.syncAfterBackfillIndexes(ctx, r.sourceDB, r.targetDB, pair); err != nil {
			r.log.Warnf("Post-backfill index sync encountered issues: %v", err)
		}
	}

	initialMigrationDuration := time.Since(initialMigrationStart)
	var failurePercentage float64
	if totalMigratedCount > 0 {
		failurePercentage = (float64(totalFailedCount) * 100.0) / float64(totalMigratedCount)
	}
	r.log.Infof("Initial migration completed in %.2f seconds. Total collections: %d, Total documents: %d (Success: %d, Failed: %d, Failure Rate: %.2f%%)",
		initialMigrationDuration.Seconds(), totalCollections, totalMigratedCount, totalMigratedCount-totalFailedCount, totalFailedCount, failurePercentage)

	// Determine if initial migration completed with failures
	status := StatusCompleted
	if totalFailedCount > 0 {
		status = StatusCompletedWithFailures
	}
	if isRealDLQ(r.dlq) {
		dlqCount := r.dlq.Count()
		// Issue warning if the sum of all failed collections does not match actual DLQ write count
		if totalFailedCount != dlqCount {
			r.log.Warnf("DLQ Metric mismatch: sum of failed counts across collections (%d) does not match DLQ written count (%d)",
				totalFailedCount, dlqCount)
		}
		if dlqCount > 0 {
			status = StatusCompletedWithFailures
		}
	}

	if !r.DryRun {
		if err := SaveInitialMigrationState(initialMigrationStatePath, status, totalFailedCount); err != nil {
			return false, fmt.Errorf("failed to save initial migration state as complete: %w", err)
		}
	}

	if status == StatusCompletedWithFailures {
		return false, fmt.Errorf("initial migration completed with %d failures and/or DLQ entries. Aborting replication", totalFailedCount)
	}
	r.log.Info("Starting incremental replication.")
	return false, nil
}

func (r *ClientLevelReplicator) handleChangeStreamHistoryLost(ctx context.Context, openError error, globalResumeTokenPath, initialMigrationStatePath string, pair config.DatabasePair, liveOnly bool, migrator *Migrator, historyRecoveryAttempted bool) error {
	if liveOnly {
		r.log.Errorf("Change stream resume token is no longer in the oplog in cdc-only mode: %v. Refusing to delete tokens and jump to the oplog tail because changes between the stale token and now would be silently skipped.", openError)
		return fmt.Errorf("change stream history lost in cdc-only mode (cannot safely skip to oplog tail): clear stale resume tokens and checkpoints, then re-run -mode=capture-resume-token followed by -mode=backfill-only before restarting -mode=cdc-only: %w", openError)
	}
	if r.DryRun {
		r.log.Errorf("Change stream resume token is no longer in the oplog in dry-run mode: %v. Refusing to delete checkpoints or resume tokens on disk.", openError)
		return fmt.Errorf("change stream history lost in dry-run mode (refusing to delete checkpoints or resume tokens on disk): %w", openError)
	}
	if historyRecoveryAttempted {
		r.log.Errorf("Change stream history was lost again after a full backfill reset: %v. Aborting to prevent infinite recovery loop.", openError)
		return fmt.Errorf("change stream history lost again after full backfill reset (oplog retention window may be shorter than backfill duration): %w", openError)
	}

	r.log.Warn("Resume token is too old and no longer in the oplog. Deleting backfill checkpoints, resume token files, and migration state before starting fresh.")

	checkpointDir := "."
	if migrator != nil {
		checkpointDir = migrator.getCheckpointDir()
	}
	sourceDBName := pair.Source.Database
	if r.sourceDB != nil && r.sourceDB.GetDatabaseName() != "" {
		sourceDBName = r.sourceDB.GetDatabaseName()
	}
	if err := DeleteAllDatabaseBackfillCheckpoints(checkpointDir, sourceDBName); err != nil {
		return fmt.Errorf("failed to delete backfill checkpoints for database %q during change stream history recovery: %w", sourceDBName, err)
	}

	// Delete all partition and global resume token files
	for p := 0; p < r.config.IncrementalStreamPartitions; p++ {
		path := GetPartitionResumeTokenPath(globalResumeTokenPath, p, r.config.IncrementalStreamPartitions)
		if err := DeleteResumeToken(path); err != nil {
			return fmt.Errorf("failed to delete partition resume token file %s during change stream history recovery: %w", path, err)
		}
	}
	if err := DeleteResumeToken(globalResumeTokenPath); err != nil {
		return fmt.Errorf("failed to delete global resume token file %s during change stream history recovery: %w", globalResumeTokenPath, err)
	}

	// Delete the initial migration state file
	if err := DeleteInitialMigrationState(initialMigrationStatePath); err != nil {
		return fmt.Errorf("failed to delete initial migration state file %s during change stream history recovery: %w", initialMigrationStatePath, err)
	}

	// Perform initial migration again (bounded to a single recovery attempt).
	r.log.Info("Starting fresh with initial migration...")
	return r.startReplication(ctx, nil, globalResumeTokenPath, nil, initialMigrationStatePath, pair, liveOnly, nil, migrator, true)
}

func isChangeStreamHistoryLostError(err error) bool {
	if err == nil {
		return false
	}
	var cmdErr mongo.CommandError
	if errors.As(err, &cmdErr) && cmdErr.Code == 286 {
		return true
	}
	errMsg := err.Error()
	return strings.Contains(errMsg, "ChangeStreamHistoryLost") ||
		strings.Contains(errMsg, "Resume of change stream was not possible")
}

// captureInitialResumeToken opens a temporary client-level change stream on sourceDB,
// extracts the initial resume token from the cursor, and unmarshals it to bson.M without writing to disk.
func captureInitialResumeToken(ctx context.Context, sourceDB *db.MongoDB, log *logger.Logger) (bson.M, error) {
	log.Info("Creating client-level change stream to capture initial resume token...")
	initialChangeStream, err := sourceDB.CreateClientLevelChangeStream(ctx, nil, nil, 0, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create initial client-level change stream: %w", err)
	}
	defer initialChangeStream.Close(ctx)

	initialResumeToken := initialChangeStream.ResumeToken()
	if len(initialResumeToken) == 0 {
		return nil, fmt.Errorf("captured empty resume token from change stream")
	}
	log.Infof("Obtained initial resume token: %v", initialResumeToken)

	var initialResumeTokenDoc bson.M
	if err := bson.Unmarshal(initialResumeToken, &initialResumeTokenDoc); err != nil {
		return nil, fmt.Errorf("failed to unmarshal initial resume token BSON: %w", err)
	}
	log.Infof("Converted initial resume token: %v", initialResumeTokenDoc)

	return initialResumeTokenDoc, nil
}

// CaptureAndSaveInitialResumeToken opens a temporary client-level change stream on sourceDB,
// extracts the initial resume token from the cursor, unmarshals it to bson.M, and saves it
// to all partition checkpoint files corresponding to globalResumeTokenPath.
// If partitions == 1, it also writes the legacy globalResumeTokenPath.
func CaptureAndSaveInitialResumeToken(ctx context.Context, sourceDB *db.MongoDB, partitions int, globalResumeTokenPath string, log *logger.Logger) (bson.M, error) {
	if partitions <= 0 {
		partitions = 1
	}

	initialResumeTokenDoc, err := captureInitialResumeToken(ctx, sourceDB, log)
	if err != nil {
		return nil, err
	}

	for i := 0; i < partitions; i++ {
		partitionPath := GetPartitionResumeTokenPath(globalResumeTokenPath, i, partitions)
		if err := SaveResumeTokenWithSource(partitionPath, initialResumeTokenDoc, ResumeTokenSourceInitialCapture); err != nil {
			return nil, fmt.Errorf("[Partition %d] failed to save initial partition resume token to %s: %w", i+1, partitionPath, err)
		}
		log.Infof("[Partition %d/%d] Saved initial partition resume token to: %s", i+1, partitions, partitionPath)
	}

	if partitions == 1 {
		if err := SaveResumeTokenWithSource(globalResumeTokenPath, initialResumeTokenDoc, ResumeTokenSourceInitialCapture); err != nil {
			return nil, fmt.Errorf("failed to save global resume token checkpoint to %s: %w", globalResumeTokenPath, err)
		}
		log.Infof("Saved global resume token checkpoint to: %s", globalResumeTokenPath)
	}

	return initialResumeTokenDoc, nil
}
