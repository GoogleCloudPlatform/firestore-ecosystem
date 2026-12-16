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
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/db"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/telemetry"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// Migrator handles the migration and replication process
type Migrator struct {
	config        *config.Config
	log           *logger.Logger
	LiveStartTime *primitive.Timestamp
	DryRun        bool
	CheckpointDir string
	// queueReports lists the dead letter queue files that the current backfill-only run wrote
	// to, with the number of documents written to each. backfillDatabasePair appends to it and
	// runBackfillOnly reads it. Database pairs are copied one at a time, so it needs no lock.
	queueReports       []backfillQueueReport
	telemetryMu        sync.Mutex
	telemetry          migratorTelemetryState
	processPairFn      func(ctx context.Context, pair config.DatabasePair, pairIndex int, mode config.Mode) error
	connectTargetDBFn  func(pair config.DatabasePair) (*db.MongoDB, error)
	createIndexAsyncFn func(targetDB *db.MongoDB, connectionString, targetCollName string, indexDef bson.M)
}

// backfillQueueReport records how many documents one database pair wrote to its dead letter
// queue file during a backfill-only run.
type backfillQueueReport struct {
	path  string
	count int64
}

// getCheckpointDir returns the configured checkpoint directory, defaulting to current directory if unset.
func (m *Migrator) getCheckpointDir() string {
	if m.CheckpointDir != "" {
		return m.CheckpointDir
	}
	return "."
}

// NewMigrator creates a new migrator
func NewMigrator(config *config.Config, log *logger.Logger) *Migrator {
	m := &Migrator{
		config: config,
		log:    log,
	}
	m.ensureTelemetryInitLocked()
	return m
}

func validateReplicationMethod(method string) error {
	switch method {
	case "", "changestream":
		return nil
	default:
		return fmt.Errorf("invalid replicationMethod %q: must be \"changestream\"", method)
	}
}

// Start starts the migration or replication process
func (m *Migrator) Start(ctx context.Context, mode config.Mode) error {
	// Validate mode: a caller can still build an arbitrary Mode from a string
	if _, err := config.ParseMode(string(mode)); err != nil {
		return err
	}
	if mode == config.ModeRetryDLQ && m.DryRun {
		return fmt.Errorf("-dry-run is not supported when -mode is '%s'", config.ModeRetryDLQ)
	}

	if m.config != nil {
		for i, pair := range m.config.DatabasePairs {
			if err := validateReplicationMethod(pair.Source.ReplicationMethod); err != nil {
				return fmt.Errorf("database pair %d: %w", i, err)
			}
		}
	}

	// cdc-only must not start while documents that the backfill could not write are still in a
	// dead letter queue: they are missing from the target, and CDC only replays later changes.
	if mode == config.ModeCDCOnly {
		if err := m.checkNoQueuedBackfillFailures(); err != nil {
			return err
		}
	}

	m.log.Infof("Starting MongoDB to MongoDB %s process", mode)

	if mode == config.ModeCaptureResumeToken {
		for i, pair := range m.config.DatabasePairs {
			m.log.Infof("Capturing resume token for database pair %d/%d (%s)", i+1, len(m.config.DatabasePairs), pair.Source.Database)
			if err := m.captureResumeToken(ctx, pair, i); err != nil {
				return fmt.Errorf("error capturing resume token for database pair %d: %w", i+1, err)
			}
		}
		m.log.Info("Resume token capture completed successfully")
		return nil
	}

	if m.DryRun {
		m.log.Info("[Dry Run] Running target compatibility check reports before starting migration")
		if err := RunCompatibilityTest(ctx, m.config, m.DryRun, m.log); err != nil {
			m.log.Warnf("Target compatibility check connection check failed: %v", err)
		}
	}

	if mode == config.ModeBackfillOnly {
		return m.runBackfillOnly(ctx)
	}

	if mode == config.ModeRetryDLQ {
		return m.runRetryDLQ(ctx)
	}

	// backfill-and-cdc and cdc-only: process all database pairs concurrently
	return m.runLiveReplication(ctx, mode)
}

func (m *Migrator) runRetryDLQ(ctx context.Context) error {
	total := len(m.config.DatabasePairs)
	var pairErrs []error
	interrupted := false
	for i, pair := range m.config.DatabasePairs {
		m.log.Infof("Processing database pair %d/%d", i+1, total)
		err := m.runDatabasePair(ctx, pair, i, config.ModeRetryDLQ)
		if err == nil {
			continue
		}
		if errors.Is(ctx.Err(), context.Canceled) || errors.Is(err, context.Canceled) {
			m.log.Info("Processing stopped due to user interrupt (Ctrl+C)")
			interrupted = true
			break
		}
		m.log.Errorf("Error processing database pair %d: %v", i+1, err)
		m.RecordFailure()
		pairErrs = append(pairErrs, fmt.Errorf("pair %d (%s): %w", i+1, pair.Source.Database, err))
	}
	if len(pairErrs) > 0 {
		return fmt.Errorf("DLQ reprocessing failed for %d of %d database pair(s): %w", len(pairErrs), total, errors.Join(pairErrs...))
	}
	if interrupted {
		return nil
	}
	m.log.Info("DLQ reprocessing completed successfully")
	return nil
}

func (m *Migrator) runLiveReplication(ctx context.Context, mode config.Mode) error {
	m.log.Infof("Starting live replication for %d database pair(s) concurrently", len(m.config.DatabasePairs))

	pairCtx, cancelPairs := context.WithCancel(ctx)
	defer cancelPairs()

	var errMu sync.Mutex
	var firstErr error
	var wg sync.WaitGroup
	for i, pair := range m.config.DatabasePairs {
		wg.Add(1)
		go func(index int, dbPair config.DatabasePair) {
			defer wg.Done()
			m.log.Infof("Starting database pair %d/%d", index+1, len(m.config.DatabasePairs))
			err := m.runDatabasePair(pairCtx, dbPair, index, mode)
			if err == nil {
				return
			}
			errMu.Lock()
			isCanceled := errors.Is(err, context.Canceled) ||
				errors.Is(ctx.Err(), context.Canceled) ||
				(firstErr != nil && errors.Is(pairCtx.Err(), context.Canceled))
			if isCanceled {
				errMu.Unlock()
				m.log.Infof("Database pair %d stopped due to context cancellation", index+1)
				return
			}
			if firstErr == nil {
				firstErr = fmt.Errorf("database pair %d (%s): %w", index+1, dbPair.Source.Database, err)
			}
			errMu.Unlock()
			m.log.Errorf("Error processing database pair %d: %v", index+1, err)
			m.RecordFailure()
			cancelPairs()
		}(i, pair)
	}

	// Wait for all database pairs to finish (driven by caller ctx cancellation, pair failure, or natural completion)
	m.log.Info("Live replication active. Press Ctrl+C to stop.")
	wg.Wait()

	if firstErr != nil {
		return firstErr
	}
	m.log.Info("Shutdown complete.")
	return nil
}

func (m *Migrator) stateFilePath(filename string) string {
	if m.CheckpointDir != "" {
		return filepath.Join(m.CheckpointDir, filename)
	}
	return filename
}

// getCheckpointPath generates a per-pair checkpoint file path
// For single database pair configs, it uses the legacy "global" naming for backward compatibility
func (m *Migrator) getCheckpointPath(prefix string, pairIndex int) string {
	if len(m.config.DatabasePairs) == 1 {
		return m.stateFilePath(fmt.Sprintf("%s-global.json", prefix))
	}
	return m.stateFilePath(fmt.Sprintf("%s-pair%d.json", prefix, pairIndex))
}

// getDLQPath generates a per-pair DLQ file path
func (m *Migrator) getDLQPath(pairIndex int) string {
	if len(m.config.DatabasePairs) == 1 {
		return m.stateFilePath("dlq-global.jsonl")
	}
	return m.stateFilePath(fmt.Sprintf("dlq-pair%d.jsonl", pairIndex))
}

// checkNoQueuedBackfillFailures returns an error if the dead letter queue of any database pair
// still holds documents that failed during the backfill, or cannot be read. cdc-only calls it
// before it connects to anything, so that those documents are retried, or knowingly skipped,
// before change replication starts.
func (m *Migrator) checkNoQueuedBackfillFailures() error {
	if m.config == nil {
		return nil
	}
	for i := range m.config.DatabasePairs {
		dlqPath := m.getDLQPath(i)
		count, err := CountQueuedBackfillFailures(dlqPath, m.log)
		if err != nil {
			return fmt.Errorf("cannot start %s: cannot read dead letter queue %s: %w. Move the file away to start without the documents in it", config.ModeCDCOnly, dlqPath, err)
		}
		if count > 0 {
			return fmt.Errorf("cannot start %s: %d document(s) failed during the backfill and are still in %s. Run -mode=%s to retry them, or move the file away to skip them", config.ModeCDCOnly, count, dlqPath, config.ModeRetryDLQ)
		}
	}
	return nil
}

// getInitialMigrationStatePath generates a per-pair initial migration state file path
func (m *Migrator) getInitialMigrationStatePath(pairIndex int) string {
	if len(m.config.DatabasePairs) == 1 {
		return m.stateFilePath("initialMigrationState-global.json")
	}
	return m.stateFilePath(fmt.Sprintf("initialMigrationState-pair%d.json", pairIndex))
}

// captureResumeToken connects to the source database, captures the current Change Stream resume token,
// writes it to all configured partition checkpoint files, sets the initial migration state to skipped,
// and returns immediately without running backfill or worker processes.
func (m *Migrator) captureResumeToken(ctx context.Context, pair config.DatabasePair, pairIndex int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.log.Infof("Connecting to source MongoDB at %s", config.SanitizeConnectionString(pair.Source.ConnectionString))
	sourceDB, err := db.NewMongoDB(pair.Source.ConnectionString, pair.Source.Database, 1, 10, 0, nil, m.log)
	if err != nil {
		return fmt.Errorf("failed to connect to source MongoDB: %w", err)
	}
	defer sourceDB.Close(ctx)
	sourceDB.SetFullDocumentMode(m.config.FullDocumentMode)

	// Pre-flight check on source change stream prerequisites
	if err := CheckSourceChangeStreamPrerequisites(ctx, sourceDB, pair.Source.Database, pair.Target.Collections, m.config.FullDocumentMode, m.log); err != nil {
		return fmt.Errorf("source change stream pre-flight check failed: %w", err)
	}

	partitions := m.config.IncrementalStreamPartitions
	if partitions <= 0 {
		partitions = 1
	}

	if m.DryRun {
		m.log.Info("[Dry Run] Testing client-level change stream creation on source MongoDB...")
		initialResumeTokenDoc, err := captureInitialResumeToken(ctx, sourceDB, m.log)
		if err != nil {
			return fmt.Errorf("[Dry Run] %w", err)
		}

		m.log.Infof("[Dry Run] Successfully verified change stream connectivity and captured resume token: %v", initialResumeTokenDoc)
		m.log.Infof("[Dry Run] Skipping file writes (would save to %d partition checkpoint files and mark initialMigrationState as %s)", partitions, StatusSkipped)
		return nil
	}

	globalResumeTokenPath := m.getCheckpointPath("resumeToken", pairIndex)
	if _, err := CaptureAndSaveInitialResumeToken(ctx, sourceDB, partitions, globalResumeTokenPath, m.log); err != nil {
		return err
	}

	initialMigrationStatePath := m.getInitialMigrationStatePath(pairIndex)
	if err := SaveInitialMigrationState(initialMigrationStatePath, StatusSkipped, 0); err != nil {
		return fmt.Errorf("failed to save initial migration state to %s: %w", initialMigrationStatePath, err)
	}
	m.log.Infof("Saved initial migration state (%s) to: %s", StatusSkipped, initialMigrationStatePath)

	return nil
}

// newPairStatsManagers creates IncrementalStatsManager unconditionally, and creates
// (without starting) BackfillStatsManager only when mode != config.ModeCDCOnly && !pair.Target.IndexOnly.
func (m *Migrator) newPairStatsManagers(
	mode config.Mode,
	pair config.DatabasePair,
	statsInterval time.Duration,
) (*IncrementalStatsManager, *BackfillStatsManager) {
	incrementalStatsManager := NewIncrementalStatsManager(m.log, statsInterval, m.config.GroupOpsByDistinctId)
	incrementalStatsManager.DryRun = m.DryRun

	var backfillStatsManager *BackfillStatsManager
	if mode != config.ModeCDCOnly && !pair.Target.IndexOnly {
		backfillStatsManager = NewBackfillStatsManager(m.log, statsInterval, incrementalStatsManager)
		backfillStatsManager.DryRun = m.DryRun
	}
	return incrementalStatsManager, backfillStatsManager
}

func (m *Migrator) runDatabasePair(ctx context.Context, pair config.DatabasePair, pairIndex int, mode config.Mode) error {
	if m.processPairFn != nil {
		return m.processPairFn(ctx, pair, pairIndex, mode)
	}
	return m.processDatabasePair(ctx, pair, pairIndex, mode)
}

// processDatabasePair processes a single database pair
func (m *Migrator) processDatabasePair(ctx context.Context, pair config.DatabasePair, pairIndex int, mode config.Mode) error {
	if err := validateReplicationMethod(pair.Source.ReplicationMethod); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if mode == config.ModeRetryDLQ {
		return m.reprocessDLQ(ctx, pair, pairIndex)
	}

	liveOnly := mode == config.ModeCDCOnly

	// Initialize shared stats tracking for this database pair
	statsInterval := time.Duration(m.config.StatsIntervalMinutes) * time.Minute
	incrementalStatsManager, backfillStatsManager := m.newPairStatsManagers(mode, pair, statsInterval)
	switch mode {
	case config.ModeBackfillOnly:
		m.registerPairStats(pairIndex, backfillStatsManager, nil)
	case config.ModeCDCOnly:
		m.registerPairStats(pairIndex, nil, incrementalStatsManager)
	case config.ModeBackfillAndCDC:
		m.registerPairStats(pairIndex, backfillStatsManager, incrementalStatsManager)
	}

	// Connect to source MongoDB (modern driver)
	m.log.Infof("Connecting to source MongoDB at %s (MinPoolSize: 128, MaxPoolSize: 256)", config.SanitizeConnectionString(pair.Source.ConnectionString))
	sourceDB, err := db.NewMongoDB(pair.Source.ConnectionString, pair.Source.Database, 128, 256, 0, incrementalStatsManager.GetSourcePoolMonitor(), m.log) // Source uses static pool size (min 128, max 256)
	if err != nil {
		return fmt.Errorf("failed to connect to source MongoDB: %w", err)
	}
	closeSource := true
	defer func() {
		if closeSource {
			closeMongoDB(m.log, "source", sourceDB)
		}
	}()
	sourceDB.SetFullDocumentMode(m.config.FullDocumentMode)
	m.log.Infof("Source MongoDB change stream FullDocument mode set to: '%s'", sourceDB.GetFullDocument())

	// Get maximum connection idle timeout for target
	maxConnIdleTimeTarget := time.Duration(m.config.TargetMaxConnIdleSeconds) * time.Second

	// Connect to target MongoDB
	m.log.Infof("Connecting to target MongoDB at %s (MinPoolSize: %d, MaxPoolSize: %d, MaxIdleTime: %v)", config.SanitizeConnectionString(pair.Target.ConnectionString), m.config.TargetMinPoolSize, m.config.TargetMaxPoolSize, maxConnIdleTimeTarget)
	targetDB, err := db.NewMongoDB(pair.Target.ConnectionString, pair.Target.Database, uint64(m.config.TargetMinPoolSize), uint64(m.config.TargetMaxPoolSize), maxConnIdleTimeTarget, incrementalStatsManager.GetTargetPoolMonitor(), m.log)
	if err != nil {
		return fmt.Errorf("failed to connect to target MongoDB: %w", err)
	}
	closeTarget := true
	defer func() {
		if closeTarget {
			closeMongoDB(m.log, "target", targetDB)
		}
	}()

	// Determine collections to process
	collections, err := m.getTargetCollectionsToProcess(ctx, sourceDB, pair.Target)
	if err != nil {
		return fmt.Errorf("failed to determine collections to process: %w", err)
	}

	// Validate source change stream prerequisites (fail-fast on missing post-images, report retention).
	// backfill-only never opens a change stream, so these requirements (for example a replica set
	// or sharded cluster source) do not apply to it.
	if mode != config.ModeBackfillOnly {
		if err := CheckSourceChangeStreamPrerequisites(ctx, sourceDB, pair.Source.Database, collections, m.config.FullDocumentMode, m.log); err != nil {
			return fmt.Errorf("source change stream pre-flight check failed for database %s: %w", pair.Source.Database, err)
		}
	}

	// Apply database target-level default UpsertMode if active
	if pair.Target.UpsertMode {
		for i := range collections {
			collections[i].UpsertMode = true
		}
	}

	// Backfill-only: copy existing data (and indexes, if configured), then return
	if mode == config.ModeBackfillOnly {
		// backfillDatabasePair owns closing sourceDB and targetDB via its defer.
		closeSource = false
		closeTarget = false
		return m.backfillDatabasePair(ctx, sourceDB, targetDB, pair, pairIndex, collections, backfillStatsManager)
	}

	// Use client-level change stream for live replication (index sync is handled during initial migration)
	if mode == config.ModeBackfillAndCDC || mode == config.ModeCDCOnly {
		if err := m.startClientLevelReplication(ctx, sourceDB, targetDB, pair.Source.Database, pair.Target.Database, collections, pair, pairIndex, liveOnly, incrementalStatsManager, backfillStatsManager); err != nil {
			// We don't need to check for context.Canceled here anymore as it's handled in the lower layers
			return fmt.Errorf("error starting client-level replication: %w", err)
		}
	}

	return nil
}

func closeMongoDB(log *logger.Logger, role string, conn *db.MongoDB) {
	if conn == nil {
		return
	}
	closeCtx, cancelClose := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelClose()
	if err := conn.Close(closeCtx); err != nil && !errors.Is(err, mongo.ErrClientDisconnected) && hasLogger(log) {
		log.Errorf("Error closing %s MongoDB connection: %v", role, err)
	}
}

func pairFailureStrings(pairErrs []error) []string {
	if len(pairErrs) == 0 {
		return nil
	}
	failures := make([]string, len(pairErrs))
	for i, err := range pairErrs {
		failures[i] = err.Error()
	}
	return failures
}

// runBackfillOnly copies existing data for every database pair, one pair at a time, and returns
// once the copy is finished. It does not start change stream replication. A document that still
// cannot be written after retries goes to the pair's dead letter queue, and the copy carries on.
// A fatal database pair error is logged, recorded, and returned after all pairs finish, while
// documents routed to the DLQ do not fail the run.
func (m *Migrator) runBackfillOnly(ctx context.Context) error {
	total := len(m.config.DatabasePairs)
	m.queueReports = nil
	var pairErrs []error
	for i, pair := range m.config.DatabasePairs {
		m.log.Infof("Processing database pair %d/%d", i+1, total)
		err := m.runDatabasePair(ctx, pair, i, config.ModeBackfillOnly)
		if err == nil {
			continue
		}
		if errors.Is(ctx.Err(), context.Canceled) || errors.Is(err, context.Canceled) {
			m.log.Info("Backfill stopped due to user interrupt (Ctrl+C)")
			if len(pairErrs) > 0 {
				m.logBackfillOutcome(total, pairFailureStrings(pairErrs))
				return fmt.Errorf("backfill failed for %d of %d database pair(s): %w", len(pairErrs), total, errors.Join(pairErrs...))
			}
			return context.Canceled
		}
		m.log.Errorf("Error processing database pair %d/%d: %v", i+1, total, err)
		m.RecordFailure()
		pairErrs = append(pairErrs, fmt.Errorf("pair %d (%s): %w", i+1, pair.Source.Database, err))
	}
	m.logBackfillOutcome(total, pairFailureStrings(pairErrs))
	if len(pairErrs) > 0 {
		return fmt.Errorf("backfill failed for %d of %d database pair(s): %w", len(pairErrs), total, errors.Join(pairErrs...))
	}
	return nil
}

// logBackfillOutcome logs the end-of-run summary of a backfill-only run: the database pairs
// that failed, and the documents this run wrote to a dead letter queue. It logs "Backfill
// completed successfully" only when there are neither.
func (m *Migrator) logBackfillOutcome(total int, failures []string) {
	if len(failures) > 0 {
		m.log.Errorf("Backfill finished with failures in %d of %d database pair(s): %s", len(failures), total, strings.Join(failures, "; "))
	}
	var queued int64
	var queueFiles []string
	for _, report := range m.queueReports {
		queued += report.count
		queueFiles = append(queueFiles, report.path)
	}
	if queued > 0 {
		m.log.Warnf("Backfill finished; %d document(s) from this run were written to the dead letter queue (%s). Run -mode=%s to retry them; %s will not start until they are gone.",
			queued, strings.Join(queueFiles, ", "), config.ModeRetryDLQ, config.ModeCDCOnly)
	}
	if len(failures) == 0 && queued == 0 {
		m.log.Info("Backfill completed successfully")
	}
}

// backfillDatabasePair runs the backfill-only pipeline for a single database pair: it syncs
// indexes (if configured), copies every collection, and closes both connections before returning.
// Like the initial backfill phase of backfill-and-cdc mode, it writes a document that still fails
// after retries to the pair's dead letter queue and carries on with the collection. Unlike that
// phase, it appends to an existing queue file instead of moving it aside, because a resumed run
// does not read again the documents that an earlier run failed on, and it never captures a change
// stream resume token. It returns an error naming the collections that did not finish.
func (m *Migrator) backfillDatabasePair(ctx context.Context, sourceDB, targetDB *db.MongoDB, pair config.DatabasePair, pairIndex int, collections []config.CollectionConfig, backfillStatsManager *BackfillStatsManager) error {
	defer func() {
		// Use a fresh context so the connections still close cleanly after ctx is cancelled (Ctrl+C).
		closeCtx, cancelClose := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancelClose()
		if err := sourceDB.Close(closeCtx); err != nil {
			m.log.Errorf("Error closing source MongoDB connection: %v", err)
		}
		if err := targetDB.Close(closeCtx); err != nil {
			m.log.Errorf("Error closing target MongoDB connection: %v", err)
		}
	}()

	// Sync indexes before data migration (if configured)
	if pair.Target.SyncAllIndexes || len(pair.Target.Indexes) > 0 {
		// Configure index build concurrency before launching any async builds
		if m.config.IndexConcurrency > 0 {
			targetDB.SetIndexConcurrency(m.config.IndexConcurrency)
		}

		if err := m.syncIndexes(ctx, sourceDB, targetDB, pair, collections); err != nil {
			// Continue with migration even if index sync has issues
			m.log.Warnf("Index sync encountered issues: %v (continuing with migration)", err)
		}

		// Index-Only mode: wait for all async index builds then return without migrating data
		if pair.Target.IndexOnly {
			m.log.Info("IndexOnly mode enabled. Waiting for all async index creation to complete...")
			targetDB.WaitForIndexCreation()
			m.logFailedIndexes(targetDB)
			m.log.Info("IndexOnly mode: all indexes synced. Skipping data migration.")
			m.markPairDone(pairIndex)
			return nil
		}

		// Wait for all async index creation to complete before starting data migration.
		// This prevents "schema change" errors from Firestore when indexes are being built
		// concurrently with data writes.
		m.log.Info("Waiting for all async index creation to complete before starting data migration...")
		targetDB.WaitForIndexCreation()
		m.logFailedIndexes(targetDB)
		m.log.Info("All indexes created. Proceeding with data migration.")
	} else if pair.Target.IndexOnly {
		m.log.Info("IndexOnly mode enabled with no indexes configured. Skipping data migration.")
		m.markPairDone(pairIndex)
		return nil
	}

	// Open the pair's dead letter queue for documents that still fail after retries. An existing
	// file is kept and appended to. A dry run writes no documents, so it opens no queue.
	var dlqWriter *DLQWriter
	var dlq DLQ
	if !m.DryRun {
		w, err := NewDLQWriter(m.getDLQPath(pairIndex), m.log)
		if err != nil {
			return err
		}
		defer w.Close()
		dlqWriter, dlq = w, w
		if backfillStatsManager != nil {
			backfillStatsManager.SetDLQ(w)
		}
	}

	if ctx.Err() == nil {
		m.setPairPhase(pairIndex, telemetry.PhaseBackfill)
	}

	// Use a semaphore to limit the number of collections copied at the same time
	concurrentCollections := m.config.ConcurrentCollections
	if concurrentCollections <= 0 {
		concurrentCollections = 4
	}
	m.log.Infof("Processing up to %d collections concurrently", concurrentCollections)
	semaphore := make(chan struct{}, concurrentCollections)

	throttlerCtx, throttlerCancel := context.WithCancel(ctx)
	defer throttlerCancel()

	// Initialize the throttler for backfill writes with burst size based on batch size
	burstSize := 2 * m.config.InitialWriteBatchSize
	throttler := NewWriteThrottler(m.config.BackfillRampUp, burstSize)
	if throttler != nil {
		throttler.StartRampUp(throttlerCtx)
		if backfillStatsManager != nil {
			backfillStatsManager.SetThrottler(throttler)
		}
	}

	var (
		wg                sync.WaitGroup
		mu                sync.Mutex // Guards failedCollections
		failedCollections []string
	)
	recordFailure := func(sourceCollection string) {
		mu.Lock()
		defer mu.Unlock()
		failedCollections = append(failedCollections, sourceCollection)
	}

	var cancelBackfillStats context.CancelFunc
	if backfillStatsManager != nil {
		var backfillStatsCtx context.Context
		backfillStatsCtx, cancelBackfillStats = context.WithCancel(ctx)
		defer func() {
			backfillStatsManager.Stop()
			cancelBackfillStats()
		}()
		backfillStatsManager.Start(backfillStatsCtx)
	}

	for _, collConfig := range collections {
		if ctx.Err() != nil {
			break
		}
		wg.Add(1)
		semaphore <- struct{}{}

		go func(collConfig config.CollectionConfig) {
			defer wg.Done()
			defer func() { <-semaphore }()

			opts := MigrateOptions{
				DLQ:                  dlq,
				StatsManager:         nil,
				BackfillStatsManager: backfillStatsManager,
				UpsertMode:           collConfig.UpsertMode,
				Throttler:            throttler,
			}
			_, failedDocs, err := m.migrateCollection(ctx, sourceDB, targetDB, collConfig, opts)
			switch {
			case ctx.Err() != nil || errors.Is(err, context.Canceled):
				// Don't report an interrupted collection as a failure
				m.log.Infof("Backfill of collection %s interrupted due to user interrupt (Ctrl+C)", collConfig.SourceCollection)
			case err != nil:
				// Continue with other collections even if one fails
				m.log.Errorf("Error migrating collection %s: %v", collConfig.SourceCollection, err)
				m.RecordFailure()
				recordFailure(collConfig.SourceCollection)
			case failedDocs > 0:
				// The collection finished: the documents that could not be written are in the queue.
				m.log.Warnf("Collection %s finished with %d document(s) written to the dead letter queue", collConfig.SourceCollection, failedDocs)
			}
		}(collConfig)
	}

	// Wait for all collections to complete
	wg.Wait()
	if backfillStatsManager != nil {
		backfillStatsManager.Stop()
		cancelBackfillStats()
		backfillStatsManager.ReportStats(true)
	}

	// Remember what this run wrote to the queue for the end-of-run summary.
	if dlqWriter != nil {
		if queued := dlqWriter.Count(); queued > 0 {
			m.queueReports = append(m.queueReports, backfillQueueReport{path: dlqWriter.FilePath(), count: queued})
		}
	}

	if err := ctx.Err(); err != nil {
		return err
	}
	if len(failedCollections) > 0 {
		sort.Strings(failedCollections)
		return fmt.Errorf("backfill failed for %d of %d collection(s) in database %s: %s", len(failedCollections), len(collections), pair.Source.Database, strings.Join(failedCollections, ", "))
	}
	if len(pair.Target.AfterBackfillIndexes) > 0 {
		if err := m.syncAfterBackfillIndexes(ctx, sourceDB, targetDB, pair); err != nil {
			m.log.Warnf("Post-backfill index sync encountered issues: %v", err)
		}
	}
	m.markPairDone(pairIndex)
	return nil
}

// startClientLevelReplication starts replication using change streams.
func (m *Migrator) startClientLevelReplication(ctx context.Context, sourceDB, targetDB *db.MongoDB, sourceDBName, targetDBName string, collections []config.CollectionConfig, pair config.DatabasePair, pairIndex int, liveOnly bool, incrementalStatsManager *IncrementalStatsManager, backfillStatsManager *BackfillStatsManager) error {
	if err := validateReplicationMethod(pair.Source.ReplicationMethod); err != nil {
		return err
	}

	m.log.Info("Starting replication using method: changestream")
	return m.startChangeStreamReplication(ctx, sourceDB, targetDB, sourceDBName, targetDBName, collections, pair, pairIndex, liveOnly, incrementalStatsManager, backfillStatsManager)
}

// startChangeStreamReplication starts replication using change streams
func (m *Migrator) startChangeStreamReplication(ctx context.Context, sourceDB, targetDB *db.MongoDB, sourceDBName, targetDBName string, collections []config.CollectionConfig, pair config.DatabasePair, pairIndex int, liveOnly bool, incrementalStatsManager *IncrementalStatsManager, backfillStatsManager *BackfillStatsManager) error {
	m.log.Info("Starting change stream-based replication for all collections")

	// Create client-level replicator
	replicator := NewClientLevelReplicator(sourceDB, targetDB, m.config, m.log)
	replicator.SetPairIndex(pairIndex)
	replicator.SetIncrementalStatsManager(incrementalStatsManager)
	replicator.SetBackfillStatsManager(backfillStatsManager)
	replicator.DryRun = m.DryRun

	// Add all collections to the replicator
	for _, collConfig := range collections {
		// Add collection to replicator
		replicator.AddCollection(sourceDBName, targetDBName, collConfig)
	}

	// Load global resume token if it exists (per-pair path)
	globalResumeTokenPath := m.getCheckpointPath("resumeToken", pairIndex)
	m.log.Infof("Using checkpoint file: %s", globalResumeTokenPath)
	globalResumeToken, err := loadResumeToken(globalResumeTokenPath, m.DryRun)
	if err != nil {
		m.log.Warnf("Error loading global resume token: %v. Will start from the beginning.", err)
		globalResumeToken = nil
	}

	// Load initial migration state
	initialMigrationStatePath := m.getInitialMigrationStatePath(pairIndex)
	m.log.Infof("Using initial migration state file: %s", initialMigrationStatePath)
	initialMigrationState, err := LoadInitialMigrationState(initialMigrationStatePath)
	if err != nil {
		return fmt.Errorf("failed to load initial migration state: %w", err)
	}

	// Strict DLQ safety checks based on initial migration state
	dlqPath := m.getDLQPath(pairIndex)
	if initialMigrationState == nil || !initialMigrationState.IsCompleted() {
		if !m.DryRun {
			if err := BackupAndClearDLQ(dlqPath, m.log); err != nil {
				return fmt.Errorf("failed to backup and clear DLQ: %w", err)
			}
		}
	} else {
		if initialMigrationState.Status == StatusCompletedWithFailures {
			return fmt.Errorf("cannot start incremental replication: initial migration completed with failures in a previous run. Please reprocess the failures using DLQ retry first")
		}
	}

	// Create DLQ writer for this database pair (no-op in dry-run)
	var dlq DLQ
	if m.DryRun {
		dlq = &NopDLQWriter{}
	} else {
		dlqWriter, err := NewDLQWriter(dlqPath, m.log)
		if err != nil {
			return fmt.Errorf("failed to create DLQ writer at %s: %w", dlqPath, err)
		}
		defer dlqWriter.Close()
		dlq = dlqWriter
	}
	replicator.SetDLQ(dlq)
	if incrementalStatsManager != nil {
		incrementalStatsManager.SetDLQ(dlq)
	}
	if backfillStatsManager != nil {
		backfillStatsManager.SetDLQ(dlq)
	}

	// Start client-level replication (which will handle index sync during initial migration)
	return replicator.StartReplication(ctx, globalResumeToken, globalResumeTokenPath, initialMigrationState, initialMigrationStatePath, pair, liveOnly, m.LiveStartTime, m)
}

// getCollectionsToProcess determines which collections to process
func (m *Migrator) getCollectionsToProcess(ctx context.Context, sourceDB *db.MongoDB, configCollections []config.CollectionConfig) ([]config.CollectionConfig, error) {
	// If collections are specified in config, use them
	if len(configCollections) > 0 {
		m.log.Infof("Using %d collections specified in config", len(configCollections))
		return configCollections, nil
	}

	// Otherwise, auto-detect all collections in the source database
	m.log.Info("No collections specified in config. Auto-detecting all collections...")
	sourceCollections, err := sourceDB.ListCollections(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to list collections: %w", err)
	}

	m.log.Infof("Found %d collections in source database: %v", len(sourceCollections), sourceCollections)

	// Create collection configs with same name for source and target
	var collections []config.CollectionConfig
	for _, collName := range sourceCollections {
		collections = append(collections, config.CollectionConfig{
			SourceCollection: collName,
			TargetCollection: collName,
		})
	}

	return collections, nil
}

// getTargetCollectionsToProcess resolves collections for target, applying
// ExcludeCollections and RenameCollections (from schemaVersion 1 configs) when
// explicit Collections were omitted.
func (m *Migrator) getTargetCollectionsToProcess(ctx context.Context, sourceDB *db.MongoDB, target config.TargetConfig) ([]config.CollectionConfig, error) {
	collections, err := m.getCollectionsToProcess(ctx, sourceDB, target.Collections)
	if err != nil {
		return nil, err
	}
	if len(target.Collections) > 0 || (len(target.ExcludeCollections) == 0 && len(target.RenameCollections) == 0) {
		return collections, nil
	}
	excluded := make(map[string]struct{}, len(target.ExcludeCollections))
	for _, ex := range target.ExcludeCollections {
		excluded[ex] = struct{}{}
	}
	filtered := make([]config.CollectionConfig, 0, len(collections))
	targetToSource := make(map[string]string, len(collections))
	for _, c := range collections {
		if _, isExcl := excluded[c.SourceCollection]; isExcl {
			continue
		}
		if renamed, ok := target.RenameCollections[c.SourceCollection]; ok && renamed != "" {
			c.TargetCollection = renamed
		}
		if prev, dup := targetToSource[c.TargetCollection]; dup && prev != c.SourceCollection {
			return nil, fmt.Errorf("collections rename collision: both %q and %q map to target collection %q", prev, c.SourceCollection, c.TargetCollection)
		}
		targetToSource[c.TargetCollection] = c.SourceCollection
		filtered = append(filtered, c)
	}
	return filtered, nil
}

// MigrateOptions defines parameters to tune the backfill behavior dynamically
type MigrateOptions struct {
	DLQ                  DLQ                      // If provided, failures are routed here and migration continues (resilient mode)
	StatsManager         *IncrementalStatsManager // If provided, statistics are updated thread-safely (backfill-and-cdc and cdc-only stats)
	BackfillStatsManager *BackfillStatsManager    // If provided, backfill statistics are recorded thread-safely
	UpsertMode           bool                     // Use upsert instead of insert (from CollectionConfig)
	Throttler            *WriteThrottler          // Write throttler for initial backfill QPS ramp-up
}

// migrateCollection performs a one-time migration of a collection with parallel batch processing
func (m *Migrator) migrateCollection(ctx context.Context, sourceDB, targetDB *db.MongoDB, collConfig config.CollectionConfig, opts MigrateOptions) (int64, int64, error) {
	// Get source and target collections
	sourceCollection := sourceDB.GetCollection(collConfig.SourceCollection)
	targetCollection := targetDB.GetCollection(collConfig.TargetCollection)

	m.log.Infof("Migrating collection: %s.%s to %s.%s", sourceDB.GetDatabaseName(), collConfig.SourceCollection, targetDB.GetDatabaseName(), collConfig.TargetCollection)

	// Get total count for progress reporting
	totalCount, err := sourceCollection.EstimatedDocumentCount(ctx)
	if err != nil {
		return 0, 0, fmt.Errorf("failed to count documents: %w", err)
	}

	m.log.Infof("Found %d documents to migrate", totalCount)

	if m.DryRun {
		m.log.Infof("[Dry Run] Skipping actual data migration for collection %s", collConfig.SourceCollection)
		// Perform sampling analysis to recommend ID partitioning strategy
		partitioner := NewCollectionPartitioner(
			sourceCollection,
			m.log,
			m.config.MaxReadPartitions,
			m.config.MinDocsPerPartition,
			m.config.SampleSize,
			m.config.IDTypeForPartition,
		)
		recType, err := partitioner.RecommendIDPartitioning(ctx)
		if err != nil {
			m.log.Warnf("[Dry Run] Failed to recommend ID partitioning for collection %s: %v", collConfig.SourceCollection, err)
		} else {
			m.log.Infof("[Dry Run] Recommended ID partitioning strategy for collection %s: %s", collConfig.SourceCollection, recType)
		}
		return 0, 0, nil
	}

	// If no documents, we're done
	if totalCount == 0 {
		m.log.Infof("No documents to migrate for collection %s", collConfig.SourceCollection)
		return 0, 0, nil
	}

	// Check if parallel reads are enabled and collection is large enough
	if m.config.ParallelReadsEnabled && totalCount >= int64(m.config.MinDocsForParallelReads) {
		m.log.Infof("Using parallel reads for large collection: %s (%d documents)", collConfig.SourceCollection, totalCount)
		return m.migrateCollectionParallel(ctx, sourceDB, targetDB, collConfig, totalCount, opts)
	}

	return m.migrateCollectionSequentialWithCollections(ctx, sourceDB.GetDatabaseName(), collConfig.SourceCollection, sourceCollection, targetCollection, m.getCheckpointDir(), totalCount, opts)
}

func (m *Migrator) migrateCollectionSequentialWithCollections(
	ctx context.Context,
	dbName, sourceCollName string,
	sourceCollection, targetCollection *mongo.Collection,
	checkpointDir string,
	totalCount int64,
	opts MigrateOptions,
) (int64, int64, error) {
	// Set up batch processing using configuration parameters
	readBatchSize := m.config.InitialReadBatchSize
	writeBatchSize := max(1, m.config.InitialWriteBatchSize)

	m.log.Infof("Using read batch size: %d, write batch size: %d", readBatchSize, writeBatchSize)

	// In sequential backfill mode, the collection is treated as a single partition (0 of 1)
	const partitionIndex = 0
	const totalSplits = 1

	// Evaluate backfill resumption plan for sequential migration (partition count: 1)
	plan, err := DetermineBackfillResumptionPlan(checkpointDir, dbName, sourceCollName, totalSplits)

	var resumeFilter bson.D
	var previouslyMigratedDocs int64

	// Initialize default fresh checkpoint state
	checkpoint := &PartitionCheckpoint{
		Database:                dbName,
		Collection:              sourceCollName,
		PartitionIndex:          partitionIndex,
		TotalSplits:             totalSplits,
		ApproximateDocsMigrated: 0,
		TypeProgress:            make(map[BSONType]*TypeRangeBoundary),
		UpdatedAt:               time.Now().UTC(),
	}

	if err != nil {
		m.log.Warnf("[%s.%s] Error determining backfill resumption plan: %v. Starting fresh.", dbName, sourceCollName, err)
		plan = &BackfillResumptionPlan{Mode: ResumptionModeFresh}
	}

	if plan.IsCompleted() {
		docs := plan.TotalDocsMigrated()
		m.log.Infof("[%s.%s] Sequential initial backfill already completed in previous run (~%d documents). Skipping.",
			dbName, sourceCollName, docs)
		return docs, 0, nil
	}

	if opts.BackfillStatsManager != nil {
		opts.BackfillStatsManager.AddTargetCount(totalCount)
	}

	switch plan.Mode {
	case ResumptionModeDirect:
		checkpointPath := GetPartitionCheckpointPath(checkpointDir, dbName, sourceCollName, partitionIndex, totalSplits)
		loadedCP, loadErr := LoadPartitionCheckpoint(checkpointPath)
		if loadErr != nil || loadedCP == nil {
			m.log.Warnf("[%s.%s] Failed to reload checkpoint from %s: %v. Falling back to fresh start.", dbName, sourceCollName, checkpointPath, loadErr)
			plan.Mode = ResumptionModeFresh
		} else {
			checkpoint = loadedCP
			resumeFilter = plan.PartitionFilters[partitionIndex]
			previouslyMigratedDocs = plan.TotalDocsMigrated()
			m.log.Infof("[%s.%s] Resuming sequential initial backfill from checkpoint: ~%d docs previously migrated (filter: %+v)",
				dbName, sourceCollName, previouslyMigratedDocs, resumeFilter)
		}

	case ResumptionModeResampleWithGlobalMin:
		previouslyMigratedDocs = plan.TotalDocsMigrated()
		checkpoint.ApproximateDocsMigrated = previouslyMigratedDocs
		for bType, minID := range plan.GlobalMinSafeIDs {
			checkpoint.TypeProgress[bType] = &TypeRangeBoundary{
				BSONType:    bType,
				SavedLastID: minID,
			}
		}
		filter, filterErr := BuildPartitionFilterFromCheckpoint(checkpoint)
		if filterErr != nil {
			m.log.Warnf("[%s.%s] Failed to build filter from global min checkpoint: %v. Falling back to fresh start.", dbName, sourceCollName, filterErr)
			plan.Mode = ResumptionModeFresh
			checkpoint.ApproximateDocsMigrated = 0
			checkpoint.TypeProgress = make(map[BSONType]*TypeRangeBoundary)
			previouslyMigratedDocs = 0
		} else {
			resumeFilter = filter
			m.log.Infof("[%s.%s] Resuming sequential initial backfill with global min safe IDs across historical partitions: ~%d docs previously migrated (filter: %+v)",
				dbName, sourceCollName, previouslyMigratedDocs, resumeFilter)
		}
	}

	if plan.Mode != ResumptionModeDirect {
		// Clean up any stale or corrupted checkpoint files from disk for non-direct runs
		if err := DeletePartitionCheckpoints(checkpointDir, dbName, sourceCollName); err != nil {
			m.log.Warnf("[%s.%s] Failed to delete stale/corrupted checkpoint files: %v",
				dbName, sourceCollName, err)
		}
	}

	if plan.Mode == ResumptionModeFresh {
		types, discErr := DiscoverPresentBSONTypes(ctx, sourceCollection)
		if discErr != nil {
			m.log.Warnf("[%s.%s] Failed to discover BSON types for initial backfill: %v", dbName, sourceCollName, discErr)
		} else {
			for _, t := range types {
				checkpoint.TypeProgress[t] = &TypeRangeBoundary{BSONType: t}
			}
		}
		m.log.Infof("[%s.%s] Starting fresh sequential initial backfill (discovered types: %v)", dbName, sourceCollName, types)
	}

	checkpointPath := GetPartitionCheckpointPath(checkpointDir, dbName, sourceCollName, partitionIndex, totalSplits)
	checkpointInterval := time.Duration(m.config.CheckpointIntervalMinutes) * time.Minute
	saveThreshold := m.config.SaveThreshold

	tracker := NewBackfillPartitionTracker(m.log, checkpoint, checkpointPath, checkpointInterval, saveThreshold)
	tracker.Start(ctx)
	defer tracker.Close()

	// Create retry manager for batch processing.
	// [Safety Fix 8: Invalid ID Conversion] Firestore target APIs only support string, int64, or ObjectId document keys;
	// arrays or nested subdocuments trigger terminal errors. Enabling ConvertInvalidIds
	// transforms invalid types to strings to avoid write failures.
	retryManager := NewRetryManagerFromConfig(m.config, m.log)

	// [Safety Fix 1: MongoDB Cursor Timeout] SetNoCursorTimeout(true) is used to prevent the MongoDB read cursor from timing out (default 10 minutes)
	// when upstream readers are throttled or paused by write rate-limiting/backpressure downstream.
	findFilter := bson.D{}
	if resumeFilter != nil {
		findFilter = resumeFilter
	}
	// [Backfill Resumption Safety] Sort by _id ascending to guarantee monotonic traversal order.
	// The resumption filter uses $gte on the last checkpointed _id, so correct ordering is required
	// to ensure no documents are skipped or duplicated upon resume.
	cursor, err := sourceCollection.Find(ctx, findFilter, options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}).SetBatchSize(int32(readBatchSize)).SetNoCursorTimeout(true))
	if err != nil {
		return 0, 0, fmt.Errorf("failed to create cursor: %w", err)
	}
	// [Safety Fix 5: Memory Leak on Server] Ensure cursor is closed upon termination to prevent active server-side cursor leaks
	// and connection starvation on the source MongoDB replica set.
	defer func() {
		closeCtx, cancelClose := context.WithTimeout(context.Background(), backfillCursorCloseTimeout)
		defer cancelClose()
		_ = cursor.Close(closeCtx)
	}()

	// Set up parallel batch processing
	var wg sync.WaitGroup
	channelBufferSize := m.config.InitialChannelBufferSize
	batchChan := make(chan BackfillBatchItem, channelBufferSize) // Buffer for batches
	errorChan := make(chan error, 1)                             // Channel for errors
	doneChan := make(chan struct{})                              // Channel to signal completion

	workCtx, cancelWork := context.WithCancel(ctx)
	defer cancelWork()

	// Track progress
	var successCount int64
	var failedCount int64
	var migratedCount int64
	var lastLoggedPercentage int = -1 // Start at -1 to ensure 0% is logged
	var mu sync.Mutex                 // Mutex for thread-safe updates to successCount, failedCount, migratedCount, and lastLoggedPercentage

	// proactiveSkipEnabled is an optimization flag dynamically enabled when an entire batch fails
	// with duplicate key errors (code 11000), typically when traversing through already-migrated documents
	// during backfill resumption. When true, workers proactively query the target collection for existing
	// document IDs (_id: {$in: ids}) and skip them before attempting bulk inserts, avoiding heavy retry overhead.
	proactiveSkipEnabled := &atomic.Bool{}

	// Start worker pool for parallel batch processing
	workerCount := max(1, m.config.InitialMigrationWorkers)
	m.log.Infof("Starting %d workers for parallel document batch processing", workerCount)

	for i := 0; i < workerCount; i++ {
		if i > 0 && m.config.BackfillRampUp.Enabled && m.config.BackfillRampUp.UseStaggeredWorkers && m.config.BackfillRampUp.WorkerDelayMs > 0 {
			m.log.Infof("Staggering worker startup: delaying worker %d startup by %dms...", i, m.config.BackfillRampUp.WorkerDelayMs)
			select {
			case <-ctx.Done():
				cancelWork()
				close(batchChan)
				wg.Wait()
				return 0, 0, ctx.Err()
			case <-time.After(time.Duration(m.config.BackfillRampUp.WorkerDelayMs) * time.Millisecond):
			}
		}
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()

			for item := range batchChan {
				if workCtx.Err() != nil {
					if opts.BackfillStatsManager != nil {
						opts.BackfillStatsManager.RecordDiscarded(int64(len(item.batch)))
					}
					continue
				}
				if opts.BackfillStatsManager != nil {
					opts.BackfillStatsManager.RecordWorkerReceived(int64(len(item.batch)))
				}
				succeeded, failed, err := m.writeBatch(workCtx, targetCollection, item.batch, dbName, sourceCollName, opts, retryManager, workerID, proactiveSkipEnabled)
				if err != nil {
					select {
					case errorChan <- fmt.Errorf("worker %d failed to process batch: %w", workerID, err):
					default:
					}
					cancelWork()
					continue
				}

				if workCtx.Err() == nil {
					tracker.AckBatch(item.seq, succeeded)
				}

				// Update progress
				mu.Lock()
				successCount += succeeded
				failedCount += failed
				migratedCount += int64(len(item.batch))
				currentSuccess := successCount
				currentFailed := failedCount

				cumulativeCount := previouslyMigratedDocs + successCount + failedCount
				if totalCount > 0 && cumulativeCount > totalCount {
					cumulativeCount = totalCount
				}
				currentPercentage := 0
				if totalCount > 0 {
					currentPercentage = int(float64(cumulativeCount) / float64(totalCount) * 10)
				}

				// Only log when crossing a 10% threshold at the collection level
				// and update lastLoggedPercentage atomically to prevent multiple logs
				shouldLog := false
				if currentPercentage > lastLoggedPercentage {
					lastLoggedPercentage = currentPercentage
					shouldLog = true
				}
				mu.Unlock()

				// Log outside the mutex lock to reduce lock contention
				if shouldLog {
					if currentFailed > 0 {
						m.log.Infof("Collection %s progress: ~%d/%d documents (%.0f%%) [This run: %d successful, %d failed]",
							sourceCollName, cumulativeCount, totalCount, float64(currentPercentage)*10, currentSuccess, currentFailed)
					} else {
						m.log.Infof("Collection %s progress: ~%d/%d documents (%.0f%%)",
							sourceCollName, cumulativeCount, totalCount, float64(currentPercentage)*10)
					}
				}
			}
		}(i)
	}

	// Start a goroutine to close channels when all batches are processed
	go func() {
		wg.Wait()
		close(doneChan)
	}()

	drainWorkers := func(unsent int) {
		<-doneChan
		discarded := int64(unsent)
		for rem := range batchChan {
			discarded += int64(len(rem.batch))
		}
		if discarded > 0 && opts.BackfillStatsManager != nil {
			opts.BackfillStatsManager.RecordDiscarded(discarded)
		}
	}

	// unwrapContextErr returns bare ctx.Err() when err wraps parent context cancellation.
	unwrapContextErr := func(err error) error {
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			return ctx.Err()
		}
		return err
	}

	snapshotCounts := func() (int64, int64, int64) {
		mu.Lock()
		defer mu.Unlock()
		return successCount, failedCount, migratedCount
	}

	// Process documents and create batches
	var batch []interface{}
	var batchCount int

	for {
		// Check for errors from workers
		select {
		case err := <-errorChan:
			cancelWork()
			close(batchChan)
			drainWorkers(len(batch))
			s, f, _ := snapshotCounts()
			return s, f, unwrapContextErr(err)
		default:
			// No errors, continue processing
		}

		// Get next document
		readStart := time.Now()
		hasNext := cursor.Next(workCtx)
		if !hasNext {
			break
		}

		// Decode document
		var doc bson.D
		if err := cursor.Decode(&doc); err != nil {
			cancelWork()
			close(batchChan)
			drainWorkers(len(batch))
			s, f, _ := snapshotCounts()
			return s, f, fmt.Errorf("failed to decode document: %w", err)
		}
		readDuration := time.Since(readStart)

		if opts.BackfillStatsManager != nil {
			opts.BackfillStatsManager.RecordRead(readDuration, len(cursor.Current))
		}

		// Add to batch
		batch = append(batch, doc)
		batchCount++

		// Send batch if it reaches the write batch size
		if batchCount >= writeBatchSize {
			seq := tracker.RegisterBatch(batch)
			item := BackfillBatchItem{batch: batch, seq: seq}
			sendStart := time.Now()
			select {
			case batchChan <- item:
				if opts.BackfillStatsManager != nil {
					opts.BackfillStatsManager.RecordIngestQueueStall(time.Since(sendStart))
				}
				// Batch sent to worker
			case err := <-errorChan:
				cancelWork()
				close(batchChan)
				drainWorkers(len(batch))
				s, f, _ := snapshotCounts()
				return s, f, unwrapContextErr(err)
			case <-ctx.Done():
				cancelWork()
				close(batchChan)
				drainWorkers(len(batch))
				m.log.Info("Batch processing interrupted due to context cancellation")
				s, f, _ := snapshotCounts()
				return s, f, ctx.Err()
			}

			// Reset batch
			batch = nil
			batchCount = 0

			// Add a small delay between batches to reduce contention
			select {
			case <-workCtx.Done():
			case <-time.After(5 * time.Millisecond):
			}
		}
	}

	// Check for cursor errors
	if err := cursor.Err(); err != nil {
		var priorWorkerErr error
		select {
		case priorWorkerErr = <-errorChan:
		default:
		}
		cancelWork()
		close(batchChan)
		drainWorkers(len(batch))
		s, f, _ := snapshotCounts()
		if priorWorkerErr != nil {
			return s, f, unwrapContextErr(priorWorkerErr)
		}
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			return s, f, ctx.Err()
		}
		return s, f, fmt.Errorf("cursor error: %w", err)
	}

	// Process any remaining documents
	if len(batch) > 0 {
		seq := tracker.RegisterBatch(batch)
		item := BackfillBatchItem{batch: batch, seq: seq}
		sendStart := time.Now()
		select {
		case batchChan <- item:
			if opts.BackfillStatsManager != nil {
				opts.BackfillStatsManager.RecordIngestQueueStall(time.Since(sendStart))
			}
			// Final batch sent to worker
		case err := <-errorChan:
			cancelWork()
			close(batchChan)
			drainWorkers(len(batch))
			s, f, _ := snapshotCounts()
			return s, f, unwrapContextErr(err)
		case <-ctx.Done():
			cancelWork()
			close(batchChan)
			drainWorkers(len(batch))
			m.log.Info("Final batch processing interrupted due to context cancellation")
			s, f, _ := snapshotCounts()
			return s, f, ctx.Err()
		}
	}

	// Close batch channel to signal workers to exit
	close(batchChan)
	drainWorkers(0)

	s, f, mCount := snapshotCounts()

	select {
	case err := <-errorChan:
		return s, f, unwrapContextErr(err)
	default:
	}

	if ctx.Err() != nil {
		m.log.Info("Migration interrupted due to context cancellation")
		return s, f, ctx.Err()
	}

	if f > 0 {
		m.log.Warnf("Migration for %s completed with %d failures! Successful: %d, Failed: %d, Total: %d (check DLQ for failed documents)",
			sourceCollName, f, s, f, mCount)
	} else {
		m.log.Infof("Migration for %s completed successfully! Total documents: %d",
			sourceCollName, mCount)
	}

	// Mark backfill checkpoint as completed and retain it on disk so subsequent resumption runs know this collection finished.
	// If failedCount > 0, the failed documents will be found in the DLQ, and they should be handled explicitly and separately by users.
	tracker.MarkCompleted()
	return s, f, nil
}

// processBatch processes a batch of documents
func processBatch(ctx context.Context, collection *mongo.Collection, batch []interface{}, useUpsert bool, dbName, collName string, transformer *FieldTransformer) error {
	if len(batch) == 0 {
		return nil
	}

	transformedBatch, transErr := transformer.TransformBatch(batch, dbName, collName)
	if transErr != nil {
		return fmt.Errorf("failed to transform field names: %w", transErr)
	}
	batch = transformedBatch

	// If upsert mode is enabled, use upsert operations directly
	if useUpsert {
		models, err := buildUpsertWriteModels(batch)
		if err != nil {
			return err
		}
		_, err = collection.BulkWrite(ctx, models, options.BulkWrite().SetOrdered(false))
		return err
	}

	// Try to insert the batch
	_, err := collection.InsertMany(ctx, batch, options.InsertMany().SetOrdered(false))
	if err == nil {
		return nil
	}

	// If there's an error, check if it's a bulk write error with duplicate key errors
	var bulkWriteErr mongo.BulkWriteException
	if errors.As(err, &bulkWriteErr) {
		if len(bulkWriteErr.WriteErrors) == 0 || isAllDuplicateKeyWriteErrors(bulkWriteErr) {
			// Use upsert for the failed documents
			var models []mongo.WriteModel
			failedIndices := make(map[int]bool)

			// Mark the failed indices
			for _, writeErr := range bulkWriteErr.WriteErrors {
				if writeErr.Index >= 0 {
					failedIndices[writeErr.Index] = true
				}
			}

			// Create upsert models for the failed documents
			for i, doc := range batch {
				if failedIndices[i] {
					id, hasID := lookupDocID(doc)
					if !hasID {
						return fmt.Errorf("document at index %d is missing _id in duplicate-key upsert fallback", i)
					}
					model := mongo.NewReplaceOneModel().
						SetFilter(bson.D{{Key: "_id", Value: id}}).
						SetReplacement(doc).
						SetUpsert(true)
					models = append(models, model)
				}
			}

			// Execute the bulk write with the upsert models
			if len(models) > 0 {
				_, err := collection.BulkWrite(ctx, models, options.BulkWrite().SetOrdered(false))
				return err
			}

			// If no models were created, return nil
			return nil
		}
	}

	// For other errors, return the original error
	return err
}

// buildUpsertWriteModels constructs a 1:1 slice of ReplaceOne upsert models for batch,
// returning an error if any document omits _id so BulkWrite error indices never shift.
func buildUpsertWriteModels(batch []interface{}) ([]mongo.WriteModel, error) {
	models := make([]mongo.WriteModel, 0, len(batch))
	for idx, doc := range batch {
		id, hasID := lookupDocID(doc)
		if !hasID {
			return nil, fmt.Errorf("document at index %d is missing _id in upsert mode", idx)
		}
		model := mongo.NewReplaceOneModel().
			SetFilter(bson.D{{Key: "_id", Value: id}}).
			SetReplacement(doc).
			SetUpsert(true)
		models = append(models, model)
	}
	return models, nil
}

// Note: The startLiveReplication function has been replaced by the client-level
// change stream approach in the startClientLevelReplication function.

// syncIndexes synchronizes indexes from source to target collections.
// When pair.Target.SyncAllIndexes is true, it syncs ALL indexes (except _id_) for every
// collection in the collections list. Otherwise it uses the explicit pair.Target.Indexes config.
func (m *Migrator) syncIndexes(ctx context.Context, sourceDB, targetDB *db.MongoDB, pair config.DatabasePair, collections []config.CollectionConfig) error {
	if m.DryRun {
		m.log.Info("[Dry Run] Skipping index synchronization")
		return nil
	}

	m.log.Info("Starting async index synchronization (fire-and-forget)...")

	var indexCount int

	if pair.Target.SyncAllIndexes {
		// Auto-sync all indexes for every migrated collection
		m.log.Info("SyncAllIndexes enabled: syncing all indexes (excluding _id_) for all collections")

		for _, collConfig := range collections {
			// Get all indexes from source collection
			sourceIndexes, err := sourceDB.ListIndexes(ctx, collConfig.SourceCollection)
			if err != nil {
				m.log.Warnf("Failed to list indexes for %s: %v (continuing anyway)", collConfig.SourceCollection, err)
				continue
			}

			targetCollName := collConfig.TargetCollection

			// List existing indexes on the target to skip already-created ones
			existingIndexNames := make(map[string]bool)
			targetIndexes, err := targetDB.ListIndexes(ctx, targetCollName)
			if err != nil {
				m.log.Debugf("Could not list target indexes for %s: %v (will attempt all)", targetCollName, err)
			} else {
				for _, idx := range targetIndexes {
					if name, ok := idx["name"].(string); ok {
						existingIndexNames[name] = true
					}
				}
			}

			for _, indexDef := range sourceIndexes {
				indexName, ok := indexDef["name"].(string)
				if !ok {
					m.log.Warnf("Index definition missing name field: %v", indexDef)
					continue
				}

				// Skip _id_ index (MongoDB creates this automatically)
				if indexName == "_id_" {
					continue
				}

				// Skip if index already exists on target
				if existingIndexNames[indexName] {
					m.log.Infof("Index '%s' already exists on target collection '%s', skipping", indexName, targetCollName)
					continue
				}

				// Fire-and-forget: launch async index creation with a dedicated client
				m.log.Infof("Launching async index creation: '%s' on target collection '%s'", indexName, targetCollName)
				m.launchIndexCreationAsync(targetDB, pair.Target.ConnectionString, targetCollName, indexDef)
				indexCount++
			}
		}
	}

	// Also process explicit index configs if provided
	indexCount += m.syncExplicitIndexConfigs(ctx, sourceDB, targetDB, pair, pair.Target.Indexes)

	m.log.Infof("Launched %d async index creation tasks. Proceeding with data migration.", indexCount)
	return nil
}

func (m *Migrator) launchIndexCreationAsync(targetDB *db.MongoDB, connectionString, targetCollName string, indexDef bson.M) {
	if m.createIndexAsyncFn != nil {
		m.createIndexAsyncFn(targetDB, connectionString, targetCollName, indexDef)
		return
	}
	targetDB.CreateIndexFromDefinitionAsync(connectionString, targetCollName, indexDef)
}

func (m *Migrator) syncExplicitIndexConfigs(ctx context.Context, sourceDB, targetDB *db.MongoDB, pair config.DatabasePair, indexConfigs []config.IndexSyncConfig) int {
	var indexCount int
	for _, indexConfig := range indexConfigs {
		// Get all indexes from source collection
		sourceIndexes, err := sourceDB.ListIndexes(ctx, indexConfig.SourceCollection)
		if err != nil {
			m.log.Warnf("Failed to list indexes for %s: %v (continuing anyway)", indexConfig.SourceCollection, err)
			continue
		}

		// Get target collection name
		targetCollName := m.getTargetCollectionName(indexConfig.SourceCollection, pair)

		// List existing indexes on the target to skip already-created ones
		existingIndexNames := make(map[string]bool)
		targetIndexes, err := targetDB.ListIndexes(ctx, targetCollName)
		if err != nil {
			m.log.Debugf("Could not list target indexes for %s: %v (will attempt all)", targetCollName, err)
		} else {
			for _, idx := range targetIndexes {
				if name, ok := idx["name"].(string); ok {
					existingIndexNames[name] = true
				}
			}
		}

		// Filter to only requested indexes
		for _, indexDef := range sourceIndexes {
			indexName, ok := indexDef["name"].(string)
			if !ok {
				m.log.Warnf("Index definition missing name field: %v", indexDef)
				continue
			}

			// Skip _id_ index (MongoDB creates this automatically)
			if indexName == "_id_" {
				continue
			}

			// Check if this index is in the requested list
			found := false
			for _, requestedName := range indexConfig.IndexNames {
				if indexName == requestedName {
					found = true
					break
				}
			}

			if !found {
				continue
			}

			// Skip if index already exists on target
			if existingIndexNames[indexName] {
				m.log.Infof("Index '%s' already exists on target collection '%s', skipping", indexName, targetCollName)
				continue
			}

			// Fire-and-forget: launch async index creation with a dedicated client
			m.log.Infof("Launching async index creation: '%s' on target collection '%s'", indexName, targetCollName)
			m.launchIndexCreationAsync(targetDB, pair.Target.ConnectionString, targetCollName, indexDef)
			indexCount++
		}
	}
	return indexCount
}

// syncAfterBackfillIndexes builds indexes marked buildTiming: afterBackfill once
// collection backfill has completed and waits for their creation to finish.
func (m *Migrator) syncAfterBackfillIndexes(ctx context.Context, sourceDB, targetDB *db.MongoDB, pair config.DatabasePair) error {
	if len(pair.Target.AfterBackfillIndexes) == 0 {
		return nil
	}
	if m.DryRun {
		m.log.Info("[Dry Run] Skipping post-backfill index synchronization")
		return nil
	}
	if m.config != nil && m.config.IndexConcurrency > 0 {
		targetDB.SetIndexConcurrency(m.config.IndexConcurrency)
	}
	m.log.Info("Syncing post-backfill indexes (buildTiming: afterBackfill)...")
	indexCount := m.syncExplicitIndexConfigs(ctx, sourceDB, targetDB, pair, pair.Target.AfterBackfillIndexes)
	m.log.Infof("Launched %d post-backfill async index creation task(s). Waiting for completion...", indexCount)
	targetDB.WaitForIndexCreation()
	m.logFailedIndexes(targetDB)
	m.log.Info("Post-backfill index creation complete.")
	return nil
}

// getTargetCollectionName gets the target collection name for a source collection
func (m *Migrator) getTargetCollectionName(sourceCollName string, pair config.DatabasePair) string {
	// Search through collections configuration for explicit mapping
	for _, coll := range pair.Target.Collections {
		if coll.SourceCollection == sourceCollName {
			return coll.TargetCollection
		}
	}
	if renamed, ok := pair.Target.RenameCollections[sourceCollName]; ok && renamed != "" {
		return renamed
	}

	// If not found in explicit config, assume same name as source
	if hasLogger(m.log) {
		m.log.Debugf("No explicit mapping for %s, using same collection name on target", sourceCollName)
	}
	return sourceCollName
}

// logFailedIndexes checks for and logs any indexes that failed to be created.
func (m *Migrator) logFailedIndexes(targetDB *db.MongoDB) {
	failed := targetDB.GetFailedIndexes()
	if len(failed) == 0 {
		return
	}
	m.log.Warnf("=== %d INDEX(ES) FAILED TO CREATE ===", len(failed))
	for i, f := range failed {
		m.log.Warnf("  [%d] Collection: %s, Index: %s, Error: %v", i+1, f.Collection, f.IndexName, f.Error)
	}
}

// writeBatch processes and writes a batch of documents.
// - If opts.DLQ is provided, it uses resilient writes (upsert fallback + DLQ routing) and returns counts.
// - If opts.DLQ is nil, it uses fail-fast writes (standard InsertMany + RetryManager) and aborts on errors.
func (m *Migrator) writeBatch(ctx context.Context, targetCol *mongo.Collection, batch []interface{}, sourceDB, sourceCollection string, opts MigrateOptions, retryManager *RetryManager, workerID int, proactiveSkipEnabled *atomic.Bool) (int64, int64, error) {
	// Unsupported _id values are converted before the write in every mode, by the rule the CDC
	// workers also use, so a document has the same _id on the target in the backfill and in CDC.
	convertInvalidIds := m.config.RetryConfig.ConvertInvalidIds
	transformer := NewFieldTransformer(m.config.DropEmptyFieldNames, m.config.ConvertLongFieldNamesInNestedDocs, convertInvalidIds, m.log)
	writeStart := time.Now()

	if opts.DLQ == nil {
		return m.writeBatchFailFast(ctx, targetCol, batch, sourceDB, sourceCollection, opts, retryManager, workerID, transformer, writeStart)
	}

	originalBatch := make([]interface{}, len(batch))
	copy(originalBatch, batch)

	// Resilient Mode: Use DLQ Fallback (exactly identical to client_stream.go)
	transformedBatch, err := transformer.TransformBatch(batch, sourceDB, sourceCollection)
	if err != nil {
		return m.handleBatchTransformFailure(batch, sourceDB, sourceCollection, opts, workerID, writeStart, err)
	}
	batch = transformedBatch

	batch, originalBatch, proactiveSkipped, done := m.proactivelyFilterExistingDocs(ctx, targetCol, batch, originalBatch, sourceDB, sourceCollection, opts, workerID, proactiveSkipEnabled)
	if done {
		return 0, 0, nil
	}

	// [Safety Fix 2: Connection Pool Starvation] Wait on Rate Limiting BEFORE checking out connections/sessions from target database pool.
	// This prevents worker threads from holding onto checked-out sessions in an idle state while blocked by rate limits,
	// which would starve other threads/replicators of available pool connections.
	if opts.Throttler != nil {
		if err := opts.Throttler.Wait(ctx, len(batch)); err != nil {
			if opts.BackfillStatsManager != nil {
				opts.BackfillStatsManager.RecordDiscarded(int64(len(batch)) + proactiveSkipped)
			}
			return 0, 0, err
		}
	}

	// [Safety Fix 3: Context Timeout Shrinkage] Construct the query-level timeout context AFTER returning from the throttler wait block.
	// Constructing it beforehand would cause the rate-limit wait delay to count against the execution timeout
	// (timeout shrinkage), leading to premature write context cancellation failures.
	bulkCtx, cancelBulk := context.WithTimeout(ctx, 90*time.Second)
	bulkStart := time.Now()
	_, insertErr := targetCol.InsertMany(bulkCtx, batch, options.InsertMany().SetOrdered(false))
	bulkDuration := time.Since(bulkStart)
	cancelBulk()

	if opts.Throttler != nil {
		opts.Throttler.ReportResult(bulkDuration, isSystemError(insertErr))
	}

	if insertErr == nil {
		appliedCount := int64(len(batch))
		if opts.BackfillStatsManager != nil {
			opts.BackfillStatsManager.RecordBulkWrite(bulkDuration)
			opts.BackfillStatsManager.RecordWriteResult(appliedCount, 0, proactiveSkipped, 0, workerID)
		}
		return appliedCount, 0, nil
	}

	if opts.BackfillStatsManager != nil {
		opts.BackfillStatsManager.RecordBulkWrite(bulkDuration)
	}

	// Only handle as an attributable bulk failure when there is no batch-wide WriteConcernError
	// and every WriteError uniquely maps to a valid batch index; otherwise fall back to non-bulk retry/split.
	if bulkWriteException, ok := attributableBulkWriteException(insertErr, len(batch)); ok {
		return m.handleResilientBulkFailure(ctx, targetCol, batch, originalBatch, bulkWriteException, sourceDB, sourceCollection, opts, retryManager, workerID, proactiveSkipped, proactiveSkipEnabled)
	}

	return m.handleResilientNonBulkFailure(ctx, targetCol, batch, originalBatch, insertErr, sourceDB, sourceCollection, opts, retryManager, workerID, proactiveSkipped, proactiveSkipEnabled)
}

func cancelOrCanceledErr(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return context.Canceled
}

func recordResilientAbortStats(opts MigrateOptions, batchLen int, batchFailed, proactiveSkipped, inBatchDuplicates, dlqCount int64, workerID int) {
	if opts.BackfillStatsManager == nil {
		return
	}
	opts.BackfillStatsManager.RecordWriteResult(0, batchFailed, proactiveSkipped+inBatchDuplicates, dlqCount, workerID)
	opts.BackfillStatsManager.RecordDiscarded(max(int64(0), int64(batchLen)-batchFailed-inBatchDuplicates))
}

func (m *Migrator) writeBatchFailFast(ctx context.Context, targetCol *mongo.Collection, batch []interface{}, sourceDB, sourceCollection string, opts MigrateOptions, retryManager *RetryManager, workerID int, transformer *FieldTransformer, writeStart time.Time) (int64, int64, error) {
	// Fail-Fast Mode (when opts.DLQ is nil). backfill-only and backfill-and-cdc both pass a
	// queue, so only a caller that passes none reaches this path.
	if opts.Throttler != nil {
		if err := opts.Throttler.Wait(ctx, len(batch)); err != nil {
			if opts.BackfillStatsManager != nil {
				opts.BackfillStatsManager.RecordDiscarded(int64(len(batch)))
			}
			return 0, 0, err
		}
	}
	err := retryManager.RetryWithSplit(ctx, batch, sourceCollection, func(b []interface{}) error {
		bulkCtx, cancelBulk := context.WithTimeout(ctx, 90*time.Second)
		defer cancelBulk()
		return processBatch(bulkCtx, targetCol, b, opts.UpsertMode, sourceDB, sourceCollection, transformer)
	})
	writeDuration := time.Since(writeStart)
	if opts.Throttler != nil {
		opts.Throttler.ReportResult(writeDuration, isSystemError(err))
	}
	if err != nil {
		if opts.BackfillStatsManager != nil {
			opts.BackfillStatsManager.RecordBulkWrite(writeDuration)
			if errors.Is(err, context.Canceled) || (ctx.Err() != nil && errors.Is(err, ctx.Err())) {
				opts.BackfillStatsManager.RecordDiscarded(int64(len(batch)))
			} else {
				opts.BackfillStatsManager.RecordWriteResult(0, int64(len(batch)), 0, 0, workerID)
			}
		}
		return 0, int64(len(batch)), err
	}
	if opts.BackfillStatsManager != nil {
		opts.BackfillStatsManager.RecordBulkWrite(writeDuration)
		opts.BackfillStatsManager.RecordWriteResult(int64(len(batch)), 0, 0, 0, workerID)
	}
	return int64(len(batch)), 0, nil
}

func (m *Migrator) handleBatchTransformFailure(batch []interface{}, sourceDB, sourceCollection string, opts MigrateOptions, workerID int, writeStart time.Time, err error) (int64, int64, error) {
	m.log.Errorf("Field name transformation failed for batch in %s.%s: %v", sourceDB, sourceCollection, err)
	var writtenFailed int64
	for _, doc := range batch {
		docID := extractDocID(doc)
		if dlqErr := opts.DLQ.WriteFailed(sourceDB, sourceCollection, docID, err, "initial", "insert", doc, time.Time{}); dlqErr != nil {
			if opts.BackfillStatsManager != nil {
				opts.BackfillStatsManager.RecordBulkWrite(time.Since(writeStart))
				opts.BackfillStatsManager.RecordWriteResult(0, int64(len(batch)), 0, writtenFailed, workerID)
			}
			return 0, writtenFailed, fmt.Errorf("failed to write transform failure to DLQ for %s.%s _id=%v: %w", sourceDB, sourceCollection, docID, dlqErr)
		}
		writtenFailed++
	}
	writeDuration := time.Since(writeStart)
	if opts.BackfillStatsManager != nil {
		opts.BackfillStatsManager.RecordBulkWrite(writeDuration)
		opts.BackfillStatsManager.RecordWriteResult(0, int64(len(batch)), 0, int64(len(batch)), workerID)
	}
	return 0, int64(len(batch)), nil
}

func (m *Migrator) proactivelyFilterExistingDocs(ctx context.Context, targetCol *mongo.Collection, batch, originalBatch []interface{}, sourceDB, sourceCollection string, opts MigrateOptions, workerID int, proactiveSkipEnabled *atomic.Bool) (filteredBatch, filteredOriginal []interface{}, proactiveSkipped int64, done bool) {
	if proactiveSkipEnabled == nil || !proactiveSkipEnabled.Load() {
		return batch, originalBatch, 0, false
	}

	var ids []interface{}
	for _, doc := range batch {
		if id := extractDocID(doc); id != nil {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return batch, originalBatch, 0, false
	}

	findCtx, cancelFind := context.WithTimeout(ctx, 30*time.Second)
	defer cancelFind()
	filter := bson.M{"_id": bson.M{"$in": ids}}
	projectionOpts := options.Find().SetProjection(bson.M{"_id": 1})
	cursor, findErr := targetCol.Find(findCtx, filter, projectionOpts)
	if findErr != nil {
		m.log.Warnf("[%s.%s] Proactive ID presence check failed: %v", sourceDB, sourceCollection, findErr)
		return batch, originalBatch, 0, false
	}

	existingKeys := make(map[string]bool)
	for cursor.Next(findCtx) {
		var res struct {
			ID interface{} `bson:"_id"`
		}
		if err := cursor.Decode(&res); err == nil && res.ID != nil {
			existingKeys[toComparableIDKey(res.ID)] = true
		}
	}
	cursor.Close(findCtx)

	if len(existingKeys) == len(batch) {
		proactiveSkipped = int64(len(batch))
		m.log.Debugf("[%s.%s] Proactively skipped entire batch of %d documents (already exist)", sourceDB, sourceCollection, len(batch))
		if opts.BackfillStatsManager != nil {
			opts.BackfillStatsManager.RecordWriteResult(0, 0, proactiveSkipped, 0, workerID)
		}
		return nil, nil, proactiveSkipped, true
	}

	proactiveSkipEnabled.Store(false)
	if len(existingKeys) == 0 {
		return batch, originalBatch, 0, false
	}

	var skippedCount int64
	for idx, doc := range batch {
		id := extractDocID(doc)
		if existingKeys[toComparableIDKey(id)] {
			skippedCount++
			continue
		}
		filteredBatch = append(filteredBatch, doc)
		filteredOriginal = append(filteredOriginal, originalBatch[idx])
	}
	m.log.Debugf("[%s.%s] Proactively skipped %d/%d duplicate documents", sourceDB, sourceCollection, skippedCount, len(batch))
	if len(filteredBatch) == 0 {
		if opts.BackfillStatsManager != nil {
			opts.BackfillStatsManager.RecordWriteResult(0, 0, skippedCount, 0, workerID)
		}
		return nil, nil, skippedCount, true
	}
	return filteredBatch, filteredOriginal, skippedCount, false
}

func (m *Migrator) handleResilientBulkFailure(ctx context.Context, targetCol *mongo.Collection, batch, originalBatch []interface{}, bulkWriteException mongo.BulkWriteException, sourceDB, sourceCollection string, opts MigrateOptions, retryManager *RetryManager, workerID int, proactiveSkipped int64, proactiveSkipEnabled *atomic.Bool) (int64, int64, error) {
	var inBatchDuplicates, batchFailed, dlqCount int64

	m.log.Debugf("Bulk insert partially failed for %s.%s: %d failed",
		sourceDB, sourceCollection, len(bulkWriteException.WriteErrors))

	if len(bulkWriteException.WriteErrors) == len(batch) && isAllDuplicateKeyWriteErrors(bulkWriteException) && proactiveSkipEnabled != nil {
		proactiveSkipEnabled.Store(true)
	}

	for _, writeErr := range bulkWriteException.WriteErrors {
		validIndex := writeErr.Index >= 0 && writeErr.Index < len(batch)
		var errDocID interface{}
		if validIndex {
			errDocID = extractDocID(batch[writeErr.Index])
		}

		m.log.Debugf("[%s.%s] Insert error at index %d, _id=%v: %v", sourceDB, sourceCollection, writeErr.Index, errDocID, writeErr.Message)

		if !validIndex {
			continue
		}
		if writeErr.Code == 11000 {
			// Case 1: The server responded successfully but flagged a duplicate key error (code 11000).
			// Since we have 100% certainty that the document exists on the target and this is a backfill
			// of identical data, we can safely skip overwriting it to optimize performance and disk writes.
			m.log.Debugf("[%s.%s] Skipping duplicate document _id=%v at index %d", sourceDB, sourceCollection, errDocID, writeErr.Index)
			inBatchDuplicates++
			continue
		}

		// Note: We do not classify the error here to decide whether to skip the fallback.
		// Attempting fallback write first is safer: (1) if classification regexes are incomplete,
		// we avoid dropping valid writes; (2) some errors are batch-specific and succeed individually.
		doc := batch[writeErr.Index]
		id := extractDocID(doc)
		if id == nil {
			if ctx.Err() != nil {
				recordResilientAbortStats(opts, len(batch), batchFailed, proactiveSkipped, inBatchDuplicates, dlqCount, workerID)
				return 0, batchFailed, ctx.Err()
			}
			if dlqErr := opts.DLQ.WriteFailed(sourceDB, sourceCollection, nil, fmt.Errorf("missing _id"), "initial", "insert", originalBatch[writeErr.Index], time.Time{}); dlqErr != nil {
				recordResilientAbortStats(opts, len(batch), batchFailed, proactiveSkipped, inBatchDuplicates, dlqCount, workerID)
				return 0, batchFailed, fmt.Errorf("failed to write missing-_id document to DLQ for %s.%s: %w", sourceDB, sourceCollection, dlqErr)
			}
			batchFailed++
			dlqCount++
			continue
		}

		if opts.BackfillStatsManager != nil {
			opts.BackfillStatsManager.IncrementSequentialRetries("insert", 1)
		}
		err := m.executeWithRetry(ctx, retryManager, func() error {
			fallbackCtx, cancelFallback := context.WithTimeout(ctx, 10*time.Second)
			defer cancelFallback()
			_, insertOneErr := targetCol.InsertOne(fallbackCtx, doc)
			return insertOneErr
		})
		if err == nil {
			continue
		}
		if isContextCanceledError(err) || ctx.Err() != nil {
			recordResilientAbortStats(opts, len(batch), batchFailed, proactiveSkipped, inBatchDuplicates, dlqCount, workerID)
			return 0, batchFailed, cancelOrCanceledErr(ctx)
		}
		// If fallback InsertOne reports duplicate key (code 11000), skip overwriting so concurrent
		// CDC updates/deletes are never reverted by a stale backfill ReplaceOne upsert.
		if isWriteDuplicateKeyError(err) {
			m.log.Debugf("[%s.%s] Fallback insert found existing document _id=%v, skipping overwrite to prevent stale reversion", sourceDB, sourceCollection, id)
			inBatchDuplicates++
			continue
		}
		m.log.Errorf("[%s.%s] Retry insert failed for document _id=%v: %v", sourceDB, sourceCollection, id, err)
		if dlqErr := opts.DLQ.WriteFailed(sourceDB, sourceCollection, id, err, "initial", "insert", originalBatch[writeErr.Index], time.Time{}); dlqErr != nil {
			recordResilientAbortStats(opts, len(batch), batchFailed, proactiveSkipped, inBatchDuplicates, dlqCount, workerID)
			return 0, batchFailed, fmt.Errorf("failed to write failed document to DLQ for %s.%s _id=%v: %w", sourceDB, sourceCollection, id, dlqErr)
		}
		batchFailed++
		dlqCount++
	}

	appliedCount := max(0, int64(len(batch))-batchFailed-inBatchDuplicates)
	totalDuplicates := proactiveSkipped + inBatchDuplicates
	if opts.BackfillStatsManager != nil {
		opts.BackfillStatsManager.RecordWriteResult(appliedCount, batchFailed, totalDuplicates, dlqCount, workerID)
	}
	return appliedCount, batchFailed, nil
}

func (m *Migrator) handleResilientNonBulkFailure(ctx context.Context, targetCol *mongo.Collection, batch, originalBatch []interface{}, insertErr error, sourceDB, sourceCollection string, opts MigrateOptions, retryManager *RetryManager, workerID int, proactiveSkipped int64, proactiveSkipEnabled *atomic.Bool) (int64, int64, error) {
	if isContextCanceledError(insertErr) || ctx.Err() != nil {
		if opts.BackfillStatsManager != nil {
			opts.BackfillStatsManager.RecordDiscarded(int64(len(batch)) + proactiveSkipped)
		}
		return 0, 0, cancelOrCanceledErr(ctx)
	}

	var inBatchDuplicates, batchFailed, dlqCount int64

	// Handle non-bulk write errors (e.g. network partition or context timeout)
	canRetryBulk := retryManager != nil && !errors.Is(insertErr, context.Canceled)
	if canRetryBulk {
		errType := retryManager.ClassifyError(insertErr)
		canRetryBulk = errType == ErrorTypeConnection || errType == ErrorTypeContention
	}
	if canRetryBulk {
		m.log.Infof("Transient error detected for %s.%s. Retrying bulk insert with backoff...", sourceDB, sourceCollection)
		retryErr := retryManager.RetryWithBackoff(ctx, func() error {
			retryCtx, cancelRetry := context.WithTimeout(ctx, 90*time.Second)
			defer cancelRetry()
			_, retryInsertErr := targetCol.InsertMany(retryCtx, batch, options.InsertMany().SetOrdered(false))
			return retryInsertErr
		})
		if retryErr == nil {
			m.log.Infof("Bulk insert for %s.%s succeeded after retry", sourceDB, sourceCollection)
			appliedCount := int64(len(batch))
			if opts.BackfillStatsManager != nil {
				opts.BackfillStatsManager.RecordWriteResult(appliedCount, 0, proactiveSkipped, 0, workerID)
			}
			return appliedCount, 0, nil
		}
		if isContextCanceledError(retryErr) || ctx.Err() != nil {
			if opts.BackfillStatsManager != nil {
				opts.BackfillStatsManager.RecordDiscarded(int64(len(batch)) + proactiveSkipped)
			}
			return 0, 0, cancelOrCanceledErr(ctx)
		}
		// Optimization: If the bulk retry failed solely due to duplicate key errors,
		// it means the documents were successfully written during the first (timed-out) attempt
		// and the remaining documents succeeded in the retry attempt. We can skip the slow fallback.
		if bulkWriteException, ok := attributableBulkWriteException(retryErr, len(batch)); ok && isAllDuplicateKeyWriteErrors(bulkWriteException) {
			inBatchDuplicates = min(int64(len(batch)), int64(len(bulkWriteException.WriteErrors)))
			appliedCount := max(0, int64(len(batch))-inBatchDuplicates)
			totalDuplicates := proactiveSkipped + inBatchDuplicates
			m.log.Infof("Bulk insert for %s.%s succeeded after retry with %d duplicate keys skipped (Optimization)",
				sourceDB, sourceCollection, inBatchDuplicates)
			if proactiveSkipEnabled != nil {
				proactiveSkipEnabled.Store(true)
			}
			if opts.BackfillStatsManager != nil {
				opts.BackfillStatsManager.RecordWriteResult(appliedCount, 0, totalDuplicates, 0, workerID)
			}
			return appliedCount, 0, nil
		}
		m.log.Warnf("Bulk insert for %s.%s still failed after retries: %v. Falling back to individual operations.", sourceDB, sourceCollection, retryErr)
	}

	// Fall back to individual operations for all documents
	for idx, doc := range batch {
		if opts.BackfillStatsManager != nil {
			opts.BackfillStatsManager.IncrementSequentialRetries("insert", 1)
		}
		err := m.executeWithRetry(ctx, retryManager, func() error {
			fallbackCtx, cancelFallback := context.WithTimeout(ctx, 10*time.Second)
			defer cancelFallback()
			_, insertOneErr := targetCol.InsertOne(fallbackCtx, doc)
			return insertOneErr
		})
		if err == nil {
			continue
		}
		if isContextCanceledError(err) || ctx.Err() != nil {
			recordResilientAbortStats(opts, len(batch), batchFailed, proactiveSkipped, inBatchDuplicates, dlqCount, workerID)
			return 0, batchFailed, cancelOrCanceledErr(ctx)
		}
		// [Safety Fix 4: Resilient Fallback Stale Overwrites]
		// If the individual InsertOne fails with a duplicate key error (code 11000) during resilient fallback,
		// we skip replacing it. Using ReplaceOne(upsert: true) here could revert newer updates or deletions
		// applied concurrently by the live stream replicator.
		if isWriteDuplicateKeyError(err) {
			m.log.Debugf("[%s.%s] Fallback insert found existing document _id=%v, skipping overwrite to prevent stale reversion", sourceDB, sourceCollection, extractDocID(doc))
			inBatchDuplicates++
			continue
		}
		docID := extractDocID(doc)
		if dlqErr := opts.DLQ.WriteFailed(sourceDB, sourceCollection, docID, err, "initial", "insert", originalBatch[idx], time.Time{}); dlqErr != nil {
			recordResilientAbortStats(opts, len(batch), batchFailed, proactiveSkipped, inBatchDuplicates, dlqCount, workerID)
			return 0, batchFailed, fmt.Errorf("failed to write failed document to DLQ for %s.%s _id=%v: %w", sourceDB, sourceCollection, docID, dlqErr)
		}
		batchFailed++
		dlqCount++
	}

	appliedCount := max(0, int64(len(batch))-batchFailed-inBatchDuplicates)
	totalDuplicates := proactiveSkipped + inBatchDuplicates
	if opts.BackfillStatsManager != nil {
		opts.BackfillStatsManager.RecordWriteResult(appliedCount, batchFailed, totalDuplicates, dlqCount, workerID)
	}
	return appliedCount, batchFailed, nil
}

func isWriteDuplicateKeyError(err error) bool {
	var writeErr mongo.WriteException
	if errors.As(err, &writeErr) {
		for _, we := range writeErr.WriteErrors {
			if we.Code == 11000 {
				return true
			}
		}
	}
	return isDuplicateKeyError(0, err.Error())
}

func (m *Migrator) executeWithRetry(ctx context.Context, retryManager *RetryManager, op func() error) error {
	err := op()
	if err != nil && retryManager != nil && !errors.Is(err, context.Canceled) && !errors.Is(ctx.Err(), context.Canceled) {
		errType := retryManager.ClassifyError(err)
		if errType == ErrorTypeConnection || errType == ErrorTypeContention {
			m.log.Infof("Transient error during fallback execution. Retrying with backoff...")
			err = retryManager.RetryWithBackoff(ctx, op)
		}
	}
	return err
}

// TargetCollection defines the minimal DB operations interface required for DLQ reprocessing,
// allowing it to be mocked in unit tests.
type TargetCollection interface {
	ReplaceOne(ctx context.Context, filter interface{}, replacement interface{}, opts ...*options.ReplaceOptions) (*mongo.UpdateResult, error)
	DeleteOne(ctx context.Context, filter interface{}, opts ...*options.DeleteOptions) (*mongo.DeleteResult, error)
}

// reprocessDLQ reads the DLQ file for a database pair, re-applies failures, and writes new failures to a new DLQ.
func (m *Migrator) reprocessDLQ(ctx context.Context, databasePair config.DatabasePair, pairIndex int) (runErr error) {
	if m.DryRun {
		return fmt.Errorf("-dry-run is not supported when -mode is '%s'", config.ModeRetryDLQ)
	}
	statePath := m.getInitialMigrationStatePath(pairIndex)
	initialMigrationState, err := LoadInitialMigrationState(statePath)
	if err != nil {
		return fmt.Errorf("failed to load initial migration state: %w", err)
	}

	dlqPath := m.getDLQPath(pairIndex)
	tempPath := dlqPath + ".retry-temp"

	// Recover leftover temporary file from a crashed previous run if it exists.
	// Discards any active partial file and restores the original temp file.
	if err := m.restoreLeftoverTempDLQ(dlqPath, tempPath); err != nil {
		return fmt.Errorf("failed to restore leftover temp DLQ file: %w", err)
	}

	m.log.Infof("Starting DLQ reprocessing for pair %d (%s -> %s) using file: %s", pairIndex, databasePair.Source.Database, databasePair.Target.Database, dlqPath)

	// Check if the DLQ file exists
	if _, err := os.Stat(dlqPath); os.IsNotExist(err) {
		m.log.Infof("No DLQ file found at %s. Skipping retry.", dlqPath)
		return nil
	}

	// Rename the DLQ file so we can read it while opening a new clean DLQ file for new failures
	if err := os.Rename(dlqPath, tempPath); err != nil {
		return fmt.Errorf("failed to rename DLQ file for reprocessing: %w", err)
	}
	defer func() {
		if runErr == nil {
			_ = os.Remove(tempPath)
		} else {
			m.log.Warnf("DLQ retry failed: %v. Restoring original DLQ file to preserve integrity.", runErr)
			_ = os.Remove(dlqPath) // Discard incomplete active retry file
			if restoreErr := os.Rename(tempPath, dlqPath); restoreErr != nil {
				m.log.Errorf("DLQ recovery: Failed to restore leftover temp DLQ file: %v", restoreErr)
			}
		}
	}()

	var targetDB *db.MongoDB
	if m.connectTargetDBFn != nil {
		targetDB, err = m.connectTargetDBFn(databasePair)
	} else {
		targetDB, err = db.NewMongoDB(databasePair.Target.ConnectionString, databasePair.Target.Database, 1, 10, 0, nil, m.log)
	}
	if err != nil {
		return fmt.Errorf("failed to connect to target MongoDB: %w", err)
	}
	defer func() {
		if err := targetDB.Close(ctx); err != nil {
			m.log.Errorf("Error closing target DB: %v", err)
		}
	}()

	// Open new DLQ writer for any failures that occur during retry
	newDLQ, err := NewDLQWriter(dlqPath, m.log)
	if err != nil {
		return fmt.Errorf("failed to create new DLQ writer: %w", err)
	}
	defer newDLQ.Close()

	getCollection := func(collectionName string) TargetCollection {
		return targetDB.GetCollection(collectionName)
	}

	phase, failedCount, err := m.reprocessDLQLoop(ctx, tempPath, newDLQ, databasePair, getCollection)
	if err != nil {
		runErr = err
		return runErr
	}

	// Sync initial migration state if we successfully completed reprocessing for the initial phase
	// and the original status was StatusCompletedWithFailures.
	// If the state was StatusInProgress, we do not mark it as completed because it was interrupted mid-run.
	if phase == "initial" && initialMigrationState != nil && initialMigrationState.Status == StatusCompletedWithFailures {
		statePath := m.getInitialMigrationStatePath(pairIndex)
		if failedCount == 0 {
			m.log.Infof("DLQ retry: Initial migration completed successfully. Updating state file to StatusCompleted.")
			if stateErr := SaveInitialMigrationState(statePath, StatusCompleted, 0); stateErr != nil {
				m.log.Errorf("Failed to update initial migration state: %v", stateErr)
			}
		} else {
			m.log.Warnf("DLQ retry: Initial migration completed with %d remaining failures. Updating state file.", failedCount)
			if stateErr := SaveInitialMigrationState(statePath, StatusCompletedWithFailures, failedCount); stateErr != nil {
				m.log.Errorf("Failed to update initial migration state: %v", stateErr)
			}
		}
	}

	return nil
}

// reprocessDLQLoop processes records inside the DLQ temp file, writing them back to target using the getCollection helper.
// A record names its source collection. The loop looks up the target collection that databasePair maps it to and passes that
// name to getCollection, so a retried document lands in the collection the backfill and CDC write to.
//
// Pass 1 scans the DLQ chronologically, removing resolved failures on tombstones (ResolvedID != nil) and de-duplicating
// active failures by document identity. Single-phase validation runs over active (unresolved) failures and rejects both
// cross-key phase mismatches and any still-active key that accumulated unresolved records from multiple phases without an
// intervening resolution tombstone.
//
// Return values:
//   - phase: the validated active failure phase; if all failure records were resolved by tombstones, returns their shared
//     historical phase (or "" when no failure records existed or resolved failures spanned multiple phases).
//   - failedCount: number of active records that failed during replay.
//   - runErr: fatal validation, I/O, DLQ write, or context cancellation error.
func (m *Migrator) reprocessDLQLoop(ctx context.Context, tempPath string, newDLQ DLQ, databasePair config.DatabasePair, getCollection func(string) TargetCollection) (phase string, failedCount int64, runErr error) {
	convertInvalidIds := true
	dropEmptyFieldNames := false
	convertLongFieldNames := false
	if m.config != nil {
		convertInvalidIds = m.config.RetryConfig.ConvertInvalidIds
		dropEmptyFieldNames = m.config.DropEmptyFieldNames
		convertLongFieldNames = m.config.ConvertLongFieldNamesInNestedDocs
	}
	transformer := NewFieldTransformer(
		dropEmptyFieldNames,
		convertLongFieldNames,
		convertInvalidIds,
		m.log,
	)

	type phaseConflict struct {
		firstPhase string
		otherPhase string
	}

	failuresMap := make(map[string]DLQRecord)
	conflictingKeys := make(map[string]phaseConflict)
	var historicalPhase string
	historicalMixed := false

	// Pass 1: Chronological Streaming Scan & De-duplication
	err := ReadDLQRecordsStreaming(tempPath, true, m.log, func(_ string, record DLQRecord) error {
		// Unique key per document identity
		if record.ResolvedID != nil {
			uniqueKey := MakeDLQKey(record.SourceDB, record.SourceCollection, record.ResolvedID)
			delete(failuresMap, uniqueKey)
			delete(conflictingKeys, uniqueKey)
			return nil
		}

		if record.Phase != "" {
			if historicalPhase == "" {
				historicalPhase = record.Phase
			} else if record.Phase != historicalPhase {
				historicalMixed = true
			}
		}

		uniqueKey := MakeDLQKey(record.SourceDB, record.SourceCollection, record.DocumentID)
		if prev, exists := failuresMap[uniqueKey]; exists && prev.Phase != record.Phase {
			if _, alreadyConflicted := conflictingKeys[uniqueKey]; !alreadyConflicted {
				conflictingKeys[uniqueKey] = phaseConflict{
					firstPhase: prev.Phase,
					otherPhase: record.Phase,
				}
			}
		}
		failuresMap[uniqueKey] = record
		return nil
	})
	if err != nil {
		return "", 0, err
	}

	// Enforce single-phase validation over active (unresolved) failures only so historical
	// resolved "initial" failures and tombstones do not deadlock subsequent "incremental" retries.
	keys := make([]string, 0, len(failuresMap))
	for k := range failuresMap {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	// Reject any still-active key that accumulated unresolved records from multiple phases
	// without an intervening tombstone, checking in deterministic key order.
	for _, k := range keys {
		if conflict, ok := conflictingKeys[k]; ok {
			return "", 0, fmt.Errorf("DLQ retry: Safety violation: encountered mixed phases in DLQ file (expected %q, got %q). Reprocessing aborted.", conflict.firstPhase, conflict.otherPhase)
		}
	}

	var expectedPhase string
	for i, k := range keys {
		record := failuresMap[k]
		if i == 0 {
			expectedPhase = record.Phase
			if hasLogger(m.log) {
				m.log.Infof("DLQ retry: Set expected phase to %q based on first active record", expectedPhase)
			}
		} else if record.Phase != expectedPhase {
			return "", 0, fmt.Errorf("DLQ retry: Safety violation: encountered mixed phases in DLQ file (expected %q, got %q). Reprocessing aborted.", expectedPhase, record.Phase)
		}
	}
	if len(keys) == 0 && !historicalMixed {
		expectedPhase = historicalPhase
	}

	var processed, succeeded, failed int64

	// Pass 2: Execute Replays
	for _, k := range keys {
		record := failuresMap[k]
		if ctx.Err() != nil {
			runErr = ctx.Err()
			return "", 0, runErr
		}

		processed++
		recovered, canceled, replayErr := m.replayDLQRecord(ctx, record, transformer, newDLQ, databasePair, getCollection)
		if replayErr != nil {
			if canceled {
				return "", 0, replayErr
			}
			return "", failed, replayErr
		}
		if recovered {
			succeeded++
		} else {
			failed++
		}
	}

	if hasLogger(m.log) {
		m.log.Infof("DLQ reprocessing complete: processed %d, succeeded %d, failed %d", processed, succeeded, failed)
	}
	return expectedPhase, failed, nil
}

func writeReplayDLQFailure(newDLQ DLQ, record DLQRecord, cause error, eventTime time.Time) error {
	if newDLQ == nil {
		return nil
	}
	return newDLQ.WriteFailed(record.SourceDB, record.SourceCollection, record.DocumentID, cause, record.Phase, record.OpType, record.Document, eventTime)
}

func (m *Migrator) replayDLQRecord(
	ctx context.Context,
	record DLQRecord,
	transformer *FieldTransformer,
	newDLQ DLQ,
	databasePair config.DatabasePair,
	getCollection func(string) TargetCollection,
) (recovered bool, canceled bool, err error) {
	if hasLogger(m.log) {
		m.log.Debugf("Retrying document [db=%s, collection=%s, id=%v, op=%s]",
			record.SourceDB, record.SourceCollection, record.DocumentID, record.OpType)
	}

	targetColl := getCollection(m.getTargetCollectionName(record.SourceCollection, databasePair))
	docToReplace := record.Document
	targetID := record.DocumentID
	idFromDoc := false
	if record.OpType != "delete" && record.Document != nil {
		if transformer != nil {
			transformed, transErr := transformer.Transform(record.Document, record.SourceDB, record.SourceCollection, record.DocumentID)
			if transErr != nil {
				if hasLogger(m.log) {
					m.log.Errorf("DLQ retry: Failed to transform document %v: %v", record.DocumentID, transErr)
				}
				if dlqErr := writeReplayDLQFailure(newDLQ, record, transErr, time.Time{}); dlqErr != nil {
					return false, false, fmt.Errorf("DLQ retry: failed to write transform failure to DLQ for _id=%v: %w", record.DocumentID, dlqErr)
				}
				return false, false, nil
			}
			docToReplace = transformed
		}
		if docID, ok := lookupDocID(docToReplace); ok {
			targetID = docID
			idFromDoc = true
		}
	}
	if !idFromDoc && transformer != nil && transformer.convertInvalidIds && !transformer.isValidIDType(targetID) {
		// Delete events can carry a BSON null _id (decoded as nil); non-delete records
		// only fall back to converting DocumentID when a non-nil fallback ID is present.
		if record.OpType == "delete" || targetID != nil {
			targetID = serializeIDDeterministically(targetID)
		}
	}

	var writeErr error
	if record.OpType == "delete" {
		_, writeErr = targetColl.DeleteOne(ctx, bson.M{"_id": targetID})
	} else {
		_, writeErr = targetColl.ReplaceOne(ctx, bson.M{"_id": targetID}, docToReplace, options.Replace().SetUpsert(true))
	}

	if writeErr == nil {
		if hasLogger(m.log) {
			m.log.Debugf("DLQ retry: Successfully recovered document %v", record.DocumentID)
		}
		return true, false, nil
	}

	if isContextCanceledError(writeErr) || ctx.Err() != nil {
		return false, true, cancelOrCanceledErr(ctx)
	}
	if hasLogger(m.log) {
		m.log.Errorf("DLQ retry: Failed to write document %v to target: %v", record.DocumentID, writeErr)
	}
	var eventTime time.Time
	if record.EventTime != "" {
		if t, parseErr := time.Parse(time.RFC3339, record.EventTime); parseErr == nil {
			eventTime = t
		}
	}
	if dlqErr := writeReplayDLQFailure(newDLQ, record, writeErr, eventTime); dlqErr != nil {
		return false, false, fmt.Errorf("DLQ retry: failed to write failure to DLQ for _id=%v: %w", record.DocumentID, dlqErr)
	}
	return false, false, nil
}

// restoreLeftoverTempDLQ checks if a temporary DLQ retry file exists from a crashed run.
// If both active and temp files exist, it renames the temp file back to the active file.
// If only the temp file exists, it renames it to the active file.
func (m *Migrator) restoreLeftoverTempDLQ(dlqPath, tempPath string) error {
	// If temp file does not exist, nothing to restore
	if _, err := os.Stat(tempPath); os.IsNotExist(err) {
		return nil
	}

	// If active file does not exist, we can safely rename the temp file to active file
	if _, err := os.Stat(dlqPath); os.IsNotExist(err) {
		m.log.Warnf("DLQ recovery: Leftover retry-temp file found from previous crashed run. Restoring to %s.", dlqPath)
		return os.Rename(tempPath, dlqPath)
	}

	// Both files exist! Since we are doing "discard and restore" crash safety:
	// We discard the incomplete active file (from the crashed run) and restore the temp file as active.
	m.log.Warnf("DLQ recovery: Leftover retry-temp file and incomplete active file found. Discarding active file and restoring %s to %s.", tempPath, dlqPath)
	_ = os.Remove(dlqPath)
	return os.Rename(tempPath, dlqPath)
}

// isSystemError checks if the write error is a general database/network error rather than a benign duplicate key error.
func isSystemError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) {
		return false
	}
	var bulkWriteException mongo.BulkWriteException
	if errors.As(err, &bulkWriteException) {
		for _, writeErr := range bulkWriteException.WriteErrors {
			if writeErr.Code != 11000 { // 11000 is duplicate key
				return true
			}
		}
		return false
	}
	return true
}
