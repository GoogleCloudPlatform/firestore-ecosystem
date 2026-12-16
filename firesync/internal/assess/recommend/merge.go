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

package recommend

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/atomicfile"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/firesyncrules"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
)

// MarshalAndValidateConfig serializes cfg to formatted JSON and validates strict
// schema compliance (DisallowUnknownFields + transport security + field bounds) so
// FireSync will never reject a generated or merged configuration file at startup.
func MarshalAndValidateConfig(cfg *config.Config) ([]byte, error) {
	if cfg == nil {
		return nil, fmt.Errorf("config must not be nil")
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(cfg); err != nil {
		return nil, fmt.Errorf("marshal config JSON: %w", err)
	}
	raw := buf.Bytes()

	// Strict round-trip decode check matching config.LoadConfig.
	var decoded config.Config
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&decoded); err != nil {
		return nil, fmt.Errorf("strict config decode check failed: %w", err)
	}
	if err := decoded.Telemetry.Validate(); err != nil {
		return nil, fmt.Errorf("telemetry validation failed: %w", err)
	}
	if err := decoded.ValidateTransportSecurity(); err != nil {
		return nil, fmt.Errorf("transport security validation failed: %w", err)
	}
	return raw, nil
}

func setField[T comparable](diffs *[]ConfigDiffEntry, field string, dst *T, want T, reason string) {
	if *dst != want {
		*diffs = append(*diffs, ConfigDiffEntry{
			Field:    field,
			OldValue: *dst,
			NewValue: want,
			Reason:   reason,
		})
	}
	*dst = want
}

// MergeIntoExistingConfig applies recommended sizing, tuning, and compatibility
// transform flags onto a deep copy of existing while preserving verbatim all
// connection strings (credentials), database names, user collection/index mappings,
// forceOrderedOperations, targetMaxConnIdleSeconds, telemetry settings, and
// allowInsecureTransport.
func MergeIntoExistingConfig(existing *config.Config, rec *Result) (*config.Config, []ConfigDiffEntry, error) {
	if existing == nil {
		return nil, nil, fmt.Errorf("existing config must not be nil")
	}
	if rec == nil {
		return nil, nil, fmt.Errorf("recommendation result must not be nil")
	}

	merged := cloneConfig(existing)
	src := rec.Config
	var diffs []ConfigDiffEntry

	// Backfill & partitioning tunables.
	setField(&diffs, "concurrentCollections", &merged.ConcurrentCollections, src.ConcurrentCollections, "Sized to collection skew and VM CPU.")
	setField(&diffs, "initialReadBatchSize", &merged.InitialReadBatchSize, src.InitialReadBatchSize, "Sized to document byte payload and VM tier.")
	setField(&diffs, "initialWriteBatchSize", &merged.InitialWriteBatchSize, src.InitialWriteBatchSize, "Sized to document byte payload (~512 KiB target batch).")
	setField(&diffs, "initialChannelBufferSize", &merged.InitialChannelBufferSize, src.InitialChannelBufferSize, "Bounded to backfill RAM budget.")
	setField(&diffs, "initialMigrationWorkers", &merged.InitialMigrationWorkers, src.InitialMigrationWorkers, "Sized to VM CPU and target pool budget.")
	setField(&diffs, "parallelReadsEnabled", &merged.ParallelReadsEnabled, src.ParallelReadsEnabled, "Enabled when largest collection meets parallel threshold.")
	setField(&diffs, "maxReadPartitions", &merged.MaxReadPartitions, src.MaxReadPartitions, "Bounded by VM CPU, source pool cap, and source capacity.")
	setField(&diffs, "maxBackfillSplits", &merged.MaxBackfillSplits, src.MaxBackfillSplits, "Work-stealing range splits for largest collection.")
	setField(&diffs, "minDocsPerPartition", &merged.MinDocsPerPartition, src.MinDocsPerPartition, "Minimum docs per backfill range split.")
	setField(&diffs, "minDocsForParallelReads", &merged.MinDocsForParallelReads, src.MinDocsForParallelReads, "Minimum docs before parallel partitioning engages.")
	setField(&diffs, "sampleSize", &merged.SampleSize, src.SampleSize, "Sized to split count and _id key distribution.")
	setField(&diffs, "workersPerPartition", &merged.WorkersPerPartition, src.WorkersPerPartition, "Shared writers per reader cursor.")
	setField(&diffs, "idTypeForPartition", &merged.IDTypeForPartition, src.IDTypeForPartition, "Auto-detects BSON _id types.")

	// Backfill ramp-up.
	setField(&diffs, "backfillRampUp.enabled", &merged.BackfillRampUp.Enabled, src.BackfillRampUp.Enabled, "Protects target Firestore scaling during backfill start.")
	setField(&diffs, "backfillRampUp.strategy", &merged.BackfillRampUp.Strategy, src.BackfillRampUp.Strategy, "Adaptive latency/error feedback ramp-up.")
	setField(&diffs, "backfillRampUp.startQps", &merged.BackfillRampUp.StartQps, src.BackfillRampUp.StartQps, "Initial backfill write QPS.")
	setField(&diffs, "backfillRampUp.rampRatePerMin", &merged.BackfillRampUp.RampRatePerMin, src.BackfillRampUp.RampRatePerMin, "Backfill QPS ramp rate per minute.")
	setField(&diffs, "backfillRampUp.updateIntervalMs", &merged.BackfillRampUp.UpdateIntervalMs, src.BackfillRampUp.UpdateIntervalMs, "Ramp-up recalculation cadence.")
	setField(&diffs, "backfillRampUp.useStaggeredWorkers", &merged.BackfillRampUp.UseStaggeredWorkers, src.BackfillRampUp.UseStaggeredWorkers, "Use QPS limiter instead of staggered workers.")
	setField(&diffs, "backfillRampUp.workerDelayMs", &merged.BackfillRampUp.WorkerDelayMs, src.BackfillRampUp.WorkerDelayMs, "No staggered worker delay when QPS throttler is active.")

	// CDC & checkpointing.
	setField(&diffs, "incrementalStreamPartitions", &merged.IncrementalStreamPartitions, src.IncrementalStreamPartitions, "Sized to design CDC write QPS and source headroom.")
	setField(&diffs, "incrementalReadBatchSize", &merged.IncrementalReadBatchSize, src.IncrementalReadBatchSize, "Sized to document payload and write rate.")
	setField(&diffs, "incrementalWriteBatchSize", &merged.IncrementalWriteBatchSize, src.IncrementalWriteBatchSize, "Sized to document payload and CDC latency target.")
	setField(&diffs, "incrementalWorkerCount", &merged.IncrementalWorkerCount, src.IncrementalWorkerCount, "Bounded to VM RAM and concurrent database pair count.")
	setField(&diffs, "incrementalIncomingQueueSize", &merged.IncrementalIncomingQueueSize, src.IncrementalIncomingQueueSize, "Bounded to VM RAM budget.")
	setField(&diffs, "incrementalProcessingQueueSize", &merged.IncrementalProcessingQueueSize, src.IncrementalProcessingQueueSize, "Bounded to VM RAM budget.")
	setField(&diffs, "groupOpsByDistinctId", &merged.GroupOpsByDistinctId, src.GroupOpsByDistinctId, "Optimizes CDC batching for updates and multi-collection workloads.")
	setField(&diffs, "flushIntervalMs", &merged.FlushIntervalMs, src.FlushIntervalMs, "Balances CDC latency and batching efficiency.")
	setField(&diffs, "saveThreshold", &merged.SaveThreshold, src.SaveThreshold, "Balances checkpoint frequency with write volume.")
	setField(&diffs, "checkpointIntervalMinutes", &merged.CheckpointIntervalMinutes, src.CheckpointIntervalMinutes, "Periodic checkpoint flush interval.")
	setField(&diffs, "statsIntervalMinutes", &merged.StatsIntervalMinutes, src.StatsIntervalMinutes, "Stats logging cadence.")

	// Target connection pool & index concurrency.
	setField(&diffs, "targetMinPoolSize", &merged.TargetMinPoolSize, src.TargetMinPoolSize, "Warmed target connections.")
	setField(&diffs, "targetMaxPoolSize", &merged.TargetMaxPoolSize, src.TargetMaxPoolSize, "Covers peak backfill/CDC writers within OS FD limit.")
	setField(&diffs, "indexConcurrency", &merged.IndexConcurrency, src.IndexConcurrency, "Serialize Firestore index builds to avoid contention.")

	// fullDocumentMode: upgrade to "required" when supported, or downgrade incompatible "required"/"whenAvailable" to "updateLookup".
	wantFDM := merged.FullDocumentMode
	normExistingFDM := firesyncrules.NormalizeFullDocumentMode(merged.FullDocumentMode)
	if src.FullDocumentMode == config.FullDocumentModeRequired {
		if normExistingFDM == "updatelookup" || normExistingFDM == "whenavailable" {
			wantFDM = config.FullDocumentModeRequired
		}
	} else if firesyncrules.RequiresMongo6ForFullDocumentMode(normExistingFDM) {
		// Downgrade to updateLookup if source does not satisfy pre/post image prerequisites.
		wantFDM = config.FullDocumentModeUpdateLookup
	} else if merged.FullDocumentMode == "" {
		wantFDM = src.FullDocumentMode
	}
	setField(&diffs, "fullDocumentMode", &merged.FullDocumentMode, wantFDM, "Matches source MongoDB version and changeStreamPreAndPostImages availability.")

	// Retry settings.
	setField(&diffs, "retryConfig.maxRetries", &merged.RetryConfig.MaxRetries, src.RetryConfig.MaxRetries, "Retry attempts per failed batch.")
	setField(&diffs, "retryConfig.baseDelayMs", &merged.RetryConfig.BaseDelayMs, src.RetryConfig.BaseDelayMs, "Initial retry backoff delay.")
	setField(&diffs, "retryConfig.maxDelayMs", &merged.RetryConfig.MaxDelayMs, src.RetryConfig.MaxDelayMs, "Maximum retry backoff delay.")
	setField(&diffs, "retryConfig.enableBatchSplitting", &merged.RetryConfig.EnableBatchSplitting, src.RetryConfig.EnableBatchSplitting, "Split batches on contention errors.")
	setField(&diffs, "retryConfig.minBatchSize", &merged.RetryConfig.MinBatchSize, src.RetryConfig.MinBatchSize, "Minimum split batch size.")

	// Monotonic transform flags: enable when detected, never turn off an already-enabled user transform.
	if src.DropEmptyFieldNames && !merged.DropEmptyFieldNames {
		setField(&diffs, "dropEmptyFieldNames", &merged.DropEmptyFieldNames, true, "Sampled documents contain empty field names.")
	}
	if src.ConvertLongFieldNamesInNestedDocs && !merged.ConvertLongFieldNamesInNestedDocs {
		setField(&diffs, "convertLongFieldNamesInNestedDocs", &merged.ConvertLongFieldNamesInNestedDocs, true, "Sampled nested documents contain field names > 1,000 bytes.")
	}
	if src.RetryConfig.ConvertInvalidIds && !merged.RetryConfig.ConvertInvalidIds {
		setField(&diffs, "retryConfig.convertInvalidIds", &merged.RetryConfig.ConvertInvalidIds, true, "Automatically convert unsupported _id types.")
	}

	return merged, diffs, nil
}

// WriteConfigFile validates and atomically writes cfg to path with owner-only permissions
// (0600, or preserving stricter existing permissions when preserveMode is true).
// When allowOverwrite is false, it refuses to overwrite an existing file.
func WriteConfigFile(path string, cfg *config.Config, allowOverwrite, preserveMode bool) error {
	clean := filepath.Clean(path)
	raw, err := MarshalAndValidateConfig(cfg)
	if err != nil {
		return err
	}

	perm := os.FileMode(0o600)
	if existingInfo, statErr := os.Stat(clean); statErr == nil {
		if existingInfo.IsDir() {
			return fmt.Errorf("config output path %q is a directory", clean)
		}
		if !allowOverwrite {
			return fmt.Errorf("config output file %q already exists (pass --overwrite to replace it)", clean)
		}
		if preserveMode {
			// Preserve stricter existing permissions, never looser than 0600.
			perm = existingInfo.Mode().Perm() & 0o600
			if perm == 0 {
				perm = 0o600
			}
		}
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return fmt.Errorf("stat config output path %q: %w", clean, statErr)
	}

	if !allowOverwrite {
		if err := atomicfile.WriteExclusive(clean, raw, perm); err != nil {
			if errors.Is(err, os.ErrExist) {
				return fmt.Errorf("config output file %q already exists (pass --overwrite to replace it)", clean)
			}
			return err
		}
		return nil
	}
	if err := atomicfile.WriteReplace(clean, raw, perm); err != nil {
		return fmt.Errorf("replace config file %q: %w", clean, err)
	}
	return nil
}

func cloneConfig(in *config.Config) *config.Config {
	cp := *in
	if in.DatabasePairs != nil {
		cp.DatabasePairs = make([]config.DatabasePair, len(in.DatabasePairs))
		for i, pair := range in.DatabasePairs {
			pCopy := pair
			if pair.Target.Collections != nil {
				pCopy.Target.Collections = append([]config.CollectionConfig(nil), pair.Target.Collections...)
			}
			if pair.Target.Indexes != nil {
				pCopy.Target.Indexes = make([]config.IndexSyncConfig, len(pair.Target.Indexes))
				for j, idx := range pair.Target.Indexes {
					iCopy := idx
					if idx.IndexNames != nil {
						iCopy.IndexNames = append([]string(nil), idx.IndexNames...)
					}
					pCopy.Target.Indexes[j] = iCopy
				}
			}
			cp.DatabasePairs[i] = pCopy
		}
	}
	return &cp
}
