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

package pipeline

import (
	"errors"
	"slices"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/state"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
)

// BuildJobConfig extracts credential-free Bucket 1 identity, Bucket 2 epoch scope,
// and Bucket 3 initial runtime tuning snapshot for one DatabasePair entry without
// performing any network or DNS I/O. The returned state.JobIdentity and
// state.JobScope are validated and normalized.
func BuildJobConfig(cfg *config.Config, pair config.DatabasePair) (state.JobIdentity, state.JobScope, state.JobTuningSnapshot, error) {
	if cfg == nil {
		return state.JobIdentity{}, state.JobScope{}, state.JobTuningSnapshot{}, errors.New("config is required")
	}

	identity, err := state.BuildJobIdentity(
		pair.Source.ConnectionString,
		pair.Source.Database,
		pair.Source.ReplicationMethod,
		pair.Target.ConnectionString,
		pair.Target.Database,
	)
	if err != nil {
		return state.JobIdentity{}, state.JobScope{}, state.JobTuningSnapshot{}, err
	}

	collections := make([]state.CollectionScope, 0, len(pair.Target.Collections))
	for _, c := range pair.Target.Collections {
		collections = append(collections, state.CollectionScope{
			SourceCollection: c.SourceCollection,
			TargetCollection: c.TargetCollection,
			UpsertMode:       c.UpsertMode,
		})
	}

	indexes := make([]state.IndexSyncScope, 0, len(pair.Target.Indexes))
	for _, idx := range pair.Target.Indexes {
		indexes = append(indexes, state.IndexSyncScope{
			SourceCollection: idx.SourceCollection,
			IndexNames:       slices.Clone(idx.IndexNames),
		})
	}

	rawScope := state.JobScope{
		Collections:                       collections,
		UpsertMode:                        pair.Target.UpsertMode,
		SyncAllIndexes:                    pair.Target.SyncAllIndexes,
		IndexOnly:                         pair.Target.IndexOnly,
		Indexes:                           indexes,
		DropEmptyFieldNames:               cfg.DropEmptyFieldNames,
		ConvertLongFieldNamesInNestedDocs: cfg.ConvertLongFieldNamesInNestedDocs,
		ConvertInvalidIds:                 cfg.RetryConfig.ConvertInvalidIds,
		FullDocumentMode:                  cfg.FullDocumentMode,
		IncrementalStreamPartitions:       cfg.IncrementalStreamPartitions,
	}
	scope, err := rawScope.Normalized()
	if err != nil {
		return state.JobIdentity{}, state.JobScope{}, state.JobTuningSnapshot{}, err
	}

	tuning := state.JobTuningSnapshot{
		SaveThreshold:                  cfg.SaveThreshold,
		CheckpointIntervalMinutes:      cfg.CheckpointIntervalMinutes,
		ForceOrderedOperations:         cfg.ForceOrderedOperations,
		FlushIntervalMs:                cfg.FlushIntervalMs,
		TargetMaxConnIdleSeconds:       cfg.TargetMaxConnIdleSeconds,
		TargetMinPoolSize:              cfg.TargetMinPoolSize,
		TargetMaxPoolSize:              cfg.TargetMaxPoolSize,
		IndexConcurrency:               cfg.IndexConcurrency,
		InitialReadBatchSize:           cfg.InitialReadBatchSize,
		InitialWriteBatchSize:          cfg.InitialWriteBatchSize,
		InitialChannelBufferSize:       cfg.InitialChannelBufferSize,
		InitialMigrationWorkers:        cfg.InitialMigrationWorkers,
		ConcurrentCollections:          cfg.ConcurrentCollections,
		IncrementalReadBatchSize:       cfg.IncrementalReadBatchSize,
		IncrementalWriteBatchSize:      cfg.IncrementalWriteBatchSize,
		IncrementalWorkerCount:         cfg.IncrementalWorkerCount,
		StatsIntervalMinutes:           cfg.StatsIntervalMinutes,
		GroupOpsByDistinctId:           cfg.GroupOpsByDistinctId,
		IncrementalIncomingQueueSize:   cfg.IncrementalIncomingQueueSize,
		IncrementalProcessingQueueSize: cfg.IncrementalProcessingQueueSize,
		ParallelReadsEnabled:           cfg.ParallelReadsEnabled,
		MaxReadPartitions:              cfg.MaxReadPartitions,
		MaxBackfillSplits:              cfg.MaxBackfillSplits,
		MinDocsPerPartition:            cfg.MinDocsPerPartition,
		MinDocsForParallelReads:        cfg.MinDocsForParallelReads,
		SampleSize:                     cfg.SampleSize,
		WorkersPerPartition:            cfg.WorkersPerPartition,
		IDTypeForPartition:             cfg.IDTypeForPartition,
		BackfillRampUp: state.BackfillRampUpSnapshot{
			Enabled:             cfg.BackfillRampUp.Enabled,
			Strategy:            cfg.BackfillRampUp.Strategy,
			StartQps:            cfg.BackfillRampUp.StartQps,
			RampRatePerMin:      cfg.BackfillRampUp.RampRatePerMin,
			UpdateIntervalMs:    cfg.BackfillRampUp.UpdateIntervalMs,
			UseStaggeredWorkers: cfg.BackfillRampUp.UseStaggeredWorkers,
			WorkerDelayMs:       cfg.BackfillRampUp.WorkerDelayMs,
		},
		Retry: state.RetryTuningSnapshot{
			MaxRetries:           cfg.RetryConfig.MaxRetries,
			BaseDelayMs:          cfg.RetryConfig.BaseDelayMs,
			MaxDelayMs:           cfg.RetryConfig.MaxDelayMs,
			EnableBatchSplitting: cfg.RetryConfig.EnableBatchSplitting,
			MinBatchSize:         cfg.RetryConfig.MinBatchSize,
		},
		Telemetry: state.TelemetryTuningSnapshot{
			HTTPAddr:         cfg.Telemetry.HTTPAddr,
			AllowNonLoopback: cfg.Telemetry.AllowNonLoopback,
			MetricsFile:      cfg.Telemetry.MetricsFile,
		},
		AllowInsecureTransport: cfg.AllowInsecureTransport,
	}

	return identity, scope, tuning, nil
}

type jobSpec struct {
	pair     config.DatabasePair
	identity state.JobIdentity
	scope    state.JobScope
	tuning   state.JobTuningSnapshot
}

func cloneDatabasePair(pair config.DatabasePair) config.DatabasePair {
	cloned := pair
	cloned.Target.Collections = slices.Clone(pair.Target.Collections)
	if pair.Target.Indexes != nil {
		cloned.Target.Indexes = make([]config.IndexSyncConfig, len(pair.Target.Indexes))
		for i, idx := range pair.Target.Indexes {
			cloned.Target.Indexes[i] = config.IndexSyncConfig{
				SourceCollection: idx.SourceCollection,
				IndexNames:       slices.Clone(idx.IndexNames),
			}
		}
	}
	return cloned
}

func buildJobSpec(cfg *config.Config, pair config.DatabasePair) (jobSpec, error) {
	identity, scope, tuning, err := BuildJobConfig(cfg, pair)
	if err != nil {
		return jobSpec{}, err
	}
	return jobSpec{
		pair:     cloneDatabasePair(pair),
		identity: identity,
		scope:    scope,
		tuning:   tuning,
	}, nil
}
