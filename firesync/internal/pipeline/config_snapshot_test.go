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

package pipeline_test

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/pipeline"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/state"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"github.com/google/go-cmp/cmp"
)

func TestBuildJobConfig_MapsAllBucketsWithoutLeakingSecrets(t *testing.T) {
	t.Parallel()

	sentinels := []string{
		"secret-src-user",
		"p@ss:src-secret!",
		"secret-dst-user",
		"tok@dst-oauth-secret",
		"keyfile-pass-sentinel",
		"auth-prop-sentinel",
		"replicaSet=rs0",
	}

	cfg := makeTestConfig(1)
	cfg.SaveThreshold = 250
	cfg.CheckpointIntervalMinutes = 7
	cfg.ForceOrderedOperations = true
	cfg.FlushIntervalMs = 750
	cfg.TargetMaxConnIdleSeconds = 60
	cfg.TargetMinPoolSize = 32
	cfg.TargetMaxPoolSize = 128
	cfg.IndexConcurrency = 2
	cfg.InitialReadBatchSize = 4096
	cfg.InitialWriteBatchSize = 64
	cfg.InitialChannelBufferSize = 16
	cfg.InitialMigrationWorkers = 8
	cfg.ConcurrentCollections = 3
	cfg.IncrementalReadBatchSize = 2048
	cfg.IncrementalStreamPartitions = 4
	cfg.IncrementalWriteBatchSize = 96
	cfg.IncrementalWorkerCount = 6
	cfg.StatsIntervalMinutes = 10
	cfg.GroupOpsByDistinctId = true
	cfg.IncrementalIncomingQueueSize = 4096
	cfg.IncrementalProcessingQueueSize = 2048
	cfg.ParallelReadsEnabled = true
	cfg.MaxReadPartitions = 12
	cfg.MaxBackfillSplits = 64
	cfg.MinDocsPerPartition = 5000
	cfg.MinDocsForParallelReads = 25000
	cfg.SampleSize = 500
	cfg.WorkersPerPartition = 4
	cfg.IDTypeForPartition = "objectid"
	cfg.BackfillRampUp = config.BackfillRampUpConfig{
		Enabled:             true,
		Strategy:            "adaptive",
		StartQps:            500.5,
		RampRatePerMin:      2500.25,
		UpdateIntervalMs:    1500,
		UseStaggeredWorkers: true,
		WorkerDelayMs:       250,
	}
	cfg.RetryConfig = config.RetryConfig{
		MaxRetries:           9,
		BaseDelayMs:          150,
		MaxDelayMs:           9000,
		EnableBatchSplitting: true,
		MinBatchSize:         8,
		ConvertInvalidIds:    true,
	}
	cfg.DropEmptyFieldNames = true
	cfg.ConvertLongFieldNamesInNestedDocs = true
	cfg.FullDocumentMode = config.FullDocumentModeWhenAvailable
	cfg.Telemetry = config.TelemetryConfig{
		HTTPAddr:         "127.0.0.1:9090",
		AllowNonLoopback: true,
		MetricsFile:      "/var/tmp/metrics.json",
	}
	cfg.AllowInsecureTransport = true

	pair := config.DatabasePair{
		Source: config.SourceConfig{
			ConnectionString: "mongodb://secret-src-user:p@ss:src-secret!@SRC-B.example.com,src-a.example.com:27018/admin?replicaSet=rs0&tlsCertificateKeyFilePassword=keyfile-pass-sentinel",
			Database:         "orders_src",
		},
		Target: config.TargetConfig{
			ConnectionString: "mongodb+srv://secret-dst-user:tok@dst-oauth-secret@DST-CLUSTER.example.com/app?authMechanismProperties=auth-prop-sentinel",
			Database:         "orders_dst",
			UpsertMode:       true,
			SyncAllIndexes:   true,
			IndexOnly:        true,
			Collections: []config.CollectionConfig{
				{SourceCollection: "zeta", TargetCollection: "zeta_dst", UpsertMode: true},
				{SourceCollection: "alpha", TargetCollection: "alpha_dst", UpsertMode: false},
			},
			Indexes: []config.IndexSyncConfig{
				{SourceCollection: "zeta", IndexNames: []string{"idx_b", "idx_a", "idx_b"}},
				{SourceCollection: "alpha", IndexNames: []string{"idx_1"}},
			},
		},
	}

	gotID, gotScope, gotTuning, err := pipeline.BuildJobConfig(cfg, pair)
	if err != nil {
		t.Fatalf("BuildJobConfig() error = %v, want nil", err)
	}

	wantID := state.JobIdentity{
		SourceScheme:      "mongodb",
		SourceHosts:       []string{"src-a.example.com:27018", "src-b.example.com:27017"},
		SourceDatabase:    "orders_src",
		ReplicationMethod: state.DefaultReplicationMethod,
		TargetScheme:      "mongodb+srv",
		TargetHosts:       []string{"dst-cluster.example.com"},
		TargetDatabase:    "orders_dst",
	}
	if diff := cmp.Diff(wantID, gotID); diff != "" {
		t.Fatalf("JobIdentity mismatch (-want +got):\n%s", diff)
	}

	wantScope := state.JobScope{
		Collections: []state.CollectionScope{
			{SourceCollection: "alpha", TargetCollection: "alpha_dst", UpsertMode: false},
			{SourceCollection: "zeta", TargetCollection: "zeta_dst", UpsertMode: true},
		},
		UpsertMode:     true,
		SyncAllIndexes: true,
		IndexOnly:      true,
		Indexes: []state.IndexSyncScope{
			{SourceCollection: "alpha", IndexNames: []string{"idx_1"}},
			{SourceCollection: "zeta", IndexNames: []string{"idx_a", "idx_b"}},
		},
		DropEmptyFieldNames:               true,
		ConvertLongFieldNamesInNestedDocs: true,
		ConvertInvalidIds:                 true,
		FullDocumentMode:                  config.FullDocumentModeWhenAvailable,
		IncrementalStreamPartitions:       4,
	}
	if diff := cmp.Diff(wantScope, gotScope); diff != "" {
		t.Fatalf("JobScope mismatch (-want +got):\n%s", diff)
	}

	wantTuning := state.JobTuningSnapshot{
		SaveThreshold:                  250,
		CheckpointIntervalMinutes:      7,
		ForceOrderedOperations:         true,
		FlushIntervalMs:                750,
		TargetMaxConnIdleSeconds:       60,
		TargetMinPoolSize:              32,
		TargetMaxPoolSize:              128,
		IndexConcurrency:               2,
		InitialReadBatchSize:           4096,
		InitialWriteBatchSize:          64,
		InitialChannelBufferSize:       16,
		InitialMigrationWorkers:        8,
		ConcurrentCollections:          3,
		IncrementalReadBatchSize:       2048,
		IncrementalWriteBatchSize:      96,
		IncrementalWorkerCount:         6,
		StatsIntervalMinutes:           10,
		GroupOpsByDistinctId:           true,
		IncrementalIncomingQueueSize:   4096,
		IncrementalProcessingQueueSize: 2048,
		ParallelReadsEnabled:           true,
		MaxReadPartitions:              12,
		MaxBackfillSplits:              64,
		MinDocsPerPartition:            5000,
		MinDocsForParallelReads:        25000,
		SampleSize:                     500,
		WorkersPerPartition:            4,
		IDTypeForPartition:             "objectid",
		BackfillRampUp: state.BackfillRampUpSnapshot{
			Enabled:             true,
			Strategy:            "adaptive",
			StartQps:            500.5,
			RampRatePerMin:      2500.25,
			UpdateIntervalMs:    1500,
			UseStaggeredWorkers: true,
			WorkerDelayMs:       250,
		},
		Retry: state.RetryTuningSnapshot{
			MaxRetries:           9,
			BaseDelayMs:          150,
			MaxDelayMs:           9000,
			EnableBatchSplitting: true,
			MinBatchSize:         8,
		},
		Telemetry: state.TelemetryTuningSnapshot{
			HTTPAddr:         "127.0.0.1:9090",
			AllowNonLoopback: true,
			MetricsFile:      "/var/tmp/metrics.json",
		},
		AllowInsecureTransport: true,
	}
	if diff := cmp.Diff(wantTuning, gotTuning); diff != "" {
		t.Fatalf("JobTuningSnapshot mismatch (-want +got):\n%s", diff)
	}

	scopeHash, err := gotScope.Hash()
	if err != nil {
		t.Fatalf("gotScope.Hash() error = %v", err)
	}
	snapJSON, err := json.Marshal(state.EpochConfigSnapshot{
		CapturedAt:    time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC),
		ScopeHash:     scopeHash,
		Identity:      gotID,
		Scope:         gotScope,
		InitialTuning: gotTuning,
	})
	if err != nil {
		t.Fatalf("json.Marshal(EpochConfigSnapshot) error = %v", err)
	}
	raw := string(snapJSON)
	for _, s := range sentinels {
		if strings.Contains(raw, s) {
			t.Errorf("serialized EpochConfigSnapshot leaked sentinel %q", s)
		}
	}
}

func TestBuildJobConfig_OrderIndependenceAndBucketSensitivity(t *testing.T) {
	t.Parallel()

	cfgA := makeTestConfig(1)
	cfgA.InitialMigrationWorkers = 4
	cfgA.RetryConfig.MaxRetries = 3
	cfgA.FullDocumentMode = config.FullDocumentModeUpdateLookup
	pairA := config.DatabasePair{
		Source: config.SourceConfig{
			ConnectionString: "mongodb://userA:passA@host2.example.com:27017,host1.example.com/admin?tls=true",
			Database:         "app_db",
		},
		Target: config.TargetConfig{
			ConnectionString: "mongodb://userB:passB@dst2.example.com,dst1.example.com:27017/app?authSource=admin",
			Database:         "app_dst",
			Collections: []config.CollectionConfig{
				{SourceCollection: "b_coll", TargetCollection: "b_dst"},
				{SourceCollection: "a_coll", TargetCollection: "a_dst"},
			},
			Indexes: []config.IndexSyncConfig{
				{SourceCollection: "b_coll", IndexNames: []string{"idx_2", "idx_1"}},
				{SourceCollection: "a_coll", IndexNames: []string{"idx_z", "idx_a"}},
			},
		},
	}

	cfgB := makeTestConfig(1)
	cfgB.InitialMigrationWorkers = 32
	cfgB.RetryConfig.MaxRetries = 12
	cfgB.FullDocumentMode = "" // defaults to updateLookup
	pairB := config.DatabasePair{
		Source: config.SourceConfig{
			ConnectionString: "mongodb://rotated-user:rotated-pass@HOST1.example.com:27017,HOST2.example.com/other?readPreference=secondary",
			Database:         "app_db",
		},
		Target: config.TargetConfig{
			ConnectionString: "mongodb://rotated-dst:rotated-secret@dst1.example.com,dst2.example.com:27017/other?retryWrites=false",
			Database:         "app_dst",
			Collections: []config.CollectionConfig{
				{SourceCollection: "a_coll", TargetCollection: "a_dst"},
				{SourceCollection: "b_coll", TargetCollection: "b_dst"},
			},
			Indexes: []config.IndexSyncConfig{
				{SourceCollection: "a_coll", IndexNames: []string{"idx_a", "idx_z", "idx_a"}},
				{SourceCollection: "b_coll", IndexNames: []string{"idx_1", "idx_2"}},
			},
		},
	}

	idA, scopeA, _, err := pipeline.BuildJobConfig(cfgA, pairA)
	if err != nil {
		t.Fatalf("BuildJobConfig(A) error = %v", err)
	}
	idB, scopeB, _, err := pipeline.BuildJobConfig(cfgB, pairB)
	if err != nil {
		t.Fatalf("BuildJobConfig(B) error = %v", err)
	}

	if !idA.Equal(idB) {
		t.Fatalf("equivalent identities differ:\nA: %+v\nB: %+v", idA, idB)
	}
	hashA, err := scopeA.Hash()
	if err != nil {
		t.Fatalf("scopeA.Hash() error = %v", err)
	}
	hashB, err := scopeB.Hash()
	if err != nil {
		t.Fatalf("scopeB.Hash() error = %v", err)
	}
	if hashA != hashB {
		t.Fatalf("Bucket 3 / reordering changed ScopeHash: A=%s B=%s", hashA, hashB)
	}

	// Mutating a Bucket 2 field must flip ScopeHash.
	cfgB.DropEmptyFieldNames = true
	_, scopeDrifted, _, err := pipeline.BuildJobConfig(cfgB, pairB)
	if err != nil {
		t.Fatalf("BuildJobConfig(drifted) error = %v", err)
	}
	hashDrifted, err := scopeDrifted.Hash()
	if err != nil {
		t.Fatalf("scopeDrifted.Hash() error = %v", err)
	}
	if hashDrifted == hashA {
		t.Fatalf("Bucket 2 change (DropEmptyFieldNames) preserved ScopeHash %s, want different hash", hashDrifted)
	}

	// Mutating v1 schema fields (ExcludeCollections, RenameCollections, AfterBackfillIndexes) must also flip ScopeHash,
	// while mutating Bucket 3 MaxQps must NOT flip ScopeHash.
	cfgB.DropEmptyFieldNames = false
	cfgB.BackfillRampUp.MaxQps = 25000
	_, scopeWithMaxQps, tuningWithMaxQps, err := pipeline.BuildJobConfig(cfgB, pairB)
	if err != nil {
		t.Fatalf("BuildJobConfig(maxQps) error = %v", err)
	}
	if tuningWithMaxQps.BackfillRampUp.MaxQps != 25000 {
		t.Errorf("tuning.BackfillRampUp.MaxQps = %v, want 25000", tuningWithMaxQps.BackfillRampUp.MaxQps)
	}
	hashMaxQps, err := scopeWithMaxQps.Hash()
	if err != nil {
		t.Fatalf("scopeWithMaxQps.Hash() error = %v", err)
	}
	if hashMaxQps != hashA {
		t.Fatalf("Bucket 3 MaxQps changed ScopeHash: %s != %s", hashMaxQps, hashA)
	}

	pairWithV1Scope := pairB
	pairWithV1Scope.Target.ExcludeCollections = []string{"tmp_exports"}
	pairWithV1Scope.Target.RenameCollections = map[string]string{"a_coll": "a_renamed"}
	pairWithV1Scope.Target.AfterBackfillIndexes = []config.IndexSyncConfig{
		{SourceCollection: "a_coll", IndexNames: []string{"idx_after_1"}},
	}
	_, scopeV1, _, err := pipeline.BuildJobConfig(cfgB, pairWithV1Scope)
	if err != nil {
		t.Fatalf("BuildJobConfig(v1 scope) error = %v", err)
	}
	hashV1, err := scopeV1.Hash()
	if err != nil {
		t.Fatalf("scopeV1.Hash() error = %v", err)
	}
	if hashV1 == hashA {
		t.Fatal("v1 Bucket 2 scope fields did not flip ScopeHash")
	}
}

func TestBuildJobConfig_RejectsNilConfigAndInvalidInputsWithoutSecretLeak(t *testing.T) {
	t.Parallel()

	const (
		secretUser = "leak-check-user"
		secretPass = "leak-check-p@ss-999"
		secretQP   = "leak-check-query-token"
	)

	t.Run("nil config", func(t *testing.T) {
		t.Parallel()

		pair := makeTestConfig(1).DatabasePairs[0]
		if _, _, _, err := pipeline.BuildJobConfig(nil, pair); err == nil {
			t.Fatal("BuildJobConfig(nil, pair) error = nil, want non-nil error")
		}
	})

	t.Run("invalid credential-bearing URI never leaks secrets", func(t *testing.T) {
		t.Parallel()

		cfg := makeTestConfig(1)
		pair := cfg.DatabasePairs[0]
		pair.Source.ConnectionString = "mongodb://" + secretUser + ":" + secretPass + "@host.example.com:027017/db?token=" + secretQP

		_, _, _, err := pipeline.BuildJobConfig(cfg, pair)
		if err == nil {
			t.Fatal("BuildJobConfig(invalid URI) error = nil, want non-nil error")
		}
		msg := err.Error()
		for _, sentinel := range []string{secretUser, secretPass, secretQP} {
			if strings.Contains(msg, sentinel) {
				t.Errorf("BuildJobConfig() error %q leaked sentinel %q", msg, sentinel)
			}
		}
	})

	t.Run("invalid Bucket 2 scope rejected", func(t *testing.T) {
		t.Parallel()

		cfg := makeTestConfig(1)
		cfg.FullDocumentMode = "bogusMode"
		pair := cfg.DatabasePairs[0]

		if _, _, _, err := pipeline.BuildJobConfig(cfg, pair); err == nil {
			t.Fatal("BuildJobConfig(invalid FullDocumentMode) error = nil, want non-nil error")
		}
	})
}
