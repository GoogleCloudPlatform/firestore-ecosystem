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

package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeSecretFile(t *testing.T, dir, name, uri string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(uri+"\n"), 0o600); err != nil {
		t.Fatalf("write secret file %s: %v", name, err)
	}
	return p
}

func TestLoadConfigV1_MinimalQuickstartYAML(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	writeSecretFile(t, dir, "src_uri", "mongodb+srv://user:secret@cluster0.example.mongodb.net/?retryWrites=true")
	dstPath := writeSecretFile(t, dir, "dst_uri", "mongodb://fsuser:fspass@target.firestore.goog:443/orders-db?tls=true&authMechanism=SCRAM-SHA-256")

	yamlText := `
$schema: ./schemas/firesync-config.v1.schema.json
schemaVersion: 1
schema:
  stateDir: ./.firesync
  databasePairs:
    - source:
        connectionStringFile: ./src_uri
        database: orders
      target:
        connectionStringFile: ` + dstPath + `
        database: orders-db
      collections:
        exclude:
          - tmp_exports
          - audit_archive
`
	cfgPath := filepath.Join(dir, "firesync_config.yaml")
	if err := os.WriteFile(cfgPath, []byte(yamlText), 0o600); err != nil {
		t.Fatalf("write yaml config: %v", err)
	}

	cfg, err := LoadConfig(cfgPath)
	if err != nil {
		t.Fatalf("LoadConfig(minimal YAML) failed: %v", err)
	}
	if cfg.SchemaVersion != SchemaVersionV1 {
		t.Errorf("SchemaVersion = %d, want 1", cfg.SchemaVersion)
	}
	if cfg.StateDir != "./.firesync" {
		t.Errorf("StateDir = %q, want ./.firesync", cfg.StateDir)
	}
	if len(cfg.DatabasePairs) != 1 {
		t.Fatalf("len(DatabasePairs) = %d, want 1", len(cfg.DatabasePairs))
	}
	pair := cfg.DatabasePairs[0]
	if pair.Source.Database != "orders" || !strings.HasPrefix(pair.Source.ConnectionString, "mongodb+srv://user:secret@") {
		t.Errorf("unexpected source: %+v", pair.Source)
	}
	if pair.Target.Database != "orders-db" || !pair.Target.UpsertMode || pair.Target.OnDuplicate != OnDuplicateUpsert {
		t.Errorf("unexpected target: %+v", pair.Target)
	}
	if len(pair.Target.ExcludeCollections) != 2 || pair.Target.ExcludeCollections[0] != "tmp_exports" {
		t.Errorf("ExcludeCollections = %v, want [tmp_exports audit_archive]", pair.Target.ExcludeCollections)
	}
	if !cfg.RetryConfig.ConvertInvalidIds {
		t.Error("expected default ConvertInvalidIds=true when transforms omitted")
	}
	if cfg.FullDocumentMode != FullDocumentModeUpdateLookup {
		t.Errorf("FullDocumentMode = %q, want updateLookup", cfg.FullDocumentMode)
	}
}

func TestLoadConfigV1_FullConfigYAMLAndJSONRoundTrip(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	fullYAML := `
$schema: ./schemas/firesync-config.v1.schema.json
schemaVersion: 1
schema:
  stateDir: ./state-custom
  databasePairs:
    - source:
        connectionString: mongodb+srv://u:p@src.example.mongodb.net/?readPreference=secondary
        database: orders
      target:
        connectionString: mongodb://u:p@dst.firestore.goog:443/orders-db?tls=true
        database: orders-db
        onDuplicate: upsert
      collections:
        include: [customers, orders, tmp_exports]
        exclude: [tmp_exports]
        rename:
          customers: app_customers
      indexes:
        include:
          - collection: customers
            name: email_1
            key: {email: 1}
            unique: true
            buildTiming: beforeBackfill
          - collection: orders
            name: customer_id_1_created_at_-1
            key:
              customer_id: 1
              created_at: -1
            sparse: true
            buildTiming: afterBackfill
          - collection: orders
            name: manual_idx
            key: {sku: 1}
            buildTiming: manual
          - collection: orders
            name: expires_at_1
            key: {expires_at: 1}
            expireAfterSeconds: 7776000
            buildTiming: afterBackfill
  transforms:
    documentId:
      unsupportedType:
        action: dlq
    fields:
      emptyFieldName:
        action: drop
      longNestedFieldName:
        maxLength: 1000
        action: stringify_parent
indexes:
  concurrency: 2
backfill:
  runner: local
  local:
    workers: 16
    readBatchSize: 4096
    writeBatchSize: 64
    maxReadPartitions: 12
    idTypeForPartition: mixed
    concurrentCollections: 2
    channelBufferSize: 16
    parallelReadsEnabled: true
    maxBackfillSplits: 256
    minDocsPerPartition: 5000
    minDocsForParallelReads: 25000
    sampleSize: 2048
    workersPerPartition: 4
    rampUp:
      enabled: true
      strategy: adaptive
      startQps: 2000
      maxQps: 50000
      rampRatePerMin: 10000
cdc:
  streamPartitions: 4
  readBatchSize: 4096
  writeBatchSize: 64
  workers: 16
  flushIntervalMs: 250
  forceOrderedOperations: true
  groupOpsByDistinctId: true
  fullDocumentMode: required
  incomingQueueSize: 2048
  processingQueueSize: 512
  checkpoint:
    saveThreshold: 100000
    intervalMinutes: 3
retry:
  maxRetries: 8
  baseDelayMs: 200
  maxDelayMs: 10000
  enableBatchSplitting: true
  minBatchSize: 8
targetPool:
  minSize: 64
  maxSize: 512
  maxConnIdleSeconds: 120
logging:
  level: debug
  file: /tmp/firesync.log
  statsIntervalMinutes: 2
verify:
  enabled: false
  sampleSize: 5000
telemetry:
  httpAddr: 127.0.0.1:9090
`
	yamlPath := filepath.Join(dir, "full.yaml")
	if err := os.WriteFile(yamlPath, []byte(fullYAML), 0o600); err != nil {
		t.Fatalf("write full yaml: %v", err)
	}

	v1, cfg, err := LoadConfigV1(yamlPath)
	if err != nil {
		t.Fatalf("LoadConfigV1(full YAML) failed: %v", err)
	}

	// Verify ordered compound index key preserved.
	compIdx := v1.Schema.DatabasePairs[0].Indexes.Include[1]
	if len(compIdx.Key) != 2 || compIdx.Key[0].Field != "customer_id" || compIdx.Key[0].Value != 1 ||
		compIdx.Key[1].Field != "created_at" || compIdx.Key[1].Value != -1 {
		t.Fatalf("compound index key order not preserved: %+v", compIdx.Key)
	}

	// Verify JSON round-trip preserves compound index key order and identical runtime fields.
	jsonBytes, err := MarshalConfigV1JSON(v1)
	if err != nil {
		t.Fatalf("MarshalConfigV1JSON: %v", err)
	}
	if !strings.Contains(string(jsonBytes), `"key": {"customer_id":1,"created_at":-1}`) &&
		!strings.Contains(string(jsonBytes), `"customer_id": 1`) {
		t.Errorf("JSON output missing ordered compound key:\n%s", string(jsonBytes))
	}
	jsonPath := filepath.Join(dir, "full.json")
	if err := os.WriteFile(jsonPath, jsonBytes, 0o600); err != nil {
		t.Fatalf("write full json: %v", err)
	}
	v1FromJSON, cfgFromJSON, err := LoadConfigV1(jsonPath)
	if err != nil {
		t.Fatalf("LoadConfigV1(full JSON) failed: %v", err)
	}
	compIdxJSON := v1FromJSON.Schema.DatabasePairs[0].Indexes.Include[1]
	if len(compIdxJSON.Key) != 2 || compIdxJSON.Key[0].Field != "customer_id" || compIdxJSON.Key[1].Field != "created_at" {
		t.Errorf("JSON round-trip lost compound index key order: %+v", compIdxJSON.Key)
	}

	// Verify runtime Config translation.
	for _, tc := range []struct {
		name string
		c    *Config
	}{
		{"yaml", cfg},
		{"json", cfgFromJSON},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := tc.c
			if c.RetryConfig.ConvertInvalidIds {
				t.Error("expected ConvertInvalidIds=false when unsupportedType.action=dlq")
			}
			if !c.DropEmptyFieldNames || !c.ConvertLongFieldNamesInNestedDocs {
				t.Error("expected dropEmptyFieldNames and convertLongFieldNamesInNestedDocs true")
			}
			if c.IndexConcurrency != 2 || c.InitialMigrationWorkers != 16 || c.MaxReadPartitions != 12 {
				t.Errorf("unexpected backfill/index tuning: idx=%d workers=%d parts=%d", c.IndexConcurrency, c.InitialMigrationWorkers, c.MaxReadPartitions)
			}
			if c.BackfillRampUp.MaxQps != 50000 || c.BackfillRampUp.StartQps != 2000 {
				t.Errorf("unexpected rampUp: %+v", c.BackfillRampUp)
			}
			if c.IncrementalStreamPartitions != 4 || c.FullDocumentMode != FullDocumentModeRequired || !c.ForceOrderedOperations {
				t.Errorf("unexpected CDC config: parts=%d fdm=%q ordered=%v", c.IncrementalStreamPartitions, c.FullDocumentMode, c.ForceOrderedOperations)
			}
			if c.SaveThreshold != 100000 || c.CheckpointIntervalMinutes != 3 || c.StatsIntervalMinutes != 2 {
				t.Errorf("unexpected checkpoint/stats: save=%d ckpt=%d stats=%d", c.SaveThreshold, c.CheckpointIntervalMinutes, c.StatsIntervalMinutes)
			}
			if c.Logging.Level != "debug" || c.Logging.File != "/tmp/firesync.log" {
				t.Errorf("unexpected logging: %+v", c.Logging)
			}
			if c.Verify.Enabled || c.Verify.SampleSize != 5000 {
				t.Errorf("unexpected verify: %+v", c.Verify)
			}
			// Exclude wins over include: tmp_exports excluded; customers renamed to app_customers.
			colls := c.DatabasePairs[0].Target.Collections
			if len(colls) != 2 {
				t.Fatalf("Collections = %+v, want 2 (customers->app_customers, orders)", colls)
			}
			if colls[0].SourceCollection != "customers" || colls[0].TargetCollection != "app_customers" {
				t.Errorf("unexpected first collection: %+v", colls[0])
			}
			if !c.DatabasePairs[0].Target.UpsertMode || c.DatabasePairs[0].Target.OnDuplicate != OnDuplicateUpsert {
				t.Errorf("unexpected onDuplicate: upsert=%v onDup=%q", c.DatabasePairs[0].Target.UpsertMode, c.DatabasePairs[0].Target.OnDuplicate)
			}
			// Only beforeBackfill indexes appear in Target.Indexes; afterBackfill indexes appear in Target.AfterBackfillIndexes; manual indexes are skipped.
			beforeIdxs := c.DatabasePairs[0].Target.Indexes
			if len(beforeIdxs) != 1 || beforeIdxs[0].SourceCollection != "customers" || len(beforeIdxs[0].IndexNames) != 1 || beforeIdxs[0].IndexNames[0] != "email_1" {
				t.Errorf("Target.Indexes = %+v, want only customers.email_1", beforeIdxs)
			}
			afterIdxs := c.DatabasePairs[0].Target.AfterBackfillIndexes
			if len(afterIdxs) != 1 || afterIdxs[0].SourceCollection != "orders" || len(afterIdxs[0].IndexNames) != 2 ||
				afterIdxs[0].IndexNames[0] != "customer_id_1_created_at_-1" || afterIdxs[0].IndexNames[1] != "expires_at_1" {
				t.Errorf("Target.AfterBackfillIndexes = %+v, want orders.[customer_id_1_created_at_-1 expires_at_1]", afterIdxs)
			}
		})
	}
}

func TestLoadConfigV1_ValidationErrors(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	plainSecret := writeSecretFile(t, dir, "plain_uri", "mongodb://localhost:27017/")
	emptySecret := writeSecretFile(t, dir, "empty_uri", "   \n")
	multilineSecret := writeSecretFile(t, dir, "multiline_uri", "mongodb://a:27017/?tls=true\nextra-line")

	cases := []struct {
		name    string
		content string
		wantErr string
	}{
		{
			name:    "yaml_missing_schemaVersion",
			content: "schema:\n  databasePairs: []\n",
			wantErr: "missing required schemaVersion",
		},
		{
			name:    "unsupported_schemaVersion_2",
			content: "schemaVersion: 2\nschema:\n  databasePairs: []\n",
			wantErr: "unsupported schemaVersion 2",
		},
		{
			name:    "non_integer_schemaVersion",
			content: "schemaVersion: \"1\"\nschema:\n  databasePairs: []\n",
			wantErr: "schemaVersion must be an integer",
		},
		{
			name: "multi_document_yaml",
			content: `schemaVersion: 1
schema:
  databasePairs:
    - source: {connectionString: "mongodb://a:27017/?tls=true", database: a}
      target: {connectionString: "mongodb://b:27017/?tls=true", database: b}
---
schemaVersion: 1
`,
			wantErr: "single YAML/JSON document",
		},
		{
			name: "unknown_field_rejected",
			content: `schemaVersion: 1
unknownTopLevel: true
schema:
  databasePairs:
    - source: {connectionString: "mongodb://a:27017/?tls=true", database: a}
      target: {connectionString: "mongodb://b:27017/?tls=true", database: b}
`,
			wantErr: "unrecognized or invalid fields",
		},
		{
			name: "two_database_pairs_rejected_in_v1",
			content: `schemaVersion: 1
schema:
  databasePairs:
    - source: {connectionString: "mongodb://a:27017/?tls=true", database: a}
      target: {connectionString: "mongodb://b:27017/?tls=true", database: b}
    - source: {connectionString: "mongodb://a:27017/?tls=true", database: c}
      target: {connectionString: "mongodb://b:27017/?tls=true", database: d}
`,
			wantErr: "supports exactly 1 entry",
		},
		{
			name: "both_connectionString_and_file_rejected",
			content: `schemaVersion: 1
schema:
  databasePairs:
    - source:
        connectionString: "mongodb://a:27017/?tls=true"
        connectionStringFile: "/run/secrets/src"
        database: a
      target:
        connectionString: "mongodb://b:27017/?tls=true"
        database: b
`,
			wantErr: "not both",
		},
		{
			name: "syncAll_and_include_mutually_exclusive",
			content: `schemaVersion: 1
schema:
  databasePairs:
    - source: {connectionString: "mongodb://a:27017/?tls=true", database: a}
      target: {connectionString: "mongodb://b:27017/?tls=true", database: b}
      indexes:
        syncAll: true
        include:
          - collection: orders
            name: email_1
            key: {email: 1}
            buildTiming: afterBackfill
`,
			wantErr: "cannot specify both syncAll",
		},
		{
			name: "dataflow_runner_rejected_until_implemented",
			content: `schemaVersion: 1
schema:
  databasePairs:
    - source: {connectionString: "mongodb://a:27017/?tls=true", database: a}
      target: {connectionString: "mongodb://b:27017/?tls=true", database: b}
backfill:
  runner: dataflow
`,
			wantErr: "not yet supported",
		},
		{
			name: "reserved_preserveOriginalField_rejected",
			content: `schemaVersion: 1
schema:
  databasePairs:
    - source: {connectionString: "mongodb://a:27017/?tls=true", database: a}
      target: {connectionString: "mongodb://b:27017/?tls=true", database: b}
  transforms:
    documentId:
      preserveOriginalField: "__source_id__"
`,
			wantErr: "Firestore-reserved",
		},
		{
			name: "startQps_exceeds_maxQps",
			content: `schemaVersion: 1
schema:
  databasePairs:
    - source: {connectionString: "mongodb://a:27017/?tls=true", database: a}
      target: {connectionString: "mongodb://b:27017/?tls=true", database: b}
backfill:
  local:
    rampUp:
      enabled: true
      startQps: 6000
      maxQps: 5000
`,
			wantErr: "cannot exceed maxQps",
		},
		{
			name:    "plaintext_secret_file_rejected_by_tls_policy",
			content: "schemaVersion: 1\nschema:\n  databasePairs:\n    - source: {connectionStringFile: " + plainSecret + ", database: a}\n      target: {connectionString: \"mongodb://b:27017/?tls=true\", database: b}\n",
			wantErr: "transport security policy",
		},
		{
			name:    "empty_secret_file_rejected",
			content: "schemaVersion: 1\nschema:\n  databasePairs:\n    - source: {connectionStringFile: " + emptySecret + ", database: a}\n      target: {connectionString: \"mongodb://b:27017/?tls=true\", database: b}\n",
			wantErr: "is empty",
		},
		{
			name: "rename_target_collision_rejected",
			content: `schemaVersion: 1
schema:
  databasePairs:
    - source: {connectionString: "mongodb://a:27017/?tls=true", database: a}
      target: {connectionString: "mongodb://b:27017/?tls=true", database: b}
      collections:
        include: [a, b]
        rename:
          a: b
`,
			wantErr: "maps both",
		},
		{
			name: "include_fully_excluded_rejected",
			content: `schemaVersion: 1
schema:
  databasePairs:
    - source: {connectionString: "mongodb://a:27017/?tls=true", database: a}
      target: {connectionString: "mongodb://b:27017/?tls=true", database: b}
      collections:
        include: [a, b]
        exclude: [a, b]
`,
			wantErr: "excludes all collections listed in include",
		},
		{
			name: "gcs_stateDir_rejected_until_implemented",
			content: `schemaVersion: 1
schema:
  stateDir: gs://my-bucket/firesync
  databasePairs:
    - source: {connectionString: "mongodb://a:27017/?tls=true", database: a}
      target: {connectionString: "mongodb://b:27017/?tls=true", database: b}
`,
			wantErr: "GCS schema.stateDir",
		},
		{
			name: "onDuplicate_skip_rejected_until_implemented",
			content: `schemaVersion: 1
schema:
  databasePairs:
    - source: {connectionString: "mongodb://a:27017/?tls=true", database: a}
      target: {connectionString: "mongodb://b:27017/?tls=true", database: b, onDuplicate: skip}
`,
			wantErr: "target.onDuplicate \"skip\" is not yet supported",
		},
		{
			name: "onDuplicate_dlq_rejected_until_implemented",
			content: `schemaVersion: 1
schema:
  databasePairs:
    - source: {connectionString: "mongodb://a:27017/?tls=true", database: a}
      target: {connectionString: "mongodb://b:27017/?tls=true", database: b, onDuplicate: dlq}
`,
			wantErr: "target.onDuplicate \"dlq\" is not yet supported",
		},
		{
			name: "verify_enabled_rejected_until_implemented",
			content: `schemaVersion: 1
schema:
  databasePairs:
    - source: {connectionString: "mongodb://a:27017/?tls=true", database: a}
      target: {connectionString: "mongodb://b:27017/?tls=true", database: b}
verify:
  enabled: true
`,
			wantErr: "verify.enabled: true is not yet supported",
		},
		{
			name: "preserveOriginalField_rejected_until_implemented",
			content: `schemaVersion: 1
schema:
  databasePairs:
    - source: {connectionString: "mongodb://a:27017/?tls=true", database: a}
      target: {connectionString: "mongodb://b:27017/?tls=true", database: b}
  transforms:
    documentId:
      preserveOriginalField: _firesync_source_id
`,
			wantErr: "preserveOriginalField is not yet supported",
		},
		{
			name: "unsupportedType_hash_sha256_rejected_until_implemented",
			content: `schemaVersion: 1
schema:
  databasePairs:
    - source: {connectionString: "mongodb://a:27017/?tls=true", database: a}
      target: {connectionString: "mongodb://b:27017/?tls=true", database: b}
  transforms:
    documentId:
      unsupportedType:
        action: hash_sha256
`,
			wantErr: "unsupportedType.action \"hash_sha256\" is not yet supported",
		},
		{
			name: "unsupportedType_custom_prefix_rejected_until_implemented",
			content: `schemaVersion: 1
schema:
  databasePairs:
    - source: {connectionString: "mongodb://a:27017/?tls=true", database: a}
      target: {connectionString: "mongodb://b:27017/?tls=true", database: b}
  transforms:
    documentId:
      unsupportedType:
        action: stringify
        prefix: "_custom:"
`,
			wantErr: "unsupportedType.prefix \"_custom:\" is not yet supported",
		},
		{
			name: "oversized_id_transform_rejected_until_implemented",
			content: `schemaVersion: 1
schema:
  databasePairs:
    - source: {connectionString: "mongodb://a:27017/?tls=true", database: a}
      target: {connectionString: "mongodb://b:27017/?tls=true", database: b}
  transforms:
    documentId:
      oversized:
        maxBytes: 1500
        action: hash_sha256
`,
			wantErr: "documentId.oversized is not yet supported",
		},
		{
			name: "reserved_id_transform_rejected_until_implemented",
			content: `schemaVersion: 1
schema:
  databasePairs:
    - source: {connectionString: "mongodb://a:27017/?tls=true", database: a}
      target: {connectionString: "mongodb://b:27017/?tls=true", database: b}
  transforms:
    documentId:
      reserved:
        action: prefix
`,
			wantErr: "documentId.reserved is not yet supported",
		},
		{
			name: "emptyFieldName_fail_rejected_until_implemented",
			content: `schemaVersion: 1
schema:
  databasePairs:
    - source: {connectionString: "mongodb://a:27017/?tls=true", database: a}
      target: {connectionString: "mongodb://b:27017/?tls=true", database: b}
  transforms:
    fields:
      emptyFieldName:
        action: fail
`,
			wantErr: "emptyFieldName.action \"fail\" is not yet supported",
		},
		{
			name: "longNestedFieldName_custom_maxLength_rejected_until_implemented",
			content: `schemaVersion: 1
schema:
  databasePairs:
    - source: {connectionString: "mongodb://a:27017/?tls=true", database: a}
      target: {connectionString: "mongodb://b:27017/?tls=true", database: b}
  transforms:
    fields:
      longNestedFieldName:
        maxLength: 500
        action: stringify_parent
`,
			wantErr: "longNestedFieldName.maxLength 500 is not yet supported",
		},
		{
			name: "longNestedFieldName_fail_rejected_until_implemented",
			content: `schemaVersion: 1
schema:
  databasePairs:
    - source: {connectionString: "mongodb://a:27017/?tls=true", database: a}
      target: {connectionString: "mongodb://b:27017/?tls=true", database: b}
  transforms:
    fields:
      longNestedFieldName:
        action: fail
`,
			wantErr: "longNestedFieldName.action \"fail\" is not yet supported",
		},
		{
			name:    "multiline_secret_file_rejected",
			content: "schemaVersion: 1\nschema:\n  databasePairs:\n    - source: {connectionStringFile: " + multilineSecret + ", database: a}\n      target: {connectionString: \"mongodb://b:27017/?tls=true\", database: b}\n",
			wantErr: "must contain a single-line URI",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(dir, tc.name+".yaml")
			if err := os.WriteFile(p, []byte(tc.content), 0o600); err != nil {
				t.Fatalf("write %s: %v", p, err)
			}
			_, err := LoadConfig(p)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("LoadConfig(%s) error = %v, want substring %q", tc.name, err, tc.wantErr)
			}
		})
	}
}

func TestLoadConfigV1Raw_DoesNotReadExternalSecretFiles(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	yamlPath := filepath.Join(dir, "starter.yaml")
	content := `schemaVersion: 1
schema:
  databasePairs:
    - source:
        connectionStringFile: /nonexistent/path/source_mongo_uri
        database: orders
      target:
        connectionStringFile: /nonexistent/path/target_firestore_uri
        database: orders-db
`
	if err := os.WriteFile(yamlPath, []byte(content), 0o600); err != nil {
		t.Fatalf("write yaml: %v", err)
	}
	v1, isYAML, err := LoadConfigV1Raw(yamlPath)
	if err != nil {
		t.Fatalf("LoadConfigV1Raw() error = %v, want nil", err)
	}
	if !isYAML || v1 == nil || v1.Schema.DatabasePairs[0].Source.ConnectionStringFile != "/nonexistent/path/source_mongo_uri" {
		t.Errorf("unexpected LoadConfigV1Raw result: isYAML=%v v1=%+v", isYAML, v1)
	}

	// Legacy unversioned JSON must return (nil, false, nil).
	legacyPath := filepath.Join(dir, "legacy.json")
	legacyJSON := `{"databasePairs":[{"source":{"connectionString":"mongodb://a:27017/?tls=true","database":"a"},"target":{"connectionString":"mongodb://b:27017/?tls=true","database":"b"}}]}`
	if err := os.WriteFile(legacyPath, []byte(legacyJSON), 0o600); err != nil {
		t.Fatalf("write legacy json: %v", err)
	}
	gotV1, gotYAML, err := LoadConfigV1Raw(legacyPath)
	if err != nil || gotV1 != nil || gotYAML {
		t.Errorf("LoadConfigV1Raw(legacy) = (%v, %v, %v), want (nil, false, nil)", gotV1, gotYAML, err)
	}
}

func TestLoadConfigV1RawWithOptions_TransportOverride(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	yamlPath := filepath.Join(dir, "insecure.yaml")
	content := `schemaVersion: 1
allowInsecureTransport: true
schema:
  databasePairs:
    - source:
        connectionString: mongodb://localhost:27017/
        database: orders
      target:
        connectionString: mongodb://localhost:27018/
        database: orders-db
`
	if err := os.WriteFile(yamlPath, []byte(content), 0o600); err != nil {
		t.Fatalf("write yaml: %v", err)
	}

	// Default honors allowInsecureTransport: true from file.
	v1, isYAML, err := LoadConfigV1RawWithOptions(yamlPath, LoadOptions{})
	if err != nil || !isYAML || v1 == nil || !v1.AllowInsecureTransport {
		t.Fatalf("LoadConfigV1RawWithOptions(default) = (%v, %v, %v), want valid v1", v1, isYAML, err)
	}

	// Explicit AllowInsecureTransport: false must reject plaintext URI even when file sets true.
	falseVal := false
	if _, _, err := LoadConfigV1RawWithOptions(yamlPath, LoadOptions{AllowInsecureTransport: &falseVal}); err == nil || !strings.Contains(err.Error(), "transport security policy") {
		t.Errorf("LoadConfigV1RawWithOptions(false) error = %v, want transport security policy error", err)
	}

	// Explicit AllowInsecureTransport: true must allow plaintext URI when file omits it.
	noFlagPath := filepath.Join(dir, "noflag.yaml")
	noFlagContent := strings.Replace(content, "allowInsecureTransport: true\n", "", 1)
	if err := os.WriteFile(noFlagPath, []byte(noFlagContent), 0o600); err != nil {
		t.Fatalf("write noflag yaml: %v", err)
	}
	trueVal := true
	v1True, isYAMLTrue, err := LoadConfigV1RawWithOptions(noFlagPath, LoadOptions{AllowInsecureTransport: &trueVal})
	if err != nil || !isYAMLTrue || v1True == nil || !v1True.AllowInsecureTransport {
		t.Errorf("LoadConfigV1RawWithOptions(true) = (%v, %v, %v), want allowed v1", v1True, isYAMLTrue, err)
	}
}

func TestSampleConfigYAMLAndV1JSONSchema(t *testing.T) {
	t.Parallel()

	sampleRaw, err := os.ReadFile(filepath.Join("..", "..", "sample_config.yaml"))
	if err != nil {
		t.Fatalf("read sample_config.yaml: %v", err)
	}
	v1, err := ParseConfigV1Bytes(sampleRaw, LoadOptions{})
	if err != nil {
		t.Fatalf("ParseConfigV1Bytes(sample_config.yaml) failed: %v", err)
	}
	if v1.SchemaVersion != SchemaVersionV1 || len(v1.Schema.DatabasePairs) != 1 {
		t.Errorf("unexpected sample_config.yaml parsed struct: %+v", v1)
	}

	schemaRaw, err := os.ReadFile(filepath.Join("..", "..", "schemas", "firesync-config.v1.schema.json"))
	if err != nil {
		t.Fatalf("read firesync-config.v1.schema.json: %v", err)
	}
	var parsedSchema map[string]any
	if err := json.Unmarshal(schemaRaw, &parsedSchema); err != nil {
		t.Fatalf("invalid JSON in firesync-config.v1.schema.json: %v", err)
	}
	if parsedSchema["title"] != "FireSync v1 Config" {
		t.Errorf("unexpected JSON schema title: %v", parsedSchema["title"])
	}
}

func TestLoadConfig_RFC8259JSONEscapesAndSurrogatePairs(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()

	// 1. Legacy unversioned JSON with RFC 8259 \/ escapes and UTF-16 surrogate pair in collection name.
	legacyPath := filepath.Join(dir, "legacy_rfc8259.json")
	legacyJSON := `{
  "databasePairs": [
    {
      "source": {
        "connectionString": "mongodb:\/\/user:pass@src.example.com:27017\/?tls=true",
        "database": "orders"
      },
      "target": {
        "connectionString": "mongodb:\/\/user:pass@dst.firestore.goog:443\/orders-db?tls=true",
        "database": "orders-db",
        "collections": [
          {"sourceCollection": "items_\uD83D\uDE80", "targetCollection": "items_rocket"}
        ]
      }
    }
  ]
}`
	if err := os.WriteFile(legacyPath, []byte(legacyJSON), 0o600); err != nil {
		t.Fatalf("write legacy RFC 8259 json: %v", err)
	}
	legacyCfg, err := LoadConfig(legacyPath)
	if err != nil {
		t.Fatalf("LoadConfig(legacy RFC 8259 JSON with \\/ and surrogate pair) failed: %v", err)
	}
	if legacyCfg.DatabasePairs[0].Source.ConnectionString != "mongodb://user:pass@src.example.com:27017/?tls=true" {
		t.Errorf("unexpected legacy URI: %q", legacyCfg.DatabasePairs[0].Source.ConnectionString)
	}
	if legacyCfg.DatabasePairs[0].Target.Collections[0].SourceCollection != "items_🚀" {
		t.Errorf("surrogate pair decoded as %q, want items_🚀", legacyCfg.DatabasePairs[0].Target.Collections[0].SourceCollection)
	}

	// 2. schemaVersion: 1 JSON with \/ escapes, surrogate pair, and ordered compound index key (exercises IndexKeySpec.UnmarshalJSON).
	v1Path := filepath.Join(dir, "v1_rfc8259.json")
	v1JSON := `{
  "schemaVersion": 1,
  "schema": {
    "stateDir": ".\/state-json",
    "databasePairs": [
      {
        "source": {
          "connectionString": "mongodb:\/\/user:pass@src.example.com:27017\/?tls=true",
          "database": "orders"
        },
        "target": {
          "connectionString": "mongodb:\/\/user:pass@dst.firestore.goog:443\/orders-db?tls=true",
          "database": "orders-db"
        },
        "collections": {
          "rename": {"items_\uD83D\uDE80": "items_rocket"}
        },
        "indexes": {
          "include": [
            {
              "collection": "orders",
              "name": "b_1_a_-1",
              "key": {"b": 1, "a": -1},
              "buildTiming": "afterBackfill"
            }
          ]
        }
      }
    ]
  }
}`
	if err := os.WriteFile(v1Path, []byte(v1JSON), 0o600); err != nil {
		t.Fatalf("write v1 RFC 8259 json: %v", err)
	}
	v1Raw, isYAML, err := LoadConfigV1Raw(v1Path)
	if err != nil || isYAML || v1Raw == nil {
		t.Fatalf("LoadConfigV1Raw(v1 RFC 8259 JSON) = (v1=%v, isYAML=%v, err=%v)", v1Raw, isYAML, err)
	}
	key := v1Raw.Schema.DatabasePairs[0].Indexes.Include[0].Key
	if len(key) != 2 || key[0].Field != "b" || key[0].Value != 1 || key[1].Field != "a" || key[1].Value != -1 {
		t.Errorf("v1 JSON compound key order not preserved via UnmarshalJSON: %+v", key)
	}
	v1Runtime, err := LoadConfig(v1Path)
	if err != nil {
		t.Fatalf("LoadConfig(v1 RFC 8259 JSON) failed: %v", err)
	}
	if v1Runtime.StateDir != "./state-json" || v1Runtime.DatabasePairs[0].Target.RenameCollections["items_🚀"] != "items_rocket" {
		t.Errorf("unexpected v1 runtime translation: stateDir=%q renames=%v", v1Runtime.StateDir, v1Runtime.DatabasePairs[0].Target.RenameCollections)
	}
}

func TestDatabasePairClone_DeepCopiesAllSlicesAndMaps(t *testing.T) {
	t.Parallel()

	orig := DatabasePair{
		Source: SourceConfig{ConnectionString: "mongodb://src/?tls=true", Database: "src"},
		Target: TargetConfig{
			ConnectionString:     "mongodb://dst/?tls=true",
			Database:             "dst",
			Collections:          []CollectionConfig{{SourceCollection: "a", TargetCollection: "a"}},
			ExcludeCollections:   []string{"tmp"},
			RenameCollections:    map[string]string{"b": "b_new"},
			Indexes:              []IndexSyncConfig{{SourceCollection: "a", IndexNames: []string{"idx1"}}},
			AfterBackfillIndexes: []IndexSyncConfig{{SourceCollection: "a", IndexNames: []string{"idx2"}}},
		},
	}
	cp := orig.Clone()
	cp.Target.Collections[0].TargetCollection = "mutated"
	cp.Target.ExcludeCollections[0] = "mutated"
	cp.Target.RenameCollections["b"] = "mutated"
	cp.Target.Indexes[0].IndexNames[0] = "mutated"
	cp.Target.AfterBackfillIndexes[0].IndexNames[0] = "mutated"

	if orig.Target.Collections[0].TargetCollection != "a" ||
		orig.Target.ExcludeCollections[0] != "tmp" ||
		orig.Target.RenameCollections["b"] != "b_new" ||
		orig.Target.Indexes[0].IndexNames[0] != "idx1" ||
		orig.Target.AfterBackfillIndexes[0].IndexNames[0] != "idx2" {
		t.Errorf("DatabasePair.Clone() aliased original slices/maps: %+v", orig.Target)
	}
}
