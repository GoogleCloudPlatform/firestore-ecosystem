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

package config_test

import (
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/config"
)

const minimalSyncYAML = `syncConfigVersion: 1
spec:
  source:
    connectionStringFile: /secrets/source.uri
    database: src_db
  target:
    connectionStringFile: /secrets/target.uri
    database: (default)
`

func writeTempFile(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write temp file %q: %v", path, err)
	}
	return path
}

func minimalSyncYAMLWithTopLevel(extra string) string {
	extra = strings.Trim(extra, "\n")
	if extra == "" {
		return minimalSyncYAML
	}
	return minimalSyncYAML + extra + "\n"
}

func minimalSyncYAMLWithSpec(specExtra string) string {
	specExtra = strings.Trim(specExtra, "\n")
	if specExtra == "" {
		return minimalSyncYAML
	}
	var b strings.Builder
	b.WriteString(minimalSyncYAML)
	for _, line := range strings.Split(specExtra, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		b.WriteString("  ")
		b.WriteString(line)
		b.WriteByte('\n')
	}
	return b.String()
}

func TestLoadSync_ExampleConfig(t *testing.T) {
	examplePath := filepath.Join("..", "..", "schemas", "example_sync_config.yaml")
	got, err := config.LoadSync(examplePath)
	if err != nil {
		t.Fatalf("LoadSync(%q) failed: %v", examplePath, err)
	}

	want := &config.Config{
		Sync: &config.SyncConfig{
			SyncConfigVersion: 1,
			Spec: config.SyncSpec{
				StateDir: ".firesync",
				Source: config.EndpointConfig{
					ConnectionStringFile: "/run/secrets/source_mongo_uri",
					Database:             "orders",
				},
				Target: config.EndpointConfig{
					ConnectionStringFile: "/run/secrets/target_firestore_uri",
					Database:             "orders-db",
				},
				Collections: config.CollectionsConfig{
					Include: []string{"customers", "orders"},
					Rename:  map[string]string{"customers": "app_customers"},
				},
			},
			Backfill: config.BackfillConfig{
				ConcurrentCollections: 4,
				Read: config.BackfillReadConfig{
					Workers:   8,
					BatchSize: 8192,
				},
				Write: config.BackfillWriteConfig{
					Workers:   16,
					BatchSize: 128,
					RampUp: config.BackfillRampUpConfig{
						Enabled:        true,
						StartQPS:       2000,
						RampRatePerMin: 10000,
					},
				},
			},
			CDC: config.CDCConfig{
				Read: config.CDCReadConfig{
					StreamPartitions: 4,
					BatchSize:        8192,
					FullDocumentMode: "updateLookup",
				},
				Write: config.CDCWriteConfig{
					Workers:   16,
					BatchSize: 128,
				},
			},
			Retry: config.RetryConfig{
				MaxRetries: 5,
			},
			Logging: config.LoggingConfig{
				Level:                "info",
				File:                 "",
				StatsIntervalMinutes: 5,
			},
			Telemetry: config.TelemetryConfig{
				HTTPAddr:         "",
				AllowNonLoopback: false,
				MetricsFile:      "",
			},
		},
	}

	if diff := cmp.Diff(want, got); diff != "" {
		t.Fatalf("LoadSync(%q) mismatch (-want +got):\n%s", examplePath, diff)
	}
}

func TestParseSync_MinimalYAMLDefaults(t *testing.T) {
	raw := `
syncConfigVersion: 1
spec:
  source:
    connectionStringFile: /secrets/source.uri
    database: src_db
  target:
    connectionStringFile: /secrets/target.uri
    database: (default)
`
	got, err := config.ParseSync([]byte(raw))
	if err != nil {
		t.Fatalf("ParseSync minimal YAML failed: %v", err)
	}

	if len(got.Sync.Spec.Collections.Include) != 0 {
		t.Errorf("Collections.Include = %v, want empty", got.Sync.Spec.Collections.Include)
	}

	want := &config.Config{
		Sync: &config.SyncConfig{
			SyncConfigVersion: 1,
			Spec: config.SyncSpec{
				StateDir: ".firesync",
				Source: config.EndpointConfig{
					ConnectionStringFile: "/secrets/source.uri",
					Database:             "src_db",
				},
				Target: config.EndpointConfig{
					ConnectionStringFile: "/secrets/target.uri",
					Database:             "(default)",
				},
			},
			Backfill: config.BackfillConfig{
				ConcurrentCollections: 4,
				Read: config.BackfillReadConfig{
					Workers:   8,
					BatchSize: 8192,
				},
				Write: config.BackfillWriteConfig{
					Workers:   16,
					BatchSize: 128,
					RampUp: config.BackfillRampUpConfig{
						Enabled:        false,
						StartQPS:       2000,
						RampRatePerMin: 10000,
					},
				},
			},
			CDC: config.CDCConfig{
				Read: config.CDCReadConfig{
					StreamPartitions: 1,
					BatchSize:        8192,
					FullDocumentMode: "updateLookup",
				},
				Write: config.CDCWriteConfig{
					Workers:   16,
					BatchSize: 128,
				},
			},
			Retry: config.RetryConfig{
				MaxRetries: 5,
			},
			Logging: config.LoggingConfig{
				Level:                "info",
				File:                 "",
				StatsIntervalMinutes: 5,
			},
			Telemetry: config.TelemetryConfig{},
		},
	}

	if diff := cmp.Diff(want, got); diff != "" {
		t.Fatalf("ParseSync minimal YAML mismatch (-want +got):\n%s", diff)
	}
}

func TestParseSyncAndLoadSync_JSONAndMarshalRoundTrip(t *testing.T) {
	rawJSON := `{
  "$schema": "./sync-config.v1.schema.json",
  "syncConfigVersion": 1,
  "spec": {
    "stateDir": "./custom/state",
    "source": {
      "connectionStringFile": "/secrets/source",
      "database": "orders"
    },
    "target": {
      "connectionStringFile": "/secrets/target",
      "database": "orders-db"
    },
    "collections": {
      "include": ["orders", "customers"],
      "rename": {"customers": "app_customers"}
    }
  },
  "backfill": {
    "concurrentCollections": 2,
    "read": {"workers": 4, "batchSize": 1000},
    "write": {
      "workers": 6,
      "batchSize": 64,
      "rampUp": {"enabled": true, "startQps": 1.5, "rampRatePerMin": 500}
    }
  },
  "cdc": {
    "read": {"streamPartitions": 2, "batchSize": 2048, "fullDocumentMode": "postImage"},
    "write": {"workers": 8, "batchSize": 32}
  },
  "retry": {"maxRetries": 3},
  "logging": {"level": "debug", "file": "sync.log", "statsIntervalMinutes": 2},
  "telemetry": {"httpAddr": "127.0.0.1:9090", "allowNonLoopback": false, "metricsFile": "metrics.json"}
}`

	t.Run("parse and load JSON file", func(t *testing.T) {
		parsed, err := config.ParseSync([]byte(rawJSON))
		if err != nil {
			t.Fatalf("ParseSync JSON failed: %v", err)
		}
		if parsed.Sync.Schema != "./sync-config.v1.schema.json" {
			t.Errorf("Schema = %q, want %q", parsed.Sync.Schema, "./sync-config.v1.schema.json")
		}
		if parsed.Sync.Backfill.Write.RampUp.StartQPS != 1.5 {
			t.Errorf("StartQPS = %v, want 1.5", parsed.Sync.Backfill.Write.RampUp.StartQPS)
		}
		if wantStateDir := filepath.Join("custom", "state"); parsed.Sync.Spec.StateDir != wantStateDir {
			t.Errorf("StateDir = %q, want %q", parsed.Sync.Spec.StateDir, wantStateDir)
		}

		jsonPath := writeTempFile(t, "sync.json", rawJSON)
		loaded, err := config.LoadSync(jsonPath)
		if err != nil {
			t.Fatalf("LoadSync JSON file failed: %v", err)
		}
		if diff := cmp.Diff(parsed, loaded); diff != "" {
			t.Fatalf("LoadSync vs ParseSync JSON mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("marshal populated sync config round-trips cleanly", func(t *testing.T) {
		parsed, err := config.ParseSync([]byte(rawJSON))
		if err != nil {
			t.Fatalf("ParseSync JSON failed: %v", err)
		}
		populatedJSON, err := json.Marshal(parsed.Sync)
		if err != nil {
			t.Fatalf("json.Marshal(populated) failed: %v", err)
		}
		if strings.Contains(string(populatedJSON), "null") {
			t.Fatalf("marshaled populated JSON unexpectedly contains null: %s", populatedJSON)
		}
		roundTripped, err := config.ParseSync(populatedJSON)
		if err != nil {
			t.Fatalf("ParseSync(populatedJSON) failed: %v", err)
		}
		if diff := cmp.Diff(parsed, roundTripped); diff != "" {
			t.Fatalf("populated JSON round-trip mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("marshal minimal sync config omits empty optional fields", func(t *testing.T) {
		minimal, err := config.ParseSync([]byte(minimalSyncYAML))
		if err != nil {
			t.Fatalf("ParseSync minimal failed: %v", err)
		}
		minimalJSON, err := json.Marshal(minimal.Sync)
		if err != nil {
			t.Fatalf("json.Marshal(minimal) failed: %v", err)
		}
		if strings.Contains(string(minimalJSON), "null") {
			t.Fatalf("marshaled minimal JSON unexpectedly contains null: %s", minimalJSON)
		}
		if strings.Contains(string(minimalJSON), `"include"`) || strings.Contains(string(minimalJSON), `"rename"`) || strings.Contains(string(minimalJSON), `"$schema"`) {
			t.Fatalf("marshaled minimal JSON should omit empty optional fields, got: %s", minimalJSON)
		}
		roundTripped, err := config.ParseSync(minimalJSON)
		if err != nil {
			t.Fatalf("ParseSync(minimalJSON) failed: %v", err)
		}
		if diff := cmp.Diff(minimal, roundTripped); diff != "" {
			t.Fatalf("minimal JSON round-trip mismatch (-want +got):\n%s", diff)
		}
	})
}

func TestParseSync_ValidEmptyOptionalSections(t *testing.T) {
	tests := []struct {
		name string
		raw  string
	}{
		{name: "empty collections object", raw: minimalSyncYAMLWithSpec("collections: {}")},
		{name: "empty collections rename map", raw: minimalSyncYAMLWithSpec("collections:\n  rename: {}")},
		{name: "explicit empty collections include slice", raw: minimalSyncYAMLWithSpec("collections:\n  include: []")},
		{name: "empty include slice with rename map", raw: minimalSyncYAMLWithSpec("collections:\n  include: []\n  rename:\n    customers: app_customers")},
		{name: "allowNonLoopback true with empty httpAddr", raw: minimalSyncYAMLWithTopLevel("telemetry:\n  allowNonLoopback: true")},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := config.ParseSync([]byte(tc.raw))
			if err != nil {
				t.Fatalf("ParseSync(%s) failed unexpectedly: %v", tc.name, err)
			}
			if cfg.Sync.Backfill.Read.Workers != 8 {
				t.Errorf("Backfill.Read.Workers = %d, want default 8", cfg.Sync.Backfill.Read.Workers)
			}
			if cfg.Sync.CDC.Read.FullDocumentMode != "updateLookup" {
				t.Errorf("CDC.Read.FullDocumentMode = %q, want default %q", cfg.Sync.CDC.Read.FullDocumentMode, "updateLookup")
			}
			if cfg.Sync.Logging.Level != "info" {
				t.Errorf("Logging.Level = %q, want default %q", cfg.Sync.Logging.Level, "info")
			}
		})
	}
}

func TestParseSync_RejectsInvalidSyntaxAndYAMLConstructs(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		wantErr string
	}{
		{name: "empty input", raw: "", wantErr: "must not be empty"},
		{name: "whitespace only input", raw: "   \n\t\n", wantErr: "must not be empty"},
		{name: "comment only input", raw: "# only a comment\n", wantErr: "must not be empty"},
		{name: "malformed YAML syntax", raw: "syncConfigVersion: [1\n", wantErr: "parse config YAML/JSON"},
		{name: "non-mapping sequence root", raw: "- one\n- two\n", wantErr: "must be a mapping object"},
		{name: "non-mapping scalar root", raw: `"hello"`, wantErr: "must be a mapping object"},
		{name: "multi-document stream", raw: minimalSyncYAMLWithTopLevel("---\nsyncConfigVersion: 1"), wantErr: "multiple YAML documents"},
		{name: "unknown top-level key", raw: minimalSyncYAMLWithTopLevel("extraKey: true"), wantErr: "field extraKey not found"},
		{
			name: "wrong-case top-level key",
			raw: `
SyncConfigVersion: 1
spec:
  source: {connectionStringFile: /a, database: src}
  target: {connectionStringFile: /b, database: dst}
`,
			wantErr: "field SyncConfigVersion not found",
		},
		{
			name: "unknown nested key spec.source.connectionString",
			raw: `
syncConfigVersion: 1
spec:
  source:
    connectionString: mongodb://example.com
    connectionStringFile: /a
    database: src
  target: {connectionStringFile: /b, database: dst}
`,
			wantErr: "field connectionString not found",
		},
		{name: "unknown nested key backfill.read", raw: minimalSyncYAMLWithTopLevel("backfill:\n  read:\n    unknownOption: 1"), wantErr: "field unknownOption not found"},
		{name: "unknown nested key cdc.read", raw: minimalSyncYAMLWithTopLevel("cdc:\n  read:\n    unknownOption: 1"), wantErr: "field unknownOption not found"},
		{
			name: "duplicate key in YAML",
			raw: `
syncConfigVersion: 1
spec:
  source:
    connectionStringFile: /a
    database: src
    database: src2
  target: {connectionStringFile: /b, database: dst}
`,
			wantErr: `spec.source: duplicate key "database"`,
		},
		{name: "duplicate key in JSON", raw: `{"syncConfigVersion":1,"syncConfigVersion":1,"spec":{"source":{"connectionStringFile":"/a","database":"src"},"target":{"connectionStringFile":"/b","database":"dst"}}}`, wantErr: `duplicate key "syncConfigVersion"`},
		{
			name: "anchor and alias on value",
			raw: `
syncConfigVersion: 1
spec:
  source:
    connectionStringFile: &p /a
    database: src
  target:
    connectionStringFile: *p
    database: dst
`,
			wantErr: "YAML anchors are not allowed",
		},
		{
			name: "anchor and alias on mapping key",
			raw: `
syncConfigVersion: 1
spec:
  source:
    &k connectionStringFile: /a
    database: src
  target:
    *k: /b
    database: dst
`,
			wantErr: "YAML anchors are not allowed on keys",
		},
		{
			name: "merge key",
			raw: `
syncConfigVersion: 1
spec:
  source: {connectionStringFile: /a, database: src}
  target:
    <<: {connectionStringFile: /b}
    database: dst
`,
			wantErr: "YAML merge keys (<<) are not allowed",
		},
		{name: "verbatim null tag", raw: minimalSyncYAMLWithTopLevel("logging:\n  file: !<tag:yaml.org,2002:null> \"\""), wantErr: `logging.file: explicit YAML tag "!!null" is not allowed`},
		{
			name: "verbatim merge tag",
			raw: `
syncConfigVersion: 1
spec:
  source: {connectionStringFile: /a, database: src}
  target:
    !<tag:yaml.org,2002:merge> "<<": {connectionStringFile: /b}
    database: dst
`,
			wantErr: `spec.target: explicit YAML tag "!!merge" is not allowed on key`,
		},
		{name: "custom local tag on value", raw: minimalSyncYAMLWithTopLevel("backfill:\n  read:\n    workers: !custom 8"), wantErr: `backfill.read.workers: explicit YAML tag "!custom" is not allowed`},
		{name: "explicit !!int tag on value", raw: minimalSyncYAMLWithTopLevel("backfill:\n  read:\n    workers: !!int \"8\""), wantErr: `backfill.read.workers: explicit YAML tag "!!int" is not allowed`},
		{name: "explicit !!bool tag on value", raw: minimalSyncYAMLWithTopLevel("backfill:\n  write:\n    rampUp:\n      enabled: !!bool \"true\""), wantErr: `backfill.write.rampUp.enabled: explicit YAML tag "!!bool" is not allowed`},
		{name: "explicit !!str tag on value", raw: minimalSyncYAMLWithTopLevel("logging:\n  file: !!str 123"), wantErr: `logging.file: explicit YAML tag "!!str" is not allowed`},
		{name: "explicit !!float tag on value", raw: minimalSyncYAMLWithTopLevel("backfill:\n  write:\n    rampUp:\n      startQps: !!float 010"), wantErr: `backfill.write.rampUp.startQps: explicit YAML tag "!!float" is not allowed`},
		{name: "explicit !!binary tag on value", raw: minimalSyncYAMLWithTopLevel("logging:\n  file: !!binary SGVsbG8="), wantErr: `logging.file: explicit YAML tag "!!binary" is not allowed`},
		{name: "verbatim !!str tag on value", raw: minimalSyncYAMLWithTopLevel("logging:\n  file: !<tag:yaml.org,2002:str> 123"), wantErr: `logging.file: explicit YAML tag "!!str" is not allowed`},
		{name: "verbatim !!str tag on mapping key", raw: minimalSyncYAMLWithTopLevel("retry:\n  !<tag:yaml.org,2002:str> maxRetries: 5"), wantErr: `retry: explicit YAML tag "!!str" is not allowed on key`},
		{name: "explicit YAML null", raw: minimalSyncYAMLWithTopLevel("logging:\n  file: null"), wantErr: "logging.file: null values are not allowed"},
		{name: "explicit JSON null", raw: `{"syncConfigVersion":1,"spec":{"source":{"connectionStringFile":"/a","database":"src"},"target":{"connectionStringFile":"/b","database":"dst"},"collections":null}}`, wantErr: "spec.collections: null values are not allowed"},
		{name: "bare empty YAML key", raw: minimalSyncYAMLWithTopLevel("backfill:"), wantErr: "backfill: null values are not allowed"},
		{name: "non-string mapping key", raw: minimalSyncYAMLWithSpec("collections:\n  rename:\n    123: orders"), wantErr: "spec.collections.rename: mapping keys must be strings"},
		{name: "empty $schema", raw: minimalSyncYAMLWithTopLevel(`$schema: ""`), wantErr: "$schema must not be empty when specified"},
		{name: "struct section given sequence", raw: minimalSyncYAMLWithTopLevel("backfill: []"), wantErr: "backfill: expected mapping object"},
		{name: "rename map given sequence", raw: minimalSyncYAMLWithSpec("collections:\n  rename: []"), wantErr: "spec.collections.rename: expected mapping object"},
		{name: "include slice given mapping", raw: minimalSyncYAMLWithSpec("collections:\n  include: {}"), wantErr: "spec.collections.include: expected array"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := config.ParseSync([]byte(tc.raw))
			if err == nil {
				t.Fatalf("ParseSync(%s) succeeded, want error containing %q", tc.name, tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("ParseSync(%s) error = %q, want substring %q", tc.name, err.Error(), tc.wantErr)
			}
		})
	}

	t.Run("non-UTF-8 input bytes", func(t *testing.T) {
		_, err := config.ParseSync([]byte{0xff, 0xfe})
		if err == nil {
			t.Fatal("ParseSync([]byte{0xff, 0xfe}) succeeded, want UTF-8 error")
		}
		if !strings.Contains(err.Error(), "valid UTF-8") {
			t.Fatalf("ParseSync([]byte{0xff, 0xfe}) error = %q, want substring %q", err.Error(), "valid UTF-8")
		}
	})
}

func TestParseSync_RejectsScalarToStringCoercion(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		wantErr string
	}{
		{name: "logging.file bool", raw: minimalSyncYAMLWithTopLevel("logging:\n  file: false"), wantErr: "logging.file: expected string"},
		{name: "telemetry.metricsFile bool", raw: minimalSyncYAMLWithTopLevel("telemetry:\n  metricsFile: false"), wantErr: "telemetry.metricsFile: expected string"},
		{name: "stateDir integer", raw: minimalSyncYAMLWithSpec("stateDir: 123"), wantErr: "spec.stateDir: expected string"},
		{
			name: "database bool",
			raw: `
syncConfigVersion: 1
spec:
  source: {connectionStringFile: /a, database: true}
  target: {connectionStringFile: /b, database: dst}
`,
			wantErr: "spec.source.database: expected string",
		},
		{
			name: "database YAML timestamp",
			raw: `
syncConfigVersion: 1
spec:
  source: {connectionStringFile: /a, database: 2026-01-01}
  target: {connectionStringFile: /b, database: dst}
`,
			wantErr: "spec.source.database: expected string",
		},
		{name: "collections.include integer item", raw: minimalSyncYAMLWithSpec("collections:\n  include: [123]"), wantErr: "spec.collections.include[0]: expected string"},
		{name: "collections.rename bool value", raw: minimalSyncYAMLWithSpec("collections:\n  rename: {a: false}"), wantErr: "spec.collections.rename.a: expected string"},
		{name: "$schema integer", raw: minimalSyncYAMLWithTopLevel("$schema: 123"), wantErr: "$schema: expected string"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := config.ParseSync([]byte(tc.raw))
			if err == nil {
				t.Fatalf("ParseSync(%s) succeeded, want error containing %q", tc.name, tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("ParseSync(%s) error = %q, want substring %q", tc.name, err.Error(), tc.wantErr)
			}
		})
	}
}

func TestParseSync_RejectsNumericAndBooleanTypeMismatches(t *testing.T) {
	tests := []struct {
		name    string
		extra   string
		wantErr string
	}{
		{name: "workers quoted string", extra: "backfill:\n  read:\n    workers: \"8\"", wantErr: "backfill.read.workers: expected base-10 integer"},
		{name: "workers fractional float", extra: "backfill:\n  read:\n    workers: 8.5", wantErr: "backfill.read.workers: expected base-10 integer"},
		{name: "workers integral float", extra: "backfill:\n  read:\n    workers: 8.0", wantErr: "backfill.read.workers: expected base-10 integer"},
		{name: "workers bool", extra: "backfill:\n  read:\n    workers: true", wantErr: "backfill.read.workers: expected base-10 integer"},
		{name: "workers YAML 1.1 octal", extra: "backfill:\n  read:\n    workers: 010", wantErr: "backfill.read.workers: expected base-10 integer"},
		{name: "workers negative YAML 1.1 octal", extra: "backfill:\n  read:\n    workers: -010", wantErr: "backfill.read.workers: expected base-10 integer"},
		{name: "workers sexagesimal", extra: "backfill:\n  read:\n    workers: 1:30", wantErr: "backfill.read.workers: expected base-10 integer"},
		{name: "workers hex", extra: "backfill:\n  read:\n    workers: 0x10", wantErr: "backfill.read.workers: expected base-10 integer"},
		{name: "workers int64 overflow", extra: "backfill:\n  read:\n    workers: 9223372036854775808", wantErr: "decode config:"},
		{name: "workers huge integer overflow", extra: "backfill:\n  read:\n    workers: 99999999999999999999", wantErr: "backfill.read.workers: expected base-10 integer"},
		{name: "rampUp.enabled quoted string", extra: "backfill:\n  write:\n    rampUp:\n      enabled: \"true\"", wantErr: "backfill.write.rampUp.enabled: expected boolean"},
		{name: "rampUp.enabled integer", extra: "backfill:\n  write:\n    rampUp:\n      enabled: 1", wantErr: "backfill.write.rampUp.enabled: expected boolean"},
		{name: "rampUp.enabled yaml11 yes", extra: "backfill:\n  write:\n    rampUp:\n      enabled: yes", wantErr: "backfill.write.rampUp.enabled: expected boolean"},
		{name: "startQps quoted string", extra: "backfill:\n  write:\n    rampUp:\n      startQps: \"2000\"", wantErr: "backfill.write.rampUp.startQps: expected number"},
		{name: "startQps leading zero integer", extra: "backfill:\n  write:\n    rampUp:\n      startQps: 010", wantErr: "backfill.write.rampUp.startQps: expected base-10 number"},
		{name: "startQps leading zero float 08", extra: "backfill:\n  write:\n    rampUp:\n      startQps: 08", wantErr: "backfill.write.rampUp.startQps: expected base-10 number"},
		{name: "startQps leading zero float 010.5", extra: "backfill:\n  write:\n    rampUp:\n      startQps: 010.5", wantErr: "backfill.write.rampUp.startQps: expected base-10 number"},
		{name: "startQps leading zero float 00.5", extra: "backfill:\n  write:\n    rampUp:\n      startQps: 00.5", wantErr: "backfill.write.rampUp.startQps: expected base-10 number"},
		{name: "startQps underscore float", extra: "backfill:\n  write:\n    rampUp:\n      startQps: 1_000.5", wantErr: "backfill.write.rampUp.startQps: expected base-10 number"},
		{name: "startQps leading zero underscore float", extra: "backfill:\n  write:\n    rampUp:\n      startQps: 0_8", wantErr: "backfill.write.rampUp.startQps: expected base-10 number"},
		{name: "startQps trailing dot float", extra: "backfill:\n  write:\n    rampUp:\n      startQps: 1.", wantErr: "backfill.write.rampUp.startQps: expected base-10 number"},
		{name: "startQps YAML .nan", extra: "backfill:\n  write:\n    rampUp:\n      startQps: .nan", wantErr: "backfill.write.rampUp.startQps: expected base-10 number"},
		{name: "rampRatePerMin YAML .inf", extra: "backfill:\n  write:\n    rampUp:\n      rampRatePerMin: .inf", wantErr: "backfill.write.rampUp.rampRatePerMin: expected base-10 number"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := config.ParseSync([]byte(minimalSyncYAMLWithTopLevel(tc.extra)))
			if err == nil {
				t.Fatalf("ParseSync(%s) succeeded, want error containing %q", tc.name, tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("ParseSync(%s) error = %q, want substring %q", tc.name, err.Error(), tc.wantErr)
			}
		})
	}
}

func TestParseSync_TopLevelAndSpecValidation(t *testing.T) {
	invalid := []struct {
		name    string
		raw     string
		wantErr string
	}{
		{
			name: "missing syncConfigVersion",
			raw: `
spec:
  source: {connectionStringFile: /a, database: src}
  target: {connectionStringFile: /b, database: dst}
`,
			wantErr: "syncConfigVersion must be 1",
		},
		{
			name: "syncConfigVersion 0",
			raw: `
syncConfigVersion: 0
spec:
  source: {connectionStringFile: /a, database: src}
  target: {connectionStringFile: /b, database: dst}
`,
			wantErr: "syncConfigVersion must be 1",
		},
		{
			name: "syncConfigVersion 2",
			raw: `
syncConfigVersion: 2
spec:
  source: {connectionStringFile: /a, database: src}
  target: {connectionStringFile: /b, database: dst}
`,
			wantErr: "syncConfigVersion must be 1",
		},
		{name: "missing spec", raw: `syncConfigVersion: 1`, wantErr: `missing required section "spec"`},
		{
			name: "missing spec.source",
			raw: `
syncConfigVersion: 1
spec:
  target: {connectionStringFile: /b, database: dst}
`,
			wantErr: `missing required section "spec.source"`,
		},
		{
			name: "missing spec.target",
			raw: `
syncConfigVersion: 1
spec:
  source: {connectionStringFile: /a, database: src}
`,
			wantErr: `missing required section "spec.target"`,
		},
		{
			name: "blank source connectionStringFile",
			raw: `
syncConfigVersion: 1
spec:
  source: {connectionStringFile: "   ", database: src}
  target: {connectionStringFile: /b, database: dst}
`,
			wantErr: "spec.source.connectionStringFile must not be empty",
		},
		{
			name: "blank source database",
			raw: `
syncConfigVersion: 1
spec:
  source: {connectionStringFile: /a, database: ""}
  target: {connectionStringFile: /b, database: dst}
`,
			wantErr: "spec.source.database must not be empty",
		},
		{
			name: "blank target connectionStringFile",
			raw: `
syncConfigVersion: 1
spec:
  source: {connectionStringFile: /a, database: src}
  target: {connectionStringFile: "", database: dst}
`,
			wantErr: "spec.target.connectionStringFile must not be empty",
		},
		{
			name: "blank target database",
			raw: `
syncConfigVersion: 1
spec:
  source: {connectionStringFile: /a, database: src}
  target: {connectionStringFile: /b, database: "  "}
`,
			wantErr: "spec.target.database must not be empty",
		},
		{name: "empty stateDir", raw: minimalSyncYAMLWithSpec(`stateDir: ""`), wantErr: "spec.stateDir:"},
		{name: "whitespace stateDir", raw: minimalSyncYAMLWithSpec(`stateDir: "   "`), wantErr: "spec.stateDir:"},
	}

	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			_, err := config.ParseSync([]byte(tc.raw))
			if err == nil {
				t.Fatalf("ParseSync(%s) succeeded, want error containing %q", tc.name, tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("ParseSync(%s) error = %q, want substring %q", tc.name, err.Error(), tc.wantErr)
			}
		})
	}

	t.Run("normalizes relative stateDir", func(t *testing.T) {
		cfg, err := config.ParseSync([]byte(minimalSyncYAMLWithSpec("stateDir: ./run1/sub/")))
		if err != nil {
			t.Fatalf("ParseSync failed: %v", err)
		}
		if want := filepath.Join("run1", "sub"); cfg.Sync.Spec.StateDir != want {
			t.Fatalf("StateDir = %q, want %q", cfg.Sync.Spec.StateDir, want)
		}
	})
}

func TestParseSync_CollectionsValidation(t *testing.T) {
	invalid := []struct {
		name    string
		spec    string
		wantErr string
	}{
		{name: "blank include item", spec: "collections:\n  include: [\"orders\", \"   \"]", wantErr: "spec.collections.include[1] must not be empty"},
		{name: "duplicate include item", spec: "collections:\n  include: [\"orders\", \"orders\"]", wantErr: `duplicate collection "orders"`},
		{name: "blank rename key", spec: "collections:\n  rename: {\"   \": \"orders\"}", wantErr: "spec.collections.rename keys must not be empty"},
		{name: "blank rename value", spec: "collections:\n  rename: {\"orders\": \"\"}", wantErr: `spec.collections.rename["orders"] target must not be empty`},
		{name: "rename key outside non-empty include", spec: "collections:\n  include: [\"orders\"]\n  rename:\n    customers: app_customers", wantErr: `rename key "customers" is not present in spec.collections.include`},
		{name: "explicit rename collision without include", spec: "collections:\n  rename: {a: x, b: x}", wantErr: `target name "x" is claimed by both "a" and "b"`},
		{name: "explicit rename collision with include", spec: "collections:\n  include: [a, b]\n  rename: {a: x, b: x}", wantErr: `target name "x" is claimed by both "a" and "b"`},
		{name: "implicit rename collision with include", spec: "collections:\n  include: [a, b]\n  rename: {a: b}", wantErr: `target name "b" is claimed by both "a" and "b"`},
	}

	for _, tc := range invalid {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			_, err := config.ParseSync([]byte(minimalSyncYAMLWithSpec(tc.spec)))
			if err == nil {
				t.Fatalf("ParseSync(%s) succeeded, want error containing %q", tc.name, tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("ParseSync(%s) error = %q, want substring %q", tc.name, err.Error(), tc.wantErr)
			}
		})
	}

	valid := []struct {
		name string
		spec string
	}{
		{name: "swap rename with include", spec: "collections:\n  include: [a, b]\n  rename: {a: b, b: a}"},
		{name: "swap rename with omitted include", spec: "collections:\n  rename: {a: b, b: a}"},
		{name: "identity rename", spec: "collections:\n  include: [a]\n  rename: {a: a}"},
		{name: "rename with omitted include", spec: "collections:\n  rename: {customers: app_customers}"},
		{name: "rename with empty include", spec: "collections:\n  include: []\n  rename: {customers: app_customers}"},
	}

	for _, tc := range valid {
		t.Run("valid/"+tc.name, func(t *testing.T) {
			if _, err := config.ParseSync([]byte(minimalSyncYAMLWithSpec(tc.spec))); err != nil {
				t.Fatalf("ParseSync(%s) failed unexpectedly: %v", tc.name, err)
			}
		})
	}
}

func TestParseSync_TuningLoggingTelemetryBounds(t *testing.T) {
	invalid := []struct {
		name    string
		extra   string
		wantErr string
	}{
		{name: "backfill.concurrentCollections 0", extra: "backfill:\n  concurrentCollections: 0", wantErr: "backfill.concurrentCollections must be >= 1"},
		{name: "backfill.read.workers -1", extra: "backfill:\n  read:\n    workers: -1", wantErr: "backfill.read.workers must be >= 1"},
		{name: "backfill.read.batchSize 0", extra: "backfill:\n  read:\n    batchSize: 0", wantErr: "backfill.read.batchSize must be >= 1"},
		{name: "backfill.write.workers 0", extra: "backfill:\n  write:\n    workers: 0", wantErr: "backfill.write.workers must be >= 1"},
		{name: "backfill.write.batchSize -1", extra: "backfill:\n  write:\n    batchSize: -1", wantErr: "backfill.write.batchSize must be >= 1"},
		{name: "rampUp.startQps 0 when disabled", extra: "backfill:\n  write:\n    rampUp:\n      enabled: false\n      startQps: 0", wantErr: "backfill.write.rampUp.startQps must be a finite number >= 1"},
		{name: "rampUp.startQps 0.5", extra: "backfill:\n  write:\n    rampUp:\n      startQps: 0.5", wantErr: "backfill.write.rampUp.startQps must be a finite number >= 1"},
		{name: "rampUp.startQps -1.5", extra: "backfill:\n  write:\n    rampUp:\n      startQps: -1.5", wantErr: "backfill.write.rampUp.startQps must be a finite number >= 1"},
		{name: "cdc.read.streamPartitions 0", extra: "cdc:\n  read:\n    streamPartitions: 0", wantErr: "cdc.read.streamPartitions must be >= 1"},
		{name: "cdc.read.batchSize 0", extra: "cdc:\n  read:\n    batchSize: 0", wantErr: "cdc.read.batchSize must be >= 1"},
		{name: "cdc.read.fullDocumentMode invalid", extra: "cdc:\n  read:\n    fullDocumentMode: delta", wantErr: "cdc.read.fullDocumentMode must be"},
		{name: "cdc.write.workers 0", extra: "cdc:\n  write:\n    workers: 0", wantErr: "cdc.write.workers must be >= 1"},
		{name: "cdc.write.batchSize 0", extra: "cdc:\n  write:\n    batchSize: 0", wantErr: "cdc.write.batchSize must be >= 1"},
		{name: "retry.maxRetries 0", extra: "retry:\n  maxRetries: 0", wantErr: "retry.maxRetries must be >= 1"},
		{name: "logging.level invalid", extra: "logging:\n  level: trace", wantErr: "logging.level must be one of"},
		{name: "logging.statsIntervalMinutes 0", extra: "logging:\n  statsIntervalMinutes: 0", wantErr: "logging.statsIntervalMinutes must be >= 1"},
		{name: "logging.file whitespace-only", extra: "logging:\n  file: \"   \"", wantErr: "logging.file must not be whitespace-only"},
		{name: "telemetry.metricsFile whitespace-only", extra: "telemetry:\n  metricsFile: \"   \"", wantErr: "telemetry.metricsFile must not be whitespace-only"},
		{name: "telemetry.httpAddr non-loopback rejected", extra: "telemetry:\n  httpAddr: \"0.0.0.0:9090\"", wantErr: "telemetry.httpAddr:"},
		{name: "telemetry.httpAddr bad port", extra: "telemetry:\n  httpAddr: \"127.0.0.1:99999\"", wantErr: "telemetry.httpAddr:"},
	}

	for _, tc := range invalid {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			_, err := config.ParseSync([]byte(minimalSyncYAMLWithTopLevel(tc.extra)))
			if err == nil {
				t.Fatalf("ParseSync(%s) succeeded, want error containing %q", tc.name, tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("ParseSync(%s) error = %q, want substring %q", tc.name, err.Error(), tc.wantErr)
			}
		})
	}

	valid := []struct {
		name  string
		extra string
	}{
		{name: "postImage", extra: "cdc:\n  read:\n    fullDocumentMode: postImage"},
		{name: "level debug", extra: "logging:\n  level: debug"},
		{name: "level info", extra: "logging:\n  level: info"},
		{name: "level warn", extra: "logging:\n  level: warn"},
		{name: "level error", extra: "logging:\n  level: error"},
		{name: "non-loopback allowed", extra: "telemetry:\n  httpAddr: \"0.0.0.0:9090\"\n  allowNonLoopback: true"},
		{name: "explicit empty file and addr", extra: "logging:\n  file: \"\"\ntelemetry:\n  httpAddr: \"\"\n  metricsFile: \"\""},
	}

	for _, tc := range valid {
		t.Run("valid/"+tc.name, func(t *testing.T) {
			if _, err := config.ParseSync([]byte(minimalSyncYAMLWithTopLevel(tc.extra))); err != nil {
				t.Fatalf("ParseSync(%s) failed unexpectedly: %v", tc.name, err)
			}
		})
	}

	t.Run("valid/scientific notation rampUp values", func(t *testing.T) {
		raw := minimalSyncYAMLWithTopLevel("backfill:\n  write:\n    rampUp:\n      startQps: 1.5e3\n      rampRatePerMin: 2.5e+4")
		cfg, err := config.ParseSync([]byte(raw))
		if err != nil {
			t.Fatalf("ParseSync scientific notation failed: %v", err)
		}
		if got, want := cfg.Sync.Backfill.Write.RampUp.StartQPS, 1500.0; got != want {
			t.Errorf("StartQPS = %v, want %v", got, want)
		}
		if got, want := cfg.Sync.Backfill.Write.RampUp.RampRatePerMin, 25000.0; got != want {
			t.Errorf("RampRatePerMin = %v, want %v", got, want)
		}
	})
}

func TestSyncConfig_EffectiveMetricsFile(t *testing.T) {
	var nilCfg *config.SyncConfig
	if got := nilCfg.EffectiveMetricsFile(false); got != "" {
		t.Errorf("nilCfg.EffectiveMetricsFile(false) = %q, want empty", got)
	}
	if got := nilCfg.EffectiveMetricsFile(true); got != "" {
		t.Errorf("nilCfg.EffectiveMetricsFile(true) = %q, want empty", got)
	}

	defaultCfg := &config.SyncConfig{
		Spec: config.SyncSpec{StateDir: ".firesync"},
	}
	if got, want := defaultCfg.EffectiveMetricsFile(false), filepath.Join(".firesync", "metrics.json"); got != want {
		t.Errorf("defaultCfg.EffectiveMetricsFile(false) = %q, want %q", got, want)
	}
	if got := defaultCfg.EffectiveMetricsFile(true); got != "" {
		t.Errorf("defaultCfg.EffectiveMetricsFile(true) = %q, want empty", got)
	}

	customDirBlankMetrics := &config.SyncConfig{
		Spec:      config.SyncSpec{StateDir: filepath.Join("custom", "state")},
		Telemetry: config.TelemetryConfig{MetricsFile: "   "},
	}
	if got, want := customDirBlankMetrics.EffectiveMetricsFile(false), filepath.Join("custom", "state", "metrics.json"); got != want {
		t.Errorf("customDirBlankMetrics.EffectiveMetricsFile(false) = %q, want %q", got, want)
	}
	if got := customDirBlankMetrics.EffectiveMetricsFile(true); got != "" {
		t.Errorf("customDirBlankMetrics.EffectiveMetricsFile(true) = %q, want empty", got)
	}

	explicitMetrics := &config.SyncConfig{
		Spec:      config.SyncSpec{StateDir: ".firesync"},
		Telemetry: config.TelemetryConfig{MetricsFile: filepath.Join("out", "m.json")},
	}
	if got, want := explicitMetrics.EffectiveMetricsFile(false), filepath.Join("out", "m.json"); got != want {
		t.Errorf("explicitMetrics.EffectiveMetricsFile(false) = %q, want %q", got, want)
	}
	if got, want := explicitMetrics.EffectiveMetricsFile(true), filepath.Join("out", "m.json"); got != want {
		t.Errorf("explicitMetrics.EffectiveMetricsFile(true) = %q, want %q", got, want)
	}
}

func TestLoadSyncAndValidate_ErrorPathsAndNilSafety(t *testing.T) {
	loadCases := []struct {
		name    string
		path    string
		wantErr string
	}{
		{name: "empty path", path: "", wantErr: "config file path must not be empty"},
		{name: "whitespace path", path: "   ", wantErr: "config file path must not be empty"},
		{name: "missing file", path: filepath.Join(t.TempDir(), "missing.yaml"), wantErr: "read config file"},
		{name: "directory path", path: t.TempDir(), wantErr: "read config file"},
	}
	for _, tc := range loadCases {
		t.Run("LoadSync/"+tc.name, func(t *testing.T) {
			_, err := config.LoadSync(tc.path)
			if err == nil {
				t.Fatalf("LoadSync(%q) succeeded, want error containing %q", tc.path, tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("LoadSync(%q) error = %q, want substring %q", tc.path, err.Error(), tc.wantErr)
			}
		})
	}

	t.Run("nil receivers and empty Config", func(t *testing.T) {
		var nilConfig *config.Config
		if err := nilConfig.Validate(); err == nil || !strings.Contains(err.Error(), "config must not be nil") {
			t.Errorf("(*Config)(nil).Validate() = %v, want error containing %q", err, "config must not be nil")
		}
		if err := (&config.Config{}).Validate(); err == nil || !strings.Contains(err.Error(), "no populated sub-configuration") {
			t.Errorf("(&Config{}).Validate() = %v, want error containing %q", err, "no populated sub-configuration")
		}
		var nilSync *config.SyncConfig
		if err := nilSync.Validate(); err == nil || !strings.Contains(err.Error(), "sync config must not be nil") {
			t.Errorf("(*SyncConfig)(nil).Validate() = %v, want error containing %q", err, "sync config must not be nil")
		}
	})

	t.Run("whitespace schema and non-mutating Validate", func(t *testing.T) {
		cfg, err := config.ParseSync([]byte(minimalSyncYAMLWithSpec("stateDir: ./run1/")))
		if err != nil {
			t.Fatalf("ParseSync setup failed: %v", err)
		}
		cfg.Sync.Schema = "   "
		if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "$schema must not be whitespace-only") {
			t.Errorf("Validate() with whitespace-only Schema = %v, want error containing %q", err, "$schema must not be whitespace-only")
		}

		cfg.Sync.Schema = ""
		cfg.Sync.Spec.StateDir = "./uncleaned/"
		if err := cfg.Validate(); err != nil {
			t.Fatalf("Validate() failed unexpectedly: %v", err)
		}
		if cfg.Sync.Spec.StateDir != "./uncleaned/" {
			t.Errorf("Validate() mutated StateDir to %q, want unchanged", cfg.Sync.Spec.StateDir)
		}

		cfg.Sync.Spec.StateDir = "   "
		if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "spec.stateDir:") {
			t.Errorf("Validate() with blank StateDir = %v, want error containing %q", err, "spec.stateDir:")
		}
	})

	nonFiniteCases := []struct {
		name    string
		mutate  func(*config.SyncConfig)
		wantErr string
	}{
		{name: "StartQPS NaN", mutate: func(s *config.SyncConfig) { s.Backfill.Write.RampUp.StartQPS = math.NaN() }, wantErr: "backfill.write.rampUp.startQps must be a finite number >= 1"},
		{name: "StartQPS +Inf", mutate: func(s *config.SyncConfig) { s.Backfill.Write.RampUp.StartQPS = math.Inf(1) }, wantErr: "backfill.write.rampUp.startQps must be a finite number >= 1"},
		{name: "StartQPS -Inf", mutate: func(s *config.SyncConfig) { s.Backfill.Write.RampUp.StartQPS = math.Inf(-1) }, wantErr: "backfill.write.rampUp.startQps must be a finite number >= 1"},
		{name: "RampRatePerMin NaN", mutate: func(s *config.SyncConfig) { s.Backfill.Write.RampUp.RampRatePerMin = math.NaN() }, wantErr: "backfill.write.rampUp.rampRatePerMin must be a finite number >= 1"},
		{name: "RampRatePerMin +Inf", mutate: func(s *config.SyncConfig) { s.Backfill.Write.RampUp.RampRatePerMin = math.Inf(1) }, wantErr: "backfill.write.rampUp.rampRatePerMin must be a finite number >= 1"},
		{name: "RampRatePerMin -Inf", mutate: func(s *config.SyncConfig) { s.Backfill.Write.RampUp.RampRatePerMin = math.Inf(-1) }, wantErr: "backfill.write.rampUp.rampRatePerMin must be a finite number >= 1"},
	}

	for _, tc := range nonFiniteCases {
		t.Run("Validate/"+tc.name, func(t *testing.T) {
			cfg, err := config.ParseSync([]byte(minimalSyncYAML))
			if err != nil {
				t.Fatalf("ParseSync setup failed: %v", err)
			}
			tc.mutate(cfg.Sync)
			err = cfg.Sync.Validate()
			if err == nil {
				t.Fatalf("Validate(%s) succeeded, want error containing %q", tc.name, tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("Validate(%s) error = %q, want substring %q", tc.name, err.Error(), tc.wantErr)
			}
		})
	}
}
