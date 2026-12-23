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
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/state"
)

// TestGetMaxWorkersForLive verifies the calculation of maximum worker counts for different migration and live phases.
// It validates that the worker counts scale properly based on IncrementalWorkerCount, ConcurrentCollections,
// and InitialMigrationWorkers configs.
func TestGetMaxWorkersForLive(t *testing.T) {
	// Arrange: standard initial migration configuration set
	cfg := &Config{
		IncrementalWorkerCount:  8,
		ConcurrentCollections:   4,
		InitialMigrationWorkers: 8,
	}

	// Act & Assert 1: Under cdc-only mode, the initial backfill phase is skipped,
	// so the maximum worker threads should be strictly equal to c.IncrementalWorkerCount (8).
	if maxWorkers := cfg.GetMaxWorkersForLive(ModeCDCOnly); maxWorkers != 8 {
		t.Errorf("Expected GetMaxWorkersForLive(\"cdc-only\") to be 8, got %d", maxWorkers)
	}

	// Act & Assert 2: Under backfill-and-cdc mode, both the initial bulk backfill and live change stream replication run.
	// Max workers should match the peak backfill concurrency (32).
	if maxWorkers := cfg.GetMaxWorkersForLive(ModeBackfillAndCDC); maxWorkers != 32 {
		t.Errorf("Expected GetMaxWorkersForLive(\"backfill-and-cdc\") to be 32, got %d", maxWorkers)
	}

	// Arrange 2: High live worker count edge case where live replication threads exceed backfill peak
	cfg2 := &Config{
		IncrementalWorkerCount:  64,
		ConcurrentCollections:   4,
		InitialMigrationWorkers: 8,
	}

	// Act & Assert 4: Should return IncrementalWorkerCount (64) because it is larger than the backfill peak (32).
	if maxWorkers := cfg2.GetMaxWorkersForLive(ModeBackfillAndCDC); maxWorkers != 64 {
		t.Errorf("Expected GetMaxWorkersForLive(\"backfill-and-cdc\") with large IncrementalWorkerCount to be 64, got %d", maxWorkers)
	}
}

// TestLoadConfigStrict verifies that the JSON configuration parser acts strictly,
// successfully loading correct config keys and returning validation errors on unrecognized fields.
func TestLoadConfigStrict(t *testing.T) {
	// Helper to write a temporary JSON file to disk
	writeTempFile := func(t *testing.T, content string) string {
		tmpFile, err := os.CreateTemp("", "config_test_*.json")
		if err != nil {
			t.Fatalf("Failed to create temp file: %v", err)
		}
		defer tmpFile.Close()
		if _, err := tmpFile.WriteString(content); err != nil {
			t.Fatalf("Failed to write temp file: %v", err)
		}
		return tmpFile.Name()
	}

	// 1. Arrange: perfectly valid JSON configuration schema string
	validJSON := `{
		"databasePairs": [
			{
				"source": {
					"connectionString": "mongodb://localhost:27017?tls=true",
					"database": "source_db"
				},
				"target": {
					"connectionString": "mongodb://localhost:27018?tls=true",
					"database": "target_db"
				}
			}
		],
		"saveThreshold": 150,
		"checkpointIntervalMinutes": 10
	}`
	validFile := writeTempFile(t, validJSON)
	defer os.Remove(validFile)

	// Act: Load configuration from file path
	cfg, err := LoadConfig(validFile)

	// Assert: Verify successful parsing and parameter mappings
	if err != nil {
		t.Errorf("Expected valid config to load successfully, got error: %v", err)
	}
	if cfg.SaveThreshold != 150 {
		t.Errorf("Expected SaveThreshold to be 150, got %d", cfg.SaveThreshold)
	}
	if cfg.CheckpointIntervalMinutes != 10 {
		t.Errorf("Expected CheckpointIntervalMinutes to be 10, got %d", cfg.CheckpointIntervalMinutes)
	}

	// 2. Arrange: invalid JSON configuration containing unrecognized parameter keys
	invalidJSON := `{
		"databasePairs": [
			{
				"source": {
					"connectionString": "mongodb://localhost:27017?tls=true",
					"database": "source_db"
				},
				"target": {
					"connectionString": "mongodb://localhost:27018?tls=true",
					"database": "target_db"
				}
			}
		],
		"unrecognizedFieldKey": "oops",
		"saveThreshold": 150
	}`
	invalidFile := writeTempFile(t, invalidJSON)
	defer os.Remove(invalidFile)

	// Act & Assert: LoadConfig must return a parsing syntax/validation error for unrecognized fields
	_, err = LoadConfig(invalidFile)
	if err == nil {
		t.Error("Expected LoadConfig to fail with unrecognized field key 'unrecognizedFieldKey', but it succeeded without errors")
	}
}

// TestLoadConfigIncrementalStreamPartitions verifies that the partitions count parses correctly and defaults to 1.
func TestLoadConfigIncrementalStreamPartitions(t *testing.T) {
	// Helper to write a temporary JSON file to disk
	writeTempFile := func(t *testing.T, content string) string {
		tmpFile, err := os.CreateTemp("", "config_partitions_test_*.json")
		if err != nil {
			t.Fatalf("Failed to create temp file: %v", err)
		}
		defer tmpFile.Close()
		if _, err := tmpFile.WriteString(content); err != nil {
			t.Fatalf("Failed to write temp file: %v", err)
		}
		return tmpFile.Name()
	}

	// Case 1: Arrange JSON config missing incrementalStreamPartitions parameter (default trigger check)
	json1 := `{
		"databasePairs": [
			{
				"source": { "connectionString": "mongodb://localhost:27017?tls=true", "database": "db" },
				"target": { "connectionString": "mongodb://localhost:27018?tls=true", "database": "db" }
			}
		]
	}`
	file1 := writeTempFile(t, json1)
	defer os.Remove(file1)

	// Act: Load configuration
	cfg1, err := LoadConfig(file1)
	if err != nil {
		t.Fatalf("failed to load config: %v", err)
	}

	// Assert: IncrementalStreamPartitions must default to exactly 1
	if cfg1.IncrementalStreamPartitions != 1 {
		t.Errorf("Expected default IncrementalStreamPartitions to be 1, got %d", cfg1.IncrementalStreamPartitions)
	}

	// Case 2: Arrange JSON config specifying custom incrementalStreamPartitions parameter count
	json2 := `{
		"databasePairs": [
			{
				"source": { "connectionString": "mongodb://localhost:27017?tls=true", "database": "db" },
				"target": { "connectionString": "mongodb://localhost:27018?tls=true", "database": "db" }
			}
		],
		"incrementalStreamPartitions": 4
	}`
	file2 := writeTempFile(t, json2)
	defer os.Remove(file2)

	// Act: Load configuration
	cfg2, err := LoadConfig(file2)
	if err != nil {
		t.Fatalf("failed to load config: %v", err)
	}

	// Assert: IncrementalStreamPartitions must parse and initialize to the target custom value (4)
	if cfg2.IncrementalStreamPartitions != 4 {
		t.Errorf("Expected IncrementalStreamPartitions to be 4, got %d", cfg2.IncrementalStreamPartitions)
	}
}

// TestLoadConfigBackfillRampUp verifies that backfillRampUp parses correctly and initializes defaults.
func TestLoadConfigBackfillRampUp(t *testing.T) {
	writeTempFile := func(t *testing.T, content string) string {
		tmpFile, err := os.CreateTemp("", "config_rampup_test_*.json")
		if err != nil {
			t.Fatalf("Failed to create temp file: %v", err)
		}
		defer tmpFile.Close()
		if _, err := tmpFile.WriteString(content); err != nil {
			t.Fatalf("Failed to write temp file: %v", err)
		}
		return tmpFile.Name()
	}

	// Case 1: missing backfillRampUp (should use default rampUp params when disabled/not configured)
	json1 := `{
		"databasePairs": [
			{
				"source": { "connectionString": "mongodb://localhost:27017?tls=true", "database": "db" },
				"target": { "connectionString": "mongodb://localhost:27018?tls=true", "database": "db" }
			}
		]
	}`
	file1 := writeTempFile(t, json1)
	defer os.Remove(file1)

	cfg1, err := LoadConfig(file1)
	if err != nil {
		t.Fatalf("failed to load config: %v", err)
	}

	if cfg1.BackfillRampUp.Enabled {
		t.Errorf("Expected BackfillRampUp.Enabled to be false by default")
	}
	if cfg1.BackfillRampUp.RampRatePerMin != 10000.0 {
		t.Errorf("Expected default RampRatePerMin to be 10000.0, got %f", cfg1.BackfillRampUp.RampRatePerMin)
	}
	if cfg1.BackfillRampUp.UpdateIntervalMs != 1000 {
		t.Errorf("Expected default UpdateIntervalMs to be 1000, got %d", cfg1.BackfillRampUp.UpdateIntervalMs)
	}

	// Case 2: fully custom backfillRampUp configuration
	json2 := `{
		"databasePairs": [
			{
				"source": { "connectionString": "mongodb://localhost:27017?tls=true", "database": "db" },
				"target": { "connectionString": "mongodb://localhost:27018?tls=true", "database": "db" }
			}
		],
		"backfillRampUp": {
			"enabled": true,
			"startQps": 500.0,
			"rampRatePerMin": 5000.0,
			"updateIntervalMs": 500,
			"useStaggeredWorkers": true,
			"workerDelayMs": 200
		}
	}`
	file2 := writeTempFile(t, json2)
	defer os.Remove(file2)

	cfg2, err := LoadConfig(file2)
	if err != nil {
		t.Fatalf("failed to load config: %v", err)
	}

	if !cfg2.BackfillRampUp.Enabled {
		t.Errorf("Expected BackfillRampUp.Enabled to be true")
	}
	if cfg2.BackfillRampUp.StartQps != 500.0 {
		t.Errorf("Expected StartQps to be 500.0, got %f", cfg2.BackfillRampUp.StartQps)
	}
	if cfg2.BackfillRampUp.RampRatePerMin != 5000.0 {
		t.Errorf("Expected RampRatePerMin to be 5000.0, got %f", cfg2.BackfillRampUp.RampRatePerMin)
	}
	if cfg2.BackfillRampUp.UpdateIntervalMs != 500 {
		t.Errorf("Expected UpdateIntervalMs to be 500, got %d", cfg2.BackfillRampUp.UpdateIntervalMs)
	}
	if !cfg2.BackfillRampUp.UseStaggeredWorkers {
		t.Errorf("Expected UseStaggeredWorkers to be true")
	}
	if cfg2.BackfillRampUp.WorkerDelayMs != 200 {
		t.Errorf("Expected WorkerDelayMs to be 200, got %d", cfg2.BackfillRampUp.WorkerDelayMs)
	}
}

// TestLoadConfigIDTypeForPartition verifies that the idTypeForPartition configuration parses, defaults, and validates correctly.
func TestLoadConfigIDTypeForPartition(t *testing.T) {
	writeTempFile := func(t *testing.T, content string) string {
		tmpFile, err := os.CreateTemp("", "config_idtype_test_*.json")
		if err != nil {
			t.Fatalf("Failed to create temp file: %v", err)
		}
		defer tmpFile.Close()
		if _, err := tmpFile.WriteString(content); err != nil {
			t.Fatalf("Failed to write temp file: %v", err)
		}
		return tmpFile.Name()
	}

	// Case 1: missing idTypeForPartition (should default to "auto")
	json1 := `{
		"databasePairs": [
			{
				"source": { "connectionString": "mongodb://localhost:27017?tls=true", "database": "db" },
				"target": { "connectionString": "mongodb://localhost:27018?tls=true", "database": "db" }
			}
		]
	}`
	file1 := writeTempFile(t, json1)
	defer os.Remove(file1)

	cfg1, err := LoadConfig(file1)
	if err != nil {
		t.Fatalf("failed to load config: %v", err)
	}
	if cfg1.IDTypeForPartition != "auto" {
		t.Errorf("Expected default IDTypeForPartition to be 'auto', got %q", cfg1.IDTypeForPartition)
	}

	// Case 2: custom valid idTypeForPartition "objectid"
	json2 := `{
		"databasePairs": [
			{
				"source": { "connectionString": "mongodb://localhost:27017?tls=true", "database": "db" },
				"target": { "connectionString": "mongodb://localhost:27018?tls=true", "database": "db" }
			}
		],
		"idTypeForPartition": "objectid"
	}`
	file2 := writeTempFile(t, json2)
	defer os.Remove(file2)

	cfg2, err := LoadConfig(file2)
	if err != nil {
		t.Fatalf("failed to load config: %v", err)
	}
	if cfg2.IDTypeForPartition != "objectid" {
		t.Errorf("Expected IDTypeForPartition to be 'objectid', got %q", cfg2.IDTypeForPartition)
	}

	// Case 3: invalid idTypeForPartition (should fail validation)
	json3 := `{
		"databasePairs": [
			{
				"source": { "connectionString": "mongodb://localhost:27017?tls=true", "database": "db" },
				"target": { "connectionString": "mongodb://localhost:27018?tls=true", "database": "db" }
			}
		],
		"idTypeForPartition": "invalid_type"
	}`
	file3 := writeTempFile(t, json3)
	defer os.Remove(file3)

	_, err = LoadConfig(file3)
	if err == nil {
		t.Error("Expected LoadConfig to fail validation for invalid idTypeForPartition, but it succeeded")
	}
}

func TestLoadConfigFullDocumentMode(t *testing.T) {
	tests := []struct {
		json         string
		expectedMode string
	}{
		{`{"databasePairs":[{"source":{"connectionString":"mongodb://h?tls=true","database":"d"},"target":{"connectionString":"mongodb://h?tls=true","database":"d"}}]}`, "updateLookup"},
		{`{"fullDocumentMode":"whenAvailable","databasePairs":[{"source":{"connectionString":"mongodb://h?tls=true","database":"d"},"target":{"connectionString":"mongodb://h?tls=true","database":"d"}}]}`, "whenAvailable"},
	}

	for _, tt := range tests {
		tmp, err := os.CreateTemp("", "cfg_*.json")
		if err != nil {
			t.Fatal(err)
		}
		defer os.Remove(tmp.Name())
		_, _ = tmp.WriteString(tt.json)
		_ = tmp.Close()

		cfg, err := LoadConfig(tmp.Name())
		if err != nil {
			t.Fatalf("LoadConfig failed: %v", err)
		}
		if cfg.FullDocumentMode != tt.expectedMode {
			t.Errorf("got FullDocumentMode %q, expected %q", cfg.FullDocumentMode, tt.expectedMode)
		}
	}
}

func TestLoadConfigMaxBackfillSplits(t *testing.T) {
	tests := []struct {
		name       string
		json       string
		wantSplits int
		wantErr    bool
	}{
		{
			name:       "default_8_readers",
			json:       `{"databasePairs":[{"source":{"connectionString":"mongodb://h?tls=true","database":"d"},"target":{"connectionString":"mongodb://h?tls=true","database":"d"}}]}`,
			wantSplits: 128,
		},
		{
			name:       "scaled_64_readers",
			json:       `{"databasePairs":[{"source":{"connectionString":"mongodb://h?tls=true","database":"d"},"target":{"connectionString":"mongodb://h?tls=true","database":"d"}}],"maxReadPartitions":64}`,
			wantSplits: 1024,
		},
		{
			name:       "explicit_override",
			json:       `{"databasePairs":[{"source":{"connectionString":"mongodb://h?tls=true","database":"d"},"target":{"connectionString":"mongodb://h?tls=true","database":"d"}}],"maxReadPartitions":16,"maxBackfillSplits":256}`,
			wantSplits: 256,
		},
		{
			name:    "negative_rejected",
			json:    `{"databasePairs":[{"source":{"connectionString":"mongodb://h?tls=true","database":"d"},"target":{"connectionString":"mongodb://h?tls=true","database":"d"}}],"maxBackfillSplits":-5}`,
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfgPath := filepath.Join(t.TempDir(), "config.json")
			if err := os.WriteFile(cfgPath, []byte(tc.json), 0o600); err != nil {
				t.Fatalf("os.WriteFile(%q) failed: %v", cfgPath, err)
			}
			cfg, err := LoadConfig(cfgPath)
			if (err != nil) != tc.wantErr {
				t.Fatalf("LoadConfig(%s) error = %v, wantErr %v", tc.json, err, tc.wantErr)
			}
			if err == nil && cfg.MaxBackfillSplits != tc.wantSplits {
				t.Errorf("LoadConfig(%s) MaxBackfillSplits = %d, want %d", tc.json, cfg.MaxBackfillSplits, tc.wantSplits)
			}
		})
	}
}

func TestLoadConfigReplicationMethod(t *testing.T) {
	tests := []struct {
		name    string
		method  string
		wantErr bool
	}{
		{name: "omitted_defaults_to_changestream", method: "", wantErr: false},
		{name: "explicit_changestream", method: "changestream", wantErr: false},
		{name: "oplog_rejected", method: "oplog", wantErr: true},
		{name: "oplog_legacy_rejected", method: "oplog-legacy", wantErr: true},
		{name: "unknown_rejected", method: "unknown", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			methodField := ""
			if tc.method != "" {
				methodField = `,"replicationMethod":"` + tc.method + `"`
			}
			cfgJSON := `{"databasePairs":[{"source":{"connectionString":"mongodb://localhost:27017?tls=true","database":"src"` + methodField + `},"target":{"connectionString":"mongodb://localhost:27018?tls=true","database":"dst"}}]}`
			cfgPath := filepath.Join(t.TempDir(), "config.json")
			if err := os.WriteFile(cfgPath, []byte(cfgJSON), 0o600); err != nil {
				t.Fatalf("os.WriteFile(%q) failed: %v", cfgPath, err)
			}
			_, err := LoadConfig(cfgPath)
			if (err != nil) != tc.wantErr {
				t.Fatalf("LoadConfig(%q) error = %v, wantErr %v", tc.method, err, tc.wantErr)
			}
		})
	}
}

func TestLoadSampleConfig(t *testing.T) {
	cfg, err := LoadConfig(filepath.Join("..", "..", "sample_config.json"))
	if err != nil {
		t.Fatalf("LoadConfig(sample_config.json) error = %v, want nil", err)
	}
	if cfg.StateDir != state.DefaultStateDir {
		t.Errorf("sample_config.json StateDir = %q, want %q", cfg.StateDir, state.DefaultStateDir)
	}
	if cfg.Telemetry != (TelemetryConfig{}) {
		t.Errorf("sample_config.json Telemetry = %+v, want zero-value %+v", cfg.Telemetry, TelemetryConfig{})
	}
}

func TestLoadConfigStateDir(t *testing.T) {
	const basePairs = `"databasePairs":[{"source":{"connectionString":"mongodb://localhost:27017?tls=true","database":"src"},"target":{"connectionString":"mongodb://localhost:27018?tls=true","database":"dst"}}]`

	absStateDir := filepath.Join(t.TempDir(), "state")

	tests := []struct {
		name        string
		stateDir    *string
		want        string
		wantErr     bool
		wantErrIs   error
		wantErrText string
	}{
		{
			name:     "omitted_defaults_to_dot_firesync",
			stateDir: nil,
			want:     state.DefaultStateDir,
		},
		{
			name:     "explicit_empty_defaults_to_dot_firesync",
			stateDir: strPtr(""),
			want:     state.DefaultStateDir,
		},
		{
			name:     "dot_preserved",
			stateDir: strPtr("."),
			want:     ".",
		},
		{
			name:     "dot_slash_cleaned_to_dot",
			stateDir: strPtr("./"),
			want:     ".",
		},
		{
			name:     "relative_trailing_slash_cleaned",
			stateDir: strPtr("./custom/state/"),
			want:     filepath.Join("custom", "state"),
		},
		{
			name:     "absolute_path_cleaned",
			stateDir: strPtr(absStateDir + string(filepath.Separator)),
			want:     absStateDir,
		},
		{
			name:     "leading_whitespace_in_name_preserved",
			stateDir: strPtr(" run1"),
			want:     " run1",
		},
		{
			name:     "significant_whitespace_around_path_preserved",
			stateDir: strPtr(" ./run1 "),
			want:     filepath.Join(" .", "run1 "),
		},
		{
			name:        "spaces_only_rejected",
			stateDir:    strPtr("   "),
			wantErr:     true,
			wantErrIs:   state.ErrEmptyDir,
			wantErrText: "invalid stateDir",
		},
		{
			name:        "tab_newline_only_rejected",
			stateDir:    strPtr("\t\n"),
			wantErr:     true,
			wantErrIs:   state.ErrEmptyDir,
			wantErrText: "invalid stateDir",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			stateDirField := ""
			if tc.stateDir != nil {
				encoded, err := json.Marshal(*tc.stateDir)
				if err != nil {
					t.Fatalf("json.Marshal(%q) failed: %v", *tc.stateDir, err)
				}
				stateDirField = `,"stateDir":` + string(encoded)
			}

			cfgJSON := `{` + basePairs + stateDirField + `}`
			cfgPath := filepath.Join(t.TempDir(), "config.json")
			if err := os.WriteFile(cfgPath, []byte(cfgJSON), 0o600); err != nil {
				t.Fatalf("os.WriteFile(%q) failed: %v", cfgPath, err)
			}

			cfg, err := LoadConfig(cfgPath)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("LoadConfig(%s) error = nil, want error", tc.name)
				}
				if tc.wantErrText != "" && !strings.Contains(err.Error(), tc.wantErrText) {
					t.Errorf("LoadConfig(%s) error = %q, want substring %q", tc.name, err.Error(), tc.wantErrText)
				}
				if tc.wantErrIs != nil && !errors.Is(err, tc.wantErrIs) {
					t.Errorf("LoadConfig(%s) errors.Is(%v, %v) = false, want true", tc.name, err, tc.wantErrIs)
				}
				return
			}

			if err != nil {
				t.Fatalf("LoadConfig(%s) error = %v, want nil", tc.name, err)
			}
			if cfg.StateDir != tc.want {
				t.Errorf("LoadConfig(%s) StateDir = %q, want %q", tc.name, cfg.StateDir, tc.want)
			}
		})
	}
}

func strPtr(s string) *string {
	return &s
}

func TestLoadConfigTelemetry(t *testing.T) {
	const basePairs = `"databasePairs":[{"source":{"connectionString":"mongodb://localhost:27017?tls=true","database":"src"},"target":{"connectionString":"mongodb://localhost:27018?tls=true","database":"dst"}}]`

	tests := []struct {
		name          string
		telemetryJSON string
		want          TelemetryConfig
		wantErr       bool
	}{
		{
			name:          "omitted_defaults_disabled",
			telemetryJSON: "",
			want:          TelemetryConfig{},
		},
		{
			name:          "valid_loopback_ipv4_and_metrics_file",
			telemetryJSON: `,"telemetry":{"httpAddr":"127.0.0.1:9090","metricsFile":"/tmp/firesync-status.json"}`,
			want: TelemetryConfig{
				HTTPAddr:    "127.0.0.1:9090",
				MetricsFile: "/tmp/firesync-status.json",
			},
		},
		{
			name:          "non_loopback_0_0_0_0_rejected_by_default",
			telemetryJSON: `,"telemetry":{"httpAddr":"0.0.0.0:9090","allowNonLoopback":false}`,
			wantErr:       true,
		},
		{
			name:          "non_loopback_0_0_0_0_accepted_when_enabled",
			telemetryJSON: `,"telemetry":{"httpAddr":"0.0.0.0:9090","allowNonLoopback":true}`,
			want: TelemetryConfig{
				HTTPAddr:         "0.0.0.0:9090",
				AllowNonLoopback: true,
			},
		},
		{
			name:          "malformed_out_of_range_port_rejected_even_with_allow_non_loopback",
			telemetryJSON: `,"telemetry":{"httpAddr":"127.0.0.1:70000","allowNonLoopback":true}`,
			wantErr:       true,
		},
		{
			name:          "whitespace_only_metrics_file_rejected",
			telemetryJSON: `,"telemetry":{"metricsFile":"   \t\n"}`,
			wantErr:       true,
		},
		{
			name:          "unknown_field_inside_telemetry_rejected",
			telemetryJSON: `,"telemetry":{"httpAddr":"127.0.0.1:9090","unknownField":true}`,
			wantErr:       true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfgJSON := `{` + basePairs + tc.telemetryJSON + `}`
			cfgPath := filepath.Join(t.TempDir(), "config.json")
			if err := os.WriteFile(cfgPath, []byte(cfgJSON), 0o600); err != nil {
				t.Fatalf("os.WriteFile(%q) failed: %v", cfgPath, err)
			}

			cfg, err := LoadConfig(cfgPath)
			if (err != nil) != tc.wantErr {
				t.Fatalf("LoadConfig(%s) error = %v, wantErr %v", tc.name, err, tc.wantErr)
			}
			if err == nil && cfg.Telemetry != tc.want {
				t.Errorf("LoadConfig(%s) Telemetry = %+v, want %+v", tc.name, cfg.Telemetry, tc.want)
			}
		})
	}
}

func TestLoadConfigVerify(t *testing.T) {
	const basePairs = `"databasePairs":[{"source":{"connectionString":"mongodb://localhost:27017?tls=true","database":"src"},"target":{"connectionString":"mongodb://localhost:27018?tls=true","database":"dst"}}]`
	intPtr := func(v int) *int { return &v }

	tests := []struct {
		name       string
		verifyJSON string
		want       VerifyConfig
		wantErrSub string
	}{
		{
			name:       "omitted_defaults_to_zero_values",
			verifyJSON: "",
			want:       VerifyConfig{},
		},
		{
			name:       "all_fields_decoded",
			verifyJSON: `,"verify":{"workers":16,"batchSize":500,"maxPartitionsPerCollection":256,"minDocsPerPartition":10000,"maxMismatches":100,"samplePercent":25,"onUnresolvedDlq":"fail"}`,
			want: VerifyConfig{
				Workers:                    16,
				BatchSize:                  500,
				MaxPartitionsPerCollection: 256,
				MinDocsPerPartition:        10000,
				MaxMismatches:              100,
				SamplePercent:              intPtr(25),
				OnUnresolvedDLQ:            VerifyOnUnresolvedDLQFail,
			},
		},
		{
			name:       "on_unresolved_dlq_exclude_and_warn",
			verifyJSON: `,"verify":{"onUnresolvedDlq":"exclude_and_warn"}`,
			want: VerifyConfig{
				OnUnresolvedDLQ: VerifyOnUnresolvedDLQExcludeAndWarn,
			},
		},
		{
			name:       "sample_percent_zero_count_only",
			verifyJSON: `,"verify":{"samplePercent":0}`,
			want: VerifyConfig{
				SamplePercent: intPtr(0),
			},
		},
		{
			name:       "sample_percent_100_full_compare",
			verifyJSON: `,"verify":{"samplePercent":100}`,
			want: VerifyConfig{
				SamplePercent: intPtr(100),
			},
		},
		{
			name:       "unknown_field_inside_verify_rejected",
			verifyJSON: `,"verify":{"unknownField":1}`,
			wantErrSub: "unknownField",
		},
		{
			name:       "negative_workers_rejected",
			verifyJSON: `,"verify":{"workers":-4}`,
			wantErrSub: "verify.workers",
		},
		{
			name:       "negative_batch_size_rejected",
			verifyJSON: `,"verify":{"batchSize":-100}`,
			wantErrSub: "verify.batchSize",
		},
		{
			name:       "negative_max_partitions_per_collection_rejected",
			verifyJSON: `,"verify":{"maxPartitionsPerCollection":-1}`,
			wantErrSub: "verify.maxPartitionsPerCollection",
		},
		{
			name:       "negative_min_docs_per_partition_rejected",
			verifyJSON: `,"verify":{"minDocsPerPartition":-50}`,
			wantErrSub: "verify.minDocsPerPartition",
		},
		{
			name:       "negative_max_mismatches_rejected",
			verifyJSON: `,"verify":{"maxMismatches":-1}`,
			wantErrSub: "verify.maxMismatches",
		},
		{
			name:       "negative_sample_percent_rejected",
			verifyJSON: `,"verify":{"samplePercent":-1}`,
			wantErrSub: "verify.samplePercent",
		},
		{
			name:       "sample_percent_above_100_rejected",
			verifyJSON: `,"verify":{"samplePercent":101}`,
			wantErrSub: "verify.samplePercent",
		},
		{
			name:       "invalid_on_unresolved_dlq_rejected",
			verifyJSON: `,"verify":{"onUnresolvedDlq":"ignore"}`,
			wantErrSub: "verify.onUnresolvedDlq",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfgJSON := `{` + basePairs + tc.verifyJSON + `}`
			cfgPath := filepath.Join(t.TempDir(), "config.json")
			if err := os.WriteFile(cfgPath, []byte(cfgJSON), 0o600); err != nil {
				t.Fatalf("os.WriteFile(%q) failed: %v", cfgPath, err)
			}

			cfg, err := LoadConfig(cfgPath)
			if tc.wantErrSub != "" {
				if err == nil {
					t.Fatalf("LoadConfig(%s) error = nil, want error containing %q", tc.name, tc.wantErrSub)
				}
				if !strings.Contains(err.Error(), tc.wantErrSub) {
					t.Fatalf("LoadConfig(%s) error = %q, want it to contain %q", tc.name, err.Error(), tc.wantErrSub)
				}
				return
			}
			if err != nil {
				t.Fatalf("LoadConfig(%s) unexpected error: %v", tc.name, err)
			}
			if !reflect.DeepEqual(cfg.Verify, tc.want) {
				t.Errorf("LoadConfig(%s) Verify = %+v, want %+v", tc.name, cfg.Verify, tc.want)
			}
		})
	}
}
