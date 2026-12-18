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

package assessconfig

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLoad_AssessJSONConfigWithInlineSourceConnection(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "assess_config.json")
	raw := `{
  "source_connection": {
    "connectionString": "mongodb+srv://readonly@cluster.example.net/",
    "allowInsecureTransport": false
  },
  "databases": ["shop", "billing"],
  "duration": "12h",
  "poll_interval": "15s",
  "compatibility": true,
  "sample_docs": 100,
  "anonymize_names": true,
  "out": "./capture.json",
  "recommend_config": {
    "enabled": true,
    "assess_migration_vm": true,
    "source_impact": "low"
  }
}`
	if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := Load(path, nil)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if loaded.SourceKind != "assess" {
		t.Errorf("SourceKind = %q, want assess", loaded.SourceKind)
	}
	if loaded.SourceURI != "mongodb+srv://readonly@cluster.example.net/" {
		t.Errorf("SourceURI = %q", loaded.SourceURI)
	}
	if loaded.Durations.Duration == nil || *loaded.Durations.Duration != 12*time.Hour {
		t.Errorf("Duration = %v, want 12h", loaded.Durations.Duration)
	}
	if loaded.Durations.PollInterval == nil || *loaded.Durations.PollInterval != 15*time.Second {
		t.Errorf("PollInterval = %v, want 15s", loaded.Durations.PollInterval)
	}
	if loaded.Assess == nil || loaded.Assess.RecommendConfig == nil || loaded.Assess.RecommendConfig.SourceImpact != "low" {
		t.Errorf("RecommendConfig = %+v", loaded.Assess)
	}
}

func TestLoad_SharedSourceConnectionFileAndSecretFile(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	uriFile := filepath.Join(dir, "mongo.uri")
	if err := os.WriteFile(uriFile, []byte("mongodb+srv://ro@shared.example.net/\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	scFile := filepath.Join(dir, "source_connection.json")
	if err := os.WriteFile(scFile, []byte(`{"connectionStringFile":"./mongo.uri","allowInsecureTransport":true}`), 0o600); err != nil {
		t.Fatal(err)
	}
	assessFile := filepath.Join(dir, "assess_config.json")
	if err := os.WriteFile(assessFile, []byte(`{"source_connection_file":"./source_connection.json","databases":["app"]}`), 0o600); err != nil {
		t.Fatal(err)
	}

	// Loading via assess_config.json referencing source_connection.json.
	loaded, err := Load(assessFile, nil)
	if err != nil {
		t.Fatalf("Load(assess): %v", err)
	}
	if loaded.SourceURI != "mongodb+srv://ro@shared.example.net/" || !loaded.AllowInsecureTransport {
		t.Errorf("loaded = %+v", loaded)
	}

	// Loading standalone source_connection.json directly.
	loadedSC, err := Load(scFile, nil)
	if err != nil {
		t.Fatalf("Load(source_connection): %v", err)
	}
	if loadedSC.SourceKind != "source_connection" || loadedSC.SourceURI != "mongodb+srv://ro@shared.example.net/" {
		t.Errorf("loadedSC = %+v", loadedSC)
	}
}

func TestLoad_RejectsUnknownFieldsAndConflictingSourceConnection(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	unknownPath := filepath.Join(dir, "unknown.json")
	if err := os.WriteFile(unknownPath, []byte(`{"bogus_field": 123}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(unknownPath, nil); err == nil {
		t.Error("expected error for unknown JSON field")
	}

	conflictPath := filepath.Join(dir, "conflict.json")
	if err := os.WriteFile(conflictPath, []byte(`{"source_connection":{"connectionString":"mongodb://a","connectionStringFile":"b"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(conflictPath, nil); err == nil || !strings.Contains(err.Error(), "cannot set both") {
		t.Errorf("expected conflict error, got %v", err)
	}
}

func TestLoad_LegacyMigrateJSONConfig(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	migratePath := filepath.Join(dir, "mongodb_replication_config.json")
	raw := `{
  "databasePairs": [
    {
      "source": {
        "connectionString": "mongodb://localhost:27017",
        "database": "orders"
      },
      "target": {
        "connectionString": "mongodb://target.example.com:27017/?tls=true",
        "database": "orders"
      }
    }
  ],
  "allowInsecureTransport": true,
  "fullDocumentMode": "whenAvailable"
}`
	if err := os.WriteFile(migratePath, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := Load(migratePath, nil)
	if err != nil {
		t.Fatalf("Load(migrate): %v", err)
	}
	if loaded.SourceKind != "migrate" || loaded.SourceURI != "mongodb://localhost:27017" || !loaded.AllowInsecureTransport {
		t.Errorf("loaded = %+v", loaded)
	}
	if len(loaded.Databases) != 1 || loaded.Databases[0] != "orders" || loaded.FullDocumentMode != "whenAvailable" {
		t.Errorf("databases/fullDocumentMode = %v / %q", loaded.Databases, loaded.FullDocumentMode)
	}
}
