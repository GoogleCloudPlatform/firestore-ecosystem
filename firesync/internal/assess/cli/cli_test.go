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

package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	ucli "github.com/urfave/cli/v3"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

func runCLI(args []string) (stdout, stderr string, err error) {
	var outBuf, errBuf bytes.Buffer
	err = Run(context.Background(), args, &outBuf, &errBuf, func(string) string { return "" })
	return outBuf.String(), errBuf.String(), err
}

func TestLoadCapture_JSONLCrashResumeRetainsPriorSnapshotsAndBursts(t *testing.T) {
	dir := t.TempDir()
	cpPath := filepath.Join(dir, "capture.jsonl")

	baseTime := time.Date(2026, 11, 1, 10, 0, 0, 0, time.UTC)
	marshalLine := func(rec schema.CheckpointRecord) string {
		b, err := json.Marshal(rec)
		if err != nil {
			t.Fatalf("marshal record: %v", err)
		}
		return string(b)
	}

	var lines []string
	lines = append(lines, marshalLine(schema.CheckpointRecord{
		RecordType: "header",
		RecordedAt: baseTime,
		Header: &schema.WorkloadCapture{
			SchemaVersion:     schema.CurrentSchemaVersion,
			ToolVersion:       "1.0.0",
			GeneratedAt:       baseTime,
			Label:             "week_run",
			WindowWeightHours: 168,
			Anonymized:        true,
			Cluster: schema.ClusterMetadata{
				TopologyType:   "replicaset",
				MongoDBVersion: "8.0.4",
				NodeCount:      3,
			},
			Warnings: []string{"warn_session_1"},
		},
	}))
	lines = append(lines, marshalLine(schema.CheckpointRecord{
		RecordType: "collections",
		RecordedAt: baseTime.Add(5 * time.Second),
		Collections: []schema.CollectionCapture{
			{Database: "app", Collection: "orders", CollectionType: "collection", DocumentCount: 1000},
			{Database: "app", Collection: "legacy", CollectionType: "collection", DocumentCount: 200},
		},
	}))
	for i := 0; i < 5; i++ {
		ts := baseTime.Add(time.Duration(i+1) * time.Minute)
		lines = append(lines, marshalLine(schema.CheckpointRecord{
			RecordType: "snapshot",
			RecordedAt: ts,
			Snapshot: &schema.NodeCounterSnapshot{
				Timestamp:     ts,
				NodeID:        "node-0",
				Role:          "primary",
				UptimeSeconds: int64(1000 + i*60),
				OpInsert:      int64(100 + i*10),
			},
		}))
	}
	lines = append(lines, marshalLine(schema.CheckpointRecord{
		RecordType: "changestream_burst",
		RecordedAt: baseTime.Add(6 * time.Minute),
		CSBurst: &schema.ChangeStreamBurst{
			StartedAt:       baseTime.Add(5 * time.Minute),
			DurationSeconds: 30,
			TotalEvents:     120,
			UpdateEvents:    80,
		},
	}))
	lines = append(lines, marshalLine(schema.CheckpointRecord{
		RecordType: "source_scan",
		RecordedAt: baseTime.Add(6 * time.Minute),
		SourceScan: &schema.SourceScanCapture{
			RootDir:        "/src",
			FilesScanned:   4,
			OperatorsFound: map[string]int{"$lookup": 2},
		},
	}))
	lines = append(lines, `{"record_type":"snapshot","snapshot":{"node_id":"node-0","op_ins`)

	resumeTime := baseTime.Add(15 * time.Minute)
	lines = append(lines, marshalLine(schema.CheckpointRecord{
		RecordType: "header",
		RecordedAt: resumeTime,
		Header: &schema.WorkloadCapture{
			SchemaVersion:     schema.CurrentSchemaVersion,
			ToolVersion:       "1.0.0",
			GeneratedAt:       resumeTime,
			Label:             "week_run",
			WindowWeightHours: 168,
			Anonymized:        true,
			Cluster: schema.ClusterMetadata{
				TopologyType:   "replicaset",
				MongoDBVersion: "8.0.4",
				NodeCount:      3,
			},
			Warnings: []string{"warn_session_1", "warn_session_2"},
		},
	}))
	lines = append(lines, marshalLine(schema.CheckpointRecord{
		RecordType: "collections",
		RecordedAt: resumeTime.Add(5 * time.Second),
		Collections: []schema.CollectionCapture{
			{Database: "app", Collection: "orders", CollectionType: "collection", DocumentCount: 1500},
		},
	}))
	for i := 0; i < 5; i++ {
		ts := resumeTime.Add(time.Duration(i+1) * time.Minute)
		lines = append(lines, marshalLine(schema.CheckpointRecord{
			RecordType: "snapshot",
			RecordedAt: ts,
			Snapshot: &schema.NodeCounterSnapshot{
				Timestamp:     ts,
				NodeID:        "node-0",
				Role:          "primary",
				UptimeSeconds: int64(2000 + i*60),
				OpInsert:      int64(200 + i*10),
			},
		}))
	}
	lines = append(lines, `{"record_type":"snap`)

	if err := os.WriteFile(cpPath, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatalf("write checkpoint: %v", err)
	}

	got, err := loadCapture(cpPath, nil)
	if err != nil {
		t.Fatalf("loadCapture(%s) failed: %v", cpPath, err)
	}
	if len(got.Snapshots) != 10 {
		t.Fatalf("Snapshots count = %d, want 10", len(got.Snapshots))
	}
	if len(got.ChangeStreamBursts) != 1 || got.ChangeStreamBursts[0].TotalEvents != 120 {
		t.Fatalf("ChangeStreamBursts lost on resume: %+v", got.ChangeStreamBursts)
	}
	if len(got.Collections) != 2 {
		t.Fatalf("Collections count = %d, want 2", len(got.Collections))
	}
	if got.Collections[0].DocumentCount != 1500 {
		t.Errorf("orders DocumentCount = %d, want updated 1500", got.Collections[0].DocumentCount)
	}
	if got.SourceScan == nil || got.SourceScan.OperatorsFound["$lookup"] != 2 {
		t.Errorf("SourceScan lost across second header: %+v", got.SourceScan)
	}
	if len(got.Warnings) != 2 {
		t.Errorf("Warnings = %v, want 2 deduplicated warnings", got.Warnings)
	}
	if !got.GeneratedAt.Equal(resumeTime) {
		t.Errorf("GeneratedAt = %s, want latest header time %s", got.GeneratedAt, resumeTime)
	}
}

func TestCLISimulateInspectVersionAndFlags(t *testing.T) {
	dir := t.TempDir()
	outJSON := filepath.Join(dir, "sim_capture.json")

	if out, _, err := runCLI([]string{"version"}); err != nil || !strings.Contains(out, "firesync assess") {
		t.Fatalf("version: out=%q err=%v", out, err)
	}
	if out, _, err := runCLI([]string{"--help"}); err != nil || !strings.Contains(out, "firesync assess <command>") {
		t.Fatalf("--help: out=%q err=%v", out, err)
	}
	if _, _, err := runCLI([]string{"start", "-h"}); err != nil {
		t.Fatalf("start -h err = %v, want nil", err)
	}
	if _, _, err := runCLI(nil); err == nil {
		t.Fatal("expected error for missing assess subcommand")
	}
	if _, _, err := runCLI([]string{"unknown-subcmd"}); err == nil {
		t.Fatal("expected error for unknown subcommand")
	}
	if _, _, err := runCLI([]string{"status", "--state-dir", filepath.Join(dir, "empty_state")}); err == nil {
		t.Fatal("expected error when status has no stored reports")
	}
	if _, _, err := runCLI([]string{"scan-source"}); err == nil {
		t.Fatal("expected error when scan-source misses --source-dir")
	}
	if _, _, err := runCLI([]string{"start", "--unknown-flag-xyz"}); err == nil {
		t.Fatal("expected error for unknown flag")
	}

	if _, _, err := runCLI([]string{"simulate", "--duration-hours", "12", "--out", outJSON}); err != nil {
		t.Fatalf("simulate err = %v", err)
	}
	capture, err := loadCapture(outJSON, nil)
	if err != nil {
		t.Fatalf("loadCapture(simulated): %v", err)
	}
	if len(capture.Collections) == 0 || len(capture.Snapshots) < 2 {
		t.Fatalf("unexpected simulated capture: colls=%d snaps=%d", len(capture.Collections), len(capture.Snapshots))
	}
	if capture.Cluster.OplogWindowSeconds != 86400 {
		t.Errorf("OplogWindowSeconds = %d, want 86400", capture.Cluster.OplogWindowSeconds)
	}
	if !capture.Collections[0].HasPreAndPostImages {
		t.Errorf("Collections[0].HasPreAndPostImages = false, want true")
	}
	if capture.ChangeStreamUsage == nil || !capture.ChangeStreamUsage.Detected {
		t.Errorf("ChangeStreamUsage = %+v, want Detected=true", capture.ChangeStreamUsage)
	}
	if out, _, err := runCLI([]string{"status", "--input", outJSON}); err != nil || !strings.Contains(out, "FireSync Assessment Report") {
		t.Fatalf("status: out=%q err=%v", out, err)
	}

	srcFile := filepath.Join(dir, "query.go")
	if err := os.WriteFile(srcFile, []byte(`package p; var q = "$lookup"`), 0o600); err != nil {
		t.Fatal(err)
	}
	scanOut := filepath.Join(dir, "scan.json")
	if _, _, err := runCLI([]string{"scan-source", "--source-dir", dir, "--out", scanOut}); err != nil {
		t.Fatalf("scan-source err = %v", err)
	}
	rawScan, err := os.ReadFile(scanOut)
	if err != nil {
		t.Fatalf("read scan output: %v", err)
	}
	var scanRes schema.SourceScanCapture
	if err := json.Unmarshal(rawScan, &scanRes); err != nil {
		t.Fatalf("unmarshal scan output: %v", err)
	}
	if scanRes.OperatorsFound["$lookup"] != 1 {
		t.Errorf("OperatorsFound[$lookup] = %d, want 1", scanRes.OperatorsFound["$lookup"])
	}
}

func TestCLIValidationConfigSourceAndTLSGuard(t *testing.T) {
	dir := t.TempDir()

	if _, _, err := runCLI([]string{"start", "--uri", "mongodb://localhost:27017?tls=true", "--enable-profiler", "--mongo-log-file", "/tmp/x.log"}); err == nil {
		t.Error("expected error when combining --enable-profiler and --mongo-log-file")
	} else if ExitCode(err) != ExitCodeUsage {
		t.Errorf("ExitCode(--enable-profiler + --mongo-log-file) = %d, want %d", ExitCode(err), ExitCodeUsage)
	}
	if _, _, err := runCLI([]string{"start", "--uri", "mongodb://localhost:27017?tls=true", "--duration", "-1s"}); err == nil {
		t.Error("expected error for negative --duration")
	}
	if _, _, err := runCLI([]string{"start", "--uri", "mongodb://localhost:27017?tls=true", "--sample-docs", "-5"}); err == nil {
		t.Error("expected error for negative --sample-docs")
	}
	if _, _, err := runCLI([]string{"simulate", "--out", filepath.Join(dir, "s.json"), "extra-arg"}); err == nil {
		t.Error("expected error for unexpected positional argument")
	}

	// Plaintext URI is rejected before dialing unless --allow-insecure-transport is passed.
	if _, _, err := runCLI([]string{"start", "--uri", "mongodb://ro:Secret@db.example.com:27017/app"}); err == nil || !strings.Contains(err.Error(), "--allow-insecure-transport") || strings.Contains(err.Error(), "Secret") {
		t.Errorf("plaintext start err = %v, want sanitized transport security rejection", err)
	}

	// --config extracts source URI and databases without touching target.
	cfgPath := filepath.Join(dir, "firesync.json")
	cfgBody := `{
  "databasePairs": [
    {
      "source": {"connectionString": "mongodb+srv://ro:Secret@cluster.example.mongodb.net/", "database": "orders"},
      "target": {"connectionString": "mongodb://target.example.com:443/?tls=true", "database": "orders_fs"}
    },
    {
      "source": {"connectionString": "mongodb+srv://ro:Secret@cluster.example.mongodb.net/", "database": "catalog"},
      "target": {"connectionString": "mongodb://target.example.com:443/?tls=true", "database": "catalog_fs"}
    }
  ]
}`
	if err := os.WriteFile(cfgPath, []byte(cfgBody), 0o600); err != nil {
		t.Fatal(err)
	}
	cfgMeta, err := resolveConfigSource(cfgPath, "", nil, nil)
	if err != nil {
		t.Fatalf("resolveConfigSource: %v", err)
	}
	if cfgMeta.uri != "mongodb+srv://ro:Secret@cluster.example.mongodb.net/" {
		t.Errorf("resolvedURI = %q, want source URI", cfgMeta.uri)
	}
	if strings.Join(cfgMeta.dbs, ",") != "orders,catalog" {
		t.Errorf("resolvedDBs = %v, want [orders catalog]", cfgMeta.dbs)
	}
	if cfgMeta.allowInsecureTransport {
		t.Errorf("resolvedAllowInsecure = true, want false")
	}

	// Explicit --uri and --db override --config values.
	overrideMeta, err := resolveConfigSource(cfgPath, "mongodb://custom.example.com:27017/?tls=true", []string{"custom_db"}, nil)
	if err != nil {
		t.Fatalf("resolveConfigSource with overrides: %v", err)
	}
	if overrideMeta.uri != "mongodb://custom.example.com:27017/?tls=true" || strings.Join(overrideMeta.dbs, ",") != "custom_db" {
		t.Errorf("overrides failed: uri=%q dbs=%v", overrideMeta.uri, overrideMeta.dbs)
	}

	// Plaintext --config requires allowInsecureTransport in config or explicit CLI override.
	plainCfgPath := filepath.Join(dir, "firesync_plain.json")
	plainCfgBody := `{
  "databasePairs": [
    {
      "source": {"connectionString": "mongodb://127.0.0.1:27017/", "database": "orders"},
      "target": {"connectionString": "mongodb://127.0.0.1:27018/", "database": "orders_fs"}
    }
  ]
}`
	if err := os.WriteFile(plainCfgPath, []byte(plainCfgBody), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := resolveConfigSource(plainCfgPath, "", nil, nil); err == nil {
		t.Error("expected plaintext --config without allowInsecureTransport to be rejected")
	}
	allowTrue := true
	plainMeta, err := resolveConfigSource(plainCfgPath, "", nil, &allowTrue)
	if err != nil {
		t.Fatalf("resolveConfigSource plaintext with CLI override: %v", err)
	}
	if plainMeta.uri != "mongodb://127.0.0.1:27017/" || !plainMeta.allowInsecureTransport {
		t.Errorf("got uri=%q allow=%v, want plaintext URI and allow=true", plainMeta.uri, plainMeta.allowInsecureTransport)
	}
	plainCfgOptInPath := filepath.Join(dir, "firesync_plain_optin.json")
	plainCfgOptInBody := `{
  "allowInsecureTransport": true,
  "databasePairs": [
    {
      "source": {"connectionString": "mongodb://127.0.0.1:27017/", "database": "orders"},
      "target": {"connectionString": "mongodb://127.0.0.1:27018/", "database": "orders_fs"}
    }
  ]
}`
	if err := os.WriteFile(plainCfgOptInPath, []byte(plainCfgOptInBody), 0o600); err != nil {
		t.Fatal(err)
	}
	optInMeta, err := resolveConfigSource(plainCfgOptInPath, "", nil, nil)
	if err != nil || !optInMeta.allowInsecureTransport {
		t.Fatalf("resolveConfigSource plaintext with config opt-in: allow=%v err=%v", optInMeta.allowInsecureTransport, err)
	}
	allowFalse := false
	if _, err := resolveConfigSource(plainCfgOptInPath, "", nil, &allowFalse); err == nil {
		t.Error("expected explicit --allow-insecure-transport=false to override config allowInsecureTransport=true")
	}

	// scan-source with --anonymize-names must redact RootDir and SampleLocations.
	srcDir := filepath.Join(dir, "customer_secret_repo")
	if err := os.MkdirAll(srcDir, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "secret_orders.go"), []byte(`package p; var q = "$lookup"`), 0o600); err != nil {
		t.Fatal(err)
	}
	scanOut := filepath.Join(dir, "anon_scan.json")
	if _, _, err := runCLI([]string{"scan-source", "--source-dir", srcDir, "--anonymize-names", "--anonymize-salt", "s1", "--out", scanOut}); err != nil {
		t.Fatalf("scan-source --anonymize-names err = %v", err)
	}
	rawScan, err := os.ReadFile(scanOut)
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", scanOut, err)
	}
	if strings.Contains(string(rawScan), "customer_secret_repo") || strings.Contains(string(rawScan), "secret_orders.go") {
		t.Errorf("scan-source --anonymize-names leaked paths: %s", string(rawScan))
	}

	// Completely corrupt .jsonl checkpoint must return an error.
	corruptPath := filepath.Join(dir, "corrupt.jsonl")
	if err := os.WriteFile(corruptPath, []byte("not json at all\n{broken\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadCapture(corruptPath, nil); err == nil {
		t.Error("loadCapture(corrupt.jsonl) error = nil, want error")
	}
}

func TestLoadCapture_PerCollectionWarningsAndChangeStreamUsageResume(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	cpPath := filepath.Join(dir, "cs_resume.jsonl")
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	marshal := func(r schema.CheckpointRecord) string {
		b, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	lines := []string{
		marshal(schema.CheckpointRecord{
			RecordType: "header",
			RecordedAt: now,
			Header: &schema.WorkloadCapture{
				SchemaVersion: schema.CurrentSchemaVersion,
				Cluster: schema.ClusterMetadata{
					TopologyType:                       "replicaset",
					MongoDBVersion:                     "7.0.14",
					NodeCount:                          3,
					OplogWindowSeconds:                 43200,
					PreAndPostImagesExpireAfterSeconds: 1800,
				},
			},
		}),
		marshal(schema.CheckpointRecord{
			RecordType: "collection",
			RecordedAt: now,
			Collection: &schema.CollectionCapture{
				Database:         "app",
				Collection:       "orders",
				DocumentCount:    1000,
				ObservedReadOps:  800,
				ObservedWriteOps: 200,
				IndexUpdateFreq:  map[string]float64{"status_1": 0.5},
			},
		}),
		marshal(schema.CheckpointRecord{
			RecordType: "query_profile",
			RecordedAt: now.Add(time.Minute),
			QueryProf: &schema.QueryProfileCapture{
				Source:           "system.profile",
				TotalSampledOps:  42,
				PointLookupCount: 42,
			},
		}),
		marshal(schema.CheckpointRecord{
			RecordType: "changestream_usage",
			RecordedAt: now.Add(time.Minute),
			CSUsage: &schema.ChangeStreamUsageCapture{
				Detected:               true,
				MaxConcurrentConsumers: 4,
				UsesUpdateLookup:       true,
				NamespacesObserved:     3,
				DetectionSources:       []string{"currentOp"},
			},
		}),
		marshal(schema.CheckpointRecord{
			RecordType: "header",
			RecordedAt: now.Add(2 * time.Minute),
			Header: &schema.WorkloadCapture{
				SchemaVersion: schema.CurrentSchemaVersion,
				Cluster:       schema.ClusterMetadata{TopologyType: "replicaset"},
			},
		}),
		marshal(schema.CheckpointRecord{
			RecordType: "collection",
			RecordedAt: now.Add(2 * time.Minute),
			Collection: &schema.CollectionCapture{
				Database:      "app",
				Collection:    "orders",
				DocumentCount: 1200,
			},
		}),
		marshal(schema.CheckpointRecord{
			RecordType: "query_profile",
			RecordedAt: now.Add(2 * time.Minute),
			QueryProf: &schema.QueryProfileCapture{
				Source:          "none",
				TotalSampledOps: 0,
			},
		}),
		marshal(schema.CheckpointRecord{
			RecordType: "changestream_usage",
			RecordedAt: now.Add(3 * time.Minute),
			CSUsage: &schema.ChangeStreamUsageCapture{
				Detected:                    true,
				MaxConcurrentConsumers:      1,
				UsesHistoricalPrePostImages: true,
				NamespacesObserved:          1,
				DetectionSources:            []string{"listCollections"},
			},
		}),
		marshal(schema.CheckpointRecord{
			RecordType: "warnings",
			RecordedAt: now.Add(3 * time.Minute),
			Warnings:   []string{"late warning 1", "late warning 2"},
		}),
	}
	if err := os.WriteFile(cpPath, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := loadCapture(cpPath, nil)
	if err != nil {
		t.Fatalf("loadCapture: %v", err)
	}
	if got.Cluster.MongoDBVersion != "7.0.14" || got.Cluster.NodeCount != 3 || got.Cluster.OplogWindowSeconds != 43200 || got.Cluster.PreAndPostImagesExpireAfterSeconds != 1800 {
		t.Errorf("resumed Cluster dropped metadata: %+v", got.Cluster)
	}
	if len(got.Collections) != 1 || got.Collections[0].DocumentCount != 1200 || got.Collections[0].ObservedReadOps != 800 || got.Collections[0].IndexUpdateFreq["status_1"] != 0.5 {
		t.Errorf("resumed Collection failed merge: %+v", got.Collections)
	}
	if got.QueryProfile.Source != "system.profile" || got.QueryProfile.TotalSampledOps != 42 {
		t.Errorf("resumed QueryProfile clobbered: %+v", got.QueryProfile)
	}
	if got.ChangeStreamUsage == nil || !got.ChangeStreamUsage.Detected || got.ChangeStreamUsage.MaxConcurrentConsumers != 4 || !got.ChangeStreamUsage.UsesUpdateLookup || !got.ChangeStreamUsage.UsesHistoricalPrePostImages {
		t.Errorf("resumed ChangeStreamUsage failed merge: %+v", got.ChangeStreamUsage)
	}
	if strings.Join(got.ChangeStreamUsage.DetectionSources, ",") != "currentOp,listCollections" {
		t.Errorf("DetectionSources = %v, want [currentOp listCollections]", got.ChangeStreamUsage.DetectionSources)
	}
	if len(got.Warnings) != 2 || got.Warnings[1] != "late warning 2" {
		t.Errorf("Warnings = %v, want 2 late warnings", got.Warnings)
	}
}

func TestCLI_EnvURINotLeakedInHelpOrParseError(t *testing.T) {
	t.Parallel()

	secretEnv := func(k string) string {
		if k == "MONGO_URI" {
			return "mongodb+srv://prod_ro:TopSecretEnvPass99@cluster.example.net/app"
		}
		return ""
	}

	var outBuf, errBuf bytes.Buffer
	if err := Run(context.Background(), []string{"start", "-h"}, &outBuf, &errBuf, secretEnv); err != nil {
		t.Fatalf("start -h err = %v", err)
	}
	if strings.Contains(outBuf.String()+errBuf.String(), "TopSecretEnvPass99") {
		t.Fatalf("start -h leaked MONGO_URI from environment:\nstdout=%s\nstderr=%s", outBuf.String(), errBuf.String())
	}

	outBuf.Reset()
	errBuf.Reset()
	if err := Run(context.Background(), []string{"start", "--unknown-bogus-flag"}, &outBuf, &errBuf, secretEnv); err == nil {
		t.Fatal("expected error for unknown flag")
	}
	if strings.Contains(outBuf.String()+errBuf.String(), "TopSecretEnvPass99") {
		t.Fatalf("start flag error leaked MONGO_URI from environment:\nstdout=%s\nstderr=%s", outBuf.String(), errBuf.String())
	}

	outBuf.Reset()
	errBuf.Reset()
	if err := Run(context.Background(), []string{"restore-profiler", "-h"}, &outBuf, &errBuf, secretEnv); err != nil {
		t.Fatalf("restore-profiler -h err = %v", err)
	}
	if strings.Contains(outBuf.String()+errBuf.String(), "TopSecretEnvPass99") {
		t.Fatalf("restore-profiler -h leaked MONGO_URI from environment")
	}
}

func TestCLI_InspectPrivacyAuditAndNaNFlagsAndDMLResume(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()

	// 1. auditCapturePrivacy flags raw URI credentials and unhashed names in anonymized captures.
	leaky := &schema.WorkloadCapture{
		SchemaVersion: schema.CurrentSchemaVersion,
		Anonymized:    true,
		Cluster: schema.ClusterMetadata{
			NodesDiscovered: []string{"raw-host.internal:27017"},
		},
		Collections: []schema.CollectionCapture{
			{Database: "raw_db", Collection: "raw_coll"},
		},
		Warnings: []string{"connect failed for mongodb://admin:ClearPass@db.example.com:27017/app"},
	}
	issues := auditCapturePrivacy(leaky)
	if len(issues) < 3 {
		t.Fatalf("auditCapturePrivacy expected >=3 findings (URI, node, namespace), got %v", issues)
	}

	leakyPath := filepath.Join(dir, "leaky.json")
	rawLeaky, _ := json.Marshal(leaky)
	if err := os.WriteFile(leakyPath, rawLeaky, 0o600); err != nil {
		t.Fatal(err)
	}
	if out, _, err := runCLI([]string{"status", "--input", leakyPath}); err != nil || !strings.Contains(out, "WARNING") {
		t.Fatalf("status on leaky capture: out=%q err=%v, want WARNING", out, err)
	}

	// 2. Reject NaN / Inf float flags.
	for _, args := range [][]string{
		{"start", "--uri", "mongodb://localhost:27017?tls=true", "--window-weight-hours", "NaN"},
		{"start", "--uri", "mongodb://localhost:27017?tls=true", "--profiler-sample-rate", "Inf"},
		{"simulate", "--duration-hours", "NaN", "--out", filepath.Join(dir, "nan.json")},
	} {
		if _, _, err := runCLI(args); err == nil {
			t.Errorf("runCLI(%v) = nil, want non-finite validation error", args)
		}
	}

	// 3. JSONL query_profile resume accepts DML-only profile records (TotalSampledOps==0, DMLTotalSampled>0).
	cpPath := filepath.Join(dir, "dml_only.jsonl")
	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	marshal := func(r schema.CheckpointRecord) string {
		b, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	lines := []string{
		marshal(schema.CheckpointRecord{
			RecordType: "header",
			RecordedAt: now,
			Header:     &schema.WorkloadCapture{SchemaVersion: schema.CurrentSchemaVersion},
		}),
		marshal(schema.CheckpointRecord{
			RecordType: "query_profile",
			RecordedAt: now.Add(time.Minute),
			QueryProf: &schema.QueryProfileCapture{
				Source:           "system.profile",
				TotalSampledOps:  0,
				DMLTotalSampled:  25,
				DMLUpdateSampled: 25,
			},
		}),
	}
	if err := os.WriteFile(cpPath, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := loadCapture(cpPath, nil)
	if err != nil {
		t.Fatalf("loadCapture(dml_only.jsonl): %v", err)
	}
	if got.QueryProfile.DMLTotalSampled != 25 || got.QueryProfile.Source != "system.profile" {
		t.Errorf("DML-only query_profile lost on resume: %+v", got.QueryProfile)
	}
}

func TestCLI_FlagContractNoGlobalShadowingAndNaming(t *testing.T) {
	t.Parallel()

	// FireSync global persistent flags (root Command) and migration-specific flags
	// must never be shadowed or collided with by any assess command or subcommand.
	reservedFlags := map[string]string{
		// Root / global persistent flags
		"log-level": "global persistent",
		"log-file":  "global persistent",
		"json":      "global persistent",
		"help":      "global persistent",
		"h":         "global persistent",
		"version":   "global root",
		"v":         "global root",
		"store":     "global persistent",
		"state-dir": "global persistent",
		"job":       "global persistent",
		"job-id":    "global persistent",
		// Migration-specific flags
		"mode":                         "migration",
		"dry-run":                      "migration",
		"detach":                       "migration",
		"yes":                          "migration",
		"telemetry-addr":               "migration",
		"telemetry-allow-non-loopback": "migration",
		"metrics-file":                 "migration",
		"cdc-start-timestamp":          "migration",
		"full-document-mode":           "migration",
		"phase":                        "migration",
		"category":                     "migration",
		"limit":                        "migration",
		"tier":                         "migration",
	}
	kebabRe := regexp.MustCompile(`^[a-z][a-z0-9-]*$`)

	assessCmd := NewCommand(RuntimeOptions{})
	if len(assessCmd.Flags) != 0 {
		t.Errorf("assess parent command should not define persistent flags that could collide with root, got %d flag(s)", len(assessCmd.Flags))
	}
	if !assessCmd.HideVersion {
		t.Error("assess command must set HideVersion=true so it never defines --version/-v")
	}

	sawStartMongoLogFile := false
	sawStartCompatibility := false
	specs := Subcommands()
	if len(specs) != 6 {
		t.Fatalf("Subcommands() len = %d, want 6", len(specs))
	}
	for _, spec := range specs {
		for _, fl := range spec.Flags {
			if lf, ok := fl.(ucli.LocalFlag); !ok || !lf.IsLocal() {
				t.Errorf("subcommand %q flag %v must be Local=true", spec.Name, fl.Names())
			}
			if dg, ok := fl.(ucli.DocGenerationFlag); ok {
				for _, env := range dg.GetEnvVars() {
					if env == "MONGO_URI" {
						t.Errorf("subcommand %q flag %v must not bind MONGO_URI via Sources/EnvVars", spec.Name, fl.Names())
					}
				}
			}
			for _, name := range fl.Names() {
				if name == "probe-writes" {
					t.Errorf("subcommand %q must not define removed flag --probe-writes", spec.Name)
				}
				if kind, reserved := reservedFlags[name]; reserved {
					t.Errorf("subcommand %q defines flag --%s which collides with a reserved FireSync %s flag", spec.Name, name, kind)
				}
				if len(name) <= 1 {
					t.Errorf("subcommand %q defines single-letter flag -%s", spec.Name, name)
				}
				if !kebabRe.MatchString(name) {
					t.Errorf("subcommand %q defines non-kebab-case flag --%s", spec.Name, name)
				}
				if spec.Name == "start" && name == "mongo-log-file" {
					sawStartMongoLogFile = true
				}
				if spec.Name == "start" && name == "compatibility" {
					sawStartCompatibility = true
				}
			}
		}
	}
	if !sawStartMongoLogFile {
		t.Error("start subcommand missing --mongo-log-file flag")
	}
	if !sawStartCompatibility {
		t.Error("start subcommand missing --compatibility flag")
	}

	// Legacy colliding --log-file on start must fail with exit code 2.
	if _, _, err := runCLI([]string{"start", "--uri", "mongodb://localhost:27017?tls=true", "--log-file", "/tmp/mongod.log"}); err == nil {
		t.Error("expected error when passing removed --log-file to assess start")
	} else if ExitCode(err) != ExitCodeUsage {
		t.Errorf("ExitCode(start --log-file) = %d, want %d", ExitCode(err), ExitCodeUsage)
	}

	// Single-letter -v shorthand is intentionally disallowed; version and --version work.
	if _, _, err := runCLI([]string{"-v"}); err == nil {
		t.Error("expected -v shorthand to be rejected")
	} else if ExitCode(err) != ExitCodeUsage {
		t.Errorf("ExitCode(-v) = %d, want %d", ExitCode(err), ExitCodeUsage)
	}
	if out, _, err := runCLI([]string{"--version"}); err != nil || !strings.Contains(out, "firesync assess") {
		t.Errorf("--version: out=%q err=%v", out, err)
	}
}

func TestCLI_MountsCleanlyUnderUrfaveRootWithGlobalFlags(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	simOut := filepath.Join(dir, "mounted_sim.json")
	simOut2 := filepath.Join(dir, "mounted_sim2.json")

	newMountedRoot := func(t *testing.T, logFileLocal bool) (run func(args ...string) (string, string, error), gotGlobal func(string) string) {
		t.Helper()
		var lastRoot *ucli.Command
		run = func(args ...string) (string, string, error) {
			var outBuf, errBuf bytes.Buffer
			root := &ucli.Command{
				Name:           "firesync",
				Usage:          "MongoDB to Firestore migration and assessment CLI",
				Version:        "1.0.0",
				Writer:         &outBuf,
				ErrWriter:      &errBuf,
				ExitErrHandler: func(context.Context, *ucli.Command, error) {},
				InvalidFlagAccessHandler: func(_ context.Context, cmd *ucli.Command, name string) {
					t.Errorf("unexpected invalid flag access %q on %q", name, cmd.FullName())
				},
				Flags: []ucli.Flag{
					&ucli.StringFlag{Name: "log-level", Value: "info", Usage: "Log level"},
					&ucli.StringFlag{Name: "log-file", Local: logFileLocal, Usage: "Log file path"},
					&ucli.BoolFlag{Name: "json", Usage: "Emit JSON output"},
					&ucli.StringFlag{Name: "store", Usage: "State store backend"},
					&ucli.StringFlag{Name: "state-dir", Usage: "State directory"},
					&ucli.StringFlag{Name: "job", Usage: "Job name"},
					&ucli.StringFlag{Name: "job-id", Usage: "Job ID"},
				},
				Commands: []*ucli.Command{
					NewCommand(RuntimeOptions{
						Getenv: func(string) string { return "" },
					}),
				},
			}
			lastRoot = root
			err := root.Run(context.Background(), append([]string{"firesync"}, args...))
			return outBuf.String(), errBuf.String(), err
		}
		gotGlobal = func(name string) string {
			if lastRoot == nil {
				return ""
			}
			return lastRoot.String(name)
		}
		return run, gotGlobal
	}

	runRoot, gotGlobal := newMountedRoot(t, false)

	// 1. Root --version works cleanly without colliding with assess version.
	if out, errOut, err := runRoot("--version"); err != nil || !strings.Contains(out, "1.0.0") || errOut != "" {
		t.Fatalf("firesync --version: out=%q errOut=%q err=%v", out, errOut, err)
	}

	// 2. Global persistent flags --json and --log-level propagate into assess subcommands.
	out, errOut, err := runRoot("--json", "--log-level=warn", "assess", "version")
	if err != nil {
		t.Fatalf("firesync --json --log-level=warn assess version err = %v", err)
	}
	if errOut != "" {
		t.Errorf("unexpected stderr on assess version --json: %q", errOut)
	}
	var verEnv struct {
		SchemaVersion int            `json:"schema_version"`
		Command       string         `json:"command"`
		Status        string         `json:"status"`
		Data          map[string]any `json:"data"`
	}
	if err := json.Unmarshal([]byte(out), &verEnv); err != nil {
		t.Fatalf("assess version JSON unmarshal: %v (raw=%q)", err, out)
	}
	if verEnv.SchemaVersion != JSONEnvelopeSchemaVersion || verEnv.Status != "ok" || verEnv.Command != "assess version" {
		t.Errorf("unexpected version envelope: %+v", verEnv)
	}
	if verEnv.Data["capture_schema_version"] != schema.CurrentSchemaVersion {
		t.Errorf("capture_schema_version = %v, want %s", verEnv.Data["capture_schema_version"], schema.CurrentSchemaVersion)
	}

	// Persistent --json also works when placed after the assess subcommand name.
	if out, _, err := runRoot("assess", "version", "--json"); err != nil {
		t.Fatalf("firesync assess version --json err = %v", err)
	} else {
		var p map[string]any
		if err := json.Unmarshal([]byte(out), &p); err != nil {
			t.Fatalf("assess version --json unmarshal: %v (raw=%q)", err, out)
		}
	}

	// 3. Simulate and status work cleanly when mounted under root.
	if out, errOut, err := runRoot("assess", "simulate", "--duration-hours", "6", "--out", simOut); err != nil {
		t.Fatalf("firesync assess simulate err = %v (stderr=%q)", err, errOut)
	} else if !strings.Contains(out, "Wrote synthetic workload capture") {
		t.Errorf("simulate stdout = %q, want summary", out)
	}

	if out, errOut, err := runRoot("assess", "status", "--input", simOut); err != nil {
		t.Fatalf("firesync assess status err = %v (stderr=%q)", err, errOut)
	} else if !strings.Contains(out, "FireSync Assessment Report") {
		t.Errorf("status stdout missing header: %q", out)
	}

	// 4. Verify --log-level inheritance suppresses info-level JSONL truncated-line notes.
	partialCP := filepath.Join(dir, "partial.jsonl")
	headerRec := `{"record_type":"header","header":{"schema_version":"1.0","cluster":{"topology_type":"replicaset","node_count":3}}}`
	if err := os.WriteFile(partialCP, []byte(headerRec+"\n{truncated\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if out, errOut, err := runRoot("--json", "--log-level=warn", "assess", "status", "--input", partialCP); err != nil {
		t.Fatalf("mounted status --json --log-level=warn err = %v", err)
	} else {
		if errOut != "" {
			t.Errorf("expected empty stderr at --log-level=warn, got %q", errOut)
		}
		var env struct {
			SchemaVersion int    `json:"schema_version"`
			Status        string `json:"status"`
			Data          struct {
				PrivacyAudit struct {
					Pass bool `json:"pass"`
				} `json:"privacy_audit"`
			} `json:"data"`
		}
		if err := json.Unmarshal([]byte(out), &env); err != nil {
			t.Fatalf("mounted status JSON unmarshal: %v (raw=%q)", err, out)
		}
		if env.SchemaVersion != 1 || env.Status != "ok" || !env.Data.PrivacyAudit.Pass {
			t.Errorf("unexpected status JSON envelope: %+v", env)
		}
	}
	if _, errOut, err := runRoot("--json", "--log-level=info", "assess", "status", "--input", partialCP); err != nil {
		t.Fatalf("mounted status --json --log-level=info err = %v", err)
	} else if !strings.Contains(errOut, "skipped 1 malformed/truncated") {
		t.Errorf("expected truncated-line note at --log-level=info, got %q", errOut)
	}

	// 5. All FireSync v1.0 global persistent flags coexist with assess with zero collisions.
	if _, _, err := runRoot(
		"--log-level", "warn",
		"--log-file", filepath.Join(dir, "firesync.log"),
		"--store", "sqlite",
		"--state-dir", filepath.Join(dir, "state"),
		"--job", "prod-job",
		"--job-id", "job-123",
		"assess", "simulate", "--duration-hours", "6", "--out", simOut2,
	); err != nil {
		t.Fatalf("all global flags + assess simulate err = %v", err)
	}
	if gotGlobal("job-id") != "job-123" || gotGlobal("store") != "sqlite" {
		t.Errorf("global flags not preserved: job-id=%q store=%q", gotGlobal("job-id"), gotGlobal("store"))
	}

	// 6. Help routing returns exit 0 with output on stdout and empty stderr.
	for _, helpArgs := range [][]string{
		{"--help"},
		{"help", "assess"},
		{"help", "assess", "start"},
		{"assess", "--help"},
		{"assess", "-h"},
		{"assess", "help"},
		{"assess", "help", "start"},
		{"assess", "start", "-h"},
	} {
		out, errOut, err := runRoot(helpArgs...)
		if err != nil {
			t.Errorf("firesync %v err = %v, want nil (exit 0)", helpArgs, err)
		}
		if out == "" {
			t.Errorf("firesync %v wrote empty stdout", helpArgs)
		}
		if errOut != "" {
			t.Errorf("firesync %v wrote unexpected stderr: %q", helpArgs, errOut)
		}
	}

	// 7. Exact exit code 2 on usage errors under mounted root.
	usageCases := [][]string{
		{"assess"},
		{"assess", "unknown-subcmd"},
		{"assess", "statr", "--duration", "1h"},
		{"assess", "help", "bogus-topic"},
		{"assess", "start", "--unknown-flag"},
		{"assess", "simulate", "--out", simOut, "stray-positional-arg"},
		{"assess", "version", "stray-positional-arg"},
		{"assess", "start", "--uri", "mongodb://localhost:27017?tls=true", "--enable-profiler", "--mongo-log-file", "/tmp/mongod.log"},
		// Under persistent root --log-file, start still rejects missing --uri with exit 2 (never collides with --mongo-log-file).
		{"assess", "start", "--log-file", "/tmp/firesync.log"},
	}
	for _, args := range usageCases {
		_, _, err := runRoot(args...)
		if err == nil {
			t.Errorf("firesync %v = nil, want usage error", args)
			continue
		}
		if code := ExitCode(err); code != ExitCodeUsage {
			t.Errorf("ExitCode(firesync %v) = %d (err=%v), want %d", args, code, err, ExitCodeUsage)
		}
	}

	// Typo suggestion works even when trailing flags follow the misspelled subcommand.
	if _, _, err := runRoot("assess", "statr", "--duration", "1h"); err == nil || !strings.Contains(err.Error(), `did you mean "start"`) {
		t.Errorf("firesync assess statr --duration 1h err = %v, want start suggestion", err)
	}

	// When root --log-file is local-only (or standalone assess), start --log-file fails with exit 2 as an unknown flag.
	runRootLocalLogFile, _ := newMountedRoot(t, true)
	if _, _, err := runRootLocalLogFile("assess", "start", "--uri", "mongodb://localhost:27017?tls=true", "--log-file", "/tmp/mongod.log"); err == nil {
		t.Fatal("expected unknown-flag error for --log-file on start when root --log-file is local")
	} else if ExitCode(err) != ExitCodeUsage {
		t.Errorf("ExitCode(start --log-file under local root flag) = %d, want %d", ExitCode(err), ExitCodeUsage)
	}

	// Standalone NewCommand also rejects --log-file on start with exit code 2 and never invokes os.Exit.
	var standaloneOut, standaloneErr bytes.Buffer
	standaloneCmd := NewCommand(RuntimeOptions{
		Stdout: &standaloneOut,
		Stderr: &standaloneErr,
		Getenv: func(string) string { return "" },
	})
	if err := standaloneCmd.Run(context.Background(), []string{"assess", "start", "--uri", "mongodb://localhost:27017?tls=true", "--log-file", "/tmp/mongod.log"}); err == nil {
		t.Fatal("expected error for --log-file on standalone NewCommand start")
	} else if ExitCode(err) != ExitCodeUsage {
		t.Errorf("ExitCode(standalone start --log-file) = %d, want %d", ExitCode(err), ExitCodeUsage)
	}

	// 8. Runtime I/O error under mounted root returns exit code 1.
	if _, _, err := runRoot("assess", "status", "--input", filepath.Join(dir, "missing.json")); err == nil {
		t.Fatal("expected runtime error for missing status input")
	} else if ExitCode(err) != ExitCodeRuntime {
		t.Errorf("ExitCode(mounted status missing file) = %d (err=%v), want %d", ExitCode(err), err, ExitCodeRuntime)
	}
}

func TestCLI_SemanticExitCodesHelpRoutingAndTypoSuggestions(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()

	if ExitCode(nil) != ExitCodeOK {
		t.Errorf("ExitCode(nil) = %d, want 0", ExitCode(nil))
	}

	// Missing subcommand -> exit 2 and mentions restore-profiler.
	if _, _, err := runCLI(nil); err == nil {
		t.Fatal("expected error for missing subcommand")
	} else {
		if ExitCode(err) != ExitCodeUsage {
			t.Errorf("ExitCode(missing subcommand) = %d, want 2", ExitCode(err))
		}
		if !strings.Contains(err.Error(), "restore-profiler") {
			t.Errorf("missing subcommand error = %q, want restore-profiler listed", err.Error())
		}
	}

	// Unknown subcommand with typo suggestion -> exit 2.
	if _, _, err := runCLI([]string{"statr"}); err == nil {
		t.Fatal("expected error for typo subcommand")
	} else {
		if ExitCode(err) != ExitCodeUsage {
			t.Errorf("ExitCode(typo subcommand) = %d, want 2", ExitCode(err))
		}
		if !strings.Contains(err.Error(), `did you mean "start"`) {
			t.Errorf("typo error = %q, want suggestion for start", err.Error())
		}
	}

	// Usage/validation errors must exit 2; runtime I/O errors must exit 1.
	usageCases := [][]string{
		{"start", "--unknown-flag"},
		{"start", "--uri", "mongodb://localhost:27017?tls=true", "extra-pos-arg"},
		{"start"}, // missing --uri/--config/MONGO_URI
		{"start", "--uri", "mongodb://ro:pw@db.example.com:27017/app"},             // plaintext transport rejected
		{"start", "--uri", "mongodb://localhost:27017?tls=true", "--probe-writes"}, // removed flag exits 2; unknown-flag text verified in assess_compat_cli_test.go
		{"restore-profiler"},
		{"status", "--input", "a.json", "--report-id", "assess-20261215-000000z"},
		{"scan-source"},
		{"simulate", "--duration-hours", "0", "--out", filepath.Join(dir, "x.json")},
		{"help", "bogus-topic"},
	}
	for _, args := range usageCases {
		_, _, err := runCLI(args)
		if err == nil {
			t.Errorf("runCLI(%v) = nil, want usage error", args)
			continue
		}
		if code := ExitCode(err); code != ExitCodeUsage {
			t.Errorf("ExitCode(runCLI(%v)) = %d (err=%v), want %d", args, code, err, ExitCodeUsage)
		}
	}

	// Missing capture file on status is a runtime I/O failure -> exit 1.
	if _, _, err := runCLI([]string{"status", "--input", filepath.Join(dir, "does_not_exist.json")}); err == nil {
		t.Fatal("expected runtime error for missing status file")
	} else if code := ExitCode(err); code != ExitCodeRuntime {
		t.Errorf("ExitCode(status missing file) = %d (err=%v), want %d", code, err, ExitCodeRuntime)
	}

	// Explicit help writes to stdout and keeps stderr empty.
	for _, helpArgs := range [][]string{
		{"--help"},
		{"help"},
		{"help", "start"},
		{"start", "--help"},
		{"restore-profiler", "-h"},
		{"status", "--help"},
	} {
		out, errOut, err := runCLI(helpArgs)
		if err != nil {
			t.Errorf("runCLI(%v) err = %v, want nil", helpArgs, err)
		}
		if out == "" {
			t.Errorf("runCLI(%v) wrote empty stdout, want help text", helpArgs)
		}
		if errOut != "" {
			t.Errorf("runCLI(%v) wrote unexpected stderr = %q, want empty", helpArgs, errOut)
		}
	}
}

func TestCLI_RestoreProfilerConfigAndTriStateTransport(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	stateFile := filepath.Join(dir, "empty.profiler_state.json")
	if err := os.WriteFile(stateFile, []byte(`{"entries":[]}`), 0o600); err != nil {
		t.Fatal(err)
	}

	plainCfg := filepath.Join(dir, "plain.json")
	if err := os.WriteFile(plainCfg, []byte(`{
  "databasePairs": [
    {
      "source": {"connectionString": "mongodb://127.0.0.1:27017/", "database": "app"},
      "target": {"connectionString": "mongodb://127.0.0.1:27018/", "database": "app_fs"}
    }
  ]
}`), 0o600); err != nil {
		t.Fatal(err)
	}

	// Without opt-in, plaintext --config is rejected with exit code 2.
	if _, _, err := runCLI([]string{"restore-profiler", "--config", plainCfg, "--from", stateFile}); err == nil {
		t.Fatal("expected plaintext --config to be rejected without --allow-insecure-transport")
	} else if ExitCode(err) != ExitCodeUsage {
		t.Errorf("ExitCode(restore-profiler plaintext) = %d, want 2", ExitCode(err))
	}

	// With --allow-insecure-transport, warning goes to stderr and empty state file succeeds cleanly.
	out, errOut, err := runCLI([]string{"restore-profiler", "--config", plainCfg, "--allow-insecure-transport", "--from", stateFile})
	if err != nil {
		t.Fatalf("restore-profiler --config --allow-insecure-transport err = %v", err)
	}
	if !strings.Contains(errOut, "WARNING:") {
		t.Errorf("expected insecure transport warning on stderr, got %q", errOut)
	}
	if !strings.Contains(out, "Restored profiler settings for 0 database(s)") {
		t.Errorf("restore-profiler stdout = %q, want restored summary", out)
	}

	// Config allowInsecureTransport=true can be overridden back to false via --allow-insecure-transport=false.
	optInCfg := filepath.Join(dir, "plain_optin.json")
	if err := os.WriteFile(optInCfg, []byte(`{
  "allowInsecureTransport": true,
  "databasePairs": [
    {
      "source": {"connectionString": "mongodb://127.0.0.1:27017/", "database": "app"},
      "target": {"connectionString": "mongodb://127.0.0.1:27018/", "database": "app_fs"}
    }
  ]
}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := runCLI([]string{"restore-profiler", "--config", optInCfg, "--allow-insecure-transport=false", "--from", stateFile}); err == nil {
		t.Fatal("expected --allow-insecure-transport=false to override config allowInsecureTransport=true")
	} else if ExitCode(err) != ExitCodeUsage {
		t.Errorf("ExitCode(restore-profiler tri-state false) = %d, want 2", ExitCode(err))
	}
}

func TestCLI_RuntimeOptionsJSONOutputAndLogLevel(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	simOut := filepath.Join(dir, "sim.json")

	// 1. version --json (via RuntimeOptions)
	var outBuf, errBuf bytes.Buffer
	err := RunWithOptions(context.Background(), []string{"version"}, RuntimeOptions{
		Stdout:     &outBuf,
		Stderr:     &errBuf,
		Getenv:     func(string) string { return "" },
		JSONOutput: true,
	})
	if err != nil {
		t.Fatalf("RunWithOptions(version, JSON): %v", err)
	}
	var verEnv struct {
		SchemaVersion int            `json:"schema_version"`
		Command       string         `json:"command"`
		Status        string         `json:"status"`
		Data          map[string]any `json:"data"`
	}
	if err := json.Unmarshal(outBuf.Bytes(), &verEnv); err != nil {
		t.Fatalf("version JSON unmarshal: %v (raw=%q)", err, outBuf.String())
	}
	if verEnv.SchemaVersion != JSONEnvelopeSchemaVersion || verEnv.Status != "ok" || verEnv.Data["capture_schema_version"] != schema.CurrentSchemaVersion {
		t.Errorf("version JSON envelope = %+v, want v1 ok with capture_schema_version=%s", verEnv, schema.CurrentSchemaVersion)
	}

	// 2. simulate --json
	outBuf.Reset()
	errBuf.Reset()
	err = RunWithOptions(context.Background(), []string{"simulate", "--duration-hours", "12", "--out", simOut}, RuntimeOptions{
		Stdout:     &outBuf,
		Stderr:     &errBuf,
		Getenv:     func(string) string { return "" },
		JSONOutput: true,
	})
	if err != nil {
		t.Fatalf("RunWithOptions(simulate, JSON): %v", err)
	}
	var simEnv struct {
		SchemaVersion int            `json:"schema_version"`
		Status        string         `json:"status"`
		Data          map[string]any `json:"data"`
	}
	if err := json.Unmarshal(outBuf.Bytes(), &simEnv); err != nil {
		t.Fatalf("simulate JSON unmarshal: %v (raw=%q)", err, outBuf.String())
	}
	if simEnv.SchemaVersion != 1 || simEnv.Status != "ok" || simEnv.Data["output_path"] != simOut {
		t.Errorf("simulate JSON envelope = %+v, want output_path=%s", simEnv, simOut)
	}

	// 3. status --json
	outBuf.Reset()
	errBuf.Reset()
	err = RunWithOptions(context.Background(), []string{"status", "--input", simOut}, RuntimeOptions{
		Stdout:     &outBuf,
		Stderr:     &errBuf,
		Getenv:     func(string) string { return "" },
		JSONOutput: true,
		LogLevel:   "error",
	})
	if err != nil {
		t.Fatalf("RunWithOptions(status, JSON): %v", err)
	}
	var statusEnv struct {
		SchemaVersion int    `json:"schema_version"`
		Status        string `json:"status"`
		Data          struct {
			PrivacyAudit struct {
				Pass bool `json:"pass"`
			} `json:"privacy_audit"`
		} `json:"data"`
	}
	if err := json.Unmarshal(outBuf.Bytes(), &statusEnv); err != nil {
		t.Fatalf("status JSON unmarshal: %v (raw=%q)", err, outBuf.String())
	}
	if statusEnv.SchemaVersion != 1 || statusEnv.Status != "ok" || !statusEnv.Data.PrivacyAudit.Pass {
		t.Errorf("status JSON envelope = %+v, want privacy_audit.pass=true", statusEnv)
	}
	if errBuf.Len() != 0 {
		t.Errorf("status JSON unexpected stderr = %q", errBuf.String())
	}

	// 4. Dual-state LogLevel filtering on status (.jsonl with truncated line -> info note).
	cpPath := filepath.Join(dir, "partial.jsonl")
	headerRec := `{"record_type":"header","header":{"schema_version":"1.0","cluster":{"topology_type":"replicaset","node_count":3,"nodes_unreachable":2}}}`
	if err := os.WriteFile(cpPath, []byte(headerRec+"\n{truncated-json\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		level    string
		wantNote bool
	}{
		{"", true},
		{"info", true},
		{"warn", false},
		{"error", false},
	} {
		outBuf.Reset()
		errBuf.Reset()
		err := RunWithOptions(context.Background(), []string{"status", "--input", cpPath}, RuntimeOptions{
			Stdout:     &outBuf,
			Stderr:     &errBuf,
			Getenv:     func(string) string { return "" },
			JSONOutput: true,
			LogLevel:   tc.level,
		})
		if err != nil {
			t.Fatalf("status(%q) err: %v", tc.level, err)
		}
		hasNote := strings.Contains(errBuf.String(), "skipped 1 malformed/truncated")
		if hasNote != tc.wantNote {
			t.Errorf("status LogLevel=%q: hasNote=%v (stderr=%q), want %v", tc.level, hasNote, errBuf.String(), tc.wantNote)
		}
		var env struct {
			Data struct {
				Cluster schema.ClusterMetadata `json:"cluster"`
			} `json:"data"`
		}
		if err := json.Unmarshal(outBuf.Bytes(), &env); err != nil {
			t.Fatalf("status JSON cluster decode: %v", err)
		}
		if env.Data.Cluster.NodesUnreachable != 2 {
			t.Errorf("status JSONL NodesUnreachable = %d, want 2", env.Data.Cluster.NodesUnreachable)
		}
	}

	// 5. Dual-state LogLevel filtering on restore-profiler plaintext transport warning.
	emptyState := filepath.Join(dir, "empty.profiler_state.json")
	if err := os.WriteFile(emptyState, []byte(`{"entries":[]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		level    string
		wantWarn bool
	}{
		{"", true},
		{"warn", true},
		{"error", false},
	} {
		outBuf.Reset()
		errBuf.Reset()
		err := RunWithOptions(context.Background(), []string{
			"restore-profiler", "--uri", "mongodb://127.0.0.1:27017/app",
			"--allow-insecure-transport", "--from", emptyState,
		}, RuntimeOptions{
			Stdout:   &outBuf,
			Stderr:   &errBuf,
			Getenv:   func(string) string { return "" },
			LogLevel: tc.level,
		})
		if err != nil {
			t.Fatalf("restore-profiler(%q) err: %v", tc.level, err)
		}
		hasWarn := strings.Contains(errBuf.String(), "[firesync assess] WARNING:")
		if hasWarn != tc.wantWarn {
			t.Errorf("restore-profiler LogLevel=%q: hasWarn=%v (stderr=%q), want %v", tc.level, hasWarn, errBuf.String(), tc.wantWarn)
		}
	}
}

func TestAuditCapturePrivacy_MultiURIAndSlashPassword(t *testing.T) {
	t.Parallel()

	// Mixed warning: first URI scrubbed, second URI unscrubbed -> MUST flag.
	mixed := &schema.WorkloadCapture{
		Warnings: []string{
			"primary ok mongodb://***:***@h1:27017/app but backup failed mongodb://admin:secret@h2:27017/app",
		},
	}
	if issues := auditCapturePrivacy(mixed); len(issues) != 1 {
		t.Errorf("mixed multi-URI warning issues = %v, want 1 finding", issues)
	}

	// Password containing '/' and '@' -> MUST flag.
	slashPW := &schema.WorkloadCapture{
		Warnings: []string{
			"dial failed mongodb://user:p@ss/word@h1:27017/app",
		},
	}
	if issues := auditCapturePrivacy(slashPW); len(issues) != 1 {
		t.Errorf("slash-password URI warning issues = %v, want 1 finding", issues)
	}

	// Clean scrubbed URIs + '@' in benign query param + SanitizeWarning output with trailing punctuation -> 0 findings.
	red := anonymize.New(false, "")
	sanitizedParen := red.SanitizeWarning("dial failed (mongodb://user:pass@host:27017/app?token=SecretTok); retrying", nil)
	sanitizedColon := red.SanitizeWarning("connect MongoDB (mongodb://user:pass@host:27017/app?tlsCertificateKeyFilePassword=KeyPass): timeout", nil)
	clean := &schema.WorkloadCapture{
		Warnings: []string{
			"ok mongodb://***:***@h1:27017/app?tag=a@b and mongodb://%2A%2A%2A:%2A%2A%2A@h2:27017/app and mongodb://localhost:27017/app?tag=x@y",
			sanitizedParen,
			sanitizedColon,
		},
	}
	if issues := auditCapturePrivacy(clean); len(issues) != 0 {
		t.Errorf("clean URI warning issues = %v, want 0 (sanitizedParen=%q sanitizedColon=%q)", issues, sanitizedParen, sanitizedColon)
	}
}
