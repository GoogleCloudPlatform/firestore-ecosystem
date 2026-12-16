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
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/collector"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/compat"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/hostenv"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/recommend"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/reportstore"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
)

func sampleSourceCapacity() *recommend.SourceClusterCapacity {
	return &recommend.SourceClusterCapacity{
		DataNodeCount:           3,
		SecondaryCount:          2,
		MinNodeCPUCores:         16,
		TotalDataNodeCPUCores:   48,
		MinNodeMemoryBytes:      64 << 30,
		MinWiredTigerCacheBytes: 32 << 30,
		MinConnectionsAvailable: 1200,
		MaxConnectionsCurrent:   120,
		HostInfoInspectedNodes:  3,
	}
}

func sampleRecommendFixtureCapture(anonymized bool) *schema.WorkloadCapture {
	dbName := "shop"
	collOrders := "orders"
	collEvents := "events"
	if anonymized {
		dbName = "db_0123456789"
		collOrders = "coll_0123456789"
		collEvents = "coll_abcdef0123"
	}
	return &schema.WorkloadCapture{
		SchemaVersion: schema.CurrentSchemaVersion,
		ToolVersion:   "firesync assess 1.0.0",
		GeneratedAt:   time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC),
		Label:         "continuous",
		Anonymized:    anonymized,
		Cluster: schema.ClusterMetadata{
			TopologyType:       "replicaset",
			MongoDBVersion:     "7.0.14",
			ReplicaSetName:     "rs0",
			NodeCount:          3,
			DatabasesScanned:   []string{dbName},
			OplogWindowSeconds: 72 * 3600,
		},
		Collections: []schema.CollectionCapture{
			{
				Database:                dbName,
				Collection:              collOrders,
				CollectionType:          "collection",
				DocumentCount:           500_000,
				AvgBSONBytes:            1200,
				LogicalBSONBytes:        600_000_000,
				SampledDocs:             100,
				HasPreAndPostImages:     true,
				NestedLongFieldNameHits: 5,
				IDTypeCounts:            map[string]int{"ObjectID": 100},
				Indexes: []schema.IndexCapture{
					{Name: "_id_", KeyFields: []string{"_id"}, KeyTypes: []string{"asc"}},
					{Name: "customer_1", KeyFields: []string{"customerId"}, KeyTypes: []string{"asc"}},
				},
			},
			{
				Database:            dbName,
				Collection:          collEvents,
				CollectionType:      "collection",
				DocumentCount:       200_000,
				AvgBSONBytes:        800,
				LogicalBSONBytes:    160_000_000,
				SampledDocs:         100,
				HasPreAndPostImages: true,
				IDTypeCounts:        map[string]int{"ObjectID": 100},
				Indexes: []schema.IndexCapture{
					{Name: "_id_", KeyFields: []string{"_id"}, KeyTypes: []string{"asc"}},
				},
			},
		},
	}
}

func fixedHostDetector(vcpus int, memGiB, diskGiB int64, nofile uint64) func(string) hostenv.HostProfile {
	return func(string) hostenv.HostProfile {
		return hostenv.HostProfile{
			OS:            "linux",
			Arch:          "amd64",
			VCPUs:         vcpus,
			MemoryBytes:   memGiB << 30,
			DiskFreeBytes: diskGiB << 30,
			NOFILESoft:    nofile,
			NOFILEHard:    nofile,
			Source:        hostenv.SourceDetected,
		}
	}
}

func TestAssessStartAndStatus_RecommendFlagOffInvariance(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	stateDir := filepath.Join(dir, ".firesync")
	capPath := filepath.Join(dir, "cap_off.json")

	var gotOpts collector.Options
	var stdout, stderr bytes.Buffer
	err := RunWithOptions(context.Background(), []string{
		"start",
		"--uri", "mongodb://db.example.com:27017/?tls=true",
		"--out", capPath,
		"--state-dir", stateDir,
	}, RuntimeOptions{
		Stdout:         &stdout,
		Stderr:         &stderr,
		Getenv:         func(string) string { return "" },
		DetectHostFunc: fixedHostDetector(16, 64, 200, 65536),
		CollectorFunc: func(_ context.Context, opts collector.Options) (*schema.WorkloadCapture, error) {
			gotOpts = opts
			cap := sampleRecommendFixtureCapture(false)
			if err := collector.WriteCaptureJSON(opts.OutputPath, cap); err != nil {
				return nil, err
			}
			return cap, nil
		},
	})
	if err != nil {
		t.Fatalf("assess start flag-off: %v", err)
	}
	if gotOpts.CollectSourceCapacity {
		t.Error("flag-off passed CollectSourceCapacity=true to collector")
	}
	if gotOpts.Duration != 1*time.Hour {
		t.Errorf("flag-off default Duration = %s, want 1h", gotOpts.Duration)
	}
	if strings.Contains(stdout.String(), "Recommended Migration Configuration") {
		t.Errorf("flag-off rendered recommendation section:\n%s", stdout.String())
	}

	// Verify status --json omits recommendation fields when flag is off.
	var statusOut, statusErr bytes.Buffer
	err = RunWithOptions(context.Background(), []string{
		"status",
		"--state-dir", stateDir,
		"--json",
	}, RuntimeOptions{
		Stdout: &statusOut,
		Stderr: &statusErr,
		Getenv: func(string) string { return "" },
	})
	if err != nil {
		t.Fatalf("assess status --json flag-off: %v", err)
	}
	var env struct {
		Status string              `json:"status"`
		Data   compat.AssessReport `json:"data"`
	}
	if err := json.Unmarshal(statusOut.Bytes(), &env); err != nil {
		t.Fatalf("unmarshal status JSON: %v\nraw: %s", err, statusOut.String())
	}
	if env.Data.ConfigRecommended || env.Data.ConfigRecommendation != nil {
		t.Errorf("flag-off status report unexpectedly populated recommendation: recommended=%v ptr=%v",
			env.Data.ConfigRecommended, env.Data.ConfigRecommendation)
	}
}

func TestAssessStart_RecommendConfigAndReportStorePersistence(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	stateDir := filepath.Join(dir, ".firesync")
	capPath := filepath.Join(dir, "cap_rec.json")

	// 1. Default --duration becomes 0s when --recommend-config is passed without --duration.
	var gotOpts collector.Options
	var startOut, startErr bytes.Buffer
	err := RunWithOptions(context.Background(), []string{
		"start",
		"--recommend-config",
		"--uri", "mongodb://db.example.com:27017/?tls=true",
		"--out", capPath,
		"--state-dir", stateDir,
		"--json",
	}, RuntimeOptions{
		Stdout:         &startOut,
		Stderr:         &startErr,
		Getenv:         func(string) string { return "" },
		DetectHostFunc: fixedHostDetector(16, 64, 250, 65536),
		CollectorFunc: func(_ context.Context, opts collector.Options) (*schema.WorkloadCapture, error) {
			gotOpts = opts
			if opts.CollectSourceCapacity && opts.OnSourceCapacity != nil {
				opts.OnSourceCapacity(sampleSourceCapacity())
			}
			cap := sampleRecommendFixtureCapture(false)
			if err := collector.WriteCaptureJSON(opts.OutputPath, cap); err != nil {
				return nil, err
			}
			return cap, nil
		},
	})
	if err != nil {
		t.Fatalf("assess start --recommend-config: %v", err)
	}
	if !gotOpts.CollectSourceCapacity {
		t.Error("expected CollectSourceCapacity=true when --recommend-config is set")
	}
	if gotOpts.Duration != 0 {
		t.Errorf("default Duration with --recommend-config = %s, want 0s", gotOpts.Duration)
	}

	var startEnv struct {
		SchemaVersion int                 `json:"schema_version"`
		Command       string              `json:"command"`
		Status        string              `json:"status"`
		Data          compat.AssessReport `json:"data"`
	}
	if err := json.Unmarshal(startOut.Bytes(), &startEnv); err != nil {
		t.Fatalf("unmarshal start JSON: %v\nraw: %s", err, startOut.String())
	}
	if startEnv.Status != "ok" || !startEnv.Data.ConfigRecommended || startEnv.Data.ConfigRecommendation == nil {
		t.Fatalf("unexpected recommendation report payload: %+v", startEnv.Data)
	}
	if startEnv.Data.ConfigRecommendation.HostProfile.VCPUs != 16 {
		t.Errorf("HostProfile.VCPUs = %d, want 16", startEnv.Data.ConfigRecommendation.HostProfile.VCPUs)
	}

	// 2. Explicit --duration overrides the 0s shortcut.
	var explicitOpts collector.Options
	var explicitOut, explicitErr bytes.Buffer
	err = RunWithOptions(context.Background(), []string{
		"start",
		"--recommend-config",
		"--duration", "15m",
		"--uri", "mongodb://db.example.com:27017/?tls=true",
		"--out", filepath.Join(dir, "cap_explicit.json"),
		"--state-dir", stateDir,
	}, RuntimeOptions{
		Stdout:         &explicitOut,
		Stderr:         &explicitErr,
		Getenv:         func(string) string { return "" },
		DetectHostFunc: fixedHostDetector(8, 32, 100, 65536),
		CollectorFunc: func(_ context.Context, opts collector.Options) (*schema.WorkloadCapture, error) {
			explicitOpts = opts
			if opts.CollectSourceCapacity && opts.OnSourceCapacity != nil {
				opts.OnSourceCapacity(sampleSourceCapacity())
			}
			cap := sampleRecommendFixtureCapture(false)
			if err := collector.WriteCaptureJSON(opts.OutputPath, cap); err != nil {
				return nil, err
			}
			return cap, nil
		},
	})
	if err != nil {
		t.Fatalf("assess start --recommend-config --duration 15m: %v", err)
	}
	if explicitOpts.Duration != 15*time.Minute {
		t.Errorf("explicit --duration = %s, want 15m", explicitOpts.Duration)
	}

	// 3. ReportStore --list surfaces recommend=on and human status renders the section.
	var listOut, listErr bytes.Buffer
	err = RunWithOptions(context.Background(), []string{
		"status",
		"--list",
		"--state-dir", stateDir,
	}, RuntimeOptions{
		Stdout: &listOut,
		Stderr: &listErr,
		Getenv: func(string) string { return "" },
	})
	if err != nil {
		t.Fatalf("assess status --list: %v", err)
	}
	if !strings.Contains(listOut.String(), "recommend=on") {
		t.Errorf("status --list missing recommend=on:\n%s", listOut.String())
	}

	var humanOut, humanErr bytes.Buffer
	err = RunWithOptions(context.Background(), []string{
		"status",
		"--report-id", startEnv.Data.ReportID,
		"--state-dir", stateDir,
	}, RuntimeOptions{
		Stdout: &humanOut,
		Stderr: &humanErr,
		Getenv: func(string) string { return "" },
	})
	if err != nil {
		t.Fatalf("assess status --report-id: %v", err)
	}
	for _, want := range []string{
		"Recommended Migration Configuration",
		"Target VM",
		"Source Capacity",
		"VM Sizing Fit",
		"Memory Budget",
		"Backfill",
		"CDC",
		"Key Rationale",
		"Required Inputs",
	} {
		if !strings.Contains(humanOut.String(), want) {
			t.Errorf("human report missing %q:\n%s", want, humanOut.String())
		}
	}
}

func TestAssessStatus_OfflineRecommendResizeAndConfigOut(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	capPath := filepath.Join(dir, "capture.json")
	cfgOutPath := filepath.Join(dir, "firesync_config.yaml")

	cap := sampleRecommendFixtureCapture(false)
	if err := collector.WriteCaptureJSON(capPath, cap); err != nil {
		t.Fatalf("write capture: %v", err)
	}

	// First write: --config-out implies --recommend-config, applies VM/QPS overrides, writes 0600 valid schemaVersion 1 YAML config.
	var out1, err1 bytes.Buffer
	err := RunWithOptions(context.Background(), []string{
		"status",
		"--input", capPath,
		"--target-vcpus", "32",
		"--target-memory-gb", "256",
		"--target-disk-gb", "400",
		"--expected-write-qps", "4000",
		"--source-impact", "high",
		"--config-out", cfgOutPath,
		"--json",
	}, RuntimeOptions{
		Stdout:         &out1,
		Stderr:         &err1,
		Getenv:         func(string) string { return "" },
		DetectHostFunc: fixedHostDetector(4, 8, 50, 1024),
	})
	if err != nil {
		t.Fatalf("assess status --config-out: %v", err)
	}

	var env struct {
		Status string              `json:"status"`
		Data   compat.AssessReport `json:"data"`
	}
	if err := json.Unmarshal(out1.Bytes(), &env); err != nil {
		t.Fatalf("unmarshal status JSON: %v", err)
	}
	rec := env.Data.ConfigRecommendation
	if rec == nil {
		t.Fatal("expected non-nil ConfigRecommendation")
	}
	if rec.HostProfile.Source != hostenv.SourceOverride || rec.HostProfile.VCPUs != 32 {
		t.Errorf("unexpected HostProfile after overrides: %+v", rec.HostProfile)
	}
	if rec.WorkloadProfile.WriteQPSSource != recommend.WriteQPSSourceOverride || rec.WorkloadProfile.DesignWriteQPS != 4000 {
		t.Errorf("unexpected WriteQPS after override: source=%q qps=%v", rec.WorkloadProfile.WriteQPSSource, rec.WorkloadProfile.DesignWriteQPS)
	}
	if rec.SourceImpact != string(recommend.SourceImpactHigh) {
		t.Errorf("SourceImpact = %q, want high", rec.SourceImpact)
	}
	if rec.ConfigOutPath != cfgOutPath {
		t.Errorf("ConfigOutPath = %q, want %q", rec.ConfigOutPath, cfgOutPath)
	}

	// Verify file permissions, YAML format, schemaVersion 1 validation, and LoadConfig once secret files exist.
	info, err := os.Stat(cfgOutPath)
	if err != nil {
		t.Fatalf("stat starter config: %v", err)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm() != 0o600 {
		t.Errorf("starter config permissions = %o, want 0600", info.Mode().Perm())
	}
	rawYAML, err := os.ReadFile(cfgOutPath)
	if err != nil {
		t.Fatalf("read starter YAML: %v", err)
	}
	if !strings.Contains(string(rawYAML), "schemaVersion: 1") || !strings.Contains(string(rawYAML), "connectionStringFile:") {
		t.Fatalf("starter config missing schemaVersion 1 YAML fields:\n%s", string(rawYAML))
	}
	v1Loaded, isYAML, err := config.LoadConfigV1Raw(cfgOutPath)
	if err != nil {
		t.Fatalf("config.LoadConfigV1Raw on generated starter YAML failed: %v", err)
	}
	if !isYAML || v1Loaded == nil {
		t.Fatalf("expected isYAML=true and non-nil ConfigV1, got isYAML=%v v1=%v", isYAML, v1Loaded)
	}
	if len(v1Loaded.Schema.DatabasePairs) != 1 || v1Loaded.Schema.DatabasePairs[0].Source.Database != "shop" {
		t.Errorf("unexpected databasePairs in generated v1 config: %+v", v1Loaded.Schema.DatabasePairs)
	}
	if v1Loaded.Schema.Transforms == nil || v1Loaded.Schema.Transforms.Fields == nil ||
		v1Loaded.Schema.Transforms.Fields.LongNestedFieldName == nil ||
		v1Loaded.Schema.Transforms.Fields.LongNestedFieldName.Action != config.TransformActionStringifyParent {
		t.Errorf("expected longNestedFieldName=stringify_parent from NestedLongFieldNameHits: %+v", v1Loaded.Schema.Transforms)
	}

	// Verify full config.LoadConfig succeeds once secret files are provisioned.
	srcSecretPath := filepath.Join(dir, "src.uri")
	dstSecretPath := filepath.Join(dir, "dst.uri")
	if err := os.WriteFile(srcSecretPath, []byte("mongodb+srv://u:p@src.example.mongodb.net/\n"), 0o600); err != nil {
		t.Fatalf("write src secret: %v", err)
	}
	if err := os.WriteFile(dstSecretPath, []byte("mongodb://u:p@dst.firestore.goog:443/shop?tls=true\n"), 0o600); err != nil {
		t.Fatalf("write dst secret: %v", err)
	}
	withRealSecrets := strings.ReplaceAll(string(rawYAML), recommend.PlaceholderSourceURIFile, srcSecretPath)
	withRealSecrets = strings.ReplaceAll(withRealSecrets, recommend.PlaceholderTargetURIFile, dstSecretPath)
	runtimePath := filepath.Join(dir, "runtime_v1.yaml")
	if err := os.WriteFile(runtimePath, []byte(withRealSecrets), 0o600); err != nil {
		t.Fatalf("write runtime yaml: %v", err)
	}
	loaded, err := config.LoadConfig(runtimePath)
	if err != nil {
		t.Fatalf("config.LoadConfig on generated YAML with real secret files failed: %v", err)
	}
	if !loaded.ConvertLongFieldNamesInNestedDocs {
		t.Error("expected ConvertLongFieldNamesInNestedDocs=true after LoadConfig")
	}

	// Explicit .json extension writes schemaVersion 1 JSON.
	jsonOutPath := filepath.Join(dir, "starter_v1.json")
	var jsonOut, jsonErr bytes.Buffer
	err = RunWithOptions(context.Background(), []string{
		"status",
		"--input", capPath,
		"--config-out", jsonOutPath,
	}, RuntimeOptions{
		Stdout:         &jsonOut,
		Stderr:         &jsonErr,
		Getenv:         func(string) string { return "" },
		DetectHostFunc: fixedHostDetector(8, 32, 100, 65536),
	})
	if err != nil {
		t.Fatalf("assess status --config-out .json: %v", err)
	}
	v1JSON, isYAMLJSON, err := config.LoadConfigV1Raw(jsonOutPath)
	if err != nil || v1JSON == nil || isYAMLJSON {
		t.Fatalf("LoadConfigV1Raw(.json) = (%v, isYAML=%v, err=%v), want non-nil JSON ConfigV1", v1JSON, isYAMLJSON, err)
	}

	// Second write without --overwrite must fail with exit code 2.
	var out2, err2 bytes.Buffer
	err = RunWithOptions(context.Background(), []string{
		"status",
		"--input", capPath,
		"--config-out", cfgOutPath,
	}, RuntimeOptions{
		Stdout:         &out2,
		Stderr:         &err2,
		Getenv:         func(string) string { return "" },
		DetectHostFunc: fixedHostDetector(8, 32, 100, 65536),
	})
	if err == nil {
		t.Fatal("expected error refusing overwrite without --overwrite")
	}
	if ExitCode(err) != 2 {
		t.Errorf("ExitCode = %d, want 2 (err=%v)", ExitCode(err), err)
	}

	// Third write with --overwrite succeeds.
	var out3, err3 bytes.Buffer
	err = RunWithOptions(context.Background(), []string{
		"status",
		"--input", capPath,
		"--target-vcpus", "8",
		"--target-memory-gb", "32",
		"--config-out", cfgOutPath,
		"--overwrite",
	}, RuntimeOptions{
		Stdout:         &out3,
		Stderr:         &err3,
		Getenv:         func(string) string { return "" },
		DetectHostFunc: fixedHostDetector(8, 32, 100, 65536),
	})
	if err != nil {
		t.Fatalf("assess status --config-out --overwrite: %v", err)
	}
	if !strings.Contains(out3.String(), "Config Written") {
		t.Errorf("expected Config Written line in output:\n%s", out3.String())
	}
}

func TestAssessStartAndStatus_ApplyConfigPreservesCredentialsAndMappings(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	stateDir := filepath.Join(dir, ".firesync")
	capPath := filepath.Join(dir, "cap.json")
	reportOutPath := filepath.Join(dir, "report.json")
	cfgPath := filepath.Join(dir, "mongodb_replication_config.json")

	const (
		srcSecret = "SuperSecretSourcePass99!"
		tgtSecret = "SuperSecretTargetPass88!"
		srcUser   = "prod_migrate_user"
		tgtUser   = "firestore_writer_user"
	)

	existingCfg := config.Config{
		DatabasePairs: []config.DatabasePair{
			{
				Source: config.SourceConfig{
					ConnectionString:  "mongodb+srv://" + srcUser + ":" + srcSecret + "@cluster0.example.mongodb.net/?retryWrites=true&w=majority",
					Database:          "shop",
					ReplicationMethod: "changestream",
				},
				Target: config.TargetConfig{
					ConnectionString: "mongodb://" + tgtUser + ":" + tgtSecret + "@target.firestore.example:443/shop-fs?tls=true&authMechanism=SCRAM-SHA-256",
					Database:         "shop-fs",
					Collections: []config.CollectionConfig{
						{SourceCollection: "orders", TargetCollection: "renamed_orders"},
					},
					Indexes: []config.IndexSyncConfig{
						{SourceCollection: "orders", IndexNames: []string{"customer_1"}},
					},
				},
			},
		},
		ConcurrentCollections:          1,
		IncrementalWorkerCount:         4096,
		IncrementalIncomingQueueSize:   16384,
		IncrementalProcessingQueueSize: 8192,
		DropEmptyFieldNames:            true, // Must stay true monotonically.
		Telemetry: config.TelemetryConfig{
			HTTPAddr:    "127.0.0.1:9090",
			MetricsFile: filepath.Join(dir, "metrics.json"),
		},
	}
	rawCfg, err := json.MarshalIndent(existingCfg, "", "  ")
	if err != nil {
		t.Fatalf("marshal existing config: %v", err)
	}
	if err := os.WriteFile(cfgPath, rawCfg, 0o600); err != nil {
		t.Fatalf("write existing config: %v", err)
	}

	var startOut, startErr bytes.Buffer
	err = RunWithOptions(context.Background(), []string{
		"start",
		"--config", cfgPath,
		"--apply-config",
		"--out", capPath,
		"--report-out", reportOutPath,
		"--state-dir", stateDir,
		"--json",
	}, RuntimeOptions{
		Stdout:         &startOut,
		Stderr:         &startErr,
		Getenv:         func(string) string { return "" },
		DetectHostFunc: fixedHostDetector(4, 8, 100, 65536),
		CollectorFunc: func(_ context.Context, opts collector.Options) (*schema.WorkloadCapture, error) {
			if opts.CollectSourceCapacity && opts.OnSourceCapacity != nil {
				opts.OnSourceCapacity(sampleSourceCapacity())
			}
			cap := sampleRecommendFixtureCapture(false)
			if err := collector.WriteCaptureJSON(opts.OutputPath, cap); err != nil {
				return nil, err
			}
			return cap, nil
		},
	})
	if err != nil {
		t.Fatalf("assess start --apply-config: %v", err)
	}

	// Verify applied config preserves secrets, mappings, indexes, telemetry, and updates tunables.
	updated, err := config.LoadConfig(cfgPath)
	if err != nil {
		t.Fatalf("LoadConfig after --apply-config failed: %v", err)
	}
	if updated.DatabasePairs[0].Source.ConnectionString != existingCfg.DatabasePairs[0].Source.ConnectionString {
		t.Errorf("source connectionString was modified")
	}
	if updated.DatabasePairs[0].Target.ConnectionString != existingCfg.DatabasePairs[0].Target.ConnectionString {
		t.Errorf("target connectionString was modified")
	}
	if len(updated.DatabasePairs[0].Target.Collections) != 1 || updated.DatabasePairs[0].Target.Collections[0].TargetCollection != "renamed_orders" {
		t.Errorf("custom target collections were not preserved: %+v", updated.DatabasePairs[0].Target.Collections)
	}
	if len(updated.DatabasePairs[0].Target.Indexes) != 1 || updated.DatabasePairs[0].Target.Indexes[0].IndexNames[0] != "customer_1" {
		t.Errorf("custom target indexes were not preserved: %+v", updated.DatabasePairs[0].Target.Indexes)
	}
	if updated.Telemetry.HTTPAddr != "127.0.0.1:9090" || updated.Telemetry.MetricsFile != existingCfg.Telemetry.MetricsFile {
		t.Errorf("telemetry config was not preserved: %+v", updated.Telemetry)
	}
	if !updated.DropEmptyFieldNames {
		t.Error("expected pre-existing DropEmptyFieldNames=true to be preserved monotonically")
	}
	if !updated.ConvertLongFieldNamesInNestedDocs {
		t.Error("expected ConvertLongFieldNamesInNestedDocs=true to be enabled from capture")
	}
	if updated.IncrementalWorkerCount >= 4096 {
		t.Errorf("expected IncrementalWorkerCount to be clamped down for 8 GiB VM, got %d", updated.IncrementalWorkerCount)
	}

	// Verify zero credential leakage across stdout JSON, --report-out, and ReportStore files.
	leaksToCheck := []string{srcSecret, tgtSecret, srcUser, tgtUser}
	checkNoSecrets := func(label, body string) {
		t.Helper()
		for _, secret := range leaksToCheck {
			if strings.Contains(body, secret) {
				t.Errorf("credential leak: %q appeared in %s", secret, label)
			}
		}
	}
	checkNoSecrets("assess start --json stdout", startOut.String())

	repBytes, err := os.ReadFile(reportOutPath)
	if err != nil {
		t.Fatalf("read --report-out: %v", err)
	}
	checkNoSecrets("--report-out JSON", string(repBytes))

	store := reportstore.New(stateDir)
	summaries, err := store.List()
	if err != nil || len(summaries) == 0 {
		t.Fatalf("expected persisted report in store: len=%d err=%v", len(summaries), err)
	}
	for _, s := range summaries {
		raw, rerr := os.ReadFile(s.ReportPath)
		if rerr != nil {
			t.Fatalf("read report store file %s: %v", s.ReportPath, rerr)
		}
		checkNoSecrets("ReportStore "+s.ReportID, string(raw))
	}

	// Verify offline `assess status --input <cap> --config <cfg> --apply-config` with larger VM overrides.
	var statusOut, statusErr bytes.Buffer
	err = RunWithOptions(context.Background(), []string{
		"status",
		"--input", capPath,
		"--config", cfgPath,
		"--apply-config",
		"--target-vcpus", "32",
		"--target-memory-gb", "128",
	}, RuntimeOptions{
		Stdout:         &statusOut,
		Stderr:         &statusErr,
		Getenv:         func(string) string { return "" },
		DetectHostFunc: fixedHostDetector(4, 8, 100, 65536),
	})
	if err != nil {
		t.Fatalf("offline assess status --apply-config: %v", err)
	}
	checkNoSecrets("assess status human stdout", statusOut.String())
	if !strings.Contains(statusOut.String(), "Config Applied") {
		t.Errorf("expected Config Applied output:\n%s", statusOut.String())
	}
	resized, err := config.LoadConfig(cfgPath)
	if err != nil {
		t.Fatalf("LoadConfig after offline --apply-config: %v", err)
	}
	if resized.DatabasePairs[0].Source.ConnectionString != existingCfg.DatabasePairs[0].Source.ConnectionString {
		t.Errorf("offline --apply-config altered source credentials")
	}
}

func TestAssessRecommend_ValidationErrorsAndAnonymizedRefusal(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	capPath := filepath.Join(dir, "cap.json")
	anonCapPath := filepath.Join(dir, "cap_anon.json")
	cfgPath := filepath.Join(dir, "cfg.json")

	if err := collector.WriteCaptureJSON(capPath, sampleRecommendFixtureCapture(false)); err != nil {
		t.Fatalf("write cap: %v", err)
	}
	if err := collector.WriteCaptureJSON(anonCapPath, sampleRecommendFixtureCapture(true)); err != nil {
		t.Fatalf("write anon cap: %v", err)
	}
	sampleCfg := config.Config{
		DatabasePairs: []config.DatabasePair{{
			Source: config.SourceConfig{ConnectionString: recommend.PlaceholderSourceURI, Database: "shop"},
			Target: config.TargetConfig{ConnectionString: recommend.PlaceholderTargetURI, Database: "shop"},
		}},
	}
	rawCfg, _ := json.MarshalIndent(sampleCfg, "", "  ")
	if err := os.WriteFile(cfgPath, rawCfg, 0o600); err != nil {
		t.Fatalf("write cfg: %v", err)
	}

	cases := []struct {
		name    string
		args    []string
		wantSub string
	}{
		{
			name:    "overwrite without config-out",
			args:    []string{"status", "--input", capPath, "--recommend-config", "--overwrite"},
			wantSub: "--overwrite requires --config-out",
		},
		{
			name:    "apply-config without config",
			args:    []string{"status", "--input", capPath, "--apply-config"},
			wantSub: "--apply-config requires --config",
		},
		{
			name:    "apply-config conflicts with config-out",
			args:    []string{"status", "--input", capPath, "--config", cfgPath, "--apply-config", "--config-out", filepath.Join(dir, "out.json")},
			wantSub: "cannot be used together",
		},
		{
			name:    "target-vcpus without recommend-config",
			args:    []string{"status", "--input", capPath, "--target-vcpus", "16"},
			wantSub: "require --recommend-config",
		},
		{
			name:    "source-impact without recommend-config",
			args:    []string{"status", "--input", capPath, "--source-impact", "low"},
			wantSub: "require --recommend-config",
		},
		{
			name:    "negative expected-write-qps",
			args:    []string{"status", "--input", capPath, "--recommend-config", "--expected-write-qps", "-10"},
			wantSub: "--expected-write-qps must be a finite number between",
		},
		{
			name:    "huge expected-write-qps overflow",
			args:    []string{"status", "--input", capPath, "--recommend-config", "--expected-write-qps", "1e308"},
			wantSub: "--expected-write-qps must be a finite number between",
		},
		{
			name:    "huge target-vcpus overflow",
			args:    []string{"status", "--input", capPath, "--recommend-config", "--target-vcpus", "1000000000"},
			wantSub: "--target-vcpus must be between 1 and",
		},
		{
			name:    "config-out dot directory preflight",
			args:    []string{"status", "--input", capPath, "--config-out", "."},
			wantSub: "is a directory",
		},
		{
			name:    "status config without recommend-config",
			args:    []string{"status", "--input", capPath, "--config", cfgPath},
			wantSub: "--config on assess status requires --recommend-config",
		},
		{
			name:    "zero target-memory-gb",
			args:    []string{"status", "--input", capPath, "--recommend-config", "--target-memory-gb", "0"},
			wantSub: "--target-memory-gb must be a finite number between",
		},
		{
			name:    "tiny target-memory-gb",
			args:    []string{"status", "--input", capPath, "--recommend-config", "--target-memory-gb", "1e-12"},
			wantSub: "--target-memory-gb must be a finite number between",
		},
		{
			name:    "overflow target-memory-gb",
			args:    []string{"status", "--input", capPath, "--recommend-config", "--target-memory-gb", "1e15"},
			wantSub: "--target-memory-gb must be a finite number between",
		},
		{
			name:    "invalid source-impact",
			args:    []string{"status", "--input", capPath, "--recommend-config", "--source-impact", "turbo"},
			wantSub: "invalid --source-impact",
		},
		{
			name:    "start apply-config with anonymize-names",
			args:    []string{"start", "--config", cfgPath, "--apply-config", "--anonymize-names", "--out", filepath.Join(dir, "x.json")},
			wantSub: "cannot be used with --anonymize-names",
		},
		{
			name:    "status apply-config on anonymized capture",
			args:    []string{"status", "--input", anonCapPath, "--config", cfgPath, "--apply-config"},
			wantSub: "anonymized capture",
		},
		{
			name:    "status list with recommend-config",
			args:    []string{"status", "--list", "--recommend-config"},
			wantSub: "--list cannot be combined",
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var stdout, stderr bytes.Buffer
			err := RunWithOptions(context.Background(), tc.args, RuntimeOptions{
				Stdout: &stdout,
				Stderr: &stderr,
				Getenv: func(string) string { return "" },
			})
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantSub)
			}
			if ExitCode(err) != 2 {
				t.Errorf("ExitCode = %d, want 2 (err=%v)", ExitCode(err), err)
			}
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Errorf("error = %q, want substring %q", err.Error(), tc.wantSub)
			}
		})
	}
}

func TestAssessStartAndStatus_SecurityAndSavedReportStateRegressions(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	stateDir := filepath.Join(dir, ".firesync")
	capPath := filepath.Join(dir, "cap.json")
	oldCfgPath := filepath.Join(dir, "old.json")
	newCfgPath := filepath.Join(dir, "new.json")
	starterOut := filepath.Join(dir, "starter.json")

	writeTLSConfig := func(path string) {
		t.Helper()
		c := config.Config{
			DatabasePairs: []config.DatabasePair{{
				Source: config.SourceConfig{ConnectionString: recommend.PlaceholderSourceURI, Database: "shop"},
				Target: config.TargetConfig{ConnectionString: recommend.PlaceholderTargetURI, Database: "shop-fs"},
			}},
			AllowInsecureTransport: false,
		}
		raw, _ := json.MarshalIndent(c, "", "  ")
		if err := os.WriteFile(path, raw, 0o600); err != nil {
			t.Fatalf("write config %s: %v", path, err)
		}
	}
	writeTLSConfig(oldCfgPath)
	writeTLSConfig(newCfgPath)

	// 1. --config-out collision must fail BEFORE CollectorFunc executes.
	existingOut := filepath.Join(dir, "already_exists.json")
	if err := os.WriteFile(existingOut, []byte("{}"), 0o600); err != nil {
		t.Fatalf("write existingOut: %v", err)
	}
	collectorCalled := false
	var preOut, preErr bytes.Buffer
	err := RunWithOptions(context.Background(), []string{
		"start",
		"--uri", "mongodb://db.example.com:27017/?tls=true",
		"--out", capPath,
		"--config-out", existingOut,
		"--state-dir", stateDir,
	}, RuntimeOptions{
		Stdout: &preOut,
		Stderr: &preErr,
		Getenv: func(string) string { return "" },
		CollectorFunc: func(_ context.Context, _ collector.Options) (*schema.WorkloadCapture, error) {
			collectorCalled = true
			return nil, nil
		},
	})
	if err == nil || ExitCode(err) != 2 {
		t.Fatalf("expected exit 2 on existing --config-out, got err=%v code=%d", err, ExitCode(err))
	}
	if collectorCalled {
		t.Fatal("CollectorFunc was called despite pre-existing --config-out without --overwrite")
	}

	// 2. --allow-insecure-transport on CLI must NEVER persist allowInsecureTransport=true into --config on --apply-config.
	var startOut, startErr bytes.Buffer
	err = RunWithOptions(context.Background(), []string{
		"start",
		"--config", oldCfgPath,
		"--allow-insecure-transport",
		"--apply-config",
		"--out", capPath,
		"--state-dir", stateDir,
		"--json",
	}, RuntimeOptions{
		Stdout:         &startOut,
		Stderr:         &startErr,
		Getenv:         func(string) string { return "" },
		DetectHostFunc: fixedHostDetector(8, 32, 100, 65536),
		CollectorFunc: func(_ context.Context, opts collector.Options) (*schema.WorkloadCapture, error) {
			if opts.CollectSourceCapacity && opts.OnSourceCapacity != nil {
				opts.OnSourceCapacity(sampleSourceCapacity())
			}
			cap := sampleRecommendFixtureCapture(false)
			if err := collector.WriteCaptureJSON(opts.OutputPath, cap); err != nil {
				return nil, err
			}
			return cap, nil
		},
	})
	if err != nil {
		t.Fatalf("assess start --allow-insecure-transport --apply-config: %v", err)
	}
	appliedOld, err := config.LoadConfig(oldCfgPath)
	if err != nil {
		t.Fatalf("reload oldCfgPath: %v", err)
	}
	if appliedOld.AllowInsecureTransport {
		t.Fatal("transient --allow-insecure-transport CLI flag was silently persisted into --config on disk")
	}

	var startEnv struct {
		Data compat.AssessReport `json:"data"`
	}
	if err := json.Unmarshal(startOut.Bytes(), &startEnv); err != nil {
		t.Fatalf("unmarshal start JSON: %v", err)
	}
	reportID := startEnv.Data.ReportID

	// 3. Running `assess status --report-id <id> --config-out starter.json` on a saved report that
	//    previously had ConfigApplied=true must clear ConfigApplied/AppliedChanges in output.
	var st1Out, st1Err bytes.Buffer
	err = RunWithOptions(context.Background(), []string{
		"status",
		"--report-id", reportID,
		"--config-out", starterOut,
		"--state-dir", stateDir,
	}, RuntimeOptions{
		Stdout:         &st1Out,
		Stderr:         &st1Err,
		Getenv:         func(string) string { return "" },
		DetectHostFunc: fixedHostDetector(8, 32, 100, 65536),
	})
	if err != nil {
		t.Fatalf("status --config-out on previously applied report: %v", err)
	}
	if !strings.Contains(st1Out.String(), "Config Written : "+starterOut) {
		t.Errorf("expected Config Written line for %s:\n%s", starterOut, st1Out.String())
	}
	if strings.Contains(st1Out.String(), "Config Applied") {
		t.Errorf("stale Config Applied appeared during --config-out:\n%s", st1Out.String())
	}

	// 4. Running `assess status --report-id <id> --config new.json --apply-config --target-vcpus 32`
	//    must report new.json (not old.json) AND preserve SourceCapacity from the saved report.
	var st2Out, st2Err bytes.Buffer
	err = RunWithOptions(context.Background(), []string{
		"status",
		"--report-id", reportID,
		"--config", newCfgPath,
		"--apply-config",
		"--target-vcpus", "32",
		"--target-memory-gb", "128",
		"--state-dir", stateDir,
	}, RuntimeOptions{
		Stdout:         &st2Out,
		Stderr:         &st2Err,
		Getenv:         func(string) string { return "" },
		DetectHostFunc: fixedHostDetector(8, 32, 100, 65536),
	})
	if err != nil {
		t.Fatalf("status --config new.json --apply-config: %v", err)
	}
	if !strings.Contains(st2Out.String(), "Config Applied : "+newCfgPath) {
		t.Errorf("expected Config Applied for %s (not %s):\n%s", newCfgPath, oldCfgPath, st2Out.String())
	}
	if strings.Contains(st2Out.String(), "Config Written") {
		t.Errorf("stale Config Written appeared during --apply-config:\n%s", st2Out.String())
	}
	if !strings.Contains(st2Out.String(), "Source Capacity: minCores=16") {
		t.Errorf("expected saved report SourceCapacity preserved during resize:\n%s", st2Out.String())
	}

	// 5. `assess start --config <plaintext> --allow-insecure-transport --apply-config` must fail fast BEFORE CollectorFunc.
	plaintextCfgPath := filepath.Join(dir, "plaintext.json")
	plainCfg := config.Config{
		DatabasePairs: []config.DatabasePair{{
			Source: config.SourceConfig{ConnectionString: "mongodb://localhost:27017", Database: "shop"},
			Target: config.TargetConfig{ConnectionString: "mongodb://localhost:27018", Database: "shop-fs"},
		}},
		AllowInsecureTransport: false,
	}
	rawPlain, _ := json.MarshalIndent(plainCfg, "", "  ")
	if err := os.WriteFile(plaintextCfgPath, rawPlain, 0o600); err != nil {
		t.Fatalf("write plaintext cfg: %v", err)
	}
	plainCollectorCalled := false
	var plainOut, plainErr bytes.Buffer
	err = RunWithOptions(context.Background(), []string{
		"start",
		"--config", plaintextCfgPath,
		"--allow-insecure-transport",
		"--apply-config",
		"--out", filepath.Join(dir, "plain_cap.json"),
		"--state-dir", stateDir,
	}, RuntimeOptions{
		Stdout: &plainOut,
		Stderr: &plainErr,
		Getenv: func(string) string { return "" },
		CollectorFunc: func(_ context.Context, _ collector.Options) (*schema.WorkloadCapture, error) {
			plainCollectorCalled = true
			return nil, nil
		},
	})
	if err == nil || ExitCode(err) != 2 {
		t.Fatalf("expected exit 2 on plaintext --config with --apply-config, got err=%v code=%d", err, ExitCode(err))
	}
	if plainCollectorCalled {
		t.Fatal("CollectorFunc ran despite plaintext --config without allowInsecureTransport=true on disk")
	}

	// 6. `assess status --report-id <id> --config new.json` without --recommend-config must fail with exit 2
	//    (never falsely claim Config Applied : new.json).
	var flagOffOut, flagOffErr bytes.Buffer
	err = RunWithOptions(context.Background(), []string{
		"status",
		"--report-id", reportID,
		"--config", newCfgPath,
		"--state-dir", stateDir,
	}, RuntimeOptions{
		Stdout: &flagOffOut,
		Stderr: &flagOffErr,
		Getenv: func(string) string { return "" },
	})
	if err == nil || ExitCode(err) != 2 {
		t.Fatalf("expected exit 2 on status --config without --recommend-config, got err=%v code=%d", err, ExitCode(err))
	}

	// 7. When linked capture is deleted:
	//    - `status --report-id <id> --config new.json --recommend-config` MUST error (never falsify Config Applied : new.json).
	//    - `status --report-id <id> --config new.json --apply-config` (without overrides) cleanly reuses saved recommendation.
	if err := os.Remove(capPath); err != nil {
		t.Fatalf("remove linked capture: %v", err)
	}
	var missOut, missErr bytes.Buffer
	err = RunWithOptions(context.Background(), []string{
		"status",
		"--report-id", reportID,
		"--config", newCfgPath,
		"--recommend-config",
		"--state-dir", stateDir,
	}, RuntimeOptions{
		Stdout: &missOut,
		Stderr: &missErr,
		Getenv: func(string) string { return "" },
	})
	if err == nil {
		t.Fatalf("expected error on missing linked capture with --config --recommend-config, got nil (stdout:\n%s)", missOut.String())
	}

	var reuseOut, reuseErr bytes.Buffer
	err = RunWithOptions(context.Background(), []string{
		"status",
		"--report-id", reportID,
		"--config", newCfgPath,
		"--apply-config",
		"--state-dir", stateDir,
	}, RuntimeOptions{
		Stdout: &reuseOut,
		Stderr: &reuseErr,
		Getenv: func(string) string { return "" },
	})
	if err != nil {
		t.Fatalf("expected --apply-config without overrides to reuse saved recommendation when capture is missing, got: %v", err)
	}
	if !strings.Contains(reuseOut.String(), "Config Applied : "+newCfgPath) {
		t.Errorf("expected Config Applied for %s:\n%s", newCfgPath, reuseOut.String())
	}
}

func TestAssessStartAndStatus_ApplyConfigV1YAMLPreservesSecretFilesAndSchema(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	stateDir := filepath.Join(dir, ".firesync")
	capPath := filepath.Join(dir, "cap.json")
	cfgPath := filepath.Join(dir, "firesync_config.yaml")

	const srcSecretPass = "TopSecretFromFile99!"
	srcSecretFile := filepath.Join(dir, "source_mongo_uri")
	dstSecretFile := filepath.Join(dir, "target_firestore_uri")
	if err := os.WriteFile(srcSecretFile, []byte("mongodb+srv://produser:"+srcSecretPass+"@cluster0.example.mongodb.net/\n"), 0o600); err != nil {
		t.Fatalf("write src secret file: %v", err)
	}
	if err := os.WriteFile(dstSecretFile, []byte("mongodb://fsuser:TargetSecret88!@target.firestore.goog:443/shop-fs?tls=true\n"), 0o600); err != nil {
		t.Fatalf("write dst secret file: %v", err)
	}

	initialYAML := `schemaVersion: 1
schema:
  stateDir: ./custom-state
  databasePairs:
    - source:
        connectionStringFile: ` + srcSecretFile + `
        database: shop
      target:
        connectionStringFile: ` + dstSecretFile + `
        database: shop-fs
        onDuplicate: upsert
      collections:
        exclude: [tmp_staging]
        rename:
          orders: orders_v2
      indexes:
        include:
          - collection: orders
            name: customer_1
            key: {customerId: 1}
            buildTiming: beforeBackfill
  transforms:
    fields:
      emptyFieldName:
        action: dlq
backfill:
  runner: local
  local:
    workers: 2
    rampUp:
      enabled: true
      strategy: static
      startQps: 500
      maxQps: 25000
      rampRatePerMin: 5000
cdc:
  workers: 4096
  forceOrderedOperations: true
logging:
  level: warn
  file: /var/log/firesync.log
verify:
  enabled: false
  sampleSize: 1000
`
	if err := os.WriteFile(cfgPath, []byte(initialYAML), 0o600); err != nil {
		t.Fatalf("write initial v1 yaml: %v", err)
	}

	// 1. assess start --config <v1.yaml> --apply-config resolves connectionStringFile for live capture
	//    and rewrites firesync_config.yaml in place WITHOUT expanding secrets into the YAML file.
	var gotURI string
	var startOut, startErr bytes.Buffer
	err := RunWithOptions(context.Background(), []string{
		"start",
		"--config", cfgPath,
		"--apply-config",
		"--out", capPath,
		"--state-dir", stateDir,
	}, RuntimeOptions{
		Stdout:         &startOut,
		Stderr:         &startErr,
		Getenv:         func(string) string { return "" },
		DetectHostFunc: fixedHostDetector(8, 32, 200, 65536),
		CollectorFunc: func(_ context.Context, opts collector.Options) (*schema.WorkloadCapture, error) {
			gotURI = opts.URI
			cap := sampleRecommendFixtureCapture(false)
			if err := collector.WriteCaptureJSON(opts.OutputPath, cap); err != nil {
				return nil, err
			}
			return cap, nil
		},
	})
	if err != nil {
		t.Fatalf("assess start --config v1.yaml --apply-config: %v", err)
	}
	if !strings.Contains(gotURI, srcSecretPass) {
		t.Errorf("collector did not receive resolved URI from connectionStringFile")
	}

	updatedRaw, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatalf("read updated v1 yaml: %v", err)
	}
	if strings.Contains(string(updatedRaw), srcSecretPass) || strings.Contains(string(updatedRaw), "TargetSecret88!") {
		t.Fatalf("SECURITY FAILURE: --apply-config leaked secret file contents into YAML:\n%s", string(updatedRaw))
	}
	updatedV1, isYAML, err := config.LoadConfigV1Raw(cfgPath)
	if err != nil || !isYAML || updatedV1 == nil {
		t.Fatalf("LoadConfigV1Raw after apply failed: v1=%v isYAML=%v err=%v", updatedV1, isYAML, err)
	}
	pair := updatedV1.Schema.DatabasePairs[0]
	if pair.Source.ConnectionStringFile != srcSecretFile || pair.Source.ConnectionString != "" {
		t.Errorf("source connectionStringFile clobbered: %+v", pair.Source)
	}
	if pair.Target.ConnectionStringFile != dstSecretFile || pair.Target.OnDuplicate != config.OnDuplicateUpsert {
		t.Errorf("target connectionStringFile/onDuplicate clobbered: %+v", pair.Target)
	}
	if updatedV1.Schema.StateDir != "./custom-state" {
		t.Errorf("stateDir clobbered: %q", updatedV1.Schema.StateDir)
	}
	if pair.Collections == nil || pair.Collections.Rename["orders"] != "orders_v2" {
		t.Errorf("collections rename clobbered: %+v", pair.Collections)
	}
	if !updatedV1.CDC.ForceOrderedOperations {
		t.Error("cdc.forceOrderedOperations was not preserved")
	}
	if updatedV1.Backfill.Local.RampUp.MaxQps != 25000 {
		t.Errorf("backfill.local.rampUp.maxQps = %v, want 25000 preserved", updatedV1.Backfill.Local.RampUp.MaxQps)
	}
	if updatedV1.Logging.Level != "warn" || updatedV1.Logging.File != "/var/log/firesync.log" {
		t.Errorf("logging level/file clobbered: %+v", updatedV1.Logging)
	}
	if updatedV1.Verify == nil || updatedV1.Verify.Enabled || updatedV1.Verify.SampleSize != 1000 {
		t.Errorf("verify block clobbered: %+v", updatedV1.Verify)
	}
	// Explicit emptyFieldName=dlq must be preserved, while unset longNestedFieldName is added monotonically.
	if updatedV1.Schema.Transforms.Fields.EmptyFieldName.Action != config.TransformActionDLQ {
		t.Errorf("explicit emptyFieldName=dlq overwritten: %+v", updatedV1.Schema.Transforms.Fields.EmptyFieldName)
	}
	if updatedV1.Schema.Transforms.Fields.LongNestedFieldName == nil ||
		updatedV1.Schema.Transforms.Fields.LongNestedFieldName.Action != config.TransformActionStringifyParent {
		t.Errorf("expected longNestedFieldName=stringify_parent added: %+v", updatedV1.Schema.Transforms.Fields)
	}

	// 2. Offline assess status --config <v1.yaml> --apply-config must succeed even when secret files do not exist on disk.
	if err := os.Remove(srcSecretFile); err != nil {
		t.Fatalf("remove src secret file: %v", err)
	}
	if err := os.Remove(dstSecretFile); err != nil {
		t.Fatalf("remove dst secret file: %v", err)
	}
	var offOut, offErr bytes.Buffer
	err = RunWithOptions(context.Background(), []string{
		"status",
		"--input", capPath,
		"--config", cfgPath,
		"--target-vcpus", "32",
		"--target-memory-gb", "128",
		"--apply-config",
	}, RuntimeOptions{
		Stdout:         &offOut,
		Stderr:         &offErr,
		Getenv:         func(string) string { return "" },
		DetectHostFunc: fixedHostDetector(4, 8, 100, 65536),
	})
	if err != nil {
		t.Fatalf("offline assess status --config v1.yaml --apply-config without local secret files failed: %v", err)
	}
	if !strings.Contains(offOut.String(), "Config Applied : "+cfgPath) {
		t.Errorf("expected Config Applied output:\n%s", offOut.String())
	}
}

func TestAssessStatus_PreExistingSavedReportWithoutConfigV1(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	stateDir := filepath.Join(dir, ".firesync")
	capPath := filepath.Join(dir, "cap.json")
	if err := collector.WriteCaptureJSON(capPath, sampleRecommendFixtureCapture(false)); err != nil {
		t.Fatalf("write capture: %v", err)
	}

	// Seed a saved report with ConfigRecommended=true and ConfigRecommendation != nil,
	// simulating a pre-v1 report whose ConfigV1 field is nil.
	var startOut, startErr bytes.Buffer
	if err := RunWithOptions(context.Background(), []string{
		"start",
		"--uri", "mongodb://src.example.com:27017/?tls=true",
		"--recommend-config",
		"--out", capPath,
		"--state-dir", stateDir,
	}, RuntimeOptions{
		Stdout:         &startOut,
		Stderr:         &startErr,
		Getenv:         func(string) string { return "" },
		DetectHostFunc: fixedHostDetector(8, 32, 200, 65536),
		CollectorFunc: func(_ context.Context, opts collector.Options) (*schema.WorkloadCapture, error) {
			cap := sampleRecommendFixtureCapture(false)
			if err := collector.WriteCaptureJSON(opts.OutputPath, cap); err != nil {
				return nil, err
			}
			return cap, nil
		},
	}); err != nil {
		t.Fatalf("seed assess start: %v", err)
	}

	store := reportstore.New(stateDir)
	savedRep, savedPath, err := store.Latest()
	if err != nil {
		t.Fatalf("store.Latest(): %v", err)
	}
	savedRep.ConfigRecommendation.ConfigV1 = nil
	rawRep, err := json.MarshalIndent(savedRep, "", "  ")
	if err != nil {
		t.Fatalf("marshal report without ConfigV1: %v", err)
	}
	if err := os.WriteFile(savedPath, rawRep, 0o600); err != nil {
		t.Fatalf("overwrite saved report: %v", err)
	}

	// 1. With linked capture present, assess status --report-id <id> --config-out re-evaluates ConfigV1 cleanly.
	outYAML := filepath.Join(dir, "generated.yaml")
	var stOut, stErr bytes.Buffer
	if err := RunWithOptions(context.Background(), []string{
		"status",
		"--report-id", savedRep.ReportID,
		"--config-out", outYAML,
		"--state-dir", stateDir,
	}, RuntimeOptions{
		Stdout:         &stOut,
		Stderr:         &stErr,
		Getenv:         func(string) string { return "" },
		DetectHostFunc: fixedHostDetector(8, 32, 200, 65536),
	}); err != nil {
		t.Fatalf("assess status --report-id --config-out on pre-v1 saved report failed: %v", err)
	}
	if _, isYAML, err := config.LoadConfigV1Raw(outYAML); err != nil || !isYAML {
		t.Fatalf("generated config-out YAML invalid: isYAML=%v err=%v", isYAML, err)
	}

	// 2. When linked capture is gone and ConfigV1 is nil:
	//    (a) bare `assess status --report-id <id> --recommend-config` MUST still succeed and preserve saved sizing,
	//    (b) `--config-out` and v1 `--apply-config` MUST return an actionable linked-capture error rather than "config must not be nil".
	if err := os.Remove(capPath); err != nil {
		t.Fatalf("remove linked capture: %v", err)
	}

	var viewOut, viewErr bytes.Buffer
	if err := RunWithOptions(context.Background(), []string{
		"status",
		"--report-id", savedRep.ReportID,
		"--recommend-config",
		"--state-dir", stateDir,
	}, RuntimeOptions{
		Stdout:         &viewOut,
		Stderr:         &viewErr,
		Getenv:         func(string) string { return "" },
		DetectHostFunc: fixedHostDetector(2, 4, 50, 1024), // different viewer host must not overwrite saved sizing
	}); err != nil {
		t.Fatalf("bare assess status --report-id --recommend-config on pre-v1 saved report without capture failed: %v", err)
	}
	if !strings.Contains(viewOut.String(), "8 vCPU") {
		t.Errorf("expected bare --recommend-config to preserve saved 8 vCPU sizing, got:\n%s", viewOut.String())
	}

	outYAML2 := filepath.Join(dir, "generated2.yaml")
	var failOut, failErr bytes.Buffer
	err = RunWithOptions(context.Background(), []string{
		"status",
		"--report-id", savedRep.ReportID,
		"--config-out", outYAML2,
		"--state-dir", stateDir,
	}, RuntimeOptions{
		Stdout:         &failOut,
		Stderr:         &failErr,
		Getenv:         func(string) string { return "" },
		DetectHostFunc: fixedHostDetector(8, 32, 200, 65536),
	})
	if err == nil || strings.Contains(err.Error(), "config must not be nil") || !strings.Contains(err.Error(), "linked capture") {
		t.Errorf("expected actionable linked-capture error for missing ConfigV1 --config-out, got: %v", err)
	}

	v1CfgPath := filepath.Join(dir, "existing_v1.yaml")
	if err := os.WriteFile(v1CfgPath, []byte("schemaVersion: 1\nschema:\n  databasePairs:\n    - source: {connectionStringFile: /run/secrets/src, database: shop}\n      target: {connectionStringFile: /run/secrets/dst, database: shop-fs}\n"), 0o600); err != nil {
		t.Fatalf("write existing v1 yaml: %v", err)
	}
	failOut.Reset()
	failErr.Reset()
	err = RunWithOptions(context.Background(), []string{
		"status",
		"--report-id", savedRep.ReportID,
		"--config", v1CfgPath,
		"--apply-config",
		"--state-dir", stateDir,
	}, RuntimeOptions{
		Stdout:         &failOut,
		Stderr:         &failErr,
		Getenv:         func(string) string { return "" },
		DetectHostFunc: fixedHostDetector(8, 32, 200, 65536),
	})
	if err == nil || !strings.Contains(err.Error(), "linked capture") {
		t.Errorf("expected actionable linked-capture error for missing ConfigV1 v1 --apply-config, got: %v", err)
	}
}

func TestAssessStatus_ApplyConfigV1JSONPreservesJSONFormat(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	capPath := filepath.Join(dir, "cap.json")
	if err := collector.WriteCaptureJSON(capPath, sampleRecommendFixtureCapture(false)); err != nil {
		t.Fatalf("write capture: %v", err)
	}
	v1JSONPath := filepath.Join(dir, "firesync_config.json")
	initialJSON := `{
  "schemaVersion": 1,
  "schema": {
    "stateDir": "./json-state",
    "databasePairs": [
      {
        "source": { "connectionStringFile": "/run/secrets/src_json", "database": "shop" },
        "target": { "connectionStringFile": "/run/secrets/dst_json", "database": "shop-fs" }
      }
    ]
  },
  "backfill": {
    "runner": "local",
    "local": { "workers": 1 }
  }
}
`
	if err := os.WriteFile(v1JSONPath, []byte(initialJSON), 0o600); err != nil {
		t.Fatalf("write v1 json: %v", err)
	}

	var out, errBuf bytes.Buffer
	if err := RunWithOptions(context.Background(), []string{
		"status",
		"--input", capPath,
		"--config", v1JSONPath,
		"--apply-config",
	}, RuntimeOptions{
		Stdout:         &out,
		Stderr:         &errBuf,
		Getenv:         func(string) string { return "" },
		DetectHostFunc: fixedHostDetector(8, 32, 200, 65536),
	}); err != nil {
		t.Fatalf("assess status --config v1.json --apply-config: %v", err)
	}

	raw, err := os.ReadFile(v1JSONPath)
	if err != nil {
		t.Fatalf("read updated v1 json: %v", err)
	}
	trimmed := strings.TrimSpace(string(raw))
	if !strings.HasPrefix(trimmed, "{") {
		t.Fatalf("expected v1 JSON format preserved (starts with '{'), got:\n%s", trimmed)
	}
	updatedV1, isYAML, err := config.LoadConfigV1Raw(v1JSONPath)
	if err != nil || isYAML || updatedV1 == nil {
		t.Fatalf("LoadConfigV1Raw(updated v1 json) = (v1=%v, isYAML=%v, err=%v), want JSON v1", updatedV1, isYAML, err)
	}
	if updatedV1.Schema.DatabasePairs[0].Source.ConnectionStringFile != "/run/secrets/src_json" ||
		updatedV1.Schema.StateDir != "./json-state" {
		t.Errorf("v1 JSON apply clobbered schema fields: %+v", updatedV1.Schema)
	}
}

func TestAssessStart_ConfigV1AllowInsecureTransportFlags(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	stateDir := filepath.Join(dir, ".firesync")

	// 1. v1 config with allowInsecureTransport: true and plaintext inline URI MUST fail when CLI passes --allow-insecure-transport=false.
	cfgInsecureTrue := filepath.Join(dir, "insecure_true.yaml")
	if err := os.WriteFile(cfgInsecureTrue, []byte(`schemaVersion: 1
allowInsecureTransport: true
schema:
  databasePairs:
    - source:
        connectionString: mongodb://localhost:27017/
        database: shop
      target:
        connectionString: mongodb://localhost:27018/
        database: shop-fs
`), 0o600); err != nil {
		t.Fatalf("write insecure_true.yaml: %v", err)
	}

	var out, errBuf bytes.Buffer
	err := RunWithOptions(context.Background(), []string{
		"start",
		"--config", cfgInsecureTrue,
		"--uri", "mongodb://src.example.com:27017/?tls=true",
		"--allow-insecure-transport=false",
		"--state-dir", stateDir,
	}, RuntimeOptions{
		Stdout: &out,
		Stderr: &errBuf,
		Getenv: func(string) string { return "" },
		CollectorFunc: func(context.Context, collector.Options) (*schema.WorkloadCapture, error) {
			t.Fatal("collector must not be called when --allow-insecure-transport=false rejects plaintext v1 config")
			return nil, nil
		},
	})
	if err == nil || !strings.Contains(err.Error(), "transport security policy") {
		t.Errorf("expected transport security policy error for --allow-insecure-transport=false, got: %v", err)
	}

	// 2. v1 config with plaintext inline URI and allowInsecureTransport omitted MUST succeed with --allow-insecure-transport
	//    AND preserve loadedConfigV1 (carrying target.database and stateDir into generated --config-out).
	cfgPlain := filepath.Join(dir, "plain.yaml")
	if err := os.WriteFile(cfgPlain, []byte(`schemaVersion: 1
schema:
  stateDir: ./dev-state
  databasePairs:
    - source:
        connectionString: mongodb://localhost:27017/
        database: shop
      target:
        connectionString: mongodb://localhost:27018/
        database: dev-shop-fs
`), 0o600); err != nil {
		t.Fatalf("write plain.yaml: %v", err)
	}
	outYAML := filepath.Join(dir, "dev_out.yaml")
	capPath := filepath.Join(dir, "dev_cap.json")
	out.Reset()
	errBuf.Reset()
	err = RunWithOptions(context.Background(), []string{
		"start",
		"--config", cfgPlain,
		"--allow-insecure-transport",
		"--config-out", outYAML,
		"--out", capPath,
		"--state-dir", stateDir,
	}, RuntimeOptions{
		Stdout:         &out,
		Stderr:         &errBuf,
		Getenv:         func(string) string { return "" },
		DetectHostFunc: fixedHostDetector(8, 32, 200, 65536),
		CollectorFunc: func(_ context.Context, opts collector.Options) (*schema.WorkloadCapture, error) {
			if !opts.AllowInsecureTransport {
				t.Errorf("expected collector AllowInsecureTransport=true")
			}
			cap := sampleRecommendFixtureCapture(false)
			if err := collector.WriteCaptureJSON(opts.OutputPath, cap); err != nil {
				return nil, err
			}
			return cap, nil
		},
	})
	if err != nil {
		t.Fatalf("assess start --config plain.yaml --allow-insecure-transport failed: %v", err)
	}
	genV1, isYAML, err := config.LoadConfigV1Raw(outYAML)
	if err != nil || !isYAML || genV1 == nil {
		t.Fatalf("LoadConfigV1Raw(dev_out.yaml) = (v1=%v, isYAML=%v, err=%v)", genV1, isYAML, err)
	}
	if genV1.Schema.StateDir != "./dev-state" || genV1.Schema.DatabasePairs[0].Target.Database != "dev-shop-fs" {
		t.Errorf("loadedConfigV1 was dropped under --allow-insecure-transport=true: stateDir=%q target.database=%q",
			genV1.Schema.StateDir, genV1.Schema.DatabasePairs[0].Target.Database)
	}
}

func TestAssessStart_ConfigV1ReadOnlyDoesNotRequireTargetSecretFile(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	stateDir := filepath.Join(dir, ".firesync")
	capPath := filepath.Join(dir, "cap.json")
	srcSecretFile := filepath.Join(dir, "src_uri")
	if err := os.WriteFile(srcSecretFile, []byte("mongodb+srv://rouser:ropass@cluster0.example.mongodb.net/\n"), 0o600); err != nil {
		t.Fatalf("write src secret file: %v", err)
	}

	cfgPath := filepath.Join(dir, "starter.yaml")
	yamlBody := `schemaVersion: 1
schema:
  databasePairs:
    - source:
        connectionStringFile: ` + srcSecretFile + `
        database: shop
      target:
        connectionStringFile: /nonexistent/path/target_firestore_uri
        database: shop-fs
`
	if err := os.WriteFile(cfgPath, []byte(yamlBody), 0o600); err != nil {
		t.Fatalf("write starter.yaml: %v", err)
	}

	var gotURI string
	var out, errBuf bytes.Buffer
	err := RunWithOptions(context.Background(), []string{
		"start",
		"--config", cfgPath,
		"--out", capPath,
		"--state-dir", stateDir,
	}, RuntimeOptions{
		Stdout:         &out,
		Stderr:         &errBuf,
		Getenv:         func(string) string { return "" },
		DetectHostFunc: fixedHostDetector(8, 32, 200, 65536),
		CollectorFunc: func(_ context.Context, opts collector.Options) (*schema.WorkloadCapture, error) {
			gotURI = opts.URI
			cap := sampleRecommendFixtureCapture(false)
			if err := collector.WriteCaptureJSON(opts.OutputPath, cap); err != nil {
				return nil, err
			}
			return cap, nil
		},
	})
	if err != nil {
		t.Fatalf("read-only assess start --config starter.yaml with missing target.connectionStringFile failed: %v", err)
	}
	if !strings.Contains(gotURI, "cluster0.example.mongodb.net") {
		t.Errorf("expected resolved source URI from source.connectionStringFile, got %q", gotURI)
	}
}
