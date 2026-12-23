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
	if startEnv.Data.ConfigRecommendation.HostProfile.Source != hostenv.SourceRecommendedVM || startEnv.Data.ConfigRecommendation.HostProfile.VCPUs != 4 {
		t.Errorf("HostProfile = %+v, want SourceRecommendedVM with 4 vCPUs (small tier)", startEnv.Data.ConfigRecommendation.HostProfile)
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
		"Host Sizing",
		"Source Capacity",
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
	cfgOutPath := filepath.Join(dir, "recommended_placeholder.json")

	cap := sampleRecommendFixtureCapture(false)
	if err := collector.WriteCaptureJSON(capPath, cap); err != nil {
		t.Fatalf("write capture: %v", err)
	}

	// First write (default mode): --config-out implies --recommend-config, does NOT inspect local VM,
	// recommends host to provision based on MongoDB workload/QPS, and writes 0600 placeholder JSON.
	detectCalled := false
	var out1, err1 bytes.Buffer
	err := RunWithOptions(context.Background(), []string{
		"status",
		"--input", capPath,
		"--expected-write-qps", "4000",
		"--source-impact", "high",
		"--config-out", cfgOutPath,
		"--json",
	}, RuntimeOptions{
		Stdout: &out1,
		Stderr: &err1,
		Getenv: func(string) string { return "" },
		DetectHostFunc: func(string) hostenv.HostProfile {
			detectCalled = true
			return fixedHostDetector(4, 8, 50, 1024)(".")
		},
	})
	if err != nil {
		t.Fatalf("assess status --config-out: %v", err)
	}
	if detectCalled {
		t.Fatal("DetectHostFunc was called by default without --assess-migration-vm")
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
	if rec.HostProfile.Source != hostenv.SourceRecommendedVM || rec.HostProfile.VCPUs != 32 {
		t.Errorf("unexpected HostProfile for recommended host (4000 QPS -> large/32 vCPU): %+v", rec.HostProfile)
	}
	if rec.RecommendedVM.FitStatus != recommend.VMFitRecommended {
		t.Errorf("RecommendedVM.FitStatus = %q, want %q", rec.RecommendedVM.FitStatus, recommend.VMFitRecommended)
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

	// Verify file permissions and placeholder JSON schema.
	info, err := os.Stat(cfgOutPath)
	if err != nil {
		t.Fatalf("stat placeholder config: %v", err)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm() != 0o600 {
		t.Errorf("placeholder config permissions = %o, want 0600", info.Mode().Perm())
	}
	rawJSON, err := os.ReadFile(cfgOutPath)
	if err != nil {
		t.Fatalf("read placeholder JSON: %v", err)
	}
	var ph recommend.PlaceholderMigrationConfig
	if err := json.Unmarshal(rawJSON, &ph); err != nil {
		t.Fatalf("unmarshal placeholder JSON: %v", err)
	}
	if ph.SchemaStatus != recommend.PlaceholderSchemaStatus {
		t.Errorf("SchemaStatus = %q, want %q", ph.SchemaStatus, recommend.PlaceholderSchemaStatus)
	}
	if ph.SourceConnection.ConnectionString == "" {
		t.Error("expected non-empty placeholder source_connection.connectionString")
	}
	if !ph.RecommendedParameters.ConvertLongFieldNamesInNestedDocs {
		t.Error("expected ConvertLongFieldNamesInNestedDocs=true in recommended_parameters")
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

	// Third write with --assess-migration-vm --overwrite inspects the running VM and tunes to it.
	vmAssessed := false
	var out3, err3 bytes.Buffer
	err = RunWithOptions(context.Background(), []string{
		"status",
		"--input", capPath,
		"--assess-migration-vm",
		"--config-out", cfgOutPath,
		"--overwrite",
	}, RuntimeOptions{
		Stdout: &out3,
		Stderr: &err3,
		Getenv: func(string) string { return "" },
		DetectHostFunc: func(dir string) hostenv.HostProfile {
			vmAssessed = true
			return fixedHostDetector(8, 32, 100, 65536)(dir)
		},
	})
	if err != nil {
		t.Fatalf("assess status --assess-migration-vm --config-out --overwrite: %v", err)
	}
	if !vmAssessed {
		t.Fatal("expected DetectHostFunc to be called when --assess-migration-vm is set")
	}
	if !strings.Contains(out3.String(), "Migration VM") || !strings.Contains(out3.String(), "VM Sizing Fit") {
		t.Errorf("expected Migration VM and VM Sizing Fit lines under --assess-migration-vm:\n%s", out3.String())
	}
	if !strings.Contains(out3.String(), "Config Written") {
		t.Errorf("expected Config Written line in output:\n%s", out3.String())
	}
}

func TestAssessRecommend_ValidationErrors(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	capPath := filepath.Join(dir, "cap.json")
	cfgPath := filepath.Join(dir, "cfg.json")

	if err := collector.WriteCaptureJSON(capPath, sampleRecommendFixtureCapture(false)); err != nil {
		t.Fatalf("write cap: %v", err)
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
			name:    "invalid source-impact",
			args:    []string{"status", "--input", capPath, "--recommend-config", "--source-impact", "turbo"},
			wantSub: "invalid --source-impact",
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

func TestAssessStart_ConfigOutPreflightAndDedicatedAssessJSONConfig(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	stateDir := filepath.Join(dir, ".firesync")
	capPath := filepath.Join(dir, "cap.json")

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

	// 2. Dedicated assess JSON config with shared source_connection_file + CLI flag override precedence.
	uriFile := filepath.Join(dir, "source.uri")
	if err := os.WriteFile(uriFile, []byte("mongodb+srv://ro@shared.example.mongodb.net/\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	scFile := filepath.Join(dir, "source_connection.json")
	if err := os.WriteFile(scFile, []byte(`{"connectionStringFile":"./source.uri"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	assessCfgPath := filepath.Join(dir, "assess_config.json")
	assessCfgRaw := `{
  "source_connection_file": "./source_connection.json",
  "databases": ["shop"],
  "duration": "30m",
  "poll_interval": "15s",
  "label": "peak",
  "anonymize_names": true,
  "out": "` + filepath.ToSlash(capPath) + `"
}`
	if err := os.WriteFile(assessCfgPath, []byte(assessCfgRaw), 0o600); err != nil {
		t.Fatal(err)
	}

	var gotOpts collector.Options
	var outBuf, errBuf bytes.Buffer
	err = RunWithOptions(context.Background(), []string{
		"start",
		"--config", assessCfgPath,
		"--label", "cli-override",
		"--state-dir", stateDir,
	}, RuntimeOptions{
		Stdout: &outBuf,
		Stderr: &errBuf,
		Getenv: func(string) string { return "" },
		CollectorFunc: func(_ context.Context, opts collector.Options) (*schema.WorkloadCapture, error) {
			gotOpts = opts
			cap := sampleRecommendFixtureCapture(true)
			if err := collector.WriteCaptureJSON(opts.OutputPath, cap); err != nil {
				return nil, err
			}
			return cap, nil
		},
	})
	if err != nil {
		t.Fatalf("assess start --config assess_config.json: %v", err)
	}
	if gotOpts.URI != "mongodb+srv://ro@shared.example.mongodb.net/" {
		t.Errorf("URI = %q, want shared source_connection URI", gotOpts.URI)
	}
	if gotOpts.Duration != 30*time.Minute || gotOpts.PollInterval != 15*time.Second {
		t.Errorf("Duration/PollInterval = %s / %s, want 30m / 15s", gotOpts.Duration, gotOpts.PollInterval)
	}
	if gotOpts.Label != "cli-override" {
		t.Errorf("Label = %q, want cli-override (CLI flag must override config)", gotOpts.Label)
	}
	if !gotOpts.AnonymizeNames {
		t.Error("expected AnonymizeNames=true from assess_config.json")
	}
}

func TestAssessStart_RecommendConfigJSONGatingDurationAndCLIOverride(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	capPath := filepath.Join(dir, "cap.json")
	recOut := filepath.Join(dir, "should_not_exist.json")

	// 1. recommend_config.enabled=false in JSON suppresses subfields (source_impact, config_out, assess_migration_vm) cleanly.
	cfgDisabled := filepath.Join(dir, "assess_disabled.json")
	if err := os.WriteFile(cfgDisabled, []byte(`{
  "source_connection": {"connectionString": "mongodb://db.example.com:27017/?tls=true"},
  "out": "`+filepath.ToSlash(capPath)+`",
  "recommend_config": {
    "enabled": false,
    "assess_migration_vm": true,
    "source_impact": "low",
    "config_out": "`+filepath.ToSlash(recOut)+`"
  }
}`), 0o600); err != nil {
		t.Fatal(err)
	}

	detectCalled := false
	var gotOpts collector.Options
	var outBuf, errBuf bytes.Buffer
	if err := RunWithOptions(context.Background(), []string{
		"start", "--config", cfgDisabled, "--state-dir", filepath.Join(dir, ".fs1"),
	}, RuntimeOptions{
		Stdout: &outBuf,
		Stderr: &errBuf,
		Getenv: func(string) string { return "" },
		DetectHostFunc: func(string) hostenv.HostProfile {
			detectCalled = true
			return hostenv.HostProfile{VCPUs: 8, MemoryBytes: 16 << 30, Source: hostenv.SourceDetected}
		},
		CollectorFunc: func(_ context.Context, opts collector.Options) (*schema.WorkloadCapture, error) {
			gotOpts = opts
			return sampleRecommendFixtureCapture(false), nil
		},
	}); err != nil {
		t.Fatalf("enabled=false in assess_config.json failed: %v", err)
	}
	if gotOpts.CollectSourceCapacity || detectCalled {
		t.Fatalf("enabled=false leaked CollectSourceCapacity=%v or DetectHostFunc=%v", gotOpts.CollectSourceCapacity, detectCalled)
	}
	if _, err := os.Stat(recOut); !os.IsNotExist(err) {
		t.Fatalf("enabled=false unexpectedly wrote %s", recOut)
	}

	// 2. CLI --recommend-config=false overrides recommend_config.enabled=true + subfields in JSON.
	cfgEnabled := filepath.Join(dir, "assess_enabled.json")
	if err := os.WriteFile(cfgEnabled, []byte(`{
  "source_connection": {"connectionString": "mongodb://db.example.com:27017/?tls=true"},
  "duration": "12h",
  "out": "`+filepath.ToSlash(capPath)+`",
  "recommend_config": {
    "enabled": true,
    "assess_migration_vm": true,
    "source_impact": "low",
    "config_out": "`+filepath.ToSlash(recOut)+`"
  }
}`), 0o600); err != nil {
		t.Fatal(err)
	}

	detectCalled = false
	gotOpts = collector.Options{}
	outBuf.Reset()
	if err := RunWithOptions(context.Background(), []string{
		"start", "--config", cfgEnabled, "--recommend-config=false", "--state-dir", filepath.Join(dir, ".fs2"),
	}, RuntimeOptions{
		Stdout: &outBuf,
		Stderr: &errBuf,
		Getenv: func(string) string { return "" },
		DetectHostFunc: func(string) hostenv.HostProfile {
			detectCalled = true
			return hostenv.HostProfile{VCPUs: 8, MemoryBytes: 16 << 30, Source: hostenv.SourceDetected}
		},
		CollectorFunc: func(_ context.Context, opts collector.Options) (*schema.WorkloadCapture, error) {
			gotOpts = opts
			return sampleRecommendFixtureCapture(false), nil
		},
	}); err != nil {
		t.Fatalf("--recommend-config=false override failed: %v", err)
	}
	if gotOpts.CollectSourceCapacity || detectCalled {
		t.Fatalf("--recommend-config=false leaked CollectSourceCapacity=%v or DetectHostFunc=%v", gotOpts.CollectSourceCapacity, detectCalled)
	}
	if _, err := os.Stat(recOut); !os.IsNotExist(err) {
		t.Fatalf("--recommend-config=false unexpectedly wrote %s", recOut)
	}

	// 3. Running assess_enabled.json without CLI override preserves duration=12h (not clobbered to 0s)
	// while enabling CollectSourceCapacity, DetectHostFunc, and --config-out.
	detectCalled = false
	gotOpts = collector.Options{}
	outBuf.Reset()
	if err := RunWithOptions(context.Background(), []string{
		"start", "--config", cfgEnabled, "--state-dir", filepath.Join(dir, ".fs3"),
	}, RuntimeOptions{
		Stdout: &outBuf,
		Stderr: &errBuf,
		Getenv: func(string) string { return "" },
		DetectHostFunc: func(string) hostenv.HostProfile {
			detectCalled = true
			return hostenv.HostProfile{VCPUs: 8, MemoryBytes: 16 << 30, Source: hostenv.SourceDetected}
		},
		CollectorFunc: func(_ context.Context, opts collector.Options) (*schema.WorkloadCapture, error) {
			gotOpts = opts
			return sampleRecommendFixtureCapture(false), nil
		},
	}); err != nil {
		t.Fatalf("assess_enabled.json failed: %v", err)
	}
	if gotOpts.Duration != 12*time.Hour {
		t.Errorf("Duration = %s, want 12h preserved from assess_config.json", gotOpts.Duration)
	}
	if !gotOpts.CollectSourceCapacity || !detectCalled {
		t.Errorf("expected CollectSourceCapacity=true and DetectHostFunc=true, got (%v, %v)", gotOpts.CollectSourceCapacity, detectCalled)
	}
	if _, err := os.Stat(recOut); err != nil {
		t.Errorf("expected config_out %s to be written: %v", recOut, err)
	}

	// 4. JSON expected_write_qps=0 must fail validation just like CLI --expected-write-qps 0.
	cfgZeroQPS := filepath.Join(dir, "assess_zero_qps.json")
	if err := os.WriteFile(cfgZeroQPS, []byte(`{
  "source_connection": {"connectionString": "mongodb://db.example.com:27017/?tls=true"},
  "recommend_config": {"enabled": true, "expected_write_qps": 0}
}`), 0o600); err != nil {
		t.Fatal(err)
	}
	err := RunWithOptions(context.Background(), []string{
		"start", "--config", cfgZeroQPS, "--state-dir", filepath.Join(dir, ".fs4"),
	}, RuntimeOptions{Stdout: &outBuf, Stderr: &errBuf, Getenv: func(string) string { return "" }})
	if err == nil || ExitCode(err) != 2 || !strings.Contains(err.Error(), "--expected-write-qps") {
		t.Fatalf("expected usage error for JSON expected_write_qps=0, got err=%v code=%d", err, ExitCode(err))
	}

	// 5. JSON enabled=false combined with explicit CLI --assess-migration-vm=false must stay disabled
	// and not re-enable via JSON subfields (source_impact / config_out).
	detectCalled = false
	gotOpts = collector.Options{}
	outBuf.Reset()
	_ = os.Remove(recOut)
	if err := RunWithOptions(context.Background(), []string{
		"start", "--config", cfgDisabled, "--assess-migration-vm=false", "--state-dir", filepath.Join(dir, ".fs5"),
	}, RuntimeOptions{
		Stdout: &outBuf,
		Stderr: &errBuf,
		Getenv: func(string) string { return "" },
		DetectHostFunc: func(string) hostenv.HostProfile {
			detectCalled = true
			return hostenv.HostProfile{VCPUs: 8, MemoryBytes: 16 << 30, Source: hostenv.SourceDetected}
		},
		CollectorFunc: func(_ context.Context, opts collector.Options) (*schema.WorkloadCapture, error) {
			gotOpts = opts
			return sampleRecommendFixtureCapture(false), nil
		},
	}); err != nil {
		t.Fatalf("enabled=false + --assess-migration-vm=false failed: %v", err)
	}
	if gotOpts.CollectSourceCapacity || detectCalled {
		t.Fatalf("enabled=false + --assess-migration-vm=false leaked CollectSourceCapacity=%v or DetectHostFunc=%v", gotOpts.CollectSourceCapacity, detectCalled)
	}
	if _, err := os.Stat(recOut); !os.IsNotExist(err) {
		t.Fatalf("enabled=false + --assess-migration-vm=false unexpectedly wrote %s", recOut)
	}

	// 6. CLI --recommend-config=false --assess-migration-vm=false must suppress enabled=true + subfields in JSON.
	detectCalled = false
	gotOpts = collector.Options{}
	outBuf.Reset()
	if err := RunWithOptions(context.Background(), []string{
		"start", "--config", cfgEnabled, "--recommend-config=false", "--assess-migration-vm=false", "--state-dir", filepath.Join(dir, ".fs6"),
	}, RuntimeOptions{
		Stdout: &outBuf,
		Stderr: &errBuf,
		Getenv: func(string) string { return "" },
		DetectHostFunc: func(string) hostenv.HostProfile {
			detectCalled = true
			return hostenv.HostProfile{VCPUs: 8, MemoryBytes: 16 << 30, Source: hostenv.SourceDetected}
		},
		CollectorFunc: func(_ context.Context, opts collector.Options) (*schema.WorkloadCapture, error) {
			gotOpts = opts
			return sampleRecommendFixtureCapture(false), nil
		},
	}); err != nil {
		t.Fatalf("--recommend-config=false --assess-migration-vm=false failed: %v", err)
	}
	if gotOpts.CollectSourceCapacity || detectCalled {
		t.Fatalf("--recommend-config=false --assess-migration-vm=false leaked CollectSourceCapacity=%v or DetectHostFunc=%v", gotOpts.CollectSourceCapacity, detectCalled)
	}
	if _, err := os.Stat(recOut); !os.IsNotExist(err) {
		t.Fatalf("--recommend-config=false --assess-migration-vm=false unexpectedly wrote %s", recOut)
	}

	// 7. Clearing JSON config_out + overwrite=true via CLI --config-out "" must not fail with --overwrite requires --config-out.
	cfgOverwrite := filepath.Join(dir, "assess_overwrite.json")
	if err := os.WriteFile(cfgOverwrite, []byte(`{
  "source_connection": {"connectionString": "mongodb://db.example.com:27017/?tls=true"},
  "out": "`+filepath.ToSlash(capPath)+`",
  "recommend_config": {
    "enabled": true,
    "config_out": "`+filepath.ToSlash(recOut)+`",
    "overwrite": true
  }
}`), 0o600); err != nil {
		t.Fatal(err)
	}
	gotOpts = collector.Options{}
	outBuf.Reset()
	if err := RunWithOptions(context.Background(), []string{
		"start", "--config", cfgOverwrite, "--config-out", "", "--state-dir", filepath.Join(dir, ".fs7"),
	}, RuntimeOptions{
		Stdout: &outBuf,
		Stderr: &errBuf,
		Getenv: func(string) string { return "" },
		CollectorFunc: func(_ context.Context, opts collector.Options) (*schema.WorkloadCapture, error) {
			gotOpts = opts
			return sampleRecommendFixtureCapture(false), nil
		},
	}); err != nil {
		t.Fatalf("--config-out \"\" clearing JSON overwrite failed: %v", err)
	}
	if !gotOpts.CollectSourceCapacity {
		t.Error("expected CollectSourceCapacity=true when enabled=true and --config-out is cleared")
	}
	if _, err := os.Stat(recOut); !os.IsNotExist(err) {
		t.Fatalf("--config-out \"\" unexpectedly wrote %s", recOut)
	}
}

func TestAssessStartAndStatus_AssessMigrationVMHydrateSourceCapacityAndConfigKind(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	stateDir := filepath.Join(dir, ".firesync")
	capPath := filepath.Join(dir, "cap.json")
	assessCfg := filepath.Join(dir, "assess_config.json")
	if err := os.WriteFile(assessCfg, []byte(`{
  "source_connection": {"connectionString": "mongodb://db.example.com:27017/?tls=true"},
  "databases": ["shop"]
}`), 0o600); err != nil {
		t.Fatal(err)
	}

	// 1. Start with --recommend-config (persists SourceCapacity into ReportStore without calling DetectHostFunc).
	var startOut, startErr bytes.Buffer
	err := RunWithOptions(context.Background(), []string{
		"start",
		"--uri", "mongodb://db.example.com:27017/?tls=true",
		"--recommend-config",
		"--out", capPath,
		"--state-dir", stateDir,
		"--json",
	}, RuntimeOptions{
		Stdout: &startOut,
		Stderr: &startErr,
		Getenv: func(string) string { return "" },
		DetectHostFunc: func(string) hostenv.HostProfile {
			t.Fatal("DetectHostFunc must not run without --assess-migration-vm")
			return hostenv.HostProfile{}
		},
		CollectorFunc: func(_ context.Context, opts collector.Options) (*schema.WorkloadCapture, error) {
			if opts.OnSourceCapacity != nil {
				opts.OnSourceCapacity(&recommend.SourceClusterCapacity{
					DataNodeCount:           3,
					SecondaryCount:          2,
					MinNodeCPUCores:         16,
					TotalDataNodeCPUCores:   48,
					MinConnectionsAvailable: 2000,
					HasConnectionsAvailable: true,
				})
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
	var startEnv struct {
		Data        compat.AssessReport `json:"data"`
		NextActions []string            `json:"next_actions"`
	}
	if err := json.Unmarshal(startOut.Bytes(), &startEnv); err != nil {
		t.Fatalf("unmarshal start report: %v", err)
	}
	reportID := startEnv.Data.ReportID
	if reportID == "" {
		t.Fatal("expected non-empty ReportID")
	}
	wantReportConfigOut := "firesync assess status --report-id " + reportID + " --config-out ./recommended_config.json"
	foundReportConfigOut := false
	for _, act := range startEnv.NextActions {
		if act == wantReportConfigOut {
			foundReportConfigOut = true
		}
		if strings.Contains(act, "--input "+capPath+" --config-out") {
			t.Errorf("saved report next action should prefer --report-id over --input for --config-out: %v", startEnv.NextActions)
		}
	}
	if !foundReportConfigOut {
		t.Errorf("start NextActions missing %q: %v", wantReportConfigOut, startEnv.NextActions)
	}

	// 2. Re-size saved report via `assess status --report-id <id> --assess-migration-vm --config assess_config.json --compatibility`:
	// must reuse persisted SourceCapacity via hydrateReportRecommendation AND omit invalid `firesync -config=... -mode=backfill-only -dry-run`.
	var statusOut, statusErr bytes.Buffer
	detectCalls := 0
	err = RunWithOptions(context.Background(), []string{
		"status",
		"--report-id", reportID,
		"--compatibility",
		"--assess-migration-vm",
		"--config", assessCfg,
		"--state-dir", stateDir,
		"--json",
	}, RuntimeOptions{
		Stdout: &statusOut,
		Stderr: &statusErr,
		Getenv: func(string) string { return "" },
		DetectHostFunc: func(string) hostenv.HostProfile {
			detectCalls++
			return hostenv.HostProfile{OS: "linux", Arch: "amd64", VCPUs: 8, MemoryBytes: 16 << 30, Source: hostenv.SourceDetected}
		},
	})
	if err != nil {
		t.Fatalf("assess status --report-id --assess-migration-vm: %v", err)
	}
	if detectCalls != 1 {
		t.Errorf("DetectHostFunc calls = %d, want 1", detectCalls)
	}
	var statusEnv struct {
		Data        compat.AssessReport `json:"data"`
		NextActions []string            `json:"next_actions"`
	}
	if err := json.Unmarshal(statusOut.Bytes(), &statusEnv); err != nil {
		t.Fatalf("unmarshal status report: %v", err)
	}
	rec := statusEnv.Data.ConfigRecommendation
	if rec == nil || rec.SourceCapacity == nil || rec.SourceCapacity.MinNodeCPUCores != 16 {
		t.Errorf("hydrateReportRecommendation failed to preserve persisted SourceCapacity: %+v", rec)
	}
	if rec == nil || rec.HostProfile.Source != hostenv.SourceDetected || rec.HostProfile.VCPUs != 8 {
		t.Errorf("expected local VM profile detected, got %+v", rec)
	}
	for _, act := range statusEnv.NextActions {
		if strings.Contains(act, "firesync -config=") {
			t.Errorf("assess_config.json on assess status must not emit migrate dry-run next action: %v", statusEnv.NextActions)
		}
	}

	// 3. Offline `assess status --input <cap> --compatibility --recommend-config --config <assess_config.json>` also preserves ConfigKind="assess".
	var inOut, inErr bytes.Buffer
	err = RunWithOptions(context.Background(), []string{
		"status",
		"--input", capPath,
		"--compatibility",
		"--recommend-config",
		"--config", assessCfg,
		"--json",
	}, RuntimeOptions{
		Stdout: &inOut,
		Stderr: &inErr,
		Getenv: func(string) string { return "" },
	})
	if err != nil {
		t.Fatalf("assess status --input --config assess_config.json: %v", err)
	}
	if strings.Contains(inOut.String(), "firesync -config=") {
		t.Errorf("assess status --input with assess_config.json emitted invalid migrate dry-run action:\n%s", inOut.String())
	}

	// 4. `assess start --assess-migration-vm` on CLI forces Duration=0s and invokes DetectHostFunc.
	var vmOut, vmErr bytes.Buffer
	var vmOpts collector.Options
	vmDetectCalls := 0
	err = RunWithOptions(context.Background(), []string{
		"start",
		"--uri", "mongodb://db.example.com:27017/?tls=true",
		"--assess-migration-vm",
		"--out", filepath.Join(dir, "vm_cap.json"),
		"--state-dir", filepath.Join(dir, ".fs_vm"),
	}, RuntimeOptions{
		Stdout: &vmOut,
		Stderr: &vmErr,
		Getenv: func(string) string { return "" },
		DetectHostFunc: func(string) hostenv.HostProfile {
			vmDetectCalls++
			return hostenv.HostProfile{OS: "linux", Arch: "amd64", VCPUs: 4, MemoryBytes: 8 << 30, Source: hostenv.SourceDetected}
		},
		CollectorFunc: func(_ context.Context, opts collector.Options) (*schema.WorkloadCapture, error) {
			vmOpts = opts
			return sampleRecommendFixtureCapture(false), nil
		},
	})
	if err != nil {
		t.Fatalf("assess start --assess-migration-vm: %v", err)
	}
	if vmOpts.Duration != 0 || !vmOpts.CollectSourceCapacity || vmDetectCalls != 1 {
		t.Errorf("start --assess-migration-vm: Duration=%s CollectSourceCapacity=%v detectCalls=%d, want (0s, true, 1)",
			vmOpts.Duration, vmOpts.CollectSourceCapacity, vmDetectCalls)
	}
}
