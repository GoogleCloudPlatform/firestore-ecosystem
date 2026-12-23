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
	"strings"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/collector"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/compat"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/reportstore"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

func sampleFixtureCapture(compatCollected bool) *schema.WorkloadCapture {
	return &schema.WorkloadCapture{
		SchemaVersion:          schema.CurrentSchemaVersion,
		ToolVersion:            "firesync assess 1.0.0",
		GeneratedAt:            time.Date(2026, 12, 15, 2, 45, 0, 0, time.UTC),
		Label:                  "continuous",
		CompatibilityCollected: compatCollected,
		Cluster: schema.ClusterMetadata{
			TopologyType:       "replicaset",
			MongoDBVersion:     "7.0.14",
			ReplicaSetName:     "rs0",
			NodeCount:          3,
			DatabasesScanned:   []string{"app"},
			OplogWindowSeconds: 48 * 3600,
		},
		Collections: []schema.CollectionCapture{
			{
				Database:            "app",
				Collection:          "orders",
				CollectionType:      "collection",
				DocumentCount:       100,
				SampledDocs:         20,
				HasPreAndPostImages: true,
				EmptyFieldNameHits:  2,
				DBRefHits:           1,
				IDTypeCounts:        map[string]int{"ObjectID": 18, "Date": 2},
				Indexes: []schema.IndexCapture{
					{Name: "_id_", KeyFields: []string{"_id"}, KeyTypes: []string{"asc"}},
					{Name: "wild_1", KeyFields: []string{"$**"}, KeyTypes: []string{"wildcard"}},
				},
			},
		},
	}
}

func TestAssessStartAndStatus_CompatibilityFlagGatingAndReportStore(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	stateDir := filepath.Join(dir, ".firesync")
	capOffPath := filepath.Join(dir, "cap_off.json")
	capOnPath := filepath.Join(dir, "cap_on.json")

	// 1. `firesync assess start` WITHOUT --compatibility:
	//    - Duration defaults to 1h
	//    - collector.Options.CheckCompatibility == false
	//    - Report omits Compatibility section and sets compatibility_checked=false
	var gotOffOpts collector.Options
	var outOff, errOff bytes.Buffer
	err := RunWithOptions(context.Background(), []string{
		"start",
		"--uri", "mongodb://db.example.com:27017/?tls=true",
		"--out", capOffPath,
		"--state-dir", stateDir,
	}, RuntimeOptions{
		Stdout: &outOff,
		Stderr: &errOff,
		Getenv: func(string) string { return "" },
		CollectorFunc: func(_ context.Context, opts collector.Options) (*schema.WorkloadCapture, error) {
			gotOffOpts = opts
			cap := sampleFixtureCapture(false)
			if err := collector.WriteCaptureJSON(opts.OutputPath, cap); err != nil {
				return nil, err
			}
			return cap, nil
		},
	})
	if err != nil {
		t.Fatalf("assess start (flag-off): %v", err)
	}
	if gotOffOpts.CheckCompatibility {
		t.Error("flag-off passed CheckCompatibility=true to collector")
	}
	if gotOffOpts.Duration != 1*time.Hour {
		t.Errorf("flag-off default Duration = %s, want 1h", gotOffOpts.Duration)
	}
	if strings.Contains(outOff.String(), "Compatibility (Firestore Enterprise") {
		t.Errorf("flag-off stdout rendered Compatibility section:\n%s", outOff.String())
	}
	if !strings.Contains(outOff.String(), "Source Prerequisites") {
		t.Errorf("flag-off stdout missing Source Prerequisites section:\n%s", outOff.String())
	}

	// 2. `firesync assess start --compatibility` (without explicit --duration):
	//    - Duration defaults to 0s (instant check!)
	//    - collector.Options.CheckCompatibility == true
	//    - Emits v1 JSON envelope with Compatibility findings & ProposedConfig
	var gotOnOpts collector.Options
	var outOn, errOn bytes.Buffer
	err = RunWithOptions(context.Background(), []string{
		"start",
		"--compatibility",
		"--uri", "mongodb://db.example.com:27017/?tls=true",
		"--out", capOnPath,
		"--state-dir", stateDir,
		"--json",
	}, RuntimeOptions{
		Stdout: &outOn,
		Stderr: &errOn,
		Getenv: func(string) string { return "" },
		CollectorFunc: func(_ context.Context, opts collector.Options) (*schema.WorkloadCapture, error) {
			gotOnOpts = opts
			cap := sampleFixtureCapture(true)
			if err := collector.WriteCaptureJSON(opts.OutputPath, cap); err != nil {
				return nil, err
			}
			return cap, nil
		},
	})
	if err != nil {
		t.Fatalf("assess start --compatibility: %v", err)
	}
	if !gotOnOpts.CheckCompatibility {
		t.Error("flag-on did not pass CheckCompatibility=true to collector")
	}
	if gotOnOpts.Duration != 0 {
		t.Errorf("flag-on default Duration = %s, want 0s", gotOnOpts.Duration)
	}

	var startEnv struct {
		SchemaVersion int                 `json:"schema_version"`
		Command       string              `json:"command"`
		Status        string              `json:"status"`
		Data          compat.AssessReport `json:"data"`
		Error         *EnvelopeError      `json:"error"`
		NextActions   []string            `json:"next_actions"`
	}
	if err := json.Unmarshal(outOn.Bytes(), &startEnv); err != nil {
		t.Fatalf("unmarshal start --json: %v (raw=%q)", err, outOn.String())
	}
	if startEnv.SchemaVersion != 1 || startEnv.Command != "assess start" || startEnv.Status != "ok" || startEnv.Error != nil {
		t.Fatalf("unexpected start JSON envelope: %+v", startEnv)
	}
	if len(startEnv.NextActions) == 0 || !strings.Contains(startEnv.NextActions[0], startEnv.Data.ReportID) {
		t.Errorf("start JSON envelope NextActions should be command strings referencing ReportID %q, got %+v", startEnv.Data.ReportID, startEnv.NextActions)
	}
	if !startEnv.Data.CompatibilityChecked || startEnv.Data.Compatibility == nil {
		t.Fatalf("expected Compatibility result in --compatibility output")
	}
	if startEnv.Data.Compatibility.Summary.Status != "blocked" || startEnv.Data.Compatibility.Summary.Blockers < 3 {
		t.Errorf("unexpected compatibility summary: %+v", startEnv.Data.Compatibility.Summary)
	}
	if len(startEnv.Data.Compatibility.ProposedConfig) < 2 {
		t.Errorf("expected ProposedConfig recommendations (convertInvalidIds + dropEmptyFieldNames), got %+v", startEnv.Data.Compatibility.ProposedConfig)
	}

	// 3. Explicit --duration with --compatibility overrides the 0s default.
	var gotExplicitDur time.Duration
	var outDur, errDur bytes.Buffer
	err = RunWithOptions(context.Background(), []string{
		"start",
		"--compatibility",
		"--duration", "15m",
		"--uri", "mongodb://db.example.com:27017/?tls=true",
		"--out", filepath.Join(dir, "cap_dur.json"),
		"--state-dir", stateDir,
	}, RuntimeOptions{
		Stdout: &outDur,
		Stderr: &errDur,
		Getenv: func(string) string { return "" },
		CollectorFunc: func(_ context.Context, opts collector.Options) (*schema.WorkloadCapture, error) {
			gotExplicitDur = opts.Duration
			return sampleFixtureCapture(true), nil
		},
	})
	if err != nil {
		t.Fatalf("assess start --compatibility --duration 15m: %v", err)
	}
	if gotExplicitDur != 15*time.Minute {
		t.Errorf("explicit --duration = %s, want 15m", gotExplicitDur)
	}

	// 4. `firesync assess status` reads latest report lock-free from ReportStore.
	var statusOut, statusErr bytes.Buffer
	err = RunWithOptions(context.Background(), []string{"status", "--state-dir", stateDir}, RuntimeOptions{
		Stdout: &statusOut,
		Stderr: &statusErr,
		Getenv: func(string) string { return "" },
	})
	if err != nil {
		t.Fatalf("assess status (latest): %v", err)
	}
	if !strings.Contains(statusOut.String(), "Compatibility (Firestore Enterprise") {
		t.Errorf("assess status latest missing Compatibility section:\n%s", statusOut.String())
	}

	// 5. `firesync assess status --list --json` lists all 3 immutable reports.
	var listOut, listErr bytes.Buffer
	err = RunWithOptions(context.Background(), []string{"status", "--list", "--state-dir", stateDir, "--json"}, RuntimeOptions{
		Stdout: &listOut,
		Stderr: &listErr,
		Getenv: func(string) string { return "" },
	})
	if err != nil {
		t.Fatalf("assess status --list --json: %v", err)
	}
	var listEnv struct {
		Status      string   `json:"status"`
		NextActions []string `json:"next_actions"`
		Data        struct {
			Reports []map[string]any `json:"reports"`
		} `json:"data"`
	}
	if err := json.Unmarshal(listOut.Bytes(), &listEnv); err != nil {
		t.Fatalf("unmarshal list JSON: %v", err)
	}
	if listEnv.Status != "ok" || len(listEnv.Data.Reports) != 3 {
		t.Errorf("expected 3 stored reports, got %+v", listEnv)
	}
	if len(listEnv.NextActions) != 1 || !strings.HasPrefix(listEnv.NextActions[0], "firesync assess status --report-id ") {
		t.Errorf("list JSON envelope NextActions = %+v, want single status command string", listEnv.NextActions)
	}

	// 6. `firesync assess status --report-id <first> --compatibility` hydrates offline compatibility
	//    on a report originally created with compatibility=false using its linked CapturePath.
	firstReportID, _ := listEnv.Data.Reports[2]["report_id"].(string)
	var hydrateOut, hydrateErr bytes.Buffer
	err = RunWithOptions(context.Background(), []string{"status", "--report-id", firstReportID, "--compatibility", "--state-dir", stateDir, "--json"}, RuntimeOptions{
		Stdout: &hydrateOut,
		Stderr: &hydrateErr,
		Getenv: func(string) string { return "" },
	})
	if err != nil {
		t.Fatalf("assess status --report-id %s --compatibility: %v", firstReportID, err)
	}
	var hydEnv struct {
		Status string              `json:"status"`
		Data   compat.AssessReport `json:"data"`
	}
	if err := json.Unmarshal(hydrateOut.Bytes(), &hydEnv); err != nil {
		t.Fatalf("unmarshal hydrated report: %v", err)
	}
	if !hydEnv.Data.CompatibilityChecked || hydEnv.Data.Compatibility == nil || hydEnv.Data.Compatibility.Summary.Blockers == 0 {
		t.Errorf("hydrated offline compatibility missing findings: %+v", hydEnv.Data.Compatibility)
	}
}

func TestAssessStart_ConfigNoTargetProbesAndJSONErrorEnvelope(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	stateDir := filepath.Join(dir, ".firesync")
	cfgPath := filepath.Join(dir, "config.json")
	if err := os.WriteFile(cfgPath, []byte(`{
  "databasePairs": [
    {
      "source": {"connectionString": "mongodb://source.example.com:27017/?tls=true", "database": "app"},
      "target": {"connectionString": "mongodb://target.example.com:443/?tls=true", "database": "app_fs"}
    }
  ]
}`), 0o600); err != nil {
		t.Fatal(err)
	}

	var outBuf, errBuf bytes.Buffer
	err := RunWithOptions(context.Background(), []string{
		"start",
		"--config", cfgPath,
		"--compatibility",
		"--duration", "0s",
		"--out", filepath.Join(dir, "cap.json"),
		"--state-dir", stateDir,
		"--json",
	}, RuntimeOptions{
		Stdout: &outBuf,
		Stderr: &errBuf,
		Getenv: func(string) string { return "" },
		CollectorFunc: func(_ context.Context, _ collector.Options) (*schema.WorkloadCapture, error) {
			return sampleFixtureCapture(true), nil
		},
	})
	if err != nil {
		t.Fatalf("assess start --config --compatibility: %v", err)
	}
	if strings.Contains(outBuf.String(), `"target_probes"`) || strings.Contains(outBuf.String(), `"target_write_probes_run"`) {
		t.Errorf("JSON output unexpectedly contained target probe fields:\n%s", outBuf.String())
	}
	storedRep, _, serr := reportstore.New(stateDir).Latest()
	if serr != nil {
		t.Fatalf("load persisted report from ReportStore: %v", serr)
	}
	if len(storedRep.NextActions) == 0 || !strings.Contains(storedRep.NextActions[0].Command, storedRep.ReportID) {
		t.Errorf("persisted report NextActions missing final ReportID %q: %+v", storedRep.ReportID, storedRep.NextActions)
	}

	var humanOut, humanErr bytes.Buffer
	err = RunWithOptions(context.Background(), []string{
		"start",
		"--config", cfgPath,
		"--compatibility",
		"--duration", "0s",
		"--out", filepath.Join(dir, "cap_human.json"),
		"--state-dir", filepath.Join(dir, ".firesync-human"),
	}, RuntimeOptions{
		Stdout: &humanOut,
		Stderr: &humanErr,
		Getenv: func(string) string { return "" },
		CollectorFunc: func(_ context.Context, _ collector.Options) (*schema.WorkloadCapture, error) {
			return sampleFixtureCapture(true), nil
		},
	})
	if err != nil {
		t.Fatalf("human assess start --config --compatibility: %v", err)
	}
	if strings.Contains(humanOut.String(), "Target Write Probes") {
		t.Errorf("human output unexpectedly rendered Target Write Probes:\n%s", humanOut.String())
	}

	// Removed --probe-writes flag must be rejected as an unknown flag (exit code 2) even with --config.
	var probeOut, probeErr bytes.Buffer
	err = RunWithOptions(context.Background(), []string{
		"start",
		"--config", cfgPath,
		"--probe-writes",
		"--duration", "0s",
		"--out", filepath.Join(dir, "cap_probe.json"),
		"--state-dir", stateDir,
	}, RuntimeOptions{
		Stdout: &probeOut,
		Stderr: &probeErr,
		Getenv: func(string) string { return "" },
		CollectorFunc: func(_ context.Context, _ collector.Options) (*schema.WorkloadCapture, error) {
			t.Fatal("CollectorFunc must not run for unknown --probe-writes flag")
			return nil, nil
		},
	})
	if err == nil {
		t.Fatal("expected error for removed --probe-writes flag")
	}
	if ExitCode(err) != ExitCodeUsage {
		t.Errorf("ExitCode(--probe-writes) = %d, want %d (err=%v)", ExitCode(err), ExitCodeUsage, err)
	}
	if !strings.Contains(err.Error(), "flag provided but not defined: -probe-writes") {
		t.Errorf("err = %q, want unknown-flag error for --probe-writes", err.Error())
	}

	// JSON error envelope must be emitted on stdout with scrubbed credentials and IsAlreadyReported=true.
	var errJSONOut, errJSONErr bytes.Buffer
	err = RunWithOptions(context.Background(), []string{
		"start",
		"--uri", "mongodb://ro:SuperSecret99@db.example.com:27017/app",
		"--json",
	}, RuntimeOptions{
		Stdout: &errJSONOut,
		Stderr: &errJSONErr,
		Getenv: func(string) string { return "" },
	})
	if err == nil {
		t.Fatal("expected plaintext error")
	}
	if !IsAlreadyReported(err) {
		t.Errorf("expected IsAlreadyReported(err) == true under --json")
	}
	if ExitCode(err) != ExitCodeUsage {
		t.Errorf("ExitCode = %d, want %d", ExitCode(err), ExitCodeUsage)
	}
	if strings.Contains(errJSONOut.String(), "SuperSecret99") {
		t.Errorf("JSON error envelope leaked secret password: %s", errJSONOut.String())
	}
	var env JSONEnvelope
	if uerr := json.Unmarshal(errJSONOut.Bytes(), &env); uerr != nil {
		t.Fatalf("unmarshal JSON error envelope: %v (raw=%q)", uerr, errJSONOut.String())
	}
	if env.SchemaVersion != 1 || env.Status != "error" || env.Error == nil || env.Error.Code != "USAGE_ERROR" {
		t.Errorf("unexpected JSON error envelope: %+v", env)
	}
	if env.NextActions == nil || len(env.NextActions) != 0 {
		t.Errorf("JSON error envelope NextActions = %#v, want non-nil empty []string", env.NextActions)
	}

	// Missing report-id error envelope includes string command in next_actions.
	var notFoundOut, notFoundErr bytes.Buffer
	err = RunWithOptions(context.Background(), []string{
		"status",
		"--report-id", "assess-20260101-000000z",
		"--state-dir", stateDir,
		"--json",
	}, RuntimeOptions{
		Stdout: &notFoundOut,
		Stderr: &notFoundErr,
		Getenv: func(string) string { return "" },
	})
	if err == nil || !IsAlreadyReported(err) {
		t.Fatalf("expected reported error for missing report-id, got %v", err)
	}
	var notFoundEnv JSONEnvelope
	if uerr := json.Unmarshal(notFoundOut.Bytes(), &notFoundEnv); uerr != nil {
		t.Fatalf("unmarshal missing report-id envelope: %v (raw=%q)", uerr, notFoundOut.String())
	}
	if notFoundEnv.Error == nil || notFoundEnv.Error.Code != "REPORT_NOT_FOUND" {
		t.Errorf("unexpected missing report-id error: %+v", notFoundEnv)
	}
	if len(notFoundEnv.NextActions) != 1 || notFoundEnv.NextActions[0] != "firesync assess status --list" {
		t.Errorf("missing report-id NextActions = %#v, want [firesync assess status --list]", notFoundEnv.NextActions)
	}
}

func TestAssessStatus_InputReportOutWithEmptyReportIDPreservesCompatibility(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	// Block ReportStore persistence by placing a regular file where the reports/ directory belongs.
	blockedStateDir := filepath.Join(dir, "blocked-state")
	if err := os.MkdirAll(blockedStateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(blockedStateDir, "reports"), []byte("not-a-dir"), 0o600); err != nil {
		t.Fatal(err)
	}
	reportOutPath := filepath.Join(dir, "explicit-report.json")
	capPath := filepath.Join(dir, "cap.json")

	var startOut, startErr bytes.Buffer
	err := RunWithOptions(context.Background(), []string{
		"start",
		"--compatibility",
		"--uri", "mongodb://db.example.com:27017/?tls=true",
		"--out", capPath,
		"--report-out", reportOutPath,
		"--state-dir", blockedStateDir,
		"--json",
	}, RuntimeOptions{
		Stdout: &startOut,
		Stderr: &startErr,
		Getenv: func(string) string { return "" },
		CollectorFunc: func(_ context.Context, opts collector.Options) (*schema.WorkloadCapture, error) {
			cap := sampleFixtureCapture(true)
			if err := collector.WriteCaptureJSON(opts.OutputPath, cap); err != nil {
				return nil, err
			}
			return cap, nil
		},
	})
	if err != nil {
		t.Fatalf("assess start --report-out with blocked ReportStore: %v", err)
	}

	rawWritten, err := os.ReadFile(reportOutPath)
	if err != nil {
		t.Fatalf("read --report-out: %v", err)
	}
	if !reportstore.IsReportJSON(rawWritten) {
		t.Fatalf("expected IsReportJSON(--report-out) == true, raw=%s", string(rawWritten))
	}

	// Reading the empty-report_id --report-out via `assess status --input` (both with and without
	// --compatibility) must preserve blocked compatibility findings rather than treating it as an
	// empty WorkloadCapture.
	for _, extraArgs := range [][]string{nil, {"--compatibility"}} {
		args := append([]string{"status", "--input", reportOutPath, "--json"}, extraArgs...)
		var statusOut, statusErr bytes.Buffer
		if err := RunWithOptions(context.Background(), args, RuntimeOptions{
			Stdout: &statusOut,
			Stderr: &statusErr,
			Getenv: func(string) string { return "" },
		}); err != nil {
			t.Fatalf("assess %v: %v", args, err)
		}
		var env struct {
			Status string              `json:"status"`
			Data   compat.AssessReport `json:"data"`
		}
		if err := json.Unmarshal(statusOut.Bytes(), &env); err != nil {
			t.Fatalf("unmarshal status output (%v): %v (raw=%q)", args, err, statusOut.String())
		}
		if env.Status != "ok" || !env.Data.CompatibilityChecked || env.Data.Compatibility == nil ||
			env.Data.Compatibility.Summary.Status != "blocked" || env.Data.Compatibility.Summary.Blockers < 3 {
			t.Errorf("assess %v dropped compatibility findings from empty-report_id --report-out: %+v", args, env.Data)
		}
	}
}

func TestAssessScanSource_CompatibilityFlagGating(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "app.js"), []byte(
		`const b = new GridFSBucket(db); db.c.find({ $where: "this.x > 1" });`,
	), 0o600); err != nil {
		t.Fatal(err)
	}

	// Without --compatibility: returns raw SourceScanCapture without CommandsFound.
	outOff, _, err := runCLI([]string{"scan-source", "--source-dir", dir})
	if err != nil {
		t.Fatalf("scan-source off: %v", err)
	}
	if strings.Contains(outOff, "commands_found") || strings.Contains(outOff, "GridFS") {
		t.Errorf("scan-source without --compatibility should not emit commands_found/GridFS:\n%s", outOff)
	}

	// With --compatibility --json: emits v1 envelope with source_scan + compatibility blockers.
	outOn, _, err := runCLI([]string{"scan-source", "--source-dir", dir, "--compatibility", "--json"})
	if err != nil {
		t.Fatalf("scan-source --compatibility --json: %v", err)
	}
	var env struct {
		SchemaVersion int    `json:"schema_version"`
		Command       string `json:"command"`
		Status        string `json:"status"`
		Data          struct {
			SourceScan    schema.SourceScanCapture    `json:"source_scan"`
			Compatibility *compat.CompatibilityResult `json:"compatibility"`
		} `json:"data"`
	}
	if err := json.Unmarshal([]byte(outOn), &env); err != nil {
		t.Fatalf("unmarshal scan-source --compatibility --json: %v (raw=%q)", err, outOn)
	}
	if env.SchemaVersion != 1 || env.Status != "ok" || env.Data.SourceScan.CommandsFound["GridFS"] != 1 || env.Data.Compatibility == nil || env.Data.Compatibility.Summary.Blockers < 2 {
		t.Errorf("unexpected scan-source --compatibility output: %+v", env)
	}
}

func TestExtractSubcommandArgs(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		args   []string
		wantOK bool
		want   string
	}{
		{name: "direct", args: []string{"assess", "version"}, wantOK: true, want: "version"},
		{name: "leading_json", args: []string{"--json", "assess", "status", "--list"}, wantOK: true, want: "--json status --list"},
		{name: "leading_state_dir_and_json", args: []string{"--state-dir", "/tmp/fs", "--json=true", "assess", "version"}, wantOK: true, want: "--state-dir /tmp/fs --json=true version"},
		{name: "non_assess_flag_falls_through", args: []string{"--json", "-config", "missing.json"}, wantOK: false},
		{name: "missing_flag_value", args: []string{"--state-dir"}, wantOK: false},
		{name: "double_dash_stops", args: []string{"--", "assess", "version"}, wantOK: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := ExtractSubcommandArgs(tc.args, "assess")
			if ok != tc.wantOK {
				t.Fatalf("ExtractSubcommandArgs(%v) ok=%v, want %v (got=%v)", tc.args, ok, tc.wantOK, got)
			}
			if ok && strings.Join(got, " ") != tc.want {
				t.Errorf("ExtractSubcommandArgs(%v) = %q, want %q", tc.args, strings.Join(got, " "), tc.want)
			}
		})
	}
}

func TestAssessStart_AssessConfigOmitsMigrateDryRunNextActionAndAuditsShardClusterTokens(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	stateDir := filepath.Join(dir, ".firesync")
	cfgPath := filepath.Join(dir, "assess_config.json")
	if err := os.WriteFile(cfgPath, []byte(`{
  "source_connection": {
    "connectionString": "mongodb://source.example.com:27017/?tls=true"
  },
  "databases": ["shop"],
  "compatibility": true
}`), 0o600); err != nil {
		t.Fatal(err)
	}

	var outBuf, errBuf bytes.Buffer
	err := RunWithOptions(context.Background(), []string{
		"start",
		"--config", cfgPath,
		"--out", filepath.Join(dir, "cap.json"),
		"--state-dir", stateDir,
		"--json",
	}, RuntimeOptions{
		Stdout: &outBuf,
		Stderr: &errBuf,
		Getenv: func(string) string { return "" },
		CollectorFunc: func(_ context.Context, opts collector.Options) (*schema.WorkloadCapture, error) {
			if opts.Duration != 0 {
				t.Errorf("expected --compatibility in assess_config.json to default Duration=0, got %s", opts.Duration)
			}
			return &schema.WorkloadCapture{
				SchemaVersion:          schema.CurrentSchemaVersion,
				CompatibilityCollected: true,
				Cluster:                schema.ClusterMetadata{TopologyType: "replicaset", MongoDBVersion: "7.0.12", NodeCount: 3},
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("assess start with assess_config.json: %v", err)
	}
	if strings.Contains(outBuf.String(), "firesync -config=") {
		t.Errorf("assess_config.json must not recommend migrate `firesync -config=... -mode=backfill-only -dry-run` in next_actions:\n%s", outBuf.String())
	}

	// Privacy audit must accept shard_* / cluster_* tokens and catch unhashed cluster_id, rs, and shard IDs.
	cleanAnon := &schema.WorkloadCapture{
		Anonymized: true,
		Cluster: schema.ClusterMetadata{
			ClusterID:       "cluster_0123456789",
			ReplicaSetName:  "rs_0123456789",
			NodesDiscovered: []string{"node_0123456789"},
		},
		Collections: []schema.CollectionCapture{
			{
				Database:          "db_0123456789",
				Collection:        "coll_0123456789",
				ShardDistribution: map[string]schema.ShardCollectionShare{"shard_0123456789": {DocumentCount: 10}},
			},
		},
		Snapshots: []schema.NodeCounterSnapshot{{NodeID: "node_0123456789", ShardID: "shard_0123456789"}},
	}
	if issues := auditCapturePrivacy(cleanAnon); len(issues) != 0 {
		t.Errorf("expected 0 privacy issues for properly hashed cluster/shard capture, got %v", issues)
	}

	leakyAnon := &schema.WorkloadCapture{
		Anonymized: true,
		Cluster: schema.ClusterMetadata{
			ClusterID:      "replicaset:prod-rs-0",
			ReplicaSetName: "prod-rs-0",
		},
		Collections: []schema.CollectionCapture{
			{
				Database:          "db_0123456789",
				Collection:        "coll_0123456789",
				ShardDistribution: map[string]schema.ShardCollectionShare{"shard00": {DocumentCount: 10}},
			},
		},
		Snapshots: []schema.NodeCounterSnapshot{{NodeID: "node_0123456789", ShardID: "shard00"}},
	}
	issues := auditCapturePrivacy(leakyAnon)
	if len(issues) != 4 {
		t.Errorf("expected 4 privacy issues (cluster_id, replica_set_name, shard distribution, snapshot shard_id), got %d: %v", len(issues), issues)
	}
}
