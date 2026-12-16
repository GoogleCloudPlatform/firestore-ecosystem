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
	"io"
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

func TestAssessStart_OptInProbeWritesAndJSONErrorEnvelope(t *testing.T) {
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

	// Flag-off invariance for --probe-writes: passing --config (even with --compatibility)
	// without --probe-writes MUST NEVER invoke TargetProbeRunner or render Target Write Probes.
	for _, flagOffArgs := range [][]string{
		{"start", "--config", cfgPath, "--compatibility", "--duration", "0s", "--out", filepath.Join(dir, "cap_off1.json"), "--state-dir", filepath.Join(dir, "state_off1"), "--json"},
		{"start", "--config", cfgPath, "--compatibility", "--probe-writes=false", "--duration", "0s", "--out", filepath.Join(dir, "cap_off2.json"), "--state-dir", filepath.Join(dir, "state_off2")},
	} {
		var offOut, offErr bytes.Buffer
		err := RunWithOptions(context.Background(), flagOffArgs, RuntimeOptions{
			Stdout: &offOut,
			Stderr: &offErr,
			Getenv: func(string) string { return "" },
			CollectorFunc: func(_ context.Context, _ collector.Options) (*schema.WorkloadCapture, error) {
				return sampleFixtureCapture(true), nil
			},
			TargetProbeRunner: func(_ context.Context, _ string, _ *bool, _ io.Writer) ([]compat.TargetProbeResult, error) {
				t.Fatalf("TargetProbeRunner must not be invoked when --probe-writes is off (args=%v)", flagOffArgs)
				return nil, nil
			},
		})
		if err != nil {
			t.Fatalf("flag-off assess start (%v): %v", flagOffArgs, err)
		}
		if strings.Contains(offOut.String(), "Target Write Probes") || strings.Contains(offOut.String(), `"target_probes"`) {
			t.Errorf("flag-off output leaked Target Write Probes (%v):\n%s", flagOffArgs, offOut.String())
		}
	}

	probeCalled := false
	var outBuf, errBuf bytes.Buffer
	err := RunWithOptions(context.Background(), []string{
		"start",
		"--config", cfgPath,
		"--probe-writes",
		"--anonymize-names",
		"--anonymize-salt", "probe-salt",
		"--duration", "0s",
		"--out", filepath.Join(dir, "cap.json"),
		"--state-dir", stateDir,
	}, RuntimeOptions{
		Stdout: &outBuf,
		Stderr: &errBuf,
		Getenv: func(string) string { return "" },
		CollectorFunc: func(_ context.Context, _ collector.Options) (*schema.WorkloadCapture, error) {
			cap := sampleFixtureCapture(false)
			cap.Anonymized = true
			return cap, nil
		},
		TargetProbeRunner: func(_ context.Context, gotCfg string, _ *bool, _ io.Writer) ([]compat.TargetProbeResult, error) {
			probeCalled = true
			if gotCfg != cfgPath {
				t.Errorf("TargetProbeRunner cfgPath = %q, want %q", gotCfg, cfgPath)
			}
			return []compat.TargetProbeResult{
				{PairIndex: 1, TargetDatabase: "secret_target_db", Category: "ID Type Support", TestName: "ObjectID as _id", Supported: true},
				{PairIndex: 1, TargetDatabase: "secret_target_db", Category: "ID Type Support", TestName: "Array as _id", Supported: false, Error: "write to secret_target_db failed: unsupported _id type"},
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("assess start --probe-writes: %v", err)
	}
	if !probeCalled {
		t.Fatal("expected TargetProbeRunner to be invoked with --probe-writes")
	}
	if !strings.Contains(outBuf.String(), "Target Write Probes") || !strings.Contains(outBuf.String(), "Array as _id") {
		t.Errorf("output missing Target Write Probes section:\n%s", outBuf.String())
	}
	if strings.Contains(outBuf.String(), "secret_target_db") {
		t.Errorf("--anonymize-names leaked raw target database name in probe output:\n%s", outBuf.String())
	}
	storedRep, _, serr := reportstore.New(stateDir).Latest()
	if serr != nil {
		t.Fatalf("load persisted report from ReportStore: %v", serr)
	}
	if len(storedRep.NextActions) == 0 || !strings.Contains(storedRep.NextActions[0].Command, storedRep.ReportID) {
		t.Errorf("persisted report NextActions missing final ReportID %q: %+v", storedRep.ReportID, storedRep.NextActions)
	}
	for _, tp := range storedRep.TargetProbes {
		if strings.Contains(tp.TargetDatabase, "secret_target_db") || strings.Contains(tp.Error, "secret_target_db") {
			t.Errorf("persisted anonymized report leaked raw target DB name: %+v", tp)
		}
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

func TestAssessStart_AnonymizeNamesWithoutSaltSharesEphemeralRedactorWithTargetProbes(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	stateDir := filepath.Join(dir, ".firesync")
	cfgPath := filepath.Join(dir, "config.json")
	if err := os.WriteFile(cfgPath, []byte(`{
  "databasePairs": [
    {
      "source": {"connectionString": "mongodb://source.example.com:27017/?tls=true", "database": "secret_shared_db"},
      "target": {"connectionString": "mongodb://target.example.com:443/?tls=true", "database": "secret_shared_db"}
    }
  ]
}`), 0o600); err != nil {
		t.Fatal(err)
	}

	var outBuf, errBuf bytes.Buffer
	var gotCollectorHasRedactor bool
	var collectorDBToken string
	err := RunWithOptions(context.Background(), []string{
		"start",
		"--config", cfgPath,
		"--probe-writes",
		"--anonymize-names",
		"--duration", "0s",
		"--out", filepath.Join(dir, "cap.json"),
		"--state-dir", stateDir,
		"--json",
	}, RuntimeOptions{
		Stdout: &outBuf,
		Stderr: &errBuf,
		Getenv: func(string) string { return "" },
		CollectorFunc: func(_ context.Context, opts collector.Options) (*schema.WorkloadCapture, error) {
			gotCollectorHasRedactor = opts.Redactor != nil
			cap := sampleFixtureCapture(false)
			cap.Anonymized = true
			if opts.Redactor != nil {
				collectorDBToken = opts.Redactor.DB("secret_shared_db")
				cap.Cluster.DatabasesScanned = []string{collectorDBToken}
				cap.Collections[0].Database = collectorDBToken
			}
			return cap, nil
		},
		TargetProbeRunner: func(_ context.Context, _ string, _ *bool, _ io.Writer) ([]compat.TargetProbeResult, error) {
			return []compat.TargetProbeResult{
				{
					PairIndex:      1,
					TargetDatabase: "secret_shared_db",
					Category:       "ID Type Support",
					TestName:       "ObjectID as _id",
					Supported:      true,
				},
			}, nil
		},
	})
	if err != nil {
		t.Fatalf("assess start --anonymize-names --probe-writes (no salt): %v", err)
	}
	if !gotCollectorHasRedactor {
		t.Fatal("expected CLI to pass shared non-nil Redactor to collector when --anonymize-names is set without --anonymize-salt")
	}
	if !strings.HasPrefix(collectorDBToken, "db_") {
		t.Fatalf("collectorDBToken = %q, want db_<hash>", collectorDBToken)
	}
	if strings.Contains(outBuf.String(), "secret_shared_db") {
		t.Fatalf("output leaked raw database name:\n%s", outBuf.String())
	}
	storedRep, _, serr := reportstore.New(stateDir).Latest()
	if serr != nil {
		t.Fatalf("load persisted report: %v", serr)
	}
	if len(storedRep.TargetProbes) != 1 {
		t.Fatalf("TargetProbes len = %d, want 1", len(storedRep.TargetProbes))
	}
	if storedRep.TargetProbes[0].TargetDatabase != collectorDBToken {
		t.Errorf("TargetProbes[0].TargetDatabase = %q, want shared collector token %q", storedRep.TargetProbes[0].TargetDatabase, collectorDBToken)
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
