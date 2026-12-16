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

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	assesscli "github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/cli"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/migration"
)

func TestRun_AssessSubcommandDispatchSkipsMigrationLifecycle(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	outJSON := filepath.Join(dir, "sample.json")

	lockCalled := false
	fdLimitCalled := false
	deps := runDeps{
		stderr: &bytes.Buffer{},
		maximizeFDLimit: func(*logger.Logger) {
			fdLimitCalled = true
		},
		acquireDirLock: func(string) (*migration.DirLock, error) {
			lockCalled = true
			return nil, nil
		},
	}

	var out bytes.Buffer
	if err := runWithDeps(context.Background(), []string{"assess", "version"}, &out, func(string) string { return "" }, deps); err != nil {
		t.Fatalf("assess version error: %v", err)
	}
	if !strings.Contains(out.String(), "firesync assess") || !strings.Contains(out.String(), "mongo-capture/1.0") {
		t.Errorf("assess version output = %q, want firesync assess and schema version", out.String())
	}
	if lockCalled || fdLimitCalled {
		t.Errorf("assess subcommand should not acquire dir lock (%v) or raise FD limit (%v)", lockCalled, fdLimitCalled)
	}

	out.Reset()
	if err := runWithDeps(context.Background(), []string{"assess", "simulate", "--duration-hours", "6", "--out", outJSON}, &out, func(string) string { return "" }, deps); err != nil {
		t.Fatalf("assess simulate error: %v", err)
	}
	if _, err := os.Stat(outJSON); err != nil {
		t.Fatalf("expected simulated capture file at %s: %v", outJSON, err)
	}

	out.Reset()
	if err := runWithDeps(context.Background(), []string{"assess", "status", "--input", outJSON}, &out, func(string) string { return "" }, deps); err != nil {
		t.Fatalf("assess status error: %v", err)
	}
	if !strings.Contains(out.String(), "FireSync Assessment Report") {
		t.Errorf("assess status output missing header: %q", out.String())
	}
	if strings.Contains(out.String(), "Compatibility (Firestore Enterprise") {
		t.Errorf("assess status without --compatibility should not render Compatibility section: %q", out.String())
	}

	out.Reset()
	if err := runWithDeps(context.Background(), []string{"assess", "status", "--input", outJSON, "--compatibility"}, &out, func(string) string { return "" }, deps); err != nil {
		t.Fatalf("assess status --compatibility error: %v", err)
	}
	if !strings.Contains(out.String(), "Compatibility (Firestore Enterprise") {
		t.Errorf("assess status --compatibility missing Compatibility section: %q", out.String())
	}

	// Leading persistent root flags before `assess` (as documented in ASSESS.md) must dispatch cleanly.
	out.Reset()
	if err := runWithDeps(context.Background(), []string{"--json", "assess", "version"}, &out, func(string) string { return "" }, deps); err != nil {
		t.Fatalf("--json assess version error: %v", err)
	}
	var verEnv struct {
		SchemaVersion int    `json:"schema_version"`
		Command       string `json:"command"`
		Status        string `json:"status"`
	}
	if err := json.Unmarshal(out.Bytes(), &verEnv); err != nil {
		t.Fatalf("unmarshal --json assess version: %v (raw=%q)", err, out.String())
	}
	if verEnv.SchemaVersion != 1 || verEnv.Status != "ok" || verEnv.Command != "assess version" {
		t.Errorf("unexpected --json assess version envelope: %+v", verEnv)
	}

	out.Reset()
	stateDir := filepath.Join(dir, "state")
	if err := runWithDeps(context.Background(), []string{"--state-dir", stateDir, "--json", "assess", "status", "--input", outJSON, "--compatibility"}, &out, func(string) string { return "" }, deps); err != nil {
		t.Fatalf("--state-dir --json assess status error: %v", err)
	}
	var statusEnv struct {
		SchemaVersion int    `json:"schema_version"`
		Command       string `json:"command"`
		Status        string `json:"status"`
	}
	if err := json.Unmarshal(out.Bytes(), &statusEnv); err != nil {
		t.Fatalf("unmarshal --state-dir --json assess status: %v (raw=%q)", err, out.String())
	}
	if statusEnv.SchemaVersion != 1 || statusEnv.Status != "ok" || statusEnv.Command != "assess status" {
		t.Errorf("unexpected --json assess status envelope: %+v", statusEnv)
	}

	// Non-assess invocation starting with --json must still fall through to legacy parseCLI and fail.
	out.Reset()
	if err := runWithDeps(context.Background(), []string{"--json", "-config", "missing.json"}, &out, func(string) string { return "" }, deps); err == nil {
		t.Error("expected legacy parseCLI to reject --json when not invoking assess")
	}
}

func TestRun_AssessSubcommandErrorPropagation(t *testing.T) {
	t.Parallel()

	var out, errBuf bytes.Buffer
	deps := runDeps{stderr: &errBuf}
	err := runWithDeps(context.Background(), []string{"assess", "unknown-action"}, &out, func(string) string { return "" }, deps)
	if err == nil {
		t.Fatal("expected error for unknown assess subcommand")
	}
	if code := assesscli.ExitCode(err); code != assesscli.ExitCodeUsage {
		t.Errorf("ExitCode(unknown assess subcommand) = %d, want %d", code, assesscli.ExitCodeUsage)
	}
}

func TestPrintUsage_IncludesAssessSubcommand(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	printUsage(&buf)
	out := buf.String()
	for _, want := range []string{"Subcommands:", "firesync assess <start|status|restore-profiler|scan-source|simulate|version>", "firesync assess --help"} {
		if !strings.Contains(out, want) {
			t.Errorf("printUsage output missing %q", want)
		}
	}
}
