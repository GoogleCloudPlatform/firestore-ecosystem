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
	"os"
	"path/filepath"
	"strings"
	"testing"

	gathercli "github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/gather/cli"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/migration"
)

func TestRun_GatherSubcommandDispatchSkipsMigrationLifecycle(t *testing.T) {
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
	if err := runWithDeps(context.Background(), []string{"gather", "version"}, &out, func(string) string { return "" }, deps); err != nil {
		t.Fatalf("gather version error: %v", err)
	}
	if !strings.Contains(out.String(), "firesync gather") || !strings.Contains(out.String(), "mongo-capture/1.0") {
		t.Errorf("gather version output = %q, want firesync gather and schema version", out.String())
	}
	if lockCalled || fdLimitCalled {
		t.Errorf("gather subcommand should not acquire dir lock (%v) or raise FD limit (%v)", lockCalled, fdLimitCalled)
	}

	out.Reset()
	if err := runWithDeps(context.Background(), []string{"gather", "simulate", "--duration-hours", "6", "--out", outJSON}, &out, func(string) string { return "" }, deps); err != nil {
		t.Fatalf("gather simulate error: %v", err)
	}
	if _, err := os.Stat(outJSON); err != nil {
		t.Fatalf("expected simulated capture file at %s: %v", outJSON, err)
	}

	out.Reset()
	if err := runWithDeps(context.Background(), []string{"gather", "inspect", "--input", outJSON}, &out, func(string) string { return "" }, deps); err != nil {
		t.Fatalf("gather inspect error: %v", err)
	}
	if !strings.Contains(out.String(), "firesync gather Capture Inspection") {
		t.Errorf("gather inspect output missing header: %q", out.String())
	}
}

func TestRun_GatherSubcommandErrorPropagation(t *testing.T) {
	t.Parallel()

	var out, errBuf bytes.Buffer
	deps := runDeps{stderr: &errBuf}
	err := runWithDeps(context.Background(), []string{"gather", "unknown-action"}, &out, func(string) string { return "" }, deps)
	if err == nil {
		t.Fatal("expected error for unknown gather subcommand")
	}
	if code := gathercli.ExitCode(err); code != gathercli.ExitCodeUsage {
		t.Errorf("ExitCode(unknown gather subcommand) = %d, want %d", code, gathercli.ExitCodeUsage)
	}
}

func TestPrintUsage_IncludesGatherSubcommand(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	printUsage(&buf)
	out := buf.String()
	for _, want := range []string{"Subcommands:", "firesync gather <collect|restore-profiler|inspect|scan-source|simulate|version>", "firesync gather --help"} {
		if !strings.Contains(out, want) {
			t.Errorf("printUsage output missing %q", want)
		}
	}
}
