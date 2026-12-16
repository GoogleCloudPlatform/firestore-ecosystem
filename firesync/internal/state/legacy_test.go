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

package state_test

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/state"
)

func TestCheckLegacyRootState_EmptyWorkDir_ReturnsNilWithoutCreatingStateDir(t *testing.T) {
	workDir := t.TempDir()

	if err := state.CheckLegacyRootState(workDir, state.DefaultStateDir); err != nil {
		t.Fatalf("CheckLegacyRootState(%q, %q) error = %v, want nil", workDir, state.DefaultStateDir, err)
	}

	statePath := filepath.Join(workDir, state.DefaultStateDir)
	if _, err := os.Stat(statePath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("os.Stat(%q) error = %v, want os.ErrNotExist (must stay read-only)", statePath, err)
	}
}

func TestCheckLegacyRootState_NonLegacyFilesAndDirs_ReturnsNil(t *testing.T) {
	workDir := t.TempDir()
	nonLegacyFiles := []string{
		"config.json",
		"firesync.lock",
		"metrics.json",
		"mongodb_replication_config.json",
		"firesync.log",
		"resumeToken-notes.txt",
		"resumeToken-.json",
		"resumeToken-global.json.",
		"resumeToken-global.jsonl",
		"initialMigrationState-.json",
		"backfillCheckpoint-.json",
		"dlq-.jsonl",
		"dlq-global.json",
	}
	for _, name := range nonLegacyFiles {
		if err := os.WriteFile(filepath.Join(workDir, name), []byte("data"), 0o600); err != nil {
			t.Fatalf("os.WriteFile(%q) error = %v", name, err)
		}
	}

	dirNamedLikeLegacy := filepath.Join(workDir, "resumeToken-global.json")
	if err := os.Mkdir(dirNamedLikeLegacy, 0o700); err != nil {
		t.Fatalf("os.Mkdir(%q) error = %v", dirNamedLikeLegacy, err)
	}

	if err := state.CheckLegacyRootState(workDir, state.DefaultStateDir); err != nil {
		t.Fatalf("CheckLegacyRootState(%q, %q) error = %v, want nil", workDir, state.DefaultStateDir, err)
	}

	statePath := filepath.Join(workDir, state.DefaultStateDir)
	if _, err := os.Stat(statePath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("os.Stat(%q) error = %v, want os.ErrNotExist", statePath, err)
	}
}

func TestCheckLegacyRootState_SymlinkNamedLikeLegacy_ReturnsNil(t *testing.T) {
	workDir := t.TempDir()
	target := filepath.Join(workDir, "config.json")
	if err := os.WriteFile(target, []byte("{}"), 0o600); err != nil {
		t.Fatalf("os.WriteFile(%q) error = %v", target, err)
	}
	link := filepath.Join(workDir, "resumeToken-global.json")
	if err := os.Symlink(target, link); err != nil {
		if runtime.GOOS == "windows" {
			t.Skipf("skipping symlink test on Windows: %v", err)
		}
		t.Fatalf("os.Symlink(%q, %q) error = %v", target, link, err)
	}

	if err := state.CheckLegacyRootState(workDir, state.DefaultStateDir); err != nil {
		t.Fatalf("CheckLegacyRootState(%q, %q) error = %v, want nil (symlinks ignored)", workDir, state.DefaultStateDir, err)
	}
}

func TestCheckLegacyRootState_LegacyFileFamilies_ReturnsErrLegacyStateDetected(t *testing.T) {
	tests := []struct {
		name     string
		fileName string
	}{
		{name: "resumeToken exact", fileName: "resumeToken-global.json"},
		{name: "resumeToken dotted db name", fileName: "resumeToken-app.db.json"},
		{name: "resumeToken numeric suffix", fileName: "resumeToken-global.json.1"},
		{name: "resumeToken tmp suffix", fileName: "resumeToken-global.json.tmp"},
		{name: "resumeToken backup suffix", fileName: "resumeToken-global.json.backup-20260101"},
		{name: "initialMigrationState exact", fileName: "initialMigrationState-mydb.json"},
		{name: "initialMigrationState tmp", fileName: "initialMigrationState-mydb.json.tmp"},
		{name: "backfillCheckpoint dotted name", fileName: "backfillCheckpoint-mydb.coll.json"},
		{name: "backfillCheckpoint backup", fileName: "backfillCheckpoint-mydb.json.backup-20260101"},
		{name: "dlq exact", fileName: "dlq-global.jsonl"},
		{name: "dlq backup", fileName: "dlq-global.jsonl.backup-20260101"},
		{name: "dlq retry-temp", fileName: "dlq-global.jsonl.retry-temp"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			workDir := t.TempDir()
			legacyPath := filepath.Join(workDir, tc.fileName)
			const secretPayload = "SECRET_TOKEN_PAYLOAD_DO_NOT_LEAK"
			if err := os.WriteFile(legacyPath, []byte(secretPayload), 0o600); err != nil {
				t.Fatalf("os.WriteFile(%q) error = %v", legacyPath, err)
			}

			err := state.CheckLegacyRootState(workDir, state.DefaultStateDir)
			if !errors.Is(err, state.ErrLegacyStateDetected) {
				t.Fatalf("CheckLegacyRootState error = %v, want errors.Is(_, ErrLegacyStateDetected)", err)
			}

			msg := err.Error()
			if !strings.Contains(msg, tc.fileName) {
				t.Errorf("error %q missing detected file %q", msg, tc.fileName)
			}
			if !strings.Contains(msg, state.DefaultStateDir) {
				t.Errorf("error %q missing state directory %q", msg, state.DefaultStateDir)
			}
			if !strings.Contains(msg, `"stateDir": "."`) {
				t.Errorf("error %q missing %q guidance", msg, `"stateDir": "."`)
			}
			if strings.Contains(msg, secretPayload) {
				t.Errorf("error %q leaked file payload", msg)
			}

			statePath := filepath.Join(workDir, state.DefaultStateDir)
			if _, statErr := os.Stat(statePath); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("os.Stat(%q) error = %v, want os.ErrNotExist", statePath, statErr)
			}
		})
	}
}

func TestCheckLegacyRootState_MultipleFiles_SortedOrder(t *testing.T) {
	workDir := t.TempDir()
	for _, name := range []string{"resumeToken-z.json", "dlq-m.jsonl", "backfillCheckpoint-a.json"} {
		if err := os.WriteFile(filepath.Join(workDir, name), []byte("{}"), 0o600); err != nil {
			t.Fatalf("os.WriteFile(%q) error = %v", name, err)
		}
	}

	err := state.CheckLegacyRootState(workDir, "custom-state")
	if !errors.Is(err, state.ErrLegacyStateDetected) {
		t.Fatalf("CheckLegacyRootState error = %v, want ErrLegacyStateDetected", err)
	}

	wantOrder := "backfillCheckpoint-a.json, dlq-m.jsonl, resumeToken-z.json"
	if !strings.Contains(err.Error(), wantOrder) {
		t.Errorf("error %q does not contain sorted list %q", err.Error(), wantOrder)
	}
	if !strings.Contains(err.Error(), `"custom-state"`) {
		t.Errorf("error %q does not mention target stateDir %q", err.Error(), "custom-state")
	}
}

func TestCheckLegacyRootState_MoreThanTenFiles_TruncatedList(t *testing.T) {
	workDir := t.TempDir()
	for i := 1; i <= 12; i++ {
		name := fmt.Sprintf("resumeToken-%02d.json", i)
		if err := os.WriteFile(filepath.Join(workDir, name), []byte("{}"), 0o600); err != nil {
			t.Fatalf("os.WriteFile(%q) error = %v", name, err)
		}
	}

	err := state.CheckLegacyRootState(workDir, state.DefaultStateDir)
	if !errors.Is(err, state.ErrLegacyStateDetected) {
		t.Fatalf("CheckLegacyRootState error = %v, want ErrLegacyStateDetected", err)
	}

	msg := err.Error()
	for i := 1; i <= 10; i++ {
		want := fmt.Sprintf("resumeToken-%02d.json", i)
		if !strings.Contains(msg, want) {
			t.Errorf("error %q missing expected file %q", msg, want)
		}
	}
	if !strings.Contains(msg, "(and 2 more)") {
		t.Errorf("error %q missing truncation suffix %q", msg, "(and 2 more)")
	}
	for _, omitted := range []string{"resumeToken-11.json", "resumeToken-12.json"} {
		if strings.Contains(msg, omitted) {
			t.Errorf("error %q unexpectedly included truncated file %q", msg, omitted)
		}
	}
}

func TestCheckLegacyRootState_SameDirectoryVariants_ReturnNil(t *testing.T) {
	workDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(workDir, "resumeToken-global.json"), []byte("{}"), 0o600); err != nil {
		t.Fatalf("os.WriteFile error = %v", err)
	}

	sameDirs := []struct {
		name     string
		stateDir string
	}{
		{name: "dot", stateDir: "."},
		{name: "dot slash", stateDir: "./"},
		{name: "absolute workDir", stateDir: workDir},
	}

	for _, tc := range sameDirs {
		t.Run(tc.name, func(t *testing.T) {
			if err := state.CheckLegacyRootState(workDir, tc.stateDir); err != nil {
				t.Fatalf("CheckLegacyRootState(%q, %q) error = %v, want nil", workDir, tc.stateDir, err)
			}
		})
	}

	t.Run("symlink to workDir", func(t *testing.T) {
		linkDir := filepath.Join(t.TempDir(), "workdir-link")
		if err := os.Symlink(workDir, linkDir); err != nil {
			if runtime.GOOS == "windows" {
				t.Skipf("skipping symlink test on Windows: %v", err)
			}
			t.Fatalf("os.Symlink(%q, %q) error = %v", workDir, linkDir, err)
		}

		if err := state.CheckLegacyRootState(workDir, linkDir); err != nil {
			t.Fatalf("CheckLegacyRootState(%q, %q) error = %v, want nil", workDir, linkDir, err)
		}
	})
}

func TestCheckLegacyRootState_BlankWorkDirAndStateDir_UsesDefaults(t *testing.T) {
	workDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(workDir, "resumeToken-global.json"), []byte("{}"), 0o600); err != nil {
		t.Fatalf("os.WriteFile error = %v", err)
	}

	t.Chdir(workDir)

	err := state.CheckLegacyRootState("", "")
	if !errors.Is(err, state.ErrLegacyStateDetected) {
		t.Fatalf("CheckLegacyRootState(\"\", \"\") error = %v, want ErrLegacyStateDetected", err)
	}
	if !strings.Contains(err.Error(), state.DefaultStateDir) {
		t.Errorf("error %q missing default stateDir %q", err.Error(), state.DefaultStateDir)
	}
}

func TestCheckLegacyRootState_InitializedStateDir_ReturnsNil(t *testing.T) {
	workDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(workDir, "resumeToken-global.json"), []byte("{}"), 0o600); err != nil {
		t.Fatalf("os.WriteFile workDir error = %v", err)
	}

	stateDir := filepath.Join(workDir, state.DefaultStateDir)
	if err := os.Mkdir(stateDir, 0o700); err != nil {
		t.Fatalf("os.Mkdir error = %v", err)
	}
	if err := os.WriteFile(filepath.Join(stateDir, "backfillCheckpoint-mydb.json"), []byte("{}"), 0o600); err != nil {
		t.Fatalf("os.WriteFile stateDir error = %v", err)
	}

	if err := state.CheckLegacyRootState(workDir, state.DefaultStateDir); err != nil {
		t.Fatalf("CheckLegacyRootState error = %v, want nil when stateDir is initialized", err)
	}
}

func TestCheckLegacyRootState_UninitializedStateDir_ReturnsErrLegacyStateDetected(t *testing.T) {
	t.Run("empty stateDir", func(t *testing.T) {
		workDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(workDir, "resumeToken-global.json"), []byte("{}"), 0o600); err != nil {
			t.Fatalf("os.WriteFile error = %v", err)
		}
		if err := os.Mkdir(filepath.Join(workDir, state.DefaultStateDir), 0o700); err != nil {
			t.Fatalf("os.Mkdir error = %v", err)
		}

		err := state.CheckLegacyRootState(workDir, state.DefaultStateDir)
		if !errors.Is(err, state.ErrLegacyStateDetected) {
			t.Fatalf("CheckLegacyRootState error = %v, want ErrLegacyStateDetected", err)
		}
	})

	t.Run("stateDir with only lock metrics and subdir", func(t *testing.T) {
		workDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(workDir, "resumeToken-global.json"), []byte("{}"), 0o600); err != nil {
			t.Fatalf("os.WriteFile error = %v", err)
		}
		stateDir := filepath.Join(workDir, state.DefaultStateDir)
		if err := os.Mkdir(stateDir, 0o700); err != nil {
			t.Fatalf("os.Mkdir error = %v", err)
		}
		for _, name := range []string{"firesync.lock", state.DefaultMetricsFileName, "notes.txt"} {
			if err := os.WriteFile(filepath.Join(stateDir, name), []byte("{}"), 0o600); err != nil {
				t.Fatalf("os.WriteFile(%q) error = %v", name, err)
			}
		}
		if err := os.Mkdir(filepath.Join(stateDir, "resumeToken-global.json"), 0o700); err != nil {
			t.Fatalf("os.Mkdir subdir error = %v", err)
		}

		err := state.CheckLegacyRootState(workDir, state.DefaultStateDir)
		if !errors.Is(err, state.ErrLegacyStateDetected) {
			t.Fatalf("CheckLegacyRootState error = %v, want ErrLegacyStateDetected", err)
		}
	})

	t.Run("stateDir with only symlink named like state file", func(t *testing.T) {
		workDir := t.TempDir()
		rootFile := filepath.Join(workDir, "resumeToken-global.json")
		if err := os.WriteFile(rootFile, []byte("{}"), 0o600); err != nil {
			t.Fatalf("os.WriteFile error = %v", err)
		}
		stateDir := filepath.Join(workDir, state.DefaultStateDir)
		if err := os.Mkdir(stateDir, 0o700); err != nil {
			t.Fatalf("os.Mkdir error = %v", err)
		}
		link := filepath.Join(stateDir, "resumeToken-global.json")
		if err := os.Symlink(rootFile, link); err != nil {
			if runtime.GOOS == "windows" {
				t.Skipf("skipping symlink test on Windows: %v", err)
			}
			t.Fatalf("os.Symlink error = %v", err)
		}

		err := state.CheckLegacyRootState(workDir, state.DefaultStateDir)
		if !errors.Is(err, state.ErrLegacyStateDetected) {
			t.Fatalf("CheckLegacyRootState error = %v, want ErrLegacyStateDetected", err)
		}
	})
}

func TestCheckLegacyRootState_StateDirIsRegularFile_ReturnsNonLegacyError(t *testing.T) {
	workDir := t.TempDir()
	stateFile := filepath.Join(workDir, state.DefaultStateDir)
	if err := os.WriteFile(stateFile, []byte("not a dir"), 0o600); err != nil {
		t.Fatalf("os.WriteFile error = %v", err)
	}

	err := state.CheckLegacyRootState(workDir, state.DefaultStateDir)
	if err == nil {
		t.Fatal("CheckLegacyRootState error = nil, want non-nil error")
	}
	if errors.Is(err, state.ErrLegacyStateDetected) {
		t.Fatalf("error = %v, must not match ErrLegacyStateDetected", err)
	}
	if !strings.Contains(err.Error(), "not a directory") {
		t.Errorf("error %q missing %q", err.Error(), "not a directory")
	}
}

func TestCheckLegacyRootState_MissingNestedStateDir_StaysReadOnlyAndChecksWorkDir(t *testing.T) {
	nestedStateDir := filepath.Join("missing-parent", "child", state.DefaultStateDir)

	t.Run("empty workDir returns nil without creating parent dirs", func(t *testing.T) {
		workDir := t.TempDir()

		if err := state.CheckLegacyRootState(workDir, nestedStateDir); err != nil {
			t.Fatalf("CheckLegacyRootState(%q, %q) error = %v, want nil", workDir, nestedStateDir, err)
		}
		if _, err := os.Stat(filepath.Join(workDir, "missing-parent")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("os.Stat(%q) error = %v, want os.ErrNotExist", filepath.Join(workDir, "missing-parent"), err)
		}
	})

	t.Run("workDir with legacy file returns ErrLegacyStateDetected", func(t *testing.T) {
		workDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(workDir, "resumeToken-global.json"), []byte("{}"), 0o600); err != nil {
			t.Fatalf("os.WriteFile error = %v", err)
		}

		err := state.CheckLegacyRootState(workDir, nestedStateDir)
		if !errors.Is(err, state.ErrLegacyStateDetected) {
			t.Fatalf("CheckLegacyRootState(%q, %q) error = %v, want ErrLegacyStateDetected", workDir, nestedStateDir, err)
		}
		if _, statErr := os.Stat(filepath.Join(workDir, "missing-parent")); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("os.Stat(%q) error = %v, want os.ErrNotExist", filepath.Join(workDir, "missing-parent"), statErr)
		}
	})
}

func TestCheckLegacyRootState_StateDirUnderRegularFile_ReturnsNonLegacyError(t *testing.T) {
	nestedPaths := []struct {
		name     string
		stateDir string
	}{
		{name: "direct child", stateDir: filepath.Join("not-a-dir", "child")},
		{name: "deeply nested child", stateDir: filepath.Join("not-a-dir", "a", "b", "child")},
	}

	t.Run("without legacy files in workDir", func(t *testing.T) {
		for _, tc := range nestedPaths {
			t.Run(tc.name, func(t *testing.T) {
				workDir := t.TempDir()
				filePath := filepath.Join(workDir, "not-a-dir")
				if err := os.WriteFile(filePath, []byte("data"), 0o600); err != nil {
					t.Fatalf("os.WriteFile error = %v", err)
				}

				err := state.CheckLegacyRootState(workDir, tc.stateDir)
				if err == nil {
					t.Fatalf("CheckLegacyRootState(%q, %q) error = nil, want non-nil error", workDir, tc.stateDir)
				}
				if errors.Is(err, state.ErrLegacyStateDetected) {
					t.Fatalf("CheckLegacyRootState(%q, %q) error = %v, must not match ErrLegacyStateDetected", workDir, tc.stateDir, err)
				}
			})
		}
	})

	t.Run("with legacy files in workDir", func(t *testing.T) {
		for _, tc := range nestedPaths {
			t.Run(tc.name, func(t *testing.T) {
				workDir := t.TempDir()
				filePath := filepath.Join(workDir, "not-a-dir")
				if err := os.WriteFile(filePath, []byte("data"), 0o600); err != nil {
					t.Fatalf("os.WriteFile error = %v", err)
				}
				if err := os.WriteFile(filepath.Join(workDir, "resumeToken-global.json"), []byte("{}"), 0o600); err != nil {
					t.Fatalf("os.WriteFile legacy file error = %v", err)
				}

				err := state.CheckLegacyRootState(workDir, tc.stateDir)
				if err == nil {
					t.Fatalf("CheckLegacyRootState(%q, %q) error = nil, want non-nil error", workDir, tc.stateDir)
				}
				if errors.Is(err, state.ErrLegacyStateDetected) {
					t.Fatalf("CheckLegacyRootState(%q, %q) error = %v, must not match ErrLegacyStateDetected", workDir, tc.stateDir, err)
				}
			})
		}
	})
}

func TestCheckLegacyRootState_UnreadableDirectories_ReturnNonLegacyError(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("skipping chmod permission test on Windows or root")
	}

	t.Run("unreadable stateDir", func(t *testing.T) {
		workDir := t.TempDir()
		stateDir := filepath.Join(workDir, state.DefaultStateDir)
		if err := os.Mkdir(stateDir, 0o000); err != nil {
			t.Fatalf("os.Mkdir error = %v", err)
		}
		t.Cleanup(func() { _ = os.Chmod(stateDir, 0o700) })

		err := state.CheckLegacyRootState(workDir, state.DefaultStateDir)
		if err == nil {
			t.Fatal("CheckLegacyRootState error = nil, want non-nil error")
		}
		if errors.Is(err, state.ErrLegacyStateDetected) {
			t.Fatalf("error = %v, must not match ErrLegacyStateDetected", err)
		}
	})

	t.Run("unreadable workDir", func(t *testing.T) {
		workDir := t.TempDir()
		if err := os.Chmod(workDir, 0o000); err != nil {
			t.Fatalf("os.Chmod error = %v", err)
		}
		t.Cleanup(func() { _ = os.Chmod(workDir, 0o700) })

		err := state.CheckLegacyRootState(workDir, state.DefaultStateDir)
		if err == nil {
			t.Fatal("CheckLegacyRootState error = nil, want non-nil error")
		}
		if errors.Is(err, state.ErrLegacyStateDetected) {
			t.Fatalf("error = %v, must not match ErrLegacyStateDetected", err)
		}
	})
}
