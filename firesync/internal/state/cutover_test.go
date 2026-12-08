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

package state

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
)

func TestCheckCleanCutover_CleanWorkDirAndIgnoresNonLegacyEntries(t *testing.T) {
	workDir := t.TempDir()
	stateDir := filepath.Join(workDir, DefaultStateDir)

	// Unrelated regular files and standalone lock file must be ignored.
	for _, name := range []string{
		LockFileName,
		"config.json",
		"resumeToken-notes.txt",
		"dlq-notes.json",
		"README.md",
	} {
		path := filepath.Join(workDir, name)
		if err := os.WriteFile(path, []byte("ok"), FilePerm); err != nil {
			t.Fatalf("os.WriteFile(%q) error = %v", path, err)
		}
	}

	// Directories whose names look like legacy state files must be ignored.
	for _, dirName := range []string{
		"dlq-global.jsonl",
		"resumeToken-global.json",
		"initialMigrationState-global.json",
		"backfillCheckpoint-0.json",
	} {
		dirPath := filepath.Join(workDir, dirName)
		if err := os.MkdirAll(dirPath, DirPerm); err != nil {
			t.Fatalf("os.MkdirAll(%q) error = %v", dirPath, err)
		}
	}

	report, err := CheckCleanCutover(workDir, stateDir)
	if err != nil {
		t.Fatalf("CheckCleanCutover error = %v, want nil", err)
	}
	wantReport := &LegacyStateReport{
		WorkDir:             workDir,
		StateDir:            stateDir,
		StateDirInitialized: false,
	}
	if diff := cmp.Diff(wantReport, report); diff != "" {
		t.Errorf("report mismatch (-want +got):\n%s", diff)
	}
	if _, err := os.Stat(stateDir); !os.IsNotExist(err) {
		t.Errorf("CheckCleanCutover created %q on disk: err=%v", stateDir, err)
	}

	t.Run("ignores_legacy_named_symlink", func(t *testing.T) {
		target := filepath.Join(workDir, "config.json")
		createTestSymlink(t, target, filepath.Join(workDir, "resumeToken-symlink.json"))

		symlinkReport, err := CheckCleanCutover(workDir, stateDir)
		if err != nil {
			t.Fatalf("CheckCleanCutover with legacy-named symlink error = %v, want nil", err)
		}
		if diff := cmp.Diff(wantReport, symlinkReport); diff != "" {
			t.Errorf("report mismatch (-want +got):\n%s", diff)
		}
	})
}

func TestCheckCleanCutover_DetectsAllLegacyPatterns(t *testing.T) {
	workDir := t.TempDir()
	legacyNames := []string{
		"resumeToken-global.json",
		"resumeToken-pair0-0.json",
		"resumeToken-db-coll-partition-0-of-4.json.tmp",
		"initialMigrationState-global.json",
		"initialMigrationState-pair0.json.tmp",
		"backfillCheckpoint-db-coll-partition-0-of-4.json",
		"backfillCheckpoint-db-coll-partition-0-of-4.json.tmp",
		"dlq-global.jsonl",
		"dlq-backfill-global.jsonl.1",
		"dlq-cdc-pair0.jsonl.10",
		"dlq-global.jsonl.retry-temp",
	}
	for _, name := range legacyNames {
		if err := os.WriteFile(filepath.Join(workDir, name), []byte("{}"), FilePerm); err != nil {
			t.Fatalf("os.WriteFile(%q) error = %v", name, err)
		}
	}

	// Also add an unrelated file to verify only legacy files are reported.
	if err := os.WriteFile(filepath.Join(workDir, "notes.txt"), []byte("keep"), FilePerm); err != nil {
		t.Fatalf("os.WriteFile(notes.txt) error = %v", err)
	}

	report, err := CheckCleanCutover(workDir, DefaultStateDir)
	if !errors.Is(err, ErrLegacyStateDetected) {
		t.Fatalf("CheckCleanCutover error = %v, want ErrLegacyStateDetected", err)
	}

	wantFiles := []string{
		"backfillCheckpoint-db-coll-partition-0-of-4.json",
		"backfillCheckpoint-db-coll-partition-0-of-4.json.tmp",
		"dlq-backfill-global.jsonl.1",
		"dlq-cdc-pair0.jsonl.10",
		"dlq-global.jsonl",
		"dlq-global.jsonl.retry-temp",
		"initialMigrationState-global.json",
		"initialMigrationState-pair0.json.tmp",
		"resumeToken-db-coll-partition-0-of-4.json.tmp",
		"resumeToken-global.json",
		"resumeToken-pair0-0.json",
	}
	wantReport := &LegacyStateReport{
		WorkDir:             workDir,
		StateDir:            filepath.Join(workDir, DefaultStateDir),
		StateDirInitialized: false,
		LegacyFiles:         wantFiles,
	}
	if diff := cmp.Diff(wantReport, report); diff != "" {
		t.Errorf("report mismatch (-want +got):\n%s", diff)
	}
}

func TestCheckCleanCutover_LockAndLazyOpenInterop(t *testing.T) {
	workDir := t.TempDir()
	stateDir := filepath.Join(workDir, DefaultStateDir)

	if err := os.WriteFile(filepath.Join(workDir, "resumeToken-global.json"), []byte(`{}`), FilePerm); err != nil {
		t.Fatalf("os.WriteFile error = %v", err)
	}

	lock, err := AcquireDirLock(stateDir)
	if err != nil {
		t.Fatalf("AcquireDirLock error = %v", err)
	}
	defer func() { _ = lock.Release() }()

	store, err := Open(stateDir)
	if err != nil {
		t.Fatalf("Open error = %v", err)
	}
	defer func() { _ = store.Close() }()

	// State directory only holds firesync.lock so cutover guard must still fail closed.
	report, err := CheckCleanCutover(workDir, stateDir)
	if !errors.Is(err, ErrLegacyStateDetected) {
		t.Fatalf("CheckCleanCutover before first mutation error = %v, want ErrLegacyStateDetected", err)
	}
	if report == nil || report.StateDirInitialized {
		t.Errorf("report.StateDirInitialized = %v, want false", report)
	}

	// First manifest mutation initializes stateDir; cutover guard now succeeds.
	if _, err := store.EnsurePairEpoch(0); err != nil {
		t.Fatalf("EnsurePairEpoch(0) error = %v", err)
	}
	report, err = CheckCleanCutover(workDir, stateDir)
	if err != nil {
		t.Fatalf("CheckCleanCutover after EnsurePairEpoch error = %v, want nil", err)
	}
	if !report.StateDirInitialized {
		t.Errorf("StateDirInitialized = false, want true")
	}
}

func TestCheckCleanCutover_InitializedBypassVariants(t *testing.T) {
	t.Run("manifest_file_only", func(t *testing.T) {
		workDir := t.TempDir()
		stateDir := filepath.Join(workDir, DefaultStateDir)
		if err := os.MkdirAll(stateDir, DirPerm); err != nil {
			t.Fatalf("os.MkdirAll error = %v", err)
		}
		if err := os.WriteFile(filepath.Join(stateDir, ManifestFileName), []byte(`{"schemaVersion":1}`), FilePerm); err != nil {
			t.Fatalf("os.WriteFile error = %v", err)
		}
		if err := os.WriteFile(filepath.Join(workDir, "dlq-global.jsonl"), []byte("{}\n"), FilePerm); err != nil {
			t.Fatalf("os.WriteFile error = %v", err)
		}

		report, err := CheckCleanCutover(workDir, "")
		if err != nil {
			t.Fatalf("CheckCleanCutover error = %v, want nil", err)
		}
		if !report.StateDirInitialized {
			t.Errorf("StateDirInitialized = false, want true")
		}
	})

	t.Run("pairs_dir_only", func(t *testing.T) {
		workDir := t.TempDir()
		stateDir := filepath.Join(workDir, DefaultStateDir)
		if err := os.MkdirAll(filepath.Join(stateDir, "pairs"), DirPerm); err != nil {
			t.Fatalf("os.MkdirAll error = %v", err)
		}
		if err := os.WriteFile(filepath.Join(workDir, "dlq-global.jsonl"), []byte("{}\n"), FilePerm); err != nil {
			t.Fatalf("os.WriteFile error = %v", err)
		}

		report, err := CheckCleanCutover(workDir, "")
		if err != nil {
			t.Fatalf("CheckCleanCutover error = %v, want nil", err)
		}
		if !report.StateDirInitialized {
			t.Errorf("StateDirInitialized = false, want true")
		}
	})
}

func TestCheckCleanCutover_PathResolutionAndBlankDefaults(t *testing.T) {
	t.Run("relative_and_absolute_state_dir", func(t *testing.T) {
		workDir := t.TempDir()
		absStateDir := filepath.Join(t.TempDir(), "external-state")

		relReport, err := CheckCleanCutover(workDir, "custom-state")
		if err != nil {
			t.Fatalf("CheckCleanCutover(relative) error = %v", err)
		}
		if want := filepath.Join(workDir, "custom-state"); relReport.StateDir != want {
			t.Errorf("relative StateDir = %q, want %q", relReport.StateDir, want)
		}

		absReport, err := CheckCleanCutover(workDir, absStateDir)
		if err != nil {
			t.Fatalf("CheckCleanCutover(absolute) error = %v", err)
		}
		if absReport.StateDir != absStateDir {
			t.Errorf("absolute StateDir = %q, want %q", absReport.StateDir, absStateDir)
		}
	})

	t.Run("blank_work_dir_and_state_dir_defaults", func(t *testing.T) {
		workDir := t.TempDir()
		t.Chdir(workDir)

		if err := os.WriteFile(filepath.Join(workDir, "dlq-global.jsonl"), []byte("{}\n"), FilePerm); err != nil {
			t.Fatalf("os.WriteFile error = %v", err)
		}

		report, err := CheckCleanCutover("", "   ")
		if !errors.Is(err, ErrLegacyStateDetected) {
			t.Fatalf("CheckCleanCutover(\"\", \"   \") error = %v, want ErrLegacyStateDetected", err)
		}
		if report.WorkDir != "." {
			t.Errorf("WorkDir = %q, want \".\"", report.WorkDir)
		}
		if report.StateDir != DefaultStateDir {
			t.Errorf("StateDir = %q, want %q", report.StateDir, DefaultStateDir)
		}
	})
}

func TestCheckCleanCutover_InvalidFilesystemStateAndNoContentLeak(t *testing.T) {
	t.Run("state_dir_is_regular_file", func(t *testing.T) {
		workDir := t.TempDir()
		stateFile := filepath.Join(workDir, ".firesync")
		if err := os.WriteFile(stateFile, []byte("file"), FilePerm); err != nil {
			t.Fatalf("os.WriteFile error = %v", err)
		}
		if _, err := CheckCleanCutover(workDir, ""); err == nil {
			t.Errorf("CheckCleanCutover error = nil, want error when stateDir is regular file")
		}
	})

	t.Run("manifest_is_directory", func(t *testing.T) {
		workDir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(workDir, DefaultStateDir, ManifestFileName), DirPerm); err != nil {
			t.Fatalf("os.MkdirAll error = %v", err)
		}
		if _, err := CheckCleanCutover(workDir, ""); err == nil {
			t.Errorf("CheckCleanCutover error = nil, want error when manifest.json is directory")
		}
	})

	t.Run("pairs_is_regular_file_alone", func(t *testing.T) {
		workDir := t.TempDir()
		stateDir := filepath.Join(workDir, DefaultStateDir)
		if err := os.MkdirAll(stateDir, DirPerm); err != nil {
			t.Fatalf("os.MkdirAll error = %v", err)
		}
		if err := os.WriteFile(filepath.Join(stateDir, "pairs"), []byte("corrupt"), FilePerm); err != nil {
			t.Fatalf("os.WriteFile error = %v", err)
		}
		if _, err := CheckCleanCutover(workDir, ""); err == nil {
			t.Errorf("CheckCleanCutover error = nil, want error when pairs is regular file")
		}
	})

	t.Run("pairs_is_regular_file_alongside_manifest", func(t *testing.T) {
		workDir := t.TempDir()
		stateDir := filepath.Join(workDir, DefaultStateDir)
		if err := os.MkdirAll(stateDir, DirPerm); err != nil {
			t.Fatalf("os.MkdirAll error = %v", err)
		}
		if err := os.WriteFile(filepath.Join(stateDir, ManifestFileName), []byte(`{"schemaVersion":1}`), FilePerm); err != nil {
			t.Fatalf("os.WriteFile(manifest.json) error = %v", err)
		}
		if err := os.WriteFile(filepath.Join(stateDir, "pairs"), []byte("corrupt"), FilePerm); err != nil {
			t.Fatalf("os.WriteFile(pairs) error = %v", err)
		}
		if _, err := CheckCleanCutover(workDir, ""); err == nil {
			t.Errorf("CheckCleanCutover error = nil, want fail closed when pairs is regular file alongside manifest.json")
		}
	})

	t.Run("missing_or_file_work_dir", func(t *testing.T) {
		missingDir := filepath.Join(t.TempDir(), "missing")
		if _, err := CheckCleanCutover(missingDir, ""); err == nil {
			t.Errorf("CheckCleanCutover(missing workDir) error = nil, want error")
		}

		fileWorkDir := filepath.Join(t.TempDir(), "not-a-dir")
		if err := os.WriteFile(fileWorkDir, []byte("x"), FilePerm); err != nil {
			t.Fatalf("os.WriteFile error = %v", err)
		}
		if _, err := CheckCleanCutover(fileWorkDir, filepath.Join(t.TempDir(), "state")); err == nil {
			t.Errorf("CheckCleanCutover(regular-file workDir) error = nil, want error")
		}
	})

	t.Run("never_leaks_legacy_file_contents", func(t *testing.T) {
		workDir := t.TempDir()
		secret := "supersecret-customer-credential-payload"
		if err := os.WriteFile(filepath.Join(workDir, "resumeToken-global.json"), []byte(secret), FilePerm); err != nil {
			t.Fatalf("os.WriteFile error = %v", err)
		}
		report, err := CheckCleanCutover(workDir, "")
		if !errors.Is(err, ErrLegacyStateDetected) {
			t.Fatalf("CheckCleanCutover error = %v, want ErrLegacyStateDetected", err)
		}
		if strings.Contains(err.Error(), secret) {
			t.Errorf("error message leaked legacy file contents: %q", err.Error())
		}
		for _, f := range report.LegacyFiles {
			if strings.Contains(f, secret) {
				t.Errorf("report.LegacyFiles leaked file contents: %q", f)
			}
		}
	})
}

func TestCheckCleanCutover_SymlinkHandling(t *testing.T) {
	t.Run("manifest_valid_symlink_fails_closed", func(t *testing.T) {
		workDir := t.TempDir()
		realManifest := filepath.Join(t.TempDir(), "outside-manifest.json")
		if err := os.WriteFile(realManifest, []byte(`{"schemaVersion":1}`), FilePerm); err != nil {
			t.Fatalf("os.WriteFile error = %v", err)
		}
		stateDir := filepath.Join(workDir, DefaultStateDir)
		if err := os.MkdirAll(stateDir, DirPerm); err != nil {
			t.Fatalf("os.MkdirAll error = %v", err)
		}
		createTestSymlink(t, realManifest, filepath.Join(stateDir, ManifestFileName))

		if _, err := CheckCleanCutover(workDir, ""); err == nil {
			t.Errorf("CheckCleanCutover error = nil, want error when manifest.json is a valid symlink")
		}
	})

	t.Run("manifest_dangling_symlink_fails_closed", func(t *testing.T) {
		workDir := t.TempDir()
		stateDir := filepath.Join(workDir, DefaultStateDir)
		if err := os.MkdirAll(stateDir, DirPerm); err != nil {
			t.Fatalf("os.MkdirAll error = %v", err)
		}
		createTestSymlink(t, filepath.Join(stateDir, "missing.json"), filepath.Join(stateDir, ManifestFileName))

		if _, err := CheckCleanCutover(workDir, ""); err == nil {
			t.Errorf("CheckCleanCutover error = nil, want error when manifest.json is a dangling symlink")
		}
	})

	t.Run("pairs_valid_symlink_fails_closed", func(t *testing.T) {
		workDir := t.TempDir()
		realPairsDir := filepath.Join(t.TempDir(), "outside-pairs")
		if err := os.MkdirAll(realPairsDir, DirPerm); err != nil {
			t.Fatalf("os.MkdirAll error = %v", err)
		}
		stateDir := filepath.Join(workDir, DefaultStateDir)
		if err := os.MkdirAll(stateDir, DirPerm); err != nil {
			t.Fatalf("os.MkdirAll error = %v", err)
		}
		createTestSymlink(t, realPairsDir, filepath.Join(stateDir, "pairs"))

		if _, err := CheckCleanCutover(workDir, ""); err == nil {
			t.Errorf("CheckCleanCutover error = nil, want error when pairs is a valid symlink")
		}
	})

	t.Run("pairs_dangling_symlink_fails_closed", func(t *testing.T) {
		workDir := t.TempDir()
		stateDir := filepath.Join(workDir, DefaultStateDir)
		if err := os.MkdirAll(stateDir, DirPerm); err != nil {
			t.Fatalf("os.MkdirAll error = %v", err)
		}
		createTestSymlink(t, filepath.Join(stateDir, "missing-pairs"), filepath.Join(stateDir, "pairs"))

		if _, err := CheckCleanCutover(workDir, ""); err == nil {
			t.Errorf("CheckCleanCutover error = nil, want error when pairs is a dangling symlink")
		}
	})

	t.Run("state_dir_dangling_symlink_fails_closed", func(t *testing.T) {
		workDir := t.TempDir()
		stateLink := filepath.Join(workDir, DefaultStateDir)
		createTestSymlink(t, filepath.Join(workDir, "missing-state-target"), stateLink)

		if _, err := CheckCleanCutover(workDir, ""); err == nil {
			t.Errorf("CheckCleanCutover error = nil, want error when stateDir is a dangling symlink")
		}
	})

	t.Run("state_dir_symlink_loop_fails_closed", func(t *testing.T) {
		workDir := t.TempDir()
		linkA := filepath.Join(workDir, "loop-a")
		linkB := filepath.Join(workDir, "loop-b")
		createTestSymlink(t, linkB, linkA)
		createTestSymlink(t, linkA, linkB)

		if _, err := CheckCleanCutover(workDir, linkA); err == nil {
			t.Errorf("CheckCleanCutover error = nil, want error when stateDir is a symlink loop")
		}
	})

	t.Run("state_dir_valid_symlink_to_dir_works", func(t *testing.T) {
		workDir := t.TempDir()
		realStateDir := filepath.Join(t.TempDir(), "real-state")
		if err := os.MkdirAll(realStateDir, DirPerm); err != nil {
			t.Fatalf("os.MkdirAll error = %v", err)
		}
		stateLink := filepath.Join(workDir, DefaultStateDir)
		createTestSymlink(t, realStateDir, stateLink)

		report, err := CheckCleanCutover(workDir, "")
		if err != nil {
			t.Fatalf("CheckCleanCutover(clean symlinked stateDir) error = %v, want nil", err)
		}
		if report.StateDirInitialized {
			t.Errorf("StateDirInitialized = true, want false")
		}

		// Legacy file in workDir fails closed while symlinked stateDir is uninitialized.
		if err := os.WriteFile(filepath.Join(workDir, "dlq-global.jsonl"), []byte("{}\n"), FilePerm); err != nil {
			t.Fatalf("os.WriteFile error = %v", err)
		}
		if _, err := CheckCleanCutover(workDir, ""); !errors.Is(err, ErrLegacyStateDetected) {
			t.Fatalf("CheckCleanCutover(uninitialized symlinked stateDir + legacy file) error = %v, want ErrLegacyStateDetected", err)
		}

		// Once manifest.json exists inside target dir, cutover succeeds as initialized.
		if err := os.WriteFile(filepath.Join(realStateDir, ManifestFileName), []byte(`{"schemaVersion":1}`), FilePerm); err != nil {
			t.Fatalf("os.WriteFile(manifest.json) error = %v", err)
		}
		report, err = CheckCleanCutover(workDir, "")
		if err != nil {
			t.Fatalf("CheckCleanCutover(initialized symlinked stateDir) error = %v, want nil", err)
		}
		if !report.StateDirInitialized {
			t.Errorf("StateDirInitialized = false, want true")
		}
	})
}
