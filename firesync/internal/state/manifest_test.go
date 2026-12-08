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
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
)

func createTestSymlink(t *testing.T, target, linkPath string) {
	t.Helper()
	if err := os.Symlink(target, linkPath); err != nil {
		if runtime.GOOS == "windows" && (errors.Is(err, os.ErrPermission) || strings.Contains(strings.ToLower(err.Error()), "privilege")) {
			t.Skipf("symlinks require elevated privileges on Windows: %v", err)
		}
		t.Fatalf("os.Symlink(%q, %q) error = %v", target, linkPath, err)
	}
}

func TestFormattersAndStepState(t *testing.T) {
	if got := PairKey(0); got != "pair0" {
		t.Errorf("PairKey(0) = %q, want %q", got, "pair0")
	}
	if got := PairKey(12); got != "pair12" {
		t.Errorf("PairKey(12) = %q, want %q", got, "pair12")
	}

	epochCases := []struct {
		epoch int
		want  string
	}{
		{epoch: 1, want: "e0001"},
		{epoch: 42, want: "e0042"},
		{epoch: 9999, want: "e9999"},
		{epoch: 10000, want: "e10000"},
	}
	for _, tc := range epochCases {
		if got := FormatEpoch(tc.epoch); got != tc.want {
			t.Errorf("FormatEpoch(%d) = %q, want %q", tc.epoch, got, tc.want)
		}
	}

	genCases := []struct {
		gen  int
		want string
	}{
		{gen: 0, want: "g0000"},
		{gen: 1, want: "g0001"},
		{gen: 9999, want: "g9999"},
		{gen: 10000, want: "g10000"},
	}
	for _, tc := range genCases {
		if got := FormatGen(tc.gen); got != tc.want {
			t.Errorf("FormatGen(%d) = %q, want %q", tc.gen, got, tc.want)
		}
	}

	stateCases := []struct {
		state     StepState
		valid     bool
		completed bool
	}{
		{state: StepPending, valid: true, completed: false},
		{state: StepInProgress, valid: true, completed: false},
		{state: StepCompleted, valid: true, completed: true},
		{state: StepCompletedWithFailures, valid: true, completed: true},
		{state: StepSkipped, valid: true, completed: true},
		{state: StepState(""), valid: false, completed: false},
		{state: StepState("failed"), valid: false, completed: false},
	}
	for _, tc := range stateCases {
		if got := tc.state.IsValid(); got != tc.valid {
			t.Errorf("StepState(%q).IsValid() = %v, want %v", tc.state, got, tc.valid)
		}
		if got := tc.state.IsCompleted(); got != tc.completed {
			t.Errorf("StepState(%q).IsCompleted() = %v, want %v", tc.state, got, tc.completed)
		}
	}
}

func TestOpen_LazyAndReadOnly_CreatesNothingOnDisk(t *testing.T) {
	t.Run("read_only_nonexistent_dir", func(t *testing.T) {
		stateDir := filepath.Join(t.TempDir(), "missing-state")
		store, err := Open(stateDir, nil, WithReadOnly(true))
		if err != nil {
			t.Fatalf("Open(%q, WithReadOnly(true)) error = %v, want nil", stateDir, err)
		}
		defer func() { _ = store.Close() }()

		if !store.IsReadOnly() {
			t.Errorf("IsReadOnly() = false, want true")
		}
		if store.StateDir() != stateDir {
			t.Errorf("StateDir() = %q, want %q", store.StateDir(), stateDir)
		}
		want := RunManifest{
			SchemaVersion: ManifestSchemaVersion,
			Pairs:         map[string]PairManifest{},
		}
		if diff := cmp.Diff(want, store.Manifest()); diff != "" {
			t.Errorf("Manifest() mismatch (-want +got):\n%s", diff)
		}
		if _, err := os.Stat(stateDir); !os.IsNotExist(err) {
			t.Errorf("os.Stat(%q) error = %v, want not-exist (zero disk writes)", stateDir, err)
		}
	})

	t.Run("read_write_nonexistent_dir_is_lazy", func(t *testing.T) {
		stateDir := filepath.Join(t.TempDir(), "lazy-state")
		store, err := Open(stateDir)
		if err != nil {
			t.Fatalf("Open(%q) error = %v, want nil", stateDir, err)
		}
		defer func() { _ = store.Close() }()

		if store.IsReadOnly() {
			t.Errorf("IsReadOnly() = true, want false")
		}
		if _, err := os.Stat(stateDir); !os.IsNotExist(err) {
			t.Errorf("os.Stat(%q) error = %v, want not-exist until first mutation", stateDir, err)
		}
	})
}

func TestOpen_BlankStateDirDefaultsToDefaultStateDir(t *testing.T) {
	workDir := t.TempDir()
	t.Chdir(workDir)

	for _, rawDir := range []string{"", "   \t "} {
		store, err := Open(rawDir, WithReadOnly(true))
		if err != nil {
			t.Fatalf("Open(%q) error = %v, want nil", rawDir, err)
		}
		if got := store.StateDir(); got != DefaultStateDir {
			t.Errorf("Open(%q).StateDir() = %q, want %q", rawDir, got, DefaultStateDir)
		}
		_ = store.Close()
		if _, err := os.Stat(filepath.Join(workDir, DefaultStateDir)); !os.IsNotExist(err) {
			t.Fatalf("default state dir created during lazy Open(%q): err=%v", rawDir, err)
		}
	}

	rwStore, err := Open("")
	if err != nil {
		t.Fatalf("Open(\"\") error = %v, want nil", err)
	}
	defer func() { _ = rwStore.Close() }()

	if _, err := rwStore.EnsurePairEpoch(0); err != nil {
		t.Fatalf("EnsurePairEpoch(0) error = %v, want nil", err)
	}
	if _, err := os.Stat(filepath.Join(workDir, DefaultStateDir, ManifestFileName)); err != nil {
		t.Errorf("os.Stat default manifest.json error = %v, want nil", err)
	}
}

func TestOpen_InvalidPathsAndCorruptManifest_FailClosed(t *testing.T) {
	t.Run("state_dir_is_regular_file", func(t *testing.T) {
		filePath := filepath.Join(t.TempDir(), "state-file")
		if err := os.WriteFile(filePath, []byte("not-a-dir"), FilePerm); err != nil {
			t.Fatalf("os.WriteFile error = %v", err)
		}
		for _, ro := range []bool{false, true} {
			if _, err := Open(filePath, WithReadOnly(ro)); err == nil {
				t.Errorf("Open(regularFile, readOnly=%v) error = nil, want error", ro)
			}
		}
	})

	t.Run("manifest_path_is_directory", func(t *testing.T) {
		stateDir := t.TempDir()
		manifestDir := filepath.Join(stateDir, ManifestFileName)
		if err := os.MkdirAll(manifestDir, DirPerm); err != nil {
			t.Fatalf("os.MkdirAll error = %v", err)
		}
		for _, ro := range []bool{false, true} {
			if _, err := Open(stateDir, WithReadOnly(ro)); err == nil {
				t.Errorf("Open(manifestIsDir, readOnly=%v) error = nil, want error", ro)
			}
		}
	})

	corruptCases := []struct {
		name    string
		content string
	}{
		{name: "empty_file", content: ""},
		{name: "malformed_json", content: "{bad-json"},
		{name: "null_json", content: "null"},
		{name: "schema_version_zero", content: `{"schemaVersion":0}`},
		{name: "schema_version_negative", content: `{"schemaVersion":-1}`},
		{name: "schema_version_future", content: `{"schemaVersion":2}`},
		{
			name:    "non_canonical_pair_key_global",
			content: `{"schemaVersion":1,"pairs":{"global":{"activeEpoch":1,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":1}}}`,
		},
		{
			name:    "non_canonical_pair_key_padded",
			content: `{"schemaVersion":1,"pairs":{"pair01":{"activeEpoch":1,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":1}}}`,
		},
		{
			name:    "non_canonical_pair_key_negative",
			content: `{"schemaVersion":1,"pairs":{"pair-1":{"activeEpoch":1,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":1}}}`,
		},
		{
			name:    "active_epoch_zero",
			content: `{"schemaVersion":1,"pairs":{"pair0":{"activeEpoch":0,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":1}}}`,
		},
		{
			name:    "negative_checkpoint_gen",
			content: `{"schemaVersion":1,"pairs":{"pair0":{"activeEpoch":1,"activeCheckpointGen":-1,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":1}}}`,
		},
		{
			name:    "negative_plan_gen",
			content: `{"schemaVersion":1,"pairs":{"pair0":{"activeEpoch":1,"activeBackfillPlanGen":-1,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":1}}}`,
		},
		{
			name:    "zero_backfill_progress_gen",
			content: `{"schemaVersion":1,"pairs":{"pair0":{"activeEpoch":1,"activeBackfillProgressGen":0,"activeBackfillDLQGen":1,"activeCDCDLQGen":1}}}`,
		},
		{
			name:    "zero_backfill_dlq_gen",
			content: `{"schemaVersion":1,"pairs":{"pair0":{"activeEpoch":1,"activeBackfillProgressGen":1,"activeBackfillDLQGen":0,"activeCDCDLQGen":1}}}`,
		},
		{
			name:    "zero_cdc_dlq_gen",
			content: `{"schemaVersion":1,"pairs":{"pair0":{"activeEpoch":1,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":0}}}`,
		},
		{
			name:    "negative_epoch_reset_count",
			content: `{"schemaVersion":1,"pairs":{"pair0":{"activeEpoch":1,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":1,"epochResetCount":-1}}}`,
		},
		{
			name:    "blank_step_name",
			content: `{"schemaVersion":1,"pairs":{"pair0":{"activeEpoch":1,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":1,"steps":{"  ":{"state":"pending"}}}}}`,
		},
		{
			name:    "invalid_step_state",
			content: `{"schemaVersion":1,"pairs":{"pair0":{"activeEpoch":1,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":1,"steps":{"backfill":{"state":"bogus"}}}}}`,
		},
		{
			name:    "negative_step_failed_count",
			content: `{"schemaVersion":1,"pairs":{"pair0":{"activeEpoch":1,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":1,"steps":{"backfill":{"state":"completed_with_failures","failedCount":-1}}}}}`,
		},
	}

	for _, tc := range corruptCases {
		t.Run(tc.name, func(t *testing.T) {
			stateDir := t.TempDir()
			manifestPath := filepath.Join(stateDir, ManifestFileName)
			if err := os.WriteFile(manifestPath, []byte(tc.content), FilePerm); err != nil {
				t.Fatalf("os.WriteFile(%q) error = %v", manifestPath, err)
			}
			if _, err := Open(stateDir); err == nil {
				t.Errorf("Open(%q) error = nil, want error for %s", stateDir, tc.name)
			}
			assertNoTempFiles(t, stateDir)
		})
	}
}

func TestEnsurePairEpoch_InitializesRoundTripAndIdempotency(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "state")
	store, err := Open(stateDir)
	if err != nil {
		t.Fatalf("Open(%q) error = %v", stateDir, err)
	}

	pair, err := store.EnsurePairEpoch(0)
	if err != nil {
		t.Fatalf("EnsurePairEpoch(0) error = %v", err)
	}

	if pair.ActiveEpoch != 1 {
		t.Errorf("ActiveEpoch = %d, want 1", pair.ActiveEpoch)
	}
	if pair.ActiveCheckpointGen != 0 || pair.ActiveBackfillPlanGen != 0 {
		t.Errorf("checkpoint/plan gens = (%d, %d), want (0, 0)", pair.ActiveCheckpointGen, pair.ActiveBackfillPlanGen)
	}
	if pair.ActiveBackfillProgressGen != 1 || pair.ActiveBackfillDLQGen != 1 || pair.ActiveCDCDLQGen != 1 {
		t.Errorf("progress/backfillDLQ/cdcDLQ gens = (%d, %d, %d), want (1, 1, 1)",
			pair.ActiveBackfillProgressGen, pair.ActiveBackfillDLQGen, pair.ActiveCDCDLQGen)
	}
	if pair.EpochResetCount != 0 {
		t.Errorf("EpochResetCount = %d, want 0", pair.EpochResetCount)
	}
	if pair.Steps == nil || len(pair.Steps) != 0 {
		t.Errorf("Steps = %#v, want empty non-nil map", pair.Steps)
	}
	if pair.UpdatedAt.IsZero() || pair.UpdatedAt.Location() != time.UTC {
		t.Errorf("PairManifest.UpdatedAt = %v, want non-zero UTC", pair.UpdatedAt)
	}

	firstManifest := store.Manifest()
	if firstManifest.CreatedAt.IsZero() || firstManifest.UpdatedAt.IsZero() {
		t.Errorf("RunManifest timestamps = (%v, %v), want non-zero", firstManifest.CreatedAt, firstManifest.UpdatedAt)
	}

	epochDir := filepath.Join(stateDir, "pairs", "pair0", "epochs", "e0001")
	if info, err := os.Stat(epochDir); err != nil || !info.IsDir() {
		t.Fatalf("expected epoch dir %q to exist: err=%v", epochDir, err)
	}

	// Idempotent call must not rewrite manifest.json timestamps.
	pairAgain, err := store.EnsurePairEpoch(0)
	if err != nil {
		t.Fatalf("second EnsurePairEpoch(0) error = %v", err)
	}
	if diff := cmp.Diff(firstManifest, store.Manifest()); diff != "" {
		t.Errorf("idempotent EnsurePairEpoch modified manifest (-before +after):\n%s", diff)
	}
	if diff := cmp.Diff(pair, pairAgain); diff != "" {
		t.Errorf("second EnsurePairEpoch pair mismatch (-first +second):\n%s", diff)
	}

	assertNoTempFiles(t, stateDir)
	if err := store.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	// Reopen read-only and verify exact persisted round-trip.
	reopened, err := Open(stateDir, WithReadOnly(true))
	if err != nil {
		t.Fatalf("reopen read-only error = %v", err)
	}
	defer func() { _ = reopened.Close() }()

	if diff := cmp.Diff(firstManifest, reopened.Manifest()); diff != "" {
		t.Errorf("reopened Manifest() mismatch (-want +got):\n%s", diff)
	}

	t.Run("posix_permissions", func(t *testing.T) {
		requirePOSIXPerms(t)
		for _, dir := range []string{
			stateDir,
			filepath.Join(stateDir, "pairs"),
			filepath.Join(stateDir, "pairs", "pair0"),
			filepath.Join(stateDir, "pairs", "pair0", "epochs"),
			epochDir,
		} {
			info, err := os.Stat(dir)
			if err != nil {
				t.Fatalf("os.Stat(%q) error = %v", dir, err)
			}
			if got := info.Mode().Perm(); got != DirPerm {
				t.Errorf("dir %q mode = %#o, want %#o", dir, got, DirPerm)
			}
		}
		manifestInfo, err := os.Stat(filepath.Join(stateDir, ManifestFileName))
		if err != nil {
			t.Fatalf("os.Stat(manifest.json) error = %v", err)
		}
		if got := manifestInfo.Mode().Perm(); got != FilePerm {
			t.Errorf("manifest.json mode = %#o, want %#o", got, FilePerm)
		}
	})
}

func TestRecordStep_LazyInitTimestampsAndValidation(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "state")
	store, err := Open(stateDir)
	if err != nil {
		t.Fatalf("Open(%q) error = %v", stateDir, err)
	}
	defer func() { _ = store.Close() }()

	if err := store.RecordStep(1, "backfill", StepRecord{State: StepInProgress}); err != nil {
		t.Fatalf("RecordStep(in_progress) error = %v", err)
	}
	if _, err := os.Stat(filepath.Join(stateDir, "pairs", "pair1", "epochs", "e0001")); err != nil {
		t.Fatalf("expected RecordStep to create e0001 dir: %v", err)
	}
	pm, ok := store.PairManifest(1)
	if !ok {
		t.Fatalf("PairManifest(1) ok = false, want true")
	}
	if !pm.Steps["backfill"].CompletedAt.IsZero() {
		t.Errorf("in_progress step CompletedAt = %v, want zero", pm.Steps["backfill"].CompletedAt)
	}

	// Non-UTC timestamp is normalized to UTC, and CompletedAt defaults to UpdatedAt on terminal states.
	est := time.FixedZone("EST", -5*3600)
	customTime := time.Date(2026, 6, 15, 10, 30, 0, 0, est)
	err = store.RecordStep(1, "backfill", StepRecord{
		State:       StepCompletedWithFailures,
		UpdatedAt:   customTime,
		FailedCount: 3,
		Reason:      "3 documents failed validation",
	})
	if err != nil {
		t.Fatalf("RecordStep(completed_with_failures) error = %v", err)
	}

	pm, _ = store.PairManifest(1)
	gotStep := pm.Steps["backfill"]
	wantTime := customTime.UTC().Round(0)
	if !gotStep.UpdatedAt.Equal(wantTime) || gotStep.UpdatedAt.Location() != time.UTC {
		t.Errorf("UpdatedAt = %v, want %v UTC", gotStep.UpdatedAt, wantTime)
	}
	if !gotStep.CompletedAt.Equal(wantTime) || gotStep.CompletedAt.Location() != time.UTC {
		t.Errorf("CompletedAt = %v, want %v UTC", gotStep.CompletedAt, wantTime)
	}
	if gotStep.FailedCount != 3 || gotStep.Reason != "3 documents failed validation" {
		t.Errorf("step metadata = (%d, %q), want (3, %q)", gotStep.FailedCount, gotStep.Reason, "3 documents failed validation")
	}

	// Invalid arguments fail closed without mutating manifest.
	beforeInvalid := store.Manifest()
	invalidCalls := []struct {
		name      string
		pairIndex int
		stepName  string
		rec       StepRecord
	}{
		{name: "negative_pair", pairIndex: -1, stepName: "backfill", rec: StepRecord{State: StepPending}},
		{name: "blank_step", pairIndex: 1, stepName: "  \t ", rec: StepRecord{State: StepPending}},
		{name: "invalid_state", pairIndex: 1, stepName: "cdc", rec: StepRecord{State: StepState("bogus")}},
		{name: "negative_failed_count", pairIndex: 1, stepName: "cdc", rec: StepRecord{State: StepCompletedWithFailures, FailedCount: -2}},
	}
	for _, tc := range invalidCalls {
		t.Run(tc.name, func(t *testing.T) {
			if err := store.RecordStep(tc.pairIndex, tc.stepName, tc.rec); err == nil {
				t.Errorf("RecordStep(%d, %q, %+v) error = nil, want error", tc.pairIndex, tc.stepName, tc.rec)
			}
		})
	}
	if diff := cmp.Diff(beforeInvalid, store.Manifest()); diff != "" {
		t.Errorf("invalid RecordStep calls mutated manifest (-want +got):\n%s", diff)
	}
}

func TestAdvanceEpoch_PreservesHistoryAndSkipsCrashOrphans(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "state")
	store, err := Open(stateDir)
	if err != nil {
		t.Fatalf("Open(%q) error = %v", stateDir, err)
	}
	defer func() { _ = store.Close() }()

	if _, err := store.EnsurePairEpoch(0); err != nil {
		t.Fatalf("EnsurePairEpoch(0) error = %v", err)
	}
	if err := store.RecordStep(0, "backfill", StepRecord{State: StepCompleted}); err != nil {
		t.Fatalf("RecordStep error = %v", err)
	}

	e1Sentinel := filepath.Join(stateDir, "pairs", "pair0", "epochs", "e0001", "dlq-backfill-g0001.jsonl")
	sentinelPayload := []byte(`{"id":"doc1"}` + "\n")
	if err := os.WriteFile(e1Sentinel, sentinelPayload, FilePerm); err != nil {
		t.Fatalf("os.WriteFile(%q) error = %v", e1Sentinel, err)
	}

	// Simulate crash-orphan epoch dirs and ignored non-epoch entries in epochs/.
	epochsRoot := filepath.Join(stateDir, "pairs", "pair0", "epochs")
	for _, orphanDir := range []string{"e0002", "e0004", "tmp", "e0000", "e2", "e0003.bak"} {
		if err := os.MkdirAll(filepath.Join(epochsRoot, orphanDir), DirPerm); err != nil {
			t.Fatalf("os.MkdirAll(%q) error = %v", orphanDir, err)
		}
	}
	// Regular file named e0009 must be ignored when computing maxOnDiskEpochDir.
	if err := os.WriteFile(filepath.Join(epochsRoot, "e0009"), []byte("not-a-dir"), FilePerm); err != nil {
		t.Fatalf("os.WriteFile(e0009) error = %v", err)
	}

	advanced, err := store.AdvanceEpoch(0)
	if err != nil {
		t.Fatalf("AdvanceEpoch(0) error = %v", err)
	}
	if advanced.ActiveEpoch != 5 {
		t.Errorf("ActiveEpoch = %d, want 5 (max(1, 4) + 1)", advanced.ActiveEpoch)
	}
	if advanced.EpochResetCount != 1 {
		t.Errorf("EpochResetCount = %d, want 1", advanced.EpochResetCount)
	}
	if len(advanced.Steps) != 0 {
		t.Errorf("Steps after AdvanceEpoch = %#v, want empty", advanced.Steps)
	}
	if advanced.ActiveCheckpointGen != 0 || advanced.ActiveBackfillPlanGen != 0 ||
		advanced.ActiveBackfillProgressGen != 1 || advanced.ActiveBackfillDLQGen != 1 || advanced.ActiveCDCDLQGen != 1 {
		t.Errorf("unexpected generation counters after AdvanceEpoch: %+v", advanced)
	}

	e5Dir := filepath.Join(epochsRoot, "e0005")
	if info, err := os.Stat(e5Dir); err != nil || !info.IsDir() {
		t.Fatalf("expected epoch dir %q to exist: err=%v", e5Dir, err)
	}

	gotSentinel, err := os.ReadFile(e1Sentinel)
	if err != nil || string(gotSentinel) != string(sentinelPayload) {
		t.Errorf("prior epoch artifact altered: content=%q err=%v", gotSentinel, err)
	}
	for _, preserved := range []string{"e0002", "e0004", "e0009"} {
		if _, err := os.Stat(filepath.Join(epochsRoot, preserved)); err != nil {
			t.Errorf("expected %q to remain untouched: err=%v", preserved, err)
		}
	}
}

func TestEpochDirAndDLQPath_ValidAndInvalidCases(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "state")
	store, err := Open(stateDir)
	if err != nil {
		t.Fatalf("Open(%q) error = %v", stateDir, err)
	}
	defer func() { _ = store.Close() }()

	gotEpochDir, err := store.EpochDir(0, 1)
	if err != nil {
		t.Fatalf("EpochDir(0, 1) error = %v", err)
	}
	wantEpochDir := filepath.Join(stateDir, "pairs", "pair0", "epochs", "e0001")
	if gotEpochDir != wantEpochDir {
		t.Errorf("EpochDir(0, 1) = %q, want %q", gotEpochDir, wantEpochDir)
	}

	// Uninitialized pair defaults to epoch 1, gen 1 without writing to disk.
	gotBackfillDLQ, err := store.DLQPath(0, DLQPhaseBackfill)
	if err != nil {
		t.Fatalf("DLQPath(0, backfill) error = %v", err)
	}
	wantBackfillDLQ := filepath.Join(wantEpochDir, "dlq-backfill-g0001.jsonl")
	if gotBackfillDLQ != wantBackfillDLQ {
		t.Errorf("DLQPath(0, backfill) = %q, want %q", gotBackfillDLQ, wantBackfillDLQ)
	}

	gotCDCDLQ, err := store.DLQPath(0, DLQPhaseCDC)
	if err != nil {
		t.Fatalf("DLQPath(0, cdc) error = %v", err)
	}
	wantCDCDLQ := filepath.Join(wantEpochDir, "dlq-cdc-g0001.jsonl")
	if gotCDCDLQ != wantCDCDLQ {
		t.Errorf("DLQPath(0, cdc) = %q, want %q", gotCDCDLQ, wantCDCDLQ)
	}

	if _, err := os.Stat(stateDir); !os.IsNotExist(err) {
		t.Fatalf("EpochDir/DLQPath created %q on disk: err=%v", stateDir, err)
	}

	// Initializing epoch 1 then advancing epoch updates DLQPath to e0002.
	if _, err := store.EnsurePairEpoch(0); err != nil {
		t.Fatalf("EnsurePairEpoch(0) error = %v", err)
	}
	if _, err := store.AdvanceEpoch(0); err != nil {
		t.Fatalf("AdvanceEpoch(0) error = %v", err)
	}
	gotEpoch2DLQ, err := store.DLQPath(0, DLQPhaseBackfill)
	if err != nil {
		t.Fatalf("DLQPath(0, backfill) after AdvanceEpoch error = %v", err)
	}
	wantEpoch2DLQ := filepath.Join(stateDir, "pairs", "pair0", "epochs", "e0002", "dlq-backfill-g0001.jsonl")
	if gotEpoch2DLQ != wantEpoch2DLQ {
		t.Errorf("DLQPath(0, backfill) after AdvanceEpoch = %q, want %q", gotEpoch2DLQ, wantEpoch2DLQ)
	}

	// Invalid arguments fail closed.
	if _, err := store.EpochDir(-1, 1); err == nil {
		t.Errorf("EpochDir(-1, 1) error = nil, want error")
	}
	if _, err := store.EpochDir(0, 0); err == nil {
		t.Errorf("EpochDir(0, 0) error = nil, want error")
	}
	if _, err := store.DLQPath(-1, DLQPhaseBackfill); err == nil {
		t.Errorf("DLQPath(-1, backfill) error = nil, want error")
	}
	for _, badPhase := range []string{"", "BACKFILL", "initial", "../x"} {
		if _, err := store.DLQPath(0, badPhase); err == nil {
			t.Errorf("DLQPath(0, %q) error = nil, want error", badPhase)
		}
	}
}

func TestGuards_ReadOnlyClosedAndNilSafety(t *testing.T) {
	t.Run("read_only_store", func(t *testing.T) {
		stateDir := filepath.Join(t.TempDir(), "ro-state")
		store, err := Open(stateDir, WithReadOnly(true))
		if err != nil {
			t.Fatalf("Open error = %v", err)
		}
		defer func() { _ = store.Close() }()

		if _, err := store.EnsurePairEpoch(0); !errors.Is(err, ErrReadOnly) {
			t.Errorf("EnsurePairEpoch error = %v, want ErrReadOnly", err)
		}
		if err := store.RecordStep(0, "backfill", StepRecord{State: StepPending}); !errors.Is(err, ErrReadOnly) {
			t.Errorf("RecordStep error = %v, want ErrReadOnly", err)
		}
		if _, err := store.AdvanceEpoch(0); !errors.Is(err, ErrReadOnly) {
			t.Errorf("AdvanceEpoch error = %v, want ErrReadOnly", err)
		}
		// Read-only guard takes precedence over invalid arguments.
		if _, err := store.EnsurePairEpoch(-1); !errors.Is(err, ErrReadOnly) {
			t.Errorf("EnsurePairEpoch(-1) on read-only store error = %v, want ErrReadOnly", err)
		}
		if err := store.RecordStep(-1, "", StepRecord{}); !errors.Is(err, ErrReadOnly) {
			t.Errorf("RecordStep(-1, ...) on read-only store error = %v, want ErrReadOnly", err)
		}
		if _, err := store.AdvanceEpoch(-1); !errors.Is(err, ErrReadOnly) {
			t.Errorf("AdvanceEpoch(-1) on read-only store error = %v, want ErrReadOnly", err)
		}
		if _, err := os.Stat(stateDir); !os.IsNotExist(err) {
			t.Errorf("read-only store created %q on disk: err=%v", stateDir, err)
		}
	})

	t.Run("closed_store_and_precedence", func(t *testing.T) {
		for _, readOnly := range []bool{false, true} {
			stateDir := filepath.Join(t.TempDir(), "closed-state")
			store, err := Open(stateDir, WithReadOnly(readOnly))
			if err != nil {
				t.Fatalf("Open(readOnly=%v) error = %v", readOnly, err)
			}
			if err := store.Close(); err != nil {
				t.Fatalf("first Close() error = %v", err)
			}
			if err := store.Close(); err != nil {
				t.Fatalf("second Close() error = %v", err)
			}

			if _, err := store.EnsurePairEpoch(0); !errors.Is(err, ErrStoreClosed) {
				t.Errorf("EnsurePairEpoch (readOnly=%v) error = %v, want ErrStoreClosed", readOnly, err)
			}
			if err := store.RecordStep(0, "backfill", StepRecord{State: StepPending}); !errors.Is(err, ErrStoreClosed) {
				t.Errorf("RecordStep (readOnly=%v) error = %v, want ErrStoreClosed", readOnly, err)
			}
			if _, err := store.AdvanceEpoch(0); !errors.Is(err, ErrStoreClosed) {
				t.Errorf("AdvanceEpoch (readOnly=%v) error = %v, want ErrStoreClosed", readOnly, err)
			}
			if _, err := store.EpochDir(0, 1); !errors.Is(err, ErrStoreClosed) {
				t.Errorf("EpochDir (readOnly=%v) error = %v, want ErrStoreClosed", readOnly, err)
			}
			if _, err := store.DLQPath(0, DLQPhaseBackfill); !errors.Is(err, ErrStoreClosed) {
				t.Errorf("DLQPath (readOnly=%v) error = %v, want ErrStoreClosed", readOnly, err)
			}
			// Closed guard takes precedence over read-only and invalid arguments.
			if _, err := store.EnsurePairEpoch(-1); !errors.Is(err, ErrStoreClosed) {
				t.Errorf("EnsurePairEpoch(-1) (readOnly=%v) error = %v, want ErrStoreClosed", readOnly, err)
			}
			if err := store.RecordStep(-1, "", StepRecord{}); !errors.Is(err, ErrStoreClosed) {
				t.Errorf("RecordStep(-1, ...) (readOnly=%v) error = %v, want ErrStoreClosed", readOnly, err)
			}
			if _, err := store.AdvanceEpoch(-1); !errors.Is(err, ErrStoreClosed) {
				t.Errorf("AdvanceEpoch(-1) (readOnly=%v) error = %v, want ErrStoreClosed", readOnly, err)
			}
			if _, err := store.EpochDir(-1, 0); !errors.Is(err, ErrStoreClosed) {
				t.Errorf("EpochDir(-1, 0) (readOnly=%v) error = %v, want ErrStoreClosed", readOnly, err)
			}
			if _, err := store.DLQPath(-1, "invalid"); !errors.Is(err, ErrStoreClosed) {
				t.Errorf("DLQPath(-1, invalid) (readOnly=%v) error = %v, want ErrStoreClosed", readOnly, err)
			}
		}
	})

	t.Run("nil_store", func(t *testing.T) {
		var nilStore *StateStore
		if err := nilStore.Close(); err != nil {
			t.Errorf("nilStore.Close() error = %v, want nil", err)
		}
		if got := nilStore.StateDir(); got != "" {
			t.Errorf("nilStore.StateDir() = %q, want \"\"", got)
		}
		if nilStore.IsReadOnly() {
			t.Errorf("nilStore.IsReadOnly() = true, want false")
		}
		if m := nilStore.Manifest(); m.Pairs == nil || len(m.Pairs) != 0 {
			t.Errorf("nilStore.Manifest() = %+v, want empty non-nil Pairs", m)
		}
		if _, ok := nilStore.PairManifest(0); ok {
			t.Errorf("nilStore.PairManifest(0) ok = true, want false")
		}
		if _, err := nilStore.EnsurePairEpoch(0); !errors.Is(err, ErrStoreClosed) {
			t.Errorf("nilStore.EnsurePairEpoch error = %v, want ErrStoreClosed", err)
		}
		if err := nilStore.RecordStep(0, "backfill", StepRecord{State: StepPending}); !errors.Is(err, ErrStoreClosed) {
			t.Errorf("nilStore.RecordStep error = %v, want ErrStoreClosed", err)
		}
		if _, err := nilStore.AdvanceEpoch(0); !errors.Is(err, ErrStoreClosed) {
			t.Errorf("nilStore.AdvanceEpoch error = %v, want ErrStoreClosed", err)
		}
		if _, err := nilStore.EpochDir(0, 1); !errors.Is(err, ErrStoreClosed) {
			t.Errorf("nilStore.EpochDir error = %v, want ErrStoreClosed", err)
		}
		if _, err := nilStore.DLQPath(0, DLQPhaseBackfill); !errors.Is(err, ErrStoreClosed) {
			t.Errorf("nilStore.DLQPath error = %v, want ErrStoreClosed", err)
		}
	})
}

func TestPersistRollback_ManifestBlockedByDirectory(t *testing.T) {
	t.Run("ensure_pair_epoch_rollback", func(t *testing.T) {
		stateDir := t.TempDir()
		store, err := Open(stateDir)
		if err != nil {
			t.Fatalf("Open error = %v", err)
		}
		defer func() { _ = store.Close() }()

		if err := os.MkdirAll(filepath.Join(stateDir, ManifestFileName), DirPerm); err != nil {
			t.Fatalf("os.MkdirAll(manifest.json) error = %v", err)
		}

		if _, err := store.EnsurePairEpoch(0); err == nil {
			t.Fatalf("EnsurePairEpoch(0) error = nil, want error when manifest.json is blocked by directory")
		}
		if _, ok := store.PairManifest(0); ok {
			t.Errorf("PairManifest(0) ok = true after failed persist, want false")
		}
		if len(store.Manifest().Pairs) != 0 {
			t.Errorf("Manifest().Pairs = %+v, want empty after rollback", store.Manifest().Pairs)
		}
		assertNoTempFiles(t, stateDir)
	})

	t.Run("record_step_rollback", func(t *testing.T) {
		stateDir := t.TempDir()
		store, err := Open(stateDir)
		if err != nil {
			t.Fatalf("Open error = %v", err)
		}
		defer func() { _ = store.Close() }()

		if _, err := store.EnsurePairEpoch(0); err != nil {
			t.Fatalf("EnsurePairEpoch(0) error = %v", err)
		}
		before := store.Manifest()

		manifestPath := filepath.Join(stateDir, ManifestFileName)
		if err := os.Remove(manifestPath); err != nil {
			t.Fatalf("os.Remove(manifest.json) error = %v", err)
		}
		if err := os.MkdirAll(manifestPath, DirPerm); err != nil {
			t.Fatalf("os.MkdirAll(manifest.json) error = %v", err)
		}

		if err := store.RecordStep(0, "backfill", StepRecord{State: StepInProgress}); err == nil {
			t.Fatalf("RecordStep error = nil, want error when manifest.json is blocked by directory")
		}
		if diff := cmp.Diff(before, store.Manifest()); diff != "" {
			t.Errorf("Manifest() diverged after RecordStep failure (-want +got):\n%s", diff)
		}
		assertNoTempFiles(t, stateDir)
	})

	t.Run("advance_epoch_rollback", func(t *testing.T) {
		stateDir := t.TempDir()
		store, err := Open(stateDir)
		if err != nil {
			t.Fatalf("Open error = %v", err)
		}
		defer func() { _ = store.Close() }()

		if _, err := store.EnsurePairEpoch(0); err != nil {
			t.Fatalf("EnsurePairEpoch(0) error = %v", err)
		}
		if err := store.RecordStep(0, "backfill", StepRecord{State: StepCompleted}); err != nil {
			t.Fatalf("RecordStep error = %v", err)
		}
		before := store.Manifest()

		manifestPath := filepath.Join(stateDir, ManifestFileName)
		if err := os.Remove(manifestPath); err != nil {
			t.Fatalf("os.Remove(manifest.json) error = %v", err)
		}
		if err := os.MkdirAll(manifestPath, DirPerm); err != nil {
			t.Fatalf("os.MkdirAll(manifest.json) error = %v", err)
		}

		if _, err := store.AdvanceEpoch(0); err == nil {
			t.Fatalf("AdvanceEpoch error = nil, want error when manifest.json is blocked by directory")
		}
		if diff := cmp.Diff(before, store.Manifest()); diff != "" {
			t.Errorf("Manifest() diverged after AdvanceEpoch failure (-want +got):\n%s", diff)
		}
		assertNoTempFiles(t, stateDir)
	})
}

func TestDeepCopyIsolation(t *testing.T) {
	stateDir := t.TempDir()
	store, err := Open(stateDir)
	if err != nil {
		t.Fatalf("Open error = %v", err)
	}
	defer func() { _ = store.Close() }()

	if err := store.RecordStep(0, "backfill", StepRecord{State: StepCompleted}); err != nil {
		t.Fatalf("RecordStep error = %v", err)
	}

	m := store.Manifest()
	m.SchemaVersion = 99
	p0 := m.Pairs["pair0"]
	p0.ActiveEpoch = 99
	p0.Steps["injected"] = StepRecord{State: StepPending}
	m.Pairs["pair0"] = p0
	m.Pairs["pair99"] = PairManifest{ActiveEpoch: 5}

	pm, ok := store.PairManifest(0)
	if !ok {
		t.Fatalf("PairManifest(0) ok = false, want true")
	}
	pm.ActiveEpoch = 77
	pm.Steps["backfill"] = StepRecord{State: StepPending}
	pm.Steps["tampered"] = StepRecord{State: StepSkipped}

	gotManifest := store.Manifest()
	if gotManifest.SchemaVersion != ManifestSchemaVersion {
		t.Errorf("SchemaVersion = %d, want %d", gotManifest.SchemaVersion, ManifestSchemaVersion)
	}
	if _, exists := gotManifest.Pairs["pair99"]; exists {
		t.Errorf("external map mutation leaked pair99 into store")
	}
	gotPair := gotManifest.Pairs["pair0"]
	if gotPair.ActiveEpoch != 1 {
		t.Errorf("ActiveEpoch = %d, want 1", gotPair.ActiveEpoch)
	}
	if gotPair.Steps["backfill"].State != StepCompleted {
		t.Errorf("step backfill state = %q, want %q", gotPair.Steps["backfill"].State, StepCompleted)
	}
	if _, exists := gotPair.Steps["injected"]; exists {
		t.Errorf("external Steps mutation leaked injected step into store")
	}
	if _, exists := gotPair.Steps["tampered"]; exists {
		t.Errorf("external PairManifest mutation leaked tampered step into store")
	}
}

func TestStateStore_ConcurrentAccess(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "concurrent-state")
	store, err := Open(stateDir)
	if err != nil {
		t.Fatalf("Open error = %v", err)
	}

	const pairCount = 4
	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, pairCount*6)

	for p := range pairCount {
		wg.Add(1)
		go func(pairIndex int) {
			defer wg.Done()
			<-start
			if _, err := store.EnsurePairEpoch(pairIndex); err != nil {
				errs <- err
				return
			}
			if err := store.RecordStep(pairIndex, "backfill", StepRecord{State: StepInProgress}); err != nil {
				errs <- err
				return
			}
			if _, err := store.AdvanceEpoch(pairIndex); err != nil {
				errs <- err
				return
			}
			if err := store.RecordStep(pairIndex, "cdc", StepRecord{State: StepCompleted}); err != nil {
				errs <- err
				return
			}
		}(p)

		wg.Add(1)
		go func(pairIndex int) {
			defer wg.Done()
			<-start
			for range 10 {
				_ = store.Manifest()
				_, _ = store.PairManifest(pairIndex)
				if _, err := store.EpochDir(pairIndex, 1); err != nil {
					errs <- err
					return
				}
				if _, err := store.DLQPath(pairIndex, DLQPhaseCDC); err != nil {
					errs <- err
					return
				}
			}
		}(p)
	}

	close(start)
	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Errorf("concurrent store operation error = %v", err)
		}
	}

	finalManifest := store.Manifest()
	if err := store.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}

	reopened, err := Open(stateDir, WithReadOnly(true))
	if err != nil {
		t.Fatalf("reopen read-only error = %v", err)
	}
	defer func() { _ = reopened.Close() }()

	if diff := cmp.Diff(finalManifest, reopened.Manifest()); diff != "" {
		t.Errorf("persisted manifest mismatch after concurrent writes (-memory +disk):\n%s", diff)
	}
	for p := range pairCount {
		pm, ok := reopened.PairManifest(p)
		if !ok {
			t.Errorf("pair %d missing from reopened manifest", p)
			continue
		}
		if pm.ActiveEpoch < 2 {
			t.Errorf("pair %d ActiveEpoch = %d, want >= 2", p, pm.ActiveEpoch)
		}
		if pm.Steps["cdc"].State != StepCompleted {
			t.Errorf("pair %d cdc step = %+v, want completed", p, pm.Steps["cdc"])
		}
	}
	assertNoTempFiles(t, stateDir)
}

func TestDLQPath_UsesManifestActiveEpochAndDistinctGenerations(t *testing.T) {
	stateDir := t.TempDir()
	manifestJSON := `{
  "schemaVersion": 1,
  "pairs": {
    "pair0": {
      "activeEpoch": 3,
      "activeCheckpointGen": 4,
      "activeBackfillPlanGen": 1,
      "activeBackfillProgressGen": 1,
      "activeBackfillDLQGen": 2,
      "activeCDCDLQGen": 5,
      "epochResetCount": 2
    }
  }
}`
	if err := os.WriteFile(filepath.Join(stateDir, ManifestFileName), []byte(manifestJSON), FilePerm); err != nil {
		t.Fatalf("os.WriteFile(manifest.json) error = %v", err)
	}

	store, err := Open(stateDir, WithReadOnly(true))
	if err != nil {
		t.Fatalf("Open(%q, WithReadOnly(true)) error = %v", stateDir, err)
	}
	defer func() { _ = store.Close() }()

	gotBackfill, err := store.DLQPath(0, DLQPhaseBackfill)
	if err != nil {
		t.Fatalf("DLQPath(0, backfill) error = %v", err)
	}
	wantBackfill := filepath.Join(stateDir, "pairs", "pair0", "epochs", "e0003", "dlq-backfill-g0002.jsonl")
	if gotBackfill != wantBackfill {
		t.Errorf("DLQPath(0, backfill) = %q, want %q", gotBackfill, wantBackfill)
	}

	gotCDC, err := store.DLQPath(0, DLQPhaseCDC)
	if err != nil {
		t.Fatalf("DLQPath(0, cdc) error = %v", err)
	}
	wantCDC := filepath.Join(stateDir, "pairs", "pair0", "epochs", "e0003", "dlq-cdc-g0005.jsonl")
	if gotCDC != wantCDC {
		t.Errorf("DLQPath(0, cdc) = %q, want %q", gotCDC, wantCDC)
	}

	if _, err := os.Stat(filepath.Join(stateDir, "pairs")); !os.IsNotExist(err) {
		t.Errorf("read-only DLQPath created pairs directory: err=%v", err)
	}
}

func TestEnsurePairEpoch_RecreatesDeletedEpochDirWithoutRewritingManifest(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "state")
	store, err := Open(stateDir)
	if err != nil {
		t.Fatalf("Open(%q) error = %v", stateDir, err)
	}
	defer func() { _ = store.Close() }()

	if _, err := store.EnsurePairEpoch(0); err != nil {
		t.Fatalf("first EnsurePairEpoch(0) error = %v", err)
	}

	manifestPath := filepath.Join(stateDir, ManifestFileName)
	beforeBytes, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatalf("os.ReadFile(manifest.json) error = %v", err)
	}
	pastTime := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	if err := os.Chtimes(manifestPath, pastTime, pastTime); err != nil {
		t.Fatalf("os.Chtimes(manifest.json) error = %v", err)
	}

	epochDir := filepath.Join(stateDir, "pairs", "pair0", "epochs", "e0001")
	if err := os.Remove(epochDir); err != nil {
		t.Fatalf("os.Remove(%q) error = %v", epochDir, err)
	}

	if _, err := store.EnsurePairEpoch(0); err != nil {
		t.Fatalf("second EnsurePairEpoch(0) error = %v", err)
	}

	info, err := os.Stat(epochDir)
	if err != nil || !info.IsDir() {
		t.Fatalf("expected recreated epoch dir %q: info=%v err=%v", epochDir, info, err)
	}
	if enforcePOSIXPerms && info.Mode().Perm() != DirPerm {
		t.Errorf("recreated epoch dir mode = %#o, want %#o", info.Mode().Perm(), DirPerm)
	}

	afterInfo, err := os.Stat(manifestPath)
	if err != nil {
		t.Fatalf("os.Stat(manifest.json) error = %v", err)
	}
	if !afterInfo.ModTime().Equal(pastTime) {
		t.Errorf("manifest.json ModTime = %v, want %v (must not be rewritten)", afterInfo.ModTime(), pastTime)
	}
	afterBytes, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatalf("os.ReadFile(manifest.json) error = %v", err)
	}
	if string(afterBytes) != string(beforeBytes) {
		t.Errorf("manifest.json content changed after idempotent EnsurePairEpoch")
	}
}

func TestDirHierarchyTightening_POSIX(t *testing.T) {
	requirePOSIXPerms(t)

	chmodAll := func(t *testing.T, mode os.FileMode, dirs ...string) {
		t.Helper()
		for _, dir := range dirs {
			if err := os.Chmod(dir, mode); err != nil {
				t.Fatalf("os.Chmod(%q, %#o) error = %v", dir, mode, err)
			}
		}
	}

	assertPerm := func(t *testing.T, dir string, want os.FileMode) {
		t.Helper()
		info, err := os.Stat(dir)
		if err != nil {
			t.Fatalf("os.Stat(%q) error = %v", dir, err)
		}
		if got := info.Mode().Perm(); got != want {
			t.Errorf("dir %q mode = %#o, want %#o", dir, got, want)
		}
	}

	t.Run("ensure_pair_epoch_new_pair", func(t *testing.T) {
		parent := filepath.Join(t.TempDir(), "parent")
		stateDir := filepath.Join(parent, "state")
		pairsDir := filepath.Join(stateDir, "pairs")
		pairDir := filepath.Join(pairsDir, "pair0")
		epochsDir := filepath.Join(pairDir, "epochs")
		epochDir := filepath.Join(epochsDir, "e0001")

		if err := os.MkdirAll(epochDir, 0o755); err != nil {
			t.Fatalf("os.MkdirAll(%q) error = %v", epochDir, err)
		}
		chmodAll(t, 0o755, parent, stateDir, pairsDir, pairDir, epochsDir, epochDir)

		store, err := Open(stateDir)
		if err != nil {
			t.Fatalf("Open(%q) error = %v", stateDir, err)
		}
		defer func() { _ = store.Close() }()

		if _, err := store.EnsurePairEpoch(0); err != nil {
			t.Fatalf("EnsurePairEpoch(0) error = %v", err)
		}

		assertPerm(t, parent, 0o755)
		for _, dir := range []string{stateDir, pairsDir, pairDir, epochsDir, epochDir} {
			assertPerm(t, dir, DirPerm)
		}
	})

	t.Run("ensure_pair_epoch_existing_pair", func(t *testing.T) {
		parent := filepath.Join(t.TempDir(), "parent")
		stateDir := filepath.Join(parent, "state")
		if err := os.MkdirAll(parent, 0o755); err != nil {
			t.Fatalf("os.MkdirAll(%q) error = %v", parent, err)
		}

		store, err := Open(stateDir)
		if err != nil {
			t.Fatalf("Open(%q) error = %v", stateDir, err)
		}
		defer func() { _ = store.Close() }()

		if _, err := store.EnsurePairEpoch(0); err != nil {
			t.Fatalf("first EnsurePairEpoch(0) error = %v", err)
		}

		pairsDir := filepath.Join(stateDir, "pairs")
		pairDir := filepath.Join(pairsDir, "pair0")
		epochsDir := filepath.Join(pairDir, "epochs")
		epochDir := filepath.Join(epochsDir, "e0001")
		chmodAll(t, 0o755, parent, stateDir, pairsDir, pairDir, epochsDir, epochDir)

		if _, err := store.EnsurePairEpoch(0); err != nil {
			t.Fatalf("second EnsurePairEpoch(0) error = %v", err)
		}

		assertPerm(t, parent, 0o755)
		for _, dir := range []string{stateDir, pairsDir, pairDir, epochsDir, epochDir} {
			assertPerm(t, dir, DirPerm)
		}
	})

	t.Run("record_step_new_pair", func(t *testing.T) {
		parent := filepath.Join(t.TempDir(), "parent")
		stateDir := filepath.Join(parent, "state")
		pairsDir := filepath.Join(stateDir, "pairs")
		pairDir := filepath.Join(pairsDir, "pair0")
		epochsDir := filepath.Join(pairDir, "epochs")
		epochDir := filepath.Join(epochsDir, "e0001")

		if err := os.MkdirAll(epochDir, 0o755); err != nil {
			t.Fatalf("os.MkdirAll(%q) error = %v", epochDir, err)
		}
		chmodAll(t, 0o755, parent, stateDir, pairsDir, pairDir, epochsDir, epochDir)

		store, err := Open(stateDir)
		if err != nil {
			t.Fatalf("Open(%q) error = %v", stateDir, err)
		}
		defer func() { _ = store.Close() }()

		if err := store.RecordStep(0, "backfill", StepRecord{State: StepInProgress}); err != nil {
			t.Fatalf("RecordStep(0) error = %v", err)
		}

		assertPerm(t, parent, 0o755)
		for _, dir := range []string{stateDir, pairsDir, pairDir, epochsDir, epochDir} {
			assertPerm(t, dir, DirPerm)
		}
	})

	t.Run("advance_epoch", func(t *testing.T) {
		parent := filepath.Join(t.TempDir(), "parent")
		stateDir := filepath.Join(parent, "state")
		if err := os.MkdirAll(parent, 0o755); err != nil {
			t.Fatalf("os.MkdirAll(%q) error = %v", parent, err)
		}

		store, err := Open(stateDir)
		if err != nil {
			t.Fatalf("Open(%q) error = %v", stateDir, err)
		}
		defer func() { _ = store.Close() }()

		if _, err := store.EnsurePairEpoch(0); err != nil {
			t.Fatalf("EnsurePairEpoch(0) error = %v", err)
		}

		pairsDir := filepath.Join(stateDir, "pairs")
		pairDir := filepath.Join(pairsDir, "pair0")
		epochsDir := filepath.Join(pairDir, "epochs")
		e2Dir := filepath.Join(epochsDir, "e0002")
		chmodAll(t, 0o755, parent, stateDir, pairsDir, pairDir, epochsDir)

		if _, err := store.AdvanceEpoch(0); err != nil {
			t.Fatalf("AdvanceEpoch(0) error = %v", err)
		}

		assertPerm(t, parent, 0o755)
		for _, dir := range []string{stateDir, pairsDir, pairDir, epochsDir, e2Dir} {
			assertPerm(t, dir, DirPerm)
		}
	})
}

func TestOpen_SymlinkHandling(t *testing.T) {
	t.Run("manifest_valid_symlink_fails_closed", func(t *testing.T) {
		root := t.TempDir()
		realManifest := filepath.Join(root, "outside-manifest.json")
		if err := os.WriteFile(realManifest, []byte(`{"schemaVersion":1}`), FilePerm); err != nil {
			t.Fatalf("os.WriteFile error = %v", err)
		}
		stateDir := filepath.Join(root, "state")
		if err := os.MkdirAll(stateDir, DirPerm); err != nil {
			t.Fatalf("os.MkdirAll error = %v", err)
		}
		createTestSymlink(t, realManifest, filepath.Join(stateDir, ManifestFileName))

		for _, ro := range []bool{false, true} {
			if _, err := Open(stateDir, WithReadOnly(ro)); err == nil {
				t.Errorf("Open(manifestValidSymlink, readOnly=%v) error = nil, want error", ro)
			}
		}
	})

	t.Run("manifest_dangling_symlink_fails_closed", func(t *testing.T) {
		stateDir := t.TempDir()
		createTestSymlink(t, filepath.Join(stateDir, "missing.json"), filepath.Join(stateDir, ManifestFileName))

		for _, ro := range []bool{false, true} {
			if _, err := Open(stateDir, WithReadOnly(ro)); err == nil {
				t.Errorf("Open(manifestDanglingSymlink, readOnly=%v) error = nil, want error", ro)
			}
		}
	})

	t.Run("state_dir_dangling_symlink_fails_closed", func(t *testing.T) {
		root := t.TempDir()
		stateLink := filepath.Join(root, "dangling-state")
		createTestSymlink(t, filepath.Join(root, "missing-target"), stateLink)

		for _, ro := range []bool{false, true} {
			if _, err := Open(stateLink, WithReadOnly(ro)); err == nil {
				t.Errorf("Open(danglingStateDir, readOnly=%v) error = nil, want error", ro)
			}
		}
	})

	t.Run("state_dir_symlink_loop_fails_closed", func(t *testing.T) {
		root := t.TempDir()
		linkA := filepath.Join(root, "loop-a")
		linkB := filepath.Join(root, "loop-b")
		createTestSymlink(t, linkB, linkA)
		createTestSymlink(t, linkA, linkB)

		for _, ro := range []bool{false, true} {
			if _, err := Open(linkA, WithReadOnly(ro)); err == nil {
				t.Errorf("Open(symlinkLoopStateDir, readOnly=%v) error = nil, want error", ro)
			}
		}
	})

	t.Run("state_dir_valid_symlink_to_dir_succeeds", func(t *testing.T) {
		root := t.TempDir()
		realStateDir := filepath.Join(root, "real-state")
		if err := os.MkdirAll(realStateDir, DirPerm); err != nil {
			t.Fatalf("os.MkdirAll error = %v", err)
		}
		stateLink := filepath.Join(root, "state-link")
		createTestSymlink(t, realStateDir, stateLink)

		store, err := Open(stateLink)
		if err != nil {
			t.Fatalf("Open(validStateDirSymlink) error = %v, want nil", err)
		}
		if _, err := store.EnsurePairEpoch(0); err != nil {
			_ = store.Close()
			t.Fatalf("EnsurePairEpoch(0) via symlinked stateDir error = %v", err)
		}
		if err := store.Close(); err != nil {
			t.Fatalf("Close() error = %v", err)
		}

		reopened, err := Open(stateLink, WithReadOnly(true))
		if err != nil {
			t.Fatalf("reopen read-only via symlinked stateDir error = %v", err)
		}
		defer func() { _ = reopened.Close() }()

		pm, ok := reopened.PairManifest(0)
		if !ok || pm.ActiveEpoch != 1 {
			t.Errorf("reopened PairManifest(0) = (%+v, %v), want ActiveEpoch=1, ok=true", pm, ok)
		}
	})
}

func TestAdvanceEpoch_EdgeCases(t *testing.T) {
	t.Run("consecutive_advances_increment_reset_count", func(t *testing.T) {
		stateDir := filepath.Join(t.TempDir(), "state")
		store, err := Open(stateDir)
		if err != nil {
			t.Fatalf("Open(%q) error = %v", stateDir, err)
		}
		defer func() { _ = store.Close() }()

		if _, err := store.EnsurePairEpoch(0); err != nil {
			t.Fatalf("EnsurePairEpoch(0) error = %v", err)
		}

		first, err := store.AdvanceEpoch(0)
		if err != nil {
			t.Fatalf("first AdvanceEpoch(0) error = %v", err)
		}
		if first.ActiveEpoch != 2 || first.EpochResetCount != 1 {
			t.Errorf("first AdvanceEpoch(0) = (epoch=%d, resets=%d), want (2, 1)", first.ActiveEpoch, first.EpochResetCount)
		}

		second, err := store.AdvanceEpoch(0)
		if err != nil {
			t.Fatalf("second AdvanceEpoch(0) error = %v", err)
		}
		if second.ActiveEpoch != 3 || second.EpochResetCount != 2 {
			t.Errorf("second AdvanceEpoch(0) = (epoch=%d, resets=%d), want (3, 2)", second.ActiveEpoch, second.EpochResetCount)
		}
	})

	t.Run("epochs_path_is_regular_file_fails_closed", func(t *testing.T) {
		stateDir := t.TempDir()
		store, err := Open(stateDir)
		if err != nil {
			t.Fatalf("Open(%q) error = %v", stateDir, err)
		}
		defer func() { _ = store.Close() }()

		pairDir := filepath.Join(stateDir, "pairs", "pair0")
		if err := os.MkdirAll(pairDir, DirPerm); err != nil {
			t.Fatalf("os.MkdirAll(%q) error = %v", pairDir, err)
		}
		if err := os.WriteFile(filepath.Join(pairDir, "epochs"), []byte("not-a-dir"), FilePerm); err != nil {
			t.Fatalf("os.WriteFile(epochs) error = %v", err)
		}

		before := store.Manifest()
		if _, err := store.AdvanceEpoch(0); err == nil {
			t.Fatalf("AdvanceEpoch(0) error = nil, want error when epochs path is a regular file")
		}
		if diff := cmp.Diff(before, store.Manifest()); diff != "" {
			t.Errorf("Manifest() mutated after AdvanceEpoch error (-want +got):\n%s", diff)
		}
	})

	t.Run("max_int_epoch_overflow_fails_closed", func(t *testing.T) {
		stateDir := t.TempDir()
		manifestJSON := fmt.Sprintf(
			`{"schemaVersion":1,"pairs":{"pair0":{"activeEpoch":%d,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":1}}}`,
			math.MaxInt,
		)
		if err := os.WriteFile(filepath.Join(stateDir, ManifestFileName), []byte(manifestJSON), FilePerm); err != nil {
			t.Fatalf("os.WriteFile(manifest.json) error = %v", err)
		}

		store, err := Open(stateDir)
		if err != nil {
			t.Fatalf("Open(%q) error = %v", stateDir, err)
		}
		defer func() { _ = store.Close() }()

		before := store.Manifest()
		if _, err := store.AdvanceEpoch(0); err == nil {
			t.Fatalf("AdvanceEpoch(0) at math.MaxInt error = nil, want overflow error")
		}
		if diff := cmp.Diff(before, store.Manifest()); diff != "" {
			t.Errorf("Manifest() mutated on epoch overflow (-want +got):\n%s", diff)
		}
	})

	t.Run("max_int_reset_count_overflow_fails_closed", func(t *testing.T) {
		stateDir := t.TempDir()
		manifestJSON := fmt.Sprintf(
			`{"schemaVersion":1,"pairs":{"pair0":{"activeEpoch":1,"activeBackfillProgressGen":1,"activeBackfillDLQGen":1,"activeCDCDLQGen":1,"epochResetCount":%d}}}`,
			math.MaxInt,
		)
		if err := os.WriteFile(filepath.Join(stateDir, ManifestFileName), []byte(manifestJSON), FilePerm); err != nil {
			t.Fatalf("os.WriteFile(manifest.json) error = %v", err)
		}

		store, err := Open(stateDir)
		if err != nil {
			t.Fatalf("Open(%q) error = %v", stateDir, err)
		}
		defer func() { _ = store.Close() }()

		before := store.Manifest()
		if _, err := store.AdvanceEpoch(0); err == nil {
			t.Fatalf("AdvanceEpoch(0) with math.MaxInt epochResetCount error = nil, want overflow error")
		}
		if diff := cmp.Diff(before, store.Manifest()); diff != "" {
			t.Errorf("Manifest() mutated on reset count overflow (-want +got):\n%s", diff)
		}
	})
}
