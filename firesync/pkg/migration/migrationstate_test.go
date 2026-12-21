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

package migration

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestLoadNonExistentMigrationStateReturnsNil(t *testing.T) {
	tmpDir := t.TempDir()
	stateFilePath := filepath.Join(tmpDir, "initialMigrationState-test.json")

	state, err := LoadInitialMigrationState(stateFilePath)
	if err != nil {
		t.Fatalf("unexpected error loading non-existent state: %v", err)
	}
	if state != nil {
		t.Errorf("expected state to be nil, got %v", state)
	}
}

func TestSaveAndLoadInProgressMigrationState(t *testing.T) {
	tmpDir := t.TempDir()
	stateFilePath := filepath.Join(tmpDir, "initialMigrationState-test.json")

	err := SaveInitialMigrationState(stateFilePath, StatusInProgress, 0)
	if err != nil {
		t.Fatalf("failed to save inprogress state: %v", err)
	}

	state, err := LoadInitialMigrationState(stateFilePath)
	if err != nil {
		t.Fatalf("failed to load inprogress state: %v", err)
	}
	if state.IsCompleted() {
		t.Errorf("expected IsCompleted to be false")
	}
	if state.Status != StatusInProgress {
		t.Errorf("expected Status to be StatusInProgress, got %q", state.Status)
	}
	if state.FailedCount != 0 {
		t.Errorf("expected FailedCount to be 0, got %d", state.FailedCount)
	}
	if !state.CompletedAt.IsZero() {
		t.Errorf("expected CompletedAt to be zero for inprogress state")
	}
}

func TestSaveAndLoadCompletedMigrationStateWithoutFailures(t *testing.T) {
	tmpDir := t.TempDir()
	stateFilePath := filepath.Join(tmpDir, "initialMigrationState-test.json")

	err := SaveInitialMigrationState(stateFilePath, StatusCompleted, 0)
	if err != nil {
		t.Fatalf("failed to save completed state: %v", err)
	}

	state, err := LoadInitialMigrationState(stateFilePath)
	if err != nil {
		t.Fatalf("failed to load completed state: %v", err)
	}
	if !state.IsCompleted() {
		t.Errorf("expected IsCompleted to be true")
	}
	if state.Status != StatusCompleted {
		t.Errorf("expected Status to be StatusCompleted, got %q", state.Status)
	}
	if state.FailedCount != 0 {
		t.Errorf("expected FailedCount to be 0, got %d", state.FailedCount)
	}
	if state.CompletedAt.IsZero() {
		t.Errorf("expected CompletedAt to be non-zero for completed state")
	}
}

func TestSaveAndLoadCompletedMigrationStateWithFailures(t *testing.T) {
	tmpDir := t.TempDir()
	stateFilePath := filepath.Join(tmpDir, "initialMigrationState-test.json")

	err := SaveInitialMigrationState(stateFilePath, StatusCompletedWithFailures, 42)
	if err != nil {
		t.Fatalf("failed to save completed with failures state: %v", err)
	}

	state, err := LoadInitialMigrationState(stateFilePath)
	if err != nil {
		t.Fatalf("failed to load completed with failures state: %v", err)
	}
	if !state.IsCompleted() {
		t.Errorf("expected IsCompleted to be true")
	}
	if state.Status != StatusCompletedWithFailures {
		t.Errorf("expected Status to be StatusCompletedWithFailures, got %q", state.Status)
	}
	if state.FailedCount != 42 {
		t.Errorf("expected FailedCount to be 42, got %d", state.FailedCount)
	}
	if state.CompletedAt.IsZero() {
		t.Errorf("expected CompletedAt to be non-zero for completed state")
	}
}

func TestSaveAndLoadSkippedMigrationState(t *testing.T) {
	tmpDir := t.TempDir()
	stateFilePath := filepath.Join(tmpDir, "initialMigrationState-test.json")

	err := SaveInitialMigrationState(stateFilePath, StatusSkipped, 0)
	if err != nil {
		t.Fatalf("failed to save skipped state: %v", err)
	}

	state, err := LoadInitialMigrationState(stateFilePath)
	if err != nil {
		t.Fatalf("failed to load skipped state: %v", err)
	}
	if !state.IsCompleted() {
		t.Errorf("expected IsCompleted to be true for skipped state")
	}
	if state.Status != StatusSkipped {
		t.Errorf("expected Status to be StatusSkipped, got %q", state.Status)
	}
}

func TestDeleteNonExistentMigrationStateFile(t *testing.T) {
	tmpDir := t.TempDir()
	nonExistentPath := filepath.Join(tmpDir, "does-not-exist.json")

	err := DeleteInitialMigrationState(nonExistentPath)
	if err != nil {
		t.Errorf("unexpected error deleting non-existent file: %v", err)
	}
}

func TestDeleteExistingMigrationStateFile(t *testing.T) {
	tmpDir := t.TempDir()
	stateFilePath := filepath.Join(tmpDir, "initialMigrationState-test.json")

	err := SaveInitialMigrationState(stateFilePath, StatusCompleted, 0)
	if err != nil {
		t.Fatalf("failed to save state file: %v", err)
	}

	err = DeleteInitialMigrationState(stateFilePath)
	if err != nil {
		t.Fatalf("failed to delete existing state file: %v", err)
	}
	if _, err := os.Stat(stateFilePath); !os.IsNotExist(err) {
		t.Errorf("expected state file to be deleted from disk, but it still exists")
	}
}

func TestSaveInitialMigrationState_CreatesMissingParentDirOwnerOnly(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "nested", DefaultStateDir)
	stateFilePath := filepath.Join(stateDir, "initialMigrationState-global.json")

	if err := SaveInitialMigrationState(stateFilePath, StatusCompleted, 0); err != nil {
		t.Fatalf("SaveInitialMigrationState(%q) error = %v", stateFilePath, err)
	}

	info, err := os.Stat(stateDir)
	if err != nil {
		t.Fatalf("os.Stat(%q) error = %v", stateDir, err)
	}
	if !info.IsDir() {
		t.Fatalf("%q is not a directory", stateDir)
	}
	if runtime.GOOS != "windows" {
		if gotPerm := info.Mode().Perm(); gotPerm != 0o700 {
			t.Errorf("state dir mode = %#o, want 0700", gotPerm)
		}
	}

	state, err := LoadInitialMigrationState(stateFilePath)
	if err != nil {
		t.Fatalf("LoadInitialMigrationState(%q) error = %v", stateFilePath, err)
	}
	if state == nil || state.Status != StatusCompleted {
		t.Errorf("LoadInitialMigrationState(%q) = %+v, want status %q", stateFilePath, state, StatusCompleted)
	}
}
