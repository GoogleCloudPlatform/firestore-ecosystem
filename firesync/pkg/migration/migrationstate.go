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
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/state"
)

// Status enum constants for Initial Migration State
const (
	StatusInProgress            = "inprogress"
	StatusCompleted             = "completed"
	StatusCompletedWithFailures = "completed_with_failures"
	StatusSkipped               = "skipped"
)

// InitialMigrationState represents the completion state of the initial migration phase
type InitialMigrationState struct {
	Status      string    `json:"status"`
	CompletedAt time.Time `json:"completedAt,omitempty"`
	FailedCount int64     `json:"failedCount,omitempty"`
}

// IsCompleted helper returns whether the initial migration is finished (regardless of failures)
func (s *InitialMigrationState) IsCompleted() bool {
	return s != nil && (s.Status == StatusCompleted || s.Status == StatusCompletedWithFailures || s.Status == StatusSkipped)
}

// LoadInitialMigrationState loads the initial migration state from a file
func LoadInitialMigrationState(filePath string) (*InitialMigrationState, error) {
	if _, err := os.Stat(filePath); os.IsNotExist(err) {
		return nil, nil
	}

	data, err := os.ReadFile(filePath)
	if err != nil {
		return nil, fmt.Errorf("failed to read initial migration state file: %w", err)
	}

	var migState InitialMigrationState
	if err := json.Unmarshal(data, &migState); err != nil {
		return nil, fmt.Errorf("failed to parse initial migration state: %w", err)
	}

	return &migState, nil
}

// SaveInitialMigrationState saves the initial migration state to a file
func SaveInitialMigrationState(filePath string, status string, failedCount int64) error {
	if err := state.EnsureDir(filepath.Dir(filePath)); err != nil {
		return err
	}

	migState := InitialMigrationState{
		Status:      status,
		FailedCount: failedCount,
	}
	if status == StatusCompleted || status == StatusCompletedWithFailures {
		migState.CompletedAt = time.Now()
	}

	data, err := json.MarshalIndent(migState, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal initial migration state: %w", err)
	}

	return writeAtomic(filePath, data, 0644)
}

// writeAtomic writes data to a temporary file and atomically renames it to destination, preventing corruption on crashes.
func writeAtomic(filePath string, data []byte, perm os.FileMode) error {
	tmpPath := filePath + ".tmp"
	if err := os.WriteFile(tmpPath, data, perm); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, filePath); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}

// DeleteInitialMigrationState deletes the initial migration state file
func DeleteInitialMigrationState(filePath string) error {
	if _, err := os.Stat(filePath); os.IsNotExist(err) {
		return nil
	}
	if err := os.Remove(filePath); err != nil {
		return fmt.Errorf("failed to delete initial migration state file: %w", err)
	}
	return nil
}
