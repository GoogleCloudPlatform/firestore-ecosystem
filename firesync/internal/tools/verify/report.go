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

package verify

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/state"
)

// DefaultOutputSubdir is the subdirectory under stateDir where verification reports are written.
const DefaultOutputSubdir = "verify"

// DefaultOutputDir is the fallback base directory used when no stateDir or OutputDir is supplied.
var DefaultOutputDir = filepath.Join(state.DefaultStateDir, DefaultOutputSubdir)

const (
	dirPerm  os.FileMode = 0o700 // rwx------
	filePerm os.FileMode = 0o600 // rw-------
)

// ReportWriter persists verification reports under:
//
//	<stateDir>/verify/<runID>/
//	  ├── validation_summary.json
//	  └── collection_stats.jsonl
type ReportWriter struct {
	runDir string
}

// NewReportWriter creates a ReportWriter rooted at <baseDir>/<runID> (defaulting to DefaultOutputDir).
func NewReportWriter(baseDir, runID string) (*ReportWriter, error) {
	if strings.TrimSpace(baseDir) == "" {
		baseDir = DefaultOutputDir
	}
	if strings.TrimSpace(runID) == "" {
		return nil, fmt.Errorf("runID must not be empty")
	}

	runDir := filepath.Join(baseDir, sanitizePathComponent(runID))
	err := os.MkdirAll(runDir, dirPerm)
	if err != nil {
		return nil, fmt.Errorf("failed to create verification output directory %s: %w", runDir, err)
	}

	return &ReportWriter{runDir: runDir}, nil
}

// RunDir returns the root directory path for this verification run.
func (w *ReportWriter) RunDir() string {
	return w.runDir
}

// WriteCollectionStats writes one JSON object per collection to collection_stats.jsonl.
func (w *ReportWriter) WriteCollectionStats(stats []CollectionStat) error {
	return writeJSONLFile(filepath.Join(w.runDir, "collection_stats.jsonl"), stats)
}

// WriteSummary atomically writes validation_summary.json.
func (w *ReportWriter) WriteSummary(summary *ValidationSummary) error {
	data, err := json.MarshalIndent(summary, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal validation_summary.json: %w", err)
	}
	data = append(data, '\n')
	return writeFileAtomic(filepath.Join(w.runDir, "validation_summary.json"), data, filePerm)
}

func writeJSONLFile[T any](path string, items []T) error {
	var buf bytes.Buffer
	for _, item := range items {
		line, err := json.Marshal(item)
		if err != nil {
			return fmt.Errorf("failed to marshal JSONL record for %s: %w", filepath.Base(path), err)
		}
		buf.Write(line)
		buf.WriteByte('\n')
	}
	return writeFileAtomic(path, buf.Bytes(), filePerm)
}

func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return fmt.Errorf("failed to create temp file in %s: %w", dir, err)
	}
	tmpPath := tmp.Name()
	success := false
	defer func() {
		if !success {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("failed to write temp file %s: %w", tmpPath, err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("failed to fsync temp file %s: %w", tmpPath, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("failed to close temp file %s: %w", tmpPath, err)
	}
	if err := os.Chmod(tmpPath, perm); err != nil {
		return fmt.Errorf("failed to chmod temp file %s: %w", tmpPath, err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("failed to rename %s to %s: %w", tmpPath, path, err)
	}
	success = true
	return nil
}

func sanitizePathComponent(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	out := b.String()
	if out == "" || out == "." || out == ".." {
		return "run"
	}
	return out
}
