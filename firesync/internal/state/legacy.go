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
	"os"
	"path/filepath"
	"sort"
	"strings"
)

const maxReportedLegacyFiles = 10

// ErrLegacyStateDetected indicates that v0.1.0 migration state files are still
// present in the working directory while the configured state directory has not
// yet been initialized.
var ErrLegacyStateDetected = errors.New("legacy firesync state files detected in working directory")

type legacyFilePattern struct {
	prefix string
	ext    string
}

var legacyFilePatterns = []legacyFilePattern{
	{prefix: "resumeToken-", ext: ".json"},
	{prefix: "initialMigrationState-", ext: ".json"},
	{prefix: "backfillCheckpoint-", ext: ".json"},
	{prefix: "dlq-", ext: ".jsonl"},
}

// CheckLegacyRootState inspects workDir and stateDir read-only and returns a
// wrapped ErrLegacyStateDetected if legacy v0.1.0 migration state files exist
// in workDir while stateDir points to a different, uninitialized directory.
func CheckLegacyRootState(workDir, stateDir string) error {
	if strings.TrimSpace(workDir) == "" {
		workDir = "."
	}

	resolvedStateDir := ResolveDir(stateDir)
	effectiveStateDir := resolvedStateDir
	if !filepath.IsAbs(resolvedStateDir) {
		effectiveStateDir = filepath.Join(workDir, resolvedStateDir)
	}

	workInfo, workErr := os.Stat(workDir)
	stateInfo, stateErr := os.Stat(effectiveStateDir)
	if isSameDir(workDir, effectiveStateDir, workInfo, workErr, stateInfo, stateErr) {
		return nil
	}

	if stateErr == nil {
		if !stateInfo.IsDir() {
			return fmt.Errorf("state directory path %q is not a directory", effectiveStateDir)
		}
		stateEntries, err := os.ReadDir(effectiveStateDir)
		if err != nil {
			return fmt.Errorf("failed to inspect state directory %q: %w", effectiveStateDir, err)
		}
		for _, entry := range stateEntries {
			if entry.Type().IsRegular() && isMigrationStateFile(entry.Name()) {
				return nil
			}
		}
	} else if errors.Is(stateErr, os.ErrNotExist) {
		if err := validateMissingStateDirAncestors(effectiveStateDir); err != nil {
			return err
		}
	} else {
		return fmt.Errorf("failed to inspect state directory %q: %w", effectiveStateDir, stateErr)
	}

	workEntries, err := os.ReadDir(workDir)
	if err != nil {
		return fmt.Errorf("failed to inspect working directory %q: %w", workDir, err)
	}

	var found []string
	for _, entry := range workEntries {
		if entry.Type().IsRegular() && isMigrationStateFile(entry.Name()) {
			found = append(found, entry.Name())
		}
	}
	if len(found) == 0 {
		return nil
	}

	sort.Strings(found)
	return fmt.Errorf(
		"%w: found %s; move them into %q (with FireSync stopped) or set \"stateDir\": \".\" in your config file to resume a v0.1.0 migration",
		ErrLegacyStateDetected,
		formatLegacyFileList(found),
		resolvedStateDir,
	)
}

func validateMissingStateDirAncestors(effectiveStateDir string) error {
	for parent := filepath.Dir(effectiveStateDir); parent != effectiveStateDir; {
		info, err := os.Stat(parent)
		if err == nil {
			if !info.IsDir() {
				return fmt.Errorf("state directory path %q has non-directory parent %q", effectiveStateDir, parent)
			}
			return nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("failed to inspect state directory %q: %w", effectiveStateDir, err)
		}
		next := filepath.Dir(parent)
		if next == parent {
			return nil
		}
		parent = next
	}
	return nil
}

func isSameDir(workDir, effectiveStateDir string, workInfo os.FileInfo, workErr error, stateInfo os.FileInfo, stateErr error) bool {
	if workErr == nil && stateErr == nil {
		return os.SameFile(workInfo, stateInfo)
	}
	absWork, errWork := filepath.Abs(workDir)
	absState, errState := filepath.Abs(effectiveStateDir)
	if errWork == nil && errState == nil {
		return filepath.Clean(absWork) == filepath.Clean(absState)
	}
	return filepath.Clean(workDir) == filepath.Clean(effectiveStateDir)
}

func isMigrationStateFile(name string) bool {
	for _, p := range legacyFilePatterns {
		rest, ok := strings.CutPrefix(name, p.prefix)
		if !ok {
			continue
		}
		idx := strings.LastIndex(rest, p.ext)
		if idx <= 0 {
			continue
		}
		after := rest[idx+len(p.ext):]
		if after == "" || (strings.HasPrefix(after, ".") && len(after) > 1) {
			return true
		}
	}
	return false
}

func formatLegacyFileList(files []string) string {
	if len(files) <= maxReportedLegacyFiles {
		return strings.Join(files, ", ")
	}
	return fmt.Sprintf("%s (and %d more)", strings.Join(files[:maxReportedLegacyFiles], ", "), len(files)-maxReportedLegacyFiles)
}
