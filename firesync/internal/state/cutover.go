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

// ErrLegacyStateDetected indicates legacy working-directory state files were found before
// the epoch-scoped state directory was initialized.
var ErrLegacyStateDetected = errors.New("legacy firesync state files detected in working directory")

// LegacyStateReport describes the outcome of a read-only cutover inspection.
type LegacyStateReport struct {
	WorkDir             string
	StateDir            string
	StateDirInitialized bool
	// LegacyFiles lists lexicographically sorted basenames of detected legacy state
	// files relative to WorkDir.
	LegacyFiles []string
}

var legacyFilePatterns = []string{
	"resumeToken-*.json*",
	"initialMigrationState-*.json*",
	"backfillCheckpoint-*.json*",
	"dlq-*.jsonl*",
}

// CheckCleanCutover verifies that an uninitialized FireSync state directory is not starting
// alongside legacy working-directory state files. It performs strictly read-only filesystem
// inspections and never reads or leaks file contents.
func CheckCleanCutover(workDir, stateDir string) (*LegacyStateReport, error) {
	if strings.TrimSpace(workDir) == "" {
		workDir = "."
	}
	workDir = filepath.Clean(workDir)

	if strings.TrimSpace(stateDir) == "" {
		stateDir = DefaultStateDir
	}
	var resolvedStateDir string
	if filepath.IsAbs(stateDir) {
		resolvedStateDir = filepath.Clean(stateDir)
	} else {
		resolvedStateDir = filepath.Join(workDir, stateDir)
	}

	initialized, err := inspectStateDirInit(resolvedStateDir)
	if err != nil {
		return nil, err
	}
	if initialized {
		return &LegacyStateReport{
			WorkDir:             workDir,
			StateDir:            resolvedStateDir,
			StateDirInitialized: true,
		}, nil
	}

	entries, err := os.ReadDir(workDir)
	if err != nil {
		return nil, fmt.Errorf("read working directory %q: %w", workDir, err)
	}

	var legacyFiles []string
	for _, entry := range entries {
		if !entry.Type().IsRegular() {
			continue
		}
		name := entry.Name()
		if name == LockFileName {
			continue
		}
		if isLegacyStateFileName(name) {
			legacyFiles = append(legacyFiles, name)
		}
	}
	sort.Strings(legacyFiles)

	report := &LegacyStateReport{
		WorkDir:             workDir,
		StateDir:            resolvedStateDir,
		StateDirInitialized: false,
		LegacyFiles:         legacyFiles,
	}
	if len(legacyFiles) > 0 {
		return report, fmt.Errorf(
			"%w: found %s in %q; remove or archive legacy state files before initializing %q",
			ErrLegacyStateDetected,
			strings.Join(legacyFiles, ", "),
			workDir,
			resolvedStateDir,
		)
	}

	return report, nil
}

func inspectStateDirInit(resolvedStateDir string) (bool, error) {
	exists, err := stateDirExists(resolvedStateDir)
	if err != nil {
		return false, err
	}
	if !exists {
		return false, nil
	}

	hasManifest := false
	manifestPath := filepath.Join(resolvedStateDir, ManifestFileName)
	mInfo, err := os.Lstat(manifestPath)
	if err != nil {
		if !os.IsNotExist(err) {
			return false, fmt.Errorf("lstat manifest file %q: %w", manifestPath, err)
		}
	} else {
		if !mInfo.Mode().IsRegular() {
			return false, fmt.Errorf("manifest path %q is not a regular file", manifestPath)
		}
		hasManifest = true
	}

	hasPairs := false
	pairsPath := filepath.Join(resolvedStateDir, pairsDirName)
	pInfo, err := os.Lstat(pairsPath)
	if err != nil {
		if !os.IsNotExist(err) {
			return false, fmt.Errorf("lstat pairs directory %q: %w", pairsPath, err)
		}
	} else {
		if pInfo.Mode()&os.ModeSymlink != 0 || !pInfo.IsDir() {
			return false, fmt.Errorf("pairs path %q is not a directory", pairsPath)
		}
		hasPairs = true
	}

	return hasManifest || hasPairs, nil
}

func isLegacyStateFileName(name string) bool {
	for _, pattern := range legacyFilePatterns {
		matched, err := filepath.Match(pattern, name)
		if err == nil && matched {
			return true
		}
	}
	return false
}
