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

// Package state defines shared state directory constants, legacy root-state
// upgrade checks, and helpers for FireSync runtime state files (checkpoints,
// resume tokens, initial migration state, dead letter queues, telemetry metrics,
// and the advisory directory lock).
package state

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

const (
	// DefaultStateDir is the default hidden directory used for FireSync runtime
	// state files.
	DefaultStateDir = ".firesync"

	// DefaultMetricsFileName is the default JSON status snapshot filename
	// written inside the state directory on non-dry-run runs.
	DefaultMetricsFileName = "metrics.json"

	// DirPerm is the owner-only permission mode applied when creating state
	// directories.
	DirPerm os.FileMode = 0o700
)

// ErrEmptyDir indicates that a state directory path was empty or whitespace-only.
var ErrEmptyDir = errors.New("state directory path must not be empty")

// CleanDir validates that dir is non-blank and returns filepath.Clean(dir).
// Blankness is checked with strings.TrimSpace, while non-blank paths are passed
// verbatim to filepath.Clean so significant leading or trailing whitespace in
// directory names is preserved consistently across config loading, legacy state
// checks, and migrator state paths.
func CleanDir(dir string) (string, error) {
	if strings.TrimSpace(dir) == "" {
		return "", ErrEmptyDir
	}
	return filepath.Clean(dir), nil
}

// ResolveDir returns CleanDir(dir), falling back to DefaultStateDir when dir is
// empty or whitespace-only.
func ResolveDir(dir string) string {
	cleaned, err := CleanDir(dir)
	if err != nil {
		return DefaultStateDir
	}
	return cleaned
}

// EnsureDir creates dir (and any missing parents) with DirPerm and verifies
// that the resulting path is a directory. It does not alter permissions on
// pre-existing directories (such as "." or externally provisioned mount points).
func EnsureDir(dir string) error {
	if strings.TrimSpace(dir) == "" {
		return ErrEmptyDir
	}
	if err := os.MkdirAll(dir, DirPerm); err != nil {
		return fmt.Errorf("create state directory %q: %w", dir, err)
	}
	info, err := os.Stat(dir)
	if err != nil {
		return fmt.Errorf("stat state directory %q: %w", dir, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("state directory path %q is not a directory", dir)
	}
	return nil
}
