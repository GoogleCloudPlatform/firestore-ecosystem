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

// Package atomicfile provides crash-safe, owner-restricted atomic file writes
// (replace and exclusive-create) shared across `firesync assess` packages.
package atomicfile

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// WriteReplace writes data to a temporary file in path's parent directory with perm,
// fsyncs it, and atomically replaces path via os.Rename.
func WriteReplace(path string, data []byte, perm os.FileMode) error {
	clean, dir, err := prepareParentDir(path)
	if err != nil {
		return err
	}
	tmpPath, err := writeTemp(dir, data, perm)
	if err != nil {
		return err
	}
	if err := os.Rename(tmpPath, clean); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}

// WriteExclusive writes data to a temporary file in path's parent directory with perm,
// fsyncs it, and publishes it to path without overwriting an existing file. It prefers
// os.Link (atomic and exclusive on POSIX and NTFS) and falls back to O_CREATE|O_EXCL
// when hard links are disallowed on the target filesystem. Returns an error wrapping
// os.ErrExist if path already exists.
func WriteExclusive(path string, data []byte, perm os.FileMode) error {
	clean, dir, err := prepareParentDir(path)
	if err != nil {
		return err
	}
	tmpPath, err := writeTemp(dir, data, perm)
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(tmpPath) }()

	linkErr := os.Link(tmpPath, clean)
	if linkErr == nil {
		return nil
	}
	if errors.Is(linkErr, os.ErrExist) {
		return linkErr
	}
	// Fallback for filesystems where hard links are disallowed: exclusive create without overwrite.
	f, openErr := os.OpenFile(clean, os.O_CREATE|os.O_EXCL|os.O_WRONLY, perm)
	if openErr != nil {
		if errors.Is(openErr, os.ErrExist) {
			return openErr
		}
		return linkErr
	}
	if _, werr := f.Write(data); werr != nil {
		_ = f.Close()
		_ = os.Remove(clean)
		return werr
	}
	if serr := f.Sync(); serr != nil {
		_ = f.Close()
		_ = os.Remove(clean)
		return serr
	}
	return f.Close()
}

func prepareParentDir(path string) (clean, dir string, err error) {
	clean = filepath.Clean(path)
	dir = filepath.Dir(clean)
	if dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o750); err != nil {
			return "", "", fmt.Errorf("create parent directory %q: %w", dir, err)
		}
	} else {
		dir = "."
	}
	return clean, dir, nil
}

func writeTemp(dir string, data []byte, perm os.FileMode) (string, error) {
	tmp, err := os.CreateTemp(dir, ".firesync-assess-*.tmp")
	if err != nil {
		return "", fmt.Errorf("create temp file: %w", err)
	}
	tmpPath := tmp.Name()
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return "", err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return "", err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return "", err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return "", err
	}
	return tmpPath, nil
}
