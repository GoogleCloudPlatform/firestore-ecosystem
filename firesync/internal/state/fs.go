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
	"io"
	"os"
	"path/filepath"
	"strings"
)

const atomicTempFilePattern = ".firesync-*.tmp"

func ensureOwnerOnlyDir(dir string) error {
	if strings.TrimSpace(dir) == "" {
		return errors.New("state directory path must not be empty")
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
	if enforcePOSIXPerms {
		perm := info.Mode().Perm()
		if perm&^DirPerm != 0 {
			if err := os.Chmod(dir, perm&DirPerm); err != nil {
				return fmt.Errorf("set permissions on state directory %q: %w", dir, err)
			}
		}
	}
	return nil
}

func ensureOwnerOnlyFile(path string) error {
	if strings.TrimSpace(path) == "" {
		return errors.New("state file path must not be empty")
	}
	info, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("stat state file %q: %w", path, err)
	}
	return ensureOwnerOnlyRegularFile(path, info, func(mode os.FileMode) error {
		return os.Chmod(path, mode)
	})
}

func ensureOwnerOnlyOpenFile(f *os.File) error {
	if f == nil {
		return errors.New("state file handle must not be nil")
	}
	info, err := f.Stat()
	if err != nil {
		return fmt.Errorf("stat open state file %q: %w", f.Name(), err)
	}
	return ensureOwnerOnlyRegularFile(f.Name(), info, f.Chmod)
}

func ensureOwnerOnlyRegularFile(name string, info os.FileInfo, chmodFn func(os.FileMode) error) error {
	if !info.Mode().IsRegular() {
		return fmt.Errorf("state file path %q is not a regular file", name)
	}
	if enforcePOSIXPerms {
		perm := info.Mode().Perm()
		if perm&^FilePerm != 0 {
			if err := chmodFn(perm & FilePerm); err != nil {
				return fmt.Errorf("set permissions on state file %q: %w", name, err)
			}
		}
	}
	return nil
}

func writeFileAtomic(path string, data []byte) error {
	if strings.TrimSpace(path) == "" {
		return errors.New("state file path must not be empty")
	}
	if strings.HasSuffix(path, "/") || strings.HasSuffix(path, string(filepath.Separator)) {
		return fmt.Errorf("state file path %q must not end with a path separator", path)
	}

	cleanPath := filepath.Clean(path)
	base := filepath.Base(cleanPath)
	if base == "." || base == ".." || base == string(filepath.Separator) {
		return fmt.Errorf("state file path %q must name a file", path)
	}

	dir := filepath.Dir(cleanPath)
	if err := ensureOwnerOnlyDir(dir); err != nil {
		return err
	}

	tmpFile, err := os.CreateTemp(dir, atomicTempFilePattern)
	if err != nil {
		return fmt.Errorf("create temp state file in %q: %w", dir, err)
	}
	tmpPath := tmpFile.Name()
	closed := false
	renamed := false
	defer func() {
		// Close before removing so Windows does not fail to unlink an open handle.
		if !closed {
			_ = tmpFile.Close()
		}
		if !renamed {
			_ = os.Remove(tmpPath)
		}
	}()

	if err := ensureOwnerOnlyOpenFile(tmpFile); err != nil {
		return err
	}

	n, err := tmpFile.Write(data)
	if err != nil {
		return fmt.Errorf("write temp state file %q: %w", tmpPath, err)
	}
	if n != len(data) {
		return fmt.Errorf("write temp state file %q: %w", tmpPath, io.ErrShortWrite)
	}

	if err := tmpFile.Sync(); err != nil {
		return fmt.Errorf("sync temp state file %q: %w", tmpPath, err)
	}

	closeErr := tmpFile.Close()
	closed = true
	if closeErr != nil {
		return fmt.Errorf("close temp state file %q: %w", tmpPath, closeErr)
	}

	if err := os.Rename(tmpPath, cleanPath); err != nil {
		return fmt.Errorf("rename temp state file %q to %q: %w", tmpPath, cleanPath, err)
	}
	renamed = true

	// Best-effort directory fsync: never fail after the atomic rename succeeded.
	_ = syncDir(dir)
	return nil
}

func lstatOptionalRegular(path, desc string) (os.FileInfo, bool, error) {
	lInfo, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("lstat %s: %w", desc, err)
	}
	if !lInfo.Mode().IsRegular() {
		return nil, false, fmt.Errorf("%s is not a regular file", desc)
	}
	return lInfo, true, nil
}

func verifyOpenSameRegularFile(f *os.File, refInfo os.FileInfo, desc string) error {
	fInfo, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return fmt.Errorf("stat open %s: %w", desc, err)
	}
	if !refInfo.Mode().IsRegular() || !fInfo.Mode().IsRegular() || !os.SameFile(refInfo, fInfo) {
		_ = f.Close()
		return fmt.Errorf("%s is not the same regular file after open", desc)
	}
	return nil
}

func openRegularFileOrNotExist(path, desc string) (*os.File, bool, error) {
	lInfo, ok, err := lstatOptionalRegular(path, desc)
	if err != nil || !ok {
		return nil, false, err
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, false, fmt.Errorf("open %s: %w", desc, err)
	}
	if err := verifyOpenSameRegularFile(f, lInfo, desc); err != nil {
		return nil, false, err
	}
	return f, true, nil
}

func readRegularFileOrNotExist(path, desc string) ([]byte, bool, error) {
	f, ok, err := openRegularFileOrNotExist(path, desc)
	if err != nil || !ok {
		return nil, false, err
	}
	defer func() { _ = f.Close() }()

	data, err := io.ReadAll(f)
	if err != nil {
		return nil, false, fmt.Errorf("read %s: %w", desc, err)
	}
	return data, true, nil
}

func readRegularFile(path, desc string) ([]byte, error) {
	data, found, err := readRegularFileOrNotExist(path, desc)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, fmt.Errorf("read %s: %w", desc, os.ErrNotExist)
	}
	return data, nil
}
