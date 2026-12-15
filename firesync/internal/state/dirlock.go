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
	"strings"
	"sync"
)

const (
	// DefaultStateDir is the default directory used for unified FireSync state.
	DefaultStateDir = ".firesync"

	// LockFileName is the advisory lock file created inside the state directory.
	LockFileName = "firesync.lock"

	// DirPerm is the owner-only permission mode for state directories.
	DirPerm os.FileMode = 0o700

	// FilePerm is the owner-only permission mode for state files.
	FilePerm os.FileMode = 0o600
)

// ErrDirLockHeld indicates another FireSync process already holds the state directory lock.
var ErrDirLockHeld = errors.New("state directory is already locked by another firesync process")

// DirLock represents an acquired exclusive advisory OS lock on a state directory.
type DirLock struct {
	mu       sync.Mutex
	path     string
	file     *os.File
	released bool
}

// AcquireDirLock ensures stateDir exists with owner-only permissions, opens or
// creates firesync.lock inside it, and acquires a non-blocking exclusive
// advisory OS file lock. If another holder already owns the lock, it returns
// an error wrapping ErrDirLockHeld. Blank stateDir defaults to DefaultStateDir.
func AcquireDirLock(stateDir string) (*DirLock, error) {
	if strings.TrimSpace(stateDir) == "" {
		stateDir = DefaultStateDir
	}

	if err := ensureOwnerOnlyDir(stateDir); err != nil {
		return nil, fmt.Errorf("failed to prepare state directory %q: %w", stateDir, err)
	}

	lockPath := filepath.Join(stateDir, LockFileName)

	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, FilePerm)
	if err != nil {
		return nil, fmt.Errorf("failed to open state directory lock %s: %w", lockPath, err)
	}

	if err := lockDirFile(f); err != nil {
		_ = f.Close()
		if errors.Is(err, ErrDirLockHeld) {
			return nil, fmt.Errorf("%w: %s", ErrDirLockHeld, lockPath)
		}
		return nil, fmt.Errorf("failed to acquire state directory lock %s: %w", lockPath, err)
	}

	if err := ensureOwnerOnlyOpenFile(f); err != nil {
		_ = unlockDirFile(f)
		_ = f.Close()
		return nil, fmt.Errorf("failed to secure state directory lock %s: %w", lockPath, err)
	}

	return &DirLock{
		path: lockPath,
		file: f,
	}, nil
}

// Path returns the path to the lock file, or "" if l is nil.
func (l *DirLock) Path() string {
	if l == nil {
		return ""
	}
	return l.path
}

// Release unlocks and closes the underlying lock file handle.
// It is nil-safe, thread-safe, and idempotent; subsequent calls return nil.
// Release deliberately preserves firesync.lock on disk because removing a
// locked file risks an inode-split race with concurrent processes.
func (l *DirLock) Release() error {
	if l == nil {
		return nil
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	if l.released || l.file == nil {
		l.released = true
		return nil
	}

	f := l.file
	l.file = nil
	l.released = true

	var unlockErr error
	if err := unlockDirFile(f); err != nil {
		unlockErr = fmt.Errorf("failed to unlock state directory lock %s: %w", l.path, err)
	}

	var closeErr error
	if err := f.Close(); err != nil {
		closeErr = fmt.Errorf("failed to close state directory lock %s: %w", l.path, err)
	}

	return errors.Join(unlockErr, closeErr)
}
