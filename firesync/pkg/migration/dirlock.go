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
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/state"
)

// DirLockFileName is the advisory lock file created in the state directory.
const DirLockFileName = "firesync.lock"

// ErrDirLockHeld indicates another FireSync process already holds the directory lock.
var ErrDirLockHeld = errors.New("working directory is already locked by another firesync process")

// DirLock represents an acquired exclusive advisory OS lock on a state directory.
type DirLock struct {
	mu       sync.Mutex
	path     string
	file     *os.File
	released bool
}

// AcquireDirLock ensures dir exists (creating it with 0700 permissions if needed),
// opens (or creates with 0600 permissions) firesync.lock inside dir, and acquires
// a non-blocking exclusive advisory OS file lock.
// If another holder already owns the lock, it returns an error wrapping ErrDirLockHeld.
// An empty dir defaults to "." (the current working directory).
func AcquireDirLock(dir string) (*DirLock, error) {
	if dir == "" {
		dir = "."
	}
	if err := state.EnsureDir(dir); err != nil {
		return nil, fmt.Errorf("failed to prepare lock directory: %w", err)
	}
	lockPath := filepath.Join(dir, DirLockFileName)

	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("failed to open working directory lock %s: %w", lockPath, err)
	}

	if err := lockDirFile(f); err != nil {
		_ = f.Close()
		if errors.Is(err, ErrDirLockHeld) {
			return nil, fmt.Errorf("%w: %s", ErrDirLockHeld, lockPath)
		}
		return nil, fmt.Errorf("failed to acquire working directory lock %s: %w", lockPath, err)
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

// Release unlocks and closes the underlying file handle.
// It is nil-safe, thread-safe, and idempotent; subsequent calls return nil.
// Release deliberately does NOT remove firesync.lock from disk because
// removing a locked file risks an inode-split race with concurrent callers.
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
		unlockErr = fmt.Errorf("failed to unlock working directory lock %s: %w", l.path, err)
	}

	var closeErr error
	if err := f.Close(); err != nil {
		closeErr = fmt.Errorf("failed to close working directory lock %s: %w", l.path, err)
	}

	return errors.Join(unlockErr, closeErr)
}
