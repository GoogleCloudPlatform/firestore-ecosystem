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
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
)

func requireAdvisoryDirLockSupport(t *testing.T) {
	t.Helper()
	if !advisoryDirLockSupported {
		t.Skipf("advisory file locking is not supported on %s", runtime.GOOS)
	}
}

func TestDirLock_Acquire_CreatesNestedStateDirAndOwnerOnlyLockFile(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "nested", "state")

	lock, err := AcquireDirLock(stateDir)
	if err != nil {
		t.Fatalf("AcquireDirLock(%q) error = %v, want nil", stateDir, err)
	}
	defer func() {
		if err := lock.Release(); err != nil {
			t.Errorf("lock.Release() error = %v, want nil", err)
		}
	}()

	wantPath := filepath.Join(stateDir, LockFileName)
	if got := lock.Path(); got != wantPath {
		t.Errorf("lock.Path() = %q, want %q", got, wantPath)
	}

	dirInfo, err := os.Stat(stateDir)
	if err != nil {
		t.Fatalf("os.Stat(%q) error = %v, want nil", stateDir, err)
	}
	if !dirInfo.IsDir() {
		t.Fatalf("stateDir %q is not a directory", stateDir)
	}
	if enforcePOSIXPerms {
		if gotPerm := dirInfo.Mode().Perm(); gotPerm != DirPerm {
			t.Errorf("state dir mode = %#o, want %#o", gotPerm, DirPerm)
		}
	}

	lockInfo, err := os.Stat(wantPath)
	if err != nil {
		t.Fatalf("os.Stat(%q) error = %v, want nil", wantPath, err)
	}
	if lockInfo.Size() != 0 {
		t.Errorf("lock file size = %d, want 0", lockInfo.Size())
	}
	if enforcePOSIXPerms {
		if gotPerm := lockInfo.Mode().Perm(); gotPerm != FilePerm {
			t.Errorf("lock file mode = %#o, want %#o", gotPerm, FilePerm)
		}
	}
}

func TestDirLock_Acquire_TightensExistingPermissiveDirAndLockFile(t *testing.T) {
	requirePOSIXPerms(t)

	stateDir := filepath.Join(t.TempDir(), "state")
	if err := os.MkdirAll(stateDir, 0o755); err != nil {
		t.Fatalf("os.MkdirAll(%q) error = %v", stateDir, err)
	}
	if err := os.Chmod(stateDir, 0o755); err != nil {
		t.Fatalf("os.Chmod(%q, 0755) error = %v", stateDir, err)
	}

	lockPath := filepath.Join(stateDir, LockFileName)
	if err := os.WriteFile(lockPath, nil, 0o644); err != nil {
		t.Fatalf("os.WriteFile(%q) error = %v", lockPath, err)
	}
	if err := os.Chmod(lockPath, 0o644); err != nil {
		t.Fatalf("os.Chmod(%q, 0644) error = %v", lockPath, err)
	}

	lock, err := AcquireDirLock(stateDir)
	if err != nil {
		t.Fatalf("AcquireDirLock(%q) error = %v, want nil", stateDir, err)
	}
	defer func() {
		if err := lock.Release(); err != nil {
			t.Errorf("lock.Release() error = %v, want nil", err)
		}
	}()

	dirInfo, err := os.Stat(stateDir)
	if err != nil {
		t.Fatalf("os.Stat(%q) error = %v", stateDir, err)
	}
	if enforcePOSIXPerms {
		if gotPerm := dirInfo.Mode().Perm(); gotPerm != DirPerm {
			t.Errorf("state dir mode = %#o, want %#o", gotPerm, DirPerm)
		}
	}

	lockInfo, err := os.Stat(lockPath)
	if err != nil {
		t.Fatalf("os.Stat(%q) error = %v", lockPath, err)
	}
	if enforcePOSIXPerms {
		if gotPerm := lockInfo.Mode().Perm(); gotPerm != FilePerm {
			t.Errorf("lock file mode = %#o, want %#o", gotPerm, FilePerm)
		}
	}
}

func TestDirLock_BlankStateDir_DefaultsToDefaultStateDir(t *testing.T) {
	cases := []struct {
		name     string
		stateDir string
	}{
		{name: "empty", stateDir: ""},
		{name: "whitespace", stateDir: "   \t  "},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tmpDir := t.TempDir()
			t.Chdir(tmpDir)

			lock, err := AcquireDirLock(tc.stateDir)
			if err != nil {
				t.Fatalf("AcquireDirLock(%q) error = %v, want nil", tc.stateDir, err)
			}
			defer func() {
				if err := lock.Release(); err != nil {
					t.Errorf("lock.Release() error = %v, want nil", err)
				}
			}()

			wantRelPath := filepath.Join(DefaultStateDir, LockFileName)
			if got := lock.Path(); got != wantRelPath {
				t.Errorf("lock.Path() = %q, want %q", got, wantRelPath)
			}

			absDir := filepath.Join(tmpDir, DefaultStateDir)
			dirInfo, err := os.Stat(absDir)
			if err != nil {
				t.Fatalf("os.Stat(%q) error = %v, want default state dir created", absDir, err)
			}
			if enforcePOSIXPerms {
				if gotPerm := dirInfo.Mode().Perm(); gotPerm != DirPerm {
					t.Errorf("default state dir mode = %#o, want %#o", gotPerm, DirPerm)
				}
			}

			absLockPath := filepath.Join(tmpDir, wantRelPath)
			lockInfo, err := os.Stat(absLockPath)
			if err != nil {
				t.Fatalf("os.Stat(%q) error = %v, want lock file in default state dir", absLockPath, err)
			}
			if enforcePOSIXPerms {
				if gotPerm := lockInfo.Mode().Perm(); gotPerm != FilePerm {
					t.Errorf("default lock file mode = %#o, want %#o", gotPerm, FilePerm)
				}
			}
		})
	}
}

func TestDirLock_SameDirContention_ReturnsErrDirLockHeld(t *testing.T) {
	requireAdvisoryDirLockSupport(t)

	stateDir := t.TempDir()
	first, err := AcquireDirLock(stateDir)
	if err != nil {
		t.Fatalf("AcquireDirLock(%q) error = %v, want nil", stateDir, err)
	}
	defer func() { _ = first.Release() }()

	for attempt := 1; attempt <= 2; attempt++ {
		second, err := AcquireDirLock(stateDir)
		if second != nil {
			_ = second.Release()
			t.Fatalf("attempt %d: AcquireDirLock(%q) returned non-nil lock while held", attempt, stateDir)
		}
		if !errors.Is(err, ErrDirLockHeld) {
			t.Fatalf("attempt %d: AcquireDirLock(%q) error = %v, want errors.Is(_, ErrDirLockHeld)", attempt, stateDir, err)
		}
		if !strings.Contains(err.Error(), first.Path()) {
			t.Errorf("attempt %d: error %q does not contain lock path %q", attempt, err.Error(), first.Path())
		}
	}

	if err := first.Release(); err != nil {
		t.Fatalf("first.Release() error = %v, want nil", err)
	}

	reacquired, err := AcquireDirLock(stateDir)
	if err != nil {
		t.Fatalf("AcquireDirLock(%q) after release error = %v, want nil", stateDir, err)
	}
	if err := reacquired.Release(); err != nil {
		t.Fatalf("reacquired.Release() error = %v, want nil", err)
	}

	t.Run("ConcurrentAcquire", func(t *testing.T) {
		cdir := t.TempDir()
		wantLockPath := filepath.Join(cdir, LockFileName)
		const workers = 8
		start := make(chan struct{})
		var wg sync.WaitGroup

		type result struct {
			lock *DirLock
			err  error
		}
		results := make(chan result, workers)

		for range workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				l, err := AcquireDirLock(cdir)
				results <- result{lock: l, err: err}
			}()
		}

		close(start)
		wg.Wait()
		close(results)

		var winners []*DirLock
		defer func() {
			for _, w := range winners {
				if err := w.Release(); err != nil {
					t.Errorf("winner.Release() error = %v, want nil", err)
				}
			}
		}()

		var heldErrors int
		for res := range results {
			if res.err == nil {
				if res.lock == nil {
					t.Errorf("AcquireDirLock(%q) returned nil lock with nil error", cdir)
					continue
				}
				winners = append(winners, res.lock)
				continue
			}
			if res.lock != nil {
				_ = res.lock.Release()
				t.Errorf("failed AcquireDirLock(%q) returned non-nil lock with error %v", cdir, res.err)
			}
			if !errors.Is(res.err, ErrDirLockHeld) {
				t.Errorf("AcquireDirLock(%q) error = %v, want ErrDirLockHeld", cdir, res.err)
				continue
			}
			if !strings.Contains(res.err.Error(), wantLockPath) {
				t.Errorf("AcquireDirLock(%q) error %q does not contain lock path %q", cdir, res.err.Error(), wantLockPath)
			}
			heldErrors++
		}

		if len(winners) != 1 || heldErrors != workers-1 {
			t.Fatalf("concurrent acquire got %d winners and %d ErrDirLockHeld errors, want 1 and %d", len(winners), heldErrors, workers-1)
		}

		if err := winners[0].Release(); err != nil {
			t.Fatalf("winner.Release() error = %v, want nil", err)
		}

		afterWin, err := AcquireDirLock(cdir)
		if err != nil {
			t.Fatalf("AcquireDirLock(%q) after winner release error = %v, want nil", cdir, err)
		}
		if err := afterWin.Release(); err != nil {
			t.Fatalf("afterWin.Release() error = %v, want nil", err)
		}
	})
}

func TestDirLock_DifferentDirs_AcquireIndependently(t *testing.T) {
	dirA := filepath.Join(t.TempDir(), "a")
	dirB := filepath.Join(t.TempDir(), "b")

	start := make(chan struct{})
	var wg sync.WaitGroup
	type outcome struct {
		lock *DirLock
		err  error
	}
	resA := make(chan outcome, 1)
	resB := make(chan outcome, 1)

	acquire := func(dir string, out chan<- outcome) {
		defer wg.Done()
		<-start
		l, err := AcquireDirLock(dir)
		out <- outcome{lock: l, err: err}
	}

	wg.Add(2)
	go acquire(dirA, resA)
	go acquire(dirB, resB)
	close(start)
	wg.Wait()

	outA := <-resA
	outB := <-resB
	if outA.err != nil {
		t.Fatalf("AcquireDirLock(%q) error = %v, want nil", dirA, outA.err)
	}
	defer func() { _ = outA.lock.Release() }()
	if outB.err != nil {
		t.Fatalf("AcquireDirLock(%q) error = %v, want nil", dirB, outB.err)
	}
	defer func() { _ = outB.lock.Release() }()

	if err := outA.lock.Release(); err != nil {
		t.Errorf("lockA.Release() error = %v, want nil", err)
	}
	if err := outB.lock.Release(); err != nil {
		t.Errorf("lockB.Release() error = %v, want nil", err)
	}
}

func TestDirLock_Release_IdempotentConcurrentSafeAndPreservesLockFile(t *testing.T) {
	stateDir := t.TempDir()
	lock, err := AcquireDirLock(stateDir)
	if err != nil {
		t.Fatalf("AcquireDirLock(%q) error = %v, want nil", stateDir, err)
	}
	defer func() { _ = lock.Release() }()
	lockPath := lock.Path()

	const workers = 8
	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, workers)

	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			errs <- lock.Release()
		}()
	}

	close(start)
	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Errorf("concurrent Release() error = %v, want nil", err)
		}
	}

	if err := lock.Release(); err != nil {
		t.Errorf("sequential post-Release() error = %v, want nil", err)
	}

	if _, err := os.Stat(lockPath); err != nil {
		t.Fatalf("os.Stat(%q) after Release error = %v, want lock file preserved", lockPath, err)
	}

	reacquired, err := AcquireDirLock(stateDir)
	if err != nil {
		t.Fatalf("AcquireDirLock(%q) after concurrent release error = %v, want nil", stateDir, err)
	}
	if err := reacquired.Release(); err != nil {
		t.Fatalf("reacquired.Release() error = %v, want nil", err)
	}
}

func TestDirLock_NilReceiver_SafeNoOp(t *testing.T) {
	var lock *DirLock

	if got := lock.Path(); got != "" {
		t.Errorf("(*DirLock)(nil).Path() = %q, want empty string", got)
	}
	if err := lock.Release(); err != nil {
		t.Errorf("(*DirLock)(nil).Release() = %v, want nil", err)
	}
}

func TestDirLock_InvalidStateDir_ReturnsNonContentionError(t *testing.T) {
	tmpDir := t.TempDir()

	existingFile := filepath.Join(tmpDir, "not-a-dir")
	if err := os.WriteFile(existingFile, []byte("x"), 0o600); err != nil {
		t.Fatalf("os.WriteFile(%q) error = %v", existingFile, err)
	}

	dirWithLockSubdir := filepath.Join(tmpDir, "lock-is-dir")
	if err := os.MkdirAll(filepath.Join(dirWithLockSubdir, LockFileName), 0o700); err != nil {
		t.Fatalf("os.MkdirAll error = %v", err)
	}

	cases := []struct {
		name     string
		stateDir string
	}{
		{name: "regular_file_as_state_dir", stateDir: existingFile},
		{name: "child_under_regular_file", stateDir: filepath.Join(existingFile, "child")},
		{name: "lock_path_is_directory", stateDir: dirWithLockSubdir},
		{name: "nul_byte_in_path", stateDir: filepath.Join(tmpDir, "bad\x00dir")},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			lock, err := AcquireDirLock(tc.stateDir)
			if lock != nil {
				_ = lock.Release()
				t.Fatalf("AcquireDirLock(%q) returned non-nil lock", tc.stateDir)
			}
			if err == nil {
				t.Fatalf("AcquireDirLock(%q) error = nil, want non-nil error", tc.stateDir)
			}
			if errors.Is(err, ErrDirLockHeld) {
				t.Errorf("AcquireDirLock(%q) error = %v, must not wrap ErrDirLockHeld", tc.stateDir, err)
			}
		})
	}
}
