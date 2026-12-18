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
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
)

func TestDirLock_MissingDir_CreatesWithOwnerOnlyPerms(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "nested", DefaultStateDir)

	lock, err := AcquireDirLock(stateDir)
	if err != nil {
		t.Fatalf("AcquireDirLock(%q) error = %v, want nil", stateDir, err)
	}
	defer func() { _ = lock.Release() }()

	info, err := os.Stat(stateDir)
	if err != nil {
		t.Fatalf("os.Stat(%q) error = %v", stateDir, err)
	}
	if !info.IsDir() {
		t.Fatalf("%q is not a directory", stateDir)
	}
	if runtime.GOOS != "windows" {
		if gotPerm := info.Mode().Perm(); gotPerm != 0o700 {
			t.Errorf("state dir mode = %#o, want 0700", gotPerm)
		}
	}

	wantPath := filepath.Join(stateDir, DirLockFileName)
	if got := lock.Path(); got != wantPath {
		t.Errorf("lock.Path() = %q, want %q", got, wantPath)
	}
	if _, err := os.Stat(wantPath); err != nil {
		t.Fatalf("os.Stat(%q) error = %v", wantPath, err)
	}

	t.Run("holds exclusive lock", func(t *testing.T) {
		requireAdvisoryDirLockSupport(t)
		contender, err := AcquireDirLock(stateDir)
		if contender != nil {
			_ = contender.Release()
			t.Fatalf("AcquireDirLock(%q) returned non-nil lock while held", stateDir)
		}
		if !errors.Is(err, ErrDirLockHeld) {
			t.Errorf("AcquireDirLock(%q) error = %v, want ErrDirLockHeld", stateDir, err)
		}
	})
}

func requireAdvisoryDirLockSupport(t *testing.T) {
	t.Helper()
	switch runtime.GOOS {
	case "aix", "hurd", "solaris", "plan9", "js", "wasip1":
		t.Skipf("advisory file locking is not supported on %s", runtime.GOOS)
	}
}

func TestDirLock_Acquire_CreatesOwnerOnlyLockFile(t *testing.T) {
	dir := t.TempDir()

	lock, err := AcquireDirLock(dir)
	if err != nil {
		t.Fatalf("AcquireDirLock(%q) error = %v, want nil", dir, err)
	}
	defer func() {
		if err := lock.Release(); err != nil {
			t.Errorf("lock.Release() error = %v, want nil", err)
		}
	}()

	wantPath := filepath.Join(dir, DirLockFileName)
	if got := lock.Path(); got != wantPath {
		t.Errorf("lock.Path() = %q, want %q", got, wantPath)
	}

	info, err := os.Stat(wantPath)
	if err != nil {
		t.Fatalf("os.Stat(%q) error = %v, want nil", wantPath, err)
	}
	if info.Size() != 0 {
		t.Errorf("lock file size = %d, want 0", info.Size())
	}
	if runtime.GOOS != "windows" {
		if gotPerm := info.Mode().Perm(); gotPerm != 0o600 {
			t.Errorf("lock file mode = %#o, want 0600", gotPerm)
		}
	}
}

func TestDirLock_SameDirContention_ReturnsErrDirLockHeld(t *testing.T) {
	requireAdvisoryDirLockSupport(t)

	dir := t.TempDir()
	first, err := AcquireDirLock(dir)
	if err != nil {
		t.Fatalf("AcquireDirLock(%q) error = %v, want nil", dir, err)
	}
	defer func() { _ = first.Release() }()

	for i := range 2 {
		second, err := AcquireDirLock(dir)
		if second != nil {
			_ = second.Release()
			t.Fatalf("attempt %d: AcquireDirLock(%q) returned non-nil lock while held", i+1, dir)
		}
		if !errors.Is(err, ErrDirLockHeld) {
			t.Fatalf("attempt %d: AcquireDirLock(%q) error = %v, want errors.Is(_, ErrDirLockHeld)", i+1, dir, err)
		}
		if !strings.Contains(err.Error(), first.Path()) {
			t.Errorf("attempt %d: error %q does not contain lock path %q", i+1, err.Error(), first.Path())
		}
		if !strings.Contains(err.Error(), "state directory") {
			t.Errorf("attempt %d: error %q does not contain \"state directory\"", i+1, err.Error())
		}
		if strings.Contains(err.Error(), "working directory") {
			t.Errorf("attempt %d: error %q incorrectly contains \"working directory\"", i+1, err.Error())
		}
	}

	if err := first.Release(); err != nil {
		t.Fatalf("first.Release() error = %v, want nil", err)
	}

	reacquired, err := AcquireDirLock(dir)
	if err != nil {
		t.Fatalf("AcquireDirLock(%q) after release error = %v, want nil", dir, err)
	}
	defer func() { _ = reacquired.Release() }()
	if err := reacquired.Release(); err != nil {
		t.Fatalf("reacquired.Release() error = %v, want nil", err)
	}

	t.Run("ConcurrentAcquire", func(t *testing.T) {
		cdir := t.TempDir()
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
					t.Errorf("AcquireDirLock returned nil lock with nil error")
					continue
				}
				winners = append(winners, res.lock)
				continue
			}
			if res.lock != nil {
				_ = res.lock.Release()
				t.Errorf("failed AcquireDirLock returned non-nil lock with error %v", res.err)
			}
			if errors.Is(res.err, ErrDirLockHeld) {
				heldErrors++
			} else {
				t.Errorf("AcquireDirLock error = %v, want ErrDirLockHeld", res.err)
			}
		}

		if len(winners) != 1 || heldErrors != workers-1 {
			t.Errorf("concurrent acquire got %d winners and %d ErrDirLockHeld errors, want 1 and %d", len(winners), heldErrors, workers-1)
		}
	})
}

func TestDirLock_DifferentDirs_AcquireIndependently(t *testing.T) {
	dirA := t.TempDir()
	dirB := t.TempDir()

	lockA, err := AcquireDirLock(dirA)
	if err != nil {
		t.Fatalf("AcquireDirLock(%q) error = %v, want nil", dirA, err)
	}
	defer func() { _ = lockA.Release() }()

	lockB, err := AcquireDirLock(dirB)
	if err != nil {
		t.Fatalf("AcquireDirLock(%q) while holding %q error = %v, want nil", dirB, dirA, err)
	}
	defer func() { _ = lockB.Release() }()

	if err := lockA.Release(); err != nil {
		t.Errorf("lockA.Release() error = %v, want nil", err)
	}
	if err := lockB.Release(); err != nil {
		t.Errorf("lockB.Release() error = %v, want nil", err)
	}
}

func TestDirLock_Release_AllowsReacquireAndKeepsLockFile(t *testing.T) {
	dir := t.TempDir()

	first, err := AcquireDirLock(dir)
	if err != nil {
		t.Fatalf("AcquireDirLock(%q) error = %v, want nil", dir, err)
	}
	defer func() { _ = first.Release() }()
	lockPath := first.Path()

	if err := first.Release(); err != nil {
		t.Fatalf("first.Release() error = %v, want nil", err)
	}

	if _, err := os.Stat(lockPath); err != nil {
		t.Fatalf("os.Stat(%q) after Release error = %v, want lock file preserved", lockPath, err)
	}

	second, err := AcquireDirLock(dir)
	if err != nil {
		t.Fatalf("AcquireDirLock(%q) re-acquire error = %v, want nil", dir, err)
	}
	defer func() { _ = second.Release() }()
	if err := second.Release(); err != nil {
		t.Fatalf("second.Release() error = %v, want nil", err)
	}
}

func TestDirLock_Release_IdempotentAndConcurrentSafe(t *testing.T) {
	dir := t.TempDir()
	lock, err := AcquireDirLock(dir)
	if err != nil {
		t.Fatalf("AcquireDirLock(%q) error = %v, want nil", dir, err)
	}
	defer func() { _ = lock.Release() }()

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

	reacquired, err := AcquireDirLock(dir)
	if err != nil {
		t.Fatalf("AcquireDirLock(%q) after concurrent release error = %v, want nil", dir, err)
	}
	defer func() { _ = reacquired.Release() }()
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

func TestDirLock_EmptyDir_DefaultsToCurrentWorkingDir(t *testing.T) {
	tmpDir := t.TempDir()
	t.Chdir(tmpDir)

	lock, err := AcquireDirLock("")
	if err != nil {
		t.Fatalf("AcquireDirLock(\"\") error = %v, want nil", err)
	}
	defer func() {
		if err := lock.Release(); err != nil {
			t.Errorf("lock.Release() error = %v, want nil", err)
		}
	}()

	if got := lock.Path(); got != DirLockFileName {
		t.Errorf("lock.Path() = %q, want %q", got, DirLockFileName)
	}

	if _, err := os.Stat(filepath.Join(tmpDir, DirLockFileName)); err != nil {
		t.Fatalf("os.Stat(%q) error = %v, want lock file in temp cwd", filepath.Join(tmpDir, DirLockFileName), err)
	}
}

func TestDirLock_InvalidDir_ReturnsNonContentionError(t *testing.T) {
	tmpDir := t.TempDir()
	regularFile := filepath.Join(tmpDir, "not-a-dir")
	if err := os.WriteFile(regularFile, []byte("x"), 0o600); err != nil {
		t.Fatalf("os.WriteFile(%q) error = %v", regularFile, err)
	}

	cases := []struct {
		name string
		dir  string
	}{
		{name: "regular file as dir", dir: regularFile},
		{name: "child under regular file", dir: filepath.Join(regularFile, "child")},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			lock, err := AcquireDirLock(tc.dir)
			if lock != nil {
				_ = lock.Release()
				t.Fatalf("AcquireDirLock(%q) returned non-nil lock", tc.dir)
			}
			if err == nil {
				t.Fatalf("AcquireDirLock(%q) error = nil, want non-nil error", tc.dir)
			}
			if errors.Is(err, ErrDirLockHeld) {
				t.Errorf("AcquireDirLock(%q) error = %v, must not match ErrDirLockHeld", tc.dir, err)
			}
		})
	}
}
