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
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func requirePOSIXPerms(t *testing.T) {
	t.Helper()
	if !enforcePOSIXPerms {
		t.Skipf("POSIX file permissions are not enforced on %s", runtime.GOOS)
	}
}

func assertNoTempFiles(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("os.ReadDir(%q) error = %v", dir, err)
	}
	for _, entry := range entries {
		matched, err := filepath.Match(atomicTempFilePattern, entry.Name())
		if err != nil {
			t.Fatalf("filepath.Match(%q, %q) error = %v", atomicTempFilePattern, entry.Name(), err)
		}
		if matched {
			t.Errorf("found leftover temp file %q in %q, want zero temp files", entry.Name(), dir)
		}
	}
}

func assertPOSIXPerm(t *testing.T, path string, want os.FileMode) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("os.Stat(%q) error = %v", path, err)
	}
	if enforcePOSIXPerms {
		if gotPerm := info.Mode().Perm(); gotPerm != want {
			t.Errorf("mode for %q = %#o, want %#o", path, gotPerm, want)
		}
	}
}

func mustWriteFile(t *testing.T, path string, data []byte, perm os.FileMode) {
	t.Helper()
	if err := os.WriteFile(path, data, perm); err != nil {
		t.Fatalf("os.WriteFile(%q) error = %v", path, err)
	}
}

func mustMkdirAll(t *testing.T, dir string, perm os.FileMode) {
	t.Helper()
	if err := os.MkdirAll(dir, perm); err != nil {
		t.Fatalf("os.MkdirAll(%q) error = %v", dir, err)
	}
}

func mustChmod(t *testing.T, mode os.FileMode, paths ...string) {
	t.Helper()
	for _, p := range paths {
		if err := os.Chmod(p, mode); err != nil {
			t.Fatalf("os.Chmod(%q, %#o) error = %v", p, mode, err)
		}
	}
}

func mustReadFile(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("os.ReadFile(%q) error = %v", path, err)
	}
	return data
}

func mustAcquireDirLock(t *testing.T, stateDir string) *DirLock {
	t.Helper()
	lock, err := AcquireDirLock(stateDir)
	if err != nil {
		t.Fatalf("AcquireDirLock(%q) error = %v, want nil", stateDir, err)
	}
	t.Cleanup(func() {
		if err := lock.Release(); err != nil {
			t.Errorf("lock.Release() error = %v, want nil", err)
		}
	})
	return lock
}

func createTestSymlink(t *testing.T, target, linkPath string) {
	t.Helper()
	if err := os.Symlink(target, linkPath); err != nil {
		if runtime.GOOS == "windows" && (errors.Is(err, os.ErrPermission) || strings.Contains(strings.ToLower(err.Error()), "privilege")) {
			t.Skipf("symlinks require elevated privileges on Windows: %v", err)
		}
		t.Fatalf("os.Symlink(%q, %q) error = %v", target, linkPath, err)
	}
}

func openTestStore(t *testing.T, stateDir string, opts ...Option) *StateStore {
	t.Helper()
	store, err := Open(stateDir, opts...)
	if err != nil {
		t.Fatalf("Open(%q) error = %v", stateDir, err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil && !errors.Is(err, ErrStoreClosed) {
			t.Errorf("store.Close() error = %v", err)
		}
	})
	return store
}

func assertNotExist(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("os.Stat(%q) error = %v, want os.ErrNotExist", path, err)
	}
}

func epochHierarchyDirs(stateDir string, pairIndex, epoch int) []string {
	pairsDir := filepath.Join(stateDir, pairsDirName)
	pairDir := filepath.Join(pairsDir, PairKey(pairIndex))
	epochsDir := filepath.Join(pairDir, epochsDirName)
	epochDir := filepath.Join(epochsDir, FormatEpoch(epoch))
	return []string{stateDir, pairsDir, pairDir, epochsDir, epochDir}
}

func mustEnsurePairEpoch(t *testing.T, store *StateStore, pairIndex int) PairManifest {
	t.Helper()
	pair, err := store.EnsurePairEpoch(pairIndex)
	if err != nil {
		t.Fatalf("EnsurePairEpoch(%d) error = %v", pairIndex, err)
	}
	return pair
}

func mustEpochDir(t *testing.T, store *StateStore, pairIndex, epoch int) string {
	t.Helper()
	dir, err := store.EpochDir(pairIndex, epoch)
	if err != nil {
		t.Fatalf("EpochDir(%d, %d) error = %v", pairIndex, epoch, err)
	}
	return dir
}

func seedPairManifest(t *testing.T, stateDir string, pairIndex int, mutate func(*PairManifest)) {
	t.Helper()
	mustMkdirAll(t, stateDir, DirPerm)
	pair := newPairManifest(1, 0, time.Time{})
	if mutate != nil {
		mutate(&pair)
	}
	m := RunManifest{
		SchemaVersion: ManifestSchemaVersion,
		Pairs: map[string]PairManifest{
			PairKey(pairIndex): pair,
		},
	}
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		t.Fatalf("json.MarshalIndent(manifest) error = %v", err)
	}
	mustWriteFile(t, filepath.Join(stateDir, ManifestFileName), append(data, '\n'), FilePerm)
}

func assertNoSentinels(t *testing.T, err error, sentinels ...string) {
	t.Helper()
	if err == nil {
		t.Fatalf("got error = nil, want non-nil error")
	}
	msg := err.Error()
	for _, s := range sentinels {
		if strings.Contains(msg, s) {
			t.Errorf("error %q leaked forbidden sentinel %q", msg, s)
		}
	}
}
