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
	"fmt"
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

func epochHierarchyDirs(stateDir, jobID string, epoch int) []string {
	jobsDir := filepath.Join(stateDir, jobsDirName)
	jobDir := filepath.Join(jobsDir, jobID)
	epochsDir := filepath.Join(jobDir, epochsDirName)
	epochDir := filepath.Join(epochsDir, FormatEpoch(epoch))
	return []string{stateDir, jobsDir, jobDir, epochsDir, epochDir}
}

func mustEnsureJobEpoch(t *testing.T, store *StateStore, n int) (string, JobManifest) {
	t.Helper()
	jobID, job, err := store.EnsureJobEpoch(testJobIdentity(n), testJobScope(), testJobTuning())
	if err != nil {
		t.Fatalf("EnsureJobEpoch(%d) error = %v", n, err)
	}
	return jobID, job
}

func mustEpochDir(t *testing.T, store *StateStore, jobID string, epoch int) string {
	t.Helper()
	dir, err := store.EpochDir(jobID, epoch)
	if err != nil {
		t.Fatalf("EpochDir(%q, %d) error = %v", jobID, epoch, err)
	}
	return dir
}

func seedJobManifest(t *testing.T, stateDir, jobID string, identity JobIdentity, scope JobScope, mutate func(*JobManifest)) {
	t.Helper()
	mustMkdirAll(t, stateDir, DirPerm)
	scopeHash, err := scope.Hash()
	if err != nil {
		t.Fatalf("scope.Hash() error = %v", err)
	}
	normID, err := identity.Normalized()
	if err != nil {
		t.Fatalf("identity.Normalized() error = %v", err)
	}
	job := newJobManifest(normID, scopeHash, 1, 0, time.Time{})
	if mutate != nil {
		mutate(&job)
	}
	m := Manifest{
		SchemaVersion: ManifestSchemaVersion,
		Jobs: map[string]JobManifest{
			jobID: job,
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

func testJobUUID(n int) string {
	return fmt.Sprintf("00000000-0000-4000-8000-%012x", uint64(n)+1)
}

func testJobIdentity(n int) JobIdentity {
	return JobIdentity{
		SourceScheme:      "mongodb",
		SourceHosts:       []string{fmt.Sprintf("src-%d.example.com:27017", n)},
		SourceDatabase:    fmt.Sprintf("srcdb_%d", n),
		ReplicationMethod: DefaultReplicationMethod,
		TargetScheme:      "mongodb",
		TargetHosts:       []string{fmt.Sprintf("dst-%d.example.com:27017", n)},
		TargetDatabase:    fmt.Sprintf("dstdb_%d", n),
	}
}

func testJobScope() JobScope {
	return JobScope{
		Collections:                 []CollectionScope{},
		Indexes:                     []IndexSyncScope{},
		ConvertInvalidIds:           true,
		FullDocumentMode:            DefaultFullDocumentMode,
		IncrementalStreamPartitions: 1,
	}
}

func testJobTuning() JobTuningSnapshot {
	return JobTuningSnapshot{
		SaveThreshold:                  100,
		CheckpointIntervalMinutes:      5,
		FlushIntervalMs:                500,
		TargetMinPoolSize:              128,
		TargetMaxPoolSize:              256,
		IndexConcurrency:               1,
		InitialReadBatchSize:           8192,
		InitialWriteBatchSize:          128,
		InitialChannelBufferSize:       10,
		InitialMigrationWorkers:        5,
		ConcurrentCollections:          4,
		IncrementalReadBatchSize:       8192,
		IncrementalWriteBatchSize:      128,
		IncrementalWorkerCount:         4,
		StatsIntervalMinutes:           5,
		IncrementalIncomingQueueSize:   8192,
		IncrementalProcessingQueueSize: 4096,
		MaxReadPartitions:              8,
		MaxBackfillSplits:              128,
		MinDocsPerPartition:            10000,
		MinDocsForParallelReads:        50000,
		SampleSize:                     1000,
		WorkersPerPartition:            3,
		IDTypeForPartition:             "auto",
		BackfillRampUp: BackfillRampUpSnapshot{
			Strategy:         "static",
			RampRatePerMin:   10000,
			UpdateIntervalMs: 1000,
		},
		Retry: RetryTuningSnapshot{
			MaxRetries:   5,
			BaseDelayMs:  100,
			MaxDelayMs:   5000,
			MinBatchSize: 10,
		},
	}
}
