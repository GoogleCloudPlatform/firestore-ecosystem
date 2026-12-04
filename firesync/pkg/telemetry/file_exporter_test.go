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

package telemetry

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
)

func readSnapshotFile(t *testing.T, path string) Snapshot {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("os.ReadFile(%q) error = %v", path, err)
	}
	if len(data) == 0 || data[len(data)-1] != '\n' {
		t.Fatalf("snapshot file %q does not end with newline: %q", path, string(data))
	}
	var snap Snapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		t.Fatalf("json.Unmarshal(%q) error = %v; body=%q", path, err, string(data))
	}
	return snap
}

func countTempMetricFiles(t *testing.T, dir string) int {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("os.ReadDir(%q) error = %v", dir, err)
	}
	count := 0
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".firesync-metrics-") {
			count++
		}
	}
	return count
}

func sendExporterTick(t *testing.T, ft *fakeTickerController, ts time.Time) {
	t.Helper()
	select {
	case ft.tickCh <- ts:
	case <-time.After(testSyncTimeout):
		t.Fatalf("timed out sending exporter tick at %v", ts)
	}
}

func TestNewFileExporterValidationAndOptions(t *testing.T) {
	t.Parallel()

	src := &stubSnapshotter{snap: Snapshot{SchemaVersion: SchemaVersion, Phase: PhaseStarting}}
	for _, badPath := range []string{"", "   ", "\t\n "} {
		if _, err := NewFileExporter(badPath, src); err == nil {
			t.Fatalf("NewFileExporter(%q, src) error = nil, want non-nil", badPath)
		}
	}
	if _, err := NewFileExporter(filepath.Join(t.TempDir(), "metrics.json"), nil); err == nil {
		t.Fatal("NewFileExporter(validPath, nil) error = nil, want non-nil")
	}

	t.Run("ignored_options_and_path_clean", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		sep := string(filepath.Separator)
		rawPath := dir + sep + "sub" + sep + ".." + sep + "metrics.json"
		cleanPath := filepath.Join(dir, "metrics.json")

		exp, ft := newTestFileExporter(
			t, rawPath, src,
			nil,
			WithFileExportInterval(0),
			WithFileExportInterval(-2*time.Second),
			WithFileExportErrorHandler(nil),
		)
		if err := exp.Start(t.Context()); err != nil {
			t.Fatalf("Start() error = %v", err)
		}
		if got := ft.waitCreated(t); got != DefaultFileExportInterval {
			t.Fatalf("ticker interval = %v, want %v", got, DefaultFileExportInterval)
		}
		if snap := readSnapshotFile(t, cleanPath); snap.Phase != PhaseStarting {
			t.Fatalf("snapshot at cleaned path %q = %+v, want Phase=STARTING", cleanPath, snap)
		}
		// Replacing target with a directory verifies nil onError does not panic on tick failure.
		if err := os.Remove(cleanPath); err != nil {
			t.Fatalf("os.Remove(%q) error = %v", cleanPath, err)
		}
		if err := os.Mkdir(cleanPath, 0o755); err != nil {
			t.Fatalf("os.Mkdir(%q) error = %v", cleanPath, err)
		}
		sendExporterTick(t, ft, time.Now())
		sendExporterTick(t, ft, time.Now()) // blocks until first failing tick completes
		if err := exp.StopAndFlush(); err == nil {
			t.Fatal("StopAndFlush() onto directory error = nil, want non-nil")
		}
		ft.waitStopped(t)
		if err := os.Remove(cleanPath); err != nil {
			t.Fatalf("os.Remove(%q) error = %v", cleanPath, err)
		}
		if err := exp.StopAndFlush(); err != nil {
			t.Fatalf("StopAndFlush() after removing directory error = %v", err)
		}
		if tempFiles := countTempMetricFiles(t, dir); tempFiles != 0 {
			t.Fatalf("leftover temp files = %d, want 0", tempFiles)
		}
	})

	t.Run("valid_interval_and_error_handler", func(t *testing.T) {
		t.Parallel()
		path := filepath.Join(t.TempDir(), "metrics.json")
		errCh := make(chan error, 4)
		exp, ft := newTestFileExporter(
			t, path, src,
			WithFileExportInterval(5*time.Second),
			WithFileExportErrorHandler(func(err error) { errCh <- err }),
		)
		if err := exp.Start(t.Context()); err != nil {
			t.Fatalf("Start() error = %v", err)
		}
		if got := ft.waitCreated(t); got != 5*time.Second {
			t.Fatalf("ticker interval = %v, want 5s", got)
		}
		if len(errCh) != 0 {
			t.Fatalf("unexpected error handler calls before failure: %d", len(errCh))
		}
		if err := os.Remove(path); err != nil {
			t.Fatalf("os.Remove(%q) error = %v", path, err)
		}
		if err := os.Mkdir(path, 0o755); err != nil {
			t.Fatalf("os.Mkdir(%q) error = %v", path, err)
		}
		sendExporterTick(t, ft, time.Now())
		select {
		case err := <-errCh:
			if err == nil {
				t.Fatal("onError received nil error")
			}
		case <-time.After(testSyncTimeout):
			t.Fatal("timed out waiting for onError callback")
		}
		if err := os.Remove(path); err != nil {
			t.Fatalf("os.Remove(%q) error = %v", path, err)
		}
		if err := exp.StopAndFlush(); err != nil {
			t.Fatalf("StopAndFlush() error = %v", err)
		}
		ft.waitStopped(t)
	})
}

func TestFileExporterStartImmediateWriteAndPerms(t *testing.T) {
	t.Parallel()

	targetPath := filepath.Join(t.TempDir(), "nested", "dir", "metrics.json")
	wantSnap := Snapshot{SchemaVersion: SchemaVersion, PID: 4321, Mode: "live", Phase: PhaseStarting}
	src := &stubSnapshotter{snap: wantSnap}
	exp, ft := newTestFileExporter(t, targetPath, src, WithFileExportInterval(3*time.Second))

	if err := exp.Start(t.Context()); err != nil {
		t.Fatalf("Start() error = %v", err)
	}

	// File must already exist on disk synchronously before any tick arrives.
	if diff := cmp.Diff(wantSnap, readSnapshotFile(t, targetPath)); diff != "" {
		t.Errorf("immediate snapshot mismatch (-want +got):\n%s", diff)
	}
	if runtime.GOOS != "windows" {
		info, err := os.Stat(targetPath)
		if err != nil {
			t.Fatalf("os.Stat(%q) error = %v", targetPath, err)
		}
		if gotPerm := info.Mode().Perm(); gotPerm != 0o600 {
			t.Fatalf("file permissions = %04o, want 0600", gotPerm)
		}
	}
	if tempFiles := countTempMetricFiles(t, filepath.Dir(targetPath)); tempFiles != 0 {
		t.Fatalf("leftover temp files = %d, want 0", tempFiles)
	}
	if got := ft.waitCreated(t); got != 3*time.Second {
		t.Fatalf("newTicker interval = %v, want 3s", got)
	}
	if err := exp.StopAndFlush(); err != nil {
		t.Fatalf("StopAndFlush() error = %v", err)
	}
	ft.waitStopped(t)
}

func TestFileExporterPeriodicTicksAndErrorHandler(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC)

	t.Run("periodic_tick_atomic_update", func(t *testing.T) {
		t.Parallel()
		gate := newTestGate()
		defer gate.release()

		src := &stubSnapshotter{
			snap: Snapshot{SchemaVersion: SchemaVersion, Phase: PhaseStarting},
			onSnapshot: func(call int, current Snapshot) Snapshot {
				if call == 3 {
					gate.enterOnce()
				}
				return current
			},
		}
		path := filepath.Join(t.TempDir(), "metrics.json")
		exp, ft := newTestFileExporter(t, path, src)

		if err := exp.Start(t.Context()); err != nil {
			t.Fatalf("Start() error = %v", err)
		}
		ft.waitCreated(t)

		wantTick1 := Snapshot{SchemaVersion: SchemaVersion, Phase: PhaseBackfill, Backfill: BackfillSnapshot{DocsRead: 42}}
		src.Set(wantTick1)
		sendExporterTick(t, ft, t0.Add(time.Second))
		sendExporterTick(t, ft, t0.Add(2*time.Second)) // blocks until tick 1 completes WriteNow()
		gate.waitEntered(t)

		if diff := cmp.Diff(wantTick1, readSnapshotFile(t, path)); diff != "" {
			t.Errorf("snapshot after tick 1 mismatch (-want +got):\n%s", diff)
		}
		gate.release()
		if err := exp.StopAndFlush(); err != nil {
			t.Fatalf("StopAndFlush() error = %v", err)
		}
		ft.waitStopped(t)
	})

	t.Run("error_handler_background_ticks_only", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		path := filepath.Join(dir, "metrics.json")
		src := &stubSnapshotter{snap: Snapshot{SchemaVersion: SchemaVersion, Phase: PhaseStarting}}
		errCh := make(chan error, 4)
		exp, ft := newTestFileExporter(t, path, src, WithFileExportErrorHandler(func(err error) { errCh <- err }))

		if err := exp.Start(t.Context()); err != nil {
			t.Fatalf("Start() error = %v", err)
		}
		ft.waitCreated(t)

		// Replace target file with a directory so os.Rename fails.
		if err := os.Remove(path); err != nil {
			t.Fatalf("os.Remove(%q) error = %v", path, err)
		}
		if err := os.Mkdir(path, 0o755); err != nil {
			t.Fatalf("os.Mkdir(%q) error = %v", path, err)
		}

		// Synchronous WriteNow returns the error directly and must NOT invoke onError.
		if err := exp.WriteNow(); err == nil {
			t.Fatal("direct WriteNow onto directory error = nil, want non-nil")
		}
		if len(errCh) != 0 {
			t.Fatalf("onError invoked %d times on synchronous WriteNow, want 0", len(errCh))
		}

		sendExporterTick(t, ft, t0.Add(time.Second))
		select {
		case tickErr := <-errCh:
			if tickErr == nil {
				t.Fatal("received nil error from onError callback")
			}
		case <-time.After(testSyncTimeout):
			t.Fatal("timed out waiting for background tick error")
		}
		if tempFiles := countTempMetricFiles(t, dir); tempFiles != 0 {
			t.Fatalf("leftover temp files after tick error = %d, want 0", tempFiles)
		}

		if err := os.Remove(path); err != nil {
			t.Fatalf("os.Remove(dir %q) error = %v", path, err)
		}
		if err := exp.StopAndFlush(); err != nil {
			t.Fatalf("StopAndFlush() error = %v", err)
		}
		ft.waitStopped(t)
	})
}

func TestFileExporterWriteErrorCleanupAndStartFailure(t *testing.T) {
	t.Parallel()

	t.Run("marshal_error_preserves_existing_file", func(t *testing.T) {
		t.Parallel()
		dir := t.TempDir()
		path := filepath.Join(dir, "metrics.json")
		src := &stubSnapshotter{snap: Snapshot{SchemaVersion: SchemaVersion, Phase: PhaseBackfill}}
		exp, _ := newTestFileExporter(t, path, src)

		if err := exp.WriteNow(); err != nil {
			t.Fatalf("initial WriteNow() error = %v", err)
		}
		origBytes, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("os.ReadFile() error = %v", err)
		}

		src.Set(Snapshot{SchemaVersion: SchemaVersion, UptimeSeconds: math.NaN()})
		if err := exp.WriteNow(); err == nil {
			t.Fatal("WriteNow with NaN error = nil, want non-nil")
		}
		afterBytes, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("os.ReadFile() after error = %v", err)
		}
		if diff := cmp.Diff(string(origBytes), string(afterBytes)); diff != "" {
			t.Errorf("file modified on marshal error (-want +got):\n%s", diff)
		}
		if tempFiles := countTempMetricFiles(t, dir); tempFiles != 0 {
			t.Fatalf("leftover temp files after marshal error = %d, want 0", tempFiles)
		}
	})

	t.Run("blocked_parent_dir_and_retryable_start", func(t *testing.T) {
		t.Parallel()
		blockerFile := filepath.Join(t.TempDir(), "not-a-dir")
		if err := os.WriteFile(blockerFile, []byte("blocker"), 0o600); err != nil {
			t.Fatalf("os.WriteFile() error = %v", err)
		}
		expBlocked, ftBlocked := newTestFileExporter(t, filepath.Join(blockerFile, "metrics.json"), &stubSnapshotter{
			snap: Snapshot{SchemaVersion: SchemaVersion, Phase: PhaseStarting},
		})
		if err := expBlocked.Start(t.Context()); err == nil {
			t.Fatal("Start with file-blocked parent dir error = nil, want non-nil")
		}
		if ftBlocked.createCalls.Load() != 0 {
			t.Fatalf("ticker created %d times on failed Start, want 0", ftBlocked.createCalls.Load())
		}

		srcRetry := &stubSnapshotter{snap: Snapshot{SchemaVersion: SchemaVersion, UptimeSeconds: math.NaN()}}
		expRetry, ftRetry := newTestFileExporter(t, filepath.Join(t.TempDir(), "metrics.json"), srcRetry)
		if err := expRetry.Start(t.Context()); err == nil {
			t.Fatal("initial Start with NaN error = nil, want non-nil")
		}
		if ftRetry.createCalls.Load() != 0 {
			t.Fatalf("ticker created %d times on failing Start, want 0", ftRetry.createCalls.Load())
		}
		srcRetry.Set(Snapshot{SchemaVersion: SchemaVersion, Phase: PhaseStarting, UptimeSeconds: 1.0})
		if err := expRetry.Start(t.Context()); err != nil {
			t.Fatalf("retry Start() error = %v", err)
		}
		ftRetry.waitCreated(t)
		if err := expRetry.StopAndFlush(); err != nil {
			t.Fatalf("StopAndFlush() error = %v", err)
		}
		ftRetry.waitStopped(t)
	})

	t.Run("stop_during_failing_initial_write", func(t *testing.T) {
		t.Parallel()
		gate := newTestGate()
		defer gate.release()

		src := &stubSnapshotter{
			snap: Snapshot{SchemaVersion: SchemaVersion, UptimeSeconds: math.NaN()},
			onSnapshot: func(_ int, current Snapshot) Snapshot {
				gate.enterOnce()
				return current
			},
		}
		exp, ft := newTestFileExporter(t, filepath.Join(t.TempDir(), "metrics.json"), src)

		startErrCh := make(chan error, 1)
		go func() { startErrCh <- exp.Start(t.Context()) }()
		gate.waitEntered(t)

		exp.stateMu.Lock()
		stopCh := exp.stopCh
		exp.stateMu.Unlock()
		if stopCh == nil {
			t.Fatal("expected stopCh to be initialized before initial WriteNow")
		}

		stopErrCh := make(chan error, 1)
		go func() { stopErrCh <- exp.StopAndFlush() }()
		waitSignal(t, stopCh, "stopCh close")

		gate.release()
		select {
		case err := <-startErrCh:
			if err == nil {
				t.Fatal("Start during failing WriteNow error = nil, want non-nil")
			}
		case <-time.After(testSyncTimeout):
			t.Fatal("timed out waiting for Start")
		}
		select {
		case err := <-stopErrCh:
			if err == nil {
				t.Fatal("StopAndFlush after NaN snapshot error = nil, want non-nil")
			}
		case <-time.After(testSyncTimeout):
			t.Fatal("timed out waiting for StopAndFlush")
		}
		if ft.createCalls.Load() != 0 {
			t.Fatalf("ticker created %d times when Start failed, want 0", ft.createCalls.Load())
		}
		if err := exp.Start(t.Context()); !errors.Is(err, ErrFileExporterStopped) {
			t.Fatalf("Start after StopAndFlush error = %v, want ErrFileExporterStopped", err)
		}
	})
}

func TestFileExporterLifecycleEdgeCases(t *testing.T) {
	t.Parallel()

	t.Run("write_before_start_idempotent_and_post_stop", func(t *testing.T) {
		t.Parallel()
		path := filepath.Join(t.TempDir(), "metrics.json")
		src := &stubSnapshotter{snap: Snapshot{SchemaVersion: SchemaVersion, Phase: PhaseStarting}}
		exp, ft := newTestFileExporter(t, path, src)

		if err := exp.WriteNow(); err != nil {
			t.Fatalf("pre-Start WriteNow() error = %v", err)
		}
		if snap := readSnapshotFile(t, path); snap.Phase != PhaseStarting {
			t.Fatalf("pre-Start snapshot phase = %q, want STARTING", snap.Phase)
		}

		src.Set(Snapshot{SchemaVersion: SchemaVersion, Phase: PhaseBackfill})
		var nilCtx context.Context
		if err := exp.Start(nilCtx); err != nil {
			t.Fatalf("Start(nil) error = %v", err)
		}
		if err := exp.Start(t.Context()); err != nil {
			t.Fatalf("second Start() error = %v", err)
		}
		ft.waitCreated(t)
		if got := ft.createCalls.Load(); got != 1 {
			t.Fatalf("ticker createCalls = %d, want 1", got)
		}
		if got := src.Calls(); got != 2 {
			t.Fatalf("SnapshotNow calls = %d, want 2 (1 pre-Start + 1 Start)", got)
		}

		src.Set(Snapshot{SchemaVersion: SchemaVersion, Phase: PhaseDone})
		var stopWG sync.WaitGroup
		for g := 0; g < 10; g++ {
			stopWG.Add(1)
			go func() {
				defer stopWG.Done()
				if err := exp.StopAndFlush(); err != nil {
					t.Errorf("concurrent StopAndFlush() error = %v", err)
				}
			}()
		}
		stopWG.Wait()
		if err := exp.StopAndFlush(); err != nil {
			t.Fatalf("repeated StopAndFlush() error = %v", err)
		}
		ft.waitStopped(t)
		if got := ft.stopCalls.Load(); got != 1 {
			t.Fatalf("ticker stopCalls = %d, want 1", got)
		}
		if snap := readSnapshotFile(t, path); snap.Phase != PhaseDone {
			t.Fatalf("post-StopAndFlush phase = %q, want DONE", snap.Phase)
		}
		if err := exp.Start(t.Context()); !errors.Is(err, ErrFileExporterStopped) {
			t.Fatalf("Start after StopAndFlush error = %v, want ErrFileExporterStopped", err)
		}
		if got := ft.createCalls.Load(); got != 1 {
			t.Fatalf("ticker createCalls after stopped Start = %d, want 1", got)
		}

		src.Set(Snapshot{SchemaVersion: SchemaVersion, Phase: PhaseFailed})
		if err := exp.WriteNow(); err != nil {
			t.Fatalf("post-StopAndFlush WriteNow() error = %v", err)
		}
		if snap := readSnapshotFile(t, path); snap.Phase != PhaseFailed {
			t.Fatalf("post-StopAndFlush WriteNow phase = %q, want FAILED", snap.Phase)
		}
	})

	t.Run("stop_before_start", func(t *testing.T) {
		t.Parallel()
		path := filepath.Join(t.TempDir(), "metrics.json")
		src := &stubSnapshotter{snap: Snapshot{SchemaVersion: SchemaVersion, Phase: PhaseInterrupted}}
		exp, ft := newTestFileExporter(t, path, src)

		if err := exp.StopAndFlush(); err != nil {
			t.Fatalf("pre-Start StopAndFlush() error = %v", err)
		}
		if snap := readSnapshotFile(t, path); snap.Phase != PhaseInterrupted {
			t.Fatalf("pre-Start StopAndFlush phase = %q, want INTERRUPTED", snap.Phase)
		}
		if err := exp.Start(t.Context()); !errors.Is(err, ErrFileExporterStopped) {
			t.Fatalf("Start after pre-Start StopAndFlush error = %v, want ErrFileExporterStopped", err)
		}
		if ft.createCalls.Load() != 0 {
			t.Fatalf("ticker createCalls = %d, want 0", ft.createCalls.Load())
		}
	})

	t.Run("pre_canceled_context", func(t *testing.T) {
		t.Parallel()
		path := filepath.Join(t.TempDir(), "metrics.json")
		exp, ft := newTestFileExporter(t, path, &stubSnapshotter{
			snap: Snapshot{SchemaVersion: SchemaVersion, Phase: PhaseStarting},
		})
		canceledCtx, cancel := context.WithCancel(t.Context())
		cancel()

		if err := exp.Start(canceledCtx); err != nil {
			t.Fatalf("Start(canceledCtx) error = %v", err)
		}
		if snap := readSnapshotFile(t, path); snap.Phase != PhaseStarting {
			t.Fatalf("canceled Start snapshot phase = %q, want STARTING", snap.Phase)
		}
		if ft.createCalls.Load() != 0 {
			t.Fatalf("canceled Start created ticker %d times, want 0", ft.createCalls.Load())
		}
		if err := exp.StopAndFlush(); err != nil {
			t.Fatalf("StopAndFlush() error = %v", err)
		}
	})

	t.Run("cancel_active_context", func(t *testing.T) {
		t.Parallel()
		exp, ft := newTestFileExporter(t, filepath.Join(t.TempDir(), "metrics.json"), &stubSnapshotter{
			snap: Snapshot{SchemaVersion: SchemaVersion, Phase: PhaseStreamingCDC},
		})
		runCtx, runCancel := context.WithCancel(t.Context())
		if err := exp.Start(runCtx); err != nil {
			t.Fatalf("Start(runCtx) error = %v", err)
		}
		ft.waitCreated(t)

		exp.stateMu.Lock()
		doneCh := exp.doneCh
		exp.stateMu.Unlock()

		runCancel()
		waitSignal(t, doneCh, "run loop exit")
		ft.waitStopped(t)
		if got := ft.stopCalls.Load(); got != 1 {
			t.Fatalf("ctx cancel ticker stopCalls = %d, want 1", got)
		}
		if err := exp.StopAndFlush(); err != nil {
			t.Fatalf("StopAndFlush() error = %v", err)
		}
	})

	t.Run("stop_during_succeeding_initial_write", func(t *testing.T) {
		t.Parallel()
		gate := newTestGate()
		defer gate.release()

		path := filepath.Join(t.TempDir(), "metrics.json")
		src := &stubSnapshotter{
			snap: Snapshot{SchemaVersion: SchemaVersion, Phase: PhaseStarting},
			onSnapshot: func(_ int, current Snapshot) Snapshot {
				gate.enterOnce()
				return current
			},
		}
		exp, ft := newTestFileExporter(t, path, src)

		startErrCh := make(chan error, 1)
		go func() { startErrCh <- exp.Start(t.Context()) }()
		gate.waitEntered(t)

		exp.stateMu.Lock()
		stopCh := exp.stopCh
		exp.stateMu.Unlock()

		stopErrCh := make(chan error, 1)
		go func() { stopErrCh <- exp.StopAndFlush() }()
		waitSignal(t, stopCh, "stopCh close")

		src.Set(Snapshot{SchemaVersion: SchemaVersion, Phase: PhaseDone})
		gate.release()
		select {
		case err := <-startErrCh:
			if err != nil {
				t.Fatalf("Start during concurrent StopAndFlush error = %v", err)
			}
		case <-time.After(testSyncTimeout):
			t.Fatal("timed out waiting for Start")
		}
		select {
		case err := <-stopErrCh:
			if err != nil {
				t.Fatalf("StopAndFlush during concurrent Start error = %v", err)
			}
		case <-time.After(testSyncTimeout):
			t.Fatal("timed out waiting for StopAndFlush")
		}
		if ft.createCalls.Load() != 0 {
			t.Fatalf("ticker created %d times when StopAndFlush raced initial write, want 0", ft.createCalls.Load())
		}
		if snap := readSnapshotFile(t, path); snap.Phase != PhaseDone {
			t.Fatalf("final snapshot phase = %q, want DONE", snap.Phase)
		}
	})
}

func TestFileExporterConcurrentReadersAndWritersRace(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "metrics.json")
	var docs atomic.Int64
	src := &stubSnapshotter{
		onSnapshot: func(_ int, _ Snapshot) Snapshot {
			d := docs.Load()
			return Snapshot{
				SchemaVersion: SchemaVersion,
				PID:           888,
				Mode:          "live",
				Phase:         PhaseBackfill,
				Backfill:      BackfillSnapshot{TargetDocs: 10000, DocsRead: d, DocsApplied: d},
			}
		},
	}
	exp, ft := newTestFileExporter(t, path, src)
	if err := exp.Start(t.Context()); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	ft.waitCreated(t)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 1; i <= 40; i++ {
			docs.Store(int64(i * 10))
			select {
			case ft.tickCh <- t0.Add(time.Duration(i) * time.Second):
			case <-time.After(testSyncTimeout):
				t.Errorf("timed out sending tick %d", i)
				return
			}
		}
	}()

	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 25; i++ {
				if err := exp.WriteNow(); err != nil {
					t.Errorf("concurrent WriteNow() error = %v", err)
				}
			}
		}()
	}

	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				data, err := os.ReadFile(path)
				if err != nil {
					t.Errorf("concurrent os.ReadFile() error = %v", err)
					continue
				}
				if len(data) == 0 || data[len(data)-1] != '\n' {
					t.Errorf("observed partial or unterminated JSON file: %q", string(data))
					continue
				}
				var snap Snapshot
				if err := json.Unmarshal(data, &snap); err != nil || snap.SchemaVersion != SchemaVersion || snap.PID != 888 {
					t.Errorf("concurrent snapshot invalid: err=%v snap=%+v", err, snap)
				}
			}
		}()
	}

	wg.Wait()
	docs.Store(9999)
	if err := exp.StopAndFlush(); err != nil {
		t.Fatalf("StopAndFlush() error = %v", err)
	}
	ft.waitStopped(t)

	if got := readSnapshotFile(t, path).Backfill.DocsApplied; got != 9999 {
		t.Fatalf("final DocsApplied = %d, want 9999", got)
	}
	if tempFiles := countTempMetricFiles(t, filepath.Dir(path)); tempFiles != 0 {
		t.Fatalf("leftover temp files = %d, want 0", tempFiles)
	}
}

func TestFileExporterTerminalFlushAfterSamplerStop(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC)
	clock := newFakeClock(t0)
	counters := &stubCounters{rc: RawCounters{Phase: PhaseBackfill, Backfill: BackfillCounters{TargetDocs: 100}}}
	sampler, samplerFT := newTestSampler(t, Metadata{PID: 777, Mode: "live"}, counters.Get, WithClock(clock.Now))
	path := filepath.Join(t.TempDir(), "metrics.json")
	exp, expFT := newTestFileExporter(t, path, sampler)

	sampler.Start(t.Context())
	samplerFT.waitCreated(t)
	if err := exp.Start(t.Context()); err != nil {
		t.Fatalf("exp.Start() error = %v", err)
	}
	expFT.waitCreated(t)

	for sec := 1; sec <= 5; sec++ {
		fireSamplerTick(t, samplerFT, clock, counters, time.Second, RawCounters{
			Phase: PhaseBackfill,
			Backfill: BackfillCounters{
				TargetDocs:  100,
				DocsRead:    int64(sec * 10),
				DocsApplied: int64(sec * 10),
				BytesRead:   int64(sec * 1000),
			},
		})
	}

	// Update counters to DONE and advance clock, then stop Sampler BEFORE StopAndFlush.
	clock.Advance(5 * time.Second)
	counters.Set(RawCounters{
		Phase:    PhaseDone,
		Backfill: BackfillCounters{TargetDocs: 100, DocsRead: 100, DocsApplied: 100, BytesRead: 10000},
	})

	sampler.Stop()
	samplerFT.waitStopped(t)
	if err := exp.StopAndFlush(); err != nil {
		t.Fatalf("exp.StopAndFlush() error = %v", err)
	}
	expFT.waitStopped(t)

	want := Snapshot{
		SchemaVersion: SchemaVersion,
		PID:           777,
		Mode:          "live",
		Phase:         PhaseDone,
		StartedAt:     t0,
		UpdatedAt:     t0.Add(10 * time.Second),
		UptimeSeconds: 10.0,
		Backfill: BackfillSnapshot{
			TargetDocs:  100,
			DocsRead:    100,
			DocsApplied: 100,
			BytesRead:   10000,
			ProgressPct: float64Ptr(100.0),
			ETASeconds:  float64Ptr(0.0),
		},
		CDC: CDCSnapshot{Lag: CDCLagSnapshot{WindowSeconds: 10.0}},
		Rates: ThroughputRates{
			Window10s: RateWindow{
				WindowSeconds:             10.0,
				BackfillReadDocsPerSec:    10.0,
				BackfillAppliedDocsPerSec: 10.0,
				BackfillReadBytesPerSec:   1000.0,
			},
			Window60s: RateWindow{
				WindowSeconds:             10.0,
				BackfillReadDocsPerSec:    10.0,
				BackfillAppliedDocsPerSec: 10.0,
				BackfillReadBytesPerSec:   1000.0,
			},
		},
	}
	if diff := cmp.Diff(want, readSnapshotFile(t, path), approxFloat); diff != "" {
		t.Errorf("terminal flushed snapshot mismatch (-want +got):\n%s", diff)
	}
}

func TestFileExporterConcurrentStart(t *testing.T) {
	t.Parallel()

	type startResult struct {
		err          error
		afterRelease bool
		data         []byte
		readErr      error
	}

	okSnap := Snapshot{SchemaVersion: SchemaVersion, PID: 101, Phase: PhaseStarting}
	nanSnap := Snapshot{SchemaVersion: SchemaVersion, UptimeSeconds: math.NaN()}
	recoveredSnap := Snapshot{SchemaVersion: SchemaVersion, PID: 202, Phase: PhaseStarting, UptimeSeconds: 1.0}

	for _, tc := range []struct {
		name      string
		call1Snap Snapshot
		call2Snap Snapshot
		wantErr1  bool
		wantErr2  bool
		wantCalls int
	}{
		{
			name:      "succeeding_initial_write",
			call1Snap: okSnap,
			wantCalls: 1,
		},
		{
			name:      "persistent_initial_error",
			call1Snap: nanSnap,
			call2Snap: nanSnap,
			wantErr1:  true,
			wantErr2:  true,
			wantCalls: 2,
		},
		{
			name:      "transient_initial_error",
			call1Snap: nanSnap,
			call2Snap: recoveredSnap,
			wantErr1:  true,
			wantCalls: 2,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			gate := newTestGate()
			defer gate.release()

			var released atomic.Bool
			path := filepath.Join(t.TempDir(), "metrics.json")
			src := &stubSnapshotter{
				onSnapshot: func(call int, _ Snapshot) Snapshot {
					if call == 1 {
						gate.enterOnce()
						return tc.call1Snap
					}
					return tc.call2Snap
				},
			}
			exp, ft := newTestFileExporter(t, path, src)

			start1ErrCh := make(chan error, 1)
			go func() { start1ErrCh <- exp.Start(t.Context()) }()
			gate.waitEntered(t)

			if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("os.Stat(%q) before initial write completed = %v, want os.ErrNotExist", path, err)
			}

			g2Launched := make(chan struct{})
			g2ResCh := make(chan startResult, 1)
			go func() {
				close(g2Launched)
				err := exp.Start(t.Context())
				after := released.Load()
				data, readErr := os.ReadFile(path)
				g2ResCh <- startResult{err: err, afterRelease: after, data: data, readErr: readErr}
			}()

			waitSignal(t, g2Launched, "second Start launch")
			for i := 0; i < 16; i++ {
				runtime.Gosched()
			}
			select {
			case res := <-g2ResCh:
				t.Fatalf("second Start returned early while first Start was in flight: %+v", res)
			default:
			}

			released.Store(true)
			gate.release()

			var err1 error
			select {
			case err1 = <-start1ErrCh:
			case <-time.After(testSyncTimeout):
				t.Fatal("timed out waiting for first Start")
			}
			if (err1 != nil) != tc.wantErr1 {
				t.Fatalf("first Start error = %v, wantErr=%v", err1, tc.wantErr1)
			}

			var res2 startResult
			select {
			case res2 = <-g2ResCh:
			case <-time.After(testSyncTimeout):
				t.Fatal("timed out waiting for second Start")
			}
			if !res2.afterRelease {
				t.Fatal("second Start returned before first Start was released")
			}
			if (res2.err != nil) != tc.wantErr2 {
				t.Fatalf("second Start error = %v, wantErr=%v", res2.err, tc.wantErr2)
			}
			if got := src.Calls(); got != tc.wantCalls {
				t.Fatalf("SnapshotNow calls = %d, want %d", got, tc.wantCalls)
			}

			if tc.wantErr2 {
				if got := ft.createCalls.Load(); got != 0 {
					t.Fatalf("ticker createCalls = %d, want 0", got)
				}
				// Verify failed concurrent Starts leave state cleanly reset for a later retry.
				src.onSnapshot = nil
				src.Set(okSnap)
				if err := exp.Start(t.Context()); err != nil {
					t.Fatalf("retry Start() after persistent error = %v", err)
				}
				ft.waitCreated(t)
				return
			}

			if res2.readErr != nil {
				t.Fatalf("os.ReadFile immediately after second Start error = %v", res2.readErr)
			}
			var snap2 Snapshot
			if err := json.Unmarshal(res2.data, &snap2); err != nil {
				t.Fatalf("json.Unmarshal immediately after second Start error = %v", err)
			}
			wantSnap := tc.call1Snap
			if tc.wantErr1 {
				wantSnap = tc.call2Snap
			}
			if diff := cmp.Diff(wantSnap, snap2); diff != "" {
				t.Errorf("snapshot visible after second Start mismatch (-want +got):\n%s", diff)
			}

			ft.waitCreated(t)
			if got := ft.createCalls.Load(); got != 1 {
				t.Fatalf("ticker createCalls = %d, want 1", got)
			}
			if err := exp.StopAndFlush(); err != nil {
				t.Fatalf("StopAndFlush() error = %v", err)
			}
			ft.waitStopped(t)
			if got := ft.stopCalls.Load(); got != 1 {
				t.Fatalf("ticker stopCalls = %d, want 1", got)
			}
		})
	}
}
