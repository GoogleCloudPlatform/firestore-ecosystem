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

//go:build !v1cli

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/state"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/migration"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/telemetry"
	"github.com/google/go-cmp/cmp"
	"github.com/sirupsen/logrus"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

const shutdownLogLine = "Received interrupt signal. Shutting down..."

// watchBuffer is a concurrency-safe bytes.Buffer that closes matched the first
// time target appears in the written output.
type watchBuffer struct {
	mu      sync.Mutex
	buf     bytes.Buffer
	target  []byte
	matched chan struct{}
	once    sync.Once
}

func newWatchBuffer(target string) *watchBuffer {
	return &watchBuffer{
		target:  []byte(target),
		matched: make(chan struct{}),
	}
}

func (w *watchBuffer) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	n, err := w.buf.Write(p)
	if len(w.target) > 0 && bytes.Contains(w.buf.Bytes(), w.target) {
		w.once.Do(func() { close(w.matched) })
	}
	return n, err
}

func (w *watchBuffer) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

// cancelOnStart cancels ctx in a background goroutine once started is closed,
// exiting cleanly via t.Cleanup if the test ends before started is closed.
func cancelOnStart(t *testing.T, started <-chan struct{}, cancel context.CancelFunc) {
	t.Helper()
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		select {
		case <-started:
			cancel()
		case <-stop:
		}
	}()
	t.Cleanup(func() {
		close(stop)
		<-done
	})
}

func waitForShutdownLog(ctx context.Context, matched, testDone <-chan struct{}) error {
	select {
	case <-ctx.Done():
	case <-testDone:
		return errors.New("test ended before context cancellation")
	}
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case <-matched:
		return nil
	case <-testDone:
		return errors.New("test ended before shutdown log")
	case <-timer.C:
		return errors.New("timed out waiting for shutdown log")
	}
}

type testConfigOption func(map[string]any)

func withTelemetry(tel map[string]any) testConfigOption {
	return func(cfg map[string]any) {
		if tel != nil {
			cfg["telemetry"] = tel
		}
	}
}

func withStateDir(dir string) testConfigOption {
	return func(cfg map[string]any) {
		cfg["stateDir"] = dir
	}
}

// writeTestConfig creates a temporary working directory, switches the test's working
// directory into it via t.Chdir, and writes a minimal valid config.json there.
func writeTestConfig(t *testing.T, fullDocMode string, opts ...testConfigOption) string {
	t.Helper()
	workDir := t.TempDir()
	t.Chdir(workDir)
	return writeTestConfigAt(t, filepath.Join(workDir, "config.json"), fullDocMode, opts...)
}

// writeTestConfigAt writes a minimal valid config JSON at cfgPath without changing
// the working directory.
func writeTestConfigAt(t *testing.T, cfgPath, fullDocMode string, opts ...testConfigOption) string {
	t.Helper()
	cfg := map[string]any{
		"databasePairs": []map[string]any{
			{
				"source": map[string]any{
					"connectionString": "mongodb://alice:s3cr3t-source-pass@source.example.com:27017/srcdb?tls=true",
					"database":         "srcdb",
				},
				"target": map[string]any{
					"connectionString": "mongodb://access_token:fake-target-oauth-token@target.example.com:443/tgtdb?tls=true",
					"database":         "tgtdb",
				},
			},
		},
	}
	if fullDocMode != "" {
		cfg["fullDocumentMode"] = fullDocMode
	}
	for _, opt := range opts {
		if opt != nil {
			opt(cfg)
		}
	}
	data, err := json.Marshal(cfg)
	if err != nil {
		t.Fatalf("json.Marshal config: %v", err)
	}
	if err := os.WriteFile(cfgPath, data, 0644); err != nil {
		t.Fatalf("os.WriteFile config: %v", err)
	}
	return cfgPath
}

func parseActiveConfigFromLog(t *testing.T, logOut string) (config.Config, string) {
	t.Helper()
	const quotedPrefix = `msg="Active Configuration:`
	if idx := strings.Index(logOut, quotedPrefix); idx >= 0 {
		rest := logOut[idx+len("msg="):]
		if nl := strings.IndexByte(rest, '\n'); nl >= 0 {
			rest = rest[:nl]
		}
		rest = strings.TrimRight(rest, "\r")
		msg, err := strconv.Unquote(rest)
		if err != nil {
			t.Fatalf("strconv.Unquote Active Configuration log line %q: %v", rest, err)
		}
		rawJSON := strings.TrimPrefix(msg, "Active Configuration:\n")
		var cfg config.Config
		if err := json.Unmarshal([]byte(rawJSON), &cfg); err != nil {
			t.Fatalf("json.Unmarshal Active Configuration: %v\nraw:\n%s", err, rawJSON)
		}
		return cfg, rawJSON
	}

	const rawPrefix = "Active Configuration:\n"
	idx := strings.Index(logOut, rawPrefix)
	if idx < 0 {
		t.Fatalf("log output missing Active Configuration:\n%s", logOut)
	}
	var cfg config.Config
	rawTail := logOut[idx+len(rawPrefix):]
	if err := json.NewDecoder(strings.NewReader(rawTail)).Decode(&cfg); err != nil {
		t.Fatalf("decode raw Active Configuration: %v\nraw:\n%s", err, rawTail)
	}
	return cfg, rawTail
}

func assertFileClosed(t *testing.T, f *os.File) {
	t.Helper()
	if f == nil {
		t.Fatal("expected opened log file handle, got nil")
	}
	_, err := f.Write([]byte("after close"))
	if !errors.Is(err, os.ErrClosed) {
		t.Fatalf("post-shutdown file.Write error = %v, want os.ErrClosed", err)
	}
}

func readFileString(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("os.ReadFile(%q): %v", path, err)
	}
	return string(data)
}

func TestRun(t *testing.T) {
	t.Run("help_flag", func(t *testing.T) {
		var stdout bytes.Buffer
		fdCalled := false
		migratorCalled := false

		deps := runDeps{
			maximizeFDLimit: func(*logger.Logger) { fdCalled = true },
			runMigrator: func(context.Context, *migration.Migrator, *config.Config, cliOptions, *logger.Logger) error {
				migratorCalled = true
				return nil
			},
		}

		err := runWithDeps(context.Background(), []string{"-help"}, &stdout, nil, deps)
		if err != nil {
			t.Fatalf("runWithDeps(-help) error = %v, want nil", err)
		}
		if fdCalled || migratorCalled {
			t.Fatalf("unexpected side effects: fdCalled=%v migratorCalled=%v", fdCalled, migratorCalled)
		}
		if !strings.Contains(stdout.String(), "FireSync - MongoDB to Firestore Migration Tool") {
			t.Errorf("stdout = %q, want usage header", stdout.String())
		}
	})

	t.Run("invalid_flag", func(t *testing.T) {
		var stdout bytes.Buffer
		fdCalled := false
		migratorCalled := false

		deps := runDeps{
			maximizeFDLimit: func(*logger.Logger) { fdCalled = true },
			runMigrator: func(context.Context, *migration.Migrator, *config.Config, cliOptions, *logger.Logger) error {
				migratorCalled = true
				return nil
			},
		}

		err := runWithDeps(context.Background(), []string{"-unknown-flag"}, &stdout, nil, deps)
		if err == nil {
			t.Fatal("runWithDeps(-unknown-flag) error = nil, want non-nil")
		}
		if fdCalled || migratorCalled {
			t.Fatalf("unexpected side effects: fdCalled=%v migratorCalled=%v", fdCalled, migratorCalled)
		}
	})

	t.Run("disabled_backfill_and_cdc", func(t *testing.T) {
		var stdout bytes.Buffer
		fdCalled := false
		migratorCalled := false

		deps := runDeps{
			maximizeFDLimit: func(*logger.Logger) { fdCalled = true },
			runMigrator: func(context.Context, *migration.Migrator, *config.Config, cliOptions, *logger.Logger) error {
				migratorCalled = true
				return nil
			},
		}

		err := runWithDeps(context.Background(), []string{"-mode=backfill-and-cdc"}, &stdout, nil, deps)
		assertBackfillAndCDCDisabledError(t, err)
		if fdCalled || migratorCalled {
			t.Fatalf("unexpected side effects: fdCalled=%v migratorCalled=%v", fdCalled, migratorCalled)
		}
	})

	t.Run("invalid_log_file_path", func(t *testing.T) {
		var stdout bytes.Buffer
		fdCalled := false
		migratorCalled := false
		badLogPath := filepath.Join(t.TempDir(), "missing-parent", "firesync.log")

		deps := runDeps{
			maximizeFDLimit: func(*logger.Logger) { fdCalled = true },
			runMigrator: func(context.Context, *migration.Migrator, *config.Config, cliOptions, *logger.Logger) error {
				migratorCalled = true
				return nil
			},
		}

		err := runWithDeps(context.Background(), []string{"-log-file=" + badLogPath}, &stdout, nil, deps)
		if err == nil {
			t.Fatal("runWithDeps with invalid -log-file error = nil, want non-nil")
		}
		if !strings.Contains(err.Error(), "failed to open log file") {
			t.Errorf("error = %q, want 'failed to open log file'", err.Error())
		}
		if fdCalled || migratorCalled {
			t.Fatalf("unexpected side effects: fdCalled=%v migratorCalled=%v", fdCalled, migratorCalled)
		}
	})

	t.Run("missing_config_persists_error_and_closes_log_file", func(t *testing.T) {
		var stdout bytes.Buffer
		logPath := filepath.Join(t.TempDir(), "firesync.log")
		missingCfg := filepath.Join(t.TempDir(), "does-not-exist.json")
		migratorCalled := false
		var openedFile *os.File

		deps := runDeps{
			maximizeFDLimit: func(*logger.Logger) {},
			openLogFile: func(l *logger.Logger, p string) (*os.File, error) {
				f, err := l.SetOutputFile(p)
				openedFile = f
				return f, err
			},
			runMigrator: func(context.Context, *migration.Migrator, *config.Config, cliOptions, *logger.Logger) error {
				migratorCalled = true
				return nil
			},
		}

		err := runWithDeps(context.Background(), []string{"-config=" + missingCfg, "-log-file=" + logPath}, &stdout, nil, deps)
		if err == nil {
			t.Fatal("runWithDeps with missing config error = nil, want non-nil")
		}
		if !strings.Contains(err.Error(), "failed to load configuration") {
			t.Errorf("error = %q, want 'failed to load configuration'", err.Error())
		}
		if migratorCalled {
			t.Fatal("runMigrator should not be called on config load failure")
		}
		assertFileClosed(t, openedFile)

		fileContent := readFileString(t, logPath)
		for _, out := range []string{stdout.String(), fileContent} {
			if !strings.Contains(out, "Failed to load configuration") {
				t.Errorf("output missing config load error: %q", out)
			}
		}
	})

	t.Run("invalid_json_config_persists_error", func(t *testing.T) {
		var stdout bytes.Buffer
		tmpDir := t.TempDir()
		logPath := filepath.Join(tmpDir, "firesync.log")
		badCfgPath := filepath.Join(tmpDir, "bad.json")
		if err := os.WriteFile(badCfgPath, []byte(`{"databasePairs": [invalid}`), 0644); err != nil {
			t.Fatalf("os.WriteFile: %v", err)
		}
		var openedFile *os.File

		deps := runDeps{
			maximizeFDLimit: func(*logger.Logger) {},
			openLogFile: func(l *logger.Logger, p string) (*os.File, error) {
				f, err := l.SetOutputFile(p)
				openedFile = f
				return f, err
			},
			runMigrator: func(context.Context, *migration.Migrator, *config.Config, cliOptions, *logger.Logger) error {
				t.Fatal("runMigrator should not be called on invalid JSON config")
				return nil
			},
		}

		err := runWithDeps(context.Background(), []string{"-config=" + badCfgPath, "-log-file=" + logPath}, &stdout, nil, deps)
		if err == nil {
			t.Fatal("runWithDeps with invalid JSON config error = nil, want non-nil")
		}
		assertFileClosed(t, openedFile)

		fileContent := readFileString(t, logPath)
		for _, out := range []string{stdout.String(), fileContent} {
			if !strings.Contains(out, "Failed to load configuration") {
				t.Errorf("output missing config error: %q", out)
			}
		}
	})

	t.Run("full_document_mode_override_and_sanitized_config_logging", func(t *testing.T) {
		var stdout bytes.Buffer
		cfgPath := writeTestConfig(t, config.FullDocumentModeDefault)
		logPath := filepath.Join(t.TempDir(), "firesync.log")
		var openedFile *os.File
		var seenFullDocMode string
		var seenLevel logrus.Level

		deps := runDeps{
			maximizeFDLimit: func(*logger.Logger) {},
			openLogFile: func(l *logger.Logger, p string) (*os.File, error) {
				f, err := l.SetOutputFile(p)
				openedFile = f
				return f, err
			},
			runMigrator: func(_ context.Context, _ *migration.Migrator, cfg *config.Config, opts cliOptions, log *logger.Logger) error {
				seenFullDocMode = cfg.FullDocumentMode
				seenLevel = log.GetLevel()
				return nil
			},
		}

		args := []string{
			"-config=" + cfgPath,
			"-mode=backfill-only",
			"-full-document-mode=whenAvailable",
			"-log-level=debug",
			"-log-file=" + logPath,
		}
		err := runWithDeps(context.Background(), args, &stdout, nil, deps)
		if err != nil {
			t.Fatalf("runWithDeps error = %v, want nil", err)
		}
		assertFileClosed(t, openedFile)

		if seenFullDocMode != config.FullDocumentModeWhenAvailable {
			t.Errorf("cfg.FullDocumentMode = %q, want %q", seenFullDocMode, config.FullDocumentModeWhenAvailable)
		}
		if seenLevel != logrus.DebugLevel {
			t.Errorf("log.GetLevel() = %v, want %v", seenLevel, logrus.DebugLevel)
		}

		fileContent := readFileString(t, logPath)
		for _, out := range []string{stdout.String(), fileContent} {
			if !strings.Contains(out, "Active Configuration:") {
				t.Errorf("output missing Active Configuration: %q", out)
			}
			if !strings.Contains(out, config.FullDocumentModeWhenAvailable) {
				t.Errorf("output missing overridden fullDocumentMode: %q", out)
			}
			if !strings.Contains(out, "*****") {
				t.Errorf("output missing masked password placeholder: %q", out)
			}
			if strings.Contains(out, "s3cr3t-source-pass") || strings.Contains(out, "fake-target-oauth-token") {
				t.Errorf("output leaked raw credential: %q", out)
			}
			if !strings.Contains(out, "Process completed in") {
				t.Errorf("output missing bounded-mode completion log: %q", out)
			}
		}
	})

	t.Run("full_document_mode_preserved_from_config", func(t *testing.T) {
		var stdout bytes.Buffer
		cfgPath := writeTestConfig(t, config.FullDocumentModeRequired)
		var seenFullDocMode string

		deps := runDeps{
			maximizeFDLimit: func(*logger.Logger) {},
			runMigrator: func(_ context.Context, _ *migration.Migrator, cfg *config.Config, _ cliOptions, _ *logger.Logger) error {
				seenFullDocMode = cfg.FullDocumentMode
				return nil
			},
		}

		err := runWithDeps(context.Background(), []string{"-config=" + cfgPath, "-mode=backfill-only"}, &stdout, nil, deps)
		if err != nil {
			t.Fatalf("runWithDeps error = %v, want nil", err)
		}
		if seenFullDocMode != config.FullDocumentModeRequired {
			t.Errorf("cfg.FullDocumentMode = %q, want %q", seenFullDocMode, config.FullDocumentModeRequired)
		}
		if !strings.Contains(stdout.String(), "Process completed in") {
			t.Errorf("stdout missing bounded-mode completion log: %q", stdout.String())
		}
	})

	t.Run("graceful_cancel_cdc_only_returns_nil", func(t *testing.T) {
		stdout := newWatchBuffer(shutdownLogLine)
		cfgPath := writeTestConfig(t, "")
		logPath := filepath.Join(t.TempDir(), "firesync.log")
		var openedFile *os.File

		started := make(chan struct{})
		testDone := make(chan struct{})
		runnerDone := make(chan struct{})
		t.Cleanup(func() {
			close(testDone)
			select {
			case <-started:
				<-runnerDone
			default:
			}
		})

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		cancelOnStart(t, started, cancel)

		deps := runDeps{
			maximizeFDLimit: func(*logger.Logger) {},
			openLogFile: func(l *logger.Logger, p string) (*os.File, error) {
				f, err := l.SetOutputFile(p)
				openedFile = f
				return f, err
			},
			runMigrator: func(ctx context.Context, _ *migration.Migrator, _ *config.Config, _ cliOptions, _ *logger.Logger) error {
				defer close(runnerDone)
				close(started)
				if err := waitForShutdownLog(ctx, stdout.matched, testDone); err != nil {
					return err
				}
				return ctx.Err()
			},
		}

		err := runWithDeps(ctx, []string{"-config=" + cfgPath, "-mode=cdc-only", "-log-file=" + logPath}, stdout, nil, deps)
		if err != nil {
			t.Fatalf("runWithDeps graceful cancel error = %v, want nil", err)
		}
		assertFileClosed(t, openedFile)

		fileContent := readFileString(t, logPath)
		for _, out := range []string{stdout.String(), fileContent} {
			if !strings.Contains(out, shutdownLogLine) {
				t.Errorf("output missing interrupt log: %q", out)
			}
			if !strings.Contains(out, "Process stopped due to user interrupt (Ctrl+C)") {
				t.Errorf("output missing Ctrl+C stop log: %q", out)
			}
			if strings.Contains(out, "Process completed in") {
				t.Errorf("output unexpectedly contains completion log on cancel: %q", out)
			}
		}
	})

	t.Run("graceful_cancel_wrapped_error_returns_nil", func(t *testing.T) {
		stdout := newWatchBuffer(shutdownLogLine)
		cfgPath := writeTestConfig(t, "")

		started := make(chan struct{})
		testDone := make(chan struct{})
		runnerDone := make(chan struct{})
		t.Cleanup(func() {
			close(testDone)
			select {
			case <-started:
				<-runnerDone
			default:
			}
		})

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		cancelOnStart(t, started, cancel)

		deps := runDeps{
			maximizeFDLimit: func(*logger.Logger) {},
			runMigrator: func(ctx context.Context, _ *migration.Migrator, _ *config.Config, _ cliOptions, _ *logger.Logger) error {
				defer close(runnerDone)
				close(started)
				if err := waitForShutdownLog(ctx, stdout.matched, testDone); err != nil {
					return err
				}
				return fmt.Errorf("pair 0 stopped: %w", context.Canceled)
			},
		}

		err := runWithDeps(ctx, []string{"-config=" + cfgPath, "-mode=cdc-only"}, stdout, nil, deps)
		if err != nil {
			t.Fatalf("runWithDeps wrapped cancel error = %v, want nil", err)
		}
		out := stdout.String()
		if !strings.Contains(out, shutdownLogLine) {
			t.Errorf("stdout missing interrupt log: %q", out)
		}
		if !strings.Contains(out, "Process stopped due to user interrupt (Ctrl+C)") {
			t.Errorf("stdout missing Ctrl+C stop log: %q", out)
		}
		if strings.Contains(out, "Process completed in") {
			t.Errorf("stdout unexpectedly contains completion log on cancel: %q", out)
		}
	})

	t.Run("graceful_cancel_bounded_mode_nil_return_suppresses_completion_log", func(t *testing.T) {
		stdout := newWatchBuffer(shutdownLogLine)
		cfgPath := writeTestConfig(t, "")

		started := make(chan struct{})
		testDone := make(chan struct{})
		runnerDone := make(chan struct{})
		t.Cleanup(func() {
			close(testDone)
			select {
			case <-started:
				<-runnerDone
			default:
			}
		})

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		cancelOnStart(t, started, cancel)

		deps := runDeps{
			maximizeFDLimit: func(*logger.Logger) {},
			runMigrator: func(ctx context.Context, _ *migration.Migrator, _ *config.Config, _ cliOptions, _ *logger.Logger) error {
				defer close(runnerDone)
				close(started)
				if err := waitForShutdownLog(ctx, stdout.matched, testDone); err != nil {
					return err
				}
				return nil
			},
		}

		err := runWithDeps(ctx, []string{"-config=" + cfgPath, "-mode=retry-dlq"}, stdout, nil, deps)
		if err != nil {
			t.Fatalf("runWithDeps canceled bounded mode error = %v, want nil", err)
		}
		out := stdout.String()
		if !strings.Contains(out, shutdownLogLine) {
			t.Errorf("stdout missing interrupt log: %q", out)
		}
		if strings.Contains(out, "Process completed in") {
			t.Errorf("stdout unexpectedly contains completion log on canceled bounded mode: %q", out)
		}
	})

	t.Run("bounded_mode_cancel_error_without_parent_cancel_suppresses_completion_log", func(t *testing.T) {
		var stdout bytes.Buffer
		cfgPath := writeTestConfig(t, "")

		deps := runDeps{
			maximizeFDLimit: func(*logger.Logger) {},
			runMigrator: func(context.Context, *migration.Migrator, *config.Config, cliOptions, *logger.Logger) error {
				return fmt.Errorf("wrapped: %w", context.Canceled)
			},
		}

		err := runWithDeps(context.Background(), []string{"-config=" + cfgPath, "-mode=backfill-only"}, &stdout, nil, deps)
		if err != nil {
			t.Fatalf("runWithDeps error = %v, want nil", err)
		}
		out := stdout.String()
		if !strings.Contains(out, "Process stopped due to user interrupt (Ctrl+C)") {
			t.Errorf("stdout missing Ctrl+C stop log: %q", out)
		}
		if strings.Contains(out, "Process completed in") {
			t.Errorf("stdout unexpectedly contains completion log on cancel error: %q", out)
		}
	})

	t.Run("cancel_with_non_cancel_drain_error_propagates", func(t *testing.T) {
		stdout := newWatchBuffer(shutdownLogLine)
		cfgPath := writeTestConfig(t, "")
		logPath := filepath.Join(t.TempDir(), "firesync.log")
		var openedFile *os.File
		drainErr := errors.New("flush failed")

		started := make(chan struct{})
		testDone := make(chan struct{})
		runnerDone := make(chan struct{})
		t.Cleanup(func() {
			close(testDone)
			select {
			case <-started:
				<-runnerDone
			default:
			}
		})

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		cancelOnStart(t, started, cancel)

		deps := runDeps{
			maximizeFDLimit: func(*logger.Logger) {},
			openLogFile: func(l *logger.Logger, p string) (*os.File, error) {
				f, err := l.SetOutputFile(p)
				openedFile = f
				return f, err
			},
			runMigrator: func(ctx context.Context, _ *migration.Migrator, _ *config.Config, _ cliOptions, _ *logger.Logger) error {
				defer close(runnerDone)
				close(started)
				if err := waitForShutdownLog(ctx, stdout.matched, testDone); err != nil {
					return err
				}
				return drainErr
			},
		}

		err := runWithDeps(ctx, []string{"-config=" + cfgPath, "-mode=cdc-only", "-log-file=" + logPath}, stdout, nil, deps)
		if !errors.Is(err, drainErr) {
			t.Fatalf("runWithDeps drain error = %v, want wrapped %v", err, drainErr)
		}
		assertFileClosed(t, openedFile)

		fileContent := readFileString(t, logPath)
		for _, out := range []string{stdout.String(), fileContent} {
			if !strings.Contains(out, shutdownLogLine) {
				t.Errorf("output missing interrupt log: %q", out)
			}
			if !strings.Contains(out, "Error during cdc-only process: flush failed") {
				t.Errorf("output missing drain error log: %q", out)
			}
			if strings.Contains(out, "Process completed in") {
				t.Errorf("output unexpectedly contains completion log on drain error: %q", out)
			}
		}
	})

	t.Run("shutdown_timeout_returns_nil_and_closes_log_file", func(t *testing.T) {
		var stdout bytes.Buffer
		cfgPath := writeTestConfig(t, "")
		logPath := filepath.Join(t.TempDir(), "firesync.log")
		var openedFile *os.File

		started := make(chan struct{})
		unblock := make(chan struct{})
		runnerDone := make(chan struct{})
		t.Cleanup(func() {
			close(unblock)
			select {
			case <-started:
				<-runnerDone
			default:
			}
		})

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		cancelOnStart(t, started, cancel)

		deps := runDeps{
			shutdownTimeout: 25 * time.Millisecond,
			maximizeFDLimit: func(*logger.Logger) {},
			openLogFile: func(l *logger.Logger, p string) (*os.File, error) {
				f, err := l.SetOutputFile(p)
				openedFile = f
				return f, err
			},
			runMigrator: func(_ context.Context, _ *migration.Migrator, _ *config.Config, _ cliOptions, _ *logger.Logger) error {
				defer close(runnerDone)
				close(started)
				// Stay strictly silent while blocked so post-timeout checks remain race-free.
				<-unblock
				return nil
			},
		}

		err := runWithDeps(ctx, []string{"-config=" + cfgPath, "-mode=cdc-only", "-log-file=" + logPath}, &stdout, nil, deps)
		if err != nil {
			t.Fatalf("runWithDeps shutdown timeout error = %v, want nil", err)
		}
		assertFileClosed(t, openedFile)

		fileContent := readFileString(t, logPath)
		for _, out := range []string{stdout.String(), fileContent} {
			if !strings.Contains(out, "Graceful shutdown timed out after 25ms; exiting") {
				t.Errorf("output missing shutdown timeout warning: %q", out)
			}
			if strings.Contains(out, "Process completed in") {
				t.Errorf("output unexpectedly contains completion log on timeout: %q", out)
			}
		}
	})

	t.Run("non_cancel_error_propagates_and_persists_to_log_file", func(t *testing.T) {
		var stdout bytes.Buffer
		cfgPath := writeTestConfig(t, "")
		logPath := filepath.Join(t.TempDir(), "firesync.log")
		var openedFile *os.File
		sentinel := errors.New("boom")

		deps := runDeps{
			maximizeFDLimit: func(*logger.Logger) {},
			openLogFile: func(l *logger.Logger, p string) (*os.File, error) {
				f, err := l.SetOutputFile(p)
				openedFile = f
				return f, err
			},
			runMigrator: func(context.Context, *migration.Migrator, *config.Config, cliOptions, *logger.Logger) error {
				return sentinel
			},
		}

		err := runWithDeps(context.Background(), []string{"-config=" + cfgPath, "-mode=backfill-only", "-log-file=" + logPath}, &stdout, nil, deps)
		if !errors.Is(err, sentinel) {
			t.Fatalf("runWithDeps error = %v, want wrapped %v", err, sentinel)
		}
		assertFileClosed(t, openedFile)

		fileContent := readFileString(t, logPath)
		for _, out := range []string{stdout.String(), fileContent} {
			if !strings.Contains(out, "Error during backfill-only process: boom") {
				t.Errorf("output missing persisted runtime error: %q", out)
			}
			if strings.Contains(out, "Process completed in") {
				t.Errorf("output unexpectedly contains completion log on error: %q", out)
			}
		}
	})
}

func TestNewMigratorWiresOptions(t *testing.T) {
	stateDir := filepath.Join("custom", "state")
	cfg := &config.Config{StateDir: stateDir}
	log := logger.New()
	ts := &primitive.Timestamp{T: 1716234000, I: 1}
	opts := cliOptions{
		CDCStartTimestamp: ts,
		DryRun:            true,
	}

	m := newMigrator(cfg, opts, log)
	if m == nil {
		t.Fatal("newMigrator returned nil")
	}
	if m.LiveStartTime != ts {
		t.Errorf("m.LiveStartTime = %v, want %v", m.LiveStartTime, ts)
	}
	if !m.DryRun {
		t.Error("m.DryRun = false, want true")
	}
	if m.CheckpointDir != stateDir {
		t.Errorf("m.CheckpointDir = %q, want %q", m.CheckpointDir, stateDir)
	}
}

func TestDesiredOpenFileLimit(t *testing.T) {
	tests := []struct {
		name       string
		cur        uint64
		max        uint64
		wantCur    uint64
		wantUpdate bool
		wantCapped bool
	}{
		{
			name:       "raises_to_target_when_max_exceeds_target",
			cur:        1024,
			max:        1048576,
			wantCur:    65536,
			wantUpdate: true,
			wantCapped: false,
		},
		{
			name:       "raises_to_target_when_max_equals_target",
			cur:        1024,
			max:        65536,
			wantCur:    65536,
			wantUpdate: true,
			wantCapped: false,
		},
		{
			name:       "caps_at_max_when_max_below_target",
			cur:        1024,
			max:        4096,
			wantCur:    4096,
			wantUpdate: true,
			wantCapped: true,
		},
		{
			name:       "no_update_when_already_at_max_below_target",
			cur:        4096,
			max:        4096,
			wantCur:    4096,
			wantUpdate: false,
			wantCapped: false,
		},
		{
			name:       "no_update_when_already_at_target_and_max_equals_target",
			cur:        65536,
			max:        65536,
			wantCur:    65536,
			wantUpdate: false,
			wantCapped: false,
		},
		{
			name:       "no_update_when_already_at_target_and_max_higher",
			cur:        65536,
			max:        1048576,
			wantCur:    65536,
			wantUpdate: false,
			wantCapped: false,
		},
		{
			name:       "no_update_when_cur_exceeds_target",
			cur:        131072,
			max:        1048576,
			wantCur:    131072,
			wantUpdate: false,
			wantCapped: false,
		},
		{
			name:       "no_update_when_both_high_and_equal",
			cur:        1048576,
			max:        1048576,
			wantCur:    1048576,
			wantUpdate: false,
			wantCapped: false,
		},
		{
			name:       "no_update_when_anomalous_max_below_cur",
			cur:        200,
			max:        100,
			wantCur:    200,
			wantUpdate: false,
			wantCapped: false,
		},
		{
			name:       "no_update_when_zero_cur_and_zero_max",
			cur:        0,
			max:        0,
			wantCur:    0,
			wantUpdate: false,
			wantCapped: false,
		},
		{
			name:       "caps_at_max_from_zero",
			cur:        0,
			max:        512,
			wantCur:    512,
			wantUpdate: true,
			wantCapped: true,
		},
		{
			name:       "raises_to_target_when_max_is_unlimited",
			cur:        1024,
			max:        math.MaxUint64,
			wantCur:    65536,
			wantUpdate: true,
			wantCapped: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotCur, gotUpdate, gotCapped := desiredOpenFileLimit(tc.cur, tc.max)
			if gotCur != tc.wantCur || gotUpdate != tc.wantUpdate || gotCapped != tc.wantCapped {
				t.Errorf("desiredOpenFileLimit(%d, %d) = (%d, %v, %v), want (%d, %v, %v)",
					tc.cur, tc.max, gotCur, gotUpdate, gotCapped, tc.wantCur, tc.wantUpdate, tc.wantCapped)
			}
		})
	}
}

type snapshotMeta struct {
	SchemaVersion int
	PID           int
	Mode          string
	DryRun        bool
	Phase         telemetry.Phase
	DatabasePairs int
}

func snapshotMetadata(s telemetry.Snapshot) snapshotMeta {
	return snapshotMeta{
		SchemaVersion: s.SchemaVersion,
		PID:           s.PID,
		Mode:          s.Mode,
		DryRun:        s.DryRun,
		Phase:         s.Phase,
		DatabasePairs: s.DatabasePairs,
	}
}

func loadSnapshotFile(path string) (telemetry.Snapshot, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return telemetry.Snapshot{}, fmt.Errorf("os.ReadFile(%q): %w", path, err)
	}
	raw := string(data)
	if err := checkNoSecretLeakage("metrics file "+path, raw); err != nil {
		return telemetry.Snapshot{}, err
	}
	var snap telemetry.Snapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		return telemetry.Snapshot{}, fmt.Errorf("json.Unmarshal(%q): %w\nraw: %s", path, err, raw)
	}
	return snap, nil
}

func parseTelemetryURL(logOutput string) (string, error) {
	const prefix = "Telemetry HTTP server listening on "
	idx := strings.Index(logOutput, prefix)
	if idx < 0 {
		return "", fmt.Errorf("log output missing %q:\n%s", prefix, logOutput)
	}
	rest := logOutput[idx+len(prefix):]
	end := strings.Index(rest, " (")
	if end < 0 {
		return "", fmt.Errorf("malformed telemetry listen log line in:\n%s", logOutput)
	}
	return rest[:end], nil
}

func fetchTelemetryEndpoint(url string) (int, string, string, error) {
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		return 0, "", "", fmt.Errorf("GET %s: %w", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, "", "", fmt.Errorf("ReadAll %s: %w", url, err)
	}
	return resp.StatusCode, resp.Header.Get("Content-Type"), string(body), nil
}

func probeHTTPStatus(url string) (int, error) {
	client := &http.Client{Timeout: time.Second}
	resp, err := client.Get(url)
	if err != nil {
		return 0, err
	}
	_ = resp.Body.Close()
	return resp.StatusCode, nil
}

func checkNoSecretLeakage(label, content string) error {
	for _, secret := range []string{"s3cr3t-source-pass", "fake-target-oauth-token"} {
		if strings.Contains(content, secret) {
			return fmt.Errorf("%s leaked secret %q", label, secret)
		}
	}
	return nil
}

type cancelOnStartRunner struct {
	started    chan struct{}
	unblock    chan struct{}
	runnerDone chan struct{}
	once       sync.Once
}

func newCancelOnStartRunner(t *testing.T) (context.Context, *cancelOnStartRunner) {
	t.Helper()
	r := &cancelOnStartRunner{
		started:    make(chan struct{}),
		unblock:    make(chan struct{}),
		runnerDone: make(chan struct{}),
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancelOnStart(t, r.started, cancel)
	t.Cleanup(func() {
		cancel()
		r.release()
		select {
		case <-r.started:
			r.waitDone(t)
		default:
		}
	})
	return ctx, r
}

func (r *cancelOnStartRunner) release() {
	r.once.Do(func() { close(r.unblock) })
}

func (r *cancelOnStartRunner) waitDone(t *testing.T) {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case <-r.runnerDone:
	case <-timer.C:
		t.Error("timed out waiting for runner goroutine to exit")
	}
}

func TestMergeAndValidateTelemetryConfig(t *testing.T) {
	defaultMetrics := filepath.Join(state.DefaultStateDir, state.DefaultMetricsFileName)
	customStateDir := filepath.Join("custom", "state")
	customMetrics := filepath.Join(customStateDir, state.DefaultMetricsFileName)
	absMetrics := filepath.Join(t.TempDir(), "abs_status.json")

	tests := []struct {
		name     string
		base     config.TelemetryConfig
		opts     cliOptions
		stateDir string
		want     config.TelemetryConfig
		wantErr  string
	}{
		{
			name:     "non_dry_run_defaults_metrics_file_for_empty_state_dir",
			stateDir: "",
			want:     config.TelemetryConfig{MetricsFile: defaultMetrics},
		},
		{
			name:     "non_dry_run_defaults_metrics_file_for_default_state_dir",
			stateDir: state.DefaultStateDir,
			want:     config.TelemetryConfig{MetricsFile: defaultMetrics},
		},
		{
			name:     "non_dry_run_defaults_metrics_file_for_custom_state_dir",
			stateDir: "./custom/state/",
			want:     config.TelemetryConfig{MetricsFile: customMetrics},
		},
		{
			name:     "non_dry_run_defaults_metrics_file_for_dot_state_dir",
			stateDir: ".",
			want:     config.TelemetryConfig{MetricsFile: state.DefaultMetricsFileName},
		},
		{
			name:     "dry_run_skips_default_metrics_file_when_unconfigured",
			opts:     cliOptions{DryRun: true},
			stateDir: customStateDir,
			want:     config.TelemetryConfig{MetricsFile: ""},
		},
		{
			name:     "dry_run_preserves_explicit_config_metrics_file",
			base:     config.TelemetryConfig{MetricsFile: "config_status.json"},
			opts:     cliOptions{DryRun: true},
			stateDir: customStateDir,
			want:     config.TelemetryConfig{MetricsFile: "config_status.json"},
		},
		{
			name:     "dry_run_preserves_explicit_cli_metrics_file",
			opts:     cliOptions{DryRun: true, MetricsFile: absMetrics},
			stateDir: customStateDir,
			want:     config.TelemetryConfig{MetricsFile: absMetrics},
		},
		{
			name:     "preserves_config_when_cli_omitted",
			base:     config.TelemetryConfig{HTTPAddr: "127.0.0.1:9090", AllowNonLoopback: true, MetricsFile: "/tmp/a.json"},
			stateDir: customStateDir,
			want:     config.TelemetryConfig{HTTPAddr: "127.0.0.1:9090", AllowNonLoopback: true, MetricsFile: "/tmp/a.json"},
		},
		{
			name:     "preserves_relative_config_metrics_file_verbatim_with_custom_state_dir",
			base:     config.TelemetryConfig{MetricsFile: "rel_config.json"},
			stateDir: customStateDir,
			want:     config.TelemetryConfig{MetricsFile: "rel_config.json"},
		},
		{
			name:     "cli_overrides_http_addr_and_metrics_file",
			base:     config.TelemetryConfig{HTTPAddr: "127.0.0.1:9090", MetricsFile: "/tmp/a.json"},
			opts:     cliOptions{TelemetryAddr: "127.0.0.1:9191", MetricsFile: "/tmp/b.json"},
			stateDir: customStateDir,
			want:     config.TelemetryConfig{HTTPAddr: "127.0.0.1:9191", MetricsFile: "/tmp/b.json"},
		},
		{
			name:     "cli_relative_metrics_file_overrides_config_verbatim",
			base:     config.TelemetryConfig{MetricsFile: "rel_config.json"},
			opts:     cliOptions{MetricsFile: "cli_status.json"},
			stateDir: customStateDir,
			want:     config.TelemetryConfig{MetricsFile: "cli_status.json"},
		},
		{
			name: "cli_allow_non_loopback_true_overrides_config_false",
			base: config.TelemetryConfig{HTTPAddr: "0.0.0.0:9090", AllowNonLoopback: false},
			opts: cliOptions{TelemetryAllowNonLoopback: boolPtr(true)},
			want: config.TelemetryConfig{HTTPAddr: "0.0.0.0:9090", AllowNonLoopback: true, MetricsFile: defaultMetrics},
		},
		{
			name: "config_allow_non_loopback_true_authorizes_cli_non_loopback_addr",
			base: config.TelemetryConfig{AllowNonLoopback: true},
			opts: cliOptions{TelemetryAddr: "0.0.0.0:9090"},
			want: config.TelemetryConfig{HTTPAddr: "0.0.0.0:9090", AllowNonLoopback: true, MetricsFile: defaultMetrics},
		},
		{
			name:    "explicit_allow_non_loopback_false_overrides_config_true_and_rejects_non_loopback",
			base:    config.TelemetryConfig{HTTPAddr: "0.0.0.0:9090", AllowNonLoopback: true},
			opts:    cliOptions{TelemetryAllowNonLoopback: boolPtr(false)},
			want:    config.TelemetryConfig{HTTPAddr: "0.0.0.0:9090", AllowNonLoopback: false, MetricsFile: defaultMetrics},
			wantErr: "non-loopback",
		},
		{
			name:    "whitespace_metrics_file_rejected",
			base:    config.TelemetryConfig{MetricsFile: "   "},
			want:    config.TelemetryConfig{MetricsFile: "   "},
			wantErr: "whitespace-only",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := mergeTelemetryConfig(tc.base, tc.opts, tc.stateDir)
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Fatalf("mergeTelemetryConfig(%+v, %+v, %q) mismatch (-want +got):\n%s", tc.base, tc.opts, tc.stateDir, diff)
			}
			err := got.Validate()
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("TelemetryConfig(%+v).Validate() error = %v, want substring %q", got, err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("TelemetryConfig(%+v).Validate() unexpected error: %v", got, err)
			}
		})
	}
}

func TestRunTelemetryLiveHTTPAndMetricsFile(t *testing.T) {
	stdout := newWatchBuffer("")
	cfgPath := writeTestConfig(t, "")
	metricsPath := filepath.Join(t.TempDir(), "nested", "status.json")
	wantMeta := snapshotMeta{
		SchemaVersion: telemetry.SchemaVersion,
		PID:           os.Getpid(),
		Mode:          string(config.ModeBackfillOnly),
		DryRun:        true,
		Phase:         telemetry.PhaseStarting,
		DatabasePairs: 1,
	}
	var baseURL string

	deps := runDeps{
		maximizeFDLimit: func(*logger.Logger) {},
		runMigrator: func(_ context.Context, m *migration.Migrator, _ *config.Config, _ cliOptions, _ *logger.Logger) error {
			if m == nil {
				return errors.New("runMigrator received nil *migration.Migrator")
			}
			initialSnap, err := loadSnapshotFile(metricsPath)
			if err != nil {
				return fmt.Errorf("load initial metrics file: %w", err)
			}
			if diff := cmp.Diff(wantMeta, snapshotMetadata(initialSnap)); diff != "" {
				return fmt.Errorf("initial snapshot metadata mismatch (-want +got):\n%s", diff)
			}

			baseURL, err = parseTelemetryURL(stdout.String())
			if err != nil {
				return err
			}

			statusCode, statusCT, statusBody, err := fetchTelemetryEndpoint(baseURL + "/status")
			if err != nil {
				return err
			}
			if statusCode != http.StatusOK || !strings.Contains(statusCT, "application/json") {
				return fmt.Errorf("GET /status = (%d, %q), want (200, application/json)", statusCode, statusCT)
			}
			if err := checkNoSecretLeakage("GET /status", statusBody); err != nil {
				return err
			}
			var liveSnap telemetry.Snapshot
			if err := json.Unmarshal([]byte(statusBody), &liveSnap); err != nil {
				return fmt.Errorf("json.Unmarshal(/status): %w", err)
			}
			if diff := cmp.Diff(wantMeta, snapshotMetadata(liveSnap)); diff != "" {
				return fmt.Errorf("live /status metadata mismatch (-want +got):\n%s", diff)
			}
			return nil
		},
	}

	args := []string{
		"-config=" + cfgPath,
		"-mode=backfill-only",
		"-dry-run",
		"-telemetry-addr=127.0.0.1:0",
		"-metrics-file=" + metricsPath,
	}
	if err := runWithDeps(t.Context(), args, stdout, nil, deps); err != nil {
		t.Fatalf("runWithDeps error = %v, want nil", err)
	}

	if !strings.Contains(stdout.String(), "Telemetry HTTP server listening on ") || !strings.Contains(stdout.String(), " (/status)") {
		t.Errorf("stdout missing telemetry startup log with (/status):\n%s", stdout.String())
	}

	if err := checkNoSecretLeakage("stdout", stdout.String()); err != nil {
		t.Error(err)
	}
	if !strings.Contains(stdout.String(), "Exporting telemetry snapshots to: "+metricsPath) {
		t.Errorf("stdout missing metrics file export log:\n%s", stdout.String())
	}

	finalSnap, err := loadSnapshotFile(metricsPath)
	if err != nil {
		t.Fatal(err)
	}
	wantMeta.Phase = telemetry.PhaseDone
	if diff := cmp.Diff(wantMeta, snapshotMetadata(finalSnap)); diff != "" {
		t.Errorf("final snapshot metadata mismatch (-want +got):\n%s", diff)
	}

	if _, err := probeHTTPStatus(baseURL + "/status"); err == nil {
		t.Fatalf("GET %s/status succeeded after shutdown, want connection error", baseURL)
	}
}

func TestRunTelemetryTerminalPhases(t *testing.T) {
	t.Run("graceful_cancel_observes_draining_then_interrupted", func(t *testing.T) {
		stdout := newWatchBuffer(shutdownLogLine)
		cfgPath := writeTestConfig(t, "")
		metricsPath := filepath.Join(t.TempDir(), "status.json")
		ctx, r := newCancelOnStartRunner(t)
		defer r.release()
		checkErrCh := make(chan error, 1)

		deps := runDeps{
			maximizeFDLimit: func(*logger.Logger) {},
			runMigrator: func(ctx context.Context, _ *migration.Migrator, _ *config.Config, _ cliOptions, _ *logger.Logger) error {
				defer close(r.runnerDone)
				close(r.started)
				if err := waitForShutdownLog(ctx, stdout.matched, r.unblock); err != nil {
					checkErrCh <- err
					return ctx.Err()
				}
				baseURL, err := parseTelemetryURL(stdout.String())
				if err != nil {
					checkErrCh <- err
					return ctx.Err()
				}
				code, _, body, err := fetchTelemetryEndpoint(baseURL + "/status")
				if err != nil {
					checkErrCh <- err
					return ctx.Err()
				}
				if code != http.StatusOK {
					checkErrCh <- fmt.Errorf("GET /status = %d, want 200", code)
					return ctx.Err()
				}
				var snap telemetry.Snapshot
				if err := json.Unmarshal([]byte(body), &snap); err != nil {
					checkErrCh <- fmt.Errorf("json.Unmarshal(/status): %w", err)
					return ctx.Err()
				}
				if snap.Phase != telemetry.PhaseDraining {
					checkErrCh <- fmt.Errorf("live phase during drain = %q, want %q", snap.Phase, telemetry.PhaseDraining)
				}
				return ctx.Err()
			},
		}

		args := []string{
			"-config=" + cfgPath,
			"-mode=cdc-only",
			"-telemetry-addr=127.0.0.1:0",
			"-metrics-file=" + metricsPath,
		}
		if err := runWithDeps(ctx, args, stdout, nil, deps); err != nil {
			t.Fatalf("runWithDeps error = %v, want nil", err)
		}
		select {
		case err := <-checkErrCh:
			t.Fatalf("live draining check failed: %v", err)
		default:
		}

		finalSnap, err := loadSnapshotFile(metricsPath)
		if err != nil {
			t.Fatal(err)
		}
		if finalSnap.Phase != telemetry.PhaseInterrupted {
			t.Errorf("final flushed phase = %q, want %q", finalSnap.Phase, telemetry.PhaseInterrupted)
		}
	})

	t.Run("drain_timeout_absorbing_interrupted", func(t *testing.T) {
		stdout := newWatchBuffer("")
		cfgPath := writeTestConfig(t, "")
		metricsPath := filepath.Join(t.TempDir(), "status.json")
		ctx, r := newCancelOnStartRunner(t)
		defer r.release()
		var capturedMigrator *migration.Migrator

		deps := runDeps{
			shutdownTimeout: 25 * time.Millisecond,
			maximizeFDLimit: func(*logger.Logger) {},
			runMigrator: func(_ context.Context, m *migration.Migrator, _ *config.Config, _ cliOptions, _ *logger.Logger) error {
				defer close(r.runnerDone)
				capturedMigrator = m
				close(r.started)
				<-r.unblock
				m.RecordFailure()
				return nil
			},
		}

		args := []string{"-config=" + cfgPath, "-mode=cdc-only", "-metrics-file=" + metricsPath}
		if err := runWithDeps(ctx, args, stdout, nil, deps); err != nil {
			t.Fatalf("runWithDeps error = %v, want nil", err)
		}

		finalSnap, err := loadSnapshotFile(metricsPath)
		if err != nil {
			t.Fatal(err)
		}
		if finalSnap.Phase != telemetry.PhaseInterrupted {
			t.Fatalf("final flushed phase = %q, want %q", finalSnap.Phase, telemetry.PhaseInterrupted)
		}

		r.release()
		r.waitDone(t)
		if got := capturedMigrator.Phase(); got != telemetry.PhaseInterrupted {
			t.Errorf("post-timeout RecordFailure mutated phase to %q, want absorbing %q", got, telemetry.PhaseInterrupted)
		}
	})

	sentinel := errors.New("boom")
	for _, tc := range []struct {
		name          string
		recordFailure bool
		returnErr     error
	}{
		{name: "non_cancel_error_flushes_failed", returnErr: sentinel},
		{name: "swallowed_pair_error_flushes_failed_with_nil_return", recordFailure: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stdout bytes.Buffer
			cfgPath := writeTestConfig(t, "")
			metricsPath := filepath.Join(t.TempDir(), "status.json")

			deps := runDeps{
				maximizeFDLimit: func(*logger.Logger) {},
				runMigrator: func(_ context.Context, m *migration.Migrator, _ *config.Config, _ cliOptions, _ *logger.Logger) error {
					if tc.recordFailure {
						m.RecordFailure()
					}
					return tc.returnErr
				},
			}

			args := []string{"-config=" + cfgPath, "-mode=backfill-only", "-metrics-file=" + metricsPath}
			err := runWithDeps(t.Context(), args, &stdout, nil, deps)
			if !errors.Is(err, tc.returnErr) {
				t.Fatalf("runWithDeps() error = %v, want %v", err, tc.returnErr)
			}

			finalSnap, err := loadSnapshotFile(metricsPath)
			if err != nil {
				t.Fatal(err)
			}
			if finalSnap.Phase != telemetry.PhaseFailed {
				t.Errorf("final flushed phase = %q, want %q", finalSnap.Phase, telemetry.PhaseFailed)
			}
		})
	}
}

func TestRunTelemetryFailFastAndPartialStartupCleanup(t *testing.T) {
	for _, tc := range []struct {
		name    string
		cfgOpts []testConfigOption
		cliArgs []string
	}{
		{
			name:    "cli_false_overrides_config_true",
			cfgOpts: []testConfigOption{withTelemetry(map[string]any{"httpAddr": "0.0.0.0:9090", "allowNonLoopback": true})},
			cliArgs: []string{"-telemetry-allow-non-loopback=false"},
		},
		{
			name:    "cli_non_loopback_rejected_by_default",
			cliArgs: []string{"-telemetry-addr=0.0.0.0:9090"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stdout bytes.Buffer
			cfgPath := writeTestConfig(t, "", tc.cfgOpts...)
			migratorCalled := false
			deps := runDeps{
				maximizeFDLimit: func(*logger.Logger) {},
				runMigrator: func(context.Context, *migration.Migrator, *config.Config, cliOptions, *logger.Logger) error {
					migratorCalled = true
					return nil
				},
			}

			args := append([]string{"-config=" + cfgPath}, tc.cliArgs...)
			err := runWithDeps(t.Context(), args, &stdout, nil, deps)
			if err == nil || !strings.Contains(err.Error(), "non-loopback") {
				t.Fatalf("runWithDeps(%v) error = %v, want error containing %q", tc.cliArgs, err, "non-loopback")
			}
			if migratorCalled {
				t.Fatal("runMigrator called despite invalid telemetry address")
			}
		})
	}

	t.Run("unwritable_metrics_file_shuts_down_http_server_and_fails_fast", func(t *testing.T) {
		stdout := newWatchBuffer("")
		cfgPath := writeTestConfig(t, "")
		blockingFile := filepath.Join(t.TempDir(), "not-a-dir")
		if err := os.WriteFile(blockingFile, []byte("x"), 0644); err != nil {
			t.Fatalf("os.WriteFile: %v", err)
		}
		badMetricsPath := filepath.Join(blockingFile, "status.json")
		migratorCalled := false

		deps := runDeps{
			maximizeFDLimit: func(*logger.Logger) {},
			runMigrator: func(context.Context, *migration.Migrator, *config.Config, cliOptions, *logger.Logger) error {
				migratorCalled = true
				return nil
			},
		}

		args := []string{"-config=" + cfgPath, "-telemetry-addr=127.0.0.1:0", "-metrics-file=" + badMetricsPath}
		if err := runWithDeps(t.Context(), args, stdout, nil, deps); err == nil {
			t.Fatal("runWithDeps error = nil, want metrics file startup failure")
		}
		if migratorCalled {
			t.Fatal("runMigrator should not be called when FileExporter fails to start")
		}

		baseURL, err := parseTelemetryURL(stdout.String())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := probeHTTPStatus(baseURL + "/status"); err == nil {
			t.Fatalf("GET %s/status succeeded after shutdown, want connection error", baseURL)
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

func TestRunDirLock(t *testing.T) {
	t.Run("held_lock_blocks_startup_before_telemetry_and_migrator", func(t *testing.T) {
		requireAdvisoryDirLockSupport(t)
		var stdout bytes.Buffer
		cfgPath := writeTestConfig(t, "")
		metricsPath := filepath.Join(t.TempDir(), "status.json")

		heldLock, err := migration.AcquireDirLock(migration.DefaultStateDir)
		if err != nil {
			t.Fatalf("AcquireDirLock(%q) error = %v", migration.DefaultStateDir, err)
		}
		defer func() { _ = heldLock.Release() }()

		migratorCalled := false
		deps := runDeps{
			maximizeFDLimit: func(*logger.Logger) {},
			runMigrator: func(context.Context, *migration.Migrator, *config.Config, cliOptions, *logger.Logger) error {
				migratorCalled = true
				return nil
			},
		}

		args := []string{
			"-config=" + cfgPath,
			"-mode=retry-dlq",
			"-telemetry-addr=127.0.0.1:0",
			"-metrics-file=" + metricsPath,
		}
		err = runWithDeps(t.Context(), args, &stdout, nil, deps)
		if !errors.Is(err, migration.ErrDirLockHeld) {
			t.Fatalf("runWithDeps error = %v, want errors.Is(_, ErrDirLockHeld)", err)
		}
		if migratorCalled {
			t.Fatal("runMigrator called while state directory lock was held")
		}
		if _, statErr := os.Stat(metricsPath); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("os.Stat(%q) error = %v, want os.ErrNotExist", metricsPath, statErr)
		}
		if strings.Contains(stdout.String(), "Telemetry HTTP server listening on ") {
			t.Fatalf("telemetry HTTP server started despite lock failure:\n%s", stdout.String())
		}
		if !strings.Contains(stdout.String(), "Failed to acquire state directory lock") {
			t.Fatalf("stdout missing lock error log:\n%s", stdout.String())
		}
	})

	t.Run("held_lock_does_not_create_default_metrics_file", func(t *testing.T) {
		requireAdvisoryDirLockSupport(t)
		var stdout bytes.Buffer
		cfgPath := writeTestConfig(t, "")
		defaultMetricsPath := filepath.Join(state.DefaultStateDir, state.DefaultMetricsFileName)

		heldLock, err := migration.AcquireDirLock(state.DefaultStateDir)
		if err != nil {
			t.Fatalf("AcquireDirLock(%q) error = %v", state.DefaultStateDir, err)
		}
		defer func() { _ = heldLock.Release() }()

		migratorCalled := false
		deps := runDeps{
			maximizeFDLimit: func(*logger.Logger) {},
			runMigrator: func(context.Context, *migration.Migrator, *config.Config, cliOptions, *logger.Logger) error {
				migratorCalled = true
				return nil
			},
		}

		err = runWithDeps(t.Context(), []string{"-config=" + cfgPath, "-mode=backfill-only"}, &stdout, nil, deps)
		if !errors.Is(err, migration.ErrDirLockHeld) {
			t.Fatalf("runWithDeps error = %v, want errors.Is(_, ErrDirLockHeld)", err)
		}
		if migratorCalled {
			t.Fatal("runMigrator called while state directory lock was held")
		}
		if !strings.Contains(stdout.String(), "Failed to acquire state directory lock") {
			t.Fatalf("stdout missing lock error log:\n%s", stdout.String())
		}
		if _, statErr := os.Stat(defaultMetricsPath); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("os.Stat(%q) error = %v, want os.ErrNotExist", defaultMetricsPath, statErr)
		}
	})

	t.Run("held_lock_does_not_overwrite_default_metrics_file", func(t *testing.T) {
		requireAdvisoryDirLockSupport(t)
		var stdout bytes.Buffer
		cfgPath := writeTestConfig(t, "")
		defaultMetricsPath := filepath.Join(state.DefaultStateDir, state.DefaultMetricsFileName)

		heldLock, err := migration.AcquireDirLock(state.DefaultStateDir)
		if err != nil {
			t.Fatalf("AcquireDirLock(%q) error = %v", state.DefaultStateDir, err)
		}
		defer func() { _ = heldLock.Release() }()

		const seededContent = `{"phase":"RUNNING","marker":"active-process"}`
		if err := os.WriteFile(defaultMetricsPath, []byte(seededContent), 0o600); err != nil {
			t.Fatalf("os.WriteFile(%q): %v", defaultMetricsPath, err)
		}

		migratorCalled := false
		deps := runDeps{
			maximizeFDLimit: func(*logger.Logger) {},
			runMigrator: func(context.Context, *migration.Migrator, *config.Config, cliOptions, *logger.Logger) error {
				migratorCalled = true
				return nil
			},
		}

		err = runWithDeps(t.Context(), []string{"-config=" + cfgPath, "-mode=backfill-only"}, &stdout, nil, deps)
		if !errors.Is(err, migration.ErrDirLockHeld) {
			t.Fatalf("runWithDeps error = %v, want errors.Is(_, ErrDirLockHeld)", err)
		}
		if migratorCalled {
			t.Fatal("runMigrator called while state directory lock was held")
		}
		if !strings.Contains(stdout.String(), "Failed to acquire state directory lock") {
			t.Fatalf("stdout missing lock error log:\n%s", stdout.String())
		}
		got := readFileString(t, defaultMetricsPath)
		if got != seededContent {
			t.Fatalf("%s modified while lock held: got %q, want %q", defaultMetricsPath, got, seededContent)
		}
	})

	t.Run("acquire_error_aborts_before_telemetry_and_migrator", func(t *testing.T) {
		var stdout bytes.Buffer
		cfgPath := writeTestConfig(t, "")
		metricsPath := filepath.Join(t.TempDir(), "status.json")
		sentinel := errors.New("lock open permission denied")

		migratorCalled := false
		deps := runDeps{
			maximizeFDLimit: func(*logger.Logger) {},
			acquireDirLock: func(string) (*migration.DirLock, error) {
				return nil, sentinel
			},
			runMigrator: func(context.Context, *migration.Migrator, *config.Config, cliOptions, *logger.Logger) error {
				migratorCalled = true
				return nil
			},
		}

		args := []string{
			"-config=" + cfgPath,
			"-mode=backfill-only",
			"-telemetry-addr=127.0.0.1:0",
			"-metrics-file=" + metricsPath,
		}
		err := runWithDeps(t.Context(), args, &stdout, nil, deps)
		if !errors.Is(err, sentinel) {
			t.Fatalf("runWithDeps error = %v, want errors.Is(_, %v)", err, sentinel)
		}
		if migratorCalled {
			t.Fatal("runMigrator called despite lock acquisition error")
		}
		if _, statErr := os.Stat(metricsPath); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("os.Stat(%q) error = %v, want os.ErrNotExist", metricsPath, statErr)
		}
		if strings.Contains(stdout.String(), "Telemetry HTTP server listening on ") {
			t.Fatalf("telemetry HTTP server started despite lock failure:\n%s", stdout.String())
		}
		if !strings.Contains(stdout.String(), "Failed to acquire state directory lock") {
			t.Fatalf("stdout missing lock error log:\n%s", stdout.String())
		}
	})

	t.Run("holds_lock_during_migrator_and_releases_after_completion", func(t *testing.T) {
		requireAdvisoryDirLockSupport(t)
		var stdout bytes.Buffer
		cfgPath := writeTestConfig(t, "")
		wantMetricsPath := filepath.Join(state.DefaultStateDir, state.DefaultMetricsFileName)

		var duringRunErr error
		var seenCheckpointDir string
		deps := runDeps{
			maximizeFDLimit: func(*logger.Logger) {},
			runMigrator: func(_ context.Context, m *migration.Migrator, _ *config.Config, _ cliOptions, _ *logger.Logger) error {
				seenCheckpointDir = m.CheckpointDir
				unexpected, err := migration.AcquireDirLock(migration.DefaultStateDir)
				if unexpected != nil {
					_ = unexpected.Release()
				}
				duringRunErr = err
				return nil
			},
		}

		if err := runWithDeps(t.Context(), []string{"-config=" + cfgPath, "-mode=backfill-only"}, &stdout, nil, deps); err != nil {
			t.Fatalf("runWithDeps error = %v, want nil", err)
		}
		if seenCheckpointDir != migration.DefaultStateDir {
			t.Errorf("m.CheckpointDir = %q, want %q", seenCheckpointDir, migration.DefaultStateDir)
		}
		if !errors.Is(duringRunErr, migration.ErrDirLockHeld) {
			t.Fatalf("AcquireDirLock(%q) inside runMigrator error = %v, want errors.Is(_, ErrDirLockHeld)", migration.DefaultStateDir, duringRunErr)
		}

		activeCfg, _ := parseActiveConfigFromLog(t, stdout.String())
		if activeCfg.StateDir != state.DefaultStateDir {
			t.Errorf("Active Configuration stateDir = %q, want %q", activeCfg.StateDir, state.DefaultStateDir)
		}
		if activeCfg.Telemetry.MetricsFile != wantMetricsPath {
			t.Errorf("Active Configuration telemetry.metricsFile = %q, want %q", activeCfg.Telemetry.MetricsFile, wantMetricsPath)
		}

		info, err := os.Stat(migration.DefaultStateDir)
		if err != nil {
			t.Fatalf("os.Stat(%q) error = %v", migration.DefaultStateDir, err)
		}
		if !info.IsDir() {
			t.Fatalf("%q is not a directory", migration.DefaultStateDir)
		}
		if runtime.GOOS != "windows" {
			if perm := info.Mode().Perm(); perm != 0o700 {
				t.Errorf("%q perm = %#o, want 0700", migration.DefaultStateDir, perm)
			}
		}
		if _, err := os.Stat(filepath.Join(migration.DefaultStateDir, migration.DirLockFileName)); err != nil {
			t.Fatalf("os.Stat(%q) error = %v", filepath.Join(migration.DefaultStateDir, migration.DirLockFileName), err)
		}
		metricsInfo, err := os.Stat(wantMetricsPath)
		if err != nil {
			t.Fatalf("os.Stat(%q) error = %v", wantMetricsPath, err)
		}
		if runtime.GOOS != "windows" {
			if perm := metricsInfo.Mode().Perm(); perm != 0o600 {
				t.Errorf("%q perm = %#o, want 0600", wantMetricsPath, perm)
			}
		}
		snap, err := loadSnapshotFile(wantMetricsPath)
		if err != nil {
			t.Fatalf("loadSnapshotFile(%q) error = %v", wantMetricsPath, err)
		}
		if snap.Phase != telemetry.PhaseDone {
			t.Errorf("default metrics phase = %q, want %q", snap.Phase, telemetry.PhaseDone)
		}
		if _, err := os.Stat(migration.DirLockFileName); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("os.Stat(root %q) error = %v, want os.ErrNotExist", migration.DirLockFileName, err)
		}

		reacquired, err := migration.AcquireDirLock(migration.DefaultStateDir)
		if err != nil {
			t.Fatalf("AcquireDirLock(%q) after runWithDeps error = %v, want nil", migration.DefaultStateDir, err)
		}
		if err := reacquired.Release(); err != nil {
			t.Fatalf("Release() error = %v", err)
		}
	})

	t.Run("custom_state_dir_creates_isolated_dir_and_wires_migrator", func(t *testing.T) {
		requireAdvisoryDirLockSupport(t)
		for _, tc := range []struct {
			name    string
			cfgVal  string
			wantDir string
		}{
			{name: "cleaned_relative_path", cfgVal: "./custom/state/", wantDir: filepath.Join("custom", "state")},
			{name: "leading_whitespace_path", cfgVal: " run1", wantDir: " run1"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var stdout bytes.Buffer
				cfgPath := writeTestConfig(t, "", withStateDir(tc.cfgVal))
				wantDir := tc.wantDir
				wantMetricsPath := filepath.Join(wantDir, state.DefaultMetricsFileName)

				var duringRunErr error
				var seenCheckpointDir string
				deps := runDeps{
					maximizeFDLimit: func(*logger.Logger) {},
					runMigrator: func(_ context.Context, m *migration.Migrator, _ *config.Config, _ cliOptions, _ *logger.Logger) error {
						seenCheckpointDir = m.CheckpointDir
						unexpected, err := migration.AcquireDirLock(wantDir)
						if unexpected != nil {
							_ = unexpected.Release()
						}
						duringRunErr = err
						return nil
					},
				}

				args := []string{"-config=" + cfgPath, "-mode=backfill-only"}
				if err := runWithDeps(t.Context(), args, &stdout, nil, deps); err != nil {
					t.Fatalf("runWithDeps error = %v, want nil", err)
				}
				if seenCheckpointDir != wantDir {
					t.Errorf("m.CheckpointDir = %q, want %q", seenCheckpointDir, wantDir)
				}
				if !errors.Is(duringRunErr, migration.ErrDirLockHeld) {
					t.Fatalf("AcquireDirLock(%q) inside runMigrator error = %v, want errors.Is(_, ErrDirLockHeld)", wantDir, duringRunErr)
				}

				activeCfg, _ := parseActiveConfigFromLog(t, stdout.String())
				if activeCfg.StateDir != wantDir {
					t.Errorf("Active Configuration stateDir = %q, want %q", activeCfg.StateDir, wantDir)
				}
				if activeCfg.Telemetry.MetricsFile != wantMetricsPath {
					t.Errorf("Active Configuration telemetry.metricsFile = %q, want %q", activeCfg.Telemetry.MetricsFile, wantMetricsPath)
				}

				info, err := os.Stat(wantDir)
				if err != nil {
					t.Fatalf("os.Stat(%q) error = %v", wantDir, err)
				}
				if !info.IsDir() {
					t.Fatalf("%q is not a directory", wantDir)
				}
				if runtime.GOOS != "windows" {
					if perm := info.Mode().Perm(); perm != 0o700 {
						t.Errorf("%q perm = %#o, want 0700", wantDir, perm)
					}
				}
				if _, err := os.Stat(filepath.Join(wantDir, migration.DirLockFileName)); err != nil {
					t.Fatalf("os.Stat(%q) error = %v", filepath.Join(wantDir, migration.DirLockFileName), err)
				}
				metricsInfo, err := os.Stat(wantMetricsPath)
				if err != nil {
					t.Fatalf("os.Stat(%q) error = %v", wantMetricsPath, err)
				}
				if runtime.GOOS != "windows" {
					if perm := metricsInfo.Mode().Perm(); perm != 0o600 {
						t.Errorf("%q perm = %#o, want 0600", wantMetricsPath, perm)
					}
				}
				snap, err := loadSnapshotFile(wantMetricsPath)
				if err != nil {
					t.Fatalf("loadSnapshotFile(%q) error = %v", wantMetricsPath, err)
				}
				if snap.Phase != telemetry.PhaseDone {
					t.Errorf("custom state dir metrics phase = %q, want %q", snap.Phase, telemetry.PhaseDone)
				}
				if _, err := os.Stat(migration.DefaultStateDir); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("os.Stat(%q) error = %v, want os.ErrNotExist", migration.DefaultStateDir, err)
				}
				if _, err := os.Stat(migration.DirLockFileName); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("os.Stat(root %q) error = %v, want os.ErrNotExist", migration.DirLockFileName, err)
				}

				reacquired, err := migration.AcquireDirLock(wantDir)
				if err != nil {
					t.Fatalf("AcquireDirLock(%q) after runWithDeps error = %v, want nil", wantDir, err)
				}
				if err := reacquired.Release(); err != nil {
					t.Fatalf("Release() error = %v", err)
				}
			})
		}
	})

	t.Run("releases_lock_on_telemetry_startup_failure", func(t *testing.T) {
		requireAdvisoryDirLockSupport(t)
		var stdout bytes.Buffer
		cfgPath := writeTestConfig(t, "")
		blockingFile := filepath.Join(t.TempDir(), "not-a-dir")
		if err := os.WriteFile(blockingFile, []byte("x"), 0644); err != nil {
			t.Fatalf("os.WriteFile: %v", err)
		}
		badMetricsPath := filepath.Join(blockingFile, "status.json")

		migratorCalled := false
		deps := runDeps{
			maximizeFDLimit: func(*logger.Logger) {},
			runMigrator: func(context.Context, *migration.Migrator, *config.Config, cliOptions, *logger.Logger) error {
				migratorCalled = true
				return nil
			},
		}

		args := []string{"-config=" + cfgPath, "-mode=backfill-only", "-telemetry-addr=127.0.0.1:0", "-metrics-file=" + badMetricsPath}
		if err := runWithDeps(t.Context(), args, &stdout, nil, deps); err == nil {
			t.Fatal("runWithDeps error = nil, want telemetry startup failure")
		}
		if migratorCalled {
			t.Fatal("runMigrator called despite telemetry startup failure")
		}

		reacquired, err := migration.AcquireDirLock(migration.DefaultStateDir)
		if err != nil {
			t.Fatalf("AcquireDirLock(%q) after telemetry failure error = %v, want nil", migration.DefaultStateDir, err)
		}
		if err := reacquired.Release(); err != nil {
			t.Fatalf("Release() error = %v", err)
		}
	})

	t.Run("releases_lock_on_migrator_error", func(t *testing.T) {
		requireAdvisoryDirLockSupport(t)
		var stdout bytes.Buffer
		cfgPath := writeTestConfig(t, "")
		sentinel := errors.New("migrator failed")

		var duringRunErr error
		deps := runDeps{
			maximizeFDLimit: func(*logger.Logger) {},
			runMigrator: func(context.Context, *migration.Migrator, *config.Config, cliOptions, *logger.Logger) error {
				unexpected, err := migration.AcquireDirLock(migration.DefaultStateDir)
				if unexpected != nil {
					_ = unexpected.Release()
				}
				duringRunErr = err
				return sentinel
			},
		}

		err := runWithDeps(t.Context(), []string{"-config=" + cfgPath, "-mode=backfill-only"}, &stdout, nil, deps)
		if !errors.Is(err, sentinel) {
			t.Fatalf("runWithDeps error = %v, want errors.Is(_, %v)", err, sentinel)
		}
		if !errors.Is(duringRunErr, migration.ErrDirLockHeld) {
			t.Fatalf("AcquireDirLock(%q) inside runMigrator error = %v, want errors.Is(_, ErrDirLockHeld)", migration.DefaultStateDir, duringRunErr)
		}

		reacquired, err := migration.AcquireDirLock(migration.DefaultStateDir)
		if err != nil {
			t.Fatalf("AcquireDirLock(%q) after migrator error = %v, want nil", migration.DefaultStateDir, err)
		}
		if err := reacquired.Release(); err != nil {
			t.Fatalf("Release() error = %v", err)
		}
	})

	t.Run("dry_run_skips_lock_file_and_default_metrics_creation", func(t *testing.T) {
		var stdout bytes.Buffer
		cfgPath := writeTestConfig(t, "")

		migratorCalled := false
		deps := runDeps{
			maximizeFDLimit: func(*logger.Logger) {},
			runMigrator: func(context.Context, *migration.Migrator, *config.Config, cliOptions, *logger.Logger) error {
				migratorCalled = true
				return nil
			},
		}

		if err := runWithDeps(t.Context(), []string{"-config=" + cfgPath, "-mode=backfill-only", "-dry-run"}, &stdout, nil, deps); err != nil {
			t.Fatalf("runWithDeps(-dry-run) error = %v, want nil", err)
		}
		if !migratorCalled {
			t.Fatal("runMigrator was not called in -dry-run mode")
		}
		activeCfg, rawJSON := parseActiveConfigFromLog(t, stdout.String())
		if activeCfg.StateDir != state.DefaultStateDir {
			t.Errorf("Active Configuration stateDir = %q, want %q", activeCfg.StateDir, state.DefaultStateDir)
		}
		if activeCfg.Telemetry.MetricsFile != "" {
			t.Errorf("Active Configuration telemetry.metricsFile = %q, want empty on -dry-run", activeCfg.Telemetry.MetricsFile)
		}
		if !strings.Contains(rawJSON, `"metricsFile": ""`) {
			t.Errorf("Active Configuration JSON missing empty metricsFile:\n%s", rawJSON)
		}
		if _, err := os.Stat(migration.DefaultStateDir); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("os.Stat(%q) after -dry-run error = %v, want os.ErrNotExist", migration.DefaultStateDir, err)
		}
		if _, err := os.Stat(migration.DirLockFileName); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("os.Stat(%q) after -dry-run error = %v, want os.ErrNotExist", migration.DirLockFileName, err)
		}
		if _, err := os.Stat(state.DefaultMetricsFileName); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("os.Stat(%q) after -dry-run error = %v, want os.ErrNotExist", state.DefaultMetricsFileName, err)
		}
	})

	t.Run("dry_run_succeeds_while_lock_is_held_and_never_creates_default_state_dir", func(t *testing.T) {
		requireAdvisoryDirLockSupport(t)
		var stdout bytes.Buffer
		cfgPath := writeTestConfig(t, "")

		heldLock, err := migration.AcquireDirLock("other-state")
		if err != nil {
			t.Fatalf("AcquireDirLock(\"other-state\") error = %v", err)
		}
		defer func() { _ = heldLock.Release() }()

		migratorCalled := false
		deps := runDeps{
			maximizeFDLimit: func(*logger.Logger) {},
			runMigrator: func(context.Context, *migration.Migrator, *config.Config, cliOptions, *logger.Logger) error {
				migratorCalled = true
				return nil
			},
		}

		if err := runWithDeps(t.Context(), []string{"-config=" + cfgPath, "-mode=backfill-only", "-dry-run"}, &stdout, nil, deps); err != nil {
			t.Fatalf("runWithDeps(-dry-run) while other lock held error = %v, want nil", err)
		}
		if !migratorCalled {
			t.Fatal("runMigrator was not called in -dry-run mode")
		}
		if _, err := os.Stat(migration.DefaultStateDir); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("os.Stat(%q) after -dry-run error = %v, want os.ErrNotExist", migration.DefaultStateDir, err)
		}

		heldDefaultLock, err := migration.AcquireDirLock(migration.DefaultStateDir)
		if err != nil {
			t.Fatalf("AcquireDirLock(%q) error = %v", migration.DefaultStateDir, err)
		}
		defer func() { _ = heldDefaultLock.Release() }()

		migratorCalled = false
		if err := runWithDeps(t.Context(), []string{"-config=" + cfgPath, "-mode=backfill-only", "-dry-run"}, &stdout, nil, deps); err != nil {
			t.Fatalf("runWithDeps(-dry-run) while default lock held error = %v, want nil", err)
		}
		if !migratorCalled {
			t.Fatal("runMigrator was not called in -dry-run mode while default lock held")
		}
	})

	t.Run("distinct_state_dirs_in_same_cwd_do_not_contend", func(t *testing.T) {
		requireAdvisoryDirLockSupport(t)
		cfgPathA := writeTestConfig(t, "", withStateDir("run-a"))
		cfgPathB := writeTestConfigAt(t, filepath.Join(filepath.Dir(cfgPathA), "config-b.json"), "", withStateDir("run-b"))

		runAStarted := make(chan struct{})
		releaseRunA := make(chan struct{})
		closeReleaseRunA := sync.OnceFunc(func() { close(releaseRunA) })
		t.Cleanup(closeReleaseRunA)
		runAErrCh := make(chan error, 1)

		depsA := runDeps{
			maximizeFDLimit: func(*logger.Logger) {},
			runMigrator: func(context.Context, *migration.Migrator, *config.Config, cliOptions, *logger.Logger) error {
				close(runAStarted)
				<-releaseRunA
				return nil
			},
		}
		var stdoutA bytes.Buffer
		go func() {
			runAErrCh <- runWithDeps(t.Context(), []string{"-config=" + cfgPathA, "-mode=backfill-only"}, &stdoutA, nil, depsA)
		}()

		select {
		case <-runAStarted:
		case errA := <-runAErrCh:
			t.Fatalf("run A failed before starting migrator: %v", errA)
		}

		var stdoutB bytes.Buffer
		runBCalled := false
		depsB := runDeps{
			maximizeFDLimit: func(*logger.Logger) {},
			runMigrator: func(context.Context, *migration.Migrator, *config.Config, cliOptions, *logger.Logger) error {
				runBCalled = true
				return nil
			},
		}
		errB := runWithDeps(t.Context(), []string{"-config=" + cfgPathB, "-mode=backfill-only"}, &stdoutB, nil, depsB)
		closeReleaseRunA()
		errA := <-runAErrCh

		if errA != nil {
			t.Fatalf("run A error = %v, want nil", errA)
		}
		if errB != nil {
			t.Fatalf("run B error = %v, want nil", errB)
		}
		if !runBCalled {
			t.Fatal("run B migrator was not called")
		}
		if _, err := os.Stat(filepath.Join("run-a", migration.DirLockFileName)); err != nil {
			t.Fatalf("os.Stat(run-a lock) error = %v", err)
		}
		if _, err := os.Stat(filepath.Join("run-b", migration.DirLockFileName)); err != nil {
			t.Fatalf("os.Stat(run-b lock) error = %v", err)
		}
		if _, err := loadSnapshotFile(filepath.Join("run-a", state.DefaultMetricsFileName)); err != nil {
			t.Fatalf("loadSnapshotFile(run-a metrics) error = %v", err)
		}
		if _, err := loadSnapshotFile(filepath.Join("run-b", state.DefaultMetricsFileName)); err != nil {
			t.Fatalf("loadSnapshotFile(run-b metrics) error = %v", err)
		}
		if _, err := os.Stat(migration.DirLockFileName); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("os.Stat(root %q) error = %v, want os.ErrNotExist", migration.DirLockFileName, err)
		}
	})

	t.Run("log_file_and_metrics_file_remain_verbatim_with_custom_state_dir", func(t *testing.T) {
		requireAdvisoryDirLockSupport(t)
		var stdout bytes.Buffer
		const stateDir = "custom-state"
		const logRel = "verbatim.log"
		const metricsRel = "verbatim_metrics.json"
		cfgPath := writeTestConfig(t, "", withStateDir(stateDir))

		deps := runDeps{
			maximizeFDLimit: func(*logger.Logger) {},
			runMigrator: func(context.Context, *migration.Migrator, *config.Config, cliOptions, *logger.Logger) error {
				return nil
			},
		}

		args := []string{
			"-config=" + cfgPath,
			"-mode=backfill-only",
			"-log-file=" + logRel,
			"-metrics-file=" + metricsRel,
		}
		if err := runWithDeps(t.Context(), args, &stdout, nil, deps); err != nil {
			t.Fatalf("runWithDeps error = %v, want nil", err)
		}

		if _, err := os.Stat(logRel); err != nil {
			t.Fatalf("os.Stat(%q) error = %v, want verbatim log file", logRel, err)
		}
		if _, err := loadSnapshotFile(metricsRel); err != nil {
			t.Fatalf("loadSnapshotFile(%q) error = %v, want verbatim metrics file", metricsRel, err)
		}
		if _, err := os.Stat(filepath.Join(stateDir, logRel)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("os.Stat(%q) error = %v, want os.ErrNotExist", filepath.Join(stateDir, logRel), err)
		}
		if _, err := os.Stat(filepath.Join(stateDir, metricsRel)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("os.Stat(%q) error = %v, want os.ErrNotExist", filepath.Join(stateDir, metricsRel), err)
		}
		if _, err := os.Stat(filepath.Join(stateDir, state.DefaultMetricsFileName)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("os.Stat(%q) error = %v, want os.ErrNotExist when -metrics-file overrides default", filepath.Join(stateDir, state.DefaultMetricsFileName), err)
		}
		if _, err := os.Stat(filepath.Join(stateDir, migration.DirLockFileName)); err != nil {
			t.Fatalf("os.Stat(%q) error = %v", filepath.Join(stateDir, migration.DirLockFileName), err)
		}
	})

	t.Run("config_telemetry_metrics_file_remains_verbatim_with_custom_state_dir", func(t *testing.T) {
		requireAdvisoryDirLockSupport(t)
		var stdout bytes.Buffer
		const stateDir = "custom-state"
		const logRel = "verbatim.log"
		const cfgMetricsRel = "config_metrics.json"
		cfgPath := writeTestConfig(
			t,
			"",
			withStateDir(stateDir),
			withTelemetry(map[string]any{"metricsFile": cfgMetricsRel}),
		)

		deps := runDeps{
			maximizeFDLimit: func(*logger.Logger) {},
			runMigrator: func(context.Context, *migration.Migrator, *config.Config, cliOptions, *logger.Logger) error {
				return nil
			},
		}

		args := []string{
			"-config=" + cfgPath,
			"-mode=backfill-only",
			"-log-file=" + logRel,
		}
		if err := runWithDeps(t.Context(), args, &stdout, nil, deps); err != nil {
			t.Fatalf("runWithDeps error = %v, want nil", err)
		}

		if _, err := os.Stat(logRel); err != nil {
			t.Fatalf("os.Stat(%q) error = %v, want verbatim log file", logRel, err)
		}
		if _, err := loadSnapshotFile(cfgMetricsRel); err != nil {
			t.Fatalf("loadSnapshotFile(%q) error = %v, want verbatim config metrics file", cfgMetricsRel, err)
		}
		if _, err := os.Stat(filepath.Join(stateDir, cfgMetricsRel)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("os.Stat(%q) error = %v, want os.ErrNotExist", filepath.Join(stateDir, cfgMetricsRel), err)
		}
		if _, err := os.Stat(filepath.Join(stateDir, state.DefaultMetricsFileName)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("os.Stat(%q) error = %v, want os.ErrNotExist when telemetry.metricsFile overrides default", filepath.Join(stateDir, state.DefaultMetricsFileName), err)
		}
	})

	t.Run("default_metrics_file_uses_custom_state_dir_while_log_file_stays_verbatim", func(t *testing.T) {
		requireAdvisoryDirLockSupport(t)
		var stdout bytes.Buffer
		const stateDir = "custom-state"
		const logRel = "verbatim.log"
		cfgPath := writeTestConfig(t, "", withStateDir(stateDir))
		wantMetricsPath := filepath.Join(stateDir, state.DefaultMetricsFileName)

		deps := runDeps{
			maximizeFDLimit: func(*logger.Logger) {},
			runMigrator: func(context.Context, *migration.Migrator, *config.Config, cliOptions, *logger.Logger) error {
				return nil
			},
		}

		args := []string{
			"-config=" + cfgPath,
			"-mode=backfill-only",
			"-log-file=" + logRel,
		}
		if err := runWithDeps(t.Context(), args, &stdout, nil, deps); err != nil {
			t.Fatalf("runWithDeps error = %v, want nil", err)
		}

		if _, err := os.Stat(logRel); err != nil {
			t.Fatalf("os.Stat(%q) error = %v, want verbatim log file", logRel, err)
		}
		if _, err := os.Stat(filepath.Join(stateDir, logRel)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("os.Stat(%q) error = %v, want os.ErrNotExist", filepath.Join(stateDir, logRel), err)
		}
		snap, err := loadSnapshotFile(wantMetricsPath)
		if err != nil {
			t.Fatalf("loadSnapshotFile(%q) error = %v", wantMetricsPath, err)
		}
		if snap.Phase != telemetry.PhaseDone {
			t.Errorf("default metrics phase = %q, want %q", snap.Phase, telemetry.PhaseDone)
		}
	})

	t.Run("rejects_plaintext_uri_by_default_before_lock_or_migrator", func(t *testing.T) {
		var stdout bytes.Buffer
		workDir := t.TempDir()
		t.Chdir(workDir)
		cfgPath := filepath.Join(workDir, "plaintext_config.json")
		const cfgBody = `{"databasePairs":[{"source":{"connectionString":"mongodb://alice:s3cr3t-pw@source.example.com:27017/srcdb","database":"srcdb"},"target":{"connectionString":"mongodb://target.example.com:443/tgtdb?tls=true","database":"tgtdb"}}]}`
		if err := os.WriteFile(cfgPath, []byte(cfgBody), 0o600); err != nil {
			t.Fatalf("os.WriteFile: %v", err)
		}

		migratorCalled := false
		deps := runDeps{
			maximizeFDLimit: func(*logger.Logger) {},
			runMigrator: func(context.Context, *migration.Migrator, *config.Config, cliOptions, *logger.Logger) error {
				migratorCalled = true
				return nil
			},
		}

		err := runWithDeps(t.Context(), []string{"-config=" + cfgPath, "-mode=backfill-only"}, &stdout, nil, deps)
		if err == nil {
			t.Fatal("runWithDeps(plaintext) error = nil, want transport security error")
		}
		if strings.Contains(err.Error(), "s3cr3t-pw") {
			t.Fatalf("error leaked password: %v", err)
		}
		if migratorCalled {
			t.Fatal("runMigrator called despite plaintext rejection")
		}
		if _, statErr := os.Stat(migration.DefaultStateDir); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("os.Stat(%q) after plaintext rejection error = %v, want os.ErrNotExist", migration.DefaultStateDir, statErr)
		}
	})

	t.Run("allow_insecure_transport_permits_plaintext_and_warns", func(t *testing.T) {
		var stdout bytes.Buffer
		workDir := t.TempDir()
		t.Chdir(workDir)
		cfgPath := filepath.Join(workDir, "plaintext_config.json")
		const cfgBody = `{"databasePairs":[{"source":{"connectionString":"mongodb://alice:s3cr3t-pw@source.example.com:27017/srcdb","database":"srcdb"},"target":{"connectionString":"mongodb://target.example.com:443/tgtdb?tls=true","database":"tgtdb"}}]}`
		if err := os.WriteFile(cfgPath, []byte(cfgBody), 0o600); err != nil {
			t.Fatalf("os.WriteFile: %v", err)
		}

		migratorCalled := false
		deps := runDeps{
			maximizeFDLimit: func(*logger.Logger) {},
			runMigrator: func(context.Context, *migration.Migrator, *config.Config, cliOptions, *logger.Logger) error {
				migratorCalled = true
				return nil
			},
		}

		err := runWithDeps(t.Context(), []string{"-config=" + cfgPath, "-mode=backfill-only", "-allow-insecure-transport"}, &stdout, nil, deps)
		if err != nil {
			t.Fatalf("runWithDeps(-allow-insecure-transport) error = %v, want nil", err)
		}
		if !migratorCalled {
			t.Fatal("runMigrator not called with -allow-insecure-transport")
		}
		out := stdout.String()
		if !strings.Contains(out, "WARNING:") || !strings.Contains(out, "plaintext transport") {
			t.Errorf("stdout missing insecure transport warning: %s", out)
		}
		if strings.Contains(out, "s3cr3t-pw") {
			t.Fatalf("stdout leaked source password: %s", out)
		}
	})

	t.Run("allow_insecure_transport_false_overrides_config_true", func(t *testing.T) {
		var stdout bytes.Buffer
		workDir := t.TempDir()
		t.Chdir(workDir)
		cfgPath := filepath.Join(workDir, "optin_config.json")
		const cfgBody = `{"allowInsecureTransport":true,"databasePairs":[{"source":{"connectionString":"mongodb://source.example.com:27017/srcdb","database":"srcdb"},"target":{"connectionString":"mongodb://target.example.com:443/tgtdb?tls=true","database":"tgtdb"}}]}`
		if err := os.WriteFile(cfgPath, []byte(cfgBody), 0o600); err != nil {
			t.Fatalf("os.WriteFile: %v", err)
		}

		migratorCalled := false
		deps := runDeps{
			maximizeFDLimit: func(*logger.Logger) {},
			runMigrator: func(context.Context, *migration.Migrator, *config.Config, cliOptions, *logger.Logger) error {
				migratorCalled = true
				return nil
			},
		}

		err := runWithDeps(t.Context(), []string{"-config=" + cfgPath, "-mode=backfill-only", "-allow-insecure-transport=false"}, &stdout, nil, deps)
		if err == nil {
			t.Fatal("runWithDeps(-allow-insecure-transport=false) error = nil, want rejection")
		}
		if migratorCalled {
			t.Fatal("runMigrator called despite -allow-insecure-transport=false")
		}
	})
}

func TestRunLegacyRootStateGuard(t *testing.T) {
	t.Run("legacy_root_file_fails_fast_before_lock_and_state_dir_creation", func(t *testing.T) {
		var stdout bytes.Buffer
		cfgPath := writeTestConfig(t, "")
		logPath := filepath.Join(t.TempDir(), "firesync.log")
		if err := os.WriteFile("resumeToken-global.json", []byte(`{"token":"secret"}`), 0o600); err != nil {
			t.Fatalf("os.WriteFile legacy file: %v", err)
		}

		var openedFile *os.File
		lockCalled := false
		migratorCalled := false
		deps := runDeps{
			maximizeFDLimit: func(*logger.Logger) {},
			openLogFile: func(l *logger.Logger, p string) (*os.File, error) {
				f, err := l.SetOutputFile(p)
				openedFile = f
				return f, err
			},
			acquireDirLock: func(dir string) (*migration.DirLock, error) {
				lockCalled = true
				return migration.AcquireDirLock(dir)
			},
			runMigrator: func(context.Context, *migration.Migrator, *config.Config, cliOptions, *logger.Logger) error {
				migratorCalled = true
				return nil
			},
		}

		err := runWithDeps(t.Context(), []string{"-config=" + cfgPath, "-mode=cdc-only", "-log-file=" + logPath}, &stdout, nil, deps)
		if !errors.Is(err, state.ErrLegacyStateDetected) {
			t.Fatalf("runWithDeps error = %v, want errors.Is(_, state.ErrLegacyStateDetected)", err)
		}
		if strings.Contains(err.Error(), "secret") {
			t.Errorf("error leaked legacy file payload: %q", err.Error())
		}
		assertFileClosed(t, openedFile)
		if lockCalled {
			t.Fatal("acquireDirLock called despite legacy root state detection")
		}
		if migratorCalled {
			t.Fatal("runMigrator called despite legacy root state detection")
		}
		if _, statErr := os.Stat(state.DefaultStateDir); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("os.Stat(%q) error = %v, want os.ErrNotExist", state.DefaultStateDir, statErr)
		}
		if _, statErr := os.Stat(migration.DirLockFileName); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("os.Stat(%q) error = %v, want os.ErrNotExist", migration.DirLockFileName, statErr)
		}
		if _, statErr := os.Stat(state.DefaultMetricsFileName); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("os.Stat(%q) error = %v, want os.ErrNotExist", state.DefaultMetricsFileName, statErr)
		}

		fileContent := readFileString(t, logPath)
		for _, out := range []string{stdout.String(), fileContent} {
			for _, want := range []string{"State directory check failed", "resumeToken-global.json", ".firesync", `\"stateDir\": \".\"`} {
				if !strings.Contains(out, want) {
					t.Errorf("output missing %q:\n%s", want, out)
				}
			}
			if strings.Contains(out, "secret") {
				t.Errorf("output leaked legacy file payload:\n%s", out)
			}
		}
	})

	t.Run("same_state_dir_dot_succeeds_with_legacy_root_files", func(t *testing.T) {
		requireAdvisoryDirLockSupport(t)
		var stdout bytes.Buffer
		cfgPath := writeTestConfig(t, "", withStateDir("."))
		if err := os.WriteFile("resumeToken-global.json", []byte(`{"token":"v1"}`), 0o600); err != nil {
			t.Fatalf("os.WriteFile legacy file: %v", err)
		}

		migratorCalled := false
		var seenCheckpointDir string
		deps := runDeps{
			maximizeFDLimit: func(*logger.Logger) {},
			runMigrator: func(_ context.Context, m *migration.Migrator, _ *config.Config, _ cliOptions, _ *logger.Logger) error {
				migratorCalled = true
				seenCheckpointDir = m.CheckpointDir
				return nil
			},
		}

		if err := runWithDeps(t.Context(), []string{"-config=" + cfgPath, "-mode=cdc-only"}, &stdout, nil, deps); err != nil {
			t.Fatalf("runWithDeps error = %v, want nil", err)
		}
		if !migratorCalled {
			t.Fatal("runMigrator was not called")
		}
		if seenCheckpointDir != "." {
			t.Errorf("m.CheckpointDir = %q, want \".\"", seenCheckpointDir)
		}
		if _, err := loadSnapshotFile(state.DefaultMetricsFileName); err != nil {
			t.Fatalf("loadSnapshotFile(%q) error = %v", state.DefaultMetricsFileName, err)
		}
	})

	t.Run("initialized_state_dir_succeeds_with_leftover_legacy_root_files", func(t *testing.T) {
		requireAdvisoryDirLockSupport(t)
		var stdout bytes.Buffer
		cfgPath := writeTestConfig(t, "")
		if err := os.WriteFile("resumeToken-global.json", []byte(`{"token":"old"}`), 0o600); err != nil {
			t.Fatalf("os.WriteFile legacy file: %v", err)
		}
		if err := os.MkdirAll(state.DefaultStateDir, state.DirPerm); err != nil {
			t.Fatalf("os.MkdirAll(%q): %v", state.DefaultStateDir, err)
		}
		if err := os.WriteFile(filepath.Join(state.DefaultStateDir, "resumeToken-global.json"), []byte(`{"token":"migrated"}`), 0o600); err != nil {
			t.Fatalf("os.WriteFile initialized state file: %v", err)
		}

		migratorCalled := false
		deps := runDeps{
			maximizeFDLimit: func(*logger.Logger) {},
			runMigrator: func(context.Context, *migration.Migrator, *config.Config, cliOptions, *logger.Logger) error {
				migratorCalled = true
				return nil
			},
		}

		if err := runWithDeps(t.Context(), []string{"-config=" + cfgPath, "-mode=cdc-only"}, &stdout, nil, deps); err != nil {
			t.Fatalf("runWithDeps error = %v, want nil", err)
		}
		if !migratorCalled {
			t.Fatal("runMigrator was not called")
		}
	})

	t.Run("root_only_firesync_lock_does_not_trigger_false_positive", func(t *testing.T) {
		requireAdvisoryDirLockSupport(t)
		var stdout bytes.Buffer
		cfgPath := writeTestConfig(t, "")
		if err := os.WriteFile(migration.DirLockFileName, []byte{}, 0o600); err != nil {
			t.Fatalf("os.WriteFile(%q): %v", migration.DirLockFileName, err)
		}

		migratorCalled := false
		deps := runDeps{
			maximizeFDLimit: func(*logger.Logger) {},
			runMigrator: func(context.Context, *migration.Migrator, *config.Config, cliOptions, *logger.Logger) error {
				migratorCalled = true
				return nil
			},
		}

		if err := runWithDeps(t.Context(), []string{"-config=" + cfgPath, "-mode=backfill-only"}, &stdout, nil, deps); err != nil {
			t.Fatalf("runWithDeps error = %v, want nil", err)
		}
		if !migratorCalled {
			t.Fatal("runMigrator was not called")
		}
		if _, err := os.Stat(filepath.Join(state.DefaultStateDir, migration.DirLockFileName)); err != nil {
			t.Fatalf("os.Stat(%q) error = %v", filepath.Join(state.DefaultStateDir, migration.DirLockFileName), err)
		}
	})

	t.Run("dry_run_skips_legacy_root_state_guard", func(t *testing.T) {
		var stdout bytes.Buffer
		cfgPath := writeTestConfig(t, "")
		if err := os.WriteFile("resumeToken-global.json", []byte(`{"token":"old"}`), 0o600); err != nil {
			t.Fatalf("os.WriteFile legacy file: %v", err)
		}

		migratorCalled := false
		deps := runDeps{
			maximizeFDLimit: func(*logger.Logger) {},
			runMigrator: func(context.Context, *migration.Migrator, *config.Config, cliOptions, *logger.Logger) error {
				migratorCalled = true
				return nil
			},
		}

		if err := runWithDeps(t.Context(), []string{"-config=" + cfgPath, "-mode=backfill-only", "-dry-run"}, &stdout, nil, deps); err != nil {
			t.Fatalf("runWithDeps(-dry-run) error = %v, want nil", err)
		}
		if !migratorCalled {
			t.Fatal("runMigrator was not called in -dry-run mode")
		}
		if _, statErr := os.Stat(state.DefaultStateDir); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("os.Stat(%q) after -dry-run error = %v, want os.ErrNotExist", state.DefaultStateDir, statErr)
		}
		if _, statErr := os.Stat(state.DefaultMetricsFileName); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("os.Stat(%q) after -dry-run error = %v, want os.ErrNotExist", state.DefaultMetricsFileName, statErr)
		}
	})
}
