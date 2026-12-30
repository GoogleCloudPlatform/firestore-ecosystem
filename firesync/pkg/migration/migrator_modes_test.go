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
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/db"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/telemetry"
	"go.mongodb.org/mongo-driver/bson"
)

func TestMigratorInvalidModesAndReplicationMethods(t *testing.T) {
	log := logger.New()
	baseCfg := func(method string) *config.Config {
		return &config.Config{
			DatabasePairs: []config.DatabasePair{
				{
					Source: config.SourceConfig{
						ConnectionString:  "mongodb://localhost:27017",
						Database:          "src",
						ReplicationMethod: method,
					},
					Target: config.TargetConfig{
						ConnectionString: "mongodb://localhost:27018",
						Database:         "dst",
					},
				},
			},
		}
	}

	t.Run("invalid_modes", func(t *testing.T) {
		m := NewMigrator(baseCfg(""), log)
		for _, mode := range []config.Mode{"migrate", "live", "live-only", "unknown"} {
			err := m.Start(context.Background(), mode)
			if err == nil || !strings.Contains(err.Error(), "invalid mode") {
				t.Fatalf("Migrator.Start(%q) error = %v, want error containing 'invalid mode'", mode, err)
			}
		}
	})

	invalidMethods := []string{"oplog", "oplog-legacy", "unknown"}
	activeModes := []config.Mode{config.ModeBackfillOnly, config.ModeBackfillAndCDC, config.ModeCDCOnly, config.ModeCaptureResumeToken, config.ModeRetryDLQ}

	for _, method := range invalidMethods {
		for _, mode := range activeModes {
			t.Run(string(mode)+"_"+method, func(t *testing.T) {
				cfg := baseCfg(method)
				m := NewMigrator(cfg, log)
				err := m.Start(context.Background(), mode)
				if err == nil || !strings.Contains(err.Error(), "invalid replicationMethod") {
					t.Fatalf("Migrator.Start(%q, method=%q) error = %v, want error containing 'invalid replicationMethod'", mode, method, err)
				}
			})
		}

		t.Run("processDatabasePair_"+method, func(t *testing.T) {
			cfg := baseCfg(method)
			m := NewMigrator(cfg, log)
			err := m.processDatabasePair(context.Background(), cfg.DatabasePairs[0], 0, config.ModeBackfillAndCDC)
			if err == nil || !strings.Contains(err.Error(), "invalid replicationMethod") {
				t.Fatalf("processDatabasePair(backfill-and-cdc, method=%q) error = %v, want error containing 'invalid replicationMethod'", method, err)
			}
		})

		t.Run("startClientLevelReplication_"+method, func(t *testing.T) {
			cfg := baseCfg(method)
			m := NewMigrator(cfg, log)
			err := m.startClientLevelReplication(context.Background(), nil, nil, "src", "dst", nil, cfg.DatabasePairs[0], 0, false, nil, nil)
			if err == nil || !strings.Contains(err.Error(), "invalid replicationMethod") {
				t.Fatalf("startClientLevelReplication(method=%q) error = %v, want error containing 'invalid replicationMethod'", method, err)
			}
		})
	}
}

// TestBackfillOnlyLogsFailedDatabasePair verifies that backfill-only logs a failed database pair
// in its end-of-run summary instead of logging success, and returns the aggregated pair error.
func TestBackfillOnlyLogsFailedDatabasePair(t *testing.T) {
	cfg := &config.Config{
		DatabasePairs: []config.DatabasePair{
			{
				// An unparsable URI fails immediately, without any network access.
				Source: config.SourceConfig{ConnectionString: "not-a-mongodb-uri", Database: "src"},
				Target: config.TargetConfig{ConnectionString: "not-a-mongodb-uri", Database: "dst"},
			},
		},
	}
	log := logger.New()
	var logOutput bytes.Buffer
	log.SetOutput(&logOutput)
	m := NewMigrator(cfg, log)

	err := m.Start(context.Background(), config.ModeBackfillOnly)
	if err == nil {
		t.Fatalf("Migrator.Start(%q) error = nil, want non-nil pair error", config.ModeBackfillOnly)
	}
	for _, want := range []string{"backfill failed for 1 of 1 database pair(s)", "pair 1 (src)"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("Migrator.Start(%q) error = %q, want substring %q", config.ModeBackfillOnly, err, want)
		}
	}

	got := logOutput.String()
	for _, want := range []string{"Backfill finished with failures in 1 of 1 database pair(s)", "pair 1 (src)"} {
		if !strings.Contains(got, want) {
			t.Errorf("Migrator.Start(%q) log output missing %q:\n%s", "backfill-only", want, got)
		}
	}
	if unwanted := "Backfill completed successfully"; strings.Contains(got, unwanted) {
		t.Errorf("Migrator.Start(%q) log output contains %q after a failure:\n%s", "backfill-only", unwanted, got)
	}
}

func TestMigratorMasksCredentialsInLogs(t *testing.T) {
	t.Run("capture-resume-token", func(t *testing.T) {
		const (
			sourceSecret = "s3cr3t-source-pass"
			targetSecret = "s3cr3t-target-pass"
		)
		cfg := &config.Config{
			StatsIntervalMinutes: 0,
			DatabasePairs: []config.DatabasePair{
				{
					Source: config.SourceConfig{
						ConnectionString: "mongodb://alice:" + sourceSecret + "@127.0.0.1:1/src?connectTimeoutMS=50&serverSelectionTimeoutMS=50&directConnection=true",
						Database:         "src",
					},
					Target: config.TargetConfig{
						ConnectionString: "mongodb://bob:" + targetSecret + "@127.0.0.1:1/dst?connectTimeoutMS=50&serverSelectionTimeoutMS=50&directConnection=true",
						Database:         "dst",
					},
				},
			},
		}

		log := logger.New()
		var logOutput bytes.Buffer
		log.SetOutput(&logOutput)
		m := NewMigrator(cfg, log)

		err := m.Start(context.Background(), config.ModeCaptureResumeToken)
		if err == nil {
			t.Fatalf("Migrator.Start(%q) error = nil, want connection error", config.ModeCaptureResumeToken)
		}

		got := logOutput.String()
		want := "Connecting to source MongoDB at mongodb://alice:*****@127.0.0.1:1/src?connectTimeoutMS=50&serverSelectionTimeoutMS=50&directConnection=true"
		if !strings.Contains(got, want) {
			t.Errorf("log output missing %q:\n%s", want, got)
		}
		if strings.Contains(got, sourceSecret) || strings.Contains(err.Error(), sourceSecret) {
			t.Errorf("source secret %q leaked in log/error:\nlog:\n%s\nerr: %v", sourceSecret, got, err)
		}
		if strings.Contains(got, targetSecret) || strings.Contains(err.Error(), targetSecret) {
			t.Errorf("target secret %q leaked in log/error:\nlog:\n%s\nerr: %v", targetSecret, got, err)
		}
	})

	t.Run("backfill-only", func(t *testing.T) {
		const (
			sourceToken  = "fake-source-oauth-token"
			targetSecret = "s3cr3t-target-pass"
		)
		cfg := &config.Config{
			StatsIntervalMinutes: 0,
			DatabasePairs: []config.DatabasePair{
				{
					Source: config.SourceConfig{
						ConnectionString: "mongodb://access_token:" + sourceToken + "@127.0.0.1:1/src?connectTimeoutMS=50&serverSelectionTimeoutMS=50&directConnection=true",
						Database:         "src",
					},
					Target: config.TargetConfig{
						ConnectionString: "mongodb://bob:" + targetSecret + "@127.0.0.1:1/dst?connectTimeoutMS=50&serverSelectionTimeoutMS=50&directConnection=true",
						Database:         "dst",
					},
				},
			},
		}

		log := logger.New()
		var logOutput bytes.Buffer
		log.SetOutput(&logOutput)
		m := NewMigrator(cfg, log)

		err := m.Start(context.Background(), config.ModeBackfillOnly)
		if err == nil {
			t.Fatalf("Migrator.Start(%q) error = nil, want connection error", config.ModeBackfillOnly)
		}

		got := logOutput.String()
		want := "Connecting to source MongoDB at mongodb://access_token:*****@127.0.0.1:1/src?connectTimeoutMS=50&serverSelectionTimeoutMS=50&directConnection=true (MinPoolSize: 128, MaxPoolSize: 256)"
		if !strings.Contains(got, want) {
			t.Errorf("log output missing %q:\n%s", want, got)
		}
		if strings.Contains(got, sourceToken) || strings.Contains(err.Error(), sourceToken) {
			t.Errorf("source token %q leaked in log/error:\nlog:\n%s\nerr: %v", sourceToken, got, err)
		}
		if strings.Contains(got, targetSecret) || strings.Contains(err.Error(), targetSecret) {
			t.Errorf("target secret %q leaked in log/error:\nlog:\n%s\nerr: %v", targetSecret, got, err)
		}
	})
}

func TestMigratorStartContextCancellation(t *testing.T) {
	newTwoPairConfig := func() *config.Config {
		return &config.Config{
			StatsIntervalMinutes: 0,
			DatabasePairs: []config.DatabasePair{
				{
					Source: config.SourceConfig{
						ConnectionString: "mongodb://alice:s3cr3t-source-pass@127.0.0.1:1/src1?connectTimeoutMS=50&serverSelectionTimeoutMS=50&directConnection=true",
						Database:         "src1",
					},
					Target: config.TargetConfig{
						ConnectionString: "mongodb://bob:s3cr3t-target-pass@127.0.0.1:2/dst1?connectTimeoutMS=50&serverSelectionTimeoutMS=50&directConnection=true",
						Database:         "dst1",
					},
				},
				{
					Source: config.SourceConfig{
						ConnectionString: "mongodb://alice:s3cr3t-source-pass@127.0.0.1:3/src2?connectTimeoutMS=50&serverSelectionTimeoutMS=50&directConnection=true",
						Database:         "src2",
					},
					Target: config.TargetConfig{
						ConnectionString: "mongodb://bob:s3cr3t-target-pass@127.0.0.1:4/dst2?connectTimeoutMS=50&serverSelectionTimeoutMS=50&directConnection=true",
						Database:         "dst2",
					},
				},
			},
		}
	}

	t.Run("cdc_only_multiple_pairs", func(t *testing.T) {
		t.Chdir(t.TempDir())
		var logOutput bytes.Buffer
		log := logger.New()
		log.SetOutput(&logOutput)
		m := NewMigrator(newTwoPairConfig(), log)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		if err := m.Start(ctx, config.ModeCDCOnly); err != nil {
			t.Fatalf("Migrator.Start(%q) error = %v, want nil", config.ModeCDCOnly, err)
		}

		got := logOutput.String()
		if strings.Contains(got, "Connecting to source MongoDB") {
			t.Errorf("unexpected MongoDB dial attempt after context cancellation:\n%s", got)
		}
		for _, want := range []string{
			"Database pair 1 stopped due to context cancellation",
			"Database pair 2 stopped due to context cancellation",
			"Shutdown complete.",
		} {
			if !strings.Contains(got, want) {
				t.Errorf("log output missing %q:\n%s", want, got)
			}
		}
	})

	t.Run("backfill_and_cdc_multiple_pairs", func(t *testing.T) {
		t.Chdir(t.TempDir())
		var logOutput bytes.Buffer
		log := logger.New()
		log.SetOutput(&logOutput)
		m := NewMigrator(newTwoPairConfig(), log)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		if err := m.Start(ctx, config.ModeBackfillAndCDC); err != nil {
			t.Fatalf("Migrator.Start(%q) error = %v, want nil", config.ModeBackfillAndCDC, err)
		}

		got := logOutput.String()
		if strings.Contains(got, "Connecting to source MongoDB") {
			t.Errorf("unexpected MongoDB dial attempt after context cancellation:\n%s", got)
		}
		for _, want := range []string{
			"Database pair 1 stopped due to context cancellation",
			"Database pair 2 stopped due to context cancellation",
			"Shutdown complete.",
		} {
			if !strings.Contains(got, want) {
				t.Errorf("log output missing %q:\n%s", want, got)
			}
		}
	})

	t.Run("backfill_only", func(t *testing.T) {
		t.Chdir(t.TempDir())
		var logOutput bytes.Buffer
		log := logger.New()
		log.SetOutput(&logOutput)
		m := NewMigrator(newTwoPairConfig(), log)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		err := m.Start(ctx, config.ModeBackfillOnly)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Migrator.Start(%q) error = %v, want errors.Is(err, context.Canceled)", config.ModeBackfillOnly, err)
		}

		got := logOutput.String()
		if strings.Contains(got, "Connecting to source MongoDB") {
			t.Errorf("unexpected MongoDB dial attempt after context cancellation:\n%s", got)
		}
		if want := "Backfill stopped due to user interrupt (Ctrl+C)"; !strings.Contains(got, want) {
			t.Errorf("log output missing %q:\n%s", want, got)
		}
	})

	t.Run("capture_resume_token", func(t *testing.T) {
		t.Chdir(t.TempDir())
		var logOutput bytes.Buffer
		log := logger.New()
		log.SetOutput(&logOutput)
		m := NewMigrator(newTwoPairConfig(), log)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		err := m.Start(ctx, config.ModeCaptureResumeToken)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Migrator.Start(%q) error = %v, want errors.Is(err, context.Canceled)", config.ModeCaptureResumeToken, err)
		}

		got := logOutput.String()
		if strings.Contains(got, "Connecting to source MongoDB") {
			t.Errorf("unexpected MongoDB dial attempt after context cancellation:\n%s", got)
		}
	})

	t.Run("retry_dlq", func(t *testing.T) {
		t.Chdir(t.TempDir())
		var logOutput bytes.Buffer
		log := logger.New()
		log.SetOutput(&logOutput)
		m := NewMigrator(newTwoPairConfig(), log)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		if err := m.Start(ctx, config.ModeRetryDLQ); err != nil {
			t.Fatalf("Migrator.Start(%q) error = %v, want nil", config.ModeRetryDLQ, err)
		}

		got := logOutput.String()
		if strings.Contains(got, "Connecting to source MongoDB") {
			t.Errorf("unexpected MongoDB dial attempt after context cancellation:\n%s", got)
		}
		if want := "Processing stopped due to user interrupt (Ctrl+C)"; !strings.Contains(got, want) {
			t.Errorf("log output missing %q:\n%s", want, got)
		}
		if unwanted := "DLQ reprocessing completed successfully"; strings.Contains(got, unwanted) {
			t.Errorf("log output unexpectedly contains %q after cancellation:\n%s", unwanted, got)
		}
		if gotPhase := m.FinalizePhase(telemetry.PhaseInterrupted); gotPhase != telemetry.PhaseInterrupted {
			t.Errorf("FinalizePhase(INTERRUPTED) = %q, want %q", gotPhase, telemetry.PhaseInterrupted)
		}
	})
}

func TestIsSystemErrorContextCanceled(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil", err: nil, want: false},
		{name: "context_canceled", err: context.Canceled, want: false},
		{name: "wrapped_context_canceled", err: fmt.Errorf("wrap: %w", context.Canceled), want: false},
		{name: "non_cancel_error", err: errors.New("io timeout"), want: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := isSystemError(tc.err); got != tc.want {
				t.Errorf("isSystemError(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func TestMigratorRejectsRetryDLQDryRun(t *testing.T) {
	seedDir := func(t *testing.T) (string, string, map[string][]byte) {
		t.Helper()
		dir := t.TempDir()
		t.Chdir(dir)
		stateDir := filepath.Join(dir, DefaultStateDir)
		if err := os.MkdirAll(stateDir, 0o700); err != nil {
			t.Fatalf("os.MkdirAll(%q) error = %v", stateDir, err)
		}
		files := map[string][]byte{
			"dlq-global.jsonl":                  []byte("{\"_id\":\"doc-1\",\"phase\":\"initial\"}\n"),
			"dlq-global.jsonl.retry-temp":       []byte("{\"_id\":\"doc-0\",\"phase\":\"initial\"}\n"),
			"initialMigrationState-global.json": []byte("{\"status\":\"completed_with_failures\",\"failedCount\":1}\n"),
		}
		for name, content := range files {
			mustWriteFile(t, filepath.Join(stateDir, name), content)
		}
		return dir, stateDir, snapshotDirBytes(t, stateDir)
	}

	assertRootHasOnlyStateDir := func(t *testing.T, dir string) {
		t.Helper()
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatalf("os.ReadDir(%q) error = %v", dir, err)
		}
		if len(entries) != 1 || entries[0].Name() != DefaultStateDir || !entries[0].IsDir() {
			t.Fatalf("root dir %q entries changed, want only %q dir", dir, DefaultStateDir)
		}
	}

	invalidCfg := func() *config.Config {
		return &config.Config{
			DatabasePairs: []config.DatabasePair{
				{
					Source: config.SourceConfig{ConnectionString: "not-a-mongodb-uri", Database: "src"},
					Target: config.TargetConfig{ConnectionString: "not-a-mongodb-uri", Database: "dst"},
				},
			},
		}
	}

	t.Run("Start_rejects_before_compat_check_or_db_dial", func(t *testing.T) {
		dir, stateDir, wantFiles := seedDir(t)

		log, logBuf := newBufferedLogger()
		m := NewMigrator(invalidCfg(), log)
		m.DryRun = true

		err := m.Start(context.Background(), config.ModeRetryDLQ)
		wantSubstr := "-dry-run is not supported when -mode is 'retry-dlq'"
		if err == nil || !strings.Contains(err.Error(), wantSubstr) {
			t.Fatalf("Migrator.Start(%q, DryRun=true) error = %v, want substring %q", config.ModeRetryDLQ, err, wantSubstr)
		}

		logs := logBuf.String()
		for _, unwanted := range []string{"Running target compatibility check", "Connecting to", "Starting DLQ reprocessing"} {
			if strings.Contains(logs, unwanted) {
				t.Errorf("log output unexpectedly contains %q (expected guard before compat/DB dial):\n%s", unwanted, logs)
			}
		}
		assertDirUnchanged(t, stateDir, wantFiles)
		assertRootHasOnlyStateDir(t, dir)
	})

	t.Run("reprocessDLQ_direct_rejects_without_touching_disk", func(t *testing.T) {
		dir, stateDir, wantFiles := seedDir(t)

		cfg := invalidCfg()
		log, logBuf := newBufferedLogger()
		m := NewMigrator(cfg, log)
		m.DryRun = true

		err := m.reprocessDLQ(context.Background(), cfg.DatabasePairs[0], 0)
		wantSubstr := "-dry-run is not supported when -mode is 'retry-dlq'"
		if err == nil || !strings.Contains(err.Error(), wantSubstr) {
			t.Fatalf("reprocessDLQ(DryRun=true) error = %v, want substring %q", err, wantSubstr)
		}
		if logs := logBuf.String(); logs != "" {
			t.Errorf("reprocessDLQ(DryRun=true) emitted unexpected logs:\n%s", logs)
		}
		assertDirUnchanged(t, stateDir, wantFiles)
		assertRootHasOnlyStateDir(t, dir)
	})
}

func TestBackfillOnlyCleanCompletionWithDLQExitsZero(t *testing.T) {
	t.Chdir(t.TempDir())
	var insertCalls atomic.Int32
	srcDB, dstDB := newMockDBPair(t,
		newScanCursorHandler("src0", "items", []any{"doc-0", "doc-1"}, false, nil),
		func(_ context.Context, cmdName string, _ bson.Raw, _ int) bson.D {
			if cmdName == "insert" {
				if insertCalls.Add(1) == 1 {
					return rejectedWriteReply(1, 1, "simulated rejection")
				}
				return rejectedWriteReply(0, 0, "simulated rejection")
			}
			return bson.D{{Key: "ok", Value: 1}}
		},
	)

	cfg := newBaseTestConfig(1)
	colls := []config.CollectionConfig{{SourceCollection: "items", TargetCollection: "items"}}
	log, logBuf := newBufferedLogger()
	m := NewMigrator(cfg, log)
	m.processPairFn = func(ctx context.Context, pair config.DatabasePair, pairIndex int, mode config.Mode) error {
		_, bf := m.newPairStatsManagers(mode, pair, time.Hour)
		m.registerPairStats(pairIndex, bf, nil)
		return m.backfillDatabasePair(ctx, srcDB, dstDB, pair, pairIndex, colls, bf)
	}

	if err := m.Start(t.Context(), config.ModeBackfillOnly); err != nil {
		t.Fatalf("Migrator.Start(%q) error = %v, want nil when docs are cleanly routed to DLQ", config.ModeBackfillOnly, err)
	}
	if got := m.FinalizePhase(telemetry.PhaseDone); got != telemetry.PhaseDone {
		t.Errorf("FinalizePhase(DONE) = %q, want %q", got, telemetry.PhaseDone)
	}

	dlqPath := filepath.Join(DefaultStateDir, "dlq-global.jsonl")
	queued, err := CountQueuedBackfillFailures(dlqPath, newDiscardLogger())
	if err != nil {
		t.Fatalf("CountQueuedBackfillFailures(%q) error = %v", dlqPath, err)
	}
	if queued != 1 {
		t.Errorf("CountQueuedBackfillFailures(%q) = %d, want 1", dlqPath, queued)
	}
	if _, err := os.Stat("dlq-global.jsonl"); !os.IsNotExist(err) {
		t.Errorf("expected zero root dlq-global.jsonl, stat err = %v", err)
	}

	logs := logBuf.String()
	if want := fmt.Sprintf("1 document(s) from this run were written to the dead letter queue (%s)", dlqPath); !strings.Contains(logs, want) {
		t.Errorf("log output missing %q:\n%s", want, logs)
	}
	for _, unwanted := range []string{"Backfill finished with failures", "Backfill completed successfully"} {
		if strings.Contains(logs, unwanted) {
			t.Errorf("log output unexpectedly contains %q:\n%s", unwanted, logs)
		}
	}
}

func TestBackfillOnlyCustomCheckpointDirIsolatesDLQ(t *testing.T) {
	t.Chdir(t.TempDir())
	customDir := filepath.Join(t.TempDir(), "custom-state")
	var insertCalls atomic.Int32
	srcDB, dstDB := newMockDBPair(t,
		newScanCursorHandler("src0", "items", []any{"doc-0", "doc-1"}, false, nil),
		func(_ context.Context, cmdName string, _ bson.Raw, _ int) bson.D {
			if cmdName == "insert" {
				if insertCalls.Add(1) == 1 {
					return rejectedWriteReply(1, 1, "simulated rejection")
				}
				return rejectedWriteReply(0, 0, "simulated rejection")
			}
			return bson.D{{Key: "ok", Value: 1}}
		},
	)

	cfg := newBaseTestConfig(1)
	colls := []config.CollectionConfig{{SourceCollection: "items", TargetCollection: "items"}}
	log, logBuf := newBufferedLogger()
	m := NewMigrator(cfg, log)
	m.CheckpointDir = customDir
	m.processPairFn = func(ctx context.Context, pair config.DatabasePair, pairIndex int, mode config.Mode) error {
		_, bf := m.newPairStatsManagers(mode, pair, time.Hour)
		m.registerPairStats(pairIndex, bf, nil)
		return m.backfillDatabasePair(ctx, srcDB, dstDB, pair, pairIndex, colls, bf)
	}

	if err := m.Start(t.Context(), config.ModeBackfillOnly); err != nil {
		t.Fatalf("Migrator.Start(%q) error = %v", config.ModeBackfillOnly, err)
	}

	dlqPath := filepath.Join(customDir, "dlq-global.jsonl")
	queued, err := CountQueuedBackfillFailures(dlqPath, newDiscardLogger())
	if err != nil {
		t.Fatalf("CountQueuedBackfillFailures(%q) error = %v", dlqPath, err)
	}
	if queued != 1 {
		t.Errorf("CountQueuedBackfillFailures(%q) = %d, want 1", dlqPath, queued)
	}
	if _, err := os.Stat("dlq-global.jsonl"); !os.IsNotExist(err) {
		t.Errorf("expected zero root dlq-global.jsonl, stat err = %v", err)
	}
	if _, err := os.Stat(DefaultStateDir); !os.IsNotExist(err) {
		t.Errorf("expected zero default state dir %q when custom CheckpointDir is set, stat err = %v", DefaultStateDir, err)
	}
	if want := fmt.Sprintf("1 document(s) from this run were written to the dead letter queue (%s)", dlqPath); !strings.Contains(logBuf.String(), want) {
		t.Errorf("log output missing %q:\n%s", want, logBuf.String())
	}
}

func TestTargetAppMode(t *testing.T) {
	tests := []struct {
		mode      config.Mode
		dryRun    bool
		indexOnly bool
		want      db.TargetAppMode
	}{
		{mode: config.ModeBackfillOnly, dryRun: false, indexOnly: false, want: db.AppModeBackfill},
		{mode: config.ModeCDCOnly, dryRun: false, indexOnly: false, want: db.AppModeCDC},
		{mode: config.ModeBackfillAndCDC, dryRun: false, indexOnly: false, want: db.AppModeBackfillAndCDC},
		{mode: config.ModeRetryDLQ, dryRun: false, indexOnly: false, want: db.AppModeRetryDLQ},
		{mode: config.ModeBackfillOnly, dryRun: false, indexOnly: true, want: db.AppModeIndex},
		{mode: config.ModeCDCOnly, dryRun: false, indexOnly: true, want: db.AppModeIndex},
		{mode: config.ModeBackfillOnly, dryRun: true, indexOnly: false, want: db.AppModeDryRun},
		{mode: config.ModeBackfillOnly, dryRun: true, indexOnly: true, want: db.AppModeDryRun},
		{mode: config.ModeCDCOnly, dryRun: true, indexOnly: false, want: db.AppModeDryRun},
		{mode: config.ModeCaptureResumeToken, dryRun: false, indexOnly: false, want: ""},
	}

	for _, tc := range tests {
		if got := targetAppMode(tc.mode, tc.dryRun, tc.indexOnly); got != tc.want {
			t.Errorf("targetAppMode(%q, dryRun=%v, indexOnly=%v) = %q, want %q", tc.mode, tc.dryRun, tc.indexOnly, got, tc.want)
		}
	}
}
