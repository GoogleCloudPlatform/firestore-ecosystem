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
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/telemetry"
	"github.com/google/go-cmp/cmp"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/bsontype"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/event"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// newDiscardLogger returns a logger that writes nowhere.
func newDiscardLogger() *logger.Logger {
	log := logger.New()
	log.SetOutput(io.Discard)
	return log
}

// newRespondingTarget returns a target collection on an in-memory deployment that answers every
// command with respond(command name, command).
func newRespondingTarget(t *testing.T, respond func(cmdName string, cmd bson.Raw) bson.D) *mongo.Collection {
	t.Helper()
	deployment := newInMemoryMongoDeployment()
	clientOpts := options.Client().SetMonitor(&event.CommandMonitor{
		Started: func(_ context.Context, cse *event.CommandStartedEvent) {
			deployment.enqueueResponse(respond(cse.CommandName, cse.Command))
		},
	})
	clientOpts.Deployment = deployment
	client, err := mongo.Connect(t.Context(), clientOpts)
	if err != nil {
		t.Fatalf("mongo.Connect(target mock) failed: %v", err)
	}
	t.Cleanup(func() { _ = client.Disconnect(context.Background()) })
	return client.Database("dst").Collection("items")
}

// TestWriteBatchSendsRejectedDocumentToQueue verifies the write path that backfill-only uses: when
// the target rejects one document of a batch, and rejects it again when it is retried on its own,
// that document goes to the dead letter queue as a backfill failure and the rest of the batch
// counts as written.
func TestWriteBatchSendsRejectedDocumentToQueue(t *testing.T) {
	log := newDiscardLogger()
	dlqPath := filepath.Join(t.TempDir(), "dlq-global.jsonl")
	dlq := mustNewDLQWriter(t, dlqPath, log)

	const rejection = "simulated rejection by the target"
	var sawUpdate atomic.Bool
	var insertCalls atomic.Int32
	target := newRespondingTarget(t, func(cmdName string, _ bson.Raw) bson.D {
		switch cmdName {
		case "insert":
			if insertCalls.Add(1) == 1 {
				// The bulk insert writes documents 0 and 2 and rejects document 1.
				return rejectedWriteReply(2, 1, rejection)
			}
			// The InsertOne fallback retry of document 1 is rejected as well.
			return rejectedWriteReply(0, 0, rejection)
		case "update":
			sawUpdate.Store(true)
			return bson.D{{Key: "ok", Value: 1}}
		default:
			return bson.D{{Key: "ok", Value: 1}}
		}
	})

	cfg := &config.Config{RetryConfig: config.RetryConfig{MaxRetries: 1, BaseDelayMs: 1, MaxDelayMs: 5}}
	m := NewMigrator(cfg, log)
	batch := []interface{}{
		bson.D{{Key: "_id", Value: "doc-0"}},
		bson.D{{Key: "_id", Value: "doc-1"}},
		bson.D{{Key: "_id", Value: "doc-2"}},
	}
	succeeded, failed, err := m.writeBatch(t.Context(), target, batch, "src", "items", MigrateOptions{DLQ: dlq}, NewRetryManagerFromConfig(cfg, log), 0, nil)
	if err != nil || succeeded != 2 || failed != 1 {
		t.Fatalf("writeBatch() = (%d, %d, %v), want (2, 1, nil)", succeeded, failed, err)
	}
	if sawUpdate.Load() {
		t.Fatalf("backfill bulk fallback issued update/ReplaceOne instead of InsertOne")
	}

	if got := dlq.Count(); got != 1 {
		t.Errorf("DLQWriter.Count() = %d, want 1", got)
	}
	active, err := PopulateActiveFailedIDs(dlqPath, log)
	if err != nil {
		t.Fatalf("PopulateActiveFailedIDs(%q) failed: %v", dlqPath, err)
	}
	wantKey := MakeDLQKey("src", "items", "doc-1")
	if len(active) != 1 || active[wantKey] != "initial" {
		t.Errorf("PopulateActiveFailedIDs(%q) = %v, want only %q with phase \"initial\"", dlqPath, active, wantKey)
	}
}

// TestWriteBatchConvertsUnsupportedIDBeforeWrite verifies that the backfill write path converts an
// _id of a type the target does not support before it sends the document, in a Migrator that was
// never started in a CDC mode. Before backfill-only had a dead letter queue, only the CDC modes
// converted on this path.
func TestWriteBatchConvertsUnsupportedIDBeforeWrite(t *testing.T) {
	log := newDiscardLogger()

	var insertedIDs []string
	target := newRespondingTarget(t, func(cmdName string, cmd bson.Raw) bson.D {
		if cmdName == "insert" {
			docs, err := cmd.LookupErr("documents")
			if err != nil || docs.Type != bsontype.Array {
				t.Errorf("insert command has no documents array: %v", err)
				return bson.D{{Key: "ok", Value: 1}}
			}
			values, err := docs.Array().Values()
			if err != nil {
				t.Errorf("reading the documents of the insert command failed: %v", err)
			}
			for _, v := range values {
				id, ok := v.Document().Lookup("_id").StringValueOK()
				if !ok {
					id = "<not a string>"
				}
				insertedIDs = append(insertedIDs, id)
			}
		}
		return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int32(2)}}
	})

	cfg := &config.Config{RetryConfig: config.RetryConfig{ConvertInvalidIds: true, MaxRetries: 1, BaseDelayMs: 1, MaxDelayMs: 5}}
	m := NewMigrator(cfg, log)
	batch := []interface{}{
		bson.D{{Key: "_id", Value: primitive.DateTime(1700000000000)}},
		bson.D{{Key: "_id", Value: "plain-id"}},
	}
	succeeded, failed, err := m.writeBatch(t.Context(), target, batch, "src", "items", MigrateOptions{DLQ: &NopDLQWriter{}}, NewRetryManagerFromConfig(cfg, log), 0, nil)
	if err != nil || succeeded != 2 || failed != 0 {
		t.Fatalf("writeBatch() = (%d, %d, %v), want (2, 0, nil)", succeeded, failed, err)
	}

	want := []string{"_converted:datetime:1700000000000", "plain-id"}
	if len(insertedIDs) != len(want) || insertedIDs[0] != want[0] || insertedIDs[1] != want[1] {
		t.Errorf("writeBatch() inserted _id values %q, want %q", insertedIDs, want)
	}
}

// TestBackfillOnlySummary verifies the end-of-run log lines of backfill-only: it reports success
// only when no database pair failed and this run wrote nothing to a dead letter queue.
func TestBackfillOnlySummary(t *testing.T) {
	const success = "Backfill completed successfully"
	tests := []struct {
		name     string
		failures []string
		reports  []backfillQueueReport
		want     []string
		unwanted []string
	}{
		{
			name:     "nothing failed",
			want:     []string{success},
			unwanted: []string{"dead letter queue", "Backfill finished"},
		},
		{
			name:    "documents written to the queue",
			reports: []backfillQueueReport{{path: "dlq-pair0.jsonl", count: 3}, {path: "dlq-pair1.jsonl", count: 2}},
			want: []string{
				"5 document(s) from this run were written to the dead letter queue (dlq-pair0.jsonl, dlq-pair1.jsonl)",
				"Run -mode=retry-dlq to retry them",
				"cdc-only will not start until they are gone",
			},
			unwanted: []string{success, "Backfill finished with failures"},
		},
		{
			name:     "database pair failed",
			failures: []string{"pair 1 (src): simulated failure"},
			want:     []string{"Backfill finished with failures in 1 of 2 database pair(s): pair 1 (src): simulated failure"},
			unwanted: []string{success, "dead letter queue"},
		},
		{
			name:     "database pair failed and documents written to the queue",
			failures: []string{"pair 1 (src): simulated failure"},
			reports:  []backfillQueueReport{{path: "dlq-pair1.jsonl", count: 1}},
			want: []string{
				"Backfill finished with failures in 1 of 2 database pair(s)",
				"1 document(s) from this run were written to the dead letter queue (dlq-pair1.jsonl)",
			},
			unwanted: []string{success},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			log := logger.New()
			var logOutput bytes.Buffer
			log.SetOutput(&logOutput)
			m := NewMigrator(&config.Config{}, log)
			m.queueReports = tc.reports

			m.logBackfillOutcome(2, tc.failures)

			got := logOutput.String()
			for _, want := range tc.want {
				if !strings.Contains(got, want) {
					t.Errorf("logBackfillOutcome() log output missing %q:\n%s", want, got)
				}
			}
			for _, unwanted := range tc.unwanted {
				if strings.Contains(got, unwanted) {
					t.Errorf("logBackfillOutcome() log output contains %q:\n%s", unwanted, got)
				}
			}
		})
	}
}

// TestCDCOnlyRefusesQueuedBackfillFailures verifies that cdc-only refuses to start while a dead
// letter queue holds documents that failed during the backfill, or cannot be read, and that
// records which are not unresolved backfill failures do not block it.
func TestCDCOnlyRefusesQueuedBackfillFailures(t *testing.T) {
	// An unparsable URI fails immediately, without any network access.
	pair := config.DatabasePair{
		Source: config.SourceConfig{ConnectionString: "not-a-mongodb-uri", Database: "src"},
		Target: config.TargetConfig{ConnectionString: "not-a-mongodb-uri", Database: "dst"},
	}
	doc := bson.D{{Key: "_id", Value: "doc-1"}}
	writeBackfillFailure := func(t *testing.T, w *DLQWriter) {
		t.Helper()
		if err := w.WriteFailed("src", "items", "doc-1", errors.New("rejected"), "initial", "insert", doc, time.Time{}); err != nil {
			t.Fatalf("WriteFailed() failed: %v", err)
		}
	}

	defaultGlobalDLQ := filepath.Join(DefaultStateDir, "dlq-global.jsonl")
	defaultPair1DLQ := filepath.Join(DefaultStateDir, "dlq-pair1.jsonl")

	tests := []struct {
		name      string
		pairs     int
		queueFile string                           // name of the queue file to create; empty for none
		fill      func(t *testing.T, w *DLQWriter) // records to write to the queue file
		raw       string                           // raw content of the queue file, instead of fill
		wantErr   []string                         // substrings of the refusal; nil when cdc-only may start
	}{
		{name: "no queue file", pairs: 1},
		{name: "queue without records", pairs: 1, queueFile: defaultGlobalDLQ},
		{
			name:      "backfill failure",
			pairs:     1,
			queueFile: defaultGlobalDLQ,
			fill:      writeBackfillFailure,
			wantErr: []string{
				"cannot start cdc-only",
				fmt.Sprintf("1 document(s) failed during the backfill and are still in %s", defaultGlobalDLQ),
				"Run -mode=retry-dlq to retry them",
			},
		},
		{
			name:      "backfill failure resolved later",
			pairs:     1,
			queueFile: defaultGlobalDLQ,
			fill: func(t *testing.T, w *DLQWriter) {
				writeBackfillFailure(t, w)
				if err := w.WriteResolved("src", "items", "doc-1", "initial", time.Now()); err != nil {
					t.Fatalf("WriteResolved() failed: %v", err)
				}
			},
		},
		{
			name:      "CDC failure only",
			pairs:     1,
			queueFile: defaultGlobalDLQ,
			fill: func(t *testing.T, w *DLQWriter) {
				if err := w.WriteFailed("src", "items", "doc-1", errors.New("rejected"), "incremental", "update", doc, time.Now()); err != nil {
					t.Fatalf("WriteFailed() failed: %v", err)
				}
			},
		},
		{
			name:      "backfill failure of the second database pair",
			pairs:     2,
			queueFile: defaultPair1DLQ,
			fill:      writeBackfillFailure,
			wantErr:   []string{"cannot start cdc-only", fmt.Sprintf("still in %s", defaultPair1DLQ)},
		},
		{
			name:      "queue that cannot be read",
			pairs:     1,
			queueFile: defaultGlobalDLQ,
			raw:       "{\"dlqVersion\":\"v999\"}\n",
			wantErr:   []string{"cannot start cdc-only", fmt.Sprintf("cannot read dead letter queue %s", defaultGlobalDLQ)},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Queue files are looked up inside DefaultStateDir under the working directory.
			t.Chdir(t.TempDir())
			log := newDiscardLogger()
			switch {
			case tc.raw != "":
				if err := os.MkdirAll(filepath.Dir(tc.queueFile), 0o700); err != nil {
					t.Fatalf("os.MkdirAll(%q) failed: %v", filepath.Dir(tc.queueFile), err)
				}
				if err := os.WriteFile(tc.queueFile, []byte(tc.raw), 0o644); err != nil {
					t.Fatalf("os.WriteFile(%q) failed: %v", tc.queueFile, err)
				}
			case tc.queueFile != "":
				w := mustNewDLQWriter(t, tc.queueFile, log)
				if tc.fill != nil {
					tc.fill(t, w)
				}
				w.Close()
			}

			cfg := &config.Config{}
			for range tc.pairs {
				cfg.DatabasePairs = append(cfg.DatabasePairs, pair)
			}
			err := NewMigrator(cfg, log).checkNoQueuedBackfillFailures()

			if len(tc.wantErr) == 0 {
				if err != nil {
					t.Fatalf("checkNoQueuedBackfillFailures() error = %v, want nil", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("checkNoQueuedBackfillFailures() error = nil, want an error containing %q", tc.wantErr)
			}
			for _, want := range tc.wantErr {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("checkNoQueuedBackfillFailures() error = %q, want it to contain %q", err, want)
				}
			}
		})
	}

	t.Run("Start refuses before connecting", func(t *testing.T) {
		t.Chdir(t.TempDir())
		w, err := NewDLQWriter(defaultGlobalDLQ, newDiscardLogger())
		if err != nil {
			t.Fatalf("NewDLQWriter(%q) failed: %v", defaultGlobalDLQ, err)
		}
		writeBackfillFailure(t, w)
		w.Close()

		log := logger.New()
		var logOutput bytes.Buffer
		log.SetOutput(&logOutput)
		m := NewMigrator(&config.Config{DatabasePairs: []config.DatabasePair{pair}}, log)

		err = m.Start(context.Background(), config.ModeCDCOnly)
		if err == nil || !strings.Contains(err.Error(), "failed during the backfill") {
			t.Fatalf("Migrator.Start(%q) error = %v, want an error containing %q", config.ModeCDCOnly, err, "failed during the backfill")
		}
		if unwanted := "Connecting to source MongoDB"; strings.Contains(logOutput.String(), unwanted) {
			t.Errorf("Migrator.Start(%q) log output contains %q, want a refusal before any connection:\n%s", config.ModeCDCOnly, unwanted, logOutput.String())
		}

		// The queue blocks cdc-only only: backfill-only bypasses the queue check and attempts to connect.
		err = m.Start(context.Background(), config.ModeBackfillOnly)
		if err == nil || !strings.Contains(err.Error(), "failed to connect to source MongoDB") {
			t.Errorf("Migrator.Start(%q) error = %v, want connection error", config.ModeBackfillOnly, err)
		}
		if want := "Connecting to source MongoDB"; !strings.Contains(logOutput.String(), want) {
			t.Errorf("Migrator.Start(%q) log output missing %q:\n%s", config.ModeBackfillOnly, want, logOutput.String())
		}
	})

	t.Run("Start ignores legacy root dlq", func(t *testing.T) {
		t.Chdir(t.TempDir())
		w := mustNewDLQWriter(t, "dlq-global.jsonl", newDiscardLogger())
		writeBackfillFailure(t, w)
		w.Close()

		log := logger.New()
		var logOutput bytes.Buffer
		log.SetOutput(&logOutput)
		m := NewMigrator(&config.Config{DatabasePairs: []config.DatabasePair{pair}}, log)

		err := m.Start(context.Background(), config.ModeCDCOnly)
		if err == nil || !strings.Contains(err.Error(), "failed to connect to source MongoDB") {
			t.Fatalf("Migrator.Start(%q) error = %v, want connection error (root dlq ignored)", config.ModeCDCOnly, err)
		}
	})

	t.Run("Start respects custom CheckpointDir", func(t *testing.T) {
		t.Chdir(t.TempDir())
		customDir := filepath.Join(t.TempDir(), "custom-state")
		customDLQ := filepath.Join(customDir, "dlq-global.jsonl")
		w := mustNewDLQWriter(t, customDLQ, newDiscardLogger())
		writeBackfillFailure(t, w)
		w.Close()

		log := logger.New()
		var logOutput bytes.Buffer
		log.SetOutput(&logOutput)
		m := NewMigrator(&config.Config{DatabasePairs: []config.DatabasePair{pair}}, log)
		m.CheckpointDir = customDir

		err := m.Start(context.Background(), config.ModeCDCOnly)
		if err == nil || !strings.Contains(err.Error(), "failed during the backfill") || !strings.Contains(err.Error(), customDLQ) {
			t.Fatalf("Migrator.Start(%q) error = %v, want refusal naming %q", config.ModeCDCOnly, err, customDLQ)
		}
		if unwanted := "Connecting to source MongoDB"; strings.Contains(logOutput.String(), unwanted) {
			t.Errorf("Migrator.Start(%q) log output contains %q, want refusal before connecting:\n%s", config.ModeCDCOnly, unwanted, logOutput.String())
		}
	})
}

// TestWriteBatchAbortsOnDLQWriteFailedError verifies that resilient-mode writeBatch returns the
// DLQ WriteFailed error immediately across transform, bulk-fallback, and non-bulk-fallback failure
// paths while keeping BackfillStatsManager document accounting conserved.
func TestWriteBatchAbortsOnDLQWriteFailedError(t *testing.T) {
	dlqErr := errors.New("dlq disk full")

	tests := []struct {
		name  string
		setup func(t *testing.T) (batch []any, cfg *config.Config, target *mongo.Collection, checkCalls func(t *testing.T))
	}{
		{
			name: "transform_error",
			setup: func(t *testing.T) ([]any, *config.Config, *mongo.Collection, func(*testing.T)) {
				batch := []any{bson.Raw([]byte{0xff, 0xff}), bson.D{{Key: "_id", Value: "doc-2"}}}
				return batch, &config.Config{DropEmptyFieldNames: true}, newMockCollection(t, "dst", "items", nil), nil
			},
		},
		{
			name: "bulk_fallback_rejection",
			setup: func(t *testing.T) ([]any, *config.Config, *mongo.Collection, func(*testing.T)) {
				var insertCalls atomic.Int32
				target := newMockCollection(t, "dst", "items", func(_ context.Context, cmdName string, _ bson.Raw, _ int) bson.D {
					if cmdName == "insert" {
						if insertCalls.Add(1) == 1 {
							return writeErrorsReply(1,
								bson.D{{Key: "index", Value: int32(1)}, {Key: "code", Value: int32(2)}, {Key: "errmsg", Value: "rejected"}},
								bson.D{{Key: "index", Value: int32(2)}, {Key: "code", Value: int32(2)}, {Key: "errmsg", Value: "rejected"}},
							)
						}
						return rejectedWriteReply(0, 0, "rejected")
					}
					return bson.D{{Key: "ok", Value: 1}}
				})
				return makeBatch("doc-0", "doc-1", "doc-2"), newBaseTestConfig(0), target, func(t *testing.T) {
					if got := insertCalls.Load(); got != 2 {
						t.Errorf("Insert calls = %d, want 2 (1 bulk + 1 InsertOne fallback abort on first DLQ error)", got)
					}
				}
			},
		},
		{
			name: "non_bulk_fallback_rejection",
			setup: func(t *testing.T) ([]any, *config.Config, *mongo.Collection, func(*testing.T)) {
				var insertCalls atomic.Int32
				target := newMockCollection(t, "dst", "items", func(_ context.Context, cmdName string, _ bson.Raw, _ int) bson.D {
					if cmdName == "insert" {
						if insertCalls.Add(1) == 1 {
							return mockCommandError(2, "BadValue", "non-bulk insert error")
						}
						return mockCommandError(2, "BadValue", "insertOne rejected")
					}
					return bson.D{{Key: "ok", Value: 1}}
				})
				return makeBatch("doc-0", "doc-1"), newBaseTestConfig(0), target, func(t *testing.T) {
					if got := insertCalls.Load(); got != 2 {
						t.Errorf("insert calls = %d, want 2 (1 bulk + 1 individual before abort)", got)
					}
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			log := newDiscardLogger()
			dlq := &mockDLQ{writeFailedErr: dlqErr}
			stats := NewBackfillStatsManager(log, time.Hour, nil)
			batch, cfg, target, checkCalls := tc.setup(t)
			for range batch {
				stats.RecordRead(0, 0)
			}
			stats.RecordWorkerReceived(int64(len(batch)))

			succeeded, failed, err := NewMigrator(cfg, log).writeBatch(
				t.Context(), target, batch, "src", "items",
				MigrateOptions{DLQ: dlq, BackfillStatsManager: stats},
				NewRetryManagerFromConfig(cfg, log), 0, nil,
			)
			if !errors.Is(err, dlqErr) {
				t.Fatalf("writeBatch() error = %v, want %v", err, dlqErr)
			}
			if succeeded != 0 || failed != 0 {
				t.Errorf("writeBatch() counts = (%d, %d), want (0, 0)", succeeded, failed)
			}
			if checkCalls != nil {
				checkCalls(t)
			}
			if got := dlq.failedCalls.Load(); got != 1 {
				t.Errorf("WriteFailed calls = %d, want 1 (abort on first DLQ error)", got)
			}
			if got := dlq.Count(); got != 0 {
				t.Errorf("dlq.Count() = %d, want 0", got)
			}
			c := stats.TelemetryCounters()
			if inFlight := inFlightBackfillDocs(c); inFlight != 0 {
				t.Errorf("inFlightBackfillDocs() = %d, want 0 (counters=%+v)", inFlight, c)
			}
		})
	}
}

// TestBackfillWithholdsAckOnDLQWriteFailedError verifies that both sequential and parallel backfill
// abort with the DLQ error and withhold AckBatch when WriteFailed fails, leaving the checkpoint
// incomplete with SavedLastID == nil.
func TestBackfillWithholdsAckOnDLQWriteFailedError(t *testing.T) {
	dlqErr := errors.New("dlq write failed")
	ids := []any{"doc-0", "doc-1"}

	modes := []struct {
		name string
		run  func(m *Migrator, ctx context.Context, dbName, collName string, src, dst *mongo.Collection, dir string, total int64, opts MigrateOptions) (int64, int64, error)
	}{
		{
			name: "sequential",
			run: func(m *Migrator, ctx context.Context, dbName, collName string, src, dst *mongo.Collection, dir string, total int64, opts MigrateOptions) (int64, int64, error) {
				return m.migrateCollectionSequentialWithCollections(ctx, dbName, collName, src, dst, dir, total, opts)
			},
		},
		{
			name: "parallel",
			run: func(m *Migrator, ctx context.Context, dbName, collName string, src, dst *mongo.Collection, dir string, total int64, opts MigrateOptions) (int64, int64, error) {
				return m.migrateCollectionParallelWithCollections(ctx, dbName, collName, src, dst, dir, total, opts)
			},
		},
	}

	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			dbName := tc.name + "_dlq_err_db"
			collName := tc.name + "_dlq_err_coll"
			tmpDir := t.TempDir()
			log := newDiscardLogger()
			dlq := &mockDLQ{writeFailedErr: dlqErr}

			var insertCalls atomic.Int32
			srcColl := newMockCollection(t, dbName, collName, nil, withScanCursor(ids, false, nil))
			dstColl := newMockCollection(t, dbName, collName, func(_ context.Context, cmdName string, _ bson.Raw, _ int) bson.D {
				if cmdName == "insert" {
					if insertCalls.Add(1) == 1 {
						return rejectedWriteReply(1, 1, "rejected")
					}
					return rejectedWriteReply(0, 0, "rejected")
				}
				return bson.D{{Key: "ok", Value: 1}}
			})

			cfg := newBaseTestConfig(0)
			_, _, err := tc.run(NewMigrator(cfg, log), t.Context(), dbName, collName, srcColl, dstColl, tmpDir, int64(len(ids)), MigrateOptions{DLQ: dlq})
			if !errors.Is(err, dlqErr) {
				t.Fatalf("%s backfill error = %v, want %v", tc.name, err, dlqErr)
			}

			cp, loadErr := LoadPartitionCheckpoint(GetPartitionCheckpointPath(tmpDir, dbName, collName, 0, 1))
			if loadErr != nil || cp == nil {
				t.Fatalf("LoadPartitionCheckpoint() = (%v, %v), want saved incomplete checkpoint", cp, loadErr)
			}
			if cp.IsCompleted() {
				t.Error("aborted backfill checkpoint was unexpectedly marked Completed")
			}
			if cp.ApproximateDocsMigrated != 0 {
				t.Errorf("ApproximateDocsMigrated = %d, want 0 (AckBatch must be withheld)", cp.ApproximateDocsMigrated)
			}
			if boundary := cp.TypeProgress[BSONTypeString]; boundary != nil && boundary.SavedLastID != nil {
				t.Errorf("SavedLastID = %v, want nil (AckBatch must be withheld)", boundary.SavedLastID)
			}
		})
	}
}

// TestWriteBatchResilientCancelSkipsDLQAndPreservesStats verifies that canceling resilient-mode
// writeBatch during bulk InsertMany or fallback InsertOne skips WriteFailed, leaves
// failed and dlqCount at 0, records discarded documents, and returns context.Canceled.
func TestWriteBatchResilientCancelSkipsDLQAndPreservesStats(t *testing.T) {
	tests := []struct {
		name    string
		handler func(cancel context.CancelFunc) opMsgHandler
	}{
		{
			name: "bulk_insert_many_canceled",
			handler: func(cancel context.CancelFunc) opMsgHandler {
				return func(_ context.Context, cmdName string, _ bson.Raw, _ int) bson.D {
					if cmdName == "insert" {
						cancel()
					}
					return bson.D{{Key: "ok", Value: 1}}
				}
			},
		},
		{
			name: "fallback_insert_from_bulk_canceled",
			handler: func(cancel context.CancelFunc) opMsgHandler {
				var insertCalls atomic.Int32
				return func(_ context.Context, cmdName string, _ bson.Raw, _ int) bson.D {
					if cmdName == "insert" {
						if insertCalls.Add(1) == 1 {
							return rejectedWriteReply(1, 1, "rejected")
						}
						cancel()
					}
					return bson.D{{Key: "ok", Value: 1}}
				}
			},
		},
		{
			name: "fallback_insert_one_canceled",
			handler: func(cancel context.CancelFunc) opMsgHandler {
				var insertCalls atomic.Int32
				return func(_ context.Context, cmdName string, _ bson.Raw, _ int) bson.D {
					if cmdName == "insert" {
						if insertCalls.Add(1) == 1 {
							return mockCommandError(2, "BadValue", "non-bulk insert error")
						}
						cancel()
					}
					return bson.D{{Key: "ok", Value: 1}}
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			log := newDiscardLogger()
			dlq := &mockDLQ{}
			stats := NewBackfillStatsManager(log, time.Hour, nil)
			batch := makeBatch("doc-0", "doc-1")
			for range batch {
				stats.RecordRead(0, 0)
			}
			stats.RecordWorkerReceived(int64(len(batch)))

			runCtx, cancel := context.WithCancel(t.Context())
			defer cancel()

			target := newMockCollection(t, "dst", "items", tc.handler(cancel))
			cfg := newBaseTestConfig(0)
			succeeded, failed, err := NewMigrator(cfg, log).writeBatch(
				runCtx, target, batch, "src", "items",
				MigrateOptions{DLQ: dlq, BackfillStatsManager: stats},
				NewRetryManagerFromConfig(cfg, log), 0, nil,
			)
			if err != context.Canceled {
				t.Fatalf("writeBatch() error = %v, want context.Canceled", err)
			}
			if succeeded != 0 || failed != 0 {
				t.Errorf("writeBatch() counts = (%d, %d), want (0, 0)", succeeded, failed)
			}
			if dlq.failedCalls.Load() != 0 || dlq.Count() != 0 {
				t.Errorf("DLQ calls=%d count=%d, want 0 and 0 on cancel", dlq.failedCalls.Load(), dlq.Count())
			}
			c := stats.TelemetryCounters()
			if c.DocsFailed != 0 || stats.cumulativeDLQCount.Load() != 0 || c.DocsDiscarded != int64(len(batch)) || inFlightBackfillDocs(c) != 0 {
				t.Errorf("stats mismatch: counters=%+v dlqCount=%d inFlight=%d", c, stats.cumulativeDLQCount.Load(), inFlightBackfillDocs(c))
			}
		})
	}
}

// TestWriteBatchUnattributableBulkWriteExceptionFallsBack verifies that unattributable
// BulkWriteExceptions fall back to per-document InsertOne via handleResilientNonBulkFailure instead
// of silently dropping documents. Wire-reachable unattributable replies (WriteConcernError alone
// and WriteConcernError combined with in-range WriteErrors) are exercised end-to-end through
// writeBatch, while defensive edge cases that the MongoDB driver does not emit cleanly from wire
// replies (empty BulkWriteException{}, negative/out-of-range WriteError indices, duplicate indices)
// are verified directly against attributableBulkWriteException.
func TestWriteBatchUnattributableBulkWriteExceptionFallsBack(t *testing.T) {
	t.Run("write_concern_error_only", func(t *testing.T) {
		log := newDiscardLogger()
		dlqPath := filepath.Join(t.TempDir(), "dlq-global.jsonl")
		dlq := mustNewDLQWriter(t, dlqPath, log)
		stats := NewBackfillStatsManager(log, time.Hour, nil)
		batch := makeBatch("doc-0", "doc-1")
		for range batch {
			stats.RecordRead(0, 0)
		}
		stats.RecordWorkerReceived(int64(len(batch)))

		var insertCalls atomic.Int32
		var sawUpdate atomic.Bool
		target := newRespondingTarget(t, func(cmdName string, _ bson.Raw) bson.D {
			switch cmdName {
			case "insert":
				if insertCalls.Add(1) == 1 {
					return bson.D{
						{Key: "ok", Value: 1},
						{Key: "n", Value: int32(0)},
						{Key: "writeConcernError", Value: bson.D{
							{Key: "code", Value: int32(64)},
							{Key: "errmsg", Value: "waiting for replication timed out"},
						}},
					}
				}
				return rejectedWriteReply(0, 0, "permanent rejection")
			case "update":
				sawUpdate.Store(true)
				return bson.D{{Key: "ok", Value: 1}}
			default:
				return bson.D{{Key: "ok", Value: 1}}
			}
		})

		cfg := &config.Config{RetryConfig: config.RetryConfig{MaxRetries: 1, BaseDelayMs: 1, MaxDelayMs: 5}}
		succeeded, failed, err := NewMigrator(cfg, log).writeBatch(
			t.Context(), target, batch, "src", "items",
			MigrateOptions{DLQ: dlq, BackfillStatsManager: stats},
			NewRetryManagerFromConfig(cfg, log), 0, nil,
		)
		if err != nil {
			t.Fatalf("writeBatch() unexpected error: %v", err)
		}
		if sawUpdate.Load() {
			t.Fatalf("writeBatch() issued update/ReplaceOne instead of InsertOne fallback")
		}
		if got := insertCalls.Load(); got != 3 {
			t.Fatalf("insertCalls = %d, want 3 (1 bulk + 2 InsertOne fallbacks)", got)
		}
		if succeeded != 0 || failed != 2 {
			t.Fatalf("writeBatch() = (%d, %d), want (0, 2)", succeeded, failed)
		}
		if dlq.Count() != 2 {
			t.Fatalf("DLQ count = %d, want 2", dlq.Count())
		}
		active, err := PopulateActiveFailedIDs(dlqPath, log)
		if err != nil {
			t.Fatalf("PopulateActiveFailedIDs(%q) failed: %v", dlqPath, err)
		}
		wantActive := map[string]string{
			MakeDLQKey("src", "items", "doc-0"): "initial",
			MakeDLQKey("src", "items", "doc-1"): "initial",
		}
		if diff := cmp.Diff(wantActive, active); diff != "" {
			t.Errorf("PopulateActiveFailedIDs() mismatch (-want +got):\n%s", diff)
		}
		wantCounters := telemetry.BackfillCounters{
			DocsRead:          2,
			DocsFailed:        2,
			BatchesFlushed:    1,
			SequentialRetries: 2,
		}
		gotCounters := stats.TelemetryCounters()
		if diff := cmp.Diff(wantCounters, gotCounters); diff != "" {
			t.Errorf("TelemetryCounters() mismatch (-want +got):\n%s", diff)
		}
		if inFlight := inFlightBackfillDocs(gotCounters); inFlight != 0 {
			t.Errorf("inFlightBackfillDocs() = %d, want 0", inFlight)
		}
	})

	t.Run("write_concern_error_with_in_range_write_errors", func(t *testing.T) {
		log := newDiscardLogger()
		dlqPath := filepath.Join(t.TempDir(), "dlq-global.jsonl")
		dlq := mustNewDLQWriter(t, dlqPath, log)
		stats := NewBackfillStatsManager(log, time.Hour, nil)
		batch := makeBatch("doc-0", "doc-1")
		for range batch {
			stats.RecordRead(0, 0)
		}
		stats.RecordWorkerReceived(int64(len(batch)))

		var insertCalls atomic.Int32
		var sawUpdate atomic.Bool
		target := newRespondingTarget(t, func(cmdName string, _ bson.Raw) bson.D {
			switch cmdName {
			case "insert":
				switch insertCalls.Add(1) {
				case 1:
					return bson.D{
						{Key: "ok", Value: 1},
						{Key: "n", Value: int32(1)},
						{Key: "writeErrors", Value: bson.A{
							bson.D{{Key: "index", Value: int32(0)}, {Key: "code", Value: int32(2)}, {Key: "errmsg", Value: "batch write error"}},
						}},
						{Key: "writeConcernError", Value: bson.D{
							{Key: "code", Value: int32(64)},
							{Key: "errmsg", Value: "waiting for replication timed out"},
						}},
					}
				case 2:
					return rejectedWriteReply(0, 0, "doc-0 permanent rejection")
				default:
					return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int32(1)}}
				}
			case "update":
				sawUpdate.Store(true)
				return bson.D{{Key: "ok", Value: 1}}
			default:
				return bson.D{{Key: "ok", Value: 1}}
			}
		})

		cfg := &config.Config{RetryConfig: config.RetryConfig{MaxRetries: 1, BaseDelayMs: 1, MaxDelayMs: 5}}
		succeeded, failed, err := NewMigrator(cfg, log).writeBatch(
			t.Context(), target, batch, "src", "items",
			MigrateOptions{DLQ: dlq, BackfillStatsManager: stats},
			NewRetryManagerFromConfig(cfg, log), 0, nil,
		)
		if err != nil {
			t.Fatalf("writeBatch() unexpected error: %v", err)
		}
		if sawUpdate.Load() {
			t.Fatalf("writeBatch() issued update/ReplaceOne instead of InsertOne fallback")
		}
		if got := insertCalls.Load(); got != 3 {
			t.Fatalf("insertCalls = %d, want 3 (1 bulk + 2 InsertOne fallbacks so doc-1 is not silently dropped)", got)
		}
		if succeeded != 1 || failed != 1 {
			t.Fatalf("writeBatch() = (%d, %d), want (1, 1)", succeeded, failed)
		}
		if dlq.Count() != 1 {
			t.Fatalf("DLQ count = %d, want 1", dlq.Count())
		}
		active, err := PopulateActiveFailedIDs(dlqPath, log)
		if err != nil {
			t.Fatalf("PopulateActiveFailedIDs(%q) failed: %v", dlqPath, err)
		}
		wantActive := map[string]string{
			MakeDLQKey("src", "items", "doc-0"): "initial",
		}
		if diff := cmp.Diff(wantActive, active); diff != "" {
			t.Errorf("PopulateActiveFailedIDs() mismatch (-want +got):\n%s", diff)
		}
		wantCounters := telemetry.BackfillCounters{
			DocsRead:          2,
			DocsApplied:       1,
			DocsFailed:        1,
			BatchesFlushed:    1,
			SequentialRetries: 2,
		}
		gotCounters := stats.TelemetryCounters()
		if diff := cmp.Diff(wantCounters, gotCounters); diff != "" {
			t.Errorf("TelemetryCounters() mismatch (-want +got):\n%s", diff)
		}
		if inFlight := inFlightBackfillDocs(gotCounters); inFlight != 0 {
			t.Errorf("inFlightBackfillDocs() = %d, want 0", inFlight)
		}
	})

	t.Run("attributableBulkWriteException_helper", func(t *testing.T) {
		if _, ok := attributableBulkWriteException(mongo.BulkWriteException{
			WriteConcernError: &mongo.WriteConcernError{Code: 64},
			WriteErrors:       []mongo.BulkWriteError{{WriteError: mongo.WriteError{Index: 0, Code: 2}}},
		}, 2); ok {
			t.Fatal("expected WriteConcernError BulkWriteException not to be attributable")
		}
		if _, ok := attributableBulkWriteException(fmt.Errorf("wrapped: %w", mongo.BulkWriteException{}), 2); ok {
			t.Fatal("expected empty WriteErrors BulkWriteException not to be attributable")
		}
		if _, ok := attributableBulkWriteException(mongo.BulkWriteException{
			WriteErrors: []mongo.BulkWriteError{{WriteError: mongo.WriteError{Index: -1, Code: 2}}},
		}, 2); ok {
			t.Fatal("expected negative WriteError index not to be attributable")
		}
		if _, ok := attributableBulkWriteException(mongo.BulkWriteException{
			WriteErrors: []mongo.BulkWriteError{{WriteError: mongo.WriteError{Index: 2, Code: 2}}},
		}, 2); ok {
			t.Fatal("expected out-of-range WriteError index not to be attributable")
		}
		if _, ok := attributableBulkWriteException(mongo.BulkWriteException{
			WriteErrors: []mongo.BulkWriteError{
				{WriteError: mongo.WriteError{Index: 0, Code: 2}},
				{WriteError: mongo.WriteError{Index: 0, Code: 11000}},
			},
		}, 2); ok {
			t.Fatal("expected duplicate WriteError index not to be attributable")
		}
		if _, ok := attributableBulkWriteException(fmt.Errorf("wrapped: %w", mongo.BulkWriteException{
			WriteErrors: []mongo.BulkWriteError{{WriteError: mongo.WriteError{Index: 1, Code: 2}}},
		}), 2); !ok {
			t.Fatal("expected wrapped valid in-range WriteError without WriteConcernError to be attributable")
		}
	})
}

// TestWriteBatchResilientBulkFallbackInsertOne verifies the non-DLQ outcomes of the per-document
// InsertOne fallback inside handleResilientBulkFailure: transient batch errors that succeed on
// InsertOne retry, and duplicate-key errors that skip overwriting without writing to DLQ.
func TestWriteBatchResilientBulkFallbackInsertOne(t *testing.T) {
	t.Run("fallback_succeeds_without_dlq", func(t *testing.T) {
		log := newDiscardLogger()
		dlqPath := filepath.Join(t.TempDir(), "dlq-global.jsonl")
		dlq := mustNewDLQWriter(t, dlqPath, log)
		stats := NewBackfillStatsManager(log, time.Hour, nil)
		batch := makeBatch("doc-0", "doc-1")
		for range batch {
			stats.RecordRead(0, 0)
		}
		stats.RecordWorkerReceived(int64(len(batch)))

		var insertCalls atomic.Int32
		var sawUpdate atomic.Bool
		target := newRespondingTarget(t, func(cmdName string, _ bson.Raw) bson.D {
			switch cmdName {
			case "insert":
				if insertCalls.Add(1) == 1 {
					return rejectedWriteReply(1, 1, "transient batch validation error")
				}
				return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int32(1)}}
			case "update":
				sawUpdate.Store(true)
				return bson.D{{Key: "ok", Value: 1}}
			default:
				return bson.D{{Key: "ok", Value: 1}}
			}
		})

		cfg := &config.Config{RetryConfig: config.RetryConfig{MaxRetries: 1, BaseDelayMs: 1, MaxDelayMs: 5}}
		succeeded, failed, err := NewMigrator(cfg, log).writeBatch(
			t.Context(), target, batch, "src", "items",
			MigrateOptions{DLQ: dlq, BackfillStatsManager: stats},
			NewRetryManagerFromConfig(cfg, log), 0, nil,
		)
		if err != nil {
			t.Fatalf("writeBatch() unexpected error: %v", err)
		}
		if sawUpdate.Load() {
			t.Fatalf("writeBatch() issued update/ReplaceOne instead of InsertOne fallback")
		}
		if got := insertCalls.Load(); got != 2 {
			t.Fatalf("insertCalls = %d, want 2 (1 bulk + 1 InsertOne fallback)", got)
		}
		if succeeded != 2 || failed != 0 {
			t.Fatalf("writeBatch() = (%d, %d), want (2, 0)", succeeded, failed)
		}
		if dlq.Count() != 0 {
			t.Fatalf("DLQ count = %d, want 0", dlq.Count())
		}
		wantCounters := telemetry.BackfillCounters{
			DocsRead:          2,
			DocsApplied:       2,
			BatchesFlushed:    1,
			SequentialRetries: 1,
		}
		gotCounters := stats.TelemetryCounters()
		if diff := cmp.Diff(wantCounters, gotCounters); diff != "" {
			t.Errorf("TelemetryCounters() mismatch (-want +got):\n%s", diff)
		}
		if inFlight := inFlightBackfillDocs(gotCounters); inFlight != 0 {
			t.Errorf("inFlightBackfillDocs() = %d, want 0", inFlight)
		}
	})

	t.Run("fallback_duplicate_key_skips_without_overwrite_or_dlq", func(t *testing.T) {
		log := newDiscardLogger()
		dlqPath := filepath.Join(t.TempDir(), "dlq-global.jsonl")
		dlq := mustNewDLQWriter(t, dlqPath, log)
		stats := NewBackfillStatsManager(log, time.Hour, nil)
		batch := makeBatch("doc-0", "doc-1")
		for range batch {
			stats.RecordRead(0, 0)
		}
		stats.RecordWorkerReceived(int64(len(batch)))

		var insertCalls atomic.Int32
		var sawUpdate atomic.Bool
		target := newRespondingTarget(t, func(cmdName string, _ bson.Raw) bson.D {
			switch cmdName {
			case "insert":
				if insertCalls.Add(1) == 1 {
					return rejectedWriteReply(1, 1, "transient batch validation error")
				}
				return writeErrorsReply(0, dupKeyWriteError(0))
			case "update":
				sawUpdate.Store(true)
				return bson.D{{Key: "ok", Value: 1}}
			default:
				return bson.D{{Key: "ok", Value: 1}}
			}
		})

		cfg := &config.Config{RetryConfig: config.RetryConfig{MaxRetries: 1, BaseDelayMs: 1, MaxDelayMs: 5}}
		succeeded, failed, err := NewMigrator(cfg, log).writeBatch(
			t.Context(), target, batch, "src", "items",
			MigrateOptions{DLQ: dlq, BackfillStatsManager: stats},
			NewRetryManagerFromConfig(cfg, log), 0, nil,
		)
		if err != nil {
			t.Fatalf("writeBatch() unexpected error: %v", err)
		}
		if sawUpdate.Load() {
			t.Fatalf("writeBatch() issued update/ReplaceOne instead of InsertOne fallback")
		}
		if got := insertCalls.Load(); got != 2 {
			t.Fatalf("insertCalls = %d, want 2 (1 bulk + 1 InsertOne fallback)", got)
		}
		if succeeded != 1 || failed != 0 {
			t.Fatalf("writeBatch() = (%d, %d), want (1, 0)", succeeded, failed)
		}
		if dlq.Count() != 0 {
			t.Fatalf("DLQ count = %d, want 0", dlq.Count())
		}
		wantCounters := telemetry.BackfillCounters{
			DocsRead:          2,
			DocsApplied:       1,
			DuplicatesSkipped: 1,
			BatchesFlushed:    1,
			SequentialRetries: 1,
		}
		gotCounters := stats.TelemetryCounters()
		if diff := cmp.Diff(wantCounters, gotCounters); diff != "" {
			t.Errorf("TelemetryCounters() mismatch (-want +got):\n%s", diff)
		}
		if inFlight := inFlightBackfillDocs(gotCounters); inFlight != 0 {
			t.Errorf("inFlightBackfillDocs() = %d, want 0", inFlight)
		}
	})
}
