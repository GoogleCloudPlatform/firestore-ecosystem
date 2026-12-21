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
	"context"
	"errors"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/db"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

type mockTargetCollection struct {
	replaceCount      int
	deleteCount       int
	failReplace       bool
	lastReplaceFilter interface{}
	lastReplacement   interface{}
	lastDeleteFilter  interface{}
	onReplace         func(ctx context.Context, filter, replacement interface{}) error
}

func (m *mockTargetCollection) ReplaceOne(ctx context.Context, filter interface{}, replacement interface{}, opts ...*options.ReplaceOptions) (*mongo.UpdateResult, error) {
	m.replaceCount++
	m.lastReplaceFilter = filter
	m.lastReplacement = replacement
	if m.onReplace != nil {
		if err := m.onReplace(ctx, filter, replacement); err != nil {
			return nil, err
		}
	}
	if m.failReplace {
		return nil, errors.New("mock write error")
	}
	return nil, nil
}

func (m *mockTargetCollection) DeleteOne(ctx context.Context, filter interface{}, opts ...*options.DeleteOptions) (*mongo.DeleteResult, error) {
	m.deleteCount++
	m.lastDeleteFilter = filter
	return nil, nil
}

func TestReprocessDLQLoopSuccess(t *testing.T) {
	log := logger.New()
	m := NewMigrator(&config.Config{}, log)
	tmpDir := t.TempDir()

	// 1. Create a mock DLQ file containing two records of same phase (initial)
	tempFilePath := filepath.Join(tmpDir, "temp_dlq.jsonl")
	newDlqFilePath := filepath.Join(tmpDir, "new_dlq.jsonl")

	records := []string{
		`{"sourceDB":"source_db","sourceCollection":"coll1","documentID":"id1","error":"err","phase":"initial","opType":"insert","timestamp":"2026-06-10T00:00:00Z","document":{"_id":"id1","name":"val1"}}`,
		`{"sourceDB":"source_db","sourceCollection":"coll1","documentID":"id2","error":"err","phase":"initial","opType":"delete","timestamp":"2026-06-10T00:00:01Z"}`,
	}
	mustWriteFile(t, tempFilePath, []byte(strings.Join(records, "\n")+"\n"))
	newDLQ := mustNewDLQWriter(t, newDlqFilePath, log)

	mockColl := &mockTargetCollection{}
	getCollection := func(collName string) TargetCollection {
		return mockColl
	}

	// Act
	_, _, err := m.reprocessDLQLoop(context.Background(), tempFilePath, newDLQ, config.DatabasePair{}, getCollection)
	if err != nil {
		t.Fatalf("expected reprocessDLQLoop to succeed, got: %v", err)
	}

	// Assert: ReplaceOne and DeleteOne were called correctly
	if mockColl.replaceCount != 1 {
		t.Errorf("expected 1 ReplaceOne call, got %d", mockColl.replaceCount)
	}
	if mockColl.deleteCount != 1 {
		t.Errorf("expected 1 DeleteOne call, got %d", mockColl.deleteCount)
	}

	// Verify new DLQ is empty (succeeded count is 2, active file count is 0)
	if newDLQ.Count() != 0 {
		t.Errorf("expected new DLQ count to be 0, got %d", newDLQ.Count())
	}
}

func TestReprocessDLQLoopPhaseMismatch(t *testing.T) {
	log := logger.New()
	m := NewMigrator(&config.Config{}, log)
	tmpDir := t.TempDir()

	tempFilePath := filepath.Join(tmpDir, "temp_dlq.jsonl")
	newDlqFilePath := filepath.Join(tmpDir, "new_dlq.jsonl")

	// Create DLQ with mixed phases: first is "initial", second is "incremental"
	records := []string{
		`{"sourceDB":"source_db","sourceCollection":"coll1","documentID":"id1","error":"err","phase":"initial","opType":"insert","timestamp":"2026-06-10T00:00:00Z","document":{"_id":"id1"}}`,
		`{"sourceDB":"source_db","sourceCollection":"coll1","documentID":"id2","error":"err","phase":"incremental","opType":"insert","timestamp":"2026-06-10T00:00:01Z","document":{"_id":"id2"}}`,
	}
	mustWriteFile(t, tempFilePath, []byte(strings.Join(records, "\n")+"\n"))
	newDLQ := mustNewDLQWriter(t, newDlqFilePath, log)

	mockColl := &mockTargetCollection{}
	getCollection := func(collName string) TargetCollection {
		return mockColl
	}

	// Act
	_, _, err := m.reprocessDLQLoop(context.Background(), tempFilePath, newDLQ, config.DatabasePair{}, getCollection)

	// Assert: should fail due to safety violation
	if err == nil {
		t.Fatal("expected error due to mixed phases, got nil")
	}
	if !strings.Contains(err.Error(), "Safety violation: encountered mixed phases in DLQ file") {
		t.Errorf("unexpected error: %v", err)
	}

	// Assert: phase mismatch prevents executing any DB writes
	if mockColl.replaceCount != 0 || mockColl.deleteCount != 0 {
		t.Errorf("expected 0 write/delete calls, got replace=%d, delete=%d", mockColl.replaceCount, mockColl.deleteCount)
	}
}

func TestReprocessDLQLoopAllowsResolvedEarlierPhaseTombstones(t *testing.T) {
	t.Run("resolved_initial_failure_plus_active_incremental", func(t *testing.T) {
		log := newDiscardLogger()
		m := NewMigrator(&config.Config{}, log)
		tmpDir := t.TempDir()

		tempFilePath := filepath.Join(tmpDir, "temp_dlq.jsonl")
		newDLQPath := filepath.Join(tmpDir, "new_dlq.jsonl")
		mustWriteDLQRecords(t, tempFilePath, false,
			DLQRecord{SourceDB: "src", SourceCollection: "orders", DocumentID: "ord-1", Error: "err", Phase: "initial", OpType: "insert", Document: bson.D{{Key: "_id", Value: "ord-1"}}},
			DLQRecord{SourceDB: "src", SourceCollection: "orders", ResolvedID: "ord-1", Phase: "initial"},
			DLQRecord{SourceDB: "src", SourceCollection: "orders", DocumentID: "ord-2", Error: "err", Phase: "incremental", OpType: "insert", Document: bson.D{{Key: "_id", Value: "ord-2"}, {Key: "status", Value: "paid"}}},
		)
		newDLQ := mustNewDLQWriter(t, newDLQPath, log)

		mockColl := &mockTargetCollection{}
		phase, failedCount, err := m.reprocessDLQLoop(
			t.Context(), tempFilePath, newDLQ, config.DatabasePair{},
			func(string) TargetCollection { return mockColl },
		)
		if err != nil {
			t.Fatalf("reprocessDLQLoop() unexpected error = %v", err)
		}
		if phase != "incremental" || failedCount != 0 {
			t.Fatalf("reprocessDLQLoop() = (phase=%q, failed=%d), want (\"incremental\", 0)", phase, failedCount)
		}
		if newDLQ.Count() != 0 {
			t.Errorf("newDLQ.Count() = %d, want 0", newDLQ.Count())
		}
		if mockColl.replaceCount != 1 || mockColl.deleteCount != 0 {
			t.Errorf("calls = (replace=%d, delete=%d), want (1, 0)", mockColl.replaceCount, mockColl.deleteCount)
		}
		if gotID := extractDocID(mockColl.lastReplacement); gotID != "ord-2" {
			t.Errorf("replayed _id = %#v, want \"ord-2\"", gotID)
		}
	})

	t.Run("all_initial_records_resolved_returns_initial_phase", func(t *testing.T) {
		log := newDiscardLogger()
		m := NewMigrator(&config.Config{}, log)
		tmpDir := t.TempDir()

		tempFilePath := filepath.Join(tmpDir, "temp_dlq.jsonl")
		newDLQPath := filepath.Join(tmpDir, "new_dlq.jsonl")
		mustWriteDLQRecords(t, tempFilePath, false,
			DLQRecord{SourceDB: "src", SourceCollection: "orders", DocumentID: "ord-1", Error: "err", Phase: "initial", OpType: "insert", Document: bson.D{{Key: "_id", Value: "ord-1"}}},
			DLQRecord{SourceDB: "src", SourceCollection: "orders", ResolvedID: "ord-1", Phase: "initial"},
		)
		newDLQ := mustNewDLQWriter(t, newDLQPath, log)

		mockColl := &mockTargetCollection{}
		phase, failedCount, err := m.reprocessDLQLoop(
			t.Context(), tempFilePath, newDLQ, config.DatabasePair{},
			func(string) TargetCollection { return mockColl },
		)
		if err != nil {
			t.Fatalf("reprocessDLQLoop() unexpected error = %v", err)
		}
		if phase != "initial" || failedCount != 0 {
			t.Fatalf("reprocessDLQLoop() = (phase=%q, failed=%d), want (\"initial\", 0)", phase, failedCount)
		}
		if newDLQ.Count() != 0 {
			t.Errorf("newDLQ.Count() = %d, want 0", newDLQ.Count())
		}
		if mockColl.replaceCount != 0 || mockColl.deleteCount != 0 {
			t.Errorf("calls = (replace=%d, delete=%d), want (0, 0)", mockColl.replaceCount, mockColl.deleteCount)
		}
	})

	t.Run("all_incremental_records_resolved_returns_incremental_phase", func(t *testing.T) {
		log := newDiscardLogger()
		m := NewMigrator(&config.Config{}, log)
		tmpDir := t.TempDir()

		tempFilePath := filepath.Join(tmpDir, "temp_dlq.jsonl")
		newDLQPath := filepath.Join(tmpDir, "new_dlq.jsonl")
		mustWriteDLQRecords(t, tempFilePath, false,
			DLQRecord{SourceDB: "src", SourceCollection: "orders", DocumentID: "ord-1", Error: "err", Phase: "incremental", OpType: "insert", Document: bson.D{{Key: "_id", Value: "ord-1"}}},
			DLQRecord{SourceDB: "src", SourceCollection: "orders", ResolvedID: "ord-1", Phase: "incremental"},
		)
		newDLQ := mustNewDLQWriter(t, newDLQPath, log)

		mockColl := &mockTargetCollection{}
		phase, failedCount, err := m.reprocessDLQLoop(
			t.Context(), tempFilePath, newDLQ, config.DatabasePair{},
			func(string) TargetCollection { return mockColl },
		)
		if err != nil {
			t.Fatalf("reprocessDLQLoop() unexpected error = %v", err)
		}
		if phase != "incremental" || failedCount != 0 {
			t.Fatalf("reprocessDLQLoop() = (phase=%q, failed=%d), want (\"incremental\", 0)", phase, failedCount)
		}
		if newDLQ.Count() != 0 {
			t.Errorf("newDLQ.Count() = %d, want 0", newDLQ.Count())
		}
		if mockColl.replaceCount != 0 || mockColl.deleteCount != 0 {
			t.Errorf("calls = (replace=%d, delete=%d), want (0, 0)", mockColl.replaceCount, mockColl.deleteCount)
		}
	})

	t.Run("all_mixed_phase_records_resolved_returns_empty_phase", func(t *testing.T) {
		log := newDiscardLogger()
		m := NewMigrator(&config.Config{}, log)
		tmpDir := t.TempDir()

		tempFilePath := filepath.Join(tmpDir, "temp_dlq.jsonl")
		newDLQPath := filepath.Join(tmpDir, "new_dlq.jsonl")
		mustWriteDLQRecords(t, tempFilePath, false,
			DLQRecord{SourceDB: "src", SourceCollection: "orders", DocumentID: "ord-1", Error: "err", Phase: "initial", OpType: "insert", Document: bson.D{{Key: "_id", Value: "ord-1"}}},
			DLQRecord{SourceDB: "src", SourceCollection: "orders", ResolvedID: "ord-1", Phase: "initial"},
			DLQRecord{SourceDB: "src", SourceCollection: "orders", DocumentID: "ord-2", Error: "err", Phase: "incremental", OpType: "insert", Document: bson.D{{Key: "_id", Value: "ord-2"}}},
			DLQRecord{SourceDB: "src", SourceCollection: "orders", ResolvedID: "ord-2", Phase: "incremental"},
		)
		newDLQ := mustNewDLQWriter(t, newDLQPath, log)

		mockColl := &mockTargetCollection{}
		phase, failedCount, err := m.reprocessDLQLoop(
			t.Context(), tempFilePath, newDLQ, config.DatabasePair{},
			func(string) TargetCollection { return mockColl },
		)
		if err != nil {
			t.Fatalf("reprocessDLQLoop() unexpected error = %v", err)
		}
		if phase != "" || failedCount != 0 {
			t.Fatalf("reprocessDLQLoop() = (phase=%q, failed=%d), want (\"\", 0)", phase, failedCount)
		}
		if newDLQ.Count() != 0 {
			t.Errorf("newDLQ.Count() = %d, want 0", newDLQ.Count())
		}
		if mockColl.replaceCount != 0 || mockColl.deleteCount != 0 {
			t.Errorf("calls = (replace=%d, delete=%d), want (0, 0)", mockColl.replaceCount, mockColl.deleteCount)
		}
	})

	t.Run("tombstone_only_returns_empty_phase", func(t *testing.T) {
		log := newDiscardLogger()
		m := NewMigrator(&config.Config{}, log)
		tmpDir := t.TempDir()

		tempFilePath := filepath.Join(tmpDir, "temp_dlq.jsonl")
		newDLQPath := filepath.Join(tmpDir, "new_dlq.jsonl")
		mustWriteDLQRecords(t, tempFilePath, false,
			DLQRecord{SourceDB: "src", SourceCollection: "orders", ResolvedID: "ord-1", Phase: "initial"},
		)
		newDLQ := mustNewDLQWriter(t, newDLQPath, log)

		mockColl := &mockTargetCollection{}
		phase, failedCount, err := m.reprocessDLQLoop(
			t.Context(), tempFilePath, newDLQ, config.DatabasePair{},
			func(string) TargetCollection { return mockColl },
		)
		if err != nil {
			t.Fatalf("reprocessDLQLoop() unexpected error = %v", err)
		}
		if phase != "" || failedCount != 0 {
			t.Fatalf("reprocessDLQLoop() = (phase=%q, failed=%d), want (\"\", 0)", phase, failedCount)
		}
		if mockColl.replaceCount != 0 || mockColl.deleteCount != 0 {
			t.Errorf("calls = (replace=%d, delete=%d), want (0, 0)", mockColl.replaceCount, mockColl.deleteCount)
		}
	})

	t.Run("same_id_resolved_then_refailed_across_phases", func(t *testing.T) {
		log := newDiscardLogger()
		m := NewMigrator(&config.Config{}, log)
		tmpDir := t.TempDir()

		tempFilePath := filepath.Join(tmpDir, "temp_dlq.jsonl")
		newDLQPath := filepath.Join(tmpDir, "new_dlq.jsonl")
		mustWriteDLQRecords(t, tempFilePath, false,
			DLQRecord{SourceDB: "src", SourceCollection: "orders", DocumentID: "ord-1", Error: "err", Phase: "initial", OpType: "insert", Document: bson.D{{Key: "_id", Value: "ord-1"}, {Key: "v", Value: 1}}},
			DLQRecord{SourceDB: "src", SourceCollection: "orders", ResolvedID: "ord-1", Phase: "initial"},
			DLQRecord{SourceDB: "src", SourceCollection: "orders", DocumentID: "ord-1", Error: "err", Phase: "incremental", OpType: "update", Document: bson.D{{Key: "_id", Value: "ord-1"}, {Key: "v", Value: 2}}},
		)
		newDLQ := mustNewDLQWriter(t, newDLQPath, log)

		mockColl := &mockTargetCollection{}
		phase, failedCount, err := m.reprocessDLQLoop(
			t.Context(), tempFilePath, newDLQ, config.DatabasePair{},
			func(string) TargetCollection { return mockColl },
		)
		if err != nil {
			t.Fatalf("reprocessDLQLoop() unexpected error = %v", err)
		}
		if phase != "incremental" || failedCount != 0 {
			t.Fatalf("reprocessDLQLoop() = (phase=%q, failed=%d), want (\"incremental\", 0)", phase, failedCount)
		}
		if mockColl.replaceCount != 1 || mockColl.deleteCount != 0 {
			t.Errorf("calls = (replace=%d, delete=%d), want (1, 0)", mockColl.replaceCount, mockColl.deleteCount)
		}
		if gotID := extractDocID(mockColl.lastReplacement); gotID != "ord-1" {
			t.Errorf("replayed _id = %#v, want \"ord-1\"", gotID)
		}
	})

	t.Run("orphan_tombstone_with_active_single_phase_failure", func(t *testing.T) {
		log := newDiscardLogger()
		m := NewMigrator(&config.Config{}, log)
		tmpDir := t.TempDir()

		tempFilePath := filepath.Join(tmpDir, "temp_dlq.jsonl")
		newDLQPath := filepath.Join(tmpDir, "new_dlq.jsonl")
		mustWriteDLQRecords(t, tempFilePath, false,
			DLQRecord{SourceDB: "src", SourceCollection: "orders", ResolvedID: "ord-orphan", Phase: "initial"},
			DLQRecord{SourceDB: "src", SourceCollection: "orders", DocumentID: "ord-2", Error: "err", Phase: "incremental", OpType: "insert", Document: bson.D{{Key: "_id", Value: "ord-2"}}},
		)
		newDLQ := mustNewDLQWriter(t, newDLQPath, log)

		mockColl := &mockTargetCollection{}
		phase, failedCount, err := m.reprocessDLQLoop(
			t.Context(), tempFilePath, newDLQ, config.DatabasePair{},
			func(string) TargetCollection { return mockColl },
		)
		if err != nil {
			t.Fatalf("reprocessDLQLoop() unexpected error = %v", err)
		}
		if phase != "incremental" || failedCount != 0 {
			t.Fatalf("reprocessDLQLoop() = (phase=%q, failed=%d), want (\"incremental\", 0)", phase, failedCount)
		}
		if mockColl.replaceCount != 1 || mockColl.deleteCount != 0 {
			t.Errorf("calls = (replace=%d, delete=%d), want (1, 0)", mockColl.replaceCount, mockColl.deleteCount)
		}
		if gotID := extractDocID(mockColl.lastReplacement); gotID != "ord-2" {
			t.Errorf("replayed _id = %#v, want \"ord-2\"", gotID)
		}
	})
}

func TestReprocessDLQLoopRejectsUnresolvedMixedPhases(t *testing.T) {
	t.Run("same_id_incremental_then_initial_without_tombstone", func(t *testing.T) {
		log := newDiscardLogger()
		m := NewMigrator(&config.Config{}, log)
		tmpDir := t.TempDir()

		tempFilePath := filepath.Join(tmpDir, "temp_dlq.jsonl")
		newDLQPath := filepath.Join(tmpDir, "new_dlq.jsonl")
		mustWriteDLQRecords(t, tempFilePath, false,
			DLQRecord{SourceDB: "src", SourceCollection: "orders", DocumentID: "ord-1", Error: "err", Phase: "incremental", OpType: "delete"},
			DLQRecord{SourceDB: "src", SourceCollection: "orders", DocumentID: "ord-1", Error: "err", Phase: "initial", OpType: "insert", Document: bson.D{{Key: "_id", Value: "ord-1"}}},
		)
		newDLQ := mustNewDLQWriter(t, newDLQPath, log)

		mockColl := &mockTargetCollection{}
		_, _, err := m.reprocessDLQLoop(
			t.Context(), tempFilePath, newDLQ, config.DatabasePair{},
			func(string) TargetCollection { return mockColl },
		)
		if err == nil {
			t.Fatal("reprocessDLQLoop() error = nil, want mixed-phase safety error")
		}
		if !strings.Contains(err.Error(), "Safety violation: encountered mixed phases in DLQ file") {
			t.Errorf("reprocessDLQLoop() error = %v, want mixed-phase safety violation", err)
		}
		if mockColl.replaceCount != 0 || mockColl.deleteCount != 0 {
			t.Errorf("calls = (replace=%d, delete=%d), want (0, 0)", mockColl.replaceCount, mockColl.deleteCount)
		}
	})

	t.Run("same_id_initial_then_incremental_without_tombstone", func(t *testing.T) {
		log := newDiscardLogger()
		m := NewMigrator(&config.Config{}, log)
		tmpDir := t.TempDir()

		tempFilePath := filepath.Join(tmpDir, "temp_dlq.jsonl")
		newDLQPath := filepath.Join(tmpDir, "new_dlq.jsonl")
		mustWriteDLQRecords(t, tempFilePath, false,
			DLQRecord{SourceDB: "src", SourceCollection: "orders", DocumentID: "ord-1", Error: "err", Phase: "initial", OpType: "insert", Document: bson.D{{Key: "_id", Value: "ord-1"}}},
			DLQRecord{SourceDB: "src", SourceCollection: "orders", DocumentID: "ord-1", Error: "err", Phase: "incremental", OpType: "delete"},
		)
		newDLQ := mustNewDLQWriter(t, newDLQPath, log)

		mockColl := &mockTargetCollection{}
		_, _, err := m.reprocessDLQLoop(
			t.Context(), tempFilePath, newDLQ, config.DatabasePair{},
			func(string) TargetCollection { return mockColl },
		)
		if err == nil {
			t.Fatal("reprocessDLQLoop() error = nil, want mixed-phase safety error")
		}
		if !strings.Contains(err.Error(), "Safety violation: encountered mixed phases in DLQ file") {
			t.Errorf("reprocessDLQLoop() error = %v, want mixed-phase safety violation", err)
		}
		if mockColl.replaceCount != 0 || mockColl.deleteCount != 0 {
			t.Errorf("calls = (replace=%d, delete=%d), want (0, 0)", mockColl.replaceCount, mockColl.deleteCount)
		}
	})

	t.Run("partial_earlier_phase_resolution_leaves_mixed_active_phases", func(t *testing.T) {
		log := newDiscardLogger()
		m := NewMigrator(&config.Config{}, log)
		tmpDir := t.TempDir()

		tempFilePath := filepath.Join(tmpDir, "temp_dlq.jsonl")
		newDLQPath := filepath.Join(tmpDir, "new_dlq.jsonl")
		mustWriteDLQRecords(t, tempFilePath, false,
			DLQRecord{SourceDB: "src", SourceCollection: "orders", DocumentID: "ord-1", Error: "err", Phase: "initial", OpType: "insert", Document: bson.D{{Key: "_id", Value: "ord-1"}}},
			DLQRecord{SourceDB: "src", SourceCollection: "orders", ResolvedID: "ord-1", Phase: "initial"},
			DLQRecord{SourceDB: "src", SourceCollection: "orders", DocumentID: "ord-2", Error: "err", Phase: "initial", OpType: "insert", Document: bson.D{{Key: "_id", Value: "ord-2"}}},
			DLQRecord{SourceDB: "src", SourceCollection: "orders", DocumentID: "ord-3", Error: "err", Phase: "incremental", OpType: "insert", Document: bson.D{{Key: "_id", Value: "ord-3"}}},
		)
		newDLQ := mustNewDLQWriter(t, newDLQPath, log)

		mockColl := &mockTargetCollection{}
		_, _, err := m.reprocessDLQLoop(
			t.Context(), tempFilePath, newDLQ, config.DatabasePair{},
			func(string) TargetCollection { return mockColl },
		)
		if err == nil {
			t.Fatal("reprocessDLQLoop() error = nil, want mixed-phase safety error")
		}
		if !strings.Contains(err.Error(), "Safety violation: encountered mixed phases in DLQ file") {
			t.Errorf("reprocessDLQLoop() error = %v, want mixed-phase safety violation", err)
		}
		if mockColl.replaceCount != 0 || mockColl.deleteCount != 0 {
			t.Errorf("calls = (replace=%d, delete=%d), want (0, 0)", mockColl.replaceCount, mockColl.deleteCount)
		}
	})
}

func TestReprocessDLQAllResolvedInitialTransitionsStateToCompleted(t *testing.T) {
	t.Chdir(t.TempDir())

	statePath := filepath.Join(DefaultStateDir, "initialMigrationState-global.json")
	dlqPath := filepath.Join(DefaultStateDir, "dlq-global.jsonl")

	cfg := newBaseTestConfig(1)
	if err := SaveInitialMigrationState(statePath, StatusCompletedWithFailures, 1); err != nil {
		t.Fatalf("SaveInitialMigrationState() error = %v", err)
	}
	mustWriteDLQRecords(t, dlqPath, true,
		DLQRecord{SourceDB: "src0", SourceCollection: "orders", DocumentID: "ord-1", Error: "err", Phase: "initial", OpType: "insert", Document: bson.D{{Key: "_id", Value: "ord-1"}}},
		DLQRecord{SourceDB: "src0", SourceCollection: "orders", ResolvedID: "ord-1", Phase: "initial"},
	)

	dstDB := newMonitoredMockDB(t, "dst0", func(_ context.Context, _ string, _ bson.Raw, _ int) bson.D {
		return bson.D{{Key: "ok", Value: 1}}
	}, nil)

	m := NewMigrator(cfg, newDiscardLogger())
	m.connectTargetDBFn = func(config.DatabasePair) (*db.MongoDB, error) {
		return dstDB, nil
	}

	if err := m.reprocessDLQ(t.Context(), cfg.DatabasePairs[0], 0); err != nil {
		t.Fatalf("reprocessDLQ() unexpected error = %v", err)
	}

	state, err := LoadInitialMigrationState(statePath)
	if err != nil {
		t.Fatalf("LoadInitialMigrationState() error = %v", err)
	}
	if state == nil || state.Status != StatusCompleted || state.FailedCount != 0 {
		t.Fatalf("initialMigrationState = %+v, want status=%q failedCount=0", state, StatusCompleted)
	}

	var remaining int
	if err := ReadDLQRecordsStreaming(dlqPath, false, newDiscardLogger(), func(_ string, _ DLQRecord) error {
		remaining++
		return nil
	}); err != nil {
		t.Fatalf("ReadDLQRecordsStreaming(%q) error = %v", dlqPath, err)
	}
	if remaining != 0 {
		t.Errorf("remaining DLQ records = %d, want 0", remaining)
	}
	if _, err := os.Stat(dlqPath + ".retry-temp"); !os.IsNotExist(err) {
		t.Errorf("temp DLQ file stat err = %v, want IsNotExist", err)
	}
}

func TestMigratorStartRetryDLQ(t *testing.T) {
	t.Run("missing state dir is no-op without creating DefaultStateDir", func(t *testing.T) {
		t.Chdir(t.TempDir())
		cfg := newBaseTestConfig(1)
		m := NewMigrator(cfg, newDiscardLogger())

		if err := m.Start(t.Context(), config.ModeRetryDLQ); err != nil {
			t.Fatalf("Migrator.Start(%q) error = %v, want nil", config.ModeRetryDLQ, err)
		}
		if _, err := os.Stat(DefaultStateDir); !os.IsNotExist(err) {
			t.Errorf("expected %q not to be created when DLQ is absent, stat err = %v", DefaultStateDir, err)
		}
	})

	t.Run("resolved initial DLQ completes state inside DefaultStateDir", func(t *testing.T) {
		t.Chdir(t.TempDir())
		statePath := filepath.Join(DefaultStateDir, "initialMigrationState-global.json")
		dlqPath := filepath.Join(DefaultStateDir, "dlq-global.jsonl")

		cfg := newBaseTestConfig(1)
		if err := SaveInitialMigrationState(statePath, StatusCompletedWithFailures, 1); err != nil {
			t.Fatalf("SaveInitialMigrationState() error = %v", err)
		}
		mustWriteDLQRecords(t, dlqPath, true,
			DLQRecord{SourceDB: "src0", SourceCollection: "orders", DocumentID: "ord-1", Error: "err", Phase: "initial", OpType: "insert", Document: bson.D{{Key: "_id", Value: "ord-1"}}},
			DLQRecord{SourceDB: "src0", SourceCollection: "orders", ResolvedID: "ord-1", Phase: "initial"},
		)

		dstDB := newMonitoredMockDB(t, "dst0", func(_ context.Context, _ string, _ bson.Raw, _ int) bson.D {
			return bson.D{{Key: "ok", Value: 1}}
		}, nil)

		m := NewMigrator(cfg, newDiscardLogger())
		m.connectTargetDBFn = func(config.DatabasePair) (*db.MongoDB, error) {
			return dstDB, nil
		}

		if err := m.Start(t.Context(), config.ModeRetryDLQ); err != nil {
			t.Fatalf("Migrator.Start(%q) error = %v", config.ModeRetryDLQ, err)
		}
		state, err := LoadInitialMigrationState(statePath)
		if err != nil {
			t.Fatalf("LoadInitialMigrationState() error = %v", err)
		}
		if state == nil || state.Status != StatusCompleted || state.FailedCount != 0 {
			t.Fatalf("initialMigrationState = %+v, want status=%q failedCount=0", state, StatusCompleted)
		}
		if _, err := os.Stat("dlq-global.jsonl"); !os.IsNotExist(err) {
			t.Errorf("expected zero root dlq-global.jsonl, stat err = %v", err)
		}
		if _, err := os.Stat("initialMigrationState-global.json"); !os.IsNotExist(err) {
			t.Errorf("expected zero root initialMigrationState-global.json, stat err = %v", err)
		}
	})
}

func TestReprocessDLQLoopRecoveryOnCancellation(t *testing.T) {
	log := logger.New()
	m := NewMigrator(&config.Config{}, log)
	tmpDir := t.TempDir()

	tempFilePath := filepath.Join(tmpDir, "temp_dlq.jsonl")
	newDlqFilePath := filepath.Join(tmpDir, "new_dlq.jsonl")

	// Create DLQ with three records
	records := []string{
		`{"sourceDB":"source_db","sourceCollection":"coll1","documentID":"id1","error":"err","phase":"initial","opType":"insert","timestamp":"2026-06-10T00:00:00Z","document":{"_id":"id1"}}`,
		`{"sourceDB":"source_db","sourceCollection":"coll1","documentID":"id2","error":"err","phase":"initial","opType":"insert","timestamp":"2026-06-10T00:00:01Z","document":{"_id":"id2"}}`,
		`{"sourceDB":"source_db","sourceCollection":"coll1","documentID":"id3","error":"err","phase":"initial","opType":"insert","timestamp":"2026-06-10T00:00:02Z","document":{"_id":"id3"}}`,
	}
	mustWriteFile(t, tempFilePath, []byte(strings.Join(records, "\n")+"\n"))
	newDLQ := mustNewDLQWriter(t, newDlqFilePath, log)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	mockColl := &mockTargetCollection{}
	getCollection := func(collName string) TargetCollection {
		if mockColl.replaceCount == 1 {
			// Cancel context midway to trigger loop cancellation on next iteration
			cancel()
		}
		return mockColl
	}

	// Act
	_, _, err := m.reprocessDLQLoop(ctx, tempFilePath, newDLQ, config.DatabasePair{}, getCollection)
	if err == nil {
		t.Fatal("expected error due to context cancellation, got nil")
	}
	if err != context.Canceled {
		t.Errorf("expected context.Canceled error, got: %v", err)
	}

	// Verify that at least one write was aborted and didn't execute
	if mockColl.replaceCount >= 3 {
		t.Errorf("expected less than 3 processed records due to cancellation, got %d", mockColl.replaceCount)
	}
}

func TestReprocessDLQFileDoesNotExist(t *testing.T) {
	t.Chdir(t.TempDir())
	log := logger.New()
	cfg := &config.Config{
		DatabasePairs: []config.DatabasePair{
			{
				Source: config.SourceConfig{Database: "source_db"},
				Target: config.TargetConfig{Database: "target_db"},
			},
		},
	}
	m := NewMigrator(cfg, log)
	ctx := context.Background()

	err := m.reprocessDLQ(ctx, cfg.DatabasePairs[0], 0)
	if err != nil {
		t.Errorf("expected no error when DLQ file does not exist, got: %v", err)
	}
	if _, statErr := os.Stat(DefaultStateDir); !os.IsNotExist(statErr) {
		t.Errorf("expected %q not to be created when DLQ does not exist, stat err = %v", DefaultStateDir, statErr)
	}
}

func TestReprocessDLQConnectionFailure(t *testing.T) {
	t.Chdir(t.TempDir())
	log := logger.New()

	dlqPath := filepath.Join(DefaultStateDir, "dlq-global.jsonl")
	if err := os.MkdirAll(filepath.Dir(dlqPath), 0o700); err != nil {
		t.Fatalf("os.MkdirAll(%q) error = %v", filepath.Dir(dlqPath), err)
	}
	if err := os.WriteFile(dlqPath, []byte(""), 0644); err != nil {
		t.Fatalf("failed to create dummy DLQ file: %v", err)
	}

	cfg := &config.Config{
		DatabasePairs: []config.DatabasePair{
			{
				Source: config.SourceConfig{ConnectionString: "mongodb://invalid-host-name-xyz:27017/?serverSelectionTimeoutMS=2000", Database: "source_db"},
				Target: config.TargetConfig{ConnectionString: "mongodb://invalid-host-name-xyz:27017/?serverSelectionTimeoutMS=2000", Database: "target_db"},
			},
		},
	}
	m := NewMigrator(cfg, log)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	err := m.reprocessDLQ(ctx, cfg.DatabasePairs[0], 0)
	if err == nil {
		t.Fatal("expected error due to invalid connection string, got nil")
	}
	if !strings.Contains(err.Error(), "failed to connect to target MongoDB") && !strings.Contains(err.Error(), "no such host") {
		t.Errorf("unexpected error message: %v", err)
	}
}

func TestReprocessDLQLoopUnmarshalError(t *testing.T) {
	log := logger.New()
	m := NewMigrator(&config.Config{}, log)
	tmpDir := t.TempDir()

	tempFilePath := filepath.Join(tmpDir, "temp_dlq.jsonl")
	newDlqFilePath := filepath.Join(tmpDir, "new_dlq.jsonl")

	// Create DLQ with a corrupted second line
	records := []string{
		`{"sourceDB":"source_db","sourceCollection":"coll1","documentID":"id1","error":"err","phase":"initial","opType":"insert","timestamp":"2026-06-10T00:00:00Z","document":{"_id":"id1"}}`,
		`{corrupted_invalid_json}`,
		`{"sourceDB":"source_db","sourceCollection":"coll1","documentID":"id3","error":"err","phase":"initial","opType":"insert","timestamp":"2026-06-10T00:00:02Z","document":{"_id":"id3"}}`,
	}
	mustWriteFile(t, tempFilePath, []byte(strings.Join(records, "\n")+"\n"))
	newDLQ := mustNewDLQWriter(t, newDlqFilePath, log)

	mockColl := &mockTargetCollection{}
	getCollection := func(collName string) TargetCollection {
		return mockColl
	}

	// Act
	_, _, err := m.reprocessDLQLoop(context.Background(), tempFilePath, newDLQ, config.DatabasePair{}, getCollection)

	// Assert: should fail due to unmarshal error
	if err == nil {
		t.Fatal("expected error due to corrupted json line, got nil")
	}
	if !strings.Contains(err.Error(), "corrupted DLQ record") {
		t.Errorf("unexpected error: %v", err)
	}

	// Verify: unmarshal failure in Pass 1 prevents any target collection write execution
	if mockColl.replaceCount != 0 || mockColl.deleteCount != 0 {
		t.Errorf("expected 0 write/delete calls, got replace=%d, delete=%d", mockColl.replaceCount, mockColl.deleteCount)
	}
}

func TestReprocessDLQMergeRecovery(t *testing.T) {
	t.Chdir(t.TempDir())
	log := logger.New()

	dlqPath := filepath.Join(DefaultStateDir, "dlq-global.jsonl")
	tempPath := dlqPath + ".retry-temp"
	if err := os.MkdirAll(filepath.Dir(dlqPath), 0o700); err != nil {
		t.Fatalf("os.MkdirAll(%q) error = %v", filepath.Dir(dlqPath), err)
	}

	// Write record1 to active DLQ file
	record1 := `{"sourceDB":"source_db","sourceCollection":"coll1","documentID":"id1","error":"err","phase":"initial","opType":"insert"}`
	if err := os.WriteFile(dlqPath, []byte(record1+"\n"), 0644); err != nil {
		t.Fatalf("failed to create dummy DLQ file: %v", err)
	}

	// Write record2 to leftover temp file
	record2 := `{"sourceDB":"source_db","sourceCollection":"coll1","documentID":"id2","error":"err","phase":"initial","opType":"insert"}`
	if err := os.WriteFile(tempPath, []byte(record2+"\n"), 0644); err != nil {
		t.Fatalf("failed to create dummy temp file: %v", err)
	}

	cfg := &config.Config{
		DatabasePairs: []config.DatabasePair{
			{
				Source: config.SourceConfig{ConnectionString: "mongodb://invalid-host-name-xyz:27017/?serverSelectionTimeoutMS=100", Database: "source_db"},
				Target: config.TargetConfig{ConnectionString: "mongodb://invalid-host-name-xyz:27017/?serverSelectionTimeoutMS=100", Database: "target_db"},
			},
		},
	}
	m := NewMigrator(cfg, log)
	ctx := context.Background()

	// Run reprocessDLQ. It will merge files first, then fail to connect to DB.
	err := m.reprocessDLQ(ctx, cfg.DatabasePairs[0], 0)
	if err == nil {
		t.Fatal("expected error due to invalid connection string, got nil")
	}

	// Verify that the files were recovery-restored!
	// Since connection fails, the defer block in reprocessDLQ discards the active DLQ
	// and restores tempPath back to dlqPath (containing ONLY the pre-retry record2).
	data, readErr := os.ReadFile(dlqPath)
	if readErr != nil {
		t.Fatalf("failed to read DLQ file after recovery: %v", readErr)
	}

	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) != 1 {
		t.Fatalf("expected exactly 1 line in DLQ (restored retry-temp), got %d. Content:\n%s", len(lines), string(data))
	}
	if !strings.Contains(lines[0], `"documentID":"id2"`) {
		t.Errorf("expected restored DLQ line to contain id2, got: %s", lines[0])
	}

	// Verify that the temp file was cleaned up
	if _, err := os.Stat(tempPath); !os.IsNotExist(err) {
		t.Errorf("expected temp file to be deleted, but it still exists")
	}
}

func TestSerializeID(t *testing.T) {
	// 1. String ID
	sVal := "my-string-id"
	if res := SerializeID(sVal); res != "s:my-string-id" {
		t.Errorf("expected s:my-string-id, got %q", res)
	}

	// 2. ObjectID ID
	oid := primitive.NewObjectID()
	if res := SerializeID(oid); res != "o:"+oid.Hex() {
		t.Errorf("expected o:%s, got %q", oid.Hex(), res)
	}

	// 3. Complex BSON Document ID
	docID := bson.D{{Key: "a", Value: int32(1)}, {Key: "b", Value: "val"}}
	res1 := SerializeID(docID)
	res2 := SerializeID(docID)
	if res1 != res2 {
		t.Errorf("expected serialization of document ID to be deterministic, got first=%q, second=%q", res1, res2)
	}
	if !strings.Contains(res1, "a") || !strings.Contains(res1, "b") {
		t.Errorf("expected serialized document ID to contain keys, got %q", res1)
	}
}

func TestPopulateActiveFailedIDsWithTombstones(t *testing.T) {
	log := logger.New()
	tmpDir := t.TempDir()
	dlqPath := filepath.Join(tmpDir, "test_pre_scan.jsonl")

	// Chronological log of failures and resolution tombstones:
	// - id1: failed (initial)
	// - id2: failed (initial)
	// - id1: resolved
	// - id3: failed (initial)
	// - id2: resolved
	// - id2: failed again (initial)
	records := []string{
		`{"sourceDB":"db","sourceCollection":"coll","documentID":"id1","phase":"initial","opType":"insert"}`,
		`{"sourceDB":"db","sourceCollection":"coll","documentID":"id2","phase":"initial","opType":"insert"}`,
		`{"sourceDB":"db","sourceCollection":"coll","resolvedID":"id1","phase":"initial"}`,
		`{"sourceDB":"db","sourceCollection":"coll","documentID":"id3","phase":"initial","opType":"insert"}`,
		`{"sourceDB":"db","sourceCollection":"coll","resolvedID":"id2","phase":"initial"}`,
		`{"sourceDB":"db","sourceCollection":"coll","documentID":"id2","phase":"initial","opType":"update"}`,
	}
	mustWriteFile(t, dlqPath, []byte(strings.Join(records, "\n")+"\n"))

	activeMap, err := PopulateActiveFailedIDs(dlqPath, log)
	if err != nil {
		t.Fatalf("PopulateActiveFailedIDs failed: %v", err)
	}

	// Active map should contain only: id2 (phase: initial) and id3 (phase: initial)
	if len(activeMap) != 2 {
		t.Fatalf("expected exactly 2 active failed documents, got %d. Map: %v", len(activeMap), activeMap)
	}

	key2 := MakeDLQKey("db", "coll", "id2")
	if phase, exists := activeMap[key2]; !exists || phase != "initial" {
		t.Errorf("expected key %q to exist with phase 'initial', got exists=%t, phase=%q", key2, exists, phase)
	}

	key3 := MakeDLQKey("db", "coll", "id3")
	if phase, exists := activeMap[key3]; !exists || phase != "initial" {
		t.Errorf("expected key %q to exist with phase 'initial', got exists=%t, phase=%q", key3, exists, phase)
	}

	key1 := MakeDLQKey("db", "coll", "id1")
	if _, exists := activeMap[key1]; exists {
		t.Errorf("expected key %q to have been resolved and deleted, but it still exists", key1)
	}
}

func TestReprocessDLQDeDuplicationAndChronology(t *testing.T) {
	log := logger.New()
	m := NewMigrator(&config.Config{}, log)
	tmpDir := t.TempDir()

	tempFilePath := filepath.Join(tmpDir, "temp_dlq.jsonl")
	newDlqFilePath := filepath.Join(tmpDir, "new_dlq.jsonl")

	// Records for the same document ID:
	// - id1: failed insert (t=0)
	// - id1: resolved (t=1)
	// - id1: failed delete (t=2)
	records := []string{
		`{"sourceDB":"db","sourceCollection":"coll","documentID":"id1","phase":"initial","opType":"insert","document":{"_id":"id1","val":"v1"}}`,
		`{"sourceDB":"db","sourceCollection":"coll","resolvedID":"id1","phase":"initial"}`,
		`{"sourceDB":"db","sourceCollection":"coll","documentID":"id1","phase":"initial","opType":"delete"}`,
	}
	mustWriteFile(t, tempFilePath, []byte(strings.Join(records, "\n")+"\n"))
	newDLQ := mustNewDLQWriter(t, newDlqFilePath, log)

	mockColl := &mockTargetCollection{}
	getCollection := func(collName string) TargetCollection {
		return mockColl
	}

	// Act
	phase, failedCount, err := m.reprocessDLQLoop(context.Background(), tempFilePath, newDLQ, config.DatabasePair{}, getCollection)
	if err != nil {
		t.Fatalf("expected reprocessDLQLoop to succeed, got: %v", err)
	}
	if phase != "initial" || failedCount != 0 {
		t.Errorf("expected phase 'initial' and 0 remaining failures, got phase=%q, failures=%d", phase, failedCount)
	}

	// Assert: Only the last operation (delete) was executed due to de-duplication!
	if mockColl.replaceCount != 0 {
		t.Errorf("expected 0 ReplaceOne calls (insert was resolved), got %d", mockColl.replaceCount)
	}
	if mockColl.deleteCount != 1 {
		t.Errorf("expected exactly 1 DeleteOne call, got %d", mockColl.deleteCount)
	}
}

func TestReprocessDLQUnsupportedVersion(t *testing.T) {
	log := logger.New()
	m := NewMigrator(&config.Config{}, log)
	tmpDir := t.TempDir()

	tempFilePath := filepath.Join(tmpDir, "temp_dlq.jsonl")
	newDlqFilePath := filepath.Join(tmpDir, "new_dlq.jsonl")

	// Records with incompatible/unsupported version identifier:
	records := []string{
		`{"dlqVersion":"v999"}`,
		`{"sourceDB":"db","sourceCollection":"coll","documentID":"id1","phase":"initial","opType":"insert","document":{"_id":"id1"}}`,
	}
	mustWriteFile(t, tempFilePath, []byte(strings.Join(records, "\n")+"\n"))
	newDLQ := mustNewDLQWriter(t, newDlqFilePath, log)

	getCollection := func(collName string) TargetCollection {
		return &mockTargetCollection{}
	}

	// Act
	_, _, err := m.reprocessDLQLoop(context.Background(), tempFilePath, newDLQ, config.DatabasePair{}, getCollection)
	if err == nil {
		t.Fatalf("expected reprocessDLQLoop to abort with error due to unsupported version v999, but it succeeded")
	}
	if !strings.Contains(err.Error(), "unsupported DLQ version \"v999\"") {
		t.Errorf("expected version safety mismatch error, got: %v", err)
	}
}

// TestReprocessDLQLoopUsesMappedTargetCollection verifies that retry-dlq writes a queued document
// to the target collection that the configuration maps its source collection to, and to a
// collection of the same name when the configuration has no mapping for it.
func TestReprocessDLQLoopUsesMappedTargetCollection(t *testing.T) {
	log := logger.New()
	m := NewMigrator(&config.Config{}, log)
	tmpDir := t.TempDir()
	newDlqFilePath := filepath.Join(tmpDir, "new_dlq.jsonl")

	// An insert and a delete for a mapped collection, and an insert for an unmapped one.
	records := []DLQRecord{
		{
			SourceDB:         "source_db",
			SourceCollection: "source_col_A",
			DocumentID:       "id1",
			Error:            "err",
			Phase:            "initial",
			OpType:           "insert",
			Timestamp:        "2026-06-10T00:00:00Z",
			Document:         bson.D{{Key: "_id", Value: "id1"}, {Key: "name", Value: "val1"}},
		},
		{
			SourceDB:         "source_db",
			SourceCollection: "source_col_A",
			DocumentID:       "id2",
			Error:            "err",
			Phase:            "initial",
			OpType:           "delete",
			Timestamp:        "2026-06-10T00:00:01Z",
		},
		{
			SourceDB:         "source_db",
			SourceCollection: "unmapped_col",
			DocumentID:       "id3",
			Error:            "err",
			Phase:            "initial",
			OpType:           "insert",
			Timestamp:        "2026-06-10T00:00:02Z",
			Document:         bson.D{{Key: "_id", Value: "id3"}, {Key: "name", Value: "val3"}},
		},
	}
	tempFilePath := filepath.Join(tmpDir, "temp_dlq.jsonl")
	mustWriteDLQRecords(t, tempFilePath, false, records...)
	newDLQ := mustNewDLQWriter(t, newDlqFilePath, log)

	databasePair := config.DatabasePair{
		Target: config.TargetConfig{
			Collections: []config.CollectionConfig{
				{SourceCollection: "source_col_A", TargetCollection: "target_col_B"},
			},
		},
	}
	opened := map[string]*mockTargetCollection{}
	getCollection := func(collName string) TargetCollection {
		if opened[collName] == nil {
			opened[collName] = &mockTargetCollection{}
		}
		return opened[collName]
	}

	_, failedCount, err := m.reprocessDLQLoop(context.Background(), tempFilePath, newDLQ, databasePair, getCollection)
	if err != nil || failedCount != 0 {
		t.Fatalf("reprocessDLQLoop() = (%d failed, %v), want (0 failed, nil)", failedCount, err)
	}

	wantOpened := []string{"target_col_B", "unmapped_col"}
	if gotOpened := slices.Sorted(maps.Keys(opened)); !slices.Equal(gotOpened, wantOpened) {
		t.Fatalf("reprocessDLQLoop() wrote to target collections %v, want %v", gotOpened, wantOpened)
	}
	if got := opened["target_col_B"]; got.replaceCount != 1 || got.deleteCount != 1 {
		t.Errorf("target_col_B got %d ReplaceOne and %d DeleteOne call(s), want 1 and 1", got.replaceCount, got.deleteCount)
	}
	if got := opened["unmapped_col"]; got.replaceCount != 1 || got.deleteCount != 0 {
		t.Errorf("unmapped_col got %d ReplaceOne and %d DeleteOne call(s), want 1 and 0", got.replaceCount, got.deleteCount)
	}
}

// TestReprocessDLQLoopLargeDocumentStreaming verifies that a DLQ record exceeding bufio.Scanner's
// 64 KB token limit replays cleanly via ReadDLQRecordsStreaming without bufio.ErrTooLong and
// reaches the target collection.
func TestReprocessDLQLoopLargeDocumentStreaming(t *testing.T) {
	log := newDiscardLogger()
	m := NewMigrator(&config.Config{}, log)
	tmpDir := t.TempDir()
	tempFilePath := filepath.Join(tmpDir, "temp_dlq.jsonl")
	newDlqFilePath := filepath.Join(tmpDir, "new_dlq.jsonl")

	largePayload := strings.Repeat("x", 128*1024)
	mustWriteDLQRecords(t, tempFilePath, false, DLQRecord{
		SourceDB:         "source_db",
		SourceCollection: "coll1",
		DocumentID:       "big-doc-1",
		Error:            "err",
		Phase:            "initial",
		OpType:           "insert",
		Timestamp:        "2026-06-10T00:00:00Z",
		Document:         bson.D{{Key: "_id", Value: "big-doc-1"}, {Key: "payload", Value: largePayload}},
	})
	info, err := os.Stat(tempFilePath)
	if err != nil {
		t.Fatalf("os.Stat(%q) failed: %v", tempFilePath, err)
	}
	if info.Size() <= 64*1024 {
		t.Fatalf("seeded DLQ file size = %d, want > 64 KB", info.Size())
	}

	newDLQ := mustNewDLQWriter(t, newDlqFilePath, log)

	mockColl := &mockTargetCollection{}
	phase, failedCount, err := m.reprocessDLQLoop(
		t.Context(), tempFilePath, newDLQ, config.DatabasePair{},
		func(string) TargetCollection { return mockColl },
	)
	if err != nil {
		t.Fatalf("reprocessDLQLoop() error = %v, want nil", err)
	}
	if phase != "initial" || failedCount != 0 {
		t.Errorf("reprocessDLQLoop() = (phase=%q, failed=%d), want (\"initial\", 0)", phase, failedCount)
	}
	if mockColl.replaceCount != 1 {
		t.Fatalf("ReplaceOne calls = %d, want 1", mockColl.replaceCount)
	}
	doc, ok := mockColl.lastReplacement.(bson.D)
	if !ok {
		t.Fatalf("lastReplacement type = %T, want bson.D", mockColl.lastReplacement)
	}
	if gotID := extractDocID(doc); gotID != "big-doc-1" {
		t.Errorf("replayed _id = %v, want %q", gotID, "big-doc-1")
	}
	var gotPayload string
	for _, elem := range doc {
		if elem.Key == "payload" {
			gotPayload, _ = elem.Value.(string)
		}
	}
	if gotPayload != largePayload {
		t.Errorf("replayed payload length = %d, want %d", len(gotPayload), len(largePayload))
	}
	if newDLQ.Count() != 0 {
		t.Errorf("newDLQ.Count() = %d, want 0", newDLQ.Count())
	}
}

// TestReprocessDLQLoopNilConfig verifies that reprocessDLQLoop handles a Migrator with m.config == nil
// without panicking and applies default transform settings (ConvertInvalidIds=true,
// DropEmptyFieldNames=false).
func TestReprocessDLQLoopNilConfig(t *testing.T) {
	log := newDiscardLogger()
	m := NewMigrator(nil, log)

	rawID := primitive.DateTime(1700000000000)
	tempFilePath := filepath.Join(t.TempDir(), "temp_dlq.jsonl")
	mustWriteDLQRecords(t, tempFilePath, false, DLQRecord{
		SourceDB:         "source_db",
		SourceCollection: "coll1",
		DocumentID:       rawID,
		Error:            "err",
		Phase:            "initial",
		OpType:           "insert",
		Timestamp:        "2026-06-10T00:00:00Z",
		Document:         bson.D{{Key: "_id", Value: rawID}, {Key: "", Value: "keep-empty"}},
	})

	newDLQ := &mockDLQ{}
	mockColl := &mockTargetCollection{}
	phase, failedCount, err := m.reprocessDLQLoop(
		t.Context(), tempFilePath, newDLQ, config.DatabasePair{},
		func(string) TargetCollection { return mockColl },
	)
	if err != nil {
		t.Fatalf("reprocessDLQLoop() error = %v, want nil", err)
	}
	if phase != "initial" || failedCount != 0 {
		t.Errorf("reprocessDLQLoop() = (phase=%q, failed=%d), want (\"initial\", 0)", phase, failedCount)
	}
	if mockColl.replaceCount != 1 {
		t.Fatalf("ReplaceOne calls = %d, want 1", mockColl.replaceCount)
	}
	doc, ok := mockColl.lastReplacement.(bson.D)
	if !ok {
		t.Fatalf("lastReplacement type = %T, want bson.D", mockColl.lastReplacement)
	}
	if gotID := extractDocID(doc); gotID != "_converted:datetime:1700000000000" {
		t.Errorf("converted _id = %v, want %q", gotID, "_converted:datetime:1700000000000")
	}
	hasEmptyKey := false
	for _, elem := range doc {
		if elem.Key == "" && elem.Value == "keep-empty" {
			hasEmptyKey = true
		}
	}
	if !hasEmptyKey {
		t.Errorf("expected empty-key field to be preserved under default settings, got %+v", doc)
	}
}

// TestReprocessDLQLoopWriteFailedErrorAndFinalWriteCancel verifies that reprocessDLQLoop aborts
// immediately when newDLQ.WriteFailed fails on transform or target write errors, and returns
// context.Canceled without writing to newDLQ when canceled on the final target write.
func TestReprocessDLQLoopWriteFailedErrorAndFinalWriteCancel(t *testing.T) {
	longKey := strings.Repeat("a", 1001)
	badDoc := func(id string) bson.D {
		return bson.D{
			{Key: "_id", Value: id},
			{Key: "nested", Value: bson.D{
				{Key: longKey, Value: "long-val"},
				{Key: "nanVal", Value: math.NaN()},
			}},
		}
	}

	abortCases := []struct {
		name             string
		cfg              *config.Config
		records          []DLQRecord
		failReplace      bool
		wantReplaceCalls int
	}{
		{
			name: "transform_failure_aborts_on_dlq_error",
			cfg:  &config.Config{ConvertLongFieldNamesInNestedDocs: true},
			records: []DLQRecord{
				{SourceDB: "src", SourceCollection: "coll1", DocumentID: "id1", Phase: "initial", OpType: "insert", Document: badDoc("id1")},
				{SourceDB: "src", SourceCollection: "coll1", DocumentID: "id2", Phase: "initial", OpType: "insert", Document: badDoc("id2")},
			},
			wantReplaceCalls: 0,
		},
		{
			name: "target_write_failure_aborts_on_dlq_error",
			cfg:  &config.Config{},
			records: []DLQRecord{
				{SourceDB: "src", SourceCollection: "coll1", DocumentID: "id1", Phase: "initial", OpType: "insert", Document: bson.D{{Key: "_id", Value: "id1"}}},
				{SourceDB: "src", SourceCollection: "coll1", DocumentID: "id2", Phase: "initial", OpType: "insert", Document: bson.D{{Key: "_id", Value: "id2"}}},
			},
			failReplace:      true,
			wantReplaceCalls: 1,
		},
	}

	for _, tc := range abortCases {
		t.Run(tc.name, func(t *testing.T) {
			log := newDiscardLogger()
			m := NewMigrator(tc.cfg, log)
			tempFilePath := filepath.Join(t.TempDir(), "temp_dlq.jsonl")
			mustWriteDLQRecords(t, tempFilePath, false, tc.records...)

			dlqErr := errors.New("new dlq write failed")
			newDLQ := &mockDLQ{writeFailedErr: dlqErr}
			mockColl := &mockTargetCollection{failReplace: tc.failReplace}
			_, failedCount, err := m.reprocessDLQLoop(
				t.Context(), tempFilePath, newDLQ, config.DatabasePair{},
				func(string) TargetCollection { return mockColl },
			)
			if !errors.Is(err, dlqErr) {
				t.Fatalf("reprocessDLQLoop() error = %v, want %v", err, dlqErr)
			}
			if failedCount != 0 {
				t.Errorf("failedCount = %d, want 0 (WriteFailed aborted before incrementing)", failedCount)
			}
			if mockColl.replaceCount != tc.wantReplaceCalls {
				t.Errorf("ReplaceOne calls = %d, want %d", mockColl.replaceCount, tc.wantReplaceCalls)
			}
			if newDLQ.failedCalls.Load() != 1 || newDLQ.Count() != 0 {
				t.Errorf("newDLQ calls=%d count=%d, want 1 and 0", newDLQ.failedCalls.Load(), newDLQ.Count())
			}
		})
	}

	t.Run("canceled_on_final_write", func(t *testing.T) {
		log := newDiscardLogger()
		m := NewMigrator(&config.Config{}, log)
		tempFilePath := filepath.Join(t.TempDir(), "temp_dlq.jsonl")
		mustWriteDLQRecords(t, tempFilePath, false,
			DLQRecord{SourceDB: "src", SourceCollection: "coll1", DocumentID: "id1", Phase: "initial", OpType: "insert", Document: bson.D{{Key: "_id", Value: "id1"}}},
			DLQRecord{SourceDB: "src", SourceCollection: "coll1", DocumentID: "id2", Phase: "initial", OpType: "insert", Document: bson.D{{Key: "_id", Value: "id2"}}},
		)

		runCtx, cancel := context.WithCancel(t.Context())
		defer cancel()

		newDLQ := &mockDLQ{}
		var mockColl *mockTargetCollection
		mockColl = &mockTargetCollection{
			onReplace: func(_ context.Context, _, _ interface{}) error {
				if mockColl.replaceCount == 2 {
					cancel()
					return context.Canceled
				}
				return nil
			},
		}

		phase, failedCount, err := m.reprocessDLQLoop(
			runCtx, tempFilePath, newDLQ, config.DatabasePair{},
			func(string) TargetCollection { return mockColl },
		)
		if err != context.Canceled {
			t.Fatalf("reprocessDLQLoop() error = %v, want context.Canceled", err)
		}
		if phase != "" || failedCount != 0 {
			t.Errorf("reprocessDLQLoop() = (phase=%q, failed=%d), want (\"\", 0)", phase, failedCount)
		}
		if mockColl.replaceCount != 2 {
			t.Errorf("ReplaceOne calls = %d, want 2", mockColl.replaceCount)
		}
		if newDLQ.failedCalls.Load() != 0 || newDLQ.Count() != 0 {
			t.Errorf("newDLQ calls=%d count=%d, want 0 and 0 on cancel", newDLQ.failedCalls.Load(), newDLQ.Count())
		}
	})
}

func TestReprocessDLQLoopConvertsInvalidIDsInFilter(t *testing.T) {
	t.Run("converts_datetime_insert_and_invalid_composite_delete", func(t *testing.T) {
		log := newDiscardLogger()
		cfg := &config.Config{
			RetryConfig: config.RetryConfig{ConvertInvalidIds: true},
		}
		m := NewMigrator(cfg, log)

		dtID := primitive.DateTime(1700000000000)
		invalidCompositeID := bson.D{{Key: "$org", Value: "acme"}, {Key: "seq", Value: int64(1)}}
		const wantConvertedDateID = "_converted:datetime:1700000000000"
		const wantConvertedCompositeID = `_converted:document:{"$org":"acme","seq":1}`

		tempFilePath := filepath.Join(t.TempDir(), "temp_dlq.jsonl")
		newDLQPath := filepath.Join(t.TempDir(), "new_dlq.jsonl")
		mustWriteDLQRecords(t, tempFilePath, false,
			DLQRecord{
				SourceDB:         "src",
				SourceCollection: "coll1",
				DocumentID:       dtID,
				Phase:            "initial",
				OpType:           "insert",
				Document:         bson.D{{Key: "_id", Value: dtID}, {Key: "name", Value: "alice"}},
			},
			DLQRecord{
				SourceDB:         "src",
				SourceCollection: "coll1",
				DocumentID:       invalidCompositeID,
				Phase:            "initial",
				OpType:           "delete",
			},
		)
		newDLQ := mustNewDLQWriter(t, newDLQPath, log)

		mockColl := &mockTargetCollection{}
		phase, failedCount, err := m.reprocessDLQLoop(
			t.Context(), tempFilePath, newDLQ, config.DatabasePair{},
			func(string) TargetCollection { return mockColl },
		)
		if err != nil {
			t.Fatalf("reprocessDLQLoop() error = %v", err)
		}
		if phase != "initial" || failedCount != 0 {
			t.Fatalf("reprocessDLQLoop() = (phase=%q, failed=%d), want (\"initial\", 0)", phase, failedCount)
		}
		if mockColl.replaceCount != 1 || mockColl.deleteCount != 1 {
			t.Fatalf("calls = (replace=%d, delete=%d), want (1, 1)", mockColl.replaceCount, mockColl.deleteCount)
		}

		replaceFilter, ok := mockColl.lastReplaceFilter.(bson.M)
		if !ok || replaceFilter["_id"] != wantConvertedDateID {
			t.Errorf("ReplaceOne filter = %#v, want _id=%q", mockColl.lastReplaceFilter, wantConvertedDateID)
		}
		if gotDocID := extractDocID(mockColl.lastReplacement); gotDocID != wantConvertedDateID {
			t.Errorf("ReplaceOne doc _id = %#v, want %q", gotDocID, wantConvertedDateID)
		}

		deleteFilter, ok := mockColl.lastDeleteFilter.(bson.M)
		if !ok || deleteFilter["_id"] != wantConvertedCompositeID {
			t.Errorf("DeleteOne filter = %#v, want _id=%q", mockColl.lastDeleteFilter, wantConvertedCompositeID)
		}
	})

	t.Run("converts_bson_null_id_on_insert_and_delete", func(t *testing.T) {
		log := newDiscardLogger()
		cfg := &config.Config{
			RetryConfig: config.RetryConfig{ConvertInvalidIds: true},
		}
		m := NewMigrator(cfg, log)

		const wantNullID = "_converted:null"
		tempFilePath := filepath.Join(t.TempDir(), "temp_dlq.jsonl")
		newDLQPath := filepath.Join(t.TempDir(), "new_dlq.jsonl")
		mustWriteDLQRecords(t, tempFilePath, false,
			DLQRecord{
				SourceDB:         "src",
				SourceCollection: "coll1",
				DocumentID:       nil,
				Phase:            "incremental",
				OpType:           "insert",
				Document:         bson.D{{Key: "_id", Value: nil}, {Key: "name", Value: "null-doc"}},
			},
			DLQRecord{
				SourceDB:         "src",
				SourceCollection: "coll2",
				DocumentID:       nil,
				Phase:            "incremental",
				OpType:           "delete",
			},
		)
		newDLQ := mustNewDLQWriter(t, newDLQPath, log)

		mockColl := &mockTargetCollection{}
		phase, failedCount, err := m.reprocessDLQLoop(
			t.Context(), tempFilePath, newDLQ, config.DatabasePair{},
			func(string) TargetCollection { return mockColl },
		)
		if err != nil {
			t.Fatalf("reprocessDLQLoop() error = %v", err)
		}
		if phase != "incremental" || failedCount != 0 {
			t.Fatalf("reprocessDLQLoop() = (phase=%q, failed=%d), want (\"incremental\", 0)", phase, failedCount)
		}
		if mockColl.replaceCount != 1 || mockColl.deleteCount != 1 {
			t.Fatalf("calls = (replace=%d, delete=%d), want (1, 1)", mockColl.replaceCount, mockColl.deleteCount)
		}

		replaceFilter, ok := mockColl.lastReplaceFilter.(bson.M)
		if !ok || replaceFilter["_id"] != wantNullID {
			t.Errorf("ReplaceOne filter = %#v, want _id=%q", mockColl.lastReplaceFilter, wantNullID)
		}
		if gotDocID := extractDocID(mockColl.lastReplacement); gotDocID != wantNullID {
			t.Errorf("ReplaceOne doc _id = %#v, want %q", gotDocID, wantNullID)
		}

		deleteFilter, ok := mockColl.lastDeleteFilter.(bson.M)
		if !ok || deleteFilter["_id"] != wantNullID {
			t.Errorf("DeleteOne filter = %#v, want _id=%q", mockColl.lastDeleteFilter, wantNullID)
		}
	})

	t.Run("missing_doc_id_fallback_preserves_nil_document_id", func(t *testing.T) {
		log := newDiscardLogger()
		cfg := &config.Config{
			RetryConfig: config.RetryConfig{ConvertInvalidIds: true},
		}
		m := NewMigrator(cfg, log)

		tempFilePath := filepath.Join(t.TempDir(), "temp_dlq.jsonl")
		newDLQPath := filepath.Join(t.TempDir(), "new_dlq.jsonl")
		mustWriteDLQRecords(t, tempFilePath, false,
			DLQRecord{
				SourceDB:         "src",
				SourceCollection: "coll1",
				DocumentID:       nil,
				Phase:            "initial",
				OpType:           "insert",
				Document:         bson.D{{Key: "name", Value: "missing-id"}},
			},
		)
		newDLQ := mustNewDLQWriter(t, newDLQPath, log)

		mockColl := &mockTargetCollection{}
		phase, failedCount, err := m.reprocessDLQLoop(
			t.Context(), tempFilePath, newDLQ, config.DatabasePair{},
			func(string) TargetCollection { return mockColl },
		)
		if err != nil {
			t.Fatalf("reprocessDLQLoop() error = %v", err)
		}
		if phase != "initial" || failedCount != 0 {
			t.Fatalf("reprocessDLQLoop() = (phase=%q, failed=%d), want (\"initial\", 0)", phase, failedCount)
		}
		if mockColl.replaceCount != 1 {
			t.Fatalf("ReplaceOne calls = %d, want 1", mockColl.replaceCount)
		}

		replaceFilter, ok := mockColl.lastReplaceFilter.(bson.M)
		if !ok || replaceFilter["_id"] != nil {
			t.Errorf("ReplaceOne filter = %#v, want _id=nil", mockColl.lastReplaceFilter)
		}
		if _, hasID := lookupDocID(mockColl.lastReplacement); hasID {
			t.Errorf("ReplaceOne doc unexpectedly gained _id: %#v", mockColl.lastReplacement)
		}
	})

	t.Run("missing_doc_id_fallback_converts_non_nil_invalid_document_id", func(t *testing.T) {
		log := newDiscardLogger()
		cfg := &config.Config{
			RetryConfig: config.RetryConfig{ConvertInvalidIds: true},
		}
		m := NewMigrator(cfg, log)

		dtID := primitive.DateTime(1700000000000)
		const wantConvertedDateID = "_converted:datetime:1700000000000"

		tempFilePath := filepath.Join(t.TempDir(), "temp_dlq.jsonl")
		newDLQPath := filepath.Join(t.TempDir(), "new_dlq.jsonl")
		mustWriteDLQRecords(t, tempFilePath, false,
			DLQRecord{
				SourceDB:         "src",
				SourceCollection: "coll1",
				DocumentID:       dtID,
				Phase:            "initial",
				OpType:           "insert",
				Document:         bson.D{{Key: "name", Value: "missing-id"}},
			},
		)
		newDLQ := mustNewDLQWriter(t, newDLQPath, log)

		mockColl := &mockTargetCollection{}
		phase, failedCount, err := m.reprocessDLQLoop(
			t.Context(), tempFilePath, newDLQ, config.DatabasePair{},
			func(string) TargetCollection { return mockColl },
		)
		if err != nil {
			t.Fatalf("reprocessDLQLoop() error = %v", err)
		}
		if phase != "initial" || failedCount != 0 {
			t.Fatalf("reprocessDLQLoop() = (phase=%q, failed=%d), want (\"initial\", 0)", phase, failedCount)
		}
		if mockColl.replaceCount != 1 {
			t.Fatalf("ReplaceOne calls = %d, want 1", mockColl.replaceCount)
		}

		replaceFilter, ok := mockColl.lastReplaceFilter.(bson.M)
		if !ok || replaceFilter["_id"] != wantConvertedDateID {
			t.Errorf("ReplaceOne filter = %#v, want _id=%q", mockColl.lastReplaceFilter, wantConvertedDateID)
		}
		if _, hasID := lookupDocID(mockColl.lastReplacement); hasID {
			t.Errorf("ReplaceOne doc unexpectedly gained _id: %#v", mockColl.lastReplacement)
		}
	})

	t.Run("convert_invalid_ids_disabled_preserves_original_ids", func(t *testing.T) {
		log := newDiscardLogger()
		cfg := &config.Config{
			RetryConfig: config.RetryConfig{ConvertInvalidIds: false},
		}
		m := NewMigrator(cfg, log)

		dtID := primitive.DateTime(1700000000000)
		invalidCompositeID := bson.D{{Key: "$org", Value: "acme"}, {Key: "seq", Value: int32(1)}}

		tempFilePath := filepath.Join(t.TempDir(), "temp_dlq.jsonl")
		newDLQPath := filepath.Join(t.TempDir(), "new_dlq.jsonl")
		mustWriteDLQRecords(t, tempFilePath, false,
			DLQRecord{
				SourceDB:         "src",
				SourceCollection: "coll1",
				DocumentID:       dtID,
				Phase:            "initial",
				OpType:           "insert",
				Document:         bson.D{{Key: "_id", Value: dtID}, {Key: "name", Value: "alice"}},
			},
			DLQRecord{
				SourceDB:         "src",
				SourceCollection: "coll1",
				DocumentID:       invalidCompositeID,
				Phase:            "initial",
				OpType:           "delete",
			},
		)
		newDLQ := mustNewDLQWriter(t, newDLQPath, log)

		mockColl := &mockTargetCollection{}
		phase, failedCount, err := m.reprocessDLQLoop(
			t.Context(), tempFilePath, newDLQ, config.DatabasePair{},
			func(string) TargetCollection { return mockColl },
		)
		if err != nil {
			t.Fatalf("reprocessDLQLoop() error = %v", err)
		}
		if phase != "initial" || failedCount != 0 {
			t.Fatalf("reprocessDLQLoop() = (phase=%q, failed=%d), want (\"initial\", 0)", phase, failedCount)
		}
		if mockColl.replaceCount != 1 || mockColl.deleteCount != 1 {
			t.Fatalf("calls = (replace=%d, delete=%d), want (1, 1)", mockColl.replaceCount, mockColl.deleteCount)
		}

		replaceFilter, ok := mockColl.lastReplaceFilter.(bson.M)
		if !ok || replaceFilter["_id"] != dtID {
			t.Errorf("ReplaceOne filter = %#v, want _id=%#v", mockColl.lastReplaceFilter, dtID)
		}
		if gotDocID := extractDocID(mockColl.lastReplacement); gotDocID != dtID {
			t.Errorf("ReplaceOne doc _id = %#v, want %#v", gotDocID, dtID)
		}

		deleteFilter, ok := mockColl.lastDeleteFilter.(bson.M)
		if !ok {
			t.Fatalf("DeleteOne filter type = %T, want bson.M", mockColl.lastDeleteFilter)
		}
		gotDeleteID, ok := deleteFilter["_id"].(bson.D)
		if !ok || !slices.Equal(gotDeleteID, invalidCompositeID) {
			t.Errorf("DeleteOne filter _id = %#v, want %#v", deleteFilter["_id"], invalidCompositeID)
		}
	})

	t.Run("preserves_valid_composite_bson_d_key_order", func(t *testing.T) {
		log := newDiscardLogger()
		cfg := &config.Config{
			RetryConfig: config.RetryConfig{ConvertInvalidIds: true},
		}
		m := NewMigrator(cfg, log)

		validCompositeID := bson.D{{Key: "z_tenant", Value: "acme"}, {Key: "a_seq", Value: int32(1)}}

		tempFilePath := filepath.Join(t.TempDir(), "temp_dlq.jsonl")
		newDLQPath := filepath.Join(t.TempDir(), "new_dlq.jsonl")
		mustWriteDLQRecords(t, tempFilePath, false,
			DLQRecord{
				SourceDB:         "src",
				SourceCollection: "coll1",
				DocumentID:       validCompositeID,
				Phase:            "initial",
				OpType:           "insert",
				Document:         bson.D{{Key: "_id", Value: validCompositeID}, {Key: "name", Value: "alice"}},
			},
			DLQRecord{
				SourceDB:         "src",
				SourceCollection: "coll2",
				DocumentID:       validCompositeID,
				Phase:            "initial",
				OpType:           "delete",
			},
		)
		newDLQ := mustNewDLQWriter(t, newDLQPath, log)

		mockColl := &mockTargetCollection{}
		phase, failedCount, err := m.reprocessDLQLoop(
			t.Context(), tempFilePath, newDLQ, config.DatabasePair{},
			func(string) TargetCollection { return mockColl },
		)
		if err != nil {
			t.Fatalf("reprocessDLQLoop() error = %v", err)
		}
		if phase != "initial" || failedCount != 0 {
			t.Fatalf("reprocessDLQLoop() = (phase=%q, failed=%d), want (\"initial\", 0)", phase, failedCount)
		}
		if mockColl.replaceCount != 1 || mockColl.deleteCount != 1 {
			t.Fatalf("calls = (replace=%d, delete=%d), want (1, 1)", mockColl.replaceCount, mockColl.deleteCount)
		}

		replaceFilter, ok := mockColl.lastReplaceFilter.(bson.M)
		if !ok {
			t.Fatalf("ReplaceOne filter type = %T, want bson.M", mockColl.lastReplaceFilter)
		}
		gotReplaceID, ok := replaceFilter["_id"].(bson.D)
		if !ok || !slices.Equal(gotReplaceID, validCompositeID) {
			t.Errorf("ReplaceOne filter _id = %#v, want %#v", replaceFilter["_id"], validCompositeID)
		}
		gotDocID, ok := extractDocID(mockColl.lastReplacement).(bson.D)
		if !ok || !slices.Equal(gotDocID, validCompositeID) {
			t.Errorf("ReplaceOne doc _id = %#v, want %#v", extractDocID(mockColl.lastReplacement), validCompositeID)
		}

		deleteFilter, ok := mockColl.lastDeleteFilter.(bson.M)
		if !ok {
			t.Fatalf("DeleteOne filter type = %T, want bson.M", mockColl.lastDeleteFilter)
		}
		gotDeleteID, ok := deleteFilter["_id"].(bson.D)
		if !ok || !slices.Equal(gotDeleteID, validCompositeID) {
			t.Errorf("DeleteOne filter _id = %#v, want %#v", deleteFilter["_id"], validCompositeID)
		}
	})
}
