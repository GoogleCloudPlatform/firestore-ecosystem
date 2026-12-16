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
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/db"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/telemetry"
	"github.com/google/go-cmp/cmp"
	"go.mongodb.org/mongo-driver/bson"
)

func TestMigratorCollectRawCountersMultiPairAndDLQDedup(t *testing.T) {
	log := newDiscardLogger()
	m := NewMigrator(newBaseTestConfig(2), log)
	t0 := time.Unix(1700000000, 0)

	// Pair 0: shared DLQ between backfill and incremental managers (pointer-deduplicated).
	inc0 := NewIncrementalStatsManager(log, time.Hour, false)
	bf0 := NewBackfillStatsManager(log, time.Hour, inc0)
	sharedDLQ := &mockDLQ{count: 5}
	bf0.SetDLQ(sharedDLQ)
	inc0.SetDLQ(sharedDLQ)
	bf0.RecordDLQResolution(1)
	inc0.RecordDLQResolution(2) // 5 - 3 = 2 pending.

	bf0.AddTargetCount(100)
	bf0.RecordRead(10*time.Millisecond, 512)
	bf0.RecordRead(10*time.Millisecond, 256)
	bf0.RecordWriteResult(10, 2, 1, 1, 0)
	bf0.RecordDiscarded(3)
	bf0.RecordBulkWrite(5 * time.Millisecond)
	bf0.IncrementSequentialRetries("insert", 2)

	ingestQ0 := make(chan QueueEvent, 4)
	ingestQ0 <- QueueEvent{}
	w0 := &Worker{batchingQueue: make(chan interface{}, 4)}
	w0.batchingQueue <- QueueEvent{}
	w0.batchingQueue <- QueueEvent{}
	inc0.RegisterQueues([]*Worker{w0}, ingestQ0)
	inc0.RecordReadMetric(0, 5*time.Millisecond, 400)
	for _, op := range []string{"insert", "insert", "update", "delete"} {
		inc0.IncrementEventsWorkerReceived(op)
	}
	inc0.IncrementEventsProcessed("insert", 1)
	inc0.IncrementEventsFailed("update", false, errors.New("fail"))
	inc0.IncrementUpdatedThenDeleted(0)
	inc0.IncrementDuplicateKeys(2)
	inc0.RecordBulkWrite(2, true)
	inc0.IncrementSequentialRetries("update", 1)
	inc0.RecordLags([]WriteOperation{
		{EventTime: t0, ReadTime: t0.Add(10 * time.Millisecond), WorkerReceiveTime: t0.Add(30 * time.Millisecond), SuccessTime: t0.Add(60 * time.Millisecond)},
		{EventTime: t0, SuccessTime: t0.Add(70 * time.Millisecond), SuccessAfterRetry: true},
	})

	// Pair 1: distinct DLQs, with incremental tombstones exceeding count to verify clamping.
	inc1 := NewIncrementalStatsManager(log, time.Hour, false)
	bf1 := NewBackfillStatsManager(log, time.Hour, inc1)
	bf1.SetDLQ(&mockDLQ{count: 3})
	bf1.RecordDLQResolution(1) // 3 - 1 = 2 pending.
	inc1.SetDLQ(&mockDLQ{count: 1})
	inc1.RecordDLQResolution(4) // max(0, 1-4) = 0 pending.

	bf1.AddTargetCount(50)
	bf1.RecordRead(5*time.Millisecond, 128)
	bf1.RecordWriteResult(4, 1, 2, 0, 0)
	bf1.RecordDiscarded(1)
	bf1.RecordBulkWrite(2 * time.Millisecond)
	bf1.IncrementSequentialRetries("update", 3)

	inc1.RecordReadMetric(0, 3*time.Millisecond, 250)
	inc1.IncrementEventsWorkerReceived("replace")
	inc1.IncrementEventsWorkerReceived("replace")
	inc1.IncrementEventsProcessed("replace", 2)
	inc1.IncrementDuplicateKeys(1)
	inc1.RecordBulkWrite(1, false)
	inc1.IncrementSequentialRetries("delete", 4)
	inc1.RecordLags([]WriteOperation{
		{EventTime: t0, ReadTime: t0.Add(5 * time.Millisecond), WorkerReceiveTime: t0.Add(20 * time.Millisecond), SuccessTime: t0.Add(45 * time.Millisecond)},
		{EventTime: t0, SuccessTime: t0.Add(55 * time.Millisecond), SuccessAfterRetry: true},
	})

	m.registerPairStats(0, bf0, inc0)
	m.registerPairStats(1, bf1, inc1)
	m.registerPairStats(2, nil, nil) // Extra pairIndex tests max(len(DatabasePairs), len(pairStats)).

	want := telemetry.RawCounters{
		Phase:         telemetry.PhaseStarting,
		DatabasePairs: 3,
		DLQCount:      4, // Pair 0 (2) + Pair 1 bf (2) + Pair 1 inc (clamped 0)
		Backfill: telemetry.BackfillCounters{
			TargetDocs: 150, DocsRead: 3, DocsApplied: 14, DocsFailed: 3,
			DuplicatesSkipped: 3, DocsDiscarded: 4, BytesRead: 896,
			BatchesFlushed: 2, SequentialRetries: 5,
		},
		CDC: telemetry.CDCCounters{
			EventsRead: 2, EventsReceived: 6, EventsApplied: 3, EventsFailed: 1,
			DuplicatesSkipped: 3, UpdatedThenDeleted: 1, BytesRead: 650,
			BatchesFlushed: 2, SequentialRetries: 5,
			InFlightEvents: 4, // Pair 0: (4-3) + queues(1+2) = 4; Pair 1: 0
		},
		Lag: telemetry.LagAccumulators{
			EventToRead:         telemetry.LagDurationSum{Count: 2, Nanos: int64(15 * time.Millisecond)},
			ReadToWorkerReceive: telemetry.LagDurationSum{Count: 2, Nanos: int64(35 * time.Millisecond)},
			ReceiveToApply:      telemetry.LagDurationSum{Count: 2, Nanos: int64(55 * time.Millisecond)},
			EndToEnd:            telemetry.LagDurationSum{Count: 2, Nanos: int64(105 * time.Millisecond)},
			EndToEndWithRetry:   telemetry.LagDurationSum{Count: 2, Nanos: int64(125 * time.Millisecond)},
		},
	}
	if diff := cmp.Diff(want, m.CollectRawCounters()); diff != "" {
		t.Errorf("CollectRawCounters() mismatch (-want +got):\n%s", diff)
	}

	// Verify real DLQWriter atomic Count() remains readable after Close().
	dlqW, err := NewDLQWriter(filepath.Join(t.TempDir(), "dlq.jsonl"), log)
	if err != nil {
		t.Fatalf("NewDLQWriter() error = %v", err)
	}
	if err := dlqW.WriteFailed("src", "items", "d1", errors.New("rejected"), "initial", "insert", nil, time.Time{}); err != nil {
		t.Fatalf("WriteFailed() error = %v", err)
	}
	dlqW.Close()
	bfClosed := NewBackfillStatsManager(log, time.Hour, nil)
	bfClosed.SetDLQ(dlqW)
	closedMig := NewMigrator(newBaseTestConfig(1), log)
	closedMig.registerPairStats(0, bfClosed, nil)
	if got := closedMig.CollectRawCounters().DLQCount; got != 1 {
		t.Errorf("closed DLQWriter CollectRawCounters().DLQCount = %d, want 1", got)
	}
}

func TestMigratorCollectRawCountersRealDLQPendingCount(t *testing.T) {
	t.Run("shared_dlq_writer_and_stats_tracking_wrapper_decrements_to_zero", func(t *testing.T) {
		log := newDiscardLogger()
		dlqW := mustNewDLQWriter(t, filepath.Join(t.TempDir(), "dlq-global.jsonl"), log)

		inc := NewIncrementalStatsManager(log, time.Hour, false)
		bf := NewBackfillStatsManager(log, time.Hour, inc)
		bf.SetDLQ(dlqW)
		inc.SetDLQ(dlqW)
		workerDLQ := &statsTrackingDLQ{
			underlyingDlq:           dlqW,
			incrementalStatsManager: inc,
		}

		m := NewMigrator(newBaseTestConfig(1), log)
		m.registerPairStats(0, bf, inc)

		writeErr := errors.New("write rejected")
		if err := workerDLQ.WriteFailed("src", "items", "doc-1", writeErr, "incremental", "insert", nil, time.Now()); err != nil {
			t.Fatalf("WriteFailed(doc-1) error = %v", err)
		}
		if err := workerDLQ.WriteFailed("src", "items", "doc-2", writeErr, "incremental", "update", nil, time.Now()); err != nil {
			t.Fatalf("WriteFailed(doc-2) error = %v", err)
		}
		if err := workerDLQ.WriteFailed("src", "items", "doc-3", writeErr, "incremental", "replace", nil, time.Now()); err != nil {
			t.Fatalf("WriteFailed(doc-3) error = %v", err)
		}

		if got := dlqW.Count(); got != 3 {
			t.Errorf("after 3 failures dlqW.Count() = %d, want 3", got)
		}
		if got := m.CollectRawCounters().DLQCount; got != 3 {
			t.Errorf("after 3 failures CollectRawCounters().DLQCount = %d, want 3", got)
		}

		if err := workerDLQ.WriteResolved("src", "items", "doc-1", "incremental", time.Now()); err != nil {
			t.Fatalf("WriteResolved(doc-1) error = %v", err)
		}
		if got := dlqW.Count(); got != 4 {
			t.Errorf("after 1 resolution dlqW.Count() = %d, want 4", got)
		}
		if got := inc.ResolvedCount(); got != 1 {
			t.Errorf("after 1 resolution inc.ResolvedCount() = %d, want 1", got)
		}
		if got := m.CollectRawCounters().DLQCount; got != 2 {
			t.Errorf("after 1 resolution CollectRawCounters().DLQCount = %d, want 2", got)
		}

		if err := workerDLQ.WriteResolved("src", "items", "doc-2", "incremental", time.Now()); err != nil {
			t.Fatalf("WriteResolved(doc-2) error = %v", err)
		}
		if err := workerDLQ.WriteResolved("src", "items", "doc-3", "incremental", time.Now()); err != nil {
			t.Fatalf("WriteResolved(doc-3) error = %v", err)
		}
		if got := dlqW.Count(); got != 6 {
			t.Errorf("after 3 resolutions dlqW.Count() = %d, want 6", got)
		}
		if got := m.CollectRawCounters().DLQCount; got != 0 {
			t.Errorf("after all 3 resolved CollectRawCounters().DLQCount = %d, want 0", got)
		}

		dlqW.Close()
		if got := m.CollectRawCounters().DLQCount; got != 0 {
			t.Errorf("after Close() CollectRawCounters().DLQCount = %d, want 0", got)
		}
	})

	t.Run("wrapped_stats_tracking_dlq_deduplicates_against_underlying_backfill_dlq", func(t *testing.T) {
		log := newDiscardLogger()
		dlqW := mustNewDLQWriter(t, filepath.Join(t.TempDir(), "dlq-global.jsonl"), log)

		inc := NewIncrementalStatsManager(log, time.Hour, false)
		bf := NewBackfillStatsManager(log, time.Hour, inc)
		workerDLQ := &statsTrackingDLQ{
			underlyingDlq:           dlqW,
			incrementalStatsManager: inc,
		}
		bf.SetDLQ(dlqW)
		inc.SetDLQ(workerDLQ)

		m := NewMigrator(newBaseTestConfig(1), log)
		m.registerPairStats(0, bf, inc)

		writeErr := errors.New("write rejected")
		if err := dlqW.WriteFailed("src", "items", "doc-1", writeErr, "initial", "insert", nil, time.Time{}); err != nil {
			t.Fatalf("WriteFailed(doc-1) error = %v", err)
		}
		if err := dlqW.WriteFailed("src", "items", "doc-2", writeErr, "incremental", "update", nil, time.Now()); err != nil {
			t.Fatalf("WriteFailed(doc-2) error = %v", err)
		}
		if err := workerDLQ.WriteResolved("src", "items", "doc-1", "initial", time.Now()); err != nil {
			t.Fatalf("WriteResolved(doc-1) error = %v", err)
		}

		if got := m.CollectRawCounters().DLQCount; got != 1 {
			t.Errorf("wrapped shared DLQ CollectRawCounters().DLQCount = %d, want 1", got)
		}
	})

	t.Run("direct_dlq_writer_resolution_without_stats_manager_decrements_and_clamps", func(t *testing.T) {
		log := newDiscardLogger()
		dlqW := mustNewDLQWriter(t, filepath.Join(t.TempDir(), "dlq-backfill.jsonl"), log)

		bf := NewBackfillStatsManager(log, time.Hour, nil)
		bf.SetDLQ(dlqW)

		m := NewMigrator(newBaseTestConfig(1), log)
		m.registerPairStats(0, bf, nil)

		writeErr := errors.New("write rejected")
		if err := dlqW.WriteFailed("src", "items", "doc-1", writeErr, "initial", "insert", nil, time.Time{}); err != nil {
			t.Fatalf("WriteFailed(doc-1) error = %v", err)
		}
		if err := dlqW.WriteFailed("src", "items", "doc-2", writeErr, "initial", "insert", nil, time.Time{}); err != nil {
			t.Fatalf("WriteFailed(doc-2) error = %v", err)
		}
		if got := m.CollectRawCounters().DLQCount; got != 2 {
			t.Errorf("after 2 failures CollectRawCounters().DLQCount = %d, want 2", got)
		}

		if err := dlqW.WriteResolved("src", "items", "doc-1", "initial", time.Now()); err != nil {
			t.Fatalf("WriteResolved(doc-1) error = %v", err)
		}
		if got := m.CollectRawCounters().DLQCount; got != 1 {
			t.Errorf("after 1 direct resolution CollectRawCounters().DLQCount = %d, want 1", got)
		}

		if err := dlqW.WriteResolved("src", "items", "doc-2", "initial", time.Now()); err != nil {
			t.Fatalf("WriteResolved(doc-2) error = %v", err)
		}
		if err := dlqW.WriteResolved("src", "items", "doc-extra", "initial", time.Now()); err != nil {
			t.Fatalf("WriteResolved(doc-extra) error = %v", err)
		}
		if got := m.CollectRawCounters().DLQCount; got != 0 {
			t.Errorf("after extra resolution CollectRawCounters().DLQCount = %d, want 0", got)
		}
	})

	t.Run("active_failed_ledger_tracks_preexisting_cdc_restart_and_resolutions", func(t *testing.T) {
		log := newDiscardLogger()
		dlqPath := filepath.Join(t.TempDir(), "dlq-global.jsonl")
		writeErr := errors.New("write rejected")

		// Simulate a prior run leaving 2 unresolved CDC failures on disk (doc-1, doc-2; doc-3 resolved).
		mustSeedDLQFailed(t, dlqPath, "src", "items", "incremental", "insert", "doc-1")
		mustSeedDLQFailed(t, dlqPath, "src", "items", "incremental", "update", "doc-2", "doc-3")
		prevDLQ := mustNewDLQWriter(t, dlqPath, log)
		if err := prevDLQ.WriteResolved("src", "items", "doc-3", "incremental", time.Now()); err != nil {
			t.Fatalf("prevDLQ.WriteResolved(doc-3) error = %v", err)
		}
		prevDLQ.Close()

		// Simulate restart: fresh DLQWriter starts at Count()==0, EventDistributor pre-scans activeFailedIDs.
		restartedDLQ := mustNewDLQWriter(t, dlqPath, log)

		activeIDs, err := PopulateActiveFailedIDs(dlqPath, log)
		if err != nil {
			t.Fatalf("PopulateActiveFailedIDs() error = %v", err)
		}
		var activeMu sync.RWMutex

		inc := NewIncrementalStatsManager(log, time.Hour, false)
		bf := NewBackfillStatsManager(log, time.Hour, inc)
		bf.SetDLQ(restartedDLQ)
		inc.SetDLQ(restartedDLQ)
		inc.SetActiveFailedIDs(activeIDs, &activeMu)
		workerDLQ := &statsTrackingDLQ{
			underlyingDlq:           restartedDLQ,
			incrementalStatsManager: inc,
		}

		m := NewMigrator(newBaseTestConfig(1), log)
		m.registerPairStats(0, bf, inc)

		if got := restartedDLQ.Count(); got != 0 {
			t.Errorf("fresh restartedDLQ.Count() = %d, want 0", got)
		}
		if got := m.CollectRawCounters().DLQCount; got != 2 {
			t.Errorf("after restart pre-scan CollectRawCounters().DLQCount = %d, want 2", got)
		}

		// New in-run failure must increment ledger once without double-counting shared bfDLQ.
		if err := workerDLQ.WriteFailed("src", "items", "doc-4", writeErr, "incremental", "insert", nil, time.Now()); err != nil {
			t.Fatalf("workerDLQ.WriteFailed(doc-4) error = %v", err)
		}
		activeMu.Lock()
		activeIDs[MakeDLQKey("src", "items", "doc-4")] = "incremental"
		activeMu.Unlock()
		if got := m.CollectRawCounters().DLQCount; got != 3 {
			t.Errorf("after in-run failure CollectRawCounters().DLQCount = %d, want 3", got)
		}

		// Resolving pre-existing and in-run failures decrements pending count down to 0.
		if err := workerDLQ.WriteResolved("src", "items", "doc-1", "incremental", time.Now()); err != nil {
			t.Fatalf("workerDLQ.WriteResolved(doc-1) error = %v", err)
		}
		activeMu.Lock()
		delete(activeIDs, MakeDLQKey("src", "items", "doc-1"))
		activeMu.Unlock()
		if got := m.CollectRawCounters().DLQCount; got != 2 {
			t.Errorf("after resolving doc-1 CollectRawCounters().DLQCount = %d, want 2", got)
		}

		if err := workerDLQ.WriteResolved("src", "items", "doc-2", "incremental", time.Now()); err != nil {
			t.Fatalf("workerDLQ.WriteResolved(doc-2) error = %v", err)
		}
		if err := workerDLQ.WriteResolved("src", "items", "doc-4", "incremental", time.Now()); err != nil {
			t.Fatalf("workerDLQ.WriteResolved(doc-4) error = %v", err)
		}
		activeMu.Lock()
		delete(activeIDs, MakeDLQKey("src", "items", "doc-2"))
		delete(activeIDs, MakeDLQKey("src", "items", "doc-4"))
		activeMu.Unlock()
		if got := m.CollectRawCounters().DLQCount; got != 0 {
			t.Errorf("after resolving all failures CollectRawCounters().DLQCount = %d, want 0", got)
		}
	})

	t.Run("separate_bf_and_inc_dlq_with_active_failed_ledger_sums_both", func(t *testing.T) {
		log := newDiscardLogger()
		tmpDir := t.TempDir()
		bfDLQ := mustNewDLQWriter(t, filepath.Join(tmpDir, "dlq-bf.jsonl"), log)
		incDLQ := mustNewDLQWriter(t, filepath.Join(tmpDir, "dlq-inc.jsonl"), log)

		writeErr := errors.New("write rejected")
		if err := bfDLQ.WriteFailed("src", "items", "bf-1", writeErr, "initial", "insert", nil, time.Time{}); err != nil {
			t.Fatalf("bfDLQ.WriteFailed(bf-1) error = %v", err)
		}
		if err := bfDLQ.WriteFailed("src", "items", "bf-2", writeErr, "initial", "insert", nil, time.Time{}); err != nil {
			t.Fatalf("bfDLQ.WriteFailed(bf-2) error = %v", err)
		}
		if err := bfDLQ.WriteResolved("src", "items", "bf-1", "initial", time.Now()); err != nil {
			t.Fatalf("bfDLQ.WriteResolved(bf-1) error = %v", err)
		}

		inc := NewIncrementalStatsManager(log, time.Hour, false)
		bf := NewBackfillStatsManager(log, time.Hour, inc)
		bf.SetDLQ(bfDLQ)
		inc.SetDLQ(incDLQ)

		var activeMu sync.RWMutex
		activeIDs := map[string]string{
			MakeDLQKey("src", "items", "cdc-1"): "incremental",
			MakeDLQKey("src", "items", "cdc-2"): "incremental",
		}
		inc.SetActiveFailedIDs(activeIDs, &activeMu)

		m := NewMigrator(newBaseTestConfig(1), log)
		m.registerPairStats(0, bf, inc)

		if got := m.CollectRawCounters().DLQCount; got != 3 {
			t.Errorf("separate bfDLQ (1) + inc active ledger (2) CollectRawCounters().DLQCount = %d, want 3", got)
		}
	})
}

func TestMigratorPhaseTransitionsMultiPairNonFlapping(t *testing.T) {
	t.Run("unit_multi_pair_and_change_stream_history_lost_restart", func(t *testing.T) {
		m := NewMigrator(newBaseTestConfig(2), newDiscardLogger())
		if got := m.Phase(); got != telemetry.PhaseStarting {
			t.Fatalf("initial Phase = %q, want %q", got, telemetry.PhaseStarting)
		}
		for _, s := range []struct {
			name string
			pair int
			set  telemetry.Phase
			want telemetry.Phase
		}{
			{name: "pair0_backfill", pair: 0, set: telemetry.PhaseBackfill, want: telemetry.PhaseBackfill},
			{name: "pair0_cdc_while_pair1_starting", pair: 0, set: telemetry.PhaseStreamingCDC, want: telemetry.PhaseBackfill},
			{name: "pair1_backfill", pair: 1, set: telemetry.PhaseBackfill, want: telemetry.PhaseBackfill},
			{name: "pair1_cdc_all_streaming", pair: 1, set: telemetry.PhaseStreamingCDC, want: telemetry.PhaseStreamingCDC},
			{name: "pair0_regression_ignored", pair: 0, set: telemetry.PhaseBackfill, want: telemetry.PhaseStreamingCDC},
			{name: "late_pair2_backfill_no_flap", pair: 2, set: telemetry.PhaseBackfill, want: telemetry.PhaseStreamingCDC},
		} {
			m.setPairPhase(s.pair, s.set)
			if got := m.Phase(); got != s.want {
				t.Fatalf("%s: Phase = %q, want %q", s.name, got, s.want)
			}
		}

		// Single-pair ChangeStreamHistoryLost fallback restart: STARTING -> BACKFILL -> STREAMING_CDC.
		single := NewMigrator(newBaseTestConfig(1), newDiscardLogger())
		single.setPairPhase(0, telemetry.PhaseBackfill)
		if got := single.Phase(); got != telemetry.PhaseBackfill {
			t.Fatalf("single after BACKFILL Phase = %q, want %q", got, telemetry.PhaseBackfill)
		}
		single.setPairPhase(0, telemetry.PhaseStreamingCDC)
		if got := single.Phase(); got != telemetry.PhaseStreamingCDC {
			t.Fatalf("single after STREAMING_CDC Phase = %q, want %q", got, telemetry.PhaseStreamingCDC)
		}
	})

	t.Run("SetPairIndex_multi_pair_StartReplication", func(t *testing.T) {
		tmpDir := t.TempDir()
		log := newDiscardLogger()
		cfg := newBaseTestConfig(2)
		mig := NewMigrator(cfg, log)
		mig.CheckpointDir = tmpDir

		runCtx, cancel := context.WithCancel(t.Context())
		pair0CDCReady := make(chan struct{})
		pair1InBackfill := make(chan struct{})
		pair1AllowFinish := make(chan struct{})
		pair1CDCReady := make(chan struct{})
		var p0CDCOnce, p1BFOnce, p1AllowOnce, p1CDCOnce sync.Once
		allowPair1Finish := func() { p1AllowOnce.Do(func() { close(pair1AllowFinish) }) }

		newPair := func(pairIdx int) (*db.MongoDB, *db.MongoDB) {
			t.Helper()
			srcDBName := cfg.DatabasePairs[pairIdx].Source.Database
			dstDBName := cfg.DatabasePairs[pairIdx].Target.Database
			return newMockDBPairNamed(t, srcDBName, dstDBName,
				func(ctx context.Context, cmdName string, _ bson.Raw, _ int) bson.D {
					switch cmdName {
					case "count":
						return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int32(1)}}
					case "find":
						if pairIdx == 1 {
							p1BFOnce.Do(func() { close(pair1InBackfill) })
							select {
							case <-pair1AllowFinish:
							case <-ctx.Done():
								return nil
							}
						}
						return mockFirstBatchCursor(srcDBName+".items", []bson.D{{{Key: "_id", Value: "doc_1"}}})
					case "aggregate":
						return changeStreamOpenResp(srcDBName)
					case "getMore":
						if pairIdx == 0 {
							p0CDCOnce.Do(func() { close(pair0CDCReady) })
						} else {
							p1CDCOnce.Do(func() { close(pair1CDCReady) })
						}
						<-ctx.Done()
						return nil
					default:
						return bson.D{{Key: "ok", Value: 1}}
					}
				},
				func(_ context.Context, cmdName string, _ bson.Raw, docSeqLen int) bson.D {
					if cmdName == "insert" || cmdName == "update" {
						return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int32(docSeqLen)}}
					}
					return bson.D{{Key: "ok", Value: 1}}
				},
			)
		}

		src0, dst0 := newPair(0)
		src1, dst1 := newPair(1)
		var repWG sync.WaitGroup
		t.Cleanup(func() {
			cancel()
			allowPair1Finish()
			repWG.Wait()
		})

		errCh := make(chan error, 2)
		startPair := func(idx int, srcDB, dstDB *db.MongoDB) {
			srcName, dstName := cfg.DatabasePairs[idx].Source.Database, cfg.DatabasePairs[idx].Target.Database
			r := NewClientLevelReplicator(srcDB, dstDB, cfg, log)
			r.SetPairIndex(idx)
			r.AddCollection(srcName, dstName, config.CollectionConfig{SourceCollection: "items", TargetCollection: "items"})
			repWG.Add(1)
			go func() {
				defer repWG.Done()
				errCh <- r.StartReplication(
					runCtx, nil, filepath.Join(tmpDir, srcName+"-resume.json"),
					nil, filepath.Join(tmpDir, srcName+"-init.json"),
					cfg.DatabasePairs[idx], false, nil, mig,
				)
			}()
		}

		startPair(0, src0, dst0)
		select {
		case <-pair0CDCReady:
		case err := <-errCh:
			t.Fatalf("pair 0 exited prematurely: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for pair 0 CDC")
		}
		if got := mig.Phase(); got != telemetry.PhaseBackfill {
			t.Fatalf("with pair0 CDC and pair1 STARTING: Phase = %q, want %q", got, telemetry.PhaseBackfill)
		}

		startPair(1, src1, dst1)
		select {
		case <-pair1InBackfill:
		case err := <-errCh:
			t.Fatalf("pair 1 exited prematurely: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for pair 1 backfill")
		}
		if got := mig.Phase(); got != telemetry.PhaseBackfill {
			t.Fatalf("with pair0 CDC and pair1 BACKFILL: Phase = %q, want %q", got, telemetry.PhaseBackfill)
		}

		allowPair1Finish()
		select {
		case <-pair1CDCReady:
		case err := <-errCh:
			t.Fatalf("pair 1 exited prematurely before CDC: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for pair 1 CDC")
		}
		if !pollCondition(5*time.Second, func() bool { return mig.Phase() == telemetry.PhaseStreamingCDC }) {
			t.Fatalf("Phase = %q, want %q after both pairs entered CDC", mig.Phase(), telemetry.PhaseStreamingCDC)
		}

		cancel()
		for range 2 {
			if err := <-errCh; err != nil {
				t.Fatalf("StartReplication returned unexpected error: %v", err)
			}
		}
		if got := mig.FinalizePhase(telemetry.PhaseDone); got != telemetry.PhaseDone {
			t.Fatalf("FinalizePhase(DONE) = %q, want %q", got, telemetry.PhaseDone)
		}
	})
}

func TestMigratorPhaseIndexOnly(t *testing.T) {
	newOKPair := func(t *testing.T) (*db.MongoDB, *db.MongoDB) {
		t.Helper()
		return newMockDBPair(t,
			func(_ context.Context, cmdName string, _ bson.Raw, _ int) bson.D {
				if cmdName == "aggregate" {
					return changeStreamOpenResp("src")
				}
				return bson.D{{Key: "ok", Value: 1}}
			},
			func(_ context.Context, _ string, _ bson.Raw, _ int) bson.D { return bson.D{{Key: "ok", Value: 1}} },
		)
	}

	t.Run("backfillDatabasePair_IndexOnly", func(t *testing.T) {
		colls := []config.CollectionConfig{{SourceCollection: "items", TargetCollection: "items"}}
		for _, syncAll := range []bool{false, true} {
			cfg := newBaseTestConfig(1)
			cfg.DatabasePairs[0].Target.IndexOnly = true
			cfg.DatabasePairs[0].Target.SyncAllIndexes = syncAll
			mig := NewMigrator(cfg, newDiscardLogger())
			srcDB, dstDB := newOKPair(t)
			if err := mig.backfillDatabasePair(t.Context(), srcDB, dstDB, cfg.DatabasePairs[0], 0, colls, nil); err != nil {
				t.Fatalf("backfillDatabasePair(IndexOnly, syncAll=%v) failed: %v", syncAll, err)
			}
			if got := mig.Phase(); got != telemetry.PhaseStarting {
				t.Fatalf("Phase = %q, want %q before finalize", got, telemetry.PhaseStarting)
			}
			if got := mig.FinalizePhase(telemetry.PhaseDone); got != telemetry.PhaseDone {
				t.Fatalf("FinalizePhase = %q, want %q", got, telemetry.PhaseDone)
			}
		}
	})

	t.Run("StartReplication_IndexOnly_exits", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			syncAll  bool
			resumed  bool
			hasToken bool
		}{
			{name: "no_indexes_initial"},
			{name: "with_indexes_initial", syncAll: true},
			{name: "resumed_completed_state", syncAll: true, resumed: true, hasToken: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				tmpDir := t.TempDir()
				log := newDiscardLogger()
				cfg := newBaseTestConfig(1)
				cfg.DatabasePairs[0].Target.IndexOnly = true
				cfg.DatabasePairs[0].Target.SyncAllIndexes = tc.syncAll
				mig := NewMigrator(cfg, log)
				mig.CheckpointDir = tmpDir

				srcDB, dstDB := newOKPair(t)
				r := NewClientLevelReplicator(srcDB, dstDB, cfg, log)
				r.SetPairIndex(0)
				r.AddCollection("src", "dst", config.CollectionConfig{SourceCollection: "items", TargetCollection: "items"})

				var initState *InitialMigrationState
				var resumeTok any
				if tc.resumed {
					initState = &InitialMigrationState{Status: StatusCompleted}
				}
				if tc.hasToken {
					resumeTok = bson.M{"_data": "tok"}
				}

				if err := r.StartReplication(
					t.Context(), resumeTok, filepath.Join(tmpDir, "resumeToken-global.json"),
					initState, filepath.Join(tmpDir, "initialMigrationState-global.json"),
					cfg.DatabasePairs[0], false, nil, mig,
				); err != nil {
					t.Fatalf("StartReplication failed: %v", err)
				}
				if got := mig.Phase(); got != telemetry.PhaseStarting {
					t.Fatalf("Phase = %q, want %q before finalize", got, telemetry.PhaseStarting)
				}
				if got := mig.FinalizePhase(telemetry.PhaseDone); got != telemetry.PhaseDone {
					t.Fatalf("FinalizePhase = %q, want %q", got, telemetry.PhaseDone)
				}
			})
		}
	})

	t.Run("multi_pair_IndexOnly_and_mixed", func(t *testing.T) {
		allIdx := NewMigrator(newBaseTestConfig(2), newDiscardLogger())
		allIdx.markPairDone(0)
		allIdx.markPairDone(1)
		if got := allIdx.Phase(); got != telemetry.PhaseStarting {
			t.Fatalf("all IndexOnly Phase = %q, want %q", got, telemetry.PhaseStarting)
		}
		if got := allIdx.FinalizePhase(telemetry.PhaseDone); got != telemetry.PhaseDone {
			t.Fatalf("all IndexOnly FinalizePhase = %q, want %q", got, telemetry.PhaseDone)
		}

		mixed := NewMigrator(newBaseTestConfig(2), newDiscardLogger())
		mixed.markPairDone(0)
		if got := mixed.Phase(); got != telemetry.PhaseStarting {
			t.Fatalf("mixed after pair0 done Phase = %q, want %q", got, telemetry.PhaseStarting)
		}
		mixed.setPairPhase(1, telemetry.PhaseBackfill)
		if got := mixed.Phase(); got != telemetry.PhaseBackfill {
			t.Fatalf("mixed after pair1 BACKFILL Phase = %q, want %q", got, telemetry.PhaseBackfill)
		}
		mixed.setPairPhase(1, telemetry.PhaseStreamingCDC)
		if got := mixed.Phase(); got != telemetry.PhaseStreamingCDC {
			t.Fatalf("mixed after pair1 STREAMING_CDC Phase = %q, want %q", got, telemetry.PhaseStreamingCDC)
		}
	})
}

func TestMigratorPhaseAbsorbingPrecedenceAndConcurrency(t *testing.T) {
	t.Run("nil_and_zero_value_safety", func(t *testing.T) {
		var nilMig *Migrator
		if got := nilMig.Phase(); got != telemetry.PhaseStarting {
			t.Errorf("nil.Phase() = %q, want %q", got, telemetry.PhaseStarting)
		}
		nilMig.MarkDraining()
		nilMig.RecordFailure()
		nilMig.registerPairStats(0, nil, nil)
		nilMig.setPairPhase(0, telemetry.PhaseBackfill)
		nilMig.markPairDone(0)
		if diff := cmp.Diff(telemetry.RawCounters{Phase: telemetry.PhaseStarting}, nilMig.CollectRawCounters()); diff != "" {
			t.Errorf("nil.CollectRawCounters() mismatch (-want +got):\n%s", diff)
		}
		if got := nilMig.FinalizePhase(telemetry.PhaseDone); got != telemetry.PhaseDone {
			t.Errorf("nil.FinalizePhase(DONE) = %q, want %q", got, telemetry.PhaseDone)
		}

		zeroMig := &Migrator{}
		if diff := cmp.Diff(telemetry.RawCounters{Phase: telemetry.PhaseStarting}, zeroMig.CollectRawCounters()); diff != "" {
			t.Errorf("zero.CollectRawCounters() mismatch (-want +got):\n%s", diff)
		}
		zeroMig.setPairPhase(0, telemetry.PhaseBackfill)
		if got := zeroMig.Phase(); got != telemetry.PhaseBackfill {
			t.Errorf("zero.Phase() after BACKFILL = %q, want %q", got, telemetry.PhaseBackfill)
		}
		zeroMig.MarkDraining()
		if got := zeroMig.Phase(); got != telemetry.PhaseDraining {
			t.Errorf("zero.Phase() after MarkDraining = %q, want %q", got, telemetry.PhaseDraining)
		}
	})

	for _, tc := range []struct {
		name              string
		preDraining       bool
		preFailure        bool
		wantPreFinalize   telemetry.Phase
		finalizeCandidate telemetry.Phase
		secondFinalize    telemetry.Phase
		wantPhase         telemetry.Phase
	}{
		{name: "failure_beats_draining_and_done", preDraining: true, preFailure: true, wantPreFinalize: telemetry.PhaseFailed, finalizeCandidate: telemetry.PhaseDone, secondFinalize: telemetry.PhaseDone, wantPhase: telemetry.PhaseFailed},
		{name: "interrupted_absorbs_post_finalize_mutators", preDraining: true, wantPreFinalize: telemetry.PhaseDraining, finalizeCandidate: telemetry.PhaseInterrupted, secondFinalize: telemetry.PhaseFailed, wantPhase: telemetry.PhaseInterrupted},
		{name: "done_absorbs_post_finalize_mutators", wantPreFinalize: telemetry.PhaseStarting, finalizeCandidate: telemetry.PhaseDone, secondFinalize: telemetry.PhaseInterrupted, wantPhase: telemetry.PhaseDone},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := NewMigrator(newBaseTestConfig(1), newDiscardLogger())
			if tc.preDraining {
				m.MarkDraining()
			}
			if tc.preFailure {
				m.RecordFailure()
			}
			if got := m.Phase(); got != tc.wantPreFinalize {
				t.Errorf("pre-finalize Phase() = %q, want %q", got, tc.wantPreFinalize)
			}
			if got := m.FinalizePhase(tc.finalizeCandidate); got != tc.wantPhase {
				t.Fatalf("FinalizePhase(%q) = %q, want %q", tc.finalizeCandidate, got, tc.wantPhase)
			}
			m.RecordFailure()
			m.MarkDraining()
			m.setPairPhase(0, telemetry.PhaseBackfill)
			m.markPairDone(0)
			if got := m.FinalizePhase(tc.secondFinalize); got != tc.wantPhase {
				t.Errorf("post-finalize FinalizePhase(%q) = %q, want %q", tc.secondFinalize, got, tc.wantPhase)
			}
			if got := m.Phase(); got != tc.wantPhase {
				t.Errorf("post-finalize Phase() = %q, want %q", got, tc.wantPhase)
			}
		})
	}

	t.Run("concurrent_race_stress", func(t *testing.T) {
		log := newDiscardLogger()
		m := NewMigrator(newBaseTestConfig(4), log)
		inc := NewIncrementalStatsManager(log, time.Hour, false)
		bf := NewBackfillStatsManager(log, time.Hour, inc)
		m.registerPairStats(0, bf, inc)

		var wg sync.WaitGroup
		for i := range 8 {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for j := range 50 {
					pairIdx := (id + j) % 4
					switch j % 6 {
					case 0:
						m.setPairPhase(pairIdx, telemetry.PhaseBackfill)
					case 1:
						m.setPairPhase(pairIdx, telemetry.PhaseStreamingCDC)
					case 2:
						m.markPairDone(pairIdx)
					case 3:
						m.MarkDraining()
					case 4:
						bf.RecordRead(time.Millisecond, 64)
						inc.IncrementEventsWorkerReceived("insert")
					case 5:
						_ = m.Phase()
						_ = m.CollectRawCounters()
					}
					if j == 40 && id == 0 {
						m.FinalizePhase(telemetry.PhaseDone)
					}
				}
			}(i)
		}
		wg.Wait()

		final := m.FinalizePhase(telemetry.PhaseFailed)
		if final != telemetry.PhaseDone && final != telemetry.PhaseInterrupted && final != telemetry.PhaseFailed {
			t.Fatalf("unexpected finalized phase: %q", final)
		}
	})
}

func TestMigratorPairErrorPhaseHandling(t *testing.T) {
	injectedErr := errors.New("injected pair error without context wrap")
	for _, tc := range []struct {
		name           string
		mode           config.Mode
		cancelCtx      bool
		wantErr        error
		wantPhase      telemetry.Phase
		finalizeInput  telemetry.Phase
		wantFinalPhase telemetry.Phase
	}{
		{name: "backfill_only_propagates_pair_error", mode: config.ModeBackfillOnly, wantErr: injectedErr, wantPhase: telemetry.PhaseFailed, finalizeInput: telemetry.PhaseDone, wantFinalPhase: telemetry.PhaseFailed},
		{name: "retry_dlq_propagates_pair_error", mode: config.ModeRetryDLQ, wantErr: injectedErr, wantPhase: telemetry.PhaseFailed, finalizeInput: telemetry.PhaseDone, wantFinalPhase: telemetry.PhaseFailed},
		{name: "cdc_only_propagates_pair_error", mode: config.ModeCDCOnly, wantErr: injectedErr, wantPhase: telemetry.PhaseFailed, finalizeInput: telemetry.PhaseDone, wantFinalPhase: telemetry.PhaseFailed},
		{name: "backfill_and_cdc_propagates_pair_error", mode: config.ModeBackfillAndCDC, wantErr: injectedErr, wantPhase: telemetry.PhaseFailed, finalizeInput: telemetry.PhaseDone, wantFinalPhase: telemetry.PhaseFailed},
		{name: "canceled_ctx_non_wrapping_backfill_only", mode: config.ModeBackfillOnly, cancelCtx: true, wantErr: context.Canceled, wantPhase: telemetry.PhaseDraining, finalizeInput: telemetry.PhaseInterrupted, wantFinalPhase: telemetry.PhaseInterrupted},
		{name: "canceled_ctx_non_wrapping_retry_dlq", mode: config.ModeRetryDLQ, cancelCtx: true, wantPhase: telemetry.PhaseDraining, finalizeInput: telemetry.PhaseInterrupted, wantFinalPhase: telemetry.PhaseInterrupted},
		{name: "canceled_ctx_non_wrapping_cdc_only", mode: config.ModeCDCOnly, cancelCtx: true, wantPhase: telemetry.PhaseDraining, finalizeInput: telemetry.PhaseInterrupted, wantFinalPhase: telemetry.PhaseInterrupted},
		{name: "canceled_ctx_non_wrapping_backfill_and_cdc", mode: config.ModeBackfillAndCDC, cancelCtx: true, wantPhase: telemetry.PhaseDraining, finalizeInput: telemetry.PhaseInterrupted, wantFinalPhase: telemetry.PhaseInterrupted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Chdir(t.TempDir())
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			m := NewMigrator(newBaseTestConfig(1), newDiscardLogger())
			m.processPairFn = func(context.Context, config.DatabasePair, int, config.Mode) error {
				if tc.cancelCtx {
					m.MarkDraining()
					cancel()
				}
				return injectedErr
			}

			err := m.Start(ctx, tc.mode)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("Start(%s) error = %v, want %v", tc.mode, err, tc.wantErr)
				}
			} else if err != nil {
				t.Fatalf("Start(%s) error = %v, want nil", tc.mode, err)
			}
			if got := m.Phase(); got != tc.wantPhase {
				t.Errorf("Phase() = %q, want %q", got, tc.wantPhase)
			}
			if got := m.FinalizePhase(tc.finalizeInput); got != tc.wantFinalPhase {
				t.Errorf("FinalizePhase(%q) = %q, want %q", tc.finalizeInput, got, tc.wantFinalPhase)
			}
		})
	}
}

func TestMigratorSequentialMultiPairErrorAggregation(t *testing.T) {
	errPair0 := errors.New("pair 0 fatal error")
	errPair1 := errors.New("pair 1 fatal error")

	cases := []struct {
		name          string
		pairs         int
		pair1Fn       func(context.CancelFunc) error
		wantErrs      []error
		forbidCancel  bool
		finalizeInput telemetry.Phase
	}{
		{
			name:          "both_pairs_fail",
			pairs:         2,
			pair1Fn:       func(context.CancelFunc) error { return errPair1 },
			wantErrs:      []error{errPair0, errPair1},
			finalizeInput: telemetry.PhaseDone,
		},
		{
			name:          "pair0_fails_pair1_succeeds",
			pairs:         2,
			pair1Fn:       func(context.CancelFunc) error { return nil },
			wantErrs:      []error{errPair0},
			finalizeInput: telemetry.PhaseDone,
		},
		{
			name:          "pair0_fails_pair1_cancels_ctx",
			pairs:         3,
			pair1Fn:       func(cancel context.CancelFunc) error { cancel(); return errors.New("interrupted on pair 1") },
			wantErrs:      []error{errPair0},
			forbidCancel:  true,
			finalizeInput: telemetry.PhaseInterrupted,
		},
	}

	for _, mode := range []config.Mode{config.ModeBackfillOnly, config.ModeRetryDLQ} {
		for _, tc := range cases {
			t.Run(string(mode)+"/"+tc.name, func(t *testing.T) {
				t.Chdir(t.TempDir())
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()

				m := NewMigrator(newBaseTestConfig(tc.pairs), newDiscardLogger())
				var attempted []int
				m.processPairFn = func(_ context.Context, _ config.DatabasePair, idx int, _ config.Mode) error {
					attempted = append(attempted, idx)
					if idx == 0 {
						return errPair0
					}
					return tc.pair1Fn(cancel)
				}

				err := m.Start(ctx, mode)
				for _, wantErr := range tc.wantErrs {
					if !errors.Is(err, wantErr) {
						t.Fatalf("Start(%s) error = %v, want error wrapping %v", mode, err, wantErr)
					}
				}
				if tc.forbidCancel && errors.Is(err, context.Canceled) {
					t.Errorf("Start(%s) error = %v, must not wrap context.Canceled after prior pair failure", mode, err)
				}
				if diff := cmp.Diff([]int{0, 1}, attempted); diff != "" {
					t.Errorf("attempted pair indices mismatch (-want +got):\n%s", diff)
				}
				if got := m.FinalizePhase(tc.finalizeInput); got != telemetry.PhaseFailed {
					t.Errorf("FinalizePhase(%q) = %q, want %q", tc.finalizeInput, got, telemetry.PhaseFailed)
				}
			})
		}
	}
}

func TestMigratorConcurrentSiblingCancellation(t *testing.T) {
	errPair0 := errors.New("pair 0 fatal stream error")

	for _, mode := range []config.Mode{config.ModeCDCOnly, config.ModeBackfillAndCDC} {
		t.Run(string(mode), func(t *testing.T) {
			t.Chdir(t.TempDir())
			m := NewMigrator(newBaseTestConfig(2), newDiscardLogger())

			pair1Started := make(chan struct{})
			gate := newTestGate(t)

			m.processPairFn = func(pairCtx context.Context, _ config.DatabasePair, idx int, _ config.Mode) error {
				if idx == 0 {
					<-pair1Started
					return errPair0
				}
				close(pair1Started)
				<-pairCtx.Done()
				gate.enter()
				return errors.New("pair 1 non-wrapping teardown error")
			}

			startDone := make(chan error, 1)
			finished := make(chan struct{})
			go func() {
				defer close(finished)
				startDone <- m.Start(t.Context(), mode)
			}()
			t.Cleanup(func() {
				gate.release()
				waitSignal(t, finished, "Start goroutine exit")
			})

			gate.waitEntered(t)

			select {
			case err := <-startDone:
				t.Fatalf("Start(%s) returned prematurely (%v) before sibling pair finished", mode, err)
			default:
			}

			gate.release()
			startErr := waitErr(t, startDone, "Start to return after sibling finished")

			if !errors.Is(startErr, errPair0) {
				t.Fatalf("Start(%s) error = %v, want error wrapping %v", mode, startErr, errPair0)
			}
			if got := m.Phase(); got != telemetry.PhaseFailed {
				t.Errorf("Phase() = %q, want %q", got, telemetry.PhaseFailed)
			}
			if got := m.FinalizePhase(telemetry.PhaseDone); got != telemetry.PhaseFailed {
				t.Errorf("FinalizePhase(DONE) = %q, want %q", got, telemetry.PhaseFailed)
			}
		})
	}
}

func TestBackfillDatabasePairCollectionErrorRecordsFailure(t *testing.T) {
	t.Chdir(t.TempDir())
	cfg := newBaseTestConfig(1)
	colls := []config.CollectionConfig{{SourceCollection: "items", TargetCollection: "items"}}
	srcDB, dstDB := newMockDBPair(t,
		func(_ context.Context, cmdName string, _ bson.Raw, _ int) bson.D {
			switch cmdName {
			case "count":
				return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int32(1)}}
			case "find", "aggregate":
				return mockCommandError(99, "CommandFailed", "injected read error")
			default:
				return bson.D{{Key: "ok", Value: 1}}
			}
		},
		nil,
	)

	m := NewMigrator(cfg, newDiscardLogger())
	if err := m.backfillDatabasePair(t.Context(), srcDB, dstDB, cfg.DatabasePairs[0], 0, colls, nil); err == nil {
		t.Fatal("backfillDatabasePair() error = nil, want collection failure")
	}
	if got := m.Phase(); got != telemetry.PhaseFailed {
		t.Errorf("Phase() = %q, want %q", got, telemetry.PhaseFailed)
	}
	if got := m.FinalizePhase(telemetry.PhaseDone); got != telemetry.PhaseFailed {
		t.Errorf("FinalizePhase(DONE) = %q, want %q", got, telemetry.PhaseFailed)
	}
}

func TestMigratorLiveReplicationDLQWiringAndCollections(t *testing.T) {
	t.Chdir(t.TempDir())
	log := newDiscardLogger()
	cfg := newBaseTestConfig(1)
	srcDB, dstDB := newMockDBPair(t,
		func(_ context.Context, cmdName string, _ bson.Raw, _ int) bson.D {
			switch cmdName {
			case "listCollections":
				return mockFirstBatchCursor("src.$cmd.listCollections", []bson.D{{{Key: "name", Value: "items"}}})
			case "aggregate":
				return mockCommandError(99, "CommandFailed", "injected change stream error")
			default:
				return bson.D{{Key: "ok", Value: 1}}
			}
		},
		nil,
	)

	m := NewMigrator(cfg, log)
	colls, err := m.getCollectionsToProcess(t.Context(), srcDB, nil)
	if err != nil {
		t.Fatalf("getCollectionsToProcess() error = %v", err)
	}
	wantColls := []config.CollectionConfig{{SourceCollection: "items", TargetCollection: "items"}}
	if diff := cmp.Diff(wantColls, colls); diff != "" {
		t.Fatalf("getCollectionsToProcess() mismatch (-want +got):\n%s", diff)
	}

	inc, bf := m.newPairStatsManagers(config.ModeBackfillAndCDC, cfg.DatabasePairs[0], time.Hour)
	err = m.startClientLevelReplication(t.Context(), srcDB, dstDB, "src", "dst", colls, cfg.DatabasePairs[0], 0, true, inc, bf)
	if err == nil {
		t.Fatal("startClientLevelReplication() error = nil, want change stream error")
	}
	if inc.DLQ() == nil || bf.DLQ() == nil {
		t.Errorf("expected startChangeStreamReplication to wire DLQ onto stats managers (inc=%v, bf=%v)", inc.DLQ(), bf.DLQ())
	}
}

func TestGetTargetCollectionsToProcess_AppliesExcludesAndRenames(t *testing.T) {
	log := newDiscardLogger()
	cfg := newBaseTestConfig(1)
	srcDB, _ := newMockDBPair(t,
		func(_ context.Context, cmdName string, _ bson.Raw, _ int) bson.D {
			if cmdName == "listCollections" {
				return mockFirstBatchCursor("src.$cmd.listCollections", []bson.D{
					{{Key: "name", Value: "customers"}},
					{{Key: "name", Value: "orders"}},
					{{Key: "name", Value: "tmp_exports"}},
				})
			}
			return bson.D{{Key: "ok", Value: 1}}
		},
		nil,
	)

	m := NewMigrator(cfg, log)
	target := config.TargetConfig{
		ExcludeCollections: []string{"tmp_exports"},
		RenameCollections:  map[string]string{"customers": "app_customers"},
	}
	colls, err := m.getTargetCollectionsToProcess(t.Context(), srcDB, target)
	if err != nil {
		t.Fatalf("getTargetCollectionsToProcess() error = %v", err)
	}
	want := []config.CollectionConfig{
		{SourceCollection: "customers", TargetCollection: "app_customers"},
		{SourceCollection: "orders", TargetCollection: "orders"},
	}
	if diff := cmp.Diff(want, colls); diff != "" {
		t.Fatalf("getTargetCollectionsToProcess() mismatch (-want +got):\n%s", diff)
	}
}

func TestStartChangeStreamReplicationFailsFastOnDLQWriterError(t *testing.T) {
	t.Chdir(t.TempDir())
	if err := SaveInitialMigrationState("initialMigrationState-global.json", StatusCompleted, 0); err != nil {
		t.Fatalf("SaveInitialMigrationState() error = %v", err)
	}
	if err := os.Mkdir("dlq-global.jsonl", 0o700); err != nil {
		t.Fatalf("os.Mkdir(dlq-global.jsonl) error = %v", err)
	}

	cfg := newBaseTestConfig(1)
	m := NewMigrator(cfg, newDiscardLogger())
	srcDB, dstDB := newMockDBPair(t,
		func(_ context.Context, cmdName string, _ bson.Raw, _ int) bson.D {
			t.Errorf("unexpected source command %q; expected fail-fast before replication starts", cmdName)
			return bson.D{{Key: "ok", Value: 1}}
		},
		nil,
	)

	inc, bf := m.newPairStatsManagers(config.ModeBackfillAndCDC, cfg.DatabasePairs[0], time.Hour)
	colls := []config.CollectionConfig{{SourceCollection: "items", TargetCollection: "items"}}
	err := m.startChangeStreamReplication(t.Context(), srcDB, dstDB, "src0", "dst0", colls, cfg.DatabasePairs[0], 0, false, inc, bf)
	if err == nil {
		t.Fatal("startChangeStreamReplication() error = nil, want non-nil DLQ writer error")
	}
	if !strings.Contains(err.Error(), "failed to create DLQ writer") {
		t.Errorf("startChangeStreamReplication() error = %v, want substring %q", err, "failed to create DLQ writer")
	}
	if inc.DLQ() != nil || bf.DLQ() != nil {
		t.Errorf("expected stats managers DLQ to remain nil on NewDLQWriter failure, got inc=%v bf=%v", inc.DLQ(), bf.DLQ())
	}
}
