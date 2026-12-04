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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/telemetry"
	"github.com/google/go-cmp/cmp"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/event"
	"go.mongodb.org/mongo-driver/mongo"
)

type blockingCountDLQ struct {
	mockDLQ
	enteredOnce sync.Once
	releaseOnce sync.Once
	entered     chan struct{}
	release     chan struct{}
	completed   atomic.Bool
}

func newBlockingCountDLQ() *blockingCountDLQ {
	return &blockingCountDLQ{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
}

func (d *blockingCountDLQ) Count() int64 {
	d.enteredOnce.Do(func() { close(d.entered) })
	<-d.release
	d.completed.Store(true)
	return 0
}

func (d *blockingCountDLQ) unblock() {
	d.releaseOnce.Do(func() { close(d.release) })
}

func TestBackfillStatsManagerLifecycleNoPoolCounterTheft(t *testing.T) {
	t.Run("newPairStatsManagers_modes", func(t *testing.T) {
		m := NewMigrator(&config.Config{}, newDiscardLogger())
		idxOnly := config.DatabasePair{Target: config.TargetConfig{IndexOnly: true}}

		for _, tc := range []struct {
			name   string
			mode   config.Mode
			pair   config.DatabasePair
			wantBF bool
		}{
			{name: "cdc_only", mode: config.ModeCDCOnly, wantBF: false},
			{name: "backfill_only_index_only", mode: config.ModeBackfillOnly, pair: idxOnly, wantBF: false},
			{name: "backfill_and_cdc_index_only", mode: config.ModeBackfillAndCDC, pair: idxOnly, wantBF: false},
			{name: "backfill_only", mode: config.ModeBackfillOnly, wantBF: true},
			{name: "backfill_and_cdc", mode: config.ModeBackfillAndCDC, wantBF: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				inc, bf := m.newPairStatsManagers(tc.mode, tc.pair, 10*time.Millisecond)
				if inc == nil {
					t.Fatal("newPairStatsManagers() returned nil IncrementalStatsManager")
				}
				if gotBF := bf != nil; gotBF != tc.wantBF {
					t.Fatalf("newPairStatsManagers() bf non-nil = %v, want %v", gotBF, tc.wantBF)
				}
				if bf != nil && bf.stopped.Load() {
					t.Error("new BackfillStatsManager unexpectedly marked stopped")
				}
			})
		}
	})

	t.Run("stop_blocks_non_final_report_but_allows_final", func(t *testing.T) {
		log, logBuf := newBufferedLogger()
		incStats := NewIncrementalStatsManager(log, time.Hour, false)
		wantPool := poolCounts{SrcOpened: 7, SrcSucceeded: 11, DstOpened: 7, DstSucceeded: 11}
		seedPoolStats(incStats, wantPool)

		bfStats := NewBackfillStatsManager(log, 5*time.Millisecond, incStats)
		bfStats.Stop()
		bfStats.ReportStats(false)

		if logBuf.Len() != 0 {
			t.Errorf("ReportStats(false) after Stop() logged unexpectedly:\n%s", logBuf.String())
		}
		if diff := cmp.Diff(wantPool, poolStatsSnapshot(incStats)); diff != "" {
			t.Errorf("pool counters modified (-want +got):\n%s", diff)
		}

		bfStats.ReportStats(true)
		if !strings.Contains(logBuf.String(), "Initial Backfill FINAL statistics summary") {
			t.Errorf("ReportStats(true) after Stop() missing FINAL summary, got:\n%s", logBuf.String())
		}
	})

	t.Run("stop_waits_for_in_flight_report_to_finish", func(t *testing.T) {
		log := newDiscardLogger()
		incStats := NewIncrementalStatsManager(log, time.Hour, false)
		bfStats := NewBackfillStatsManager(log, time.Hour, incStats)

		dlq := newBlockingCountDLQ()
		t.Cleanup(dlq.unblock)
		bfStats.SetDLQ(dlq)

		reportDone := make(chan struct{})
		go func() {
			defer close(reportDone)
			bfStats.ReportStats(false)
		}()

		select {
		case <-dlq.entered:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for ReportStats(false) to enter dlq.Count()")
		}

		var completedBeforeStop atomic.Bool
		stopDone := make(chan struct{})
		go func() {
			defer close(stopDone)
			bfStats.Stop()
			completedBeforeStop.Store(dlq.completed.Load())
		}()

		select {
		case <-stopDone:
			t.Fatal("Stop() returned prematurely while ReportStats(false) was still in flight")
		case <-time.After(30 * time.Millisecond):
		}

		dlq.unblock()
		select {
		case <-stopDone:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for Stop() to return after releasing ReportStats(false)")
		}
		select {
		case <-reportDone:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for ReportStats(false) to exit")
		}

		if !completedBeforeStop.Load() {
			t.Error("Stop() returned before in-flight ReportStats(false) completed")
		}
	})

	t.Run("restart_after_stop_emits_periodic_stats_without_stale_pool_theft", func(t *testing.T) {
		log, logBuf := newBufferedLogger()
		incStats := NewIncrementalStatsManager(log, time.Hour, false)
		bfStats := NewBackfillStatsManager(log, 5*time.Millisecond, incStats)

		// First run: emit periodic stats, then stop and cancel ctx1.
		ctx1, cancel1 := context.WithCancel(t.Context())
		defer cancel1()
		bfStats.Start(ctx1)
		if !pollCondition(2*time.Second, func() bool {
			return strings.Count(logBuf.String(), "Initial Backfill statistics") >= 1
		}) {
			t.Fatalf("first run did not emit periodic backfill stats; logs:\n%s", logBuf.String())
		}
		bfStats.Stop()
		cancel1()

		// Starting with an already-canceled context must not clear stopped.
		bfStats.Start(ctx1)
		if !bfStats.stopped.Load() {
			t.Fatal("Start(canceledCtx) unexpectedly cleared stopped flag")
		}

		// Second run: Start(ctx2) resets stopped and resumes periodic reporting.
		countBeforeRestart := strings.Count(logBuf.String(), "Initial Backfill statistics")
		ctx2, cancel2 := context.WithCancel(t.Context())
		defer cancel2()
		bfStats.Start(ctx2)
		if !pollCondition(2*time.Second, func() bool {
			return strings.Count(logBuf.String(), "Initial Backfill statistics") > countBeforeRestart
		}) {
			t.Fatalf("restarted run did not emit periodic backfill stats; logs:\n%s", logBuf.String())
		}

		// Stop + cancel2: no further non-final reports or pool-counter theft.
		bfStats.Stop()
		cancel2()
		wantPool := poolCounts{SrcOpened: 17, SrcSucceeded: 23, DstOpened: 17, DstSucceeded: 23}
		seedPoolStats(incStats, wantPool)
		lenAfterStop := logBuf.Len()

		bfStats.ReportStats(false)
		bfStats.reportStats(ctx1, false)
		time.Sleep(30 * time.Millisecond)

		if logBuf.Len() != lenAfterStop {
			t.Errorf("unexpected non-final output after Stop():\n%s", logBuf.String()[lenAfterStop:])
		}
		if diff := cmp.Diff(wantPool, poolStatsSnapshot(incStats)); diff != "" {
			t.Errorf("pool counters modified after Stop() (-want +got):\n%s", diff)
		}
		bfStats.ReportStats(true)
		if !strings.Contains(logBuf.String()[lenAfterStop:], "Initial Backfill FINAL statistics summary") {
			t.Errorf("ReportStats(true) after restart+Stop missing FINAL summary, got:\n%s", logBuf.String()[lenAfterStop:])
		}

		// Stale-run guard: while restarted (stopped == false), a delayed tick carrying
		// a canceled prior context (ctx1) must not log or steal pool counters.
		staleLog, staleBuf := newBufferedLogger()
		staleInc := NewIncrementalStatsManager(staleLog, time.Hour, false)
		staleBF := NewBackfillStatsManager(staleLog, time.Hour, staleInc)
		staleCtx2, staleCancel2 := context.WithCancel(t.Context())
		defer staleCancel2()
		staleBF.Stop()
		staleBF.Start(staleCtx2)
		if staleBF.stopped.Load() {
			t.Fatal("staleBF.Start(staleCtx2) left stopped=true")
		}
		wantStalePool := poolCounts{SrcOpened: 19, SrcSucceeded: 31, DstOpened: 19, DstSucceeded: 31}
		seedPoolStats(staleInc, wantStalePool)
		staleBF.reportStats(ctx1, false)
		if staleBuf.Len() != 0 {
			t.Errorf("stale ctx1 reportStats(false) logged while restarted:\n%s", staleBuf.String())
		}
		if diff := cmp.Diff(wantStalePool, poolStatsSnapshot(staleInc)); diff != "" {
			t.Errorf("pool counters modified by stale ctx1 tick (-want +got):\n%s", diff)
		}
		staleBF.Stop()
	})

	for _, tc := range []struct {
		name      string
		liveOnly  bool
		initState *InitialMigrationState
		indexOnly bool
		expectCDC bool
	}{
		{name: "cdc_only", liveOnly: true, initState: &InitialMigrationState{Status: StatusSkipped}, expectCDC: true},
		{name: "completed_initial", initState: &InitialMigrationState{Status: StatusCompleted}, expectCDC: true},
		{name: "index_only", indexOnly: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wantPool := poolCounts{SrcOpened: 5, SrcSucceeded: 9, DstOpened: 5, DstSucceeded: 9}
			h := newTestReplicatorHarness(t, replHarnessOpts{
				indexOnly: tc.indexOnly,
				seedPool:  wantPool,
			})
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			errCh := make(chan error, 1)
			go func() {
				errCh <- h.repl.StartReplication(
					ctx, h.resumeTok(tc.expectCDC), h.resumePath, tc.initState, h.initPath,
					h.pair, tc.liveOnly, nil, h.migrator,
				)
			}()

			if tc.expectCDC {
				h.waitCDCReady(t, errCh)
				time.Sleep(40 * time.Millisecond) // allow multiple 5ms bfStats ticks if erroneously started
				cancel()
			}
			if err := <-errCh; err != nil {
				t.Fatalf("StartReplication() = %v, want nil", err)
			}
			if !tc.expectCDC {
				time.Sleep(40 * time.Millisecond) // verify bfStats was not left ticking after IndexOnly returns
			}
			if strings.Contains(h.logBuf.String(), "Initial Backfill statistics") {
				t.Errorf("unexpected backfill stats log:\n%s", h.logBuf.String())
			}
			if diff := cmp.Diff(wantPool, poolStatsSnapshot(h.incStats)); diff != "" {
				t.Errorf("pool counters modified (-want +got):\n%s", diff)
			}
		})
	}

	t.Run("active_backfill_stops_before_cdc", func(t *testing.T) {
		scan := newScanCursorHandler("src", "items", []any{"doc_1", "doc_2"}, false, nil)
		wantPool := poolCounts{SrcOpened: 13, SrcSucceeded: 29, DstOpened: 13, DstSucceeded: 29}
		var changeStreamCalls atomic.Int32
		var stoppedBeforeCDC atomic.Bool

		h := newTestReplicatorHarness(t, replHarnessOpts{
			srcHandler: func(h *testReplicatorHarness) opMsgHandler {
				return func(ctx context.Context, cmdName string, cmd bson.Raw, docSeqLen int) bson.D {
					switch cmdName {
					case "aggregate":
						for _, stage := range parseMockPipeline(cmd) {
							for _, elem := range stage {
								if elem.Key == "$changeStream" {
									if changeStreamCalls.Add(1) == 2 {
										stoppedBeforeCDC.Store(h.bfStats.stopped.Load())
										seedPoolStats(h.incStats, wantPool)
									}
									return changeStreamOpenResp("src")
								}
							}
						}
					case "getMore":
						h.signalCDCReady()
						<-ctx.Done()
						return nil
					}
					return scan(ctx, cmdName, cmd, docSeqLen)
				}
			},
			dstHandler: func(_ context.Context, cmdName string, _ bson.Raw, docSeqLen int) bson.D {
				if cmdName == "insert" {
					return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int32(docSeqLen)}}
				}
				return bson.D{{Key: "ok", Value: 1}}
			},
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		errCh := make(chan error, 1)
		go func() {
			errCh <- h.repl.StartReplication(ctx, nil, h.resumePath, nil, h.initPath, h.pair, false, nil, h.migrator)
		}()

		h.waitCDCReady(t, errCh)
		time.Sleep(40 * time.Millisecond)
		cancel()
		if err := <-errCh; err != nil {
			t.Fatalf("StartReplication(active backfill) error = %v, want nil", err)
		}

		if got := changeStreamCalls.Load(); got != 2 {
			t.Errorf("changeStream aggregate calls = %d, want 2", got)
		}
		if !stoppedBeforeCDC.Load() {
			t.Error("bfStats.stopped was false when CDC change stream opened")
		}
		if !h.bfStats.stopped.Load() {
			t.Error("bfStats.stopped = false after active backfill completed")
		}
		if diff := cmp.Diff(wantPool, poolStatsSnapshot(h.incStats)); diff != "" {
			t.Errorf("pool counters modified (-want +got):\n%s", diff)
		}
		logs := h.logBuf.String()
		finalIdx := strings.Index(logs, "Initial Backfill FINAL statistics summary")
		if finalIdx < 0 {
			t.Fatalf("missing FINAL backfill stats summary in logs:\n%s", logs)
		}
		if strings.Contains(logs[finalIdx:], "Initial Backfill statistics") {
			t.Errorf("non-final backfill stats logged after FINAL summary:\n%s", logs[finalIdx:])
		}
	})
}

func TestBackfillDatabasePair(t *testing.T) {
	collections := []config.CollectionConfig{{SourceCollection: "items", TargetCollection: "items"}}

	t.Run("index_only_no_indexes_skips_backfill_and_stats", func(t *testing.T) {
		t.Chdir(t.TempDir())
		log, logBuf := newBufferedLogger()
		incStats := NewIncrementalStatsManager(log, time.Hour, false)
		wantPool := poolCounts{SrcOpened: 5, SrcSucceeded: 9, DstOpened: 5, DstSucceeded: 9}
		seedPoolStats(incStats, wantPool)
		bfStats := NewBackfillStatsManager(log, 5*time.Millisecond, incStats)
		t.Cleanup(bfStats.Stop)

		var dataCmdCalls atomic.Int32
		rejectData := func(_ context.Context, _ string, _ bson.Raw, _ int) bson.D {
			dataCmdCalls.Add(1)
			return bson.D{{Key: "ok", Value: 1}}
		}
		srcDB, dstDB := newMockDBPair(t, rejectData, rejectData)

		cfg := newBaseTestConfig(1)
		m := NewMigrator(cfg, log)
		m.CheckpointDir = t.TempDir()
		pair := config.DatabasePair{
			Source: config.SourceConfig{Database: "src"},
			Target: config.TargetConfig{Database: "dst", IndexOnly: true},
		}

		if err := m.backfillDatabasePair(t.Context(), srcDB, dstDB, pair, 0, collections, bfStats); err != nil {
			t.Fatalf("backfillDatabasePair(IndexOnly) = %v, want nil", err)
		}
		time.Sleep(30 * time.Millisecond) // allow multiple 5ms bfStats ticks if erroneously started

		if got := dataCmdCalls.Load(); got != 0 {
			t.Errorf("data commands issued = %d, want 0", got)
		}
		if strings.Contains(logBuf.String(), "Initial Backfill") {
			t.Errorf("unexpected backfill stats output:\n%s", logBuf.String())
		}
		if diff := cmp.Diff(wantPool, poolStatsSnapshot(incStats)); diff != "" {
			t.Errorf("pool counters modified (-want +got):\n%s", diff)
		}
	})

	t.Run("active_backfill_emits_final_summary_and_stops_stats", func(t *testing.T) {
		t.Chdir(t.TempDir())
		log, logBuf := newBufferedLogger()
		incStats := NewIncrementalStatsManager(log, time.Hour, false)
		bfStats := NewBackfillStatsManager(log, 5*time.Millisecond, incStats)
		t.Cleanup(bfStats.Stop)

		scan := newScanCursorHandler("src", "items", []any{"doc_1", "doc_2"}, false, nil)
		dstHandler := func(_ context.Context, cmdName string, _ bson.Raw, docSeqLen int) bson.D {
			if cmdName == "insert" {
				return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int32(docSeqLen)}}
			}
			return bson.D{{Key: "ok", Value: 1}}
		}
		srcDB, dstDB := newMockDBPair(t, scan, dstHandler)

		cfg := newBaseTestConfig(1)
		m := NewMigrator(cfg, log)
		m.CheckpointDir = t.TempDir()
		pair := config.DatabasePair{
			Source: config.SourceConfig{Database: "src"},
			Target: config.TargetConfig{Database: "dst"},
		}

		if err := m.backfillDatabasePair(t.Context(), srcDB, dstDB, pair, 0, collections, bfStats); err != nil {
			t.Fatalf("backfillDatabasePair(active) = %v, want nil", err)
		}

		c := bfStats.TelemetryCounters()
		if c.BytesRead <= 0 {
			t.Errorf("BytesRead = %d, want > 0", c.BytesRead)
		}
		got := c
		got.BytesRead = 0
		wantCounters := telemetry.BackfillCounters{TargetDocs: 2, DocsRead: 2, DocsApplied: 2, BatchesFlushed: 1}
		if diff := cmp.Diff(wantCounters, got); diff != "" {
			t.Errorf("TelemetryCounters() mismatch (-want +got):\n%s", diff)
		}

		logs := logBuf.String()
		finalIdx := strings.Index(logs, "Initial Backfill FINAL statistics summary")
		if finalIdx < 0 {
			t.Fatalf("missing FINAL backfill stats summary in logs:\n%s", logs)
		}
		if strings.Contains(logs[finalIdx:], "Initial Backfill statistics") {
			t.Errorf("non-final backfill stats logged after FINAL summary:\n%s", logs[finalIdx:])
		}

		// Verify BackfillStatsManager was left stopped with no post-stop pool-counter theft.
		wantPool := poolCounts{SrcOpened: 13, SrcSucceeded: 29, DstOpened: 13, DstSucceeded: 29}
		seedPoolStats(incStats, wantPool)
		lenAfterReturn := logBuf.Len()
		bfStats.ReportStats(false)
		time.Sleep(30 * time.Millisecond)

		if logBuf.Len() != lenAfterReturn {
			t.Errorf("unexpected non-final output after backfillDatabasePair returned:\n%s", logBuf.String()[lenAfterReturn:])
		}
		if diff := cmp.Diff(wantPool, poolStatsSnapshot(incStats)); diff != "" {
			t.Errorf("pool counters modified after backfillDatabasePair returned (-want +got):\n%s", diff)
		}
	})

	t.Run("nil_stats_manager_succeeds", func(t *testing.T) {
		t.Chdir(t.TempDir())
		var insertedDocs atomic.Int32
		scan := newScanCursorHandler("src", "items", []any{"doc_1", "doc_2"}, false, nil)
		dstHandler := func(_ context.Context, cmdName string, _ bson.Raw, docSeqLen int) bson.D {
			if cmdName == "insert" {
				insertedDocs.Add(int32(docSeqLen))
				return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int32(docSeqLen)}}
			}
			return bson.D{{Key: "ok", Value: 1}}
		}
		srcDB, dstDB := newMockDBPair(t, scan, dstHandler)

		cfg := newBaseTestConfig(1)
		m := NewMigrator(cfg, newDiscardLogger())
		m.CheckpointDir = t.TempDir()
		pair := config.DatabasePair{
			Source: config.SourceConfig{Database: "src"},
			Target: config.TargetConfig{Database: "dst"},
		}

		if err := m.backfillDatabasePair(t.Context(), srcDB, dstDB, pair, 0, collections, nil); err != nil {
			t.Fatalf("backfillDatabasePair(nil stats) = %v, want nil", err)
		}
		if got := insertedDocs.Load(); got != 2 {
			t.Errorf("inserted docs = %d, want 2", got)
		}
	})
}

func TestWriteBatchDuplicateAndProactiveSkipAccounting(t *testing.T) {
	writeConcernErr := bson.D{
		{Key: "code", Value: int32(64)},
		{Key: "codeName", Value: "WriteConcernFailed"},
		{Key: "errmsg", Value: "write concern failed"},
	}
	tests := []struct {
		name            string
		ids             []string
		existingIDs     []string
		insertReplies   []bson.D
		maxRetries      int
		wantSucceeded   int64
		wantFailed      int64
		wantInsertCalls int
		wantCounters    telemetry.BackfillCounters
	}{
		{
			name: "proactive_partial_skip_insert_succeeds", ids: []string{"doc-0", "doc-1", "doc-2"}, existingIDs: []string{"doc-0"},
			insertReplies: []bson.D{{{Key: "ok", Value: 1}, {Key: "n", Value: int32(2)}}},
			maxRetries:    1, wantSucceeded: 2, wantInsertCalls: 1,
			wantCounters: telemetry.BackfillCounters{DocsApplied: 2, DuplicatesSkipped: 1, BatchesFlushed: 1},
		},
		{
			name: "proactive_all_skipped", ids: []string{"doc-0", "doc-1", "doc-2"}, existingIDs: []string{"doc-0", "doc-1", "doc-2"},
			maxRetries: 1, wantCounters: telemetry.BackfillCounters{DuplicatesSkipped: 3},
		},
		{
			name: "proactive_duplicate_ids_empty_filtered_batch", ids: []string{"doc-0", "doc-0", "doc-1"}, existingIDs: []string{"doc-0", "doc-1"},
			maxRetries: 1, wantCounters: telemetry.BackfillCounters{DuplicatesSkipped: 3},
		},
		{
			name: "proactive_plus_partial_bulk_write_exception", ids: []string{"doc-0", "doc-1", "doc-2", "doc-3"}, existingIDs: []string{"doc-0"},
			insertReplies: []bson.D{
				writeErrorsReply(1, dupKeyWriteError(0), bson.D{{Key: "index", Value: int32(1)}, {Key: "code", Value: int32(2)}, {Key: "errmsg", Value: "simulated write error"}}),
				rejectedWriteReply(0, 0, "simulated insert failure"),
			},
			maxRetries: 1, wantSucceeded: 1, wantFailed: 1, wantInsertCalls: 2,
			wantCounters: telemetry.BackfillCounters{DocsApplied: 1, DocsFailed: 1, DuplicatesSkipped: 2, BatchesFlushed: 1, SequentialRetries: 1},
		},
		{
			name: "proactive_plus_transient_retry_all_duplicates", ids: []string{"doc-0", "doc-1", "doc-2"}, existingIDs: []string{"doc-0"},
			insertReplies: []bson.D{mockCommandError(112, "WriteConflict", "WriteConflict"), writeErrorsReply(1, dupKeyWriteError(0))},
			maxRetries:    1, wantSucceeded: 1, wantInsertCalls: 2,
			wantCounters: telemetry.BackfillCounters{DocsApplied: 1, DuplicatesSkipped: 2, BatchesFlushed: 1},
		},
		{
			name: "proactive_plus_transient_retry_write_concern_error_with_dup_write_errors", ids: []string{"doc-0", "doc-1", "doc-2", "doc-3"}, existingIDs: []string{"doc-0"},
			insertReplies: []bson.D{
				mockCommandError(112, "WriteConflict", "WriteConflict"),
				{{Key: "ok", Value: 1}, {Key: "n", Value: int32(2)}, {Key: "writeErrors", Value: bson.A{dupKeyWriteError(0)}}, {Key: "writeConcernError", Value: writeConcernErr}},
				writeErrorsReply(0, dupKeyWriteError(0)),
				{{Key: "ok", Value: 1}, {Key: "n", Value: int32(1)}},
				rejectedWriteReply(0, 0, "individual insert rejected"),
			},
			maxRetries: 1, wantSucceeded: 1, wantFailed: 1, wantInsertCalls: 5,
			wantCounters: telemetry.BackfillCounters{DocsApplied: 1, DocsFailed: 1, DuplicatesSkipped: 2, BatchesFlushed: 1, SequentialRetries: 3},
		},
		{
			name: "proactive_plus_transient_retry_write_concern_error_empty_write_errors", ids: []string{"doc-0", "doc-1", "doc-2"}, existingIDs: []string{"doc-0"},
			insertReplies: []bson.D{
				mockCommandError(112, "WriteConflict", "WriteConflict"),
				{{Key: "ok", Value: 1}, {Key: "n", Value: int32(2)}, {Key: "writeConcernError", Value: writeConcernErr}},
				{{Key: "ok", Value: 1}, {Key: "n", Value: int32(1)}},
				rejectedWriteReply(0, 0, "individual insert rejected"),
			},
			maxRetries: 1, wantSucceeded: 1, wantFailed: 1, wantInsertCalls: 4,
			wantCounters: telemetry.BackfillCounters{DocsApplied: 1, DocsFailed: 1, DuplicatesSkipped: 1, BatchesFlushed: 1, SequentialRetries: 2},
		},
		{
			name: "proactive_plus_individual_fallback_duplicates_and_failures", ids: []string{"doc-0", "doc-1", "doc-2", "doc-3"}, existingIDs: []string{"doc-0"},
			insertReplies: []bson.D{
				mockCommandError(2, "BadValue", "batch rejected"),
				{{Key: "ok", Value: 1}, {Key: "n", Value: int32(1)}},
				writeErrorsReply(0, dupKeyWriteError(0)),
				rejectedWriteReply(0, 0, "individual insert rejected"),
			},
			maxRetries: 0, wantSucceeded: 1, wantFailed: 1, wantInsertCalls: 4,
			wantCounters: telemetry.BackfillCounters{DocsApplied: 1, DocsFailed: 1, DuplicatesSkipped: 2, BatchesFlushed: 1, SequentialRetries: 3},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			log := newDiscardLogger()
			existingDocs := make([]bson.D, len(tc.existingIDs))
			for i, id := range tc.existingIDs {
				existingDocs[i] = bson.D{{Key: "_id", Value: id}}
			}

			var insertCalls atomic.Int32
			target := newMockCollection(t, "dst", "items", func(_ context.Context, cmdName string, _ bson.Raw, _ int) bson.D {
				switch cmdName {
				case "find":
					return mockFirstBatchCursor("dst.items", existingDocs)
				case "insert":
					if idx := int(insertCalls.Add(1)) - 1; idx < len(tc.insertReplies) {
						return tc.insertReplies[idx]
					}
					return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int32(0)}}
				}
				return bson.D{{Key: "ok", Value: 1}}
			})

			cfg := &config.Config{RetryConfig: config.RetryConfig{MaxRetries: tc.maxRetries, BaseDelayMs: 1, MaxDelayMs: 5}}
			m := NewMigrator(cfg, log)
			stats := NewBackfillStatsManager(log, time.Hour, nil)
			proactive := &atomic.Bool{}
			proactive.Store(true)

			succeeded, failed, err := m.writeBatch(
				t.Context(), target, makeBatch(tc.ids...), "src", "items",
				MigrateOptions{DLQ: &NopDLQWriter{}, BackfillStatsManager: stats},
				NewRetryManagerFromConfig(cfg, log), 0, proactive,
			)
			if err != nil || succeeded != tc.wantSucceeded || failed != tc.wantFailed {
				t.Fatalf("writeBatch() = (%d, %d, %v), want (%d, %d, nil)", succeeded, failed, err, tc.wantSucceeded, tc.wantFailed)
			}
			if got := int(insertCalls.Load()); got != tc.wantInsertCalls {
				t.Errorf("insert calls = %d, want %d", got, tc.wantInsertCalls)
			}
			gotCounters := stats.TelemetryCounters()
			if diff := cmp.Diff(tc.wantCounters, gotCounters); diff != "" {
				t.Errorf("TelemetryCounters() mismatch (-want +got):\n%s", diff)
			}
			if accounted := gotCounters.DocsApplied + gotCounters.DocsFailed + gotCounters.DuplicatesSkipped + gotCounters.DocsDiscarded; accounted != int64(len(tc.ids)) {
				t.Errorf("conservation mismatch: accounted=%d, want %d", accounted, len(tc.ids))
			}
		})
	}
}

func TestWriteBatchCancellationDiscardAccounting(t *testing.T) {
	tests := []struct {
		name            string
		useDLQ          bool
		useThrottler    bool
		proactiveSkip   bool
		preCancel       bool
		cancelAfterFind bool
		cancelOnInsert  bool
		insertErrReply  bson.D
		wantFailed      int64
		wantCanceled    bool
		wantCounters    telemetry.BackfillCounters
	}{
		{
			name: "resilient_throttler_cancel_no_proactive_skip", useDLQ: true, useThrottler: true, preCancel: true,
			wantCanceled: true, wantCounters: telemetry.BackfillCounters{DocsDiscarded: 3},
		},
		{
			name: "resilient_throttler_cancel_with_proactive_skip", useDLQ: true, useThrottler: true, proactiveSkip: true, cancelAfterFind: true,
			wantCanceled: true, wantCounters: telemetry.BackfillCounters{DocsDiscarded: 3},
		},
		{
			name: "fail_fast_throttler_cancel", useThrottler: true, preCancel: true,
			wantCanceled: true, wantCounters: telemetry.BackfillCounters{DocsDiscarded: 3},
		},
		{
			name: "fail_fast_context_canceled_write_error", cancelOnInsert: true,
			wantFailed: 3, wantCanceled: true, wantCounters: telemetry.BackfillCounters{DocsDiscarded: 3, BatchesFlushed: 1},
		},
		{
			name: "fail_fast_non_cancel_write_error", insertErrReply: mockCommandError(13, "Unauthorized", "permission denied"),
			wantFailed: 3, wantCounters: telemetry.BackfillCounters{DocsFailed: 3, BatchesFlushed: 1},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			log := newDiscardLogger()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.preCancel {
				cancel()
			}

			var collOpts []mockCollectionOption
			if tc.cancelAfterFind {
				collOpts = append(collOpts, withOnSucceeded(func(_ context.Context, cse *event.CommandSucceededEvent) {
					if cse.CommandName == "find" {
						cancel()
					}
				}))
			}
			target := newMockCollection(t, "dst", "items", func(_ context.Context, cmdName string, _ bson.Raw, _ int) bson.D {
				switch cmdName {
				case "find":
					return mockFirstBatchCursor("dst.items", []bson.D{{{Key: "_id", Value: "doc-0"}}})
				case "insert":
					if tc.cancelOnInsert {
						cancel()
					}
					if tc.insertErrReply != nil {
						return tc.insertErrReply
					}
				}
				return bson.D{{Key: "ok", Value: 1}}
			}, collOpts...)

			cfg := &config.Config{RetryConfig: config.RetryConfig{MaxRetries: 1, BaseDelayMs: 1, MaxDelayMs: 5}}
			m := NewMigrator(cfg, log)
			stats := NewBackfillStatsManager(log, time.Hour, nil)
			batch := makeBatch("doc-0", "doc-1", "doc-2")

			opts := MigrateOptions{BackfillStatsManager: stats}
			if tc.useDLQ {
				opts.DLQ = &NopDLQWriter{}
			}
			if tc.useThrottler {
				opts.Throttler = newDrainedThrottler(t, len(batch))
			}
			var proactive *atomic.Bool
			if tc.proactiveSkip {
				proactive = &atomic.Bool{}
				proactive.Store(true)
			}

			succeeded, failed, err := m.writeBatch(ctx, target, batch, "src", "items", opts, NewRetryManagerFromConfig(cfg, log), 0, proactive)
			if tc.wantCanceled {
				if !errors.Is(err, context.Canceled) || succeeded != 0 || failed != tc.wantFailed {
					t.Fatalf("writeBatch() = (%d, %d, %v), want (0, %d, context.Canceled)", succeeded, failed, err, tc.wantFailed)
				}
			} else if err == nil || errors.Is(err, context.Canceled) || succeeded != 0 || failed != tc.wantFailed {
				t.Fatalf("writeBatch() = (%d, %d, %v), want (0, %d, non-cancel error)", succeeded, failed, err, tc.wantFailed)
			}
			if diff := cmp.Diff(tc.wantCounters, stats.TelemetryCounters()); diff != "" {
				t.Errorf("TelemetryCounters() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// newCancelAfterFirstInsertTarget holds the first insert until stats.DocsRead >= minDocsRead,
// then cancels ctx immediately once that insert succeeds.
func newCancelAfterFirstInsertTarget(t *testing.T, dbName, collName string, stats *BackfillStatsManager, minDocsRead int64, cancel context.CancelFunc) *mongo.Collection {
	t.Helper()
	var insertCalls atomic.Int32
	return newMockCollection(t, dbName, collName, func(_ context.Context, cmdName string, _ bson.Raw, _ int) bson.D {
		if cmdName == "insert" && insertCalls.Add(1) == 1 {
			if !pollCondition(5*time.Second, func() bool { return stats.TelemetryCounters().DocsRead >= minDocsRead }) {
				return mockCommandError(50, "MaxTimeMSExpired", "timed out waiting for DocsRead threshold")
			}
			return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int32(2)}}
		}
		return bson.D{{Key: "ok", Value: 1}}
	}, withOnSucceeded(func(_ context.Context, cse *event.CommandSucceededEvent) {
		if cse.CommandName == "insert" && insertCalls.Load() == 1 {
			cancel()
		}
	}))
}

func TestSequentialBackfillCancellationDiscardsUnwrittenBatches(t *testing.T) {
	t.Run("blocked_send_and_queued_batches_canceled", func(t *testing.T) {
		const dbName, collName = "seq_cancel_db", "seq_cancel_coll"
		ids := []any{"doc_00", "doc_01", "doc_02", "doc_03", "doc_04", "doc_05", "doc_06", "doc_07"}

		log := newDiscardLogger()
		stats := NewBackfillStatsManager(log, time.Hour, nil)
		runCtx, cancel := context.WithCancel(t.Context())
		defer cancel()

		srcColl := newMockCollection(t, dbName, collName, nil, withScanCursor(ids, false, nil))
		dstColl := newCancelAfterFirstInsertTarget(t, dbName, collName, stats, 6, cancel)

		cfg := newBaseTestConfig(0)
		cfg.InitialChannelBufferSize = 1
		_, _, err := NewMigrator(cfg, log).migrateCollectionSequentialWithCollections(
			runCtx, dbName, collName, srcColl, dstColl, t.TempDir(), int64(len(ids)),
			MigrateOptions{DLQ: &NopDLQWriter{}, BackfillStatsManager: stats},
		)
		if err != context.Canceled {
			t.Fatalf("migrateCollectionSequentialWithCollections() error = %v, want context.Canceled", err)
		}

		c := stats.TelemetryCounters()
		if c.DocsApplied != 2 || c.DocsFailed != 0 || c.DuplicatesSkipped != 0 || c.DocsRead < 6 || c.DocsDiscarded != c.DocsRead-2 || c.DocsDiscarded < 4 {
			t.Errorf("TelemetryCounters() = %+v, want Applied=2 Failed=0 Dups=0 DocsRead>=6 DocsDiscarded=DocsRead-2(>=4)", c)
		}
		if inFlight := inFlightBackfillDocs(c); inFlight != 0 {
			t.Errorf("inFlightBackfillDocs() = %d, want 0 (counters=%+v)", inFlight, c)
		}
	})

	t.Run("cursor_error_discards_pending_partial_batch", func(t *testing.T) {
		const dbName, collName = "seq_cursor_err_db", "seq_cursor_err_coll"
		log := newDiscardLogger()
		stats := NewBackfillStatsManager(log, time.Hour, nil)

		srcColl := newMockCollection(t, dbName, collName, nil, withScanCursor([]any{"doc_00"}, true, nil))
		dstColl := newMockCollection(t, dbName, collName, nil)

		cfg := newBaseTestConfig(0)
		cfg.InitialReadBatchSize, cfg.InitialWriteBatchSize, cfg.InitialChannelBufferSize = 1, 5, 1
		_, _, err := NewMigrator(cfg, log).migrateCollectionSequentialWithCollections(
			t.Context(), dbName, collName, srcColl, dstColl, t.TempDir(), 10,
			MigrateOptions{DLQ: &NopDLQWriter{}, BackfillStatsManager: stats},
		)
		if err == nil || !strings.Contains(err.Error(), "cursor error") {
			t.Fatalf("migrateCollectionSequentialWithCollections() error = %v, want cursor error", err)
		}

		c := stats.TelemetryCounters()
		if c.BytesRead <= 0 {
			t.Errorf("BytesRead = %d, want > 0", c.BytesRead)
		}
		got := c
		got.BytesRead = 0
		if diff := cmp.Diff(telemetry.BackfillCounters{TargetDocs: 10, DocsRead: 1, DocsDiscarded: 1}, got); diff != "" {
			t.Errorf("TelemetryCounters() mismatch (-want +got):\n%s", diff)
		}
		if inFlight := inFlightBackfillDocs(c); inFlight != 0 {
			t.Errorf("inFlightBackfillDocs() = %d, want 0 (counters=%+v)", inFlight, c)
		}
	})

	t.Run("cursor_error_with_throttled_worker_preserves_cursor_error", func(t *testing.T) {
		const dbName, collName = "seq_cursor_err_throttled_db", "seq_cursor_err_throttled_coll"
		ids := []any{"doc_00", "doc_01", "doc_02"}

		log := newDiscardLogger()
		stats := NewBackfillStatsManager(log, time.Hour, nil)
		wt := newDrainedThrottler(t, 2)

		var workerBlockedInThrottler atomic.Bool
		srcColl := newMockCollection(t, dbName, collName, nil, withScanCursor(ids, true, func() {
			// Wait until worker has dequeued batch 1 (2 docs) and reserved tokens in Throttler.Wait
			// (dropping tokens from ~0 to ~-2) so canceling workCtx triggers a worker context.Canceled.
			if pollCondition(5*time.Second, func() bool { return wt.limiter.Tokens() < -1.0 }) {
				workerBlockedInThrottler.Store(true)
			}
		}))
		dstColl := newMockCollection(t, dbName, collName, nil)

		cfg := newBaseTestConfig(0)
		cfg.InitialChannelBufferSize = 1
		_, _, err := NewMigrator(cfg, log).migrateCollectionSequentialWithCollections(
			t.Context(), dbName, collName, srcColl, dstColl, t.TempDir(), 10,
			MigrateOptions{DLQ: &NopDLQWriter{}, BackfillStatsManager: stats, Throttler: wt},
		)
		if !workerBlockedInThrottler.Load() {
			t.Fatal("timed out waiting for worker to block inside Throttler.Wait before getMore cursor error")
		}
		if err == nil || !strings.Contains(err.Error(), "cursor error") || errors.Is(err, context.Canceled) {
			t.Fatalf("migrateCollectionSequentialWithCollections() error = %v, want non-canceled cursor error", err)
		}

		c := stats.TelemetryCounters()
		if c.BytesRead <= 0 {
			t.Errorf("BytesRead = %d, want > 0", c.BytesRead)
		}
		got := c
		got.BytesRead = 0
		if diff := cmp.Diff(telemetry.BackfillCounters{TargetDocs: 10, DocsRead: 3, DocsDiscarded: 3}, got); diff != "" {
			t.Errorf("TelemetryCounters() mismatch (-want +got):\n%s", diff)
		}
		if inFlight := inFlightBackfillDocs(c); inFlight != 0 {
			t.Errorf("inFlightBackfillDocs() = %d, want 0 (counters=%+v)", inFlight, c)
		}
	})
}

func TestParallelBackfillCancellationDiscardsQueuedBatches(t *testing.T) {
	t.Run("dlq_mode_queued_batches_discarded", func(t *testing.T) {
		const dbName, collName = "par_dlq_cancel_db", "par_dlq_cancel_coll"
		ids := []any{"doc_00", "doc_01", "doc_02", "doc_03", "doc_04", "doc_05"}

		log := newDiscardLogger()
		stats := NewBackfillStatsManager(log, time.Hour, nil)
		runCtx, cancel := context.WithCancel(t.Context())
		defer cancel()

		srcColl := newMockCollection(t, dbName, collName, nil, withScanCursor(ids, false, nil))
		dstColl := newCancelAfterFirstInsertTarget(t, dbName, collName, stats, 4, cancel)

		cfg := newBaseTestConfig(0)
		cfg.InitialChannelBufferSize = 4
		_, _, err := NewMigrator(cfg, log).migrateCollectionParallelWithCollections(
			runCtx, dbName, collName, srcColl, dstColl, t.TempDir(), int64(len(ids)),
			MigrateOptions{DLQ: &NopDLQWriter{}, BackfillStatsManager: stats},
		)
		if err != context.Canceled {
			t.Fatalf("migrateCollectionParallelWithCollections() error = %v, want context.Canceled", err)
		}

		c := stats.TelemetryCounters()
		if c.DocsApplied != 2 || c.DocsFailed != 0 || c.DuplicatesSkipped != 0 || c.DocsRead < 4 || c.DocsDiscarded != c.DocsRead-2 || c.DocsDiscarded < 2 {
			t.Errorf("TelemetryCounters() = %+v, want Applied=2 Failed=0 Dups=0 DocsRead>=4 DocsDiscarded=DocsRead-2(>=2)", c)
		}
		if inFlight := inFlightBackfillDocs(c); inFlight != 0 {
			t.Errorf("inFlightBackfillDocs() = %d, want 0 (counters=%+v)", inFlight, c)
		}
	})

	t.Run("fail_fast_mid_write_cancel_discarded", func(t *testing.T) {
		const dbName, collName = "par_ff_cancel_db", "par_ff_cancel_coll"
		ids := []any{"doc_00", "doc_01", "doc_02", "doc_03"}

		log := newDiscardLogger()
		stats := NewBackfillStatsManager(log, time.Hour, nil)
		runCtx, cancel := context.WithCancel(t.Context())
		defer cancel()

		srcColl := newMockCollection(t, dbName, collName, nil, withScanCursor(ids, false, nil))
		dstColl := newMockCollection(t, dbName, collName, func(_ context.Context, cmdName string, _ bson.Raw, _ int) bson.D {
			if cmdName == "insert" {
				cancel()
			}
			return bson.D{{Key: "ok", Value: 1}}
		})

		cfg := newBaseTestConfig(0)
		cfg.InitialChannelBufferSize = 4
		_, _, err := NewMigrator(cfg, log).migrateCollectionParallelWithCollections(
			runCtx, dbName, collName, srcColl, dstColl, t.TempDir(), int64(len(ids)),
			MigrateOptions{DLQ: nil, BackfillStatsManager: stats},
		)
		if err != context.Canceled {
			t.Fatalf("migrateCollectionParallelWithCollections(fail-fast) error = %v, want context.Canceled", err)
		}

		c := stats.TelemetryCounters()
		if c.DocsRead == 0 || c.DocsApplied != 0 || c.DocsFailed != 0 || c.DuplicatesSkipped != 0 || c.DocsDiscarded != c.DocsRead {
			t.Errorf("TelemetryCounters() = %+v, want DocsRead>0 DocsDiscarded==DocsRead and Applied/Failed/Dups==0", c)
		}
		if inFlight := inFlightBackfillDocs(c); inFlight != 0 {
			t.Errorf("inFlightBackfillDocs() = %d, want 0 (counters=%+v)", inFlight, c)
		}
	})
}
