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
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
)

func assertReporterStatePhase(t *testing.T, r Reporter, wantState ProcessState, wantPhase Phase, desc string) {
	t.Helper()
	if got := r.ProcessState(); got != wantState {
		t.Fatalf("%s: ProcessState() = %q, want %q", desc, got, wantState)
	}
	if got := r.Phase(); got != wantPhase {
		t.Fatalf("%s: Phase() = %q, want %q", desc, got, wantPhase)
	}
}

func assertPairStatePhase(t *testing.T, pr PairReporter, wantState ProcessState, wantPhase Phase, desc string) {
	t.Helper()
	if got := pr.ProcessState(); got != wantState {
		t.Fatalf("%s: Pair.ProcessState() = %q, want %q", desc, got, wantState)
	}
	if got := pr.Phase(); got != wantPhase {
		t.Fatalf("%s: Pair.Phase() = %q, want %q", desc, got, wantPhase)
	}
}

func staticPairSource(pc PairCounters) PairCounterFunc {
	return func() PairCounters { return pc }
}

func exerciseAllPairMutators(pr PairReporter) {
	pr.MarkRunning()
	pr.SetPhase(PhaseStreamingCDC)
	pr.SetPhase("")
	pr.RegisterSource(PhaseStreamingCDC, staticPairSource(PairCounters{
		CDC: CDCCounters{EventsApplied: 99},
	}))
	pr.RegisterSource(PhaseBackfill, nil)
	pr.ClearSources()
	pr.MarkDraining()
	pr.RecordFailure()
}

func exerciseAllMutators(r Reporter) {
	r.MarkRunning()
	r.SetPhase(PhaseStreamingCDC)
	r.SetPhase("")
	exerciseAllPairMutators(r.Pair(0))
	r.MarkDraining()
	r.RecordFailure()
}

func TestRunTrackerProcessStateAndPhaseLifecycle(t *testing.T) {
	t.Parallel()

	tracker := NewRunTracker(3)
	assertReporterStatePhase(t, tracker, ProcessStateInitializing, "", "initial run")
	assertPairStatePhase(t, tracker.Pair(0), ProcessStateInitializing, "", "initial pair 0")
	assertPairStatePhase(t, tracker.Pair(1), ProcessStateInitializing, "", "initial pair 1")
	assertPairStatePhase(t, tracker.Pair(2), ProcessStateInitializing, "", "initial pair 2")

	// Empty SetPhase on INITIALIZING clears phase without promoting to RUNNING.
	tracker.SetPhase("")
	assertReporterStatePhase(t, tracker, ProcessStateInitializing, "", "SetPhase empty on INITIALIZING run")
	tracker.Pair(0).SetPhase("")
	assertPairStatePhase(t, tracker.Pair(0), ProcessStateInitializing, "", "SetPhase empty on INITIALIZING pair 0")

	// Pair MarkRunning promotes an untouched INITIALIZING pair to RUNNING with empty phase without affecting siblings or run state.
	tracker.Pair(1).MarkRunning()
	assertPairStatePhase(t, tracker.Pair(1), ProcessStateRunning, "", "pair 1 MarkRunning from INITIALIZING")
	assertPairStatePhase(t, tracker.Pair(0), ProcessStateInitializing, "", "pair 0 unaffected by pair 1 MarkRunning")
	assertPairStatePhase(t, tracker.Pair(2), ProcessStateInitializing, "", "pair 2 unaffected by pair 1 MarkRunning")
	assertReporterStatePhase(t, tracker, ProcessStateInitializing, "", "run unaffected by pair 1 MarkRunning")

	// Run-scoped execution phase promotes INITIALIZING -> RUNNING, MarkRunning preserves active phase, and SetPhase("") clears Phase while staying RUNNING.
	tracker.SetPhase(PhasePreflight)
	assertReporterStatePhase(t, tracker, ProcessStateRunning, PhasePreflight, "run SetPhase(PREFLIGHT)")
	assertPairStatePhase(t, tracker.Pair(0), ProcessStateInitializing, "", "pair 0 unaffected by run SetPhase")

	tracker.MarkRunning()
	assertReporterStatePhase(t, tracker, ProcessStateRunning, PhasePreflight, "run MarkRunning preserves active phase")

	tracker.SetPhase("")
	assertReporterStatePhase(t, tracker, ProcessStateRunning, "", "run SetPhase empty clears active phase")

	tracker.MarkRunning()
	assertReporterStatePhase(t, tracker, ProcessStateRunning, "", "run MarkRunning")

	// Pair 0 transitions through execution phases, rollover backward transition, custom phase, and clear.
	for _, next := range []Phase{
		PhasePreflight,
		PhaseCaptureResumeToken,
		PhaseBackfill,
		PhaseRetryDLQ,
		PhaseStreamingCDC,
	} {
		tracker.Pair(0).SetPhase(next)
		assertPairStatePhase(t, tracker.Pair(0), ProcessStateRunning, next, fmt.Sprintf("pair 0 forward SetPhase(%s)", next))
	}
	assertPairStatePhase(t, tracker.Pair(2), ProcessStateInitializing, "", "pair 2 remains INITIALIZING")

	// Backward transition (recovery epoch rollover), MarkRunning phase preservation, and custom execution phase are accepted.
	tracker.Pair(0).SetPhase(PhaseCaptureResumeToken)
	assertPairStatePhase(t, tracker.Pair(0), ProcessStateRunning, PhaseCaptureResumeToken, "pair 0 backward rollover")

	tracker.Pair(0).MarkRunning()
	assertPairStatePhase(t, tracker.Pair(0), ProcessStateRunning, PhaseCaptureResumeToken, "pair 0 MarkRunning preserves active phase")

	custom := Phase("CUSTOM_LIVE_STEP")
	tracker.Pair(0).SetPhase(custom)
	assertPairStatePhase(t, tracker.Pair(0), ProcessStateRunning, custom, "pair 0 custom phase")

	tracker.Pair(0).SetPhase("")
	assertPairStatePhase(t, tracker.Pair(0), ProcessStateRunning, "", "pair 0 SetPhase empty clears phase")

	// Legacy schema_version 1 lifecycle Phase constants are rejected by both run and pair SetPhase.
	tracker.SetPhase(PhasePreflight)
	tracker.Pair(0).SetPhase(PhaseBackfill)
	for _, legacy := range []Phase{PhaseStarting, PhaseDraining, PhaseDone, PhaseInterrupted, PhaseFailed} {
		tracker.SetPhase(legacy)
		assertReporterStatePhase(t, tracker, ProcessStateRunning, PhasePreflight, fmt.Sprintf("run ignored legacy SetPhase(%q)", legacy))
		tracker.Pair(0).SetPhase(legacy)
		assertPairStatePhase(t, tracker.Pair(0), ProcessStateRunning, PhaseBackfill, fmt.Sprintf("pair 0 ignored legacy SetPhase(%q)", legacy))
	}

	// FinalizeProcessState(DONE) clears active Phase on both pair and run and locks out post-finalize SetPhase.
	if got := tracker.Pair(0).FinalizeProcessState(ProcessStateDone); got != ProcessStateDone {
		t.Fatalf("Pair(0).FinalizeProcessState(DONE) = %q, want %q", got, ProcessStateDone)
	}
	assertPairStatePhase(t, tracker.Pair(0), ProcessStateDone, "", "pair 0 after FinalizeProcessState(DONE)")
	tracker.Pair(0).SetPhase(PhaseStreamingCDC)
	assertPairStatePhase(t, tracker.Pair(0), ProcessStateDone, "", "pair 0 post-finalize SetPhase ignored")

	if got := tracker.FinalizeProcessState(ProcessStateDone); got != ProcessStateDone {
		t.Fatalf("FinalizeProcessState(DONE) = %q, want %q", got, ProcessStateDone)
	}
	assertReporterStatePhase(t, tracker, ProcessStateDone, "", "run after FinalizeProcessState(DONE)")
	tracker.SetPhase(PhaseBackfill)
	assertReporterStatePhase(t, tracker, ProcessStateDone, "", "run post-finalize SetPhase ignored")
}

func TestRunTrackerRegisterSourceRejectsEmptyAndLegacyPhases(t *testing.T) {
	t.Parallel()

	invalidPhases := []Phase{
		"",
		PhaseStarting,
		PhaseDraining,
		PhaseDone,
		PhaseInterrupted,
		PhaseFailed,
	}

	for _, tc := range []struct {
		name      string
		tracker   *RunTracker
		wantPairs int
	}{
		{name: "zero-value dynamic tracker", tracker: &RunTracker{}, wantPairs: 0},
		{name: "configured single-pair tracker", tracker: NewRunTracker(1), wantPairs: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			src := staticPairSource(PairCounters{
				Backfill: BackfillCounters{DocsRead: 42},
				CDC:      CDCCounters{EventsApplied: 11},
			})
			for _, bad := range invalidPhases {
				tc.tracker.Pair(0).RegisterSource(bad, src)
			}

			raw := tc.tracker.CollectRawCounters()
			if raw.DatabasePairs != tc.wantPairs {
				t.Fatalf("DatabasePairs = %d, want %d", raw.DatabasePairs, tc.wantPairs)
			}
			if len(raw.Pairs) != tc.wantPairs {
				t.Fatalf("len(Pairs) = %d, want %d", len(raw.Pairs), tc.wantPairs)
			}
			if raw.Backfill.DocsRead != 0 || raw.CDC.EventsApplied != 0 {
				t.Fatalf("invalid RegisterSource mutated counters: %+v", raw)
			}
		})
	}
}

func TestRunTrackerMultiPairAggregationOrderAndClearSources(t *testing.T) {
	t.Parallel()

	tracker := NewRunTracker(2)
	tracker.MarkRunning()
	tracker.Pair(0).SetPhase(PhaseStreamingCDC)
	tracker.Pair(1).SetPhase(PhaseBackfill)

	var callOrder []string
	recordCall := func(pairIndex int, phase Phase, pc PairCounters) PairCounterFunc {
		return func() PairCounters {
			callOrder = append(callOrder, fmt.Sprintf("%d:%s", pairIndex, phase))
			return pc
		}
	}

	// Register out of order first to verify deterministic (pairIndex ASC, phase ASC) invocation.
	pair1CDC := PairCounters{
		CDC: CDCCounters{
			EventsRead:         40,
			EventsReceived:     39,
			EventsApplied:      35,
			EventsFailed:       2,
			DuplicatesSkipped:  1,
			UpdatedThenDeleted: 3,
			BytesRead:          4000,
			BatchesFlushed:     6,
			SequentialRetries:  1,
			InFlightEvents:     4,
		},
		DLQCount:      3,
		DLQByCategory: DLQCategoryCounts{Transient: 1, Permanent: 2, Unknown: 0},
		Lag: LagAccumulators{
			EventToRead:         LagDurationSum{Seconds: 0, Nanos: 400_000_000, Count: 1},
			ReadToWorkerReceive: LagDurationSum{Seconds: 0, Nanos: 100_000_000, Count: 1},
			ReceiveToApply:      LagDurationSum{Seconds: 0, Nanos: 200_000_000, Count: 1},
			EndToEnd:            LagDurationSum{Seconds: 0, Nanos: 700_000_000, Count: 1},
			EndToEndWithRetry:   LagDurationSum{Seconds: 0, Nanos: 800_000_000, Count: 1},
		},
	}
	pair0CDC := PairCounters{
		CDC: CDCCounters{
			EventsRead:         10,
			EventsReceived:     9,
			EventsApplied:      8,
			EventsFailed:       1,
			DuplicatesSkipped:  2,
			UpdatedThenDeleted: 1,
			BytesRead:          1000,
			BatchesFlushed:     2,
			SequentialRetries:  3,
			InFlightEvents:     5,
		},
		DLQCount:      2,
		DLQByCategory: DLQCategoryCounts{Transient: 1, Permanent: 0, Unknown: 1},
		Lag: LagAccumulators{
			// Include negative skew (-1.5s => Seconds: -2, Nanos: 500_000_000) + nanosecond carry.
			EventToRead:         LagDurationSum{Seconds: 1, Nanos: 700_000_000, Count: 2},
			ReadToWorkerReceive: LagDurationSum{Seconds: -2, Nanos: 500_000_000, Count: 1},
			ReceiveToApply:      LagDurationSum{Seconds: 0, Nanos: 900_000_000, Count: 2},
			EndToEnd:            LagDurationSum{Seconds: 1, Nanos: 500_000_000, Count: 2},
			EndToEndWithRetry:   LagDurationSum{Seconds: 2, Nanos: 300_000_000, Count: 2},
		},
	}
	pair0Backfill := PairCounters{
		Backfill: BackfillCounters{
			TargetDocs:        100,
			DocsRead:          80,
			DocsApplied:       75,
			DocsFailed:        2,
			DuplicatesSkipped: 3,
			DocsDiscarded:     1,
			BytesRead:         8000,
			BatchesFlushed:    4,
			SequentialRetries: 1,
		},
		DLQCount:      1,
		DLQByCategory: DLQCategoryCounts{Transient: 0, Permanent: 1, Unknown: 0},
	}

	tracker.Pair(1).RegisterSource(PhaseStreamingCDC, recordCall(1, PhaseStreamingCDC, pair1CDC))
	tracker.Pair(0).RegisterSource(PhaseStreamingCDC, recordCall(0, PhaseStreamingCDC, pair0CDC))
	tracker.Pair(0).RegisterSource(PhaseBackfill, recordCall(0, PhaseBackfill, pair0Backfill))

	gotInitial := tracker.CollectRawCounters()
	wantOrder := []string{"0:BACKFILL", "0:STREAMING_CDC", "1:STREAMING_CDC"}
	if diff := cmp.Diff(wantOrder, callOrder); diff != "" {
		t.Fatalf("CollectPairCounters invocation order mismatch (-want +got):\n%s", diff)
	}
	if gotInitial.DatabasePairs != 2 {
		t.Fatalf("DatabasePairs = %d, want 2", gotInitial.DatabasePairs)
	}

	// Register additional phase sources across the same pairs and re-collect.
	callOrder = nil
	tracker.Pair(0).RegisterSource(PhaseRetryDLQ, recordCall(0, PhaseRetryDLQ, PairCounters{
		DLQCount:      4,
		DLQByCategory: DLQCategoryCounts{Transient: 2, Permanent: 1, Unknown: 1},
	}))
	tracker.Pair(1).RegisterSource(PhaseBackfill, recordCall(1, PhaseBackfill, PairCounters{
		Backfill: BackfillCounters{
			TargetDocs:        200,
			DocsRead:          150,
			DocsApplied:       140,
			DocsFailed:        5,
			DuplicatesSkipped: 4,
			DocsDiscarded:     2,
			BytesRead:         15000,
			BatchesFlushed:    7,
			SequentialRetries: 3,
		},
	}))

	gotAll := tracker.CollectRawCounters()
	wantAllOrder := []string{"0:BACKFILL", "0:RETRY_DLQ", "0:STREAMING_CDC", "1:BACKFILL", "1:STREAMING_CDC"}
	if diff := cmp.Diff(wantAllOrder, callOrder); diff != "" {
		t.Fatalf("second CollectPairCounters invocation order mismatch (-want +got):\n%s", diff)
	}
	wantAll := RawCounters{
		ProcessState:  ProcessStateRunning,
		Phase:         "",
		DatabasePairs: 2,
		DLQCount:      10,
		DLQByCategory: DLQCategoryCounts{Transient: 4, Permanent: 4, Unknown: 2},
		Backfill: BackfillCounters{
			TargetDocs:        300,
			DocsRead:          230,
			DocsApplied:       215,
			DocsFailed:        7,
			DuplicatesSkipped: 7,
			DocsDiscarded:     3,
			BytesRead:         23000,
			BatchesFlushed:    11,
			SequentialRetries: 4,
		},
		CDC: CDCCounters{
			EventsRead:         50,
			EventsReceived:     48,
			EventsApplied:      43,
			EventsFailed:       3,
			DuplicatesSkipped:  3,
			UpdatedThenDeleted: 4,
			BytesRead:          5000,
			BatchesFlushed:     8,
			SequentialRetries:  4,
			InFlightEvents:     9,
		},
		Lag: LagAccumulators{
			EventToRead:         LagDurationSum{Seconds: 2, Nanos: 100_000_000, Count: 3},
			ReadToWorkerReceive: LagDurationSum{Seconds: -2, Nanos: 600_000_000, Count: 2},
			ReceiveToApply:      LagDurationSum{Seconds: 1, Nanos: 100_000_000, Count: 3},
			EndToEnd:            LagDurationSum{Seconds: 2, Nanos: 200_000_000, Count: 3},
			EndToEndWithRetry:   LagDurationSum{Seconds: 3, Nanos: 100_000_000, Count: 3},
		},
		Pairs: []PairRawCounters{
			{
				PairIndex:    0,
				ProcessState: ProcessStateRunning,
				Phase:        PhaseStreamingCDC,
				Counters: PairCounters{
					Backfill:      pair0Backfill.Backfill,
					CDC:           pair0CDC.CDC,
					DLQCount:      7,
					DLQByCategory: DLQCategoryCounts{Transient: 3, Permanent: 2, Unknown: 2},
					Lag:           pair0CDC.Lag,
				},
			},
			{
				PairIndex:    1,
				ProcessState: ProcessStateRunning,
				Phase:        PhaseBackfill,
				Counters: PairCounters{
					Backfill: BackfillCounters{
						TargetDocs:        200,
						DocsRead:          150,
						DocsApplied:       140,
						DocsFailed:        5,
						DuplicatesSkipped: 4,
						DocsDiscarded:     2,
						BytesRead:         15000,
						BatchesFlushed:    7,
						SequentialRetries: 3,
					},
					CDC:           pair1CDC.CDC,
					DLQCount:      3,
					DLQByCategory: DLQCategoryCounts{Transient: 1, Permanent: 2, Unknown: 0},
					Lag:           pair1CDC.Lag,
				},
			},
		},
	}
	if diff := cmp.Diff(wantAll, gotAll); diff != "" {
		t.Fatalf("aggregated RawCounters mismatch (-want +got):\n%s", diff)
	}

	// Replace only (0, PhaseRetryDLQ) and unregister only (1, PhaseBackfill) with nil.
	tracker.Pair(0).RegisterSource(PhaseRetryDLQ, staticPairSource(PairCounters{DLQCount: 9}))
	tracker.Pair(1).RegisterSource(PhaseBackfill, nil)

	gotAfterReplace := tracker.CollectRawCounters()
	if gotAfterReplace.Backfill.DocsRead != 80 {
		t.Fatalf("after unregistering pair 1 backfill DocsRead = %d, want 80", gotAfterReplace.Backfill.DocsRead)
	}
	if gotAfterReplace.DLQCount != 15 {
		t.Fatalf("after replacing pair 0 retry_dlq DLQCount = %d, want 15", gotAfterReplace.DLQCount)
	}
	if gotAfterReplace.Pairs[1].Counters.Backfill.DocsRead != 0 {
		t.Fatalf("pair 1 backfill DocsRead = %d, want 0", gotAfterReplace.Pairs[1].Counters.Backfill.DocsRead)
	}

	// ClearSources on pair 0 clears only pair 0 counters while preserving pair 0 state/phase and pair 1.
	tracker.Pair(0).ClearSources()
	gotAfterClear := tracker.CollectRawCounters()
	wantAfterClear := RawCounters{
		ProcessState:  ProcessStateRunning,
		DatabasePairs: 2,
		DLQCount:      3,
		DLQByCategory: DLQCategoryCounts{Transient: 1, Permanent: 2, Unknown: 0},
		CDC:           pair1CDC.CDC,
		Lag:           pair1CDC.Lag,
		Pairs: []PairRawCounters{
			{
				PairIndex:    0,
				ProcessState: ProcessStateRunning,
				Phase:        PhaseStreamingCDC,
			},
			{
				PairIndex:    1,
				ProcessState: ProcessStateRunning,
				Phase:        PhaseBackfill,
				Counters: PairCounters{
					CDC:           pair1CDC.CDC,
					DLQCount:      3,
					DLQByCategory: DLQCategoryCounts{Transient: 1, Permanent: 2, Unknown: 0},
					Lag:           pair1CDC.Lag,
				},
			},
		},
	}
	if diff := cmp.Diff(wantAfterClear, gotAfterClear); diff != "" {
		t.Fatalf("after Pair(0).ClearSources() mismatch (-want +got):\n%s", diff)
	}
}

func TestRunTrackerDLQRetryAggregationAndPointerIsolation(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		entries []PairCounters
		want    *DLQRetryCounters
	}{
		{
			name: "all nil keeps DLQRetry nil",
			entries: []PairCounters{
				{DLQRetry: nil},
				{DLQRetry: nil},
			},
			want: nil,
		},
		{
			name: "nil alongside zero-value produces non-nil zero-value",
			entries: []PairCounters{
				{DLQRetry: nil},
				{DLQRetry: &DLQRetryCounters{}},
			},
			want: &DLQRetryCounters{},
		},
		{
			name: "matching metadata sums counts and preserves labels",
			entries: []PairCounters{
				{DLQRetry: &DLQRetryCounters{
					TargetPhase:         "BACKFILL",
					ErrorCategoryFilter: "transient",
					RecordsTotal:        10,
					RecordsAttempted:    8,
					RecordsSucceeded:    6,
					RecordsFailed:       2,
					RecordsRemaining:    2,
					RecordsSkipped:      1,
				}},
				{DLQRetry: &DLQRetryCounters{
					TargetPhase:         "BACKFILL",
					ErrorCategoryFilter: "transient",
					RecordsTotal:        5,
					RecordsAttempted:    5,
					RecordsSucceeded:    4,
					RecordsFailed:       1,
					RecordsRemaining:    0,
					RecordsSkipped:      0,
				}},
			},
			want: &DLQRetryCounters{
				TargetPhase:         "BACKFILL",
				ErrorCategoryFilter: "transient",
				RecordsTotal:        15,
				RecordsAttempted:    13,
				RecordsSucceeded:    10,
				RecordsFailed:       3,
				RecordsRemaining:    2,
				RecordsSkipped:      1,
			},
		},
		{
			name: "empty plus non-empty metadata adopts non-empty metadata",
			entries: []PairCounters{
				{DLQRetry: &DLQRetryCounters{RecordsTotal: 3}},
				{DLQRetry: &DLQRetryCounters{
					TargetPhase:         "STREAMING_CDC",
					ErrorCategoryFilter: "all",
					RecordsTotal:        7,
					RecordsSucceeded:    5,
				}},
			},
			want: &DLQRetryCounters{
				TargetPhase:         "STREAMING_CDC",
				ErrorCategoryFilter: "all",
				RecordsTotal:        10,
				RecordsSucceeded:    5,
			},
		},
		{
			name: "non-empty plus empty metadata preserves non-empty metadata",
			entries: []PairCounters{
				{DLQRetry: &DLQRetryCounters{
					TargetPhase:         "STREAMING_CDC",
					ErrorCategoryFilter: "all",
					RecordsTotal:        7,
					RecordsSucceeded:    5,
				}},
				{DLQRetry: &DLQRetryCounters{RecordsTotal: 3}},
			},
			want: &DLQRetryCounters{
				TargetPhase:         "STREAMING_CDC",
				ErrorCategoryFilter: "all",
				RecordsTotal:        10,
				RecordsSucceeded:    5,
			},
		},
		{
			name: "matching TargetPhase with conflicting ErrorCategoryFilter resolves per field",
			entries: []PairCounters{
				{DLQRetry: &DLQRetryCounters{
					TargetPhase:         "BACKFILL",
					ErrorCategoryFilter: "transient",
					RecordsTotal:        4,
				}},
				{DLQRetry: &DLQRetryCounters{
					TargetPhase:         "BACKFILL",
					ErrorCategoryFilter: "permanent",
					RecordsTotal:        6,
				}},
			},
			want: &DLQRetryCounters{
				TargetPhase:         "BACKFILL",
				ErrorCategoryFilter: "mixed",
				RecordsTotal:        10,
			},
		},
		{
			name: "conflicting non-empty metadata yields mixed",
			entries: []PairCounters{
				{DLQRetry: &DLQRetryCounters{
					TargetPhase:         "BACKFILL",
					ErrorCategoryFilter: "transient",
					RecordsTotal:        4,
				}},
				{DLQRetry: &DLQRetryCounters{
					TargetPhase:         "STREAMING_CDC",
					ErrorCategoryFilter: "unknown",
					RecordsTotal:        6,
				}},
				{DLQRetry: &DLQRetryCounters{
					TargetPhase:         "BACKFILL",
					ErrorCategoryFilter: "transient",
					RecordsTotal:        2,
				}},
			},
			want: &DLQRetryCounters{
				TargetPhase:         "mixed",
				ErrorCategoryFilter: "mixed",
				RecordsTotal:        12,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			tracker := NewRunTracker(len(tc.entries))
			for i, pc := range tc.entries {
				tracker.Pair(i).RegisterSource(PhaseRetryDLQ, staticPairSource(pc))
			}

			got := tracker.CollectRawCounters()
			if diff := cmp.Diff(tc.want, got.DLQRetry); diff != "" {
				t.Fatalf("run DLQRetry mismatch (-want +got):\n%s", diff)
			}
			for i, pc := range tc.entries {
				if diff := cmp.Diff(pc.DLQRetry, got.Pairs[i].Counters.DLQRetry); diff != "" {
					t.Fatalf("pair %d DLQRetry mismatch (-want +got):\n%s", i, diff)
				}
			}
		})
	}

	t.Run("mutating source or run pointer does not alias run or per-pair DLQRetry", func(t *testing.T) {
		t.Parallel()

		tracker := NewRunTracker(1)
		sourceRetry := &DLQRetryCounters{
			TargetPhase:         "BACKFILL",
			ErrorCategoryFilter: "transient",
			RecordsTotal:        10,
			RecordsSucceeded:    7,
		}
		tracker.Pair(0).RegisterSource(PhaseRetryDLQ, staticPairSource(PairCounters{DLQRetry: sourceRetry}))

		wantPair := &DLQRetryCounters{
			TargetPhase:         "BACKFILL",
			ErrorCategoryFilter: "transient",
			RecordsTotal:        10,
			RecordsSucceeded:    7,
		}

		got := tracker.CollectRawCounters()
		sourceRetry.RecordsTotal = 999
		sourceRetry.TargetPhase = "CORRUPTED"
		if diff := cmp.Diff(wantPair, got.DLQRetry); diff != "" {
			t.Fatalf("run DLQRetry aliased caller struct (-want +got):\n%s", diff)
		}

		got.DLQRetry.RecordsTotal = 777
		got.DLQRetry.TargetPhase = "MUTATED_RUN"
		if diff := cmp.Diff(wantPair, got.Pairs[0].Counters.DLQRetry); diff != "" {
			t.Fatalf("pair DLQRetry aliased caller or run struct (-want +got):\n%s", diff)
		}
	})
}

func TestRunTrackerOverlaysInheritanceAndFinalizePrecedence(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name              string
		drain             bool
		fail              bool
		failFirst         bool
		candidate         ProcessState
		wantLiveState     ProcessState
		wantTerminalState ProcessState
		wantTerminalPhase Phase
	}{
		{
			name:              "clean completion finalizes DONE and clears Phase",
			candidate:         ProcessStateDone,
			wantLiveState:     ProcessStateRunning,
			wantTerminalState: ProcessStateDone,
			wantTerminalPhase: "",
		},
		{
			name:              "draining overrides live state and INTERRUPTED preserves Phase",
			drain:             true,
			candidate:         ProcessStateInterrupted,
			wantLiveState:     ProcessStateDraining,
			wantTerminalState: ProcessStateInterrupted,
			wantTerminalPhase: PhaseBackfill,
		},
		{
			name:              "failure beats draining and DONE candidate while preserving Phase",
			drain:             true,
			fail:              true,
			candidate:         ProcessStateDone,
			wantLiveState:     ProcessStateFailed,
			wantTerminalState: ProcessStateFailed,
			wantTerminalPhase: PhaseBackfill,
		},
		{
			name:              "failure before draining still reports FAILED and preserves Phase",
			drain:             true,
			fail:              true,
			failFirst:         true,
			candidate:         ProcessStateDone,
			wantLiveState:     ProcessStateFailed,
			wantTerminalState: ProcessStateFailed,
			wantTerminalPhase: PhaseBackfill,
		},
		{
			name:              "failure beats INTERRUPTED candidate and preserves Phase",
			fail:              true,
			candidate:         ProcessStateInterrupted,
			wantLiveState:     ProcessStateFailed,
			wantTerminalState: ProcessStateFailed,
			wantTerminalPhase: PhaseBackfill,
		},
		{
			name:              "FAILED candidate wins without RecordFailure and preserves Phase",
			candidate:         ProcessStateFailed,
			wantLiveState:     ProcessStateRunning,
			wantTerminalState: ProcessStateFailed,
			wantTerminalPhase: PhaseBackfill,
		},
		{
			name:              "non-terminal candidate falls back to DONE and clears Phase",
			candidate:         ProcessStateRunning,
			wantLiveState:     ProcessStateRunning,
			wantTerminalState: ProcessStateDone,
			wantTerminalPhase: "",
		},
		{
			name:              "empty candidate falls back to DONE and clears Phase",
			candidate:         "",
			wantLiveState:     ProcessStateRunning,
			wantTerminalState: ProcessStateDone,
			wantTerminalPhase: "",
		},
	}

	applyOutcome := func(drain, fail, failFirst bool, markDrain, recordFail func()) {
		if failFirst {
			if fail {
				recordFail()
			}
			if drain {
				markDrain()
			}
			return
		}
		if drain {
			markDrain()
		}
		if fail {
			recordFail()
		}
	}

	for _, tc := range cases {
		t.Run("run/"+tc.name, func(t *testing.T) {
			t.Parallel()

			tracker := NewRunTracker(1)
			tracker.SetPhase(PhaseBackfill)
			tracker.Pair(0).RegisterSource(PhaseBackfill, staticPairSource(PairCounters{
				Backfill: BackfillCounters{DocsApplied: 42},
			}))
			applyOutcome(tc.drain, tc.fail, tc.failFirst, tracker.MarkDraining, tracker.RecordFailure)

			assertReporterStatePhase(t, tracker, tc.wantLiveState, PhaseBackfill, "live run")
			if got := tracker.FinalizeProcessState(tc.candidate); got != tc.wantTerminalState {
				t.Fatalf("FinalizeProcessState(%q) = %q, want %q", tc.candidate, got, tc.wantTerminalState)
			}
			assertReporterStatePhase(t, tracker, tc.wantTerminalState, tc.wantTerminalPhase, "finalized run")

			// Post-finalize mutators (including SetPhase("")) and subsequent FinalizeProcessState are no-ops.
			exerciseAllMutators(tracker)
			postCandidate := ProcessStateFailed
			if tc.wantTerminalState == ProcessStateFailed {
				postCandidate = ProcessStateDone
			}
			if got := tracker.FinalizeProcessState(postCandidate); got != tc.wantTerminalState {
				t.Fatalf("second FinalizeProcessState(%q) = %q, want %q", postCandidate, got, tc.wantTerminalState)
			}
			assertReporterStatePhase(t, tracker, tc.wantTerminalState, tc.wantTerminalPhase, "post-finalize run")

			raw := tracker.CollectRawCounters()
			if raw.ProcessState != tc.wantTerminalState || raw.Phase != tc.wantTerminalPhase {
				t.Fatalf("CollectRawCounters() state/phase = (%q, %q), want (%q, %q)", raw.ProcessState, raw.Phase, tc.wantTerminalState, tc.wantTerminalPhase)
			}
			if raw.Backfill.DocsApplied != 42 || raw.CDC.EventsApplied != 0 {
				t.Fatalf("post-finalize mutators altered sources: %+v", raw)
			}
		})

		t.Run("pair/"+tc.name, func(t *testing.T) {
			t.Parallel()

			tracker := NewRunTracker(2)
			tracker.MarkRunning()
			p0 := tracker.Pair(0)
			p0.SetPhase(PhaseBackfill)
			p0.RegisterSource(PhaseBackfill, staticPairSource(PairCounters{
				Backfill: BackfillCounters{DocsApplied: 42},
			}))
			applyOutcome(tc.drain, tc.fail, tc.failFirst, p0.MarkDraining, p0.RecordFailure)

			assertPairStatePhase(t, p0, tc.wantLiveState, PhaseBackfill, "live pair 0")
			if got := p0.FinalizeProcessState(tc.candidate); got != tc.wantTerminalState {
				t.Fatalf("Pair(0).FinalizeProcessState(%q) = %q, want %q", tc.candidate, got, tc.wantTerminalState)
			}
			assertPairStatePhase(t, p0, tc.wantTerminalState, tc.wantTerminalPhase, "finalized pair 0")

			// Post-finalize pair mutators are no-ops and never leak into sibling or run state.
			exerciseAllPairMutators(p0)
			postCandidate := ProcessStateFailed
			if tc.wantTerminalState == ProcessStateFailed {
				postCandidate = ProcessStateDone
			}
			if got := p0.FinalizeProcessState(postCandidate); got != tc.wantTerminalState {
				t.Fatalf("second Pair(0).FinalizeProcessState(%q) = %q, want %q", postCandidate, got, tc.wantTerminalState)
			}
			assertPairStatePhase(t, p0, tc.wantTerminalState, tc.wantTerminalPhase, "post-finalize pair 0")
			assertReporterStatePhase(t, tracker, ProcessStateRunning, "", "run unaffected by pair 0")
			assertPairStatePhase(t, tracker.Pair(1), ProcessStateInitializing, "", "pair 1 unaffected by pair 0")

			raw := tracker.CollectRawCounters()
			if raw.Pairs[0].Counters.Backfill.DocsApplied != 42 || raw.Pairs[0].Counters.CDC.EventsApplied != 0 {
				t.Fatalf("post-finalize pair mutators altered sources: %+v", raw.Pairs[0])
			}
		})
	}

	t.Run("SetPhase and MarkRunning do not override draining or failure overlay", func(t *testing.T) {
		t.Parallel()

		drainingRun := NewRunTracker(1)
		drainingRun.SetPhase(PhaseBackfill)
		drainingRun.MarkDraining()
		drainingRun.MarkRunning()
		assertReporterStatePhase(t, drainingRun, ProcessStateDraining, PhaseBackfill, "run MarkRunning while draining")
		drainingRun.SetPhase(PhaseStreamingCDC)
		assertReporterStatePhase(t, drainingRun, ProcessStateDraining, PhaseStreamingCDC, "run SetPhase while draining")

		failedRun := NewRunTracker(1)
		failedRun.SetPhase(PhaseBackfill)
		failedRun.RecordFailure()
		failedRun.MarkRunning()
		assertReporterStatePhase(t, failedRun, ProcessStateFailed, PhaseBackfill, "run MarkRunning after RecordFailure")
		failedRun.SetPhase(PhaseStreamingCDC)
		assertReporterStatePhase(t, failedRun, ProcessStateFailed, PhaseStreamingCDC, "run SetPhase after RecordFailure")

		drainingPair := NewRunTracker(1)
		drainingPair.Pair(0).SetPhase(PhaseBackfill)
		drainingPair.Pair(0).MarkDraining()
		drainingPair.Pair(0).MarkRunning()
		assertPairStatePhase(t, drainingPair.Pair(0), ProcessStateDraining, PhaseBackfill, "pair MarkRunning while draining")
		drainingPair.Pair(0).SetPhase(PhaseStreamingCDC)
		assertPairStatePhase(t, drainingPair.Pair(0), ProcessStateDraining, PhaseStreamingCDC, "pair SetPhase while draining")

		failedPair := NewRunTracker(1)
		failedPair.Pair(0).SetPhase(PhaseBackfill)
		failedPair.Pair(0).RecordFailure()
		failedPair.Pair(0).MarkRunning()
		assertPairStatePhase(t, failedPair.Pair(0), ProcessStateFailed, PhaseBackfill, "pair MarkRunning after RecordFailure")
		failedPair.Pair(0).SetPhase(PhaseStreamingCDC)
		assertPairStatePhase(t, failedPair.Pair(0), ProcessStateFailed, PhaseStreamingCDC, "pair SetPhase after RecordFailure")
	})

	t.Run("run MarkDraining overlays live pairs and releases unstarted pairs on finalize", func(t *testing.T) {
		t.Parallel()

		tracker := NewRunTracker(5)
		tracker.SetPhase(PhasePreflight)

		// Pair 0 completed cleanly before drain.
		tracker.Pair(0).SetPhase(PhaseBackfill)
		tracker.Pair(0).FinalizeProcessState(ProcessStateDone)

		// Pair 1 is live in STREAMING_CDC.
		tracker.Pair(1).SetPhase(PhaseStreamingCDC)

		// Pair 2 already failed in BACKFILL.
		tracker.Pair(2).SetPhase(PhaseBackfill)
		tracker.Pair(2).RecordFailure()

		// Pair 3 never started (INITIALIZING / "").
		// Pair 4 is live in BACKFILL and left unfinalized when the run finalizes.
		tracker.Pair(4).SetPhase(PhaseBackfill)

		tracker.MarkDraining()

		assertReporterStatePhase(t, tracker, ProcessStateDraining, PhasePreflight, "draining run preserves run phase")
		assertPairStatePhase(t, tracker.Pair(0), ProcessStateDone, "", "finalized pair stays DONE")
		assertPairStatePhase(t, tracker.Pair(1), ProcessStateDraining, PhaseStreamingCDC, "live pair inherits DRAINING and keeps phase")
		assertPairStatePhase(t, tracker.Pair(2), ProcessStateFailed, PhaseBackfill, "failed pair keeps FAILED > DRAINING")
		assertPairStatePhase(t, tracker.Pair(3), ProcessStateDraining, "", "unstarted pair inherits DRAINING while run is live")
		assertPairStatePhase(t, tracker.Pair(4), ProcessStateDraining, PhaseBackfill, "live unfinalized pair inherits DRAINING and keeps phase")

		rawDraining := tracker.CollectRawCounters()
		wantDrainingPairs := []PairRawCounters{
			{PairIndex: 0, ProcessState: ProcessStateDone, Phase: ""},
			{PairIndex: 1, ProcessState: ProcessStateDraining, Phase: PhaseStreamingCDC},
			{PairIndex: 2, ProcessState: ProcessStateFailed, Phase: PhaseBackfill},
			{PairIndex: 3, ProcessState: ProcessStateDraining, Phase: ""},
			{PairIndex: 4, ProcessState: ProcessStateDraining, Phase: PhaseBackfill},
		}
		if diff := cmp.Diff(wantDrainingPairs, rawDraining.Pairs); diff != "" {
			t.Fatalf("draining raw.Pairs mismatch (-want +got):\n%s", diff)
		}

		// Live pairs 1 and 2 finalize individually while pair 3 remains unstarted and pair 4 remains unfinalized.
		if got := tracker.Pair(1).FinalizeProcessState(ProcessStateInterrupted); got != ProcessStateInterrupted {
			t.Fatalf("Pair(1).FinalizeProcessState(INTERRUPTED) = %q, want %q", got, ProcessStateInterrupted)
		}
		if got := tracker.Pair(2).FinalizeProcessState(ProcessStateInterrupted); got != ProcessStateFailed {
			t.Fatalf("Pair(2).FinalizeProcessState(INTERRUPTED) = %q, want %q", got, ProcessStateFailed)
		}

		if got := tracker.FinalizeProcessState(ProcessStateInterrupted); got != ProcessStateInterrupted {
			t.Fatalf("FinalizeProcessState(INTERRUPTED) = %q, want %q", got, ProcessStateInterrupted)
		}

		// Once run finalizes, unfinalized pairs release inherited DRAINING instead of staying stuck in DRAINING.
		assertReporterStatePhase(t, tracker, ProcessStateInterrupted, PhasePreflight, "interrupted run preserves PREFLIGHT")
		assertPairStatePhase(t, tracker.Pair(3), ProcessStateInitializing, "", "unstarted pair released from DRAINING on run finalize")
		assertPairStatePhase(t, tracker.Pair(4), ProcessStateRunning, PhaseBackfill, "live unfinalized pair released from DRAINING on run finalize")

		// Post-run-finalize pair mutators (including FinalizeProcessState on tracked and untouched pairs) are no-ops.
		if got := tracker.Pair(1).FinalizeProcessState(ProcessStateDone); got != ProcessStateInterrupted {
			t.Fatalf("post-run-finalize Pair(1).FinalizeProcessState(DONE) = %q, want %q", got, ProcessStateInterrupted)
		}
		assertPairStatePhase(t, tracker.Pair(1), ProcessStateInterrupted, PhaseStreamingCDC, "already-finalized pair unchanged post-run-finalize")
		if got := tracker.Pair(4).FinalizeProcessState(ProcessStateDone); got != ProcessStateRunning {
			t.Fatalf("post-run-finalize Pair(4).FinalizeProcessState(DONE) = %q, want %q", got, ProcessStateRunning)
		}
		assertPairStatePhase(t, tracker.Pair(4), ProcessStateRunning, PhaseBackfill, "live unfinalized pair unchanged post-run-finalize")
		if got := tracker.Pair(3).FinalizeProcessState(ProcessStateDone); got != ProcessStateInitializing {
			t.Fatalf("post-run-finalize Pair(3).FinalizeProcessState(DONE) = %q, want %q", got, ProcessStateInitializing)
		}
		if got := tracker.Pair(6).FinalizeProcessState(ProcessStateDone); got != ProcessStateInitializing {
			t.Fatalf("post-run-finalize Pair(6).FinalizeProcessState(DONE) = %q, want %q", got, ProcessStateInitializing)
		}
		tracker.Pair(3).MarkRunning()
		tracker.Pair(3).SetPhase(PhaseBackfill)
		tracker.Pair(6).RegisterSource(PhaseBackfill, staticPairSource(PairCounters{Backfill: BackfillCounters{DocsRead: 99}}))
		rawAfterFinalize := tracker.CollectRawCounters()
		if rawAfterFinalize.DatabasePairs != 5 || rawAfterFinalize.Backfill.DocsRead != 0 {
			t.Fatalf("post-run-finalize pair mutators modified pairs: %+v", rawAfterFinalize)
		}
	})
}

func TestRunTrackerConfiguredVsDynamicPairsAndPruning(t *testing.T) {
	t.Parallel()

	t.Run("configured pairs always emitted and never pruned", func(t *testing.T) {
		t.Parallel()

		tracker := NewRunTracker(2)
		raw := tracker.CollectRawCounters()
		want := RawCounters{
			ProcessState:  ProcessStateInitializing,
			DatabasePairs: 2,
			Pairs: []PairRawCounters{
				{PairIndex: 0, ProcessState: ProcessStateInitializing},
				{PairIndex: 1, ProcessState: ProcessStateInitializing},
			},
		}
		if diff := cmp.Diff(want, raw); diff != "" {
			t.Fatalf("initial configured CollectRawCounters() mismatch (-want +got):\n%s", diff)
		}

		// Read-only Pair(5) and SetPhase("") / nil unregister / ClearSources on untouched dynamic pair do not allocate.
		assertPairStatePhase(t, tracker.Pair(5), ProcessStateInitializing, "", "read-only Pair(5)")
		tracker.Pair(5).SetPhase("")
		tracker.Pair(5).RegisterSource(PhaseBackfill, nil)
		tracker.Pair(5).ClearSources()
		if got := tracker.CollectRawCounters().DatabasePairs; got != 2 {
			t.Fatalf("DatabasePairs after non-allocating Pair(5) calls = %d, want 2", got)
		}

		// ClearSources on configured pair 0 preserves its entry.
		tracker.Pair(0).RegisterSource(PhaseBackfill, staticPairSource(PairCounters{Backfill: BackfillCounters{DocsRead: 5}}))
		tracker.Pair(0).ClearSources()
		if got := tracker.CollectRawCounters().DatabasePairs; got != 2 {
			t.Fatalf("DatabasePairs after configured ClearSources = %d, want 2", got)
		}
	})

	t.Run("zero-value and negative pairCount dynamic pruning", func(t *testing.T) {
		t.Parallel()

		zero := &RunTracker{}
		assertReporterStatePhase(t, zero, ProcessStateInitializing, "", "zero-value")
		if diff := cmp.Diff(RawCounters{ProcessState: ProcessStateInitializing}, zero.CollectRawCounters()); diff != "" {
			t.Fatalf("zero-value initial CollectRawCounters() mismatch (-want +got):\n%s", diff)
		}

		// Source-only dynamic pairs appear sorted by PairIndex ASC and prune on ClearSources / nil unregister.
		zero.Pair(2).RegisterSource(PhaseStreamingCDC, staticPairSource(PairCounters{CDC: CDCCounters{EventsApplied: 3}}))
		zero.Pair(0).RegisterSource(PhaseBackfill, staticPairSource(PairCounters{Backfill: BackfillCounters{DocsRead: 4}}))
		got := zero.CollectRawCounters()
		if got.DatabasePairs != 2 || got.Pairs[0].PairIndex != 0 || got.Pairs[1].PairIndex != 2 {
			t.Fatalf("dynamic pairs ordering mismatch: %+v", got)
		}

		zero.Pair(2).RegisterSource(PhaseStreamingCDC, nil)
		if got := zero.CollectRawCounters().DatabasePairs; got != 1 {
			t.Fatalf("after nil unregister DatabasePairs = %d, want 1", got)
		}
		zero.Pair(0).ClearSources()
		gotPruned := zero.CollectRawCounters()
		if gotPruned.DatabasePairs != 0 || gotPruned.Pairs != nil {
			t.Fatalf("after ClearSources expected empty nil Pairs, got %+v", gotPruned)
		}

		// Lifecycle-mutated dynamic pairs persist across ClearSources, even after SetPhase("").
		zero.Pair(3).SetPhase(PhaseBackfill)
		zero.Pair(3).SetPhase("")
		zero.Pair(3).RegisterSource(PhaseBackfill, staticPairSource(PairCounters{Backfill: BackfillCounters{DocsRead: 10}}))
		zero.Pair(3).ClearSources()
		gotPersisted := zero.CollectRawCounters()
		if gotPersisted.DatabasePairs != 1 || len(gotPersisted.Pairs) != 1 {
			t.Fatalf("lifecycle-mutated dynamic pair pruned unexpectedly: %+v", gotPersisted)
		}
		if gotPersisted.Pairs[0].PairIndex != 3 || gotPersisted.Pairs[0].ProcessState != ProcessStateRunning || gotPersisted.Pairs[0].Phase != "" {
			t.Fatalf("unexpected persisted pair 3 state: %+v", gotPersisted.Pairs[0])
		}

		// Dynamic pair touched only by MarkRunning persists across RegisterSource + ClearSources as RUNNING / "".
		zero.Pair(4).MarkRunning()
		zero.Pair(4).RegisterSource(PhaseBackfill, staticPairSource(PairCounters{Backfill: BackfillCounters{DocsRead: 20}}))
		zero.Pair(4).ClearSources()
		gotMarkRunning := zero.CollectRawCounters()
		wantPersisted := []PairRawCounters{
			{PairIndex: 3, ProcessState: ProcessStateRunning, Phase: ""},
			{PairIndex: 4, ProcessState: ProcessStateRunning, Phase: ""},
		}
		if gotMarkRunning.DatabasePairs != 2 {
			t.Fatalf("DatabasePairs after MarkRunning dynamic ClearSources = %d, want 2", gotMarkRunning.DatabasePairs)
		}
		if diff := cmp.Diff(wantPersisted, gotMarkRunning.Pairs); diff != "" {
			t.Fatalf("persisted dynamic pairs mismatch (-want +got):\n%s", diff)
		}

		clamped := NewRunTracker(-3)
		if got := clamped.CollectRawCounters().DatabasePairs; got != 0 {
			t.Fatalf("NewRunTracker(-3) DatabasePairs = %d, want 0", got)
		}
		clamped.Pair(0).RegisterSource(PhaseBackfill, staticPairSource(PairCounters{}))
		if got := clamped.CollectRawCounters().DatabasePairs; got != 1 {
			t.Fatalf("NewRunTracker(-3) after RegisterSource DatabasePairs = %d, want 1", got)
		}
		clamped.Pair(0).ClearSources()
		if got := clamped.CollectRawCounters().DatabasePairs; got != 0 {
			t.Fatalf("NewRunTracker(-3) after ClearSources DatabasePairs = %d, want 0", got)
		}
	})
}

func TestRunTrackerLockFreeCallbackInvocation(t *testing.T) {
	t.Parallel()

	tracker := NewRunTracker(1)
	gate := newTestGate()
	defer gate.release()

	var (
		reentrantRunState  ProcessState
		reentrantRunPhase  Phase
		reentrantPairState ProcessState
		reentrantPairPhase Phase
	)
	tracker.Pair(0).RegisterSource(PhaseBackfill, PairCounterFunc(func() PairCounters {
		gate.enterOnce()
		reentrantRunState = tracker.ProcessState()
		reentrantRunPhase = tracker.Phase()
		reentrantPairState = tracker.Pair(0).ProcessState()
		reentrantPairPhase = tracker.Pair(0).Phase()
		return PairCounters{Backfill: BackfillCounters{DocsRead: 7}}
	}))

	collectDone := make(chan RawCounters, 1)
	go func() {
		collectDone <- tracker.CollectRawCounters()
	}()

	gate.waitEntered(t)

	// While CollectRawCounters is blocked inside the callback, concurrent mutators and readers must not block.
	mutatorDone := make(chan struct{})
	go func() {
		tracker.SetPhase(PhasePreflight)
		tracker.Pair(0).SetPhase(PhaseBackfill)
		_ = tracker.ProcessState()
		_ = tracker.Pair(0).Phase()
		close(mutatorDone)
	}()

	waitSignal(t, mutatorDone, "concurrent SetPhase while callback blocked")
	gate.release()

	select {
	case raw := <-collectDone:
		if raw.Backfill.DocsRead != 7 {
			t.Fatalf("CollectRawCounters().Backfill.DocsRead = %d, want 7", raw.Backfill.DocsRead)
		}
		if reentrantRunState != ProcessStateRunning || reentrantRunPhase != PhasePreflight {
			t.Fatalf("re-entrant run state/phase = (%q, %q), want (RUNNING, PREFLIGHT)", reentrantRunState, reentrantRunPhase)
		}
		if reentrantPairState != ProcessStateRunning || reentrantPairPhase != PhaseBackfill {
			t.Fatalf("re-entrant pair state/phase = (%q, %q), want (RUNNING, BACKFILL)", reentrantPairState, reentrantPairPhase)
		}
	case <-time.After(testSyncTimeout):
		t.Fatal("timed out waiting for CollectRawCounters to finish after releasing gate")
	}
}

func TestRunTrackerNilZeroValueNoopAndComparableHandles(t *testing.T) {
	t.Parallel()

	t.Run("nil RunTracker and negative Pair index", func(t *testing.T) {
		t.Parallel()

		var tracker *RunTracker
		exerciseAllMutators(tracker)

		assertReporterStatePhase(t, tracker, ProcessStateInitializing, "", "nil RunTracker")
		assertPairStatePhase(t, tracker.Pair(0), ProcessStateInitializing, "", "nil RunTracker.Pair(0)")
		if diff := cmp.Diff(RawCounters{ProcessState: ProcessStateInitializing}, tracker.CollectRawCounters()); diff != "" {
			t.Fatalf("nil CollectRawCounters() mismatch (-want +got):\n%s", diff)
		}
		if got := tracker.FinalizeProcessState(ProcessStateInterrupted); got != ProcessStateInterrupted {
			t.Fatalf("nil FinalizeProcessState(INTERRUPTED) = %q, want %q", got, ProcessStateInterrupted)
		}

		live := NewRunTracker(1)
		negPair := live.Pair(-1)
		exerciseAllPairMutators(negPair)
		assertPairStatePhase(t, negPair, ProcessStateInitializing, "", "negative Pair(-1)")
		if got := negPair.FinalizeProcessState(ProcessStateFailed); got != ProcessStateFailed {
			t.Fatalf("Pair(-1).FinalizeProcessState(FAILED) = %q, want %q", got, ProcessStateFailed)
		}
		if got := live.Pair(0) == live.Pair(0); !got {
			t.Fatalf("expected comparable PairTracker handles for same pairIndex")
		}
		if got := live.Pair(0) == live.Pair(1); got {
			t.Fatalf("expected Pair(0) != Pair(1)")
		}
	})

	t.Run("nil PairCounterFunc, NoopReporter, and NoopPairReporter", func(t *testing.T) {
		t.Parallel()

		var fn PairCounterFunc
		if diff := cmp.Diff(PairCounters{}, fn.CollectPairCounters()); diff != "" {
			t.Fatalf("nil PairCounterFunc mismatch (-want +got):\n%s", diff)
		}

		for _, r := range []Reporter{NoopReporter{}, &NoopReporter{}} {
			exerciseAllMutators(r)
			assertReporterStatePhase(t, r, ProcessStateInitializing, "", "NoopReporter")
			assertPairStatePhase(t, r.Pair(0), ProcessStateInitializing, "", "NoopReporter.Pair(0)")
			if diff := cmp.Diff(RawCounters{ProcessState: ProcessStateInitializing}, r.CollectRawCounters()); diff != "" {
				t.Fatalf("NoopReporter.CollectRawCounters() mismatch (-want +got):\n%s", diff)
			}
			for _, candidate := range []ProcessState{ProcessStateDone, ProcessStateInterrupted, ProcessStateFailed} {
				if got := r.FinalizeProcessState(candidate); got != candidate {
					t.Fatalf("NoopReporter.FinalizeProcessState(%q) = %q, want %q", candidate, got, candidate)
				}
			}
		}

		for _, pr := range []PairReporter{NoopPairReporter{}, &NoopPairReporter{}} {
			exerciseAllPairMutators(pr)
			assertPairStatePhase(t, pr, ProcessStateInitializing, "", "NoopPairReporter")
			for _, candidate := range []ProcessState{ProcessStateDone, ProcessStateInterrupted, ProcessStateFailed} {
				if got := pr.FinalizeProcessState(candidate); got != candidate {
					t.Fatalf("NoopPairReporter.FinalizeProcessState(%q) = %q, want %q", candidate, got, candidate)
				}
			}
		}
	})
}

func TestRunTrackerSchemaVersion1WithRateTracker(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 12, 8, 5, 0, 0, 0, time.UTC)
	meta := Metadata{PID: 4321, Mode: "live", DryRun: false}

	tracker := NewRunTracker(1)
	tracker.SetPhase(PhasePreflight)

	assertSnapshotJSON := func(snap Snapshot, wantPhase Phase, wantDLQRetry bool) {
		t.Helper()
		data, err := json.Marshal(snap)
		if err != nil {
			t.Fatalf("json.Marshal(%s) error = %v", wantPhase, err)
		}
		var decoded map[string]any
		if err := json.Unmarshal(data, &decoded); err != nil {
			t.Fatalf("json.Unmarshal(%s) error = %v", wantPhase, err)
		}
		if decoded["schema_version"] != float64(SchemaVersion) {
			t.Fatalf("schema_version = %v, want %d", decoded["schema_version"], SchemaVersion)
		}
		if decoded["phase"] != string(wantPhase) {
			t.Fatalf("phase = %v, want %q", decoded["phase"], wantPhase)
		}
		dlqRetry, hasDLQRetry := decoded["dlq_retry"]
		if wantDLQRetry && !hasDLQRetry {
			t.Fatalf("expected dlq_retry to be present when non-nil")
		}
		if !wantDLQRetry && hasDLQRetry {
			t.Fatalf("expected dlq_retry to be omitted when nil, got %v", dlqRetry)
		}
	}

	rt := NewRateTracker(t0)
	rawPreflight := tracker.CollectRawCounters()
	rt.Record(t0.Add(time.Second), rawPreflight)
	snapPreflight := rt.Compute(t0.Add(time.Second), meta, rawPreflight)
	assertSnapshotJSON(snapPreflight, PhasePreflight, false)

	// Transition run to RUNNING with empty active phase while pair 0 reports BACKFILL and RETRY_DLQ counters.
	tracker.SetPhase("")
	tracker.MarkRunning()
	tracker.Pair(0).SetPhase(PhaseBackfill)
	tracker.Pair(0).RegisterSource(PhaseBackfill, staticPairSource(PairCounters{
		Backfill: BackfillCounters{DocsRead: 100, DocsApplied: 80, BytesRead: 4000},
	}))
	tracker.Pair(0).RegisterSource(PhaseRetryDLQ, staticPairSource(PairCounters{
		DLQRetry: &DLQRetryCounters{
			TargetPhase:         "BACKFILL",
			ErrorCategoryFilter: "transient",
			RecordsTotal:        12,
			RecordsAttempted:    6,
			RecordsSucceeded:    5,
			RecordsFailed:       1,
			RecordsRemaining:    6,
		},
	}))
	rawRunning := tracker.CollectRawCounters()
	rt.Record(t0.Add(2*time.Second), rawRunning)
	// Mutating caller-owned Pairs slice after Record must not affect RateTracker history.
	rawRunning.Pairs[0].Counters.Backfill.DocsRead = 99999
	snapRunning := rt.Compute(t0.Add(2*time.Second), meta, rawRunning)
	assertSnapshotJSON(snapRunning, "", true)
	if snapRunning.Rates.Window10s.BackfillAppliedDocsPerSec <= 0 {
		t.Fatalf("expected positive BackfillAppliedDocsPerSec, got %v", snapRunning.Rates.Window10s.BackfillAppliedDocsPerSec)
	}
}

func TestRunTrackerConcurrentStress(t *testing.T) {
	t.Parallel()

	tracker := NewRunTracker(2)
	const workers = 8
	const iterations = 150

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		go func(workerID int) {
			defer wg.Done()
			phases := []Phase{
				PhaseStarting,
				PhasePreflight,
				PhaseCaptureResumeToken,
				PhaseBackfill,
				PhaseRetryDLQ,
				PhaseStreamingCDC,
				PhaseDraining,
				PhaseDone,
				PhaseFailed,
				"",
			}
			for i := range iterations {
				pair := (workerID + i) % 4
				p := phases[i%len(phases)]
				pr := tracker.Pair(pair)
				if i%5 == 0 {
					tracker.MarkRunning()
					pr.MarkRunning()
				}
				tracker.SetPhase(p)
				pr.SetPhase(p)
				pr.RegisterSource(p, staticPairSource(PairCounters{
					Backfill: BackfillCounters{DocsRead: 1},
					CDC:      CDCCounters{EventsRead: 1},
					DLQRetry: &DLQRetryCounters{
						TargetPhase:         "BACKFILL",
						ErrorCategoryFilter: "transient",
						RecordsTotal:        1,
					},
				}))
				if i%11 == 0 {
					pr.SetPhase(PhaseCaptureResumeToken)
				}
				if i%13 == 0 {
					pr.ClearSources()
				}
				if i%17 == 0 {
					tracker.MarkDraining()
					pr.MarkDraining()
				}
				if i%23 == 0 {
					tracker.RecordFailure()
					pr.RecordFailure()
				}
				_ = tracker.ProcessState()
				_ = tracker.Phase()
				_ = pr.ProcessState()
				_ = pr.Phase()
				_ = tracker.CollectRawCounters()
				if i == iterations-1 {
					pr.FinalizeProcessState(ProcessStateDone)
					tracker.FinalizeProcessState(ProcessStateDone)
				}
			}
		}(w)
	}
	wg.Wait()

	final := tracker.ProcessState()
	switch final {
	case ProcessStateDone, ProcessStateInterrupted, ProcessStateFailed:
	default:
		t.Fatalf("final ProcessState() = %q, want terminal process state", final)
	}
}
