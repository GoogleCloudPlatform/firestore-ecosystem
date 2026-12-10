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

func assertReporterPhase(t *testing.T, r Reporter, want Phase, desc string) {
	t.Helper()
	if got := r.Phase(); got != want {
		t.Fatalf("%s: Phase() = %q, want %q", desc, got, want)
	}
}

func staticPairSource(pc PairCounters) PairCounterFunc {
	return func() PairCounters { return pc }
}

func exerciseAllMutators(r Reporter) {
	r.SetPhase(PhaseStreamingCDC)
	r.RegisterPairSource(0, PhaseStreamingCDC, staticPairSource(PairCounters{
		CDC: CDCCounters{EventsApplied: 99},
	}))
	r.ClearPairSources(0)
	r.MarkDraining()
	r.RecordFailure()
}

func TestRunTrackerSetPhaseLifecycle(t *testing.T) {
	t.Parallel()

	tracker := NewRunTracker(2)
	assertReporterPhase(t, tracker, PhaseStarting, "initial")

	for _, next := range []Phase{
		PhasePreflight,
		PhaseCaptureResumeToken,
		PhaseBackfill,
		PhaseRetryDLQ,
		PhaseStreamingCDC,
	} {
		tracker.SetPhase(next)
		assertReporterPhase(t, tracker, next, fmt.Sprintf("forward SetPhase(%s)", next))
	}

	// Backward transitions (such as recovery epoch rollovers) and custom live phases are accepted.
	tracker.SetPhase(PhaseCaptureResumeToken)
	assertReporterPhase(t, tracker, PhaseCaptureResumeToken, "backward rollover SetPhase(CAPTURE_RESUME_TOKEN)")

	custom := Phase("CUSTOM_LIVE_STEP")
	tracker.SetPhase(custom)
	assertReporterPhase(t, tracker, custom, "custom live phase")

	if got := tracker.FinalizePhase(PhaseDone); got != PhaseDone {
		t.Fatalf("FinalizePhase(DONE) = %q, want %q", got, PhaseDone)
	}
	assertReporterPhase(t, tracker, PhaseDone, "after FinalizePhase(DONE)")

	// Post-finalize SetPhase is a no-op.
	tracker.SetPhase(PhaseBackfill)
	assertReporterPhase(t, tracker, PhaseDone, "post-finalize SetPhase(BACKFILL)")
}

func TestRunTrackerSetPhaseIgnoresEmptyOverlayAndTerminalPhases(t *testing.T) {
	t.Parallel()

	tracker := NewRunTracker(1)
	tracker.SetPhase(PhaseBackfill)
	assertReporterPhase(t, tracker, PhaseBackfill, "initial live phase")

	for _, ignored := range []Phase{"", PhaseDraining, PhaseDone, PhaseInterrupted, PhaseFailed} {
		tracker.SetPhase(ignored)
		assertReporterPhase(t, tracker, PhaseBackfill, fmt.Sprintf("after ignored SetPhase(%q)", ignored))
	}

	// Verify terminal lock state was not engaged by ignored terminal phases.
	tracker.SetPhase(PhaseStreamingCDC)
	assertReporterPhase(t, tracker, PhaseStreamingCDC, "valid SetPhase after ignored phases")

	if got := tracker.FinalizePhase(PhaseDone); got != PhaseDone {
		t.Fatalf("FinalizePhase(DONE) = %q, want %q", got, PhaseDone)
	}
}

func TestRunTrackerMultiPhaseAggregationOrderAndUnregister(t *testing.T) {
	t.Parallel()

	tracker := NewRunTracker(2)

	var callOrder []string
	recordCall := func(pairIndex int, phase Phase, pc PairCounters) PairCounterFunc {
		return func() PairCounters {
			callOrder = append(callOrder, fmt.Sprintf("%d:%s", pairIndex, phase))
			return pc
		}
	}

	// Register out of order first to verify deterministic (pairIndex ASC, phase ASC) invocation.
	tracker.RegisterPairSource(1, PhaseStreamingCDC, recordCall(1, PhaseStreamingCDC, PairCounters{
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
	}))
	tracker.RegisterPairSource(0, PhaseStreamingCDC, recordCall(0, PhaseStreamingCDC, PairCounters{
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
	}))
	tracker.RegisterPairSource(0, PhaseBackfill, recordCall(0, PhaseBackfill, PairCounters{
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
	}))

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
	tracker.RegisterPairSource(0, PhaseRetryDLQ, recordCall(0, PhaseRetryDLQ, PairCounters{
		DLQCount:      4,
		DLQByCategory: DLQCategoryCounts{Transient: 2, Permanent: 1, Unknown: 1},
	}))
	tracker.RegisterPairSource(1, PhaseBackfill, recordCall(1, PhaseBackfill, PairCounters{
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
		Phase:         PhaseStarting,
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
	}
	if diff := cmp.Diff(wantAll, gotAll); diff != "" {
		t.Fatalf("aggregated RawCounters mismatch (-want +got):\n%s", diff)
	}

	// Replace only (0, PhaseRetryDLQ) and unregister only (1, PhaseBackfill) with nil.
	tracker.RegisterPairSource(0, PhaseRetryDLQ, staticPairSource(PairCounters{DLQCount: 9}))
	tracker.RegisterPairSource(1, PhaseBackfill, nil)

	gotAfterReplace := tracker.CollectRawCounters()
	if gotAfterReplace.Backfill.DocsRead != 80 {
		t.Fatalf("after unregistering pair 1 backfill DocsRead = %d, want 80", gotAfterReplace.Backfill.DocsRead)
	}
	if gotAfterReplace.DLQCount != 15 {
		t.Fatalf("after replacing pair 0 retry_dlq DLQCount = %d, want 15", gotAfterReplace.DLQCount)
	}
	if gotAfterReplace.DatabasePairs != 2 {
		t.Fatalf("DatabasePairs after replace/unregister = %d, want 2", gotAfterReplace.DatabasePairs)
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
				tracker.RegisterPairSource(i, PhaseRetryDLQ, staticPairSource(pc))
			}

			got := tracker.CollectRawCounters()
			if diff := cmp.Diff(tc.want, got.DLQRetry); diff != "" {
				t.Fatalf("DLQRetry mismatch (-want +got):\n%s", diff)
			}
		})
	}

	t.Run("mutating source pointer after CollectRawCounters does not alias", func(t *testing.T) {
		t.Parallel()

		tracker := NewRunTracker(1)
		sourceRetry := &DLQRetryCounters{
			TargetPhase:         "BACKFILL",
			ErrorCategoryFilter: "transient",
			RecordsTotal:        10,
			RecordsSucceeded:    7,
		}
		tracker.RegisterPairSource(0, PhaseRetryDLQ, staticPairSource(PairCounters{DLQRetry: sourceRetry}))

		got := tracker.CollectRawCounters()
		sourceRetry.RecordsTotal = 999
		sourceRetry.TargetPhase = "CORRUPTED"

		want := &DLQRetryCounters{
			TargetPhase:         "BACKFILL",
			ErrorCategoryFilter: "transient",
			RecordsTotal:        10,
			RecordsSucceeded:    7,
		}
		if diff := cmp.Diff(want, got.DLQRetry); diff != "" {
			t.Fatalf("DLQRetry aliased caller struct (-want +got):\n%s", diff)
		}
	})
}

func TestRunTrackerClearPairSources(t *testing.T) {
	t.Parallel()

	tracker := NewRunTracker(2)
	tracker.SetPhase(PhaseStreamingCDC)
	tracker.RegisterPairSource(0, PhaseBackfill, staticPairSource(PairCounters{Backfill: BackfillCounters{DocsRead: 100}}))
	tracker.RegisterPairSource(0, PhaseStreamingCDC, staticPairSource(PairCounters{CDC: CDCCounters{EventsApplied: 20}}))
	tracker.RegisterPairSource(1, PhaseStreamingCDC, staticPairSource(PairCounters{CDC: CDCCounters{EventsApplied: 50}}))

	// ClearPairSources(0) clears only pair 0 sources and keeps phase & pair 1 intact.
	tracker.ClearPairSources(0)
	tracker.ClearPairSources(-1)
	gotAfterClear := tracker.CollectRawCounters()
	wantAfterClear := RawCounters{
		Phase:         PhaseStreamingCDC,
		DatabasePairs: 2,
		CDC:           CDCCounters{EventsApplied: 50},
	}
	if diff := cmp.Diff(wantAfterClear, gotAfterClear); diff != "" {
		t.Fatalf("after ClearPairSources(0) mismatch (-want +got):\n%s", diff)
	}
}

func TestRunTrackerOverlaysAndFinalizePrecedence(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name         string
		drain        bool
		fail         bool
		failFirst    bool
		candidate    Phase
		wantLive     Phase
		wantTerminal Phase
	}{
		{
			name:         "clean run finalizes to DONE",
			candidate:    PhaseDone,
			wantLive:     PhaseBackfill,
			wantTerminal: PhaseDone,
		},
		{
			name:         "draining overrides live phase and finalizes to INTERRUPTED",
			drain:        true,
			candidate:    PhaseInterrupted,
			wantLive:     PhaseDraining,
			wantTerminal: PhaseInterrupted,
		},
		{
			name:         "failure beats draining and DONE candidate",
			drain:        true,
			fail:         true,
			candidate:    PhaseDone,
			wantLive:     PhaseFailed,
			wantTerminal: PhaseFailed,
		},
		{
			name:         "failure before draining still reports FAILED and finalizes FAILED",
			drain:        true,
			fail:         true,
			failFirst:    true,
			candidate:    PhaseDone,
			wantLive:     PhaseFailed,
			wantTerminal: PhaseFailed,
		},
		{
			name:         "failure beats INTERRUPTED candidate",
			fail:         true,
			candidate:    PhaseInterrupted,
			wantLive:     PhaseFailed,
			wantTerminal: PhaseFailed,
		},
		{
			name:         "FAILED candidate wins even without RecordFailure",
			candidate:    PhaseFailed,
			wantLive:     PhaseBackfill,
			wantTerminal: PhaseFailed,
		},
		{
			name:         "non-terminal candidate falls back to DONE",
			candidate:    PhaseBackfill,
			wantLive:     PhaseBackfill,
			wantTerminal: PhaseDone,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			tracker := NewRunTracker(1)
			tracker.SetPhase(PhaseBackfill)
			tracker.RegisterPairSource(0, PhaseBackfill, staticPairSource(PairCounters{Backfill: BackfillCounters{DocsApplied: 42}}))
			if tc.failFirst {
				if tc.fail {
					tracker.RecordFailure()
				}
				if tc.drain {
					tracker.MarkDraining()
				}
			} else {
				if tc.drain {
					tracker.MarkDraining()
				}
				if tc.fail {
					tracker.RecordFailure()
				}
			}

			assertReporterPhase(t, tracker, tc.wantLive, "live")
			if got := tracker.FinalizePhase(tc.candidate); got != tc.wantTerminal {
				t.Fatalf("FinalizePhase(%q) = %q, want %q", tc.candidate, got, tc.wantTerminal)
			}

			// Verify absorbing behavior: all mutators and subsequent FinalizePhase calls are no-ops.
			exerciseAllMutators(tracker)
			postCandidate := PhaseFailed
			if tc.wantTerminal == PhaseFailed {
				postCandidate = PhaseDone
			}
			if got := tracker.FinalizePhase(postCandidate); got != tc.wantTerminal {
				t.Fatalf("second FinalizePhase(%q) = %q, want %q", postCandidate, got, tc.wantTerminal)
			}

			raw := tracker.CollectRawCounters()
			if raw.Phase != tc.wantTerminal {
				t.Fatalf("post-finalize CollectRawCounters().Phase = %q, want %q", raw.Phase, tc.wantTerminal)
			}
			if raw.Backfill.DocsApplied != 42 || raw.CDC.EventsApplied != 0 {
				t.Fatalf("post-finalize mutators altered sources: %+v", raw)
			}
		})
	}

	t.Run("SetPhase does not override draining or failure overlay", func(t *testing.T) {
		t.Parallel()

		drainingTracker := NewRunTracker(1)
		drainingTracker.SetPhase(PhaseBackfill)
		drainingTracker.MarkDraining()
		drainingTracker.SetPhase(PhaseStreamingCDC)
		assertReporterPhase(t, drainingTracker, PhaseDraining, "SetPhase while draining")

		failedTracker := NewRunTracker(1)
		failedTracker.SetPhase(PhaseBackfill)
		failedTracker.RecordFailure()
		failedTracker.SetPhase(PhaseStreamingCDC)
		assertReporterPhase(t, failedTracker, PhaseFailed, "SetPhase after RecordFailure")
	})
}

func TestRunTrackerLockFreeCallbackInvocation(t *testing.T) {
	t.Parallel()

	tracker := NewRunTracker(1)
	gate := newTestGate()
	defer gate.release()

	var reentrantPhase Phase
	tracker.RegisterPairSource(0, PhaseBackfill, PairCounterFunc(func() PairCounters {
		gate.enterOnce()
		reentrantPhase = tracker.Phase()
		return PairCounters{Backfill: BackfillCounters{DocsRead: 7}}
	}))

	collectDone := make(chan RawCounters, 1)
	go func() {
		collectDone <- tracker.CollectRawCounters()
	}()

	gate.waitEntered(t)

	// While CollectRawCounters is blocked inside the callback, SetPhase and Phase must not block.
	mutatorDone := make(chan Phase, 1)
	go func() {
		tracker.SetPhase(PhaseBackfill)
		mutatorDone <- tracker.Phase()
	}()

	select {
	case got := <-mutatorDone:
		if got != PhaseBackfill {
			t.Fatalf("concurrent Phase() = %q, want %q", got, PhaseBackfill)
		}
	case <-time.After(testSyncTimeout):
		t.Fatal("timed out on concurrent SetPhase/Phase while callback was blocked")
	}

	gate.release()

	select {
	case raw := <-collectDone:
		if raw.Backfill.DocsRead != 7 {
			t.Fatalf("CollectRawCounters().Backfill.DocsRead = %d, want 7", raw.Backfill.DocsRead)
		}
		if reentrantPhase != PhaseBackfill {
			t.Fatalf("re-entrant tracker.Phase() inside callback = %q, want %q", reentrantPhase, PhaseBackfill)
		}
	case <-time.After(testSyncTimeout):
		t.Fatal("timed out waiting for CollectRawCounters to finish after releasing gate")
	}
}

func TestRunTrackerNilZeroValueInvalidInputsAndNoopReporter(t *testing.T) {
	t.Parallel()

	t.Run("nil RunTracker", func(t *testing.T) {
		t.Parallel()

		var tracker *RunTracker
		exerciseAllMutators(tracker)

		assertReporterPhase(t, tracker, PhaseStarting, "nil")
		if diff := cmp.Diff(RawCounters{Phase: PhaseStarting}, tracker.CollectRawCounters()); diff != "" {
			t.Fatalf("nil CollectRawCounters() mismatch (-want +got):\n%s", diff)
		}
		if got := tracker.FinalizePhase(PhaseInterrupted); got != PhaseInterrupted {
			t.Fatalf("nil FinalizePhase(INTERRUPTED) = %q, want %q", got, PhaseInterrupted)
		}
	})

	t.Run("zero-value RunTracker and negative pairCount", func(t *testing.T) {
		t.Parallel()

		zero := &RunTracker{}
		assertReporterPhase(t, zero, PhaseStarting, "zero-value")
		if diff := cmp.Diff(RawCounters{Phase: PhaseStarting}, zero.CollectRawCounters()); diff != "" {
			t.Fatalf("zero-value initial CollectRawCounters() mismatch (-want +got):\n%s", diff)
		}

		// DatabasePairs dynamically reflects distinct registered pairIndex and shrinks on ClearPairSources.
		zero.RegisterPairSource(0, PhaseBackfill, staticPairSource(PairCounters{}))
		zero.RegisterPairSource(2, PhaseStreamingCDC, staticPairSource(PairCounters{}))
		if got := zero.CollectRawCounters().DatabasePairs; got != 2 {
			t.Fatalf("after registering pairs 0 and 2 DatabasePairs = %d, want 2", got)
		}
		zero.ClearPairSources(2)
		if got := zero.CollectRawCounters().DatabasePairs; got != 1 {
			t.Fatalf("after ClearPairSources(2) DatabasePairs = %d, want 1", got)
		}
		zero.ClearPairSources(0)
		if got := zero.CollectRawCounters().DatabasePairs; got != 0 {
			t.Fatalf("after ClearPairSources(0) DatabasePairs = %d, want 0", got)
		}

		// Invalid inputs are ignored without mutating state.
		zero.RegisterPairSource(-1, PhaseBackfill, staticPairSource(PairCounters{}))
		zero.RegisterPairSource(0, "", staticPairSource(PairCounters{}))
		zero.ClearPairSources(-1)
		if got := zero.CollectRawCounters().DatabasePairs; got != 0 {
			t.Fatalf("after invalid source calls DatabasePairs = %d, want 0", got)
		}
		for _, bad := range []Phase{PhaseDraining, PhaseDone, PhaseInterrupted, PhaseFailed, ""} {
			zero.SetPhase(bad)
		}
		assertReporterPhase(t, zero, PhaseStarting, "after invalid SetPhase inputs")

		zero.SetPhase(PhasePreflight)
		assertReporterPhase(t, zero, PhasePreflight, "after SetPhase(PREFLIGHT)")

		clamped := NewRunTracker(-3)
		if got := clamped.CollectRawCounters().DatabasePairs; got != 0 {
			t.Fatalf("NewRunTracker(-3) DatabasePairs = %d, want 0", got)
		}
		clamped.RegisterPairSource(0, PhaseStarting, staticPairSource(PairCounters{}))
		if got := clamped.CollectRawCounters().DatabasePairs; got != 1 {
			t.Fatalf("NewRunTracker(-3) after RegisterPairSource DatabasePairs = %d, want 1", got)
		}
		clamped.ClearPairSources(0)
		if got := clamped.CollectRawCounters().DatabasePairs; got != 0 {
			t.Fatalf("NewRunTracker(-3) after ClearPairSources DatabasePairs = %d, want 0", got)
		}
	})

	t.Run("nil PairCounterFunc and NoopReporter", func(t *testing.T) {
		t.Parallel()

		var fn PairCounterFunc
		if diff := cmp.Diff(PairCounters{}, fn.CollectPairCounters()); diff != "" {
			t.Fatalf("nil PairCounterFunc mismatch (-want +got):\n%s", diff)
		}

		for _, r := range []Reporter{NoopReporter{}, &NoopReporter{}} {
			exerciseAllMutators(r)
			assertReporterPhase(t, r, PhaseStarting, "NoopReporter")
			if diff := cmp.Diff(RawCounters{Phase: PhaseStarting}, r.CollectRawCounters()); diff != "" {
				t.Fatalf("NoopReporter.CollectRawCounters() mismatch (-want +got):\n%s", diff)
			}
			if got := r.FinalizePhase(PhaseDone); got != PhaseDone {
				t.Fatalf("NoopReporter.FinalizePhase(DONE) = %q, want %q", got, PhaseDone)
			}
			if got := r.FinalizePhase(PhaseInterrupted); got != PhaseInterrupted {
				t.Fatalf("NoopReporter.FinalizePhase(INTERRUPTED) = %q, want %q", got, PhaseInterrupted)
			}
			if got := r.FinalizePhase(PhaseFailed); got != PhaseFailed {
				t.Fatalf("NoopReporter.FinalizePhase(FAILED) = %q, want %q", got, PhaseFailed)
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
	snapPreflight := rt.Compute(t0.Add(time.Second), meta, tracker.CollectRawCounters())
	assertSnapshotJSON(snapPreflight, PhasePreflight, false)

	tracker.SetPhase(PhaseCaptureResumeToken)
	tracker.RegisterPairSource(0, PhaseRetryDLQ, staticPairSource(PairCounters{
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
	snapCapture := rt.Compute(t0.Add(2*time.Second), meta, tracker.CollectRawCounters())
	assertSnapshotJSON(snapCapture, PhaseCaptureResumeToken, true)
}

func TestRunTrackerConcurrentStress(t *testing.T) {
	t.Parallel()

	tracker := NewRunTracker(4)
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
				tracker.SetPhase(p)
				tracker.RegisterPairSource(pair, p, staticPairSource(PairCounters{
					Backfill: BackfillCounters{DocsRead: 1},
					CDC:      CDCCounters{EventsRead: 1},
					DLQRetry: &DLQRetryCounters{
						TargetPhase:         "BACKFILL",
						ErrorCategoryFilter: "transient",
						RecordsTotal:        1,
					},
				}))
				if i%11 == 0 {
					tracker.SetPhase(PhaseCaptureResumeToken)
				}
				if i%13 == 0 {
					tracker.ClearPairSources(pair)
				}
				if i%17 == 0 {
					tracker.MarkDraining()
				}
				if i%23 == 0 {
					tracker.RecordFailure()
				}
				_ = tracker.Phase()
				_ = tracker.CollectRawCounters()
				if i == iterations-1 {
					tracker.FinalizePhase(PhaseDone)
				}
			}
		}(w)
	}
	wg.Wait()

	final := tracker.Phase()
	switch final {
	case PhaseDone, PhaseInterrupted, PhaseFailed:
	default:
		t.Fatalf("final Phase() = %q, want terminal phase", final)
	}
}
