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

func assertJobStatePhase(t *testing.T, jr JobReporter, wantState ProcessState, wantPhase Phase, desc string) {
	t.Helper()
	if got := jr.ProcessState(); got != wantState {
		t.Fatalf("%s: Job.ProcessState() = %q, want %q", desc, got, wantState)
	}
	if got := jr.Phase(); got != wantPhase {
		t.Fatalf("%s: Job.Phase() = %q, want %q", desc, got, wantPhase)
	}
}

func staticJobSource(jc JobCounters) JobCounterFunc {
	return func() JobCounters { return jc }
}

func exerciseAllJobMutators(jr JobReporter) {
	jr.MarkRunning()
	jr.SetPhase(PhaseStreamingCDC)
	jr.SetPhase("")
	jr.RegisterSource(PhaseStreamingCDC, staticJobSource(JobCounters{
		CDC: CDCCounters{EventsApplied: 99},
	}))
	jr.RegisterSource(PhaseBackfill, nil)
	jr.ClearSources()
	jr.MarkDraining()
	jr.RecordFailure()
}

func exerciseAllMutators(r Reporter) {
	r.MarkRunning()
	r.SetPhase(PhaseStreamingCDC)
	r.SetPhase("")
	exerciseAllJobMutators(r.Job("job-0"))
	r.MarkDraining()
	r.RecordFailure()
}

func TestProcessTrackerProcessStateAndPhaseLifecycle(t *testing.T) {
	t.Parallel()

	tracker := NewProcessTracker("job-0", "job-1", "job-2")
	assertReporterStatePhase(t, tracker, ProcessStateInitializing, "", "initial process")
	assertJobStatePhase(t, tracker.Job("job-0"), ProcessStateInitializing, "", "initial job-0")
	assertJobStatePhase(t, tracker.Job("job-1"), ProcessStateInitializing, "", "initial job-1")
	assertJobStatePhase(t, tracker.Job("job-2"), ProcessStateInitializing, "", "initial job-2")

	// Empty SetPhase on INITIALIZING clears phase without promoting to RUNNING.
	tracker.SetPhase("")
	assertReporterStatePhase(t, tracker, ProcessStateInitializing, "", "SetPhase empty on INITIALIZING process")
	tracker.Job("job-0").SetPhase("")
	assertJobStatePhase(t, tracker.Job("job-0"), ProcessStateInitializing, "", "SetPhase empty on INITIALIZING job-0")

	// Job MarkRunning promotes an untouched INITIALIZING job to RUNNING with empty phase without affecting siblings or process state.
	tracker.Job("job-1").MarkRunning()
	assertJobStatePhase(t, tracker.Job("job-1"), ProcessStateRunning, "", "job-1 MarkRunning from INITIALIZING")
	assertJobStatePhase(t, tracker.Job("job-0"), ProcessStateInitializing, "", "job-0 unaffected by job-1 MarkRunning")
	assertJobStatePhase(t, tracker.Job("job-2"), ProcessStateInitializing, "", "job-2 unaffected by job-1 MarkRunning")
	assertReporterStatePhase(t, tracker, ProcessStateInitializing, "", "process unaffected by job-1 MarkRunning")

	// Process-scoped execution phase promotes INITIALIZING -> RUNNING, MarkRunning preserves active phase, and SetPhase("") clears Phase while staying RUNNING.
	tracker.SetPhase(PhasePreflight)
	assertReporterStatePhase(t, tracker, ProcessStateRunning, PhasePreflight, "process SetPhase(PREFLIGHT)")
	assertJobStatePhase(t, tracker.Job("job-0"), ProcessStateInitializing, "", "job-0 unaffected by process SetPhase")

	tracker.MarkRunning()
	assertReporterStatePhase(t, tracker, ProcessStateRunning, PhasePreflight, "process MarkRunning preserves active phase")

	tracker.SetPhase("")
	assertReporterStatePhase(t, tracker, ProcessStateRunning, "", "process SetPhase empty clears active phase")

	tracker.MarkRunning()
	assertReporterStatePhase(t, tracker, ProcessStateRunning, "", "process MarkRunning")

	// job-0 transitions through execution phases, rollover backward transition, custom phase, and clear.
	for _, next := range []Phase{
		PhasePreflight,
		PhaseCaptureResumeToken,
		PhaseBackfill,
		PhaseRetryDLQ,
		PhaseStreamingCDC,
	} {
		tracker.Job("job-0").SetPhase(next)
		assertJobStatePhase(t, tracker.Job("job-0"), ProcessStateRunning, next, fmt.Sprintf("job-0 forward SetPhase(%s)", next))
	}
	assertJobStatePhase(t, tracker.Job("job-2"), ProcessStateInitializing, "", "job-2 remains INITIALIZING")

	// Backward transition (recovery epoch rollover), MarkRunning phase preservation, and custom execution phase are accepted.
	tracker.Job("job-0").SetPhase(PhaseCaptureResumeToken)
	assertJobStatePhase(t, tracker.Job("job-0"), ProcessStateRunning, PhaseCaptureResumeToken, "job-0 backward rollover")

	tracker.Job("job-0").MarkRunning()
	assertJobStatePhase(t, tracker.Job("job-0"), ProcessStateRunning, PhaseCaptureResumeToken, "job-0 MarkRunning preserves active phase")

	custom := Phase("CUSTOM_LIVE_STEP")
	tracker.Job("job-0").SetPhase(custom)
	assertJobStatePhase(t, tracker.Job("job-0"), ProcessStateRunning, custom, "job-0 custom phase")

	tracker.Job("job-0").SetPhase("")
	assertJobStatePhase(t, tracker.Job("job-0"), ProcessStateRunning, "", "job-0 SetPhase empty clears phase")

	// Legacy schema_version 1 lifecycle Phase constants are rejected by both process and job SetPhase.
	tracker.SetPhase(PhasePreflight)
	tracker.Job("job-0").SetPhase(PhaseBackfill)
	for _, legacy := range []Phase{PhaseStarting, PhaseDraining, PhaseDone, PhaseInterrupted, PhaseFailed} {
		tracker.SetPhase(legacy)
		assertReporterStatePhase(t, tracker, ProcessStateRunning, PhasePreflight, fmt.Sprintf("process ignored legacy SetPhase(%q)", legacy))
		tracker.Job("job-0").SetPhase(legacy)
		assertJobStatePhase(t, tracker.Job("job-0"), ProcessStateRunning, PhaseBackfill, fmt.Sprintf("job-0 ignored legacy SetPhase(%q)", legacy))
	}

	// FinalizeProcessState(DONE) clears active Phase on both job and process and locks out post-finalize SetPhase.
	if got := tracker.Job("job-0").FinalizeProcessState(ProcessStateDone); got != ProcessStateDone {
		t.Fatalf("Job(job-0).FinalizeProcessState(DONE) = %q, want %q", got, ProcessStateDone)
	}
	assertJobStatePhase(t, tracker.Job("job-0"), ProcessStateDone, "", "job-0 after FinalizeProcessState(DONE)")
	tracker.Job("job-0").SetPhase(PhaseStreamingCDC)
	assertJobStatePhase(t, tracker.Job("job-0"), ProcessStateDone, "", "job-0 post-finalize SetPhase ignored")

	if got := tracker.FinalizeProcessState(ProcessStateDone); got != ProcessStateDone {
		t.Fatalf("FinalizeProcessState(DONE) = %q, want %q", got, ProcessStateDone)
	}
	assertReporterStatePhase(t, tracker, ProcessStateDone, "", "process after FinalizeProcessState(DONE)")
	tracker.SetPhase(PhaseBackfill)
	assertReporterStatePhase(t, tracker, ProcessStateDone, "", "process post-finalize SetPhase ignored")
}

func TestProcessTrackerRegisterSourceRejectsEmptyAndLegacyPhases(t *testing.T) {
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
		name     string
		tracker  *ProcessTracker
		wantJobs int
	}{
		{name: "zero-value dynamic tracker", tracker: &ProcessTracker{}, wantJobs: 0},
		{name: "configured single-job tracker", tracker: NewProcessTracker("job-0"), wantJobs: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			src := staticJobSource(JobCounters{
				Backfill: BackfillCounters{DocsRead: 42},
				CDC:      CDCCounters{EventsApplied: 11},
			})
			for _, bad := range invalidPhases {
				tc.tracker.Job("job-0").RegisterSource(bad, src)
			}

			raw := tc.tracker.CollectRawCounters()
			if raw.DatabasePairs != tc.wantJobs {
				t.Fatalf("DatabasePairs = %d, want %d", raw.DatabasePairs, tc.wantJobs)
			}
			if len(raw.Jobs) != tc.wantJobs {
				t.Fatalf("len(Jobs) = %d, want %d", len(raw.Jobs), tc.wantJobs)
			}
			if raw.Backfill.DocsRead != 0 || raw.CDC.EventsApplied != 0 {
				t.Fatalf("invalid RegisterSource mutated counters: %+v", raw)
			}
		})
	}
}

func TestProcessTrackerMultiJobAggregationOrderAndClearSources(t *testing.T) {
	t.Parallel()

	// Pre-register in reverse lexicographical order to verify ascending JobID sorting.
	tracker := NewProcessTracker("job-b", "job-a")
	tracker.MarkRunning()
	tracker.Job("job-a").SetPhase(PhaseStreamingCDC)
	tracker.Job("job-b").SetPhase(PhaseBackfill)

	var callOrder []string
	recordCall := func(jobID string, phase Phase, jc JobCounters) JobCounterFunc {
		return func() JobCounters {
			callOrder = append(callOrder, fmt.Sprintf("%s:%s", jobID, phase))
			return jc
		}
	}

	// Register out of order first to verify deterministic (jobID ASC, phase ASC) invocation.
	jobBCDC := JobCounters{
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
	jobACDC := JobCounters{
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
	jobABackfill := JobCounters{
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

	tracker.Job("job-b").RegisterSource(PhaseStreamingCDC, recordCall("job-b", PhaseStreamingCDC, jobBCDC))
	tracker.Job("job-a").RegisterSource(PhaseStreamingCDC, recordCall("job-a", PhaseStreamingCDC, jobACDC))
	tracker.Job("job-a").RegisterSource(PhaseBackfill, recordCall("job-a", PhaseBackfill, jobABackfill))

	gotInitial := tracker.CollectRawCounters()
	wantOrder := []string{"job-a:BACKFILL", "job-a:STREAMING_CDC", "job-b:STREAMING_CDC"}
	if diff := cmp.Diff(wantOrder, callOrder); diff != "" {
		t.Fatalf("CollectJobCounters invocation order mismatch (-want +got):\n%s", diff)
	}
	if gotInitial.DatabasePairs != 2 {
		t.Fatalf("DatabasePairs = %d, want 2", gotInitial.DatabasePairs)
	}

	// Register additional phase sources across the same jobs and re-collect.
	callOrder = nil
	tracker.Job("job-a").RegisterSource(PhaseRetryDLQ, recordCall("job-a", PhaseRetryDLQ, JobCounters{
		DLQCount:      4,
		DLQByCategory: DLQCategoryCounts{Transient: 2, Permanent: 1, Unknown: 1},
	}))
	tracker.Job("job-b").RegisterSource(PhaseBackfill, recordCall("job-b", PhaseBackfill, JobCounters{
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
	wantAllOrder := []string{"job-a:BACKFILL", "job-a:RETRY_DLQ", "job-a:STREAMING_CDC", "job-b:BACKFILL", "job-b:STREAMING_CDC"}
	if diff := cmp.Diff(wantAllOrder, callOrder); diff != "" {
		t.Fatalf("second CollectJobCounters invocation order mismatch (-want +got):\n%s", diff)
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
		Jobs: []JobRawCounters{
			{
				JobID:        "job-a",
				ProcessState: ProcessStateRunning,
				Phase:        PhaseStreamingCDC,
				Counters: JobCounters{
					Backfill:      jobABackfill.Backfill,
					CDC:           jobACDC.CDC,
					DLQCount:      7,
					DLQByCategory: DLQCategoryCounts{Transient: 3, Permanent: 2, Unknown: 2},
					Lag:           jobACDC.Lag,
				},
			},
			{
				JobID:        "job-b",
				ProcessState: ProcessStateRunning,
				Phase:        PhaseBackfill,
				Counters: JobCounters{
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
					CDC:           jobBCDC.CDC,
					DLQCount:      3,
					DLQByCategory: DLQCategoryCounts{Transient: 1, Permanent: 2, Unknown: 0},
					Lag:           jobBCDC.Lag,
				},
			},
		},
	}
	if diff := cmp.Diff(wantAll, gotAll); diff != "" {
		t.Fatalf("aggregated RawCounters mismatch (-want +got):\n%s", diff)
	}

	// Replace only (job-a, PhaseRetryDLQ) and unregister only (job-b, PhaseBackfill) with nil.
	tracker.Job("job-a").RegisterSource(PhaseRetryDLQ, staticJobSource(JobCounters{DLQCount: 9}))
	tracker.Job("job-b").RegisterSource(PhaseBackfill, nil)

	gotAfterReplace := tracker.CollectRawCounters()
	if gotAfterReplace.Backfill.DocsRead != 80 {
		t.Fatalf("after unregistering job-b backfill DocsRead = %d, want 80", gotAfterReplace.Backfill.DocsRead)
	}
	if gotAfterReplace.DLQCount != 15 {
		t.Fatalf("after replacing job-a retry_dlq DLQCount = %d, want 15", gotAfterReplace.DLQCount)
	}
	if gotAfterReplace.Jobs[1].Counters.Backfill.DocsRead != 0 {
		t.Fatalf("job-b backfill DocsRead = %d, want 0", gotAfterReplace.Jobs[1].Counters.Backfill.DocsRead)
	}

	// ClearSources on job-a clears only job-a counters while preserving job-a state/phase and job-b.
	tracker.Job("job-a").ClearSources()
	gotAfterClear := tracker.CollectRawCounters()
	wantAfterClear := RawCounters{
		ProcessState:  ProcessStateRunning,
		DatabasePairs: 2,
		DLQCount:      3,
		DLQByCategory: DLQCategoryCounts{Transient: 1, Permanent: 2, Unknown: 0},
		CDC:           jobBCDC.CDC,
		Lag:           jobBCDC.Lag,
		Jobs: []JobRawCounters{
			{
				JobID:        "job-a",
				ProcessState: ProcessStateRunning,
				Phase:        PhaseStreamingCDC,
			},
			{
				JobID:        "job-b",
				ProcessState: ProcessStateRunning,
				Phase:        PhaseBackfill,
				Counters: JobCounters{
					CDC:           jobBCDC.CDC,
					DLQCount:      3,
					DLQByCategory: DLQCategoryCounts{Transient: 1, Permanent: 2, Unknown: 0},
					Lag:           jobBCDC.Lag,
				},
			},
		},
	}
	if diff := cmp.Diff(wantAfterClear, gotAfterClear); diff != "" {
		t.Fatalf("after Job(job-a).ClearSources() mismatch (-want +got):\n%s", diff)
	}
}

func TestProcessTrackerDLQRetryAggregationAndPointerIsolation(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		entries []JobCounters
		want    *DLQRetryCounters
	}{
		{
			name: "all nil keeps DLQRetry nil",
			entries: []JobCounters{
				{DLQRetry: nil},
				{DLQRetry: nil},
			},
			want: nil,
		},
		{
			name: "nil alongside zero-value produces non-nil zero-value",
			entries: []JobCounters{
				{DLQRetry: nil},
				{DLQRetry: &DLQRetryCounters{}},
			},
			want: &DLQRetryCounters{},
		},
		{
			name: "matching metadata sums counts and preserves labels",
			entries: []JobCounters{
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
			entries: []JobCounters{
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
			entries: []JobCounters{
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
			entries: []JobCounters{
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
			entries: []JobCounters{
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

			jobIDs := make([]string, len(tc.entries))
			for i := range tc.entries {
				jobIDs[i] = fmt.Sprintf("job-%d", i)
			}
			tracker := NewProcessTracker(jobIDs...)
			for i, jc := range tc.entries {
				tracker.Job(jobIDs[i]).RegisterSource(PhaseRetryDLQ, staticJobSource(jc))
			}

			got := tracker.CollectRawCounters()
			if diff := cmp.Diff(tc.want, got.DLQRetry); diff != "" {
				t.Fatalf("process DLQRetry mismatch (-want +got):\n%s", diff)
			}
			for i, jc := range tc.entries {
				if diff := cmp.Diff(jc.DLQRetry, got.Jobs[i].Counters.DLQRetry); diff != "" {
					t.Fatalf("job %s DLQRetry mismatch (-want +got):\n%s", jobIDs[i], diff)
				}
			}
		})
	}

	t.Run("mutating source or process pointer does not alias process or per-job DLQRetry", func(t *testing.T) {
		t.Parallel()

		tracker := NewProcessTracker("job-0")
		sourceRetry := &DLQRetryCounters{
			TargetPhase:         "BACKFILL",
			ErrorCategoryFilter: "transient",
			RecordsTotal:        10,
			RecordsSucceeded:    7,
		}
		tracker.Job("job-0").RegisterSource(PhaseRetryDLQ, staticJobSource(JobCounters{DLQRetry: sourceRetry}))

		wantJob := &DLQRetryCounters{
			TargetPhase:         "BACKFILL",
			ErrorCategoryFilter: "transient",
			RecordsTotal:        10,
			RecordsSucceeded:    7,
		}

		got := tracker.CollectRawCounters()
		sourceRetry.RecordsTotal = 999
		sourceRetry.TargetPhase = "CORRUPTED"
		if diff := cmp.Diff(wantJob, got.DLQRetry); diff != "" {
			t.Fatalf("process DLQRetry aliased caller struct (-want +got):\n%s", diff)
		}

		got.DLQRetry.RecordsTotal = 777
		got.DLQRetry.TargetPhase = "MUTATED_PROCESS"
		if diff := cmp.Diff(wantJob, got.Jobs[0].Counters.DLQRetry); diff != "" {
			t.Fatalf("job DLQRetry aliased caller or process struct (-want +got):\n%s", diff)
		}
	})
}

func TestProcessTrackerOverlaysInheritanceAndFinalizePrecedence(t *testing.T) {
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
		t.Run("process/"+tc.name, func(t *testing.T) {
			t.Parallel()

			tracker := NewProcessTracker("job-0")
			tracker.SetPhase(PhaseBackfill)
			tracker.Job("job-0").RegisterSource(PhaseBackfill, staticJobSource(JobCounters{
				Backfill: BackfillCounters{DocsApplied: 42},
			}))
			applyOutcome(tc.drain, tc.fail, tc.failFirst, tracker.MarkDraining, tracker.RecordFailure)

			assertReporterStatePhase(t, tracker, tc.wantLiveState, PhaseBackfill, "live process")
			if got := tracker.FinalizeProcessState(tc.candidate); got != tc.wantTerminalState {
				t.Fatalf("FinalizeProcessState(%q) = %q, want %q", tc.candidate, got, tc.wantTerminalState)
			}
			assertReporterStatePhase(t, tracker, tc.wantTerminalState, tc.wantTerminalPhase, "finalized process")

			// Post-finalize mutators (including SetPhase("")) and subsequent FinalizeProcessState are no-ops.
			exerciseAllMutators(tracker)
			postCandidate := ProcessStateFailed
			if tc.wantTerminalState == ProcessStateFailed {
				postCandidate = ProcessStateDone
			}
			if got := tracker.FinalizeProcessState(postCandidate); got != tc.wantTerminalState {
				t.Fatalf("second FinalizeProcessState(%q) = %q, want %q", postCandidate, got, tc.wantTerminalState)
			}
			assertReporterStatePhase(t, tracker, tc.wantTerminalState, tc.wantTerminalPhase, "post-finalize process")

			raw := tracker.CollectRawCounters()
			if raw.ProcessState != tc.wantTerminalState || raw.Phase != tc.wantTerminalPhase {
				t.Fatalf("CollectRawCounters() state/phase = (%q, %q), want (%q, %q)", raw.ProcessState, raw.Phase, tc.wantTerminalState, tc.wantTerminalPhase)
			}
			if raw.Backfill.DocsApplied != 42 || raw.CDC.EventsApplied != 0 {
				t.Fatalf("post-finalize mutators altered sources: %+v", raw)
			}
		})

		t.Run("job/"+tc.name, func(t *testing.T) {
			t.Parallel()

			tracker := NewProcessTracker("job-0", "job-1")
			tracker.MarkRunning()
			j0 := tracker.Job("job-0")
			j0.SetPhase(PhaseBackfill)
			j0.RegisterSource(PhaseBackfill, staticJobSource(JobCounters{
				Backfill: BackfillCounters{DocsApplied: 42},
			}))
			applyOutcome(tc.drain, tc.fail, tc.failFirst, j0.MarkDraining, j0.RecordFailure)

			assertJobStatePhase(t, j0, tc.wantLiveState, PhaseBackfill, "live job-0")
			if got := j0.FinalizeProcessState(tc.candidate); got != tc.wantTerminalState {
				t.Fatalf("Job(job-0).FinalizeProcessState(%q) = %q, want %q", tc.candidate, got, tc.wantTerminalState)
			}
			assertJobStatePhase(t, j0, tc.wantTerminalState, tc.wantTerminalPhase, "finalized job-0")

			// Post-finalize job mutators are no-ops and never leak into sibling or process state.
			exerciseAllJobMutators(j0)
			postCandidate := ProcessStateFailed
			if tc.wantTerminalState == ProcessStateFailed {
				postCandidate = ProcessStateDone
			}
			if got := j0.FinalizeProcessState(postCandidate); got != tc.wantTerminalState {
				t.Fatalf("second Job(job-0).FinalizeProcessState(%q) = %q, want %q", postCandidate, got, tc.wantTerminalState)
			}
			assertJobStatePhase(t, j0, tc.wantTerminalState, tc.wantTerminalPhase, "post-finalize job-0")
			assertReporterStatePhase(t, tracker, ProcessStateRunning, "", "process unaffected by job-0")
			assertJobStatePhase(t, tracker.Job("job-1"), ProcessStateInitializing, "", "job-1 unaffected by job-0")

			raw := tracker.CollectRawCounters()
			if raw.Jobs[0].Counters.Backfill.DocsApplied != 42 || raw.Jobs[0].Counters.CDC.EventsApplied != 0 {
				t.Fatalf("post-finalize job mutators altered sources: %+v", raw.Jobs[0])
			}
		})
	}

	t.Run("SetPhase and MarkRunning do not override draining or failure overlay", func(t *testing.T) {
		t.Parallel()

		drainingProc := NewProcessTracker("job-0")
		drainingProc.SetPhase(PhaseBackfill)
		drainingProc.MarkDraining()
		drainingProc.MarkRunning()
		assertReporterStatePhase(t, drainingProc, ProcessStateDraining, PhaseBackfill, "process MarkRunning while draining")
		drainingProc.SetPhase(PhaseStreamingCDC)
		assertReporterStatePhase(t, drainingProc, ProcessStateDraining, PhaseStreamingCDC, "process SetPhase while draining")

		failedProc := NewProcessTracker("job-0")
		failedProc.SetPhase(PhaseBackfill)
		failedProc.RecordFailure()
		failedProc.MarkRunning()
		assertReporterStatePhase(t, failedProc, ProcessStateFailed, PhaseBackfill, "process MarkRunning after RecordFailure")
		failedProc.SetPhase(PhaseStreamingCDC)
		assertReporterStatePhase(t, failedProc, ProcessStateFailed, PhaseStreamingCDC, "process SetPhase after RecordFailure")

		drainingJob := NewProcessTracker("job-0")
		drainingJob.Job("job-0").SetPhase(PhaseBackfill)
		drainingJob.Job("job-0").MarkDraining()
		drainingJob.Job("job-0").MarkRunning()
		assertJobStatePhase(t, drainingJob.Job("job-0"), ProcessStateDraining, PhaseBackfill, "job MarkRunning while draining")
		drainingJob.Job("job-0").SetPhase(PhaseStreamingCDC)
		assertJobStatePhase(t, drainingJob.Job("job-0"), ProcessStateDraining, PhaseStreamingCDC, "job SetPhase while draining")

		failedJob := NewProcessTracker("job-0")
		failedJob.Job("job-0").SetPhase(PhaseBackfill)
		failedJob.Job("job-0").RecordFailure()
		failedJob.Job("job-0").MarkRunning()
		assertJobStatePhase(t, failedJob.Job("job-0"), ProcessStateFailed, PhaseBackfill, "job MarkRunning after RecordFailure")
		failedJob.Job("job-0").SetPhase(PhaseStreamingCDC)
		assertJobStatePhase(t, failedJob.Job("job-0"), ProcessStateFailed, PhaseStreamingCDC, "job SetPhase after RecordFailure")
	})

	t.Run("process MarkDraining overlays live jobs and releases unstarted jobs on finalize", func(t *testing.T) {
		t.Parallel()

		tracker := NewProcessTracker("job-0", "job-1", "job-2", "job-3", "job-4")
		tracker.SetPhase(PhasePreflight)

		// job-0 completed cleanly before drain.
		tracker.Job("job-0").SetPhase(PhaseBackfill)
		tracker.Job("job-0").FinalizeProcessState(ProcessStateDone)

		// job-1 is live in STREAMING_CDC.
		tracker.Job("job-1").SetPhase(PhaseStreamingCDC)

		// job-2 already failed in BACKFILL.
		tracker.Job("job-2").SetPhase(PhaseBackfill)
		tracker.Job("job-2").RecordFailure()

		// job-3 never started (INITIALIZING / "").
		// job-4 is live in BACKFILL and left unfinalized when the process finalizes.
		tracker.Job("job-4").SetPhase(PhaseBackfill)

		tracker.MarkDraining()

		assertReporterStatePhase(t, tracker, ProcessStateDraining, PhasePreflight, "draining process preserves process phase")
		assertJobStatePhase(t, tracker.Job("job-0"), ProcessStateDone, "", "finalized job stays DONE")
		assertJobStatePhase(t, tracker.Job("job-1"), ProcessStateDraining, PhaseStreamingCDC, "live job inherits DRAINING and keeps phase")
		assertJobStatePhase(t, tracker.Job("job-2"), ProcessStateFailed, PhaseBackfill, "failed job keeps FAILED > DRAINING")
		assertJobStatePhase(t, tracker.Job("job-3"), ProcessStateDraining, "", "unstarted job inherits DRAINING while process is live")
		assertJobStatePhase(t, tracker.Job("job-4"), ProcessStateDraining, PhaseBackfill, "live unfinalized job inherits DRAINING and keeps phase")

		rawDraining := tracker.CollectRawCounters()
		wantDrainingJobs := []JobRawCounters{
			{JobID: "job-0", ProcessState: ProcessStateDone, Phase: ""},
			{JobID: "job-1", ProcessState: ProcessStateDraining, Phase: PhaseStreamingCDC},
			{JobID: "job-2", ProcessState: ProcessStateFailed, Phase: PhaseBackfill},
			{JobID: "job-3", ProcessState: ProcessStateDraining, Phase: ""},
			{JobID: "job-4", ProcessState: ProcessStateDraining, Phase: PhaseBackfill},
		}
		if diff := cmp.Diff(wantDrainingJobs, rawDraining.Jobs); diff != "" {
			t.Fatalf("draining raw.Jobs mismatch (-want +got):\n%s", diff)
		}

		// Live jobs job-1 and job-2 finalize individually while job-3 remains unstarted and job-4 remains unfinalized.
		if got := tracker.Job("job-1").FinalizeProcessState(ProcessStateInterrupted); got != ProcessStateInterrupted {
			t.Fatalf("Job(job-1).FinalizeProcessState(INTERRUPTED) = %q, want %q", got, ProcessStateInterrupted)
		}
		if got := tracker.Job("job-2").FinalizeProcessState(ProcessStateInterrupted); got != ProcessStateFailed {
			t.Fatalf("Job(job-2).FinalizeProcessState(INTERRUPTED) = %q, want %q", got, ProcessStateFailed)
		}

		if got := tracker.FinalizeProcessState(ProcessStateInterrupted); got != ProcessStateInterrupted {
			t.Fatalf("FinalizeProcessState(INTERRUPTED) = %q, want %q", got, ProcessStateInterrupted)
		}

		// Once process finalizes, unfinalized jobs release inherited DRAINING instead of staying stuck in DRAINING.
		assertReporterStatePhase(t, tracker, ProcessStateInterrupted, PhasePreflight, "interrupted process preserves PREFLIGHT")
		assertJobStatePhase(t, tracker.Job("job-3"), ProcessStateInitializing, "", "unstarted job released from DRAINING on process finalize")
		assertJobStatePhase(t, tracker.Job("job-4"), ProcessStateRunning, PhaseBackfill, "live unfinalized job released from DRAINING on process finalize")

		// Post-process-finalize job mutators (including FinalizeProcessState on tracked and untouched jobs) are no-ops.
		if got := tracker.Job("job-1").FinalizeProcessState(ProcessStateDone); got != ProcessStateInterrupted {
			t.Fatalf("post-process-finalize Job(job-1).FinalizeProcessState(DONE) = %q, want %q", got, ProcessStateInterrupted)
		}
		assertJobStatePhase(t, tracker.Job("job-1"), ProcessStateInterrupted, PhaseStreamingCDC, "already-finalized job unchanged post-process-finalize")
		if got := tracker.Job("job-4").FinalizeProcessState(ProcessStateDone); got != ProcessStateRunning {
			t.Fatalf("post-process-finalize Job(job-4).FinalizeProcessState(DONE) = %q, want %q", got, ProcessStateRunning)
		}
		assertJobStatePhase(t, tracker.Job("job-4"), ProcessStateRunning, PhaseBackfill, "live unfinalized job unchanged post-process-finalize")
		if got := tracker.Job("job-3").FinalizeProcessState(ProcessStateDone); got != ProcessStateInitializing {
			t.Fatalf("post-process-finalize Job(job-3).FinalizeProcessState(DONE) = %q, want %q", got, ProcessStateInitializing)
		}
		if got := tracker.Job("job-6").FinalizeProcessState(ProcessStateDone); got != ProcessStateInitializing {
			t.Fatalf("post-process-finalize Job(job-6).FinalizeProcessState(DONE) = %q, want %q", got, ProcessStateInitializing)
		}
		tracker.Job("job-3").MarkRunning()
		tracker.Job("job-3").SetPhase(PhaseBackfill)
		tracker.Job("job-6").RegisterSource(PhaseBackfill, staticJobSource(JobCounters{Backfill: BackfillCounters{DocsRead: 99}}))
		rawAfterFinalize := tracker.CollectRawCounters()
		if rawAfterFinalize.DatabasePairs != 5 || rawAfterFinalize.Backfill.DocsRead != 0 {
			t.Fatalf("post-process-finalize job mutators modified jobs: %+v", rawAfterFinalize)
		}
	})
}

func TestProcessTrackerPreRegisteredVsDynamicJobsAndPruning(t *testing.T) {
	t.Parallel()

	t.Run("pre-registered jobs ignore blank and duplicate IDs and sort lexicographically", func(t *testing.T) {
		t.Parallel()

		// "job-10" sorts before "job-2" lexicographically, confirming string sorting rather than numeric order.
		tracker := NewProcessTracker("job-2", "", "   ", "\t\n", "job-10", "job-2", "job-10")
		raw := tracker.CollectRawCounters()
		want := RawCounters{
			ProcessState:  ProcessStateInitializing,
			DatabasePairs: 2,
			Jobs: []JobRawCounters{
				{JobID: "job-10", ProcessState: ProcessStateInitializing},
				{JobID: "job-2", ProcessState: ProcessStateInitializing},
			},
		}
		if diff := cmp.Diff(want, raw); diff != "" {
			t.Fatalf("initial pre-registered CollectRawCounters() mismatch (-want +got):\n%s", diff)
		}

		// Read-only Job("job-5") and SetPhase("") / nil unregister / ClearSources on untouched dynamic job do not allocate.
		assertJobStatePhase(t, tracker.Job("job-5"), ProcessStateInitializing, "", "read-only Job(job-5)")
		tracker.Job("job-5").SetPhase("")
		tracker.Job("job-5").RegisterSource(PhaseBackfill, nil)
		tracker.Job("job-5").ClearSources()
		if got := tracker.CollectRawCounters().DatabasePairs; got != 2 {
			t.Fatalf("DatabasePairs after non-allocating Job(job-5) calls = %d, want 2", got)
		}

		// ClearSources on pre-registered job-2 preserves its entry.
		tracker.Job("job-2").RegisterSource(PhaseBackfill, staticJobSource(JobCounters{Backfill: BackfillCounters{DocsRead: 5}}))
		tracker.Job("job-2").ClearSources()
		if got := tracker.CollectRawCounters().DatabasePairs; got != 2 {
			t.Fatalf("DatabasePairs after pre-registered ClearSources = %d, want 2", got)
		}
	})

	t.Run("zero-value and blank-only pre-registration dynamic pruning", func(t *testing.T) {
		t.Parallel()

		zero := &ProcessTracker{}
		assertReporterStatePhase(t, zero, ProcessStateInitializing, "", "zero-value")
		if diff := cmp.Diff(RawCounters{ProcessState: ProcessStateInitializing}, zero.CollectRawCounters()); diff != "" {
			t.Fatalf("zero-value initial CollectRawCounters() mismatch (-want +got):\n%s", diff)
		}

		// Source-only dynamic jobs appear sorted by JobID ASC and prune on ClearSources / nil unregister.
		zero.Job("job-2").RegisterSource(PhaseStreamingCDC, staticJobSource(JobCounters{CDC: CDCCounters{EventsApplied: 3}}))
		zero.Job("job-10").RegisterSource(PhaseBackfill, staticJobSource(JobCounters{Backfill: BackfillCounters{DocsRead: 4}}))
		got := zero.CollectRawCounters()
		if got.DatabasePairs != 2 || got.Jobs[0].JobID != "job-10" || got.Jobs[1].JobID != "job-2" {
			t.Fatalf("dynamic jobs ordering mismatch: %+v", got)
		}

		zero.Job("job-2").RegisterSource(PhaseStreamingCDC, nil)
		if got := zero.CollectRawCounters().DatabasePairs; got != 1 {
			t.Fatalf("after nil unregister DatabasePairs = %d, want 1", got)
		}
		zero.Job("job-10").ClearSources()
		gotPruned := zero.CollectRawCounters()
		if gotPruned.DatabasePairs != 0 || gotPruned.Jobs != nil {
			t.Fatalf("after ClearSources expected empty nil Jobs, got %+v", gotPruned)
		}

		// Lifecycle-mutated dynamic jobs persist across ClearSources, even after SetPhase("").
		zero.Job("job-3").SetPhase(PhaseBackfill)
		zero.Job("job-3").SetPhase("")
		zero.Job("job-3").RegisterSource(PhaseBackfill, staticJobSource(JobCounters{Backfill: BackfillCounters{DocsRead: 10}}))
		zero.Job("job-3").ClearSources()
		gotPersisted := zero.CollectRawCounters()
		if gotPersisted.DatabasePairs != 1 || len(gotPersisted.Jobs) != 1 {
			t.Fatalf("lifecycle-mutated dynamic job pruned unexpectedly: %+v", gotPersisted)
		}
		if gotPersisted.Jobs[0].JobID != "job-3" || gotPersisted.Jobs[0].ProcessState != ProcessStateRunning || gotPersisted.Jobs[0].Phase != "" {
			t.Fatalf("unexpected persisted job-3 state: %+v", gotPersisted.Jobs[0])
		}

		// Dynamic job touched only by MarkRunning persists across RegisterSource + ClearSources as RUNNING / "".
		zero.Job("job-4").MarkRunning()
		zero.Job("job-4").RegisterSource(PhaseBackfill, staticJobSource(JobCounters{Backfill: BackfillCounters{DocsRead: 20}}))
		zero.Job("job-4").ClearSources()
		gotMarkRunning := zero.CollectRawCounters()
		wantPersisted := []JobRawCounters{
			{JobID: "job-3", ProcessState: ProcessStateRunning, Phase: ""},
			{JobID: "job-4", ProcessState: ProcessStateRunning, Phase: ""},
		}
		if gotMarkRunning.DatabasePairs != 2 {
			t.Fatalf("DatabasePairs after MarkRunning dynamic ClearSources = %d, want 2", gotMarkRunning.DatabasePairs)
		}
		if diff := cmp.Diff(wantPersisted, gotMarkRunning.Jobs); diff != "" {
			t.Fatalf("persisted dynamic jobs mismatch (-want +got):\n%s", diff)
		}

		blankOnly := NewProcessTracker("", "  ", "\t")
		if got := blankOnly.CollectRawCounters(); got.DatabasePairs != 0 || got.Jobs != nil {
			t.Fatalf("NewProcessTracker(blank) = %+v, want empty nil Jobs", got)
		}
		blankOnly.Job("job-0").RegisterSource(PhaseBackfill, staticJobSource(JobCounters{}))
		if got := blankOnly.CollectRawCounters().DatabasePairs; got != 1 {
			t.Fatalf("NewProcessTracker(blank) after RegisterSource DatabasePairs = %d, want 1", got)
		}
		blankOnly.Job("job-0").ClearSources()
		if got := blankOnly.CollectRawCounters().DatabasePairs; got != 0 {
			t.Fatalf("NewProcessTracker(blank) after ClearSources DatabasePairs = %d, want 0", got)
		}
	})
}

func TestProcessTrackerLockFreeCallbackInvocation(t *testing.T) {
	t.Parallel()

	tracker := NewProcessTracker("job-0")
	gate := newTestGate()
	defer gate.release()

	var (
		reentrantProcState ProcessState
		reentrantProcPhase Phase
		reentrantJobState  ProcessState
		reentrantJobPhase  Phase
	)
	tracker.Job("job-0").RegisterSource(PhaseBackfill, JobCounterFunc(func() JobCounters {
		gate.enterOnce()
		reentrantProcState = tracker.ProcessState()
		reentrantProcPhase = tracker.Phase()
		reentrantJobState = tracker.Job("job-0").ProcessState()
		reentrantJobPhase = tracker.Job("job-0").Phase()
		return JobCounters{Backfill: BackfillCounters{DocsRead: 7}}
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
		tracker.Job("job-0").SetPhase(PhaseBackfill)
		_ = tracker.ProcessState()
		_ = tracker.Job("job-0").Phase()
		close(mutatorDone)
	}()

	waitSignal(t, mutatorDone, "concurrent SetPhase while callback blocked")
	gate.release()

	select {
	case raw := <-collectDone:
		if raw.Backfill.DocsRead != 7 {
			t.Fatalf("CollectRawCounters().Backfill.DocsRead = %d, want 7", raw.Backfill.DocsRead)
		}
		if reentrantProcState != ProcessStateRunning || reentrantProcPhase != PhasePreflight {
			t.Fatalf("re-entrant process state/phase = (%q, %q), want (RUNNING, PREFLIGHT)", reentrantProcState, reentrantProcPhase)
		}
		if reentrantJobState != ProcessStateRunning || reentrantJobPhase != PhaseBackfill {
			t.Fatalf("re-entrant job state/phase = (%q, %q), want (RUNNING, BACKFILL)", reentrantJobState, reentrantJobPhase)
		}
	case <-time.After(testSyncTimeout):
		t.Fatal("timed out waiting for CollectRawCounters to finish after releasing gate")
	}
}

func TestProcessTrackerNilZeroValueNoopAndComparableHandles(t *testing.T) {
	t.Parallel()

	t.Run("nil ProcessTracker, blank jobID, and comparable handles", func(t *testing.T) {
		t.Parallel()

		var tracker *ProcessTracker
		exerciseAllMutators(tracker)

		assertReporterStatePhase(t, tracker, ProcessStateInitializing, "", "nil ProcessTracker")
		assertJobStatePhase(t, tracker.Job("job-0"), ProcessStateInitializing, "", "nil ProcessTracker.Job(job-0)")
		if diff := cmp.Diff(RawCounters{ProcessState: ProcessStateInitializing}, tracker.CollectRawCounters()); diff != "" {
			t.Fatalf("nil CollectRawCounters() mismatch (-want +got):\n%s", diff)
		}
		if got := tracker.FinalizeProcessState(ProcessStateInterrupted); got != ProcessStateInterrupted {
			t.Fatalf("nil FinalizeProcessState(INTERRUPTED) = %q, want %q", got, ProcessStateInterrupted)
		}

		live := NewProcessTracker("job-0")
		for _, blank := range []string{"", " ", "\t\n"} {
			blankJob := live.Job(blank)
			if blankJob != (NoopJobReporter{}) {
				t.Fatalf("live.Job(%q) = %T, want NoopJobReporter{}", blank, blankJob)
			}
			exerciseAllJobMutators(blankJob)
			assertJobStatePhase(t, blankJob, ProcessStateInitializing, "", fmt.Sprintf("blank Job(%q)", blank))
			if got := blankJob.FinalizeProcessState(ProcessStateFailed); got != ProcessStateFailed {
				t.Fatalf("Job(%q).FinalizeProcessState(FAILED) = %q, want %q", blank, got, ProcessStateFailed)
			}
		}
		if got := live.CollectRawCounters(); got.DatabasePairs != 1 || got.Jobs[0].JobID != "job-0" {
			t.Fatalf("blank Job() calls mutated live tracker: %+v", got)
		}
		if got := live.Job("job-0") == live.Job("job-0"); !got {
			t.Fatalf("expected comparable jobTracker handles for same jobID")
		}
		if got := live.Job("job-0") == live.Job("job-1"); got {
			t.Fatalf("expected Job(job-0) != Job(job-1)")
		}
	})

	t.Run("nil JobCounterFunc, NoopReporter, and NoopJobReporter", func(t *testing.T) {
		t.Parallel()

		var fn JobCounterFunc
		if diff := cmp.Diff(JobCounters{}, fn.CollectJobCounters()); diff != "" {
			t.Fatalf("nil JobCounterFunc mismatch (-want +got):\n%s", diff)
		}

		for _, r := range []Reporter{NoopReporter{}, &NoopReporter{}} {
			exerciseAllMutators(r)
			assertReporterStatePhase(t, r, ProcessStateInitializing, "", "NoopReporter")
			assertJobStatePhase(t, r.Job("job-0"), ProcessStateInitializing, "", "NoopReporter.Job(job-0)")
			if diff := cmp.Diff(RawCounters{ProcessState: ProcessStateInitializing}, r.CollectRawCounters()); diff != "" {
				t.Fatalf("NoopReporter.CollectRawCounters() mismatch (-want +got):\n%s", diff)
			}
			for _, candidate := range []ProcessState{ProcessStateDone, ProcessStateInterrupted, ProcessStateFailed} {
				if got := r.FinalizeProcessState(candidate); got != candidate {
					t.Fatalf("NoopReporter.FinalizeProcessState(%q) = %q, want %q", candidate, got, candidate)
				}
			}
		}

		for _, jr := range []JobReporter{NoopJobReporter{}, &NoopJobReporter{}} {
			exerciseAllJobMutators(jr)
			assertJobStatePhase(t, jr, ProcessStateInitializing, "", "NoopJobReporter")
			for _, candidate := range []ProcessState{ProcessStateDone, ProcessStateInterrupted, ProcessStateFailed} {
				if got := jr.FinalizeProcessState(candidate); got != candidate {
					t.Fatalf("NoopJobReporter.FinalizeProcessState(%q) = %q, want %q", candidate, got, candidate)
				}
			}
		}
	})
}

func TestProcessTrackerSchemaVersion1WithRateTracker(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 12, 8, 5, 0, 0, 0, time.UTC)
	meta := Metadata{PID: 4321, Mode: "live", DryRun: false}

	tracker := NewProcessTracker("job-0")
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

	// Transition process to RUNNING with empty active phase while job-0 reports BACKFILL and RETRY_DLQ counters.
	tracker.SetPhase("")
	tracker.MarkRunning()
	tracker.Job("job-0").SetPhase(PhaseBackfill)
	tracker.Job("job-0").RegisterSource(PhaseBackfill, staticJobSource(JobCounters{
		Backfill: BackfillCounters{DocsRead: 100, DocsApplied: 80, BytesRead: 4000},
	}))
	tracker.Job("job-0").RegisterSource(PhaseRetryDLQ, staticJobSource(JobCounters{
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

	// RateTracker.Record must clear Jobs and DLQRetry so the ring buffer never pins caller slices.
	for i := range rt.count {
		idx := (rt.head + i) % rateRingCapacity
		if rt.samples[idx].raw.Jobs != nil || rt.samples[idx].raw.DLQRetry != nil {
			t.Fatalf("RateTracker sample %d retained Jobs=%v or DLQRetry=%v", i, rt.samples[idx].raw.Jobs, rt.samples[idx].raw.DLQRetry)
		}
	}

	// Mutating caller-owned Jobs slice after Record must not affect RateTracker history.
	rawRunning.Jobs[0].Counters.Backfill.DocsRead = 99999
	snapRunning := rt.Compute(t0.Add(2*time.Second), meta, rawRunning)
	assertSnapshotJSON(snapRunning, "", true)
	if snapRunning.Rates.Window10s.BackfillAppliedDocsPerSec <= 0 {
		t.Fatalf("expected positive BackfillAppliedDocsPerSec, got %v", snapRunning.Rates.Window10s.BackfillAppliedDocsPerSec)
	}
}

func TestProcessTrackerConcurrentStress(t *testing.T) {
	t.Parallel()

	tracker := NewProcessTracker("job-0", "job-1")
	const workers = 8
	const iterations = 150

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		go func(workerID int) {
			defer wg.Done()
			jobIDs := []string{"job-0", "job-1", "job-2", "job-3", ""}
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
				jobID := jobIDs[(workerID+i)%len(jobIDs)]
				p := phases[i%len(phases)]
				jr := tracker.Job(jobID)
				if i%5 == 0 {
					tracker.MarkRunning()
					jr.MarkRunning()
				}
				tracker.SetPhase(p)
				jr.SetPhase(p)
				jr.RegisterSource(p, staticJobSource(JobCounters{
					Backfill: BackfillCounters{DocsRead: 1},
					CDC:      CDCCounters{EventsRead: 1},
					DLQRetry: &DLQRetryCounters{
						TargetPhase:         "BACKFILL",
						ErrorCategoryFilter: "transient",
						RecordsTotal:        1,
					},
				}))
				if i%11 == 0 {
					jr.SetPhase(PhaseCaptureResumeToken)
				}
				if i%13 == 0 {
					jr.ClearSources()
				}
				if i%17 == 0 {
					tracker.MarkDraining()
					jr.MarkDraining()
				}
				if i%23 == 0 {
					tracker.RecordFailure()
					jr.RecordFailure()
				}
				_ = tracker.ProcessState()
				_ = tracker.Phase()
				_ = jr.ProcessState()
				_ = jr.Phase()
				_ = tracker.CollectRawCounters()
				if i == iterations-1 {
					jr.FinalizeProcessState(ProcessStateDone)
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
