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

package phase_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/phase"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/state"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/telemetry"
	"github.com/google/go-cmp/cmp"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

const (
	testJobID0 = "00000000-0000-4000-8000-000000000001"
	testJobID1 = "00000000-0000-4000-8000-000000000002"
	testJobID2 = "00000000-0000-4000-8000-000000000003"
)

type stubDLQInspector struct {
	count        int64
	lastJobID    string
	lastDLQPhase string
}

var _ phase.DLQInspector = (*stubDLQInspector)(nil)

func (s *stubDLQInspector) CountUnresolved(_ context.Context, jobID string, dlqPhase string) (int64, error) {
	s.lastJobID = jobID
	s.lastDLQPhase = dlqPhase
	return s.count, nil
}

type nilJobReporter struct {
	telemetry.NoopReporter
}

func (nilJobReporter) Job(string) telemetry.JobReporter { return nil }

func TestDLQInspector_CountUnresolvedAcceptsJobIDAndPhase(t *testing.T) {
	t.Parallel()

	stub := &stubDLQInspector{count: 7}
	var inspector phase.DLQInspector = stub

	got, err := inspector.CountUnresolved(context.Background(), testJobID1, state.DLQPhaseBackfill)
	if err != nil {
		t.Fatalf("CountUnresolved() error = %v", err)
	}
	if got != 7 {
		t.Fatalf("CountUnresolved() = %d, want 7", got)
	}
	if stub.lastJobID != testJobID1 || stub.lastDLQPhase != state.DLQPhaseBackfill {
		t.Fatalf("recorded args = (%q, %q), want (%q, %q)",
			stub.lastJobID, stub.lastDLQPhase, testJobID1, state.DLQPhaseBackfill)
	}
}

func TestExecutionEnv_Reporter_DefaultsToNoopWhenNilOrUnset(t *testing.T) {
	t.Parallel()

	var nilEnv *phase.ExecutionEnv
	if got := nilEnv.Reporter(); got != (telemetry.NoopReporter{}) {
		t.Fatalf("nilEnv.Reporter() = %T (%v), want telemetry.NoopReporter{}", got, got)
	} else {
		if ls := got.LifecycleState(); ls != telemetry.LifecycleStateInitializing {
			t.Fatalf("nilEnv.Reporter().LifecycleState() = %q, want %q", ls, telemetry.LifecycleStateInitializing)
		}
		if p := got.Phase(); p != "" {
			t.Fatalf("nilEnv.Reporter().Phase() = %q, want %q", p, "")
		}
	}

	emptyEnv := &phase.ExecutionEnv{}
	got := emptyEnv.Reporter()
	if got != (telemetry.NoopReporter{}) {
		t.Fatalf("emptyEnv.Reporter() = %T (%v), want telemetry.NoopReporter{}", got, got)
	}
	if ls := got.LifecycleState(); ls != telemetry.LifecycleStateInitializing {
		t.Fatalf("emptyEnv.Reporter().LifecycleState() = %q, want %q", ls, telemetry.LifecycleStateInitializing)
	}
	if p := got.Phase(); p != "" {
		t.Fatalf("emptyEnv.Reporter().Phase() = %q, want %q", p, "")
	}
	if emptyEnv.Telemetry != nil {
		t.Fatalf("emptyEnv.Telemetry = %v, want nil (unchanged)", emptyEnv.Telemetry)
	}
}

func TestExecutionEnv_Reporter_ReturnsConfiguredTracker(t *testing.T) {
	t.Parallel()

	tracker := telemetry.NewProcessTracker(testJobID0, testJobID1)
	env := &phase.ExecutionEnv{Telemetry: tracker}

	if got := env.Reporter(); got != tracker {
		t.Fatalf("env.Reporter() = %p, want %p", got, tracker)
	}
}

func TestExecutionEnv_Reporter_PreservesTypedNilTrackerSafely(t *testing.T) {
	t.Parallel()

	var typedNil *telemetry.ProcessTracker
	env := &phase.ExecutionEnv{Telemetry: typedNil}

	got := env.Reporter()
	if got != typedNil {
		t.Fatalf("env.Reporter() = %T, want typed-nil *telemetry.ProcessTracker", got)
	}
	if ls := got.LifecycleState(); ls != telemetry.LifecycleStateInitializing {
		t.Fatalf("typedNil.LifecycleState() = %q, want %q", ls, telemetry.LifecycleStateInitializing)
	}
	if p := got.Phase(); p != "" {
		t.Fatalf("typedNil.Phase() = %q, want %q", p, "")
	}
}

func TestExecutionEnv_JobReporter_DefaultsToNoopWhenNilUnsetOrBlankJobID(t *testing.T) {
	t.Parallel()

	var nilEnv *phase.ExecutionEnv
	nilJR := nilEnv.JobReporter()
	if nilJR != (telemetry.NoopJobReporter{}) {
		t.Fatalf("nilEnv.JobReporter() = %T (%v), want telemetry.NoopJobReporter{}", nilJR, nilJR)
	}
	if ls := nilJR.LifecycleState(); ls != telemetry.LifecycleStateInitializing {
		t.Fatalf("nilEnv.JobReporter().LifecycleState() = %q, want %q", ls, telemetry.LifecycleStateInitializing)
	}
	if p := nilJR.Phase(); p != "" {
		t.Fatalf("nilEnv.JobReporter().Phase() = %q, want %q", p, "")
	}

	unsetEnv := &phase.ExecutionEnv{JobID: testJobID0}
	unsetJR := unsetEnv.JobReporter()
	if unsetJR != (telemetry.NoopJobReporter{}) {
		t.Fatalf("unsetEnv.JobReporter() = %T (%v), want telemetry.NoopJobReporter{}", unsetJR, unsetJR)
	}
	if ls := unsetJR.LifecycleState(); ls != telemetry.LifecycleStateInitializing {
		t.Fatalf("unsetEnv.JobReporter().LifecycleState() = %q, want %q", ls, telemetry.LifecycleStateInitializing)
	}
	if p := unsetJR.Phase(); p != "" {
		t.Fatalf("unsetEnv.JobReporter().Phase() = %q, want %q", p, "")
	}
	if unsetEnv.Telemetry != nil {
		t.Fatalf("unsetEnv.Telemetry = %v, want nil (unchanged)", unsetEnv.Telemetry)
	}

	for _, blankID := range []string{"", "   ", "\t\n "} {
		tracker := telemetry.NewProcessTracker(testJobID0)
		env := &phase.ExecutionEnv{JobID: blankID, Telemetry: tracker}
		jr := env.JobReporter()
		if jr != (telemetry.NoopJobReporter{}) {
			t.Fatalf("env(JobID=%q).JobReporter() = %T (%v), want telemetry.NoopJobReporter{}", blankID, jr, jr)
		}
		if ls := jr.LifecycleState(); ls != telemetry.LifecycleStateInitializing {
			t.Fatalf("env(JobID=%q).JobReporter().LifecycleState() = %q, want %q", blankID, ls, telemetry.LifecycleStateInitializing)
		}
		if p := jr.Phase(); p != "" {
			t.Fatalf("env(JobID=%q).JobReporter().Phase() = %q, want %q", blankID, p, "")
		}

		// Mutating the returned noop reporter must not mutate tracker or env.Telemetry.
		jr.MarkRunning()
		jr.SetPhase(telemetry.PhaseBackfill)
		if env.Telemetry != tracker {
			t.Fatalf("env(JobID=%q).Telemetry mutated", blankID)
		}
		raw := tracker.CollectRawCounters()
		if len(raw.Jobs) != 1 || raw.Jobs[0].JobID != testJobID0 || raw.Jobs[0].LifecycleState != telemetry.LifecycleStateInitializing || raw.Jobs[0].Phase != "" {
			t.Fatalf("env(JobID=%q).JobReporter() mutated tracker jobs: %+v", blankID, raw.Jobs)
		}
	}
}

func TestExecutionEnv_JobReporter_RoutesToConfiguredJob(t *testing.T) {
	t.Parallel()

	tracker := telemetry.NewProcessTracker(testJobID0, testJobID1)
	env := &phase.ExecutionEnv{JobID: testJobID1, Telemetry: tracker}

	jr := env.JobReporter()
	jr.SetPhase(telemetry.PhaseBackfill)
	jr.RegisterSource(telemetry.PhaseBackfill, telemetry.JobCounterFunc(func() telemetry.JobCounters {
		return telemetry.JobCounters{Backfill: telemetry.BackfillCounters{DocsApplied: 42}}
	}))

	raw := tracker.CollectRawCounters()
	if len(raw.Jobs) != 2 {
		t.Fatalf("len(raw.Jobs) = %d, want 2", len(raw.Jobs))
	}
	if raw.Jobs[0].JobID != testJobID0 ||
		raw.Jobs[0].LifecycleState != telemetry.LifecycleStateInitializing ||
		raw.Jobs[0].Phase != "" ||
		raw.Jobs[0].Counters.Backfill.DocsApplied != 0 {
		t.Fatalf("raw.Jobs[0] = %+v, want JobID=%s INITIALIZING phase=\"\" DocsApplied=0", raw.Jobs[0], testJobID0)
	}
	if raw.Jobs[1].JobID != testJobID1 ||
		raw.Jobs[1].LifecycleState != telemetry.LifecycleStateRunning ||
		raw.Jobs[1].Phase != telemetry.PhaseBackfill ||
		raw.Jobs[1].Counters.Backfill.DocsApplied != 42 {
		t.Fatalf("raw.Jobs[1] = %+v, want JobID=%s RUNNING phase=BACKFILL DocsApplied=42", raw.Jobs[1], testJobID1)
	}
}

func TestExecutionEnv_JobReporter_HandlesTypedNilAndNilJobReturn(t *testing.T) {
	t.Parallel()

	var typedNil *telemetry.ProcessTracker
	typedNilEnv := &phase.ExecutionEnv{JobID: testJobID0, Telemetry: typedNil}
	typedNilJR := typedNilEnv.JobReporter()
	if typedNilJR != (telemetry.NoopJobReporter{}) {
		t.Fatalf("typedNilEnv.JobReporter() = %T (%v), want telemetry.NoopJobReporter{}", typedNilJR, typedNilJR)
	}
	typedNilJR.MarkRunning()
	typedNilJR.SetPhase(telemetry.PhaseBackfill)
	if ls := typedNilJR.LifecycleState(); ls != telemetry.LifecycleStateInitializing {
		t.Fatalf("typedNilJR.LifecycleState() = %q, want %q", ls, telemetry.LifecycleStateInitializing)
	}
	if p := typedNilJR.Phase(); p != "" {
		t.Fatalf("typedNilJR.Phase() = %q, want %q", p, "")
	}

	nilJobEnv := &phase.ExecutionEnv{JobID: testJobID0, Telemetry: nilJobReporter{}}
	nilJobJR := nilJobEnv.JobReporter()
	if nilJobJR != (telemetry.NoopJobReporter{}) {
		t.Fatalf("nilJobEnv.JobReporter() = %T (%v), want telemetry.NoopJobReporter{}", nilJobJR, nilJobJR)
	}
	nilJobJR.MarkRunning()
	nilJobJR.SetPhase(telemetry.PhaseBackfill)
	if ls := nilJobJR.LifecycleState(); ls != telemetry.LifecycleStateInitializing {
		t.Fatalf("nilJobJR.LifecycleState() = %q, want %q", ls, telemetry.LifecycleStateInitializing)
	}
	if p := nilJobJR.Phase(); p != "" {
		t.Fatalf("nilJobJR.Phase() = %q, want %q", p, "")
	}
}

func TestExecutionEnv_Logger_DefaultsToDiscardWithoutMutatingEnv(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		env  *phase.ExecutionEnv
	}{
		{name: "nil_receiver", env: nil},
		{name: "nil_log_field", env: &phase.ExecutionEnv{}},
		{name: "nil_embedded_logrus", env: &phase.ExecutionEnv{Log: &logger.Logger{}}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var origLog *logger.Logger
			if tc.env != nil {
				origLog = tc.env.Log
			}

			got := tc.env.Logger()
			if got == nil || got.Logger == nil {
				t.Fatalf("Logger() = %v, want non-nil *logger.Logger with non-nil embedded Logger", got)
			}
			if got.Out != io.Discard {
				t.Fatalf("Logger().Out = %v, want io.Discard", got.Out)
			}
			got.Info("discarded message")

			if tc.env != nil {
				if tc.env.Log != origLog {
					t.Fatalf("env.Log mutated to %v, want %v", tc.env.Log, origLog)
				}
				if origLog != nil && origLog.Logger != nil {
					t.Fatalf("env.Log.Logger mutated to %v, want nil", origLog.Logger)
				}
			}
		})
	}
}

func TestExecutionEnv_Logger_FallbackAllocatesIsolatedLoggers(t *testing.T) {
	t.Parallel()

	var env phase.ExecutionEnv
	first := env.Logger()
	second := env.Logger()

	if first == second {
		t.Fatalf("two fallback Logger() calls returned identical pointer %p, want fresh allocations", first)
	}

	var buf bytes.Buffer
	first.SetOutput(&buf)
	second.Info("isolated-second-message")

	if buf.Len() != 0 {
		t.Fatalf("second fallback logger wrote to first logger buffer: %q", buf.String())
	}
}

func TestExecutionEnv_Logger_ReturnsConfiguredLogger(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	log := logger.New()
	log.SetOutput(&buf)
	env := &phase.ExecutionEnv{Log: log}

	got := env.Logger()
	if got != log {
		t.Fatalf("env.Logger() = %p, want %p", got, log)
	}
	got.Info("configured logger line")
	if !strings.Contains(buf.String(), "configured logger line") {
		t.Fatalf("buffer = %q, want substring %q", buf.String(), "configured logger line")
	}
}

func TestExecutionEnv_ForJob_OverridesJobFieldsAndClonesPointers(t *testing.T) {
	t.Parallel()

	store, err := state.Open(t.TempDir())
	if err != nil {
		t.Fatalf("state.Open() error = %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	job0 := config.DatabasePair{
		Source: config.SourceConfig{Database: "src_zero"},
		Target: config.TargetConfig{Database: "dst_zero"},
	}
	job1 := config.DatabasePair{
		Source: config.SourceConfig{Database: "src_one"},
		Target: config.TargetConfig{Database: "dst_one"},
	}
	cfg := &config.Config{
		SaveThreshold: 250,
		DatabasePairs: []config.DatabasePair{job0, job1},
	}
	dlq := &stubDLQInspector{count: 5}
	tracker := telemetry.NewProcessTracker(testJobID0, testJobID1)
	log := logger.New()
	wantTS := primitive.Timestamp{T: 1700000100, I: 7}
	wantRetry := phase.RetryOptions{
		TargetPhase:   state.DLQPhaseBackfill,
		ErrorCategory: phase.DLQErrorCategoryTransient,
	}
	ts := wantTS
	retry := wantRetry

	base := &phase.ExecutionEnv{
		JobID:                testJobID0,
		Job:                  job0,
		Epoch:                1,
		AllowEpochReset:      false,
		Mode:                 config.ModeBackfillAndCDC,
		Config:               cfg,
		Store:                store,
		DLQ:                  dlq,
		Telemetry:            tracker,
		Log:                  log,
		WorkDir:              "/var/tmp/firesync-work",
		DryRun:               true,
		AutoRetryBackfillDLQ: true,
		CDCStartTimestamp:    &ts,
		ShutdownTimeout:      15 * time.Second,
		Retry:                &retry,
	}

	clone1 := base.ForJob(testJobID1, job1, 2, true)
	clone2 := base.ForJob(testJobID2, job1, 3, false)

	if clone1 == base {
		t.Fatal("ForJob returned base pointer instead of a clone")
	}
	if clone1.JobID != testJobID1 || clone1.Epoch != 2 || !clone1.AllowEpochReset {
		t.Fatalf("clone1 job fields = (jobID=%q, epoch=%d, allowReset=%v), want (%q, 2, true)",
			clone1.JobID, clone1.Epoch, clone1.AllowEpochReset, testJobID1)
	}
	if diff := cmp.Diff(job1, clone1.Job); diff != "" {
		t.Fatalf("clone1.Job mismatch (-want +got):\n%s", diff)
	}
	if clone1.Mode != config.ModeBackfillAndCDC ||
		clone1.Config != cfg ||
		clone1.Store != store ||
		clone1.DLQ != dlq ||
		clone1.Telemetry != tracker ||
		clone1.Log != log ||
		clone1.WorkDir != "/var/tmp/firesync-work" ||
		!clone1.DryRun ||
		!clone1.AutoRetryBackfillDLQ ||
		clone1.ShutdownTimeout != 15*time.Second {
		t.Fatalf("clone1 did not preserve process-scoped fields and collaborators: %+v", clone1)
	}

	if clone1.Retry == base.Retry || clone1.Retry == clone2.Retry {
		t.Fatalf("clone1.Retry (%p) aliases base (%p) or sibling (%p)", clone1.Retry, base.Retry, clone2.Retry)
	}
	if clone1.CDCStartTimestamp == base.CDCStartTimestamp || clone1.CDCStartTimestamp == clone2.CDCStartTimestamp {
		t.Fatalf("clone1.CDCStartTimestamp (%p) aliases base (%p) or sibling (%p)",
			clone1.CDCStartTimestamp, base.CDCStartTimestamp, clone2.CDCStartTimestamp)
	}
	if *clone1.Retry != wantRetry {
		t.Fatalf("*clone1.Retry = %+v, want %+v", *clone1.Retry, wantRetry)
	}
	if *clone1.CDCStartTimestamp != wantTS {
		t.Fatalf("*clone1.CDCStartTimestamp = %+v, want %+v", *clone1.CDCStartTimestamp, wantTS)
	}

	// Mutating clone1's copied pointer payloads must not affect base or sibling clone2.
	*clone1.Retry = phase.RetryOptions{
		TargetPhase:   state.DLQPhaseCDC,
		ErrorCategory: phase.DLQErrorCategoryPermanent,
	}
	*clone1.CDCStartTimestamp = primitive.Timestamp{T: 42, I: 9}

	if *base.Retry != wantRetry {
		t.Fatalf("base.Retry mutated to %+v, want %+v", *base.Retry, wantRetry)
	}
	if *base.CDCStartTimestamp != wantTS {
		t.Fatalf("base.CDCStartTimestamp mutated to %+v, want %+v", *base.CDCStartTimestamp, wantTS)
	}
	if *clone2.Retry != wantRetry {
		t.Fatalf("sibling clone2.Retry mutated to %+v, want %+v", *clone2.Retry, wantRetry)
	}
	if *clone2.CDCStartTimestamp != wantTS {
		t.Fatalf("sibling clone2.CDCStartTimestamp mutated to %+v, want %+v", *clone2.CDCStartTimestamp, wantTS)
	}
	if base.JobID != testJobID0 || base.Epoch != 1 || base.AllowEpochReset || base.Job.Source.Database != "src_zero" {
		t.Fatalf("base job fields mutated: %+v", base)
	}
}

func TestExecutionEnv_ForJob_PreservesNilOptionalPointers(t *testing.T) {
	t.Parallel()

	base := &phase.ExecutionEnv{Mode: config.ModeCDCOnly}
	job := config.DatabasePair{Source: config.SourceConfig{Database: "src"}}

	clone := base.ForJob(testJobID0, job, 1, false)
	if clone.Retry != nil {
		t.Fatalf("clone.Retry = %+v, want nil", clone.Retry)
	}
	if clone.CDCStartTimestamp != nil {
		t.Fatalf("clone.CDCStartTimestamp = %+v, want nil", clone.CDCStartTimestamp)
	}
	if clone.Mode != config.ModeCDCOnly {
		t.Fatalf("clone.Mode = %q, want %q", clone.Mode, config.ModeCDCOnly)
	}
}

func TestExecutionEnv_ForJob_NilReceiver(t *testing.T) {
	t.Parallel()

	var nilEnv *phase.ExecutionEnv
	job := config.DatabasePair{
		Source: config.SourceConfig{Database: "src_nil"},
		Target: config.TargetConfig{Database: "dst_nil"},
	}

	clone := nilEnv.ForJob(testJobID2, job, 3, true)
	if clone == nil {
		t.Fatal("nilEnv.ForJob() returned nil, want populated *ExecutionEnv")
	}
	if clone.JobID != testJobID2 || clone.Epoch != 3 || !clone.AllowEpochReset {
		t.Fatalf("clone job fields = (jobID=%q, epoch=%d, allowReset=%v), want (%q, 3, true)",
			clone.JobID, clone.Epoch, clone.AllowEpochReset, testJobID2)
	}
	if diff := cmp.Diff(job, clone.Job); diff != "" {
		t.Fatalf("clone.Job mismatch (-want +got):\n%s", diff)
	}
	if clone.Retry != nil || clone.CDCStartTimestamp != nil {
		t.Fatalf("clone optional pointers = (Retry=%v, TS=%v), want (nil, nil)",
			clone.Retry, clone.CDCStartTimestamp)
	}
}

func TestExecutionEnv_ForJob_PreservesNonClampedValues(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name  string
		jobID string
		epoch int
	}{
		{name: "empty_jobID_and_zero_epoch", jobID: "", epoch: 0},
		{name: "untrimmed_jobID_and_negative_epoch", jobID: "  untrimmed-id  ", epoch: -2},
	}

	base := &phase.ExecutionEnv{JobID: testJobID0, Epoch: 5}
	job := config.DatabasePair{Source: config.SourceConfig{Database: "src"}}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			clone := base.ForJob(tc.jobID, job, tc.epoch, false)
			if clone.JobID != tc.jobID {
				t.Fatalf("clone.JobID = %q, want %q verbatim", clone.JobID, tc.jobID)
			}
			if clone.Epoch != tc.epoch {
				t.Fatalf("clone.Epoch = %d, want %d verbatim", clone.Epoch, tc.epoch)
			}
		})
	}
}

func TestExecutionEnv_ConcurrentReadAndForJob(t *testing.T) {
	t.Parallel()

	origRetry := phase.RetryOptions{
		TargetPhase:   state.DLQPhaseBackfill,
		ErrorCategory: phase.DLQErrorCategoryUnknown,
	}
	origTS := primitive.Timestamp{T: 1700000200, I: 3}

	const workers = 12
	const iterations = 25
	jobIDs := make([]string, workers)
	for w := range workers {
		jobIDs[w] = fmt.Sprintf("00000000-0000-4000-8000-%012d", w+1)
	}

	tracker := telemetry.NewProcessTracker(jobIDs...)
	base := &phase.ExecutionEnv{
		JobID:     "",
		Epoch:     0,
		Telemetry: tracker,
		Retry: &phase.RetryOptions{
			TargetPhase:   origRetry.TargetPhase,
			ErrorCategory: origRetry.ErrorCategory,
		},
		CDCStartTimestamp: &primitive.Timestamp{T: origTS.T, I: origTS.I},
	}

	workerPhases := []telemetry.Phase{
		telemetry.PhaseCaptureResumeToken,
		telemetry.PhaseBackfill,
		telemetry.PhaseRetryDLQ,
		telemetry.PhaseStreamingCDC,
	}

	clones := make([]*phase.ExecutionEnv, workers)
	start := make(chan struct{})

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		go func(workerID int) {
			defer wg.Done()
			<-start

			wantPhase := workerPhases[workerID%len(workerPhases)]
			var last *phase.ExecutionEnv
			for i := range iterations {
				job := config.DatabasePair{Source: config.SourceConfig{Database: "src"}}
				last = base.ForJob(jobIDs[workerID], job, i+1, workerID%2 == 0)

				_ = base.Reporter().Phase()
				_ = base.JobReporter().Phase()
				base.Logger().Info("concurrent base fallback log")
				_ = last.Reporter().Phase()
				jr := last.JobReporter()
				jr.SetPhase(wantPhase)
				_ = jr.LifecycleState()
				_ = jr.Phase()
				last.Logger().Info("concurrent fallback log")

				*last.Retry = phase.RetryOptions{
					TargetPhase:   state.DLQPhaseCDC,
					ErrorCategory: phase.DLQErrorCategoryTransient,
				}
				*last.CDCStartTimestamp = primitive.Timestamp{T: uint32(workerID + 100), I: uint32(i + 1)}
			}
			clones[workerID] = last
		}(w)
	}

	close(start)
	wg.Wait()

	if *base.Retry != origRetry {
		t.Fatalf("base.Retry mutated to %+v, want %+v", *base.Retry, origRetry)
	}
	if *base.CDCStartTimestamp != origTS {
		t.Fatalf("base.CDCStartTimestamp mutated to %+v, want %+v", *base.CDCStartTimestamp, origTS)
	}
	if base.JobID != "" || base.Epoch != 0 || base.AllowEpochReset || base.Log != nil {
		t.Fatalf("base fields mutated: %+v", base)
	}
	raw := tracker.CollectRawCounters()
	if len(raw.Jobs) != workers {
		t.Fatalf("len(raw.Jobs) = %d, want %d", len(raw.Jobs), workers)
	}
	for w, clone := range clones {
		if clone == nil {
			t.Fatalf("clones[%d] is nil", w)
		}
		if clone.CDCStartTimestamp.T != uint32(w+100) || clone.CDCStartTimestamp.I != iterations {
			t.Fatalf("clones[%d].CDCStartTimestamp = %+v, want T=%d I=%d",
				w, *clone.CDCStartTimestamp, w+100, iterations)
		}
		wantPhase := workerPhases[w%len(workerPhases)]
		if raw.Jobs[w].JobID != jobIDs[w] ||
			raw.Jobs[w].LifecycleState != telemetry.LifecycleStateRunning ||
			raw.Jobs[w].Phase != wantPhase {
			t.Fatalf("raw.Jobs[%d] = %+v, want JobID=%s RUNNING phase=%q",
				w, raw.Jobs[w], jobIDs[w], wantPhase)
		}
	}
}

func TestCanonicalConstantsAndPhaseResultZeroValue(t *testing.T) {
	t.Parallel()

	if phase.IDPreflight != "preflight" ||
		phase.IDCaptureToken != "capture-token" ||
		phase.IDBackfill != "backfill" ||
		phase.IDRetryDLQ != "retry-dlq" ||
		phase.IDStreamingCDC != "streaming-cdc" {
		t.Fatalf("unexpected ID constants: %q %q %q %q %q",
			phase.IDPreflight, phase.IDCaptureToken, phase.IDBackfill, phase.IDRetryDLQ, phase.IDStreamingCDC)
	}

	if phase.Completed != "completed" ||
		phase.Skipped != "skipped" ||
		phase.Interrupted != "interrupted" {
		t.Fatalf("unexpected Status constants: %q %q %q",
			phase.Completed, phase.Skipped, phase.Interrupted)
	}

	if phase.SignalNone != "" || phase.SignalResetRecoveryEpoch != "reset_recovery_epoch" {
		t.Fatalf("unexpected Signal constants: %q %q",
			phase.SignalNone, phase.SignalResetRecoveryEpoch)
	}

	if phase.DLQErrorCategoryTransient != "transient" ||
		phase.DLQErrorCategoryPermanent != "permanent" ||
		phase.DLQErrorCategoryUnknown != "unknown" {
		t.Fatalf("unexpected DLQErrorCategory constants: %q %q %q",
			phase.DLQErrorCategoryTransient, phase.DLQErrorCategoryPermanent, phase.DLQErrorCategoryUnknown)
	}

	var zero phase.PhaseResult
	if zero.Signal != phase.SignalNone {
		t.Fatalf("zero PhaseResult.Signal = %q, want %q", zero.Signal, phase.SignalNone)
	}
	if zero.FailedCount != 0 {
		t.Fatalf("zero PhaseResult.FailedCount = %d, want 0", zero.FailedCount)
	}
}
