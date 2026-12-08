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

type stubDLQInspector struct {
	count int64
}

var _ phase.DLQInspector = (*stubDLQInspector)(nil)

func (s *stubDLQInspector) CountUnresolved(_ context.Context, _ int, _ string) (int64, error) {
	return s.count, nil
}

func TestExecutionEnv_Reporter_DefaultsToNoopWhenNilOrUnset(t *testing.T) {
	t.Parallel()

	var nilEnv *phase.ExecutionEnv
	if got := nilEnv.Reporter(); got != (telemetry.NoopReporter{}) {
		t.Fatalf("nilEnv.Reporter() = %T (%v), want telemetry.NoopReporter{}", got, got)
	} else if p := got.Phase(); p != telemetry.PhaseStarting {
		t.Fatalf("nilEnv.Reporter().Phase() = %q, want %q", p, telemetry.PhaseStarting)
	}

	emptyEnv := &phase.ExecutionEnv{}
	got := emptyEnv.Reporter()
	if got != (telemetry.NoopReporter{}) {
		t.Fatalf("emptyEnv.Reporter() = %T (%v), want telemetry.NoopReporter{}", got, got)
	}
	if p := got.Phase(); p != telemetry.PhaseStarting {
		t.Fatalf("emptyEnv.Reporter().Phase() = %q, want %q", p, telemetry.PhaseStarting)
	}
	if emptyEnv.Telemetry != nil {
		t.Fatalf("emptyEnv.Telemetry = %v, want nil (unchanged)", emptyEnv.Telemetry)
	}
}

func TestExecutionEnv_Reporter_ReturnsConfiguredTracker(t *testing.T) {
	t.Parallel()

	tracker := telemetry.NewRunTracker(2)
	env := &phase.ExecutionEnv{Telemetry: tracker}

	if got := env.Reporter(); got != tracker {
		t.Fatalf("env.Reporter() = %p, want %p", got, tracker)
	}
}

func TestExecutionEnv_Reporter_PreservesTypedNilTrackerSafely(t *testing.T) {
	t.Parallel()

	var typedNil *telemetry.RunTracker
	env := &phase.ExecutionEnv{Telemetry: typedNil}

	got := env.Reporter()
	if got != typedNil {
		t.Fatalf("env.Reporter() = %T, want typed-nil *telemetry.RunTracker", got)
	}
	if p := got.Phase(); p != telemetry.PhaseStarting {
		t.Fatalf("typedNil.Phase() = %q, want %q", p, telemetry.PhaseStarting)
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

func TestExecutionEnv_ForPair_OverridesPairFieldsAndClonesPointers(t *testing.T) {
	t.Parallel()

	store, err := state.Open(t.TempDir())
	if err != nil {
		t.Fatalf("state.Open() error = %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	pair0 := config.DatabasePair{
		Source: config.SourceConfig{Database: "src_zero"},
		Target: config.TargetConfig{Database: "dst_zero"},
	}
	pair1 := config.DatabasePair{
		Source: config.SourceConfig{Database: "src_one"},
		Target: config.TargetConfig{Database: "dst_one"},
	}
	cfg := &config.Config{
		SaveThreshold: 250,
		DatabasePairs: []config.DatabasePair{pair0, pair1},
	}
	dlq := &stubDLQInspector{count: 5}
	tracker := telemetry.NewRunTracker(2)
	log := logger.New()
	wantTS := primitive.Timestamp{T: 1700000100, I: 7}
	wantRetry := phase.RetryOptions{
		TargetPhase:   state.DLQPhaseBackfill,
		ErrorCategory: phase.DLQErrorCategoryTransient,
	}
	ts := wantTS
	retry := wantRetry

	base := &phase.ExecutionEnv{
		PairIndex:            0,
		Pair:                 pair0,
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

	clone1 := base.ForPair(1, pair1, 2, true)
	clone2 := base.ForPair(2, pair1, 3, false)

	if clone1 == base {
		t.Fatal("ForPair returned base pointer instead of a clone")
	}
	if clone1.PairIndex != 1 || clone1.Epoch != 2 || !clone1.AllowEpochReset {
		t.Fatalf("clone1 pair fields = (pairIndex=%d, epoch=%d, allowReset=%v), want (1, 2, true)",
			clone1.PairIndex, clone1.Epoch, clone1.AllowEpochReset)
	}
	if diff := cmp.Diff(pair1, clone1.Pair); diff != "" {
		t.Fatalf("clone1.Pair mismatch (-want +got):\n%s", diff)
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
		t.Fatalf("clone1 did not preserve run-scoped fields and collaborators: %+v", clone1)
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
	if base.PairIndex != 0 || base.Epoch != 1 || base.AllowEpochReset || base.Pair.Source.Database != "src_zero" {
		t.Fatalf("base pair fields mutated: %+v", base)
	}
}

func TestExecutionEnv_ForPair_PreservesNilOptionalPointers(t *testing.T) {
	t.Parallel()

	base := &phase.ExecutionEnv{Mode: config.ModeCDCOnly}
	pair := config.DatabasePair{Source: config.SourceConfig{Database: "src"}}

	clone := base.ForPair(0, pair, 1, false)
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

func TestExecutionEnv_ForPair_NilReceiver(t *testing.T) {
	t.Parallel()

	var nilEnv *phase.ExecutionEnv
	pair := config.DatabasePair{
		Source: config.SourceConfig{Database: "src_nil"},
		Target: config.TargetConfig{Database: "dst_nil"},
	}

	clone := nilEnv.ForPair(2, pair, 3, true)
	if clone == nil {
		t.Fatal("nilEnv.ForPair() returned nil, want populated *ExecutionEnv")
	}
	if clone.PairIndex != 2 || clone.Epoch != 3 || !clone.AllowEpochReset {
		t.Fatalf("clone pair fields = (pairIndex=%d, epoch=%d, allowReset=%v), want (2, 3, true)",
			clone.PairIndex, clone.Epoch, clone.AllowEpochReset)
	}
	if diff := cmp.Diff(pair, clone.Pair); diff != "" {
		t.Fatalf("clone.Pair mismatch (-want +got):\n%s", diff)
	}
	if clone.Retry != nil || clone.CDCStartTimestamp != nil {
		t.Fatalf("clone optional pointers = (Retry=%v, TS=%v), want (nil, nil)",
			clone.Retry, clone.CDCStartTimestamp)
	}
}

func TestExecutionEnv_ForPair_PreservesNonClampedIndices(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		pairIndex int
		epoch     int
	}{
		{name: "negative_pairIndex_and_zero_epoch", pairIndex: -1, epoch: 0},
		{name: "negative_pairIndex_and_negative_epoch", pairIndex: -3, epoch: -2},
	}

	base := &phase.ExecutionEnv{PairIndex: 4, Epoch: 5}
	pair := config.DatabasePair{Source: config.SourceConfig{Database: "src"}}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			clone := base.ForPair(tc.pairIndex, pair, tc.epoch, false)
			if clone.PairIndex != tc.pairIndex {
				t.Fatalf("clone.PairIndex = %d, want %d verbatim", clone.PairIndex, tc.pairIndex)
			}
			if clone.Epoch != tc.epoch {
				t.Fatalf("clone.Epoch = %d, want %d verbatim", clone.Epoch, tc.epoch)
			}
		})
	}
}

func TestExecutionEnv_ConcurrentReadAndForPair(t *testing.T) {
	t.Parallel()

	origRetry := phase.RetryOptions{
		TargetPhase:   state.DLQPhaseBackfill,
		ErrorCategory: phase.DLQErrorCategoryUnknown,
	}
	origTS := primitive.Timestamp{T: 1700000200, I: 3}

	base := &phase.ExecutionEnv{
		PairIndex: 0,
		Epoch:     1,
		Telemetry: telemetry.NewRunTracker(8),
		Retry: &phase.RetryOptions{
			TargetPhase:   origRetry.TargetPhase,
			ErrorCategory: origRetry.ErrorCategory,
		},
		CDCStartTimestamp: &primitive.Timestamp{T: origTS.T, I: origTS.I},
	}

	const workers = 12
	const iterations = 25
	clones := make([]*phase.ExecutionEnv, workers)
	start := make(chan struct{})

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		go func(workerID int) {
			defer wg.Done()
			<-start

			var last *phase.ExecutionEnv
			for i := range iterations {
				pair := config.DatabasePair{Source: config.SourceConfig{Database: "src"}}
				last = base.ForPair(workerID, pair, i+1, workerID%2 == 0)

				_ = base.Reporter().Phase()
				base.Logger().Info("concurrent base fallback log")
				_ = last.Reporter().Phase()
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
	if base.PairIndex != 0 || base.Epoch != 1 || base.AllowEpochReset || base.Log != nil {
		t.Fatalf("base fields mutated: %+v", base)
	}
	for w, clone := range clones {
		if clone == nil {
			t.Fatalf("clones[%d] is nil", w)
		}
		if clone.CDCStartTimestamp.T != uint32(w+100) || clone.CDCStartTimestamp.I != iterations {
			t.Fatalf("clones[%d].CDCStartTimestamp = %+v, want T=%d I=%d",
				w, *clone.CDCStartTimestamp, w+100, iterations)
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
