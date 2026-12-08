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

package pipeline_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/phase"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/pipeline"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/state"
)

type ctxKey string

type fakeDLQInspector struct {
	count int64
	err   error

	calls     int
	ctx       context.Context
	pairIndex int
	dlqPhase  string
}

var _ phase.DLQInspector = (*fakeDLQInspector)(nil)

func (f *fakeDLQInspector) CountUnresolved(ctx context.Context, pairIndex int, dlqPhase string) (int64, error) {
	f.calls++
	f.ctx = ctx
	f.pairIndex = pairIndex
	f.dlqPhase = dlqPhase
	return f.count, f.err
}

func TestBackfillGate_Name(t *testing.T) {
	t.Parallel()

	var gate pipeline.TransitionGate = pipeline.BackfillGate{}
	if got, want := gate.Name(), "backfill-gate"; got != want {
		t.Fatalf("BackfillGate.Name() = %q, want %q", got, want)
	}
}

func TestBackfillGate_Check_ZeroCountPasses(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		pairIndex int
		ctxVal    string
	}{
		{
			name:      "pair index zero lower bound",
			pairIndex: 0,
			ctxVal:    "trace-pair-0",
		},
		{
			name:      "positive pair index",
			pairIndex: 2,
			ctxVal:    "trace-pair-2",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			const key ctxKey = "request-id"
			ctx := context.WithValue(context.Background(), key, tc.ctxVal)
			inspector := &fakeDLQInspector{count: 0}
			env := &phase.ExecutionEnv{
				PairIndex: tc.pairIndex,
				DLQ:       inspector,
			}

			err := (pipeline.BackfillGate{}).Check(ctx, env)
			if err != nil {
				t.Fatalf("Check(pairIndex=%d) returned unexpected error: %v", tc.pairIndex, err)
			}
			if inspector.calls != 1 {
				t.Fatalf("CountUnresolved calls = %d, want 1", inspector.calls)
			}
			if inspector.ctx != ctx {
				t.Fatalf("CountUnresolved ctx = %v, want exact caller ctx %v", inspector.ctx, ctx)
			}
			if inspector.pairIndex != tc.pairIndex {
				t.Fatalf("CountUnresolved pairIndex = %d, want %d", inspector.pairIndex, tc.pairIndex)
			}
			if inspector.dlqPhase != state.DLQPhaseBackfill {
				t.Fatalf("CountUnresolved dlqPhase = %q, want %q", inspector.dlqPhase, state.DLQPhaseBackfill)
			}
		})
	}
}

func TestBackfillGate_Check_BlocksWhenUnresolvedRecordsRemain(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		count     int64
		wantCount string
	}{
		{
			name:      "single unresolved record",
			count:     1,
			wantCount: "1",
		},
		{
			name:      "multiple unresolved records",
			count:     7,
			wantCount: "7",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			inspector := &fakeDLQInspector{count: tc.count}
			env := &phase.ExecutionEnv{
				PairIndex: 3,
				DLQ:       inspector,
			}

			err := (pipeline.BackfillGate{}).Check(context.Background(), env)
			if !errors.Is(err, pipeline.ErrGateBlocked) {
				t.Fatalf("Check(count=%d) error = %v, want errors.Is(ErrGateBlocked)", tc.count, err)
			}
			msg := err.Error()
			for _, want := range []string{"backfill-gate", tc.wantCount, "3"} {
				if !strings.Contains(msg, want) {
					t.Errorf("Check(count=%d) error = %q, want substring %q", tc.count, msg, want)
				}
			}
		})
	}
}

func TestBackfillGate_Check_RejectsNegativeCountWithoutErrGateBlocked(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		count     int64
		wantCount string
	}{
		{
			name:      "minus one",
			count:     -1,
			wantCount: "-1",
		},
		{
			name:      "minus forty-two",
			count:     -42,
			wantCount: "-42",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			inspector := &fakeDLQInspector{count: tc.count}
			env := &phase.ExecutionEnv{
				PairIndex: 1,
				DLQ:       inspector,
			}

			err := (pipeline.BackfillGate{}).Check(context.Background(), env)
			if err == nil {
				t.Fatalf("Check(count=%d) = nil, want non-nil error", tc.count)
			}
			if errors.Is(err, pipeline.ErrGateBlocked) {
				t.Fatalf("Check(count=%d) error = %v, must not wrap ErrGateBlocked", tc.count, err)
			}
			if !strings.Contains(err.Error(), tc.wantCount) {
				t.Fatalf("Check(count=%d) error = %q, want substring %q", tc.count, err.Error(), tc.wantCount)
			}
		})
	}
}

func TestBackfillGate_Check_WrapsInspectorErrorWithoutErrGateBlocked(t *testing.T) {
	t.Parallel()

	errBoom := errors.New("boom")
	inspector := &fakeDLQInspector{err: errBoom}
	env := &phase.ExecutionEnv{
		PairIndex: 2,
		DLQ:       inspector,
	}

	err := (pipeline.BackfillGate{}).Check(context.Background(), env)
	if !errors.Is(err, errBoom) {
		t.Fatalf("Check() error = %v, want errors.Is(errBoom)", err)
	}
	if errors.Is(err, pipeline.ErrGateBlocked) {
		t.Fatalf("Check() error = %v, must not wrap ErrGateBlocked", err)
	}
}

func TestBackfillGate_Check_ForwardsCanceledContext(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	inspector := &fakeDLQInspector{err: ctx.Err()}
	env := &phase.ExecutionEnv{
		PairIndex: 0,
		DLQ:       inspector,
	}

	err := (pipeline.BackfillGate{}).Check(ctx, env)
	if inspector.ctx != ctx {
		t.Fatalf("CountUnresolved ctx = %v, want exact canceled ctx %v", inspector.ctx, ctx)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Check(canceled) error = %v, want errors.Is(context.Canceled)", err)
	}
	if errors.Is(err, pipeline.ErrGateBlocked) {
		t.Fatalf("Check(canceled) error = %v, must not wrap ErrGateBlocked", err)
	}
}

func TestBackfillGate_Check_NilEnvFailsWithoutErrGateBlocked(t *testing.T) {
	t.Parallel()

	err := (pipeline.BackfillGate{}).Check(context.Background(), nil)
	if err == nil {
		t.Fatal("Check(nil) = nil, want non-nil error")
	}
	if errors.Is(err, pipeline.ErrGateBlocked) {
		t.Fatalf("Check(nil) error = %v, must not wrap ErrGateBlocked", err)
	}
}

func TestBackfillGate_Check_NegativePairIndexFailsBeforeCallingInspector(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		pairIndex int
	}{
		{name: "minus one", pairIndex: -1},
		{name: "minus five", pairIndex: -5},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			inspector := &fakeDLQInspector{count: 0}
			env := &phase.ExecutionEnv{
				PairIndex: tc.pairIndex,
				DLQ:       inspector,
			}

			err := (pipeline.BackfillGate{}).Check(context.Background(), env)
			if err == nil {
				t.Fatalf("Check(pairIndex=%d) = nil, want non-nil error", tc.pairIndex)
			}
			if errors.Is(err, pipeline.ErrGateBlocked) {
				t.Fatalf("Check(pairIndex=%d) error = %v, must not wrap ErrGateBlocked", tc.pairIndex, err)
			}
			if inspector.calls != 0 {
				t.Fatalf("CountUnresolved calls = %d, want 0", inspector.calls)
			}
		})
	}
}

func TestBackfillGate_Check_NilInspectorBehavior(t *testing.T) {
	t.Parallel()

	t.Run("non-dry-run fails closed", func(t *testing.T) {
		t.Parallel()

		env := &phase.ExecutionEnv{
			PairIndex: 0,
			DryRun:    false,
			DLQ:       nil,
		}
		err := (pipeline.BackfillGate{}).Check(context.Background(), env)
		if err == nil {
			t.Fatal("Check(DryRun=false, DLQ=nil) = nil, want non-nil error")
		}
		if errors.Is(err, pipeline.ErrGateBlocked) {
			t.Fatalf("Check(DryRun=false, DLQ=nil) error = %v, must not wrap ErrGateBlocked", err)
		}
	})

	t.Run("dry-run with nil inspector passes", func(t *testing.T) {
		t.Parallel()

		env := &phase.ExecutionEnv{
			PairIndex: 0,
			DryRun:    true,
			DLQ:       nil,
		}
		if err := (pipeline.BackfillGate{}).Check(context.Background(), env); err != nil {
			t.Fatalf("Check(DryRun=true, DLQ=nil) = %v, want nil", err)
		}
	})
}

func TestBackfillGate_Check_DryRunWithConfiguredInspectorStillBlocks(t *testing.T) {
	t.Parallel()

	inspector := &fakeDLQInspector{count: 3}
	env := &phase.ExecutionEnv{
		PairIndex: 4,
		DryRun:    true,
		DLQ:       inspector,
	}

	err := (pipeline.BackfillGate{}).Check(context.Background(), env)
	if inspector.calls != 1 {
		t.Fatalf("CountUnresolved calls = %d, want 1", inspector.calls)
	}
	if inspector.dlqPhase != state.DLQPhaseBackfill {
		t.Fatalf("CountUnresolved dlqPhase = %q, want %q", inspector.dlqPhase, state.DLQPhaseBackfill)
	}
	if !errors.Is(err, pipeline.ErrGateBlocked) {
		t.Fatalf("Check(DryRun=true, count=3) error = %v, want errors.Is(ErrGateBlocked)", err)
	}
	msg := err.Error()
	for _, want := range []string{"3", "4"} {
		if !strings.Contains(msg, want) {
			t.Errorf("Check(DryRun=true, count=3) error = %q, want substring %q", msg, want)
		}
	}
}
