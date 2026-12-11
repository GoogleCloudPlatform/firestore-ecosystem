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
		name   string
		jobID  string
		ctxVal string
	}{
		{
			name:   "first deterministic job UUID",
			jobID:  testJobUUID(0),
			ctxVal: "trace-job-0",
		},
		{
			name:   "non-zero job UUID",
			jobID:  testJobUUID(2),
			ctxVal: "trace-job-2",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			const key ctxKey = "request-id"
			ctx := context.WithValue(context.Background(), key, tc.ctxVal)
			inspector := &fakeDLQInspector{count: 0}
			env := &phase.ExecutionEnv{
				JobID: tc.jobID,
				DLQ:   inspector,
			}

			err := (pipeline.BackfillGate{}).Check(ctx, env)
			if err != nil {
				t.Fatalf("Check(jobID=%q) returned unexpected error: %v", tc.jobID, err)
			}
			if inspector.calls != 1 {
				t.Fatalf("CountUnresolved calls = %d, want 1", inspector.calls)
			}
			if inspector.ctx != ctx {
				t.Fatalf("CountUnresolved ctx = %v, want exact caller ctx %v", inspector.ctx, ctx)
			}
			if inspector.jobID != tc.jobID {
				t.Fatalf("CountUnresolved jobID = %q, want %q", inspector.jobID, tc.jobID)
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

	jobID := testJobUUID(3)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			inspector := &fakeDLQInspector{count: tc.count}
			env := &phase.ExecutionEnv{
				JobID: jobID,
				DLQ:   inspector,
			}

			err := (pipeline.BackfillGate{}).Check(context.Background(), env)
			if !errors.Is(err, pipeline.ErrGateBlocked) {
				t.Fatalf("Check(count=%d) error = %v, want errors.Is(ErrGateBlocked)", tc.count, err)
			}
			msg := err.Error()
			for _, want := range []string{"backfill-gate", tc.wantCount, jobID} {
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

	jobID := testJobUUID(1)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			inspector := &fakeDLQInspector{count: tc.count}
			env := &phase.ExecutionEnv{
				JobID: jobID,
				DLQ:   inspector,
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
		JobID: testJobUUID(2),
		DLQ:   inspector,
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
		JobID: testJobUUID(0),
		DLQ:   inspector,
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

func TestBackfillGate_Check_InvalidJobIDFailsBeforeCallingInspector(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name  string
		jobID string
	}{
		{name: "empty", jobID: ""},
		{name: "whitespace", jobID: "   "},
		{name: "nil UUID", jobID: "00000000-0000-0000-0000-000000000000"},
		{name: "uppercase UUID", jobID: "00000000-0000-4000-8000-00000000000A"},
		{name: "path traversal", jobID: "../job0"},
		{name: "non-hex", jobID: "00000000-0000-4000-8000-00000000000g"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			inspector := &fakeDLQInspector{count: 0}
			env := &phase.ExecutionEnv{
				JobID: tc.jobID,
				DLQ:   inspector,
			}

			err := (pipeline.BackfillGate{}).Check(context.Background(), env)
			if err == nil {
				t.Fatalf("Check(jobID=%q) = nil, want non-nil error", tc.jobID)
			}
			if errors.Is(err, pipeline.ErrGateBlocked) {
				t.Fatalf("Check(jobID=%q) error = %v, must not wrap ErrGateBlocked", tc.jobID, err)
			}
			if inspector.calls != 0 {
				t.Fatalf("CountUnresolved calls = %d, want 0", inspector.calls)
			}
		})
	}
}

func TestBackfillGate_Check_NilInspectorBehavior(t *testing.T) {
	t.Parallel()

	jobID := testJobUUID(0)

	t.Run("non-dry-run fails closed", func(t *testing.T) {
		t.Parallel()

		env := &phase.ExecutionEnv{
			JobID:  jobID,
			DryRun: false,
			DLQ:    nil,
		}
		err := (pipeline.BackfillGate{}).Check(context.Background(), env)
		if err == nil {
			t.Fatal("Check(DryRun=false, DLQ=nil) = nil, want non-nil error")
		}
		if errors.Is(err, pipeline.ErrGateBlocked) {
			t.Fatalf("Check(DryRun=false, DLQ=nil) error = %v, must not wrap ErrGateBlocked", err)
		}
		if !strings.Contains(err.Error(), jobID) {
			t.Fatalf("Check(DryRun=false, DLQ=nil) error = %q, want job ID %q", err.Error(), jobID)
		}
	})

	t.Run("dry-run with nil inspector passes", func(t *testing.T) {
		t.Parallel()

		env := &phase.ExecutionEnv{
			JobID:  jobID,
			DryRun: true,
			DLQ:    nil,
		}
		if err := (pipeline.BackfillGate{}).Check(context.Background(), env); err != nil {
			t.Fatalf("Check(DryRun=true, DLQ=nil) = %v, want nil", err)
		}
	})

	t.Run("dry-run with nil inspector still rejects invalid job ID", func(t *testing.T) {
		t.Parallel()

		env := &phase.ExecutionEnv{
			JobID:  "../invalid",
			DryRun: true,
			DLQ:    nil,
		}
		err := (pipeline.BackfillGate{}).Check(context.Background(), env)
		if err == nil {
			t.Fatal("Check(DryRun=true, DLQ=nil, invalid jobID) = nil, want non-nil error")
		}
		if errors.Is(err, pipeline.ErrGateBlocked) {
			t.Fatalf("Check(DryRun=true, DLQ=nil, invalid jobID) error = %v, must not wrap ErrGateBlocked", err)
		}
	})
}

func TestBackfillGate_Check_DryRunWithConfiguredInspectorStillBlocks(t *testing.T) {
	t.Parallel()

	jobID := testJobUUID(4)
	inspector := &fakeDLQInspector{count: 3}
	env := &phase.ExecutionEnv{
		JobID:  jobID,
		DryRun: true,
		DLQ:    inspector,
	}

	err := (pipeline.BackfillGate{}).Check(context.Background(), env)
	if inspector.calls != 1 {
		t.Fatalf("CountUnresolved calls = %d, want 1", inspector.calls)
	}
	if inspector.jobID != jobID {
		t.Fatalf("CountUnresolved jobID = %q, want %q", inspector.jobID, jobID)
	}
	if inspector.dlqPhase != state.DLQPhaseBackfill {
		t.Fatalf("CountUnresolved dlqPhase = %q, want %q", inspector.dlqPhase, state.DLQPhaseBackfill)
	}
	if !errors.Is(err, pipeline.ErrGateBlocked) {
		t.Fatalf("Check(DryRun=true, count=3) error = %v, want errors.Is(ErrGateBlocked)", err)
	}
	msg := err.Error()
	for _, want := range []string{"3", jobID} {
		if !strings.Contains(msg, want) {
			t.Errorf("Check(DryRun=true, count=3) error = %q, want substring %q", msg, want)
		}
	}
}
