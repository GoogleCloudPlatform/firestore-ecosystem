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
	"go.mongodb.org/mongo-driver/bson/primitive"
)

type ctxKey string

func TestBackfillGate_Name(t *testing.T) {
	t.Parallel()

	var gate pipeline.TransitionGate = pipeline.BackfillGate{}
	if got, want := gate.Name(), "backfill-gate"; got != want {
		t.Fatalf("BackfillGate.Name() = %q, want %q", got, want)
	}
}

func TestGateBlockedError_NilAndFormatting(t *testing.T) {
	t.Parallel()

	var nilErr *pipeline.GateBlockedError
	if got, want := nilErr.Error(), pipeline.ErrGateBlocked.Error(); got != want {
		t.Fatalf("(*GateBlockedError)(nil).Error() = %q, want %q", got, want)
	}
	if !errors.Is(nilErr, pipeline.ErrGateBlocked) {
		t.Fatalf("errors.Is(nil *GateBlockedError, ErrGateBlocked) = false, want true")
	}

	jobID := testJobUUID(0)
	cases := []struct {
		name         string
		err          *pipeline.GateBlockedError
		wantContains []string
	}{
		{
			name: "missing resume token",
			err: &pipeline.GateBlockedError{
				Gate:   "backfill-gate",
				JobID:  jobID,
				Reason: pipeline.GateBlockedMissingResumeToken,
			},
			wantContains: []string{"backfill-gate", jobID, string(pipeline.GateBlockedMissingResumeToken)},
		},
		{
			name: "unresolved backfill DLQ",
			err: &pipeline.GateBlockedError{
				Gate:            "backfill-gate",
				JobID:           jobID,
				Reason:          pipeline.GateBlockedUnresolvedBackfillDLQ,
				UnresolvedCount: 4,
			},
			wantContains: []string{"backfill-gate", jobID, "4", string(pipeline.GateBlockedUnresolvedBackfillDLQ)},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			if !errors.Is(tc.err, pipeline.ErrGateBlocked) {
				t.Fatalf("errors.Is(%v, ErrGateBlocked) = false, want true", tc.err)
			}
			var target *pipeline.GateBlockedError
			if !errors.As(tc.err, &target) || target != tc.err {
				t.Fatalf("errors.As(%v, &GateBlockedError) = (%v, %v), want %v", tc.err, target, target == tc.err, tc.err)
			}
			msg := tc.err.Error()
			for _, want := range tc.wantContains {
				if !strings.Contains(msg, want) {
					t.Errorf("Error() = %q, want substring %q", msg, want)
				}
			}
		})
	}
}

func TestBackfillGate_Check_AllowsValidRuns(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name          string
		seedToken     bool
		dryRun        bool
		nilStore      bool
		nilDLQ        bool
		startTS       *primitive.Timestamp
		wantDLQCalled bool
	}{
		{
			name:          "valid resume token and zero DLQ",
			seedToken:     true,
			wantDLQCalled: true,
		},
		{
			name:          "missing token allowed with explicit CDCStartTimestamp",
			seedToken:     false,
			startTS:       &primitive.Timestamp{T: 1700000000, I: 1},
			wantDLQCalled: true,
		},
		{
			name:     "dry-run with nil store and nil DLQ",
			dryRun:   true,
			nilStore: true,
			nilDLQ:   true,
		},
		{
			name:      "dry-run with missing resume token and nil DLQ",
			seedToken: false,
			dryRun:    true,
			nilDLQ:    true,
		},
		{
			name:          "dry-run with valid resume token and zero DLQ",
			seedToken:     true,
			dryRun:        true,
			wantDLQCalled: true,
		},
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			const key ctxKey = "request-id"
			ctx := context.WithValue(context.Background(), key, tc.name)

			var store *state.StateStore
			jobID := testJobUUID(i)
			if !tc.nilStore {
				store, _ = openTestStore(t, false)
				if tc.seedToken {
					jobID = seedGateTestJobWithToken(t, store, i)
				} else {
					jobID = ensureGateTestJob(t, store, i)
				}
			}

			var inspector *fakeDLQInspector
			var dlq phase.DLQInspector
			if !tc.nilDLQ {
				inspector = &fakeDLQInspector{count: 0}
				dlq = inspector
			}

			env := &phase.ExecutionEnv{
				JobID:             jobID,
				Store:             store,
				DLQ:               dlq,
				DryRun:            tc.dryRun,
				CDCStartTimestamp: tc.startTS,
			}

			if err := (pipeline.BackfillGate{}).Check(ctx, env); err != nil {
				t.Fatalf("Check() returned unexpected error: %v", err)
			}

			if tc.wantDLQCalled {
				if inspector.calls != 1 {
					t.Fatalf("CountUnresolved calls = %d, want 1", inspector.calls)
				}
				if inspector.ctx != ctx {
					t.Fatalf("CountUnresolved ctx = %v, want exact caller ctx %v", inspector.ctx, ctx)
				}
				if inspector.jobID != jobID {
					t.Fatalf("CountUnresolved jobID = %q, want %q", inspector.jobID, jobID)
				}
				if inspector.dlqPhase != state.DLQPhaseBackfill {
					t.Fatalf("CountUnresolved dlqPhase = %q, want %q", inspector.dlqPhase, state.DLQPhaseBackfill)
				}
			}
		})
	}
}

func TestBackfillGate_Check_BlocksPreconditions(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name          string
		seedToken     bool
		dryRun        bool
		startTS       *primitive.Timestamp
		dlqCount      int64
		wantReason    pipeline.GateBlockedReason
		wantCount     int64
		wantDLQCalled int
	}{
		{
			name:          "missing resume token blocks before calling DLQ",
			seedToken:     false,
			dlqCount:      5,
			wantReason:    pipeline.GateBlockedMissingResumeToken,
			wantCount:     0,
			wantDLQCalled: 0,
		},
		{
			name:          "single unresolved backfill DLQ record blocks",
			seedToken:     true,
			dlqCount:      1,
			wantReason:    pipeline.GateBlockedUnresolvedBackfillDLQ,
			wantCount:     1,
			wantDLQCalled: 1,
		},
		{
			name:          "multiple unresolved backfill DLQ records block",
			seedToken:     true,
			dlqCount:      7,
			wantReason:    pipeline.GateBlockedUnresolvedBackfillDLQ,
			wantCount:     7,
			wantDLQCalled: 1,
		},
		{
			name:          "CDCStartTimestamp allows missing token but still blocks DLQ",
			seedToken:     false,
			startTS:       &primitive.Timestamp{T: 1700000000, I: 2},
			dlqCount:      2,
			wantReason:    pipeline.GateBlockedUnresolvedBackfillDLQ,
			wantCount:     2,
			wantDLQCalled: 1,
		},
		{
			name:          "dry-run allows missing token but still blocks non-nil DLQ",
			seedToken:     false,
			dryRun:        true,
			dlqCount:      3,
			wantReason:    pipeline.GateBlockedUnresolvedBackfillDLQ,
			wantCount:     3,
			wantDLQCalled: 1,
		},
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			store, _ := openTestStore(t, false)
			var jobID string
			if tc.seedToken {
				jobID = seedGateTestJobWithToken(t, store, i)
			} else {
				jobID = ensureGateTestJob(t, store, i)
			}

			inspector := &fakeDLQInspector{count: tc.dlqCount}
			env := &phase.ExecutionEnv{
				JobID:             jobID,
				Store:             store,
				DLQ:               inspector,
				DryRun:            tc.dryRun,
				CDCStartTimestamp: tc.startTS,
			}

			err := (pipeline.BackfillGate{}).Check(context.Background(), env)
			if !errors.Is(err, pipeline.ErrGateBlocked) {
				t.Fatalf("Check() error = %v, want errors.Is(ErrGateBlocked)", err)
			}

			var blocked *pipeline.GateBlockedError
			if !errors.As(err, &blocked) {
				t.Fatalf("Check() error = %T (%v), want *GateBlockedError", err, err)
			}
			if blocked.Gate != "backfill-gate" {
				t.Errorf("blocked.Gate = %q, want %q", blocked.Gate, "backfill-gate")
			}
			if blocked.JobID != jobID {
				t.Errorf("blocked.JobID = %q, want %q", blocked.JobID, jobID)
			}
			if blocked.Reason != tc.wantReason {
				t.Errorf("blocked.Reason = %q, want %q", blocked.Reason, tc.wantReason)
			}
			if blocked.UnresolvedCount != tc.wantCount {
				t.Errorf("blocked.UnresolvedCount = %d, want %d", blocked.UnresolvedCount, tc.wantCount)
			}
			if inspector.calls != tc.wantDLQCalled {
				t.Errorf("CountUnresolved calls = %d, want %d", inspector.calls, tc.wantDLQCalled)
			}
		})
	}
}

func TestBackfillGate_Check_FailsClosedWithoutErrGateBlocked(t *testing.T) {
	t.Parallel()

	t.Run("nil env", func(t *testing.T) {
		t.Parallel()

		err := (pipeline.BackfillGate{}).Check(context.Background(), nil)
		assertNonGateBlockedError(t, err, "")
	})

	t.Run("invalid job IDs fail before store or DLQ", func(t *testing.T) {
		t.Parallel()

		closedStore, _ := openTestStore(t, false)
		if err := closedStore.Close(); err != nil {
			t.Fatalf("closedStore.Close() error = %v", err)
		}

		invalidIDs := []struct {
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

		for _, tc := range invalidIDs {
			for _, dryRun := range []bool{false, true} {
				subName := tc.name
				if dryRun {
					subName += "/dry-run"
				} else {
					subName += "/writable"
				}
				t.Run(subName, func(t *testing.T) {
					t.Parallel()

					inspector := &fakeDLQInspector{count: 0}
					env := &phase.ExecutionEnv{
						JobID:  tc.jobID,
						DryRun: dryRun,
						Store:  closedStore,
						DLQ:    inspector,
					}
					err := (pipeline.BackfillGate{}).Check(context.Background(), env)
					assertNonGateBlockedError(t, err, "invalid job ID")
					if errors.Is(err, state.ErrStoreClosed) {
						t.Fatalf("Check() error = %v, must fail on UUID before touching Store", err)
					}
					if inspector.calls != 0 {
						t.Fatalf("CountUnresolved calls = %d, want 0", inspector.calls)
					}
				})
			}
		}
	})

	t.Run("missing store or DLQ on non-dry-run", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		unseededJobID := ensureGateTestJob(t, store, 10)
		inspector := &fakeDLQInspector{count: 0}

		err := (pipeline.BackfillGate{}).Check(context.Background(), &phase.ExecutionEnv{
			JobID: unseededJobID,
			Store: nil,
			DLQ:   inspector,
		})
		assertNonGateBlockedError(t, err, unseededJobID)
		if inspector.calls != 0 {
			t.Fatalf("nil Store: CountUnresolved calls = %d, want 0", inspector.calls)
		}

		err = (pipeline.BackfillGate{}).Check(context.Background(), &phase.ExecutionEnv{
			JobID: unseededJobID,
			Store: store,
			DLQ:   nil,
		})
		assertNonGateBlockedError(t, err, unseededJobID)
	})

	t.Run("closed store fails closed even on dry-run or CDCStartTimestamp", func(t *testing.T) {
		t.Parallel()

		modes := []struct {
			name    string
			dryRun  bool
			startTS *primitive.Timestamp
		}{
			{name: "writable"},
			{name: "dry-run", dryRun: true},
			{name: "explicit timestamp", startTS: &primitive.Timestamp{T: 1700000000, I: 1}},
		}

		for i, tc := range modes {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				store, _ := openTestStore(t, false)
				jobID := seedGateTestJobWithToken(t, store, 20+i)
				if err := store.Close(); err != nil {
					t.Fatalf("store.Close() error = %v", err)
				}
				inspector := &fakeDLQInspector{count: 0}

				err := (pipeline.BackfillGate{}).Check(context.Background(), &phase.ExecutionEnv{
					JobID:             jobID,
					Store:             store,
					DLQ:               inspector,
					DryRun:            tc.dryRun,
					CDCStartTimestamp: tc.startTS,
				})
				assertNonGateBlockedError(t, err, jobID)
				if !errors.Is(err, state.ErrStoreClosed) {
					t.Fatalf("Check() error = %v, want errors.Is(ErrStoreClosed)", err)
				}
				if inspector.calls != 0 {
					t.Fatalf("CountUnresolved calls = %d, want 0", inspector.calls)
				}
			})
		}
	})

	t.Run("corrupt checkpoint fails closed even on dry-run or CDCStartTimestamp", func(t *testing.T) {
		t.Parallel()

		modes := []struct {
			name    string
			dryRun  bool
			startTS *primitive.Timestamp
		}{
			{name: "writable"},
			{name: "dry-run", dryRun: true},
			{name: "explicit timestamp", startTS: &primitive.Timestamp{T: 1700000000, I: 1}},
		}

		for i, tc := range modes {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				store, _ := openTestStore(t, false)
				jobID := seedGateTestJobWithToken(t, store, 30+i)
				corruptJobCheckpoint(t, store, jobID)
				inspector := &fakeDLQInspector{count: 0}

				err := (pipeline.BackfillGate{}).Check(context.Background(), &phase.ExecutionEnv{
					JobID:             jobID,
					Store:             store,
					DLQ:               inspector,
					DryRun:            tc.dryRun,
					CDCStartTimestamp: tc.startTS,
				})
				assertNonGateBlockedError(t, err, jobID)
				if inspector.calls != 0 {
					t.Fatalf("CountUnresolved calls = %d, want 0", inspector.calls)
				}
			})
		}
	})

	t.Run("DLQ inspector error", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		jobID := seedGateTestJobWithToken(t, store, 40)

		errBoom := errors.New("boom")
		err := (pipeline.BackfillGate{}).Check(context.Background(), &phase.ExecutionEnv{
			JobID: jobID,
			Store: store,
			DLQ:   &fakeDLQInspector{err: errBoom},
		})
		assertNonGateBlockedError(t, err, jobID)
		if !errors.Is(err, errBoom) {
			t.Fatalf("Check() error = %v, want errors.Is(errBoom)", err)
		}
	})

	t.Run("negative DLQ count", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		jobID := seedGateTestJobWithToken(t, store, 41)

		for _, neg := range []struct {
			count int64
			want  string
		}{
			{count: -1, want: "-1"},
			{count: -42, want: "-42"},
		} {
			t.Run(neg.want, func(t *testing.T) {
				t.Parallel()

				err := (pipeline.BackfillGate{}).Check(context.Background(), &phase.ExecutionEnv{
					JobID: jobID,
					Store: store,
					DLQ:   &fakeDLQInspector{count: neg.count},
				})
				assertNonGateBlockedError(t, err, neg.want)
			})
		}
	})

	t.Run("canceled context", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		jobID := seedGateTestJobWithToken(t, store, 42)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		inspector := &fakeDLQInspector{err: ctx.Err()}
		err := (pipeline.BackfillGate{}).Check(ctx, &phase.ExecutionEnv{
			JobID: jobID,
			Store: store,
			DLQ:   inspector,
		})
		assertNonGateBlockedError(t, err, jobID)
		if inspector.ctx != ctx {
			t.Fatalf("CountUnresolved ctx = %v, want exact caller ctx %v", inspector.ctx, ctx)
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Check(canceled) error = %v, want errors.Is(context.Canceled)", err)
		}
	})
}

func assertNonGateBlockedError(t *testing.T, err error, wantSubstr string) {
	t.Helper()
	if err == nil {
		t.Fatal("Check() = nil, want non-nil error")
	}
	if errors.Is(err, pipeline.ErrGateBlocked) {
		t.Fatalf("Check() error = %v, must not wrap ErrGateBlocked", err)
	}
	if wantSubstr != "" && !strings.Contains(err.Error(), wantSubstr) {
		t.Fatalf("Check() error = %q, want substring %q", err.Error(), wantSubstr)
	}
}
