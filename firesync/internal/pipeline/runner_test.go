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
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/phase"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/pipeline"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/state"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/telemetry"
	"github.com/google/go-cmp/cmp"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

type funcPhase struct {
	name string
	run  func(context.Context, *phase.ExecutionEnv) (phase.PhaseResult, error)
}

var _ phase.Phase = (*funcPhase)(nil)

func (f *funcPhase) Name() string {
	return f.name
}

func (f *funcPhase) Run(ctx context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
	return f.run(ctx, env)
}

type dlqCall struct {
	pairIndex int
	dlqPhase  string
}

type syncDLQInspector struct {
	mu    sync.Mutex
	calls []dlqCall
	fn    func(context.Context, int, string) (int64, error)
}

var _ phase.DLQInspector = (*syncDLQInspector)(nil)

func (s *syncDLQInspector) CountUnresolved(ctx context.Context, pairIndex int, dlqPhase string) (int64, error) {
	s.mu.Lock()
	s.calls = append(s.calls, dlqCall{pairIndex: pairIndex, dlqPhase: dlqPhase})
	fn := s.fn
	s.mu.Unlock()
	if fn == nil {
		return 0, nil
	}
	return fn(ctx, pairIndex, dlqPhase)
}

func (s *syncDLQInspector) recordedCalls() []dlqCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]dlqCall, len(s.calls))
	copy(out, s.calls)
	return out
}

type pairPhaseEvent struct {
	kind      string
	pairIndex int
	phase     telemetry.Phase
}

type recordingReporter struct {
	*telemetry.RunTracker

	mu                        sync.Mutex
	markDrainingCalls         int
	markDrainingAfterFinalize int
	failureCalls              int
	finalizeStarted           bool
	pairEvents                []pairPhaseEvent
	onMarkDraining            func()
	onRecordFailure           func(count int)
}

var _ telemetry.Reporter = (*recordingReporter)(nil)

func newRecordingReporter(pairCount int) *recordingReporter {
	return &recordingReporter{RunTracker: telemetry.NewRunTracker(pairCount)}
}

func (r *recordingReporter) SetPairPhase(pairIndex int, p telemetry.Phase) {
	r.mu.Lock()
	r.pairEvents = append(r.pairEvents, pairPhaseEvent{kind: "set", pairIndex: pairIndex, phase: p})
	r.mu.Unlock()
	r.RunTracker.SetPairPhase(pairIndex, p)
}

func (r *recordingReporter) ResetPairPhase(pairIndex int, p telemetry.Phase) {
	r.mu.Lock()
	r.pairEvents = append(r.pairEvents, pairPhaseEvent{kind: "reset", pairIndex: pairIndex, phase: p})
	r.mu.Unlock()
	r.RunTracker.ResetPairPhase(pairIndex, p)
}

func (r *recordingReporter) MarkDraining() {
	r.mu.Lock()
	r.markDrainingCalls++
	if r.finalizeStarted {
		r.markDrainingAfterFinalize++
	}
	hook := r.onMarkDraining
	r.mu.Unlock()
	r.RunTracker.MarkDraining()
	if hook != nil {
		hook()
	}
}

func (r *recordingReporter) RecordFailure() {
	r.mu.Lock()
	r.failureCalls++
	count := r.failureCalls
	hook := r.onRecordFailure
	r.mu.Unlock()
	r.RunTracker.RecordFailure()
	if hook != nil {
		hook(count)
	}
}

func (r *recordingReporter) FinalizePhase(candidate telemetry.Phase) telemetry.Phase {
	r.mu.Lock()
	r.finalizeStarted = true
	r.mu.Unlock()
	return r.RunTracker.FinalizePhase(candidate)
}

func (r *recordingReporter) drainStats() (calls, afterFinalize int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.markDrainingCalls, r.markDrainingAfterFinalize
}

func (r *recordingReporter) recordedPairEvents() []pairPhaseEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]pairPhaseEvent, len(r.pairEvents))
	copy(out, r.pairEvents)
	return out
}

type pairBarrier struct {
	mu        sync.Mutex
	remaining int
	ready     chan struct{}
}

func newPairBarrier(n int) *pairBarrier {
	return &pairBarrier{
		remaining: n,
		ready:     make(chan struct{}),
	}
}

func (b *pairBarrier) wait(ctx context.Context) error {
	b.mu.Lock()
	b.remaining--
	if b.remaining == 0 {
		close(b.ready)
	}
	b.mu.Unlock()
	select {
	case <-b.ready:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// manualDeadlineContext allows tests to transition Err to context.DeadlineExceeded
// synchronously at an exact phase synchronization point without real-clock timers.
type manualDeadlineContext struct {
	context.Context
	mu       sync.RWMutex
	err      error
	deadline time.Time
	done     chan struct{}
	once     sync.Once
}

func newManualDeadlineContext() (*manualDeadlineContext, func()) {
	ctx := &manualDeadlineContext{
		Context:  context.Background(),
		deadline: time.Now().Add(time.Hour),
		done:     make(chan struct{}),
	}
	expire := func() {
		ctx.once.Do(func() {
			ctx.mu.Lock()
			ctx.err = context.DeadlineExceeded
			ctx.deadline = time.Now().Add(-time.Second)
			ctx.mu.Unlock()
			close(ctx.done)
		})
	}
	return ctx, expire
}

func (c *manualDeadlineContext) Deadline() (time.Time, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.deadline, true
}

func (c *manualDeadlineContext) Done() <-chan struct{} {
	return c.done
}

func (c *manualDeadlineContext) Err() error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.err
}

func openTestStore(t *testing.T, readOnly bool) (*state.StateStore, string) {
	t.Helper()
	stateDir := filepath.Join(t.TempDir(), "state")
	store, err := state.Open(stateDir, state.WithReadOnly(readOnly))
	if err != nil {
		t.Fatalf("state.Open(%q, readOnly=%v) error = %v", stateDir, readOnly, err)
	}
	t.Cleanup(func() {
		if closeErr := store.Close(); closeErr != nil {
			t.Errorf("store.Close() error = %v", closeErr)
		}
	})
	return store, stateDir
}

func commitValidResumeToken(store *state.StateStore, pairIndex int, tokenData string) error {
	_, err := store.CommitCDCCheckpoints(pairIndex, state.CDCCheckpointSet{
		HashVersion:     state.CurrentPartitioningHashVersion,
		TotalPartitions: 1,
		Partitions: []state.PartitionResumeToken{
			{
				PartitionIndex: 0,
				Data:           tokenData,
				Source:         state.ResumeTokenSourceInitialCapture,
			},
		},
	})
	return err
}

func seedValidResumeToken(t *testing.T, store *state.StateStore, pairIndex int, tokenData string) {
	t.Helper()
	if err := commitValidResumeToken(store, pairIndex, tokenData); err != nil {
		t.Fatalf("CommitCDCCheckpoints(pair=%d) error = %v", pairIndex, err)
	}
}

func makeTestConfig(pairCount int) *config.Config {
	pairs := make([]config.DatabasePair, pairCount)
	for i := range pairCount {
		pairs[i] = config.DatabasePair{
			Source: config.SourceConfig{Database: fmt.Sprintf("src_db_%d", i)},
			Target: config.TargetConfig{Database: fmt.Sprintf("dst_db_%d", i)},
		}
	}
	return &config.Config{DatabasePairs: pairs}
}

func intPtr(v int) *int {
	return &v
}

func snapshotTree(t *testing.T, root string) map[string][]byte {
	t.Helper()
	tree := make(map[string][]byte)
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if d.IsDir() {
			tree[rel] = nil
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		tree[rel] = data
		return nil
	})
	if err != nil {
		t.Fatalf("snapshotTree(%q) error = %v", root, err)
	}
	return tree
}

func assertPathAbsent(t *testing.T, path string) {
	t.Helper()
	_, err := os.Stat(path)
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("os.Stat(%q) error = %v, want os.ErrNotExist", path, err)
	}
}

func TestRunner_Run_AllModesCompleteInCanonicalOrder(t *testing.T) {
	t.Parallel()

	type invocation struct {
		id              phase.ID
		pairIndex       int
		epoch           int
		allowEpochReset bool
	}

	cases := []struct {
		mode           config.Mode
		wantOrder      []invocation
		wantStepStates map[string]state.StepState
	}{
		{
			mode: config.ModeCaptureResumeToken,
			wantOrder: []invocation{
				{id: phase.IDPreflight, pairIndex: -1, epoch: 0, allowEpochReset: false},
				{id: phase.IDCaptureToken, pairIndex: 0, epoch: 1, allowEpochReset: false},
			},
			wantStepStates: map[string]state.StepState{
				"capture-token": state.StepCompleted,
			},
		},
		{
			mode: config.ModeBackfillOnly,
			wantOrder: []invocation{
				{id: phase.IDPreflight, pairIndex: -1, epoch: 0, allowEpochReset: false},
				{id: phase.IDBackfill, pairIndex: 0, epoch: 1, allowEpochReset: false},
			},
			wantStepStates: map[string]state.StepState{
				"backfill": state.StepCompleted,
			},
		},
		{
			mode: config.ModeRetryDLQ,
			wantOrder: []invocation{
				{id: phase.IDPreflight, pairIndex: -1, epoch: 0, allowEpochReset: false},
				{id: phase.IDRetryDLQ, pairIndex: 0, epoch: 1, allowEpochReset: false},
			},
			wantStepStates: map[string]state.StepState{
				"retry-dlq": state.StepCompleted,
			},
		},
		{
			mode: config.ModeCDCOnly,
			wantOrder: []invocation{
				{id: phase.IDPreflight, pairIndex: -1, epoch: 0, allowEpochReset: false},
				{id: phase.IDStreamingCDC, pairIndex: 0, epoch: 1, allowEpochReset: false},
			},
			wantStepStates: map[string]state.StepState{
				"streaming-cdc": state.StepCompleted,
			},
		},
		{
			mode: config.ModeBackfillAndCDC,
			wantOrder: []invocation{
				{id: phase.IDPreflight, pairIndex: -1, epoch: 0, allowEpochReset: false},
				{id: phase.IDCaptureToken, pairIndex: 0, epoch: 1, allowEpochReset: true},
				{id: phase.IDBackfill, pairIndex: 0, epoch: 1, allowEpochReset: true},
				{id: phase.IDStreamingCDC, pairIndex: 0, epoch: 1, allowEpochReset: true},
			},
			wantStepStates: map[string]state.StepState{
				"capture-token":  state.StepCompleted,
				"backfill":       state.StepCompleted,
				"auto-retry-dlq": state.StepSkipped,
				"streaming-cdc":  state.StepCompleted,
			},
		},
	}

	for _, tc := range cases {
		t.Run(string(tc.mode), func(t *testing.T) {
			t.Parallel()

			store, _ := openTestStore(t, false)
			tracker := telemetry.NewRunTracker(1)
			dlq := &syncDLQInspector{}

			var (
				mu   sync.Mutex
				seen []invocation
			)
			record := func(id phase.ID) phase.Phase {
				return &funcPhase{
					name: string(id),
					run: func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
						mu.Lock()
						seen = append(seen, invocation{
							id:              id,
							pairIndex:       env.PairIndex,
							epoch:           env.Epoch,
							allowEpochReset: env.AllowEpochReset,
						})
						mu.Unlock()
						return phase.PhaseResult{Status: phase.Completed}, nil
					},
				}
			}

			runner := pipeline.NewRunner(pipeline.PhaseRegistry{
				phase.IDPreflight:    record(phase.IDPreflight),
				phase.IDCaptureToken: record(phase.IDCaptureToken),
				phase.IDBackfill:     record(phase.IDBackfill),
				phase.IDRetryDLQ:     record(phase.IDRetryDLQ),
				phase.IDStreamingCDC: record(phase.IDStreamingCDC),
			})

			res, err := runner.Run(context.Background(), pipeline.RunRequest{
				Mode:      tc.mode,
				Config:    makeTestConfig(1),
				Store:     store,
				DLQ:       dlq,
				Telemetry: tracker,
			})
			if err != nil {
				t.Fatalf("Run(%q) error = %v, want nil", tc.mode, err)
			}
			wantRes := pipeline.RunResult{
				Status:     phase.Completed,
				FinalPhase: telemetry.PhaseDone,
				Pairs: []pipeline.PairResult{
					{PairIndex: 0, Epoch: 1, EpochResets: 0, Status: phase.Completed},
				},
			}
			if diff := cmp.Diff(wantRes, res); diff != "" {
				t.Fatalf("Run(%q) result mismatch (-want +got):\n%s", tc.mode, diff)
			}
			if got := tracker.Phase(); got != telemetry.PhaseDone {
				t.Fatalf("tracker.Phase() = %q, want %q", got, telemetry.PhaseDone)
			}
			if diff := cmp.Diff(tc.wantOrder, seen, cmp.AllowUnexported(invocation{})); diff != "" {
				t.Fatalf("Run(%q) execution order mismatch (-want +got):\n%s", tc.mode, diff)
			}

			pm, ok := store.PairManifest(0)
			if !ok {
				t.Fatal("PairManifest(0) missing after successful run")
			}
			gotStates := make(map[string]state.StepState, len(pm.Steps))
			for name, rec := range pm.Steps {
				gotStates[name] = rec.State
			}
			if diff := cmp.Diff(tc.wantStepStates, gotStates); diff != "" {
				t.Fatalf("PairManifest(0).Steps mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestRunner_Run_RejectsInvalidRequestsWithoutSideEffects(t *testing.T) {
	t.Parallel()

	var nilCtx context.Context

	cases := []struct {
		name      string
		readOnly  bool
		build     func(store *state.StateStore, tracker telemetry.Reporter, sentinel phase.Phase) (*pipeline.Runner, context.Context, pipeline.RunRequest)
		wantError string
	}{
		{
			name: "nil runner",
			build: func(store *state.StateStore, tracker telemetry.Reporter, _ phase.Phase) (*pipeline.Runner, context.Context, pipeline.RunRequest) {
				return nil, context.Background(), pipeline.RunRequest{
					Mode:      config.ModeBackfillOnly,
					Config:    makeTestConfig(1),
					Store:     store,
					Telemetry: tracker,
				}
			},
			wantError: "pipeline runner is nil",
		},
		{
			name: "nil context",
			build: func(store *state.StateStore, tracker telemetry.Reporter, sentinel phase.Phase) (*pipeline.Runner, context.Context, pipeline.RunRequest) {
				r := pipeline.NewRunner(pipeline.PhaseRegistry{phase.IDPreflight: sentinel, phase.IDBackfill: sentinel})
				return r, nilCtx, pipeline.RunRequest{
					Mode:      config.ModeBackfillOnly,
					Config:    makeTestConfig(1),
					Store:     store,
					Telemetry: tracker,
				}
			},
			wantError: "pipeline context is nil",
		},
		{
			name: "nil store",
			build: func(_ *state.StateStore, tracker telemetry.Reporter, sentinel phase.Phase) (*pipeline.Runner, context.Context, pipeline.RunRequest) {
				r := pipeline.NewRunner(pipeline.PhaseRegistry{phase.IDPreflight: sentinel, phase.IDBackfill: sentinel})
				return r, context.Background(), pipeline.RunRequest{
					Mode:      config.ModeBackfillOnly,
					Config:    makeTestConfig(1),
					Store:     nil,
					Telemetry: tracker,
				}
			},
			wantError: "state store is required",
		},
		{
			name:     "dry-run with writable store",
			readOnly: false,
			build: func(store *state.StateStore, tracker telemetry.Reporter, sentinel phase.Phase) (*pipeline.Runner, context.Context, pipeline.RunRequest) {
				r := pipeline.NewRunner(pipeline.PhaseRegistry{phase.IDPreflight: sentinel, phase.IDBackfill: sentinel})
				return r, context.Background(), pipeline.RunRequest{
					Mode:      config.ModeBackfillOnly,
					Config:    makeTestConfig(1),
					Store:     store,
					Telemetry: tracker,
					DryRun:    true,
				}
			},
			wantError: "dry-run mode requires a read-only state store",
		},
		{
			name:     "non-dry-run with read-only store",
			readOnly: true,
			build: func(store *state.StateStore, tracker telemetry.Reporter, sentinel phase.Phase) (*pipeline.Runner, context.Context, pipeline.RunRequest) {
				r := pipeline.NewRunner(pipeline.PhaseRegistry{phase.IDPreflight: sentinel, phase.IDBackfill: sentinel})
				return r, context.Background(), pipeline.RunRequest{
					Mode:      config.ModeBackfillOnly,
					Config:    makeTestConfig(1),
					Store:     store,
					Telemetry: tracker,
					DryRun:    false,
				}
			},
			wantError: "non-dry-run mode requires a writable state store",
		},
		{
			name: "nil config",
			build: func(store *state.StateStore, tracker telemetry.Reporter, sentinel phase.Phase) (*pipeline.Runner, context.Context, pipeline.RunRequest) {
				r := pipeline.NewRunner(pipeline.PhaseRegistry{phase.IDPreflight: sentinel, phase.IDBackfill: sentinel})
				return r, context.Background(), pipeline.RunRequest{
					Mode:      config.ModeBackfillOnly,
					Config:    nil,
					Store:     store,
					Telemetry: tracker,
				}
			},
			wantError: "config is required",
		},
		{
			name: "empty database pairs",
			build: func(store *state.StateStore, tracker telemetry.Reporter, sentinel phase.Phase) (*pipeline.Runner, context.Context, pipeline.RunRequest) {
				r := pipeline.NewRunner(pipeline.PhaseRegistry{phase.IDPreflight: sentinel, phase.IDBackfill: sentinel})
				return r, context.Background(), pipeline.RunRequest{
					Mode:      config.ModeBackfillOnly,
					Config:    &config.Config{},
					Store:     store,
					Telemetry: tracker,
				}
			},
			wantError: "config must define at least one database pair",
		},
		{
			name: "negative recovery epoch retry budget",
			build: func(store *state.StateStore, tracker telemetry.Reporter, sentinel phase.Phase) (*pipeline.Runner, context.Context, pipeline.RunRequest) {
				r := pipeline.NewRunner(pipeline.PhaseRegistry{phase.IDPreflight: sentinel, phase.IDBackfill: sentinel})
				return r, context.Background(), pipeline.RunRequest{
					Mode:                     config.ModeBackfillOnly,
					Config:                   makeTestConfig(1),
					Store:                    store,
					Telemetry:                tracker,
					RecoveryEpochRetryBudget: intPtr(-1),
				}
			},
			wantError: "invalid recovery epoch retry budget -1: must be >= 0",
		},
		{
			name: "unsupported mode",
			build: func(store *state.StateStore, tracker telemetry.Reporter, sentinel phase.Phase) (*pipeline.Runner, context.Context, pipeline.RunRequest) {
				r := pipeline.NewRunner(pipeline.PhaseRegistry{phase.IDPreflight: sentinel})
				return r, context.Background(), pipeline.RunRequest{
					Mode:      config.Mode("unknown-mode"),
					Config:    makeTestConfig(1),
					Store:     store,
					Telemetry: tracker,
				}
			},
			wantError: `unsupported pipeline mode "unknown-mode"`,
		},
		{
			name: "missing required phase",
			build: func(store *state.StateStore, tracker telemetry.Reporter, sentinel phase.Phase) (*pipeline.Runner, context.Context, pipeline.RunRequest) {
				r := pipeline.NewRunner(pipeline.PhaseRegistry{phase.IDPreflight: sentinel})
				return r, context.Background(), pipeline.RunRequest{
					Mode:      config.ModeBackfillOnly,
					Config:    makeTestConfig(1),
					Store:     store,
					Telemetry: tracker,
				}
			},
			wantError: `missing required phase(s) for preset "backfill-only": backfill`,
		},
		{
			name: "missing retry-dlq when auto-retry active on writable run",
			build: func(store *state.StateStore, tracker telemetry.Reporter, sentinel phase.Phase) (*pipeline.Runner, context.Context, pipeline.RunRequest) {
				r := pipeline.NewRunner(pipeline.PhaseRegistry{
					phase.IDPreflight:    sentinel,
					phase.IDCaptureToken: &stubPhase{name: "capture-token"},
					phase.IDBackfill:     &stubPhase{name: "backfill"},
					phase.IDStreamingCDC: &stubPhase{name: "streaming-cdc"},
				})
				return r, context.Background(), pipeline.RunRequest{
					Mode:                 config.ModeBackfillAndCDC,
					Config:               makeTestConfig(1),
					Store:                store,
					Telemetry:            tracker,
					AutoRetryBackfillDLQ: true,
				}
			},
			wantError: `missing required phase(s) for preset "backfill-and-cdc": retry-dlq`,
		},
		{
			name: "nil registry entry",
			build: func(store *state.StateStore, tracker telemetry.Reporter, sentinel phase.Phase) (*pipeline.Runner, context.Context, pipeline.RunRequest) {
				r := pipeline.NewRunner(pipeline.PhaseRegistry{
					phase.IDPreflight: sentinel,
					phase.IDBackfill:  nil,
				})
				return r, context.Background(), pipeline.RunRequest{
					Mode:      config.ModeBackfillOnly,
					Config:    makeTestConfig(1),
					Store:     store,
					Telemetry: tracker,
				}
			},
			wantError: `missing required phase(s) for preset "backfill-only": backfill`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			store, stateDir := openTestStore(t, tc.readOnly)
			tracker := telemetry.NewRunTracker(1)
			var calls atomic.Int32
			sentinel := &funcPhase{
				name: "sentinel",
				run: func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
					calls.Add(1)
					return phase.PhaseResult{Status: phase.Completed}, nil
				},
			}

			runner, ctx, req := tc.build(store, tracker, sentinel)
			res, err := runner.Run(ctx, req)
			if err == nil {
				t.Fatalf("Run() error = nil, want substring %q", tc.wantError)
			}
			if !strings.Contains(err.Error(), tc.wantError) {
				t.Fatalf("Run() error = %q, want substring %q", err.Error(), tc.wantError)
			}
			if diff := cmp.Diff(pipeline.RunResult{}, res); diff != "" {
				t.Fatalf("Run() result mismatch (-want +got):\n%s", diff)
			}
			if got := tracker.Phase(); got != telemetry.PhaseStarting {
				t.Fatalf("tracker.Phase() = %q, want %q", got, telemetry.PhaseStarting)
			}
			assertPathAbsent(t, stateDir)
			if got := calls.Load(); got != 0 {
				t.Fatalf("sentinel phase invocations = %d, want 0", got)
			}
		})
	}
}

func TestRunner_Run_DefensiveCopiesNormalizationAndLazyState(t *testing.T) {
	t.Parallel()

	t.Run("isolates registry, config pairs, CDC timestamp, retry options, and keeps preflight lazy", func(t *testing.T) {
		t.Parallel()

		store, stateDir := openTestStore(t, false)
		cfg := makeTestConfig(2)
		cdcTS := &primitive.Timestamp{T: 100, I: 7}
		pair0MutatedRetry := make(chan struct{})

		var (
			mu          sync.Mutex
			dlqAttempts = map[int]int{}
			seenDBs     = make([]string, 2)
			seenTS      = make([]primitive.Timestamp, 2)
			seenWorkDir = make([]string, 2)
			seenRetry   = make([]phase.RetryOptions, 2)
		)

		dlq := &syncDLQInspector{
			fn: func(_ context.Context, pairIndex int, _ string) (int64, error) {
				mu.Lock()
				defer mu.Unlock()
				dlqAttempts[pairIndex]++
				if dlqAttempts[pairIndex] == 1 {
					return 1, nil
				}
				return 0, nil
			},
		}

		reg := pipeline.PhaseRegistry{
			phase.IDPreflight: &funcPhase{
				name: "preflight",
				run: func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
					assertPathAbsent(t, filepath.Join(stateDir, state.ManifestFileName))
					assertPathAbsent(t, filepath.Join(stateDir, "pairs"))
					cfg.DatabasePairs[0].Source.Database = "mutated_src_0"
					cfg.DatabasePairs[1].Source.Database = "mutated_src_1"
					cdcTS.T = 999
					cdcTS.I = 99
					return phase.PhaseResult{Status: phase.Completed}, nil
				},
			},
			phase.IDCaptureToken: &stubPhase{name: "capture-token"},
			phase.IDBackfill: &funcPhase{
				name: "backfill",
				run: func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
					mu.Lock()
					seenDBs[env.PairIndex] = env.Pair.Source.Database
					if env.CDCStartTimestamp != nil {
						seenTS[env.PairIndex] = *env.CDCStartTimestamp
					}
					seenWorkDir[env.PairIndex] = env.WorkDir
					mu.Unlock()
					return phase.PhaseResult{Status: phase.Completed}, nil
				},
			},
			phase.IDRetryDLQ: &funcPhase{
				name: "retry-dlq",
				run: func(runCtx context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
					if env.PairIndex == 1 {
						select {
						case <-pair0MutatedRetry:
						case <-runCtx.Done():
							return phase.PhaseResult{}, runCtx.Err()
						}
					}
					mu.Lock()
					seenRetry[env.PairIndex] = *env.Retry
					mu.Unlock()
					if env.PairIndex == 0 {
						env.Retry.TargetPhase = "mutated-phase"
						env.Retry.ErrorCategory = "mutated-category"
						close(pair0MutatedRetry)
					}
					return phase.PhaseResult{Status: phase.Completed}, nil
				},
			},
			phase.IDStreamingCDC: &stubPhase{name: "streaming-cdc"},
		}

		runner := pipeline.NewRunner(reg)
		reg[phase.IDBackfill] = &funcPhase{
			name: "mutated-backfill",
			run: func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
				return phase.PhaseResult{}, errors.New("mutated registry entry must not execute")
			},
		}

		res, err := runner.Run(context.Background(), pipeline.RunRequest{
			Mode:                 config.ModeBackfillAndCDC,
			Config:               cfg,
			Store:                store,
			DLQ:                  dlq,
			WorkDir:              "/synthetic/workdir",
			AutoRetryBackfillDLQ: true,
			CDCStartTimestamp:    cdcTS,
		})
		if err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if res.Status != phase.Completed || res.FinalPhase != telemetry.PhaseDone {
			t.Fatalf("Run() = (%q, %q), want (%q, %q)", res.Status, res.FinalPhase, phase.Completed, telemetry.PhaseDone)
		}
		if diff := cmp.Diff([]string{"src_db_0", "src_db_1"}, seenDBs); diff != "" {
			t.Fatalf("pair source databases mismatch (-want +got):\n%s", diff)
		}
		wantTS := []primitive.Timestamp{{T: 100, I: 7}, {T: 100, I: 7}}
		if diff := cmp.Diff(wantTS, seenTS); diff != "" {
			t.Fatalf("CDCStartTimestamp mismatch (-want +got):\n%s", diff)
		}
		if diff := cmp.Diff([]string{"/synthetic/workdir", "/synthetic/workdir"}, seenWorkDir); diff != "" {
			t.Fatalf("WorkDir mismatch (-want +got):\n%s", diff)
		}
		wantRetry := []phase.RetryOptions{
			{TargetPhase: state.DLQPhaseBackfill, ErrorCategory: phase.DLQErrorCategoryTransient},
			{TargetPhase: state.DLQPhaseBackfill, ErrorCategory: phase.DLQErrorCategoryTransient},
		}
		if diff := cmp.Diff(wantRetry, seenRetry); diff != "" {
			t.Fatalf("RetryOptions mismatch (-want +got):\n%s", diff)
		}
	})

	timeoutCases := []struct {
		name  string
		input time.Duration
		want  time.Duration
	}{
		{name: "zero defaults to 15s", input: 0, want: 15 * time.Second},
		{name: "negative defaults to 15s", input: -5 * time.Second, want: 15 * time.Second},
		{name: "positive preserved", input: 42 * time.Second, want: 42 * time.Second},
	}
	for _, tc := range timeoutCases {
		t.Run("shutdown timeout/"+tc.name, func(t *testing.T) {
			t.Parallel()

			store, _ := openTestStore(t, false)
			var got time.Duration
			runner := pipeline.NewRunner(pipeline.PhaseRegistry{
				phase.IDPreflight: &stubPhase{name: "preflight"},
				phase.IDBackfill: &funcPhase{
					name: "backfill",
					run: func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
						got = env.ShutdownTimeout
						return phase.PhaseResult{Status: phase.Completed}, nil
					},
				},
			})

			if _, err := runner.Run(context.Background(), pipeline.RunRequest{
				Mode:            config.ModeBackfillOnly,
				Config:          makeTestConfig(1),
				Store:           store,
				ShutdownTimeout: tc.input,
			}); err != nil {
				t.Fatalf("Run() error = %v, want nil", err)
			}
			if got != tc.want {
				t.Fatalf("env.ShutdownTimeout = %v, want %v", got, tc.want)
			}
		})
	}

	var typedNilTracker *telemetry.RunTracker
	collaboratorCases := []struct {
		name     string
		reporter telemetry.Reporter
		log      *logger.Logger
	}{
		{name: "nil telemetry and nil log", reporter: nil, log: nil},
		{name: "zero value logger wrapper", reporter: telemetry.NewRunTracker(1), log: &logger.Logger{}},
		{name: "typed nil run tracker", reporter: typedNilTracker, log: nil},
	}
	for _, tc := range collaboratorCases {
		t.Run("optional collaborators/"+tc.name, func(t *testing.T) {
			t.Parallel()

			store, _ := openTestStore(t, false)
			var hasTelemetry, hasLogger bool
			runner := pipeline.NewRunner(pipeline.PhaseRegistry{
				phase.IDPreflight: &stubPhase{name: "preflight"},
				phase.IDBackfill: &funcPhase{
					name: "backfill",
					run: func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
						hasTelemetry = env.Telemetry != nil
						hasLogger = env.Log != nil && env.Log.Logger != nil
						env.Telemetry.SetPairPhase(env.PairIndex, telemetry.PhaseBackfill)
						env.Log.Info("discarded test message")
						return phase.PhaseResult{Status: phase.Completed}, nil
					},
				},
			})

			res, err := runner.Run(context.Background(), pipeline.RunRequest{
				Mode:      config.ModeBackfillOnly,
				Config:    makeTestConfig(1),
				Store:     store,
				Telemetry: tc.reporter,
				Log:       tc.log,
			})
			if err != nil {
				t.Fatalf("Run() error = %v, want nil", err)
			}
			if res.Status != phase.Completed || res.FinalPhase != telemetry.PhaseDone {
				t.Fatalf("Run() = (%q, %q), want (%q, %q)", res.Status, res.FinalPhase, phase.Completed, telemetry.PhaseDone)
			}
			if !hasTelemetry || !hasLogger {
				t.Fatalf("env collaborators = (telemetry=%v, logger=%v), want (true, true)", hasTelemetry, hasLogger)
			}
		})
	}
}

func TestRunner_Run_PreflightOutcomes(t *testing.T) {
	t.Parallel()

	errBoom := errors.New("preflight boom")

	cases := []struct {
		name          string
		result        phase.PhaseResult
		runErr        error
		wantStatus    phase.Status
		wantFinal     telemetry.Phase
		wantErr       bool
		wantErrTarget error
		wantPairCalls int32
		wantDraining  bool
	}{
		{
			name:          "error fails run without launching pairs",
			runErr:        errBoom,
			wantFinal:     telemetry.PhaseFailed,
			wantErr:       true,
			wantErrTarget: errBoom,
			wantPairCalls: 0,
		},
		{
			name:          "skipped proceeds to pair execution",
			result:        phase.PhaseResult{Status: phase.Skipped, Reason: "not needed"},
			wantStatus:    phase.Completed,
			wantFinal:     telemetry.PhaseDone,
			wantPairCalls: 1,
		},
		{
			name:          "interrupted marks draining and exits cleanly",
			result:        phase.PhaseResult{Status: phase.Interrupted},
			wantStatus:    phase.Interrupted,
			wantFinal:     telemetry.PhaseInterrupted,
			wantPairCalls: 0,
			wantDraining:  true,
		},
		{
			name:          "reset recovery epoch signal returns ErrEpochResetNotAllowed",
			result:        phase.PhaseResult{Signal: phase.SignalResetRecoveryEpoch},
			wantFinal:     telemetry.PhaseFailed,
			wantErr:       true,
			wantErrTarget: pipeline.ErrEpochResetNotAllowed,
			wantPairCalls: 0,
		},
		{
			name:          "unknown signal fails run",
			result:        phase.PhaseResult{Status: phase.Completed, Signal: phase.Signal("unknown_signal")},
			wantFinal:     telemetry.PhaseFailed,
			wantErr:       true,
			wantPairCalls: 0,
		},
		{
			name:          "unknown status fails run",
			result:        phase.PhaseResult{Status: phase.Status("bogus")},
			wantFinal:     telemetry.PhaseFailed,
			wantErr:       true,
			wantPairCalls: 0,
		},
		{
			name:          "empty status fails run",
			result:        phase.PhaseResult{},
			wantFinal:     telemetry.PhaseFailed,
			wantErr:       true,
			wantPairCalls: 0,
		},
		{
			name:          "negative failed count fails run",
			result:        phase.PhaseResult{Status: phase.Completed, FailedCount: -1},
			wantFinal:     telemetry.PhaseFailed,
			wantErr:       true,
			wantPairCalls: 0,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			store, _ := openTestStore(t, false)
			reporter := newRecordingReporter(1)
			var pairCalls atomic.Int32
			runner := pipeline.NewRunner(pipeline.PhaseRegistry{
				phase.IDPreflight: &funcPhase{
					name: "preflight",
					run: func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
						return tc.result, tc.runErr
					},
				},
				phase.IDBackfill: &funcPhase{
					name: "backfill",
					run: func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
						pairCalls.Add(1)
						return phase.PhaseResult{Status: phase.Completed}, nil
					},
				},
			})

			res, err := runner.Run(context.Background(), pipeline.RunRequest{
				Mode:      config.ModeBackfillOnly,
				Config:    makeTestConfig(1),
				Store:     store,
				Telemetry: reporter,
			})
			if (err != nil) != tc.wantErr {
				t.Fatalf("Run() error = %v, wantErr = %v", err, tc.wantErr)
			}
			if tc.wantErrTarget != nil && !errors.Is(err, tc.wantErrTarget) {
				t.Fatalf("Run() error = %v, want errors.Is(%v)", err, tc.wantErrTarget)
			}
			if res.Status != tc.wantStatus {
				t.Fatalf("res.Status = %q, want %q", res.Status, tc.wantStatus)
			}
			if res.FinalPhase != tc.wantFinal {
				t.Fatalf("res.FinalPhase = %q, want %q", res.FinalPhase, tc.wantFinal)
			}
			if tc.wantPairCalls == 0 && res.Pairs != nil {
				t.Fatalf("res.Pairs = %+v, want nil", res.Pairs)
			}
			if got := pairCalls.Load(); got != tc.wantPairCalls {
				t.Fatalf("pair phase calls = %d, want %d", got, tc.wantPairCalls)
			}
			drainCalls, afterFinalize := reporter.drainStats()
			if afterFinalize != 0 {
				t.Fatalf("markDrainingAfterFinalize = %d, want 0", afterFinalize)
			}
			if tc.wantDraining && drainCalls == 0 {
				t.Fatal("MarkDraining calls = 0, want >= 1")
			}
			if !tc.wantDraining && drainCalls != 0 {
				t.Fatalf("MarkDraining calls = %d, want 0", drainCalls)
			}
		})
	}
}

func TestRunner_Run_ExecutesPairsConcurrentlyAcrossAllModes(t *testing.T) {
	t.Parallel()

	cases := []struct {
		mode        config.Mode
		barrierStep phase.ID
	}{
		{mode: config.ModeCaptureResumeToken, barrierStep: phase.IDCaptureToken},
		{mode: config.ModeBackfillOnly, barrierStep: phase.IDBackfill},
		{mode: config.ModeRetryDLQ, barrierStep: phase.IDRetryDLQ},
		{mode: config.ModeCDCOnly, barrierStep: phase.IDStreamingCDC},
		{mode: config.ModeBackfillAndCDC, barrierStep: phase.IDBackfill},
	}

	for _, tc := range cases {
		t.Run(string(tc.mode), func(t *testing.T) {
			t.Parallel()

			const pairCount = 3
			store, _ := openTestStore(t, false)
			tracker := telemetry.NewRunTracker(pairCount)
			barrier := newPairBarrier(pairCount)

			reg := pipeline.PhaseRegistry{
				phase.IDPreflight:    &stubPhase{name: "preflight"},
				phase.IDCaptureToken: &stubPhase{name: "capture-token"},
				phase.IDBackfill:     &stubPhase{name: "backfill"},
				phase.IDRetryDLQ:     &stubPhase{name: "retry-dlq"},
				phase.IDStreamingCDC: &stubPhase{name: "streaming-cdc"},
			}
			reg[tc.barrierStep] = &funcPhase{
				name: string(tc.barrierStep),
				run: func(ctx context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
					if err := barrier.wait(ctx); err != nil {
						return phase.PhaseResult{}, err
					}
					return phase.PhaseResult{Status: phase.Completed}, nil
				},
			}

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			res, err := pipeline.NewRunner(reg).Run(ctx, pipeline.RunRequest{
				Mode:      tc.mode,
				Config:    makeTestConfig(pairCount),
				Store:     store,
				DLQ:       &syncDLQInspector{},
				Telemetry: tracker,
			})
			if err != nil {
				t.Fatalf("Run(%q) error = %v, want nil", tc.mode, err)
			}
			wantPairs := []pipeline.PairResult{
				{PairIndex: 0, Epoch: 1, Status: phase.Completed},
				{PairIndex: 1, Epoch: 1, Status: phase.Completed},
				{PairIndex: 2, Epoch: 1, Status: phase.Completed},
			}
			if diff := cmp.Diff(wantPairs, res.Pairs); diff != "" {
				t.Fatalf("Run(%q).Pairs mismatch (-want +got):\n%s", tc.mode, diff)
			}
		})
	}
}

func TestRunner_Run_ResumeTokenSkipBehavior(t *testing.T) {
	t.Parallel()

	t.Run("backfill-and-cdc skips capture-token when valid token exists", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		seedValidResumeToken(t, store, 0, "synthetic-token-1")
		var captureCalls atomic.Int32

		runner := pipeline.NewRunner(pipeline.PhaseRegistry{
			phase.IDPreflight: &stubPhase{name: "preflight"},
			phase.IDCaptureToken: &funcPhase{
				name: "capture-token",
				run: func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
					captureCalls.Add(1)
					return phase.PhaseResult{Status: phase.Completed}, nil
				},
			},
			phase.IDBackfill:     &stubPhase{name: "backfill"},
			phase.IDStreamingCDC: &stubPhase{name: "streaming-cdc"},
		})

		if _, err := runner.Run(context.Background(), pipeline.RunRequest{
			Mode:   config.ModeBackfillAndCDC,
			Config: makeTestConfig(1),
			Store:  store,
			DLQ:    &syncDLQInspector{},
		}); err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if got := captureCalls.Load(); got != 0 {
			t.Fatalf("capture-token calls = %d, want 0", got)
		}
		pm, ok := store.PairManifest(0)
		if !ok {
			t.Fatal("PairManifest(0) missing")
		}
		if got := pm.Steps["capture-token"].State; got != state.StepSkipped {
			t.Fatalf("capture-token state = %q, want %q", got, state.StepSkipped)
		}
	})

	t.Run("capture-resume-token executes even when valid token exists", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		seedValidResumeToken(t, store, 0, "synthetic-token-1")
		var captureCalls atomic.Int32

		runner := pipeline.NewRunner(pipeline.PhaseRegistry{
			phase.IDPreflight: &stubPhase{name: "preflight"},
			phase.IDCaptureToken: &funcPhase{
				name: "capture-token",
				run: func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
					captureCalls.Add(1)
					return phase.PhaseResult{Status: phase.Completed}, nil
				},
			},
		})

		if _, err := runner.Run(context.Background(), pipeline.RunRequest{
			Mode:   config.ModeCaptureResumeToken,
			Config: makeTestConfig(1),
			Store:  store,
		}); err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if got := captureCalls.Load(); got != 1 {
			t.Fatalf("capture-token calls = %d, want 1", got)
		}
		pm, ok := store.PairManifest(0)
		if !ok {
			t.Fatal("PairManifest(0) missing")
		}
		if got := pm.Steps["capture-token"].State; got != state.StepCompleted {
			t.Fatalf("capture-token state = %q, want %q", got, state.StepCompleted)
		}
	})

	t.Run("corrupt active checkpoint fails closed", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		seedValidResumeToken(t, store, 0, "synthetic-token-1")
		cpPath, err := store.CheckpointPath(0, 1, 1)
		if err != nil {
			t.Fatalf("CheckpointPath(0, 1, 1) error = %v", err)
		}
		if err := os.WriteFile(cpPath, []byte("{corrupt"), 0o600); err != nil {
			t.Fatalf("WriteFile(%q) error = %v", cpPath, err)
		}
		var captureCalls atomic.Int32

		runner := pipeline.NewRunner(pipeline.PhaseRegistry{
			phase.IDPreflight: &stubPhase{name: "preflight"},
			phase.IDCaptureToken: &funcPhase{
				name: "capture-token",
				run: func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
					captureCalls.Add(1)
					return phase.PhaseResult{Status: phase.Completed}, nil
				},
			},
			phase.IDBackfill:     &stubPhase{name: "backfill"},
			phase.IDStreamingCDC: &stubPhase{name: "streaming-cdc"},
		})

		res, err := runner.Run(context.Background(), pipeline.RunRequest{
			Mode:   config.ModeBackfillAndCDC,
			Config: makeTestConfig(1),
			Store:  store,
			DLQ:    &syncDLQInspector{},
		})
		if err == nil {
			t.Fatal("Run() error = nil, want corrupt checkpoint error")
		}
		if res.FinalPhase != telemetry.PhaseFailed {
			t.Fatalf("res.FinalPhase = %q, want %q", res.FinalPhase, telemetry.PhaseFailed)
		}
		if got := captureCalls.Load(); got != 0 {
			t.Fatalf("capture-token calls = %d, want 0", got)
		}
	})
}

func TestRunner_Run_PersistsCompletedWithFailuresAndSkipped(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name        string
		phaseResult phase.PhaseResult
		wantState   state.StepState
		wantFailed  int64
		wantReason  string
	}{
		{
			name:        "completed with failures",
			phaseResult: phase.PhaseResult{Status: phase.Completed, FailedCount: 3, Reason: "3 invalid documents"},
			wantState:   state.StepCompletedWithFailures,
			wantFailed:  3,
			wantReason:  "3 invalid documents",
		},
		{
			name:        "skipped with reason",
			phaseResult: phase.PhaseResult{Status: phase.Skipped, Reason: "no matching collections"},
			wantState:   state.StepSkipped,
			wantFailed:  0,
			wantReason:  "no matching collections",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			store, _ := openTestStore(t, false)
			runner := pipeline.NewRunner(pipeline.PhaseRegistry{
				phase.IDPreflight: &stubPhase{name: "preflight"},
				phase.IDBackfill: &funcPhase{
					name: "backfill",
					run: func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
						return tc.phaseResult, nil
					},
				},
			})

			res, err := runner.Run(context.Background(), pipeline.RunRequest{
				Mode:   config.ModeBackfillOnly,
				Config: makeTestConfig(1),
				Store:  store,
			})
			if err != nil {
				t.Fatalf("Run() error = %v, want nil", err)
			}
			if res.Pairs[0].Status != phase.Completed {
				t.Fatalf("res.Pairs[0].Status = %q, want %q", res.Pairs[0].Status, phase.Completed)
			}
			pm, ok := store.PairManifest(0)
			if !ok {
				t.Fatal("PairManifest(0) missing")
			}
			rec, ok := pm.Steps["backfill"]
			if !ok {
				t.Fatal("manifest step \"backfill\" missing")
			}
			if rec.State != tc.wantState || rec.FailedCount != tc.wantFailed || rec.Reason != tc.wantReason {
				t.Fatalf("step record = %+v, want state=%q failedCount=%d reason=%q", rec, tc.wantState, tc.wantFailed, tc.wantReason)
			}
			if rec.UpdatedAt.IsZero() || rec.CompletedAt.IsZero() {
				t.Fatalf("step timestamps = (updated=%v, completed=%v), want both non-zero", rec.UpdatedAt, rec.CompletedAt)
			}
		})
	}
}

func TestRunner_Run_SkipOnManifestCompletedResumeGuard(t *testing.T) {
	t.Parallel()

	terminalRecords := []struct {
		name string
		rec  state.StepRecord
	}{
		{
			name: "completed",
			rec:  state.StepRecord{State: state.StepCompleted, Reason: "done"},
		},
		{
			name: "completed_with_failures",
			rec:  state.StepRecord{State: state.StepCompletedWithFailures, FailedCount: 3, Reason: "partial failures"},
		},
		{
			name: "skipped",
			rec:  state.StepRecord{State: state.StepSkipped, Reason: "prior skip"},
		},
	}

	for _, tc := range terminalRecords {
		t.Run(tc.name+"/with valid token preserves StepRecord verbatim", func(t *testing.T) {
			t.Parallel()

			store, _ := openTestStore(t, false)
			seedValidResumeToken(t, store, 0, "synthetic-token-1")
			if err := store.RecordStep(0, "backfill", tc.rec); err != nil {
				t.Fatalf("RecordStep(backfill) error = %v", err)
			}
			beforePM, ok := store.PairManifest(0)
			if !ok {
				t.Fatal("PairManifest(0) missing before run")
			}
			wantRec := beforePM.Steps["backfill"]

			var captureCalls, backfillCalls atomic.Int32
			runner := pipeline.NewRunner(pipeline.PhaseRegistry{
				phase.IDPreflight: &stubPhase{name: "preflight"},
				phase.IDCaptureToken: &funcPhase{
					name: "capture-token",
					run: func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
						captureCalls.Add(1)
						if err := commitValidResumeToken(store, 0, "unexpected-fresh-token"); err != nil {
							return phase.PhaseResult{}, err
						}
						return phase.PhaseResult{Status: phase.Completed}, nil
					},
				},
				phase.IDBackfill: &funcPhase{
					name: "backfill",
					run: func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
						backfillCalls.Add(1)
						return phase.PhaseResult{Status: phase.Completed}, nil
					},
				},
				phase.IDStreamingCDC: &stubPhase{name: "streaming-cdc"},
			})

			res, err := runner.Run(context.Background(), pipeline.RunRequest{
				Mode:   config.ModeBackfillAndCDC,
				Config: makeTestConfig(1),
				Store:  store,
				DLQ:    &syncDLQInspector{},
			})
			if err != nil {
				t.Fatalf("Run() error = %v, want nil", err)
			}
			if res.Status != phase.Completed {
				t.Fatalf("res.Status = %q, want %q", res.Status, phase.Completed)
			}
			if captureCalls.Load() != 0 || backfillCalls.Load() != 0 {
				t.Fatalf("calls = (capture=%d, backfill=%d), want (0, 0)", captureCalls.Load(), backfillCalls.Load())
			}
			afterPM, ok := store.PairManifest(0)
			if !ok {
				t.Fatal("PairManifest(0) missing after run")
			}
			gotRec := afterPM.Steps["backfill"]
			if gotRec.State != wantRec.State ||
				gotRec.FailedCount != wantRec.FailedCount ||
				gotRec.Reason != wantRec.Reason ||
				!gotRec.UpdatedAt.Equal(wantRec.UpdatedAt) ||
				!gotRec.CompletedAt.Equal(wantRec.CompletedAt) {
				t.Fatalf("backfill StepRecord mutated on resume:\ngot:  %+v\nwant: %+v", gotRec, wantRec)
			}
		})

		t.Run(tc.name+"/without token fails before capture-token runs", func(t *testing.T) {
			t.Parallel()

			store, _ := openTestStore(t, false)
			if err := store.RecordStep(0, "backfill", tc.rec); err != nil {
				t.Fatalf("RecordStep(backfill) error = %v", err)
			}

			var captureCalls, backfillCalls atomic.Int32
			runner := pipeline.NewRunner(pipeline.PhaseRegistry{
				phase.IDPreflight: &stubPhase{name: "preflight"},
				phase.IDCaptureToken: &funcPhase{
					name: "capture-token",
					run: func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
						captureCalls.Add(1)
						if err := commitValidResumeToken(store, 0, "post-backfill-token"); err != nil {
							return phase.PhaseResult{}, err
						}
						return phase.PhaseResult{Status: phase.Completed}, nil
					},
				},
				phase.IDBackfill: &funcPhase{
					name: "backfill",
					run: func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
						backfillCalls.Add(1)
						return phase.PhaseResult{Status: phase.Completed}, nil
					},
				},
				phase.IDStreamingCDC: &stubPhase{name: "streaming-cdc"},
			})

			res, err := runner.Run(context.Background(), pipeline.RunRequest{
				Mode:   config.ModeBackfillAndCDC,
				Config: makeTestConfig(1),
				Store:  store,
				DLQ:    &syncDLQInspector{},
			})
			if !errors.Is(err, pipeline.ErrInvalidResumeState) {
				t.Fatalf("Run() error = %v, want errors.Is(ErrInvalidResumeState)", err)
			}
			if res.FinalPhase != telemetry.PhaseFailed {
				t.Fatalf("res.FinalPhase = %q, want %q", res.FinalPhase, telemetry.PhaseFailed)
			}
			if captureCalls.Load() != 0 || backfillCalls.Load() != 0 {
				t.Fatalf("calls = (capture=%d, backfill=%d), want (0, 0)", captureCalls.Load(), backfillCalls.Load())
			}
		})
	}

	t.Run("completed with corrupt checkpoint fails before capture-token without ErrInvalidResumeState", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		seedValidResumeToken(t, store, 0, "synthetic-token-1")
		if err := store.RecordStep(0, "backfill", state.StepRecord{State: state.StepCompleted}); err != nil {
			t.Fatalf("RecordStep(backfill) error = %v", err)
		}
		cpPath, err := store.CheckpointPath(0, 1, 1)
		if err != nil {
			t.Fatalf("CheckpointPath(0, 1, 1) error = %v", err)
		}
		if err := os.WriteFile(cpPath, []byte("{corrupt"), 0o600); err != nil {
			t.Fatalf("WriteFile(%q) error = %v", cpPath, err)
		}

		var captureCalls, backfillCalls atomic.Int32
		runner := pipeline.NewRunner(pipeline.PhaseRegistry{
			phase.IDPreflight: &stubPhase{name: "preflight"},
			phase.IDCaptureToken: &funcPhase{
				name: "capture-token",
				run: func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
					captureCalls.Add(1)
					return phase.PhaseResult{Status: phase.Completed}, nil
				},
			},
			phase.IDBackfill: &funcPhase{
				name: "backfill",
				run: func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
					backfillCalls.Add(1)
					return phase.PhaseResult{Status: phase.Completed}, nil
				},
			},
			phase.IDStreamingCDC: &stubPhase{name: "streaming-cdc"},
		})

		res, err := runner.Run(context.Background(), pipeline.RunRequest{
			Mode:   config.ModeBackfillAndCDC,
			Config: makeTestConfig(1),
			Store:  store,
			DLQ:    &syncDLQInspector{},
		})
		if err == nil {
			t.Fatal("Run() error = nil, want corrupt checkpoint error")
		}
		if errors.Is(err, pipeline.ErrInvalidResumeState) {
			t.Fatalf("Run() error = %v, must not wrap ErrInvalidResumeState", err)
		}
		if res.FinalPhase != telemetry.PhaseFailed {
			t.Fatalf("res.FinalPhase = %q, want %q", res.FinalPhase, telemetry.PhaseFailed)
		}
		if captureCalls.Load() != 0 || backfillCalls.Load() != 0 {
			t.Fatalf("calls = (capture=%d, backfill=%d), want (0, 0)", captureCalls.Load(), backfillCalls.Load())
		}
	})

	t.Run("in_progress backfill re-runs on resume", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		if err := store.RecordStep(0, "backfill", state.StepRecord{State: state.StepInProgress}); err != nil {
			t.Fatalf("RecordStep(backfill) error = %v", err)
		}
		var backfillCalls atomic.Int32
		runner := pipeline.NewRunner(pipeline.PhaseRegistry{
			phase.IDPreflight:    &stubPhase{name: "preflight"},
			phase.IDCaptureToken: &stubPhase{name: "capture-token"},
			phase.IDBackfill: &funcPhase{
				name: "backfill",
				run: func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
					backfillCalls.Add(1)
					return phase.PhaseResult{Status: phase.Completed}, nil
				},
			},
			phase.IDStreamingCDC: &stubPhase{name: "streaming-cdc"},
		})

		if _, err := runner.Run(context.Background(), pipeline.RunRequest{
			Mode:   config.ModeBackfillAndCDC,
			Config: makeTestConfig(1),
			Store:  store,
			DLQ:    &syncDLQInspector{},
		}); err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if got := backfillCalls.Load(); got != 1 {
			t.Fatalf("backfill calls = %d, want 1", got)
		}
		pm, ok := store.PairManifest(0)
		if !ok {
			t.Fatal("PairManifest(0) missing")
		}
		if got := pm.Steps["backfill"].State; got != state.StepCompleted {
			t.Fatalf("backfill state = %q, want %q", got, state.StepCompleted)
		}
	})
}

func TestRunner_Run_AutoRetryBackfillDLQ(t *testing.T) {
	t.Parallel()

	errInspector := errors.New("dlq unavailable")

	t.Run("disabled records StepSkipped without retry phase", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		dlq := &syncDLQInspector{}
		runner := pipeline.NewRunner(pipeline.PhaseRegistry{
			phase.IDPreflight:    &stubPhase{name: "preflight"},
			phase.IDCaptureToken: &stubPhase{name: "capture-token"},
			phase.IDBackfill:     &stubPhase{name: "backfill"},
			phase.IDStreamingCDC: &stubPhase{name: "streaming-cdc"},
		})

		if _, err := runner.Run(context.Background(), pipeline.RunRequest{
			Mode:                 config.ModeBackfillAndCDC,
			Config:               makeTestConfig(1),
			Store:                store,
			DLQ:                  dlq,
			AutoRetryBackfillDLQ: false,
		}); err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if got := len(dlq.recordedCalls()); got != 1 {
			t.Fatalf("DLQ CountUnresolved calls = %d, want 1 (backfill-gate only)", got)
		}
		pm, ok := store.PairManifest(0)
		if !ok {
			t.Fatal("PairManifest(0) missing")
		}
		rec := pm.Steps["auto-retry-dlq"]
		if rec.State != state.StepSkipped || rec.Reason != "auto-retry backfill DLQ disabled" {
			t.Fatalf("auto-retry-dlq record = %+v, want skipped/disabled", rec)
		}
	})

	t.Run("enabled during dry-run skips without DLQ inspector or retry phase", func(t *testing.T) {
		t.Parallel()

		store, stateDir := openTestStore(t, true)
		runner := pipeline.NewRunner(pipeline.PhaseRegistry{
			phase.IDPreflight:    &stubPhase{name: "preflight"},
			phase.IDCaptureToken: &stubPhase{name: "capture-token"},
			phase.IDBackfill:     &stubPhase{name: "backfill"},
			phase.IDStreamingCDC: &stubPhase{name: "streaming-cdc"},
		})

		res, err := runner.Run(context.Background(), pipeline.RunRequest{
			Mode:                 config.ModeBackfillAndCDC,
			Config:               makeTestConfig(1),
			Store:                store,
			DLQ:                  nil,
			DryRun:               true,
			AutoRetryBackfillDLQ: true,
		})
		if err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if res.Status != phase.Completed {
			t.Fatalf("res.Status = %q, want %q", res.Status, phase.Completed)
		}
		assertPathAbsent(t, stateDir)
	})

	t.Run("enabled with zero unresolved records records StepSkipped", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		var retryCalls atomic.Int32
		runner := pipeline.NewRunner(pipeline.PhaseRegistry{
			phase.IDPreflight:    &stubPhase{name: "preflight"},
			phase.IDCaptureToken: &stubPhase{name: "capture-token"},
			phase.IDBackfill:     &stubPhase{name: "backfill"},
			phase.IDRetryDLQ: &funcPhase{
				name: "retry-dlq",
				run: func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
					retryCalls.Add(1)
					return phase.PhaseResult{Status: phase.Completed}, nil
				},
			},
			phase.IDStreamingCDC: &stubPhase{name: "streaming-cdc"},
		})

		if _, err := runner.Run(context.Background(), pipeline.RunRequest{
			Mode:                 config.ModeBackfillAndCDC,
			Config:               makeTestConfig(1),
			Store:                store,
			DLQ:                  &syncDLQInspector{},
			AutoRetryBackfillDLQ: true,
		}); err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if got := retryCalls.Load(); got != 0 {
			t.Fatalf("retry-dlq calls = %d, want 0", got)
		}
		pm, ok := store.PairManifest(0)
		if !ok {
			t.Fatal("PairManifest(0) missing")
		}
		rec := pm.Steps["auto-retry-dlq"]
		if rec.State != state.StepSkipped || rec.Reason != "no unresolved backfill DLQ records" {
			t.Fatalf("auto-retry-dlq record = %+v, want skipped/no unresolved", rec)
		}
	})

	t.Run("enabled with unresolved records executes retry-dlq with backfill transient filter", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		var (
			remaining  atomic.Int64
			retryCalls atomic.Int32
			gotRetry   *phase.RetryOptions
		)
		remaining.Store(2)
		dlq := &syncDLQInspector{
			fn: func(_ context.Context, _ int, _ string) (int64, error) {
				return remaining.Load(), nil
			},
		}
		runner := pipeline.NewRunner(pipeline.PhaseRegistry{
			phase.IDPreflight:    &stubPhase{name: "preflight"},
			phase.IDCaptureToken: &stubPhase{name: "capture-token"},
			phase.IDBackfill:     &stubPhase{name: "backfill"},
			phase.IDRetryDLQ: &funcPhase{
				name: "retry-dlq",
				run: func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
					retryCalls.Add(1)
					copied := *env.Retry
					gotRetry = &copied
					remaining.Store(0)
					return phase.PhaseResult{Status: phase.Completed}, nil
				},
			},
			phase.IDStreamingCDC: &stubPhase{name: "streaming-cdc"},
		})

		if _, err := runner.Run(context.Background(), pipeline.RunRequest{
			Mode:                 config.ModeBackfillAndCDC,
			Config:               makeTestConfig(1),
			Store:                store,
			DLQ:                  dlq,
			AutoRetryBackfillDLQ: true,
		}); err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if got := retryCalls.Load(); got != 1 {
			t.Fatalf("retry-dlq calls = %d, want 1", got)
		}
		wantRetry := &phase.RetryOptions{
			TargetPhase:   state.DLQPhaseBackfill,
			ErrorCategory: phase.DLQErrorCategoryTransient,
		}
		if diff := cmp.Diff(wantRetry, gotRetry); diff != "" {
			t.Fatalf("retry options mismatch (-want +got):\n%s", diff)
		}
		wantCalls := []dlqCall{
			{pairIndex: 0, dlqPhase: state.DLQPhaseBackfill},
			{pairIndex: 0, dlqPhase: state.DLQPhaseBackfill},
		}
		if diff := cmp.Diff(wantCalls, dlq.recordedCalls(), cmp.AllowUnexported(dlqCall{})); diff != "" {
			t.Fatalf("DLQ calls mismatch (-want +got):\n%s", diff)
		}
		pm, ok := store.PairManifest(0)
		if !ok {
			t.Fatal("PairManifest(0) missing")
		}
		if got := pm.Steps["auto-retry-dlq"].State; got != state.StepCompleted {
			t.Fatalf("auto-retry-dlq state = %q, want %q", got, state.StepCompleted)
		}
	})

	failureCases := []struct {
		name          string
		dlq           phase.DLQInspector
		wantErrTarget error
		wantSubstring string
	}{
		{
			name:          "nil DLQ inspector",
			dlq:           nil,
			wantSubstring: `pair 0 step "auto-retry-dlq": DLQ inspector is nil`,
		},
		{
			name: "inspector error",
			dlq: &syncDLQInspector{
				fn: func(_ context.Context, _ int, _ string) (int64, error) {
					return 0, errInspector
				},
			},
			wantErrTarget: errInspector,
			wantSubstring: `pair 0 step "auto-retry-dlq":`,
		},
		{
			name: "negative unresolved count",
			dlq: &syncDLQInspector{
				fn: func(_ context.Context, _ int, _ string) (int64, error) {
					return -1, nil
				},
			},
			wantSubstring: `invalid unresolved backfill DLQ count -1: must be >= 0`,
		},
	}

	for _, tc := range failureCases {
		t.Run("fails closed on "+tc.name, func(t *testing.T) {
			t.Parallel()

			store, _ := openTestStore(t, false)
			var retryCalls atomic.Int32
			runner := pipeline.NewRunner(pipeline.PhaseRegistry{
				phase.IDPreflight:    &stubPhase{name: "preflight"},
				phase.IDCaptureToken: &stubPhase{name: "capture-token"},
				phase.IDBackfill:     &stubPhase{name: "backfill"},
				phase.IDRetryDLQ: &funcPhase{
					name: "retry-dlq",
					run: func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
						retryCalls.Add(1)
						return phase.PhaseResult{Status: phase.Completed}, nil
					},
				},
				phase.IDStreamingCDC: &stubPhase{name: "streaming-cdc"},
			})

			res, err := runner.Run(context.Background(), pipeline.RunRequest{
				Mode:                 config.ModeBackfillAndCDC,
				Config:               makeTestConfig(1),
				Store:                store,
				DLQ:                  tc.dlq,
				AutoRetryBackfillDLQ: true,
			})
			if err == nil {
				t.Fatal("Run() error = nil, want error")
			}
			if tc.wantErrTarget != nil && !errors.Is(err, tc.wantErrTarget) {
				t.Fatalf("Run() error = %v, want errors.Is(%v)", err, tc.wantErrTarget)
			}
			if !strings.Contains(err.Error(), tc.wantSubstring) {
				t.Fatalf("Run() error = %q, want substring %q", err.Error(), tc.wantSubstring)
			}
			if res.FinalPhase != telemetry.PhaseFailed {
				t.Fatalf("res.FinalPhase = %q, want %q", res.FinalPhase, telemetry.PhaseFailed)
			}
			if got := retryCalls.Load(); got != 0 {
				t.Fatalf("retry-dlq calls = %d, want 0", got)
			}
		})
	}
}

func TestRunner_Run_BackfillGateBehavior(t *testing.T) {
	t.Parallel()

	modes := []struct {
		mode           config.Mode
		wantPairEvents []pairPhaseEvent
	}{
		{
			mode:           config.ModeCDCOnly,
			wantPairEvents: []pairPhaseEvent{},
		},
		{
			mode: config.ModeBackfillAndCDC,
			wantPairEvents: []pairPhaseEvent{
				{kind: "set", pairIndex: 0, phase: telemetry.PhaseCaptureResumeToken},
				{kind: "set", pairIndex: 0, phase: telemetry.PhaseBackfill},
			},
		},
	}

	for _, mc := range modes {
		t.Run(string(mc.mode)+"/blocks with ErrGateBlocked on unresolved count 3", func(t *testing.T) {
			t.Parallel()

			store, _ := openTestStore(t, false)
			reporter := newRecordingReporter(1)
			var cdcCalls atomic.Int32
			dlq := &syncDLQInspector{
				fn: func(_ context.Context, _ int, _ string) (int64, error) {
					return 3, nil
				},
			}
			runner := pipeline.NewRunner(pipeline.PhaseRegistry{
				phase.IDPreflight:    &stubPhase{name: "preflight"},
				phase.IDCaptureToken: &stubPhase{name: "capture-token"},
				phase.IDBackfill:     &stubPhase{name: "backfill"},
				phase.IDStreamingCDC: &funcPhase{
					name: "streaming-cdc",
					run: func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
						cdcCalls.Add(1)
						return phase.PhaseResult{Status: phase.Completed}, nil
					},
				},
			})

			res, err := runner.Run(context.Background(), pipeline.RunRequest{
				Mode:      mc.mode,
				Config:    makeTestConfig(1),
				Store:     store,
				DLQ:       dlq,
				Telemetry: reporter,
			})
			if !errors.Is(err, pipeline.ErrGateBlocked) {
				t.Fatalf("Run() error = %v, want errors.Is(ErrGateBlocked)", err)
			}
			if res.FinalPhase != telemetry.PhaseFailed {
				t.Fatalf("res.FinalPhase = %q, want %q", res.FinalPhase, telemetry.PhaseFailed)
			}
			if got := cdcCalls.Load(); got != 0 {
				t.Fatalf("streaming-cdc calls = %d, want 0", got)
			}
			pm, ok := store.PairManifest(0)
			if !ok {
				t.Fatal("PairManifest(0) missing")
			}
			if _, exists := pm.Steps["backfill-gate"]; exists {
				t.Fatalf("backfill-gate must not be persisted in manifest steps: %+v", pm.Steps)
			}
			if diff := cmp.Diff(mc.wantPairEvents, reporter.recordedPairEvents(), cmp.AllowUnexported(pairPhaseEvent{})); diff != "" {
				t.Fatalf("pair telemetry events mismatch (-want +got):\n%s", diff)
			}
		})

		t.Run(string(mc.mode)+"/fails without ErrGateBlocked when DLQ is nil", func(t *testing.T) {
			t.Parallel()

			store, _ := openTestStore(t, false)
			reporter := newRecordingReporter(1)
			var cdcCalls atomic.Int32
			runner := pipeline.NewRunner(pipeline.PhaseRegistry{
				phase.IDPreflight:    &stubPhase{name: "preflight"},
				phase.IDCaptureToken: &stubPhase{name: "capture-token"},
				phase.IDBackfill:     &stubPhase{name: "backfill"},
				phase.IDStreamingCDC: &funcPhase{
					name: "streaming-cdc",
					run: func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
						cdcCalls.Add(1)
						return phase.PhaseResult{Status: phase.Completed}, nil
					},
				},
			})

			res, err := runner.Run(context.Background(), pipeline.RunRequest{
				Mode:      mc.mode,
				Config:    makeTestConfig(1),
				Store:     store,
				DLQ:       nil,
				Telemetry: reporter,
			})
			if err == nil {
				t.Fatal("Run() error = nil, want non-nil error")
			}
			if errors.Is(err, pipeline.ErrGateBlocked) {
				t.Fatalf("Run() error = %v, must not wrap ErrGateBlocked", err)
			}
			if res.FinalPhase != telemetry.PhaseFailed {
				t.Fatalf("res.FinalPhase = %q, want %q", res.FinalPhase, telemetry.PhaseFailed)
			}
			if got := cdcCalls.Load(); got != 0 {
				t.Fatalf("streaming-cdc calls = %d, want 0", got)
			}
			pm, ok := store.PairManifest(0)
			if !ok {
				t.Fatal("PairManifest(0) missing")
			}
			if _, exists := pm.Steps["backfill-gate"]; exists {
				t.Fatalf("backfill-gate must not be persisted in manifest steps: %+v", pm.Steps)
			}
			if diff := cmp.Diff(mc.wantPairEvents, reporter.recordedPairEvents(), cmp.AllowUnexported(pairPhaseEvent{})); diff != "" {
				t.Fatalf("pair telemetry events mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestRunner_Run_RecoveryEpochRollover(t *testing.T) {
	t.Parallel()

	type stepTrace struct {
		step            string
		epoch           int
		allowEpochReset bool
	}

	store, _ := openTestStore(t, false)
	seedValidResumeToken(t, store, 0, "epoch-1-token")
	epoch1Dir, err := store.EpochDir(0, 1)
	if err != nil {
		t.Fatalf("EpochDir(0, 1) error = %v", err)
	}
	artifactPath := filepath.Join(epoch1Dir, "artifact.txt")
	if err := os.WriteFile(artifactPath, []byte("epoch-1-artifact"), 0o600); err != nil {
		t.Fatalf("WriteFile(%q) error = %v", artifactPath, err)
	}

	reporter := newRecordingReporter(1)
	var (
		trace               []stepTrace
		docsInEpoch2Capture int64 = -1
	)
	dlq := &syncDLQInspector{
		fn: func(_ context.Context, _ int, _ string) (int64, error) {
			trace = append(trace, stepTrace{step: "backfill-gate"})
			return 0, nil
		},
	}

	runner := pipeline.NewRunner(pipeline.PhaseRegistry{
		phase.IDPreflight: &stubPhase{name: "preflight"},
		phase.IDCaptureToken: &funcPhase{
			name: "capture-token",
			run: func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				trace = append(trace, stepTrace{step: "capture-token", epoch: env.Epoch, allowEpochReset: env.AllowEpochReset})
				docsInEpoch2Capture = env.Telemetry.CollectRawCounters().Backfill.DocsApplied
				return phase.PhaseResult{Status: phase.Completed}, nil
			},
		},
		phase.IDBackfill: &funcPhase{
			name: "backfill",
			run: func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				trace = append(trace, stepTrace{step: "backfill", epoch: env.Epoch, allowEpochReset: env.AllowEpochReset})
				return phase.PhaseResult{Status: phase.Completed}, nil
			},
		},
		phase.IDStreamingCDC: &funcPhase{
			name: "streaming-cdc",
			run: func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				trace = append(trace, stepTrace{step: "streaming-cdc", epoch: env.Epoch, allowEpochReset: env.AllowEpochReset})
				if env.Epoch == 1 {
					env.Telemetry.RegisterPairSource(0, telemetry.PhaseBackfill, telemetry.PairCounterFunc(func() telemetry.PairCounters {
						return telemetry.PairCounters{Backfill: telemetry.BackfillCounters{DocsApplied: 77}}
					}))
					return phase.PhaseResult{Signal: phase.SignalResetRecoveryEpoch}, nil
				}
				return phase.PhaseResult{Status: phase.Completed}, nil
			},
		},
	})

	res, err := runner.Run(context.Background(), pipeline.RunRequest{
		Mode:      config.ModeBackfillAndCDC,
		Config:    makeTestConfig(1),
		Store:     store,
		DLQ:       dlq,
		Telemetry: reporter,
	})
	if err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}
	wantRes := pipeline.RunResult{
		Status:     phase.Completed,
		FinalPhase: telemetry.PhaseDone,
		Pairs: []pipeline.PairResult{
			{PairIndex: 0, Epoch: 2, EpochResets: 1, Status: phase.Completed},
		},
	}
	if diff := cmp.Diff(wantRes, res); diff != "" {
		t.Fatalf("Run() mismatch (-want +got):\n%s", diff)
	}
	wantTrace := []stepTrace{
		{step: "backfill", epoch: 1, allowEpochReset: true},
		{step: "backfill-gate"},
		{step: "streaming-cdc", epoch: 1, allowEpochReset: true},
		{step: "capture-token", epoch: 2, allowEpochReset: false},
		{step: "backfill", epoch: 2, allowEpochReset: false},
		{step: "backfill-gate"},
		{step: "streaming-cdc", epoch: 2, allowEpochReset: false},
	}
	if diff := cmp.Diff(wantTrace, trace, cmp.AllowUnexported(stepTrace{})); diff != "" {
		t.Fatalf("rollover trace mismatch (-want +got):\n%s", diff)
	}
	if docsInEpoch2Capture != 0 {
		t.Fatalf("epoch-2 capture-token DocsApplied = %d, want 0 (stale epoch-1 source cleared)", docsInEpoch2Capture)
	}
	gotArtifact, err := os.ReadFile(artifactPath)
	if err != nil {
		t.Fatalf("ReadFile(%q) error = %v", artifactPath, err)
	}
	if string(gotArtifact) != "epoch-1-artifact" {
		t.Fatalf("epoch-1 artifact = %q, want %q", gotArtifact, "epoch-1-artifact")
	}
	epoch2Dir, err := store.EpochDir(0, 2)
	if err != nil {
		t.Fatalf("EpochDir(0, 2) error = %v", err)
	}
	if info, err := os.Stat(epoch2Dir); err != nil || !info.IsDir() {
		t.Fatalf("os.Stat(%q) = (%v, %v), want existing directory", epoch2Dir, info, err)
	}
	pm, ok := store.PairManifest(0)
	if !ok {
		t.Fatal("PairManifest(0) missing")
	}
	if pm.ActiveEpoch != 2 || pm.EpochResetCount != 1 {
		t.Fatalf("PairManifest(0) = (epoch=%d, resetCount=%d), want (2, 1)", pm.ActiveEpoch, pm.EpochResetCount)
	}
	wantEvents := []pairPhaseEvent{
		{kind: "set", pairIndex: 0, phase: telemetry.PhaseBackfill},
		{kind: "set", pairIndex: 0, phase: telemetry.PhaseStreamingCDC},
		{kind: "reset", pairIndex: 0, phase: telemetry.PhaseCaptureResumeToken},
		{kind: "set", pairIndex: 0, phase: telemetry.PhaseCaptureResumeToken},
		{kind: "set", pairIndex: 0, phase: telemetry.PhaseBackfill},
		{kind: "set", pairIndex: 0, phase: telemetry.PhaseStreamingCDC},
		{kind: "set", pairIndex: 0, phase: telemetry.PhaseDone},
	}
	if diff := cmp.Diff(wantEvents, reporter.recordedPairEvents(), cmp.AllowUnexported(pairPhaseEvent{})); diff != "" {
		t.Fatalf("pair telemetry events mismatch (-want +got):\n%s", diff)
	}
}

func TestRunner_Run_RecoveryEpochEdgeCases(t *testing.T) {
	t.Parallel()

	t.Run("second signal exhausts default budget of 1", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		runner := pipeline.NewRunner(pipeline.PhaseRegistry{
			phase.IDPreflight:    &stubPhase{name: "preflight"},
			phase.IDCaptureToken: &stubPhase{name: "capture-token"},
			phase.IDBackfill:     &stubPhase{name: "backfill"},
			phase.IDStreamingCDC: &funcPhase{
				name: "streaming-cdc",
				run: func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
					return phase.PhaseResult{Signal: phase.SignalResetRecoveryEpoch}, nil
				},
			},
		})

		res, err := runner.Run(context.Background(), pipeline.RunRequest{
			Mode:   config.ModeBackfillAndCDC,
			Config: makeTestConfig(1),
			Store:  store,
			DLQ:    &syncDLQInspector{},
		})
		if !errors.Is(err, pipeline.ErrRecoveryEpochBudgetExhausted) {
			t.Fatalf("Run() error = %v, want errors.Is(ErrRecoveryEpochBudgetExhausted)", err)
		}
		if res.FinalPhase != telemetry.PhaseFailed {
			t.Fatalf("res.FinalPhase = %q, want %q", res.FinalPhase, telemetry.PhaseFailed)
		}
		if res.Pairs[0].Epoch != 2 || res.Pairs[0].EpochResets != 1 {
			t.Fatalf("res.Pairs[0] = %+v, want epoch=2 epochResets=1", res.Pairs[0])
		}
		pm, ok := store.PairManifest(0)
		if !ok {
			t.Fatal("PairManifest(0) missing")
		}
		if pm.ActiveEpoch != 2 || pm.EpochResetCount != 1 || pm.Steps["streaming-cdc"].State != state.StepInProgress {
			t.Fatalf("PairManifest(0) = (epoch=%d, resets=%d, cdc=%q), want (2, 1, in_progress)",
				pm.ActiveEpoch, pm.EpochResetCount, pm.Steps["streaming-cdc"].State)
		}
	})

	t.Run("explicit budget 0 disables recovery epoch reset", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		sawAllowReset := true
		runner := pipeline.NewRunner(pipeline.PhaseRegistry{
			phase.IDPreflight:    &stubPhase{name: "preflight"},
			phase.IDCaptureToken: &stubPhase{name: "capture-token"},
			phase.IDBackfill:     &stubPhase{name: "backfill"},
			phase.IDStreamingCDC: &funcPhase{
				name: "streaming-cdc",
				run: func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
					sawAllowReset = env.AllowEpochReset
					return phase.PhaseResult{Signal: phase.SignalResetRecoveryEpoch}, nil
				},
			},
		})

		res, err := runner.Run(context.Background(), pipeline.RunRequest{
			Mode:                     config.ModeBackfillAndCDC,
			Config:                   makeTestConfig(1),
			Store:                    store,
			DLQ:                      &syncDLQInspector{},
			RecoveryEpochRetryBudget: intPtr(0),
		})
		if !errors.Is(err, pipeline.ErrRecoveryEpochBudgetExhausted) {
			t.Fatalf("Run() error = %v, want errors.Is(ErrRecoveryEpochBudgetExhausted)", err)
		}
		if sawAllowReset {
			t.Fatal("env.AllowEpochReset = true, want false when budget is 0")
		}
		if res.Pairs[0].Epoch != 1 || res.Pairs[0].EpochResets != 0 {
			t.Fatalf("res.Pairs[0] = %+v, want epoch=1 epochResets=0", res.Pairs[0])
		}
		pm, ok := store.PairManifest(0)
		if !ok {
			t.Fatal("PairManifest(0) missing")
		}
		if pm.ActiveEpoch != 1 || pm.EpochResetCount != 0 || pm.Steps["streaming-cdc"].State != state.StepInProgress {
			t.Fatalf("PairManifest(0) = (epoch=%d, resets=%d, cdc=%q), want (1, 0, in_progress)",
				pm.ActiveEpoch, pm.EpochResetCount, pm.Steps["streaming-cdc"].State)
		}
	})

	t.Run("subsequent Run receives fresh per-run retry budget while lifetime counter increments", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		runner := pipeline.NewRunner(pipeline.PhaseRegistry{
			phase.IDPreflight: &stubPhase{name: "preflight"},
			phase.IDCaptureToken: &funcPhase{
				name: "capture-token",
				run: func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
					if err := commitValidResumeToken(store, env.PairIndex, fmt.Sprintf("epoch-%d-token", env.Epoch)); err != nil {
						return phase.PhaseResult{}, err
					}
					return phase.PhaseResult{Status: phase.Completed}, nil
				},
			},
			phase.IDBackfill: &stubPhase{name: "backfill"},
			phase.IDStreamingCDC: &funcPhase{
				name: "streaming-cdc",
				run: func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
					if env.AllowEpochReset {
						return phase.PhaseResult{Signal: phase.SignalResetRecoveryEpoch}, nil
					}
					return phase.PhaseResult{Status: phase.Completed}, nil
				},
			},
		})

		req := pipeline.RunRequest{
			Mode:   config.ModeBackfillAndCDC,
			Config: makeTestConfig(1),
			Store:  store,
			DLQ:    &syncDLQInspector{},
		}
		first, err := runner.Run(context.Background(), req)
		if err != nil {
			t.Fatalf("first Run() error = %v, want nil", err)
		}
		if first.Pairs[0].Epoch != 2 || first.Pairs[0].EpochResets != 1 {
			t.Fatalf("first Run().Pairs[0] = %+v, want epoch=2 epochResets=1", first.Pairs[0])
		}

		second, err := runner.Run(context.Background(), req)
		if err != nil {
			t.Fatalf("second Run() error = %v, want nil", err)
		}
		if second.Pairs[0].Epoch != 3 || second.Pairs[0].EpochResets != 1 {
			t.Fatalf("second Run().Pairs[0] = %+v, want epoch=3 epochResets=1", second.Pairs[0])
		}
		pm, ok := store.PairManifest(0)
		if !ok {
			t.Fatal("PairManifest(0) missing")
		}
		if pm.ActiveEpoch != 3 || pm.EpochResetCount != 2 {
			t.Fatalf("PairManifest(0) = (epoch=%d, resets=%d), want (3, 2)", pm.ActiveEpoch, pm.EpochResetCount)
		}
	})

	t.Run("reset is isolated to signaling pair while sibling stays in epoch 1 with counters intact", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		reporter := newRecordingReporter(2)
		cdcBarrier := newPairBarrier(2)
		pair0InEpoch2 := make(chan struct{})
		pair1Checked := make(chan struct{})
		var pair1ObservedDocs atomic.Int64

		runner := pipeline.NewRunner(pipeline.PhaseRegistry{
			phase.IDPreflight: &stubPhase{name: "preflight"},
			phase.IDCaptureToken: &funcPhase{
				name: "capture-token",
				run: func(ctx context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
					if env.PairIndex == 0 && env.Epoch == 2 {
						close(pair0InEpoch2)
						select {
						case <-pair1Checked:
						case <-ctx.Done():
							return phase.PhaseResult{}, ctx.Err()
						}
					}
					return phase.PhaseResult{Status: phase.Completed}, nil
				},
			},
			phase.IDBackfill: &stubPhase{name: "backfill"},
			phase.IDStreamingCDC: &funcPhase{
				name: "streaming-cdc",
				run: func(ctx context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
					if env.Epoch == 1 {
						docs := int64(10)
						if env.PairIndex == 1 {
							docs = 55
						}
						env.Telemetry.RegisterPairSource(env.PairIndex, telemetry.PhaseBackfill, telemetry.PairCounterFunc(func() telemetry.PairCounters {
							return telemetry.PairCounters{Backfill: telemetry.BackfillCounters{DocsApplied: docs}}
						}))
						if err := cdcBarrier.wait(ctx); err != nil {
							return phase.PhaseResult{}, err
						}
						if env.PairIndex == 0 {
							return phase.PhaseResult{Signal: phase.SignalResetRecoveryEpoch}, nil
						}
						select {
						case <-pair0InEpoch2:
						case <-ctx.Done():
							return phase.PhaseResult{}, ctx.Err()
						}
						pair1ObservedDocs.Store(env.Telemetry.CollectRawCounters().Backfill.DocsApplied)
						close(pair1Checked)
					}
					return phase.PhaseResult{Status: phase.Completed}, nil
				},
			},
		})

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		res, err := runner.Run(ctx, pipeline.RunRequest{
			Mode:      config.ModeBackfillAndCDC,
			Config:    makeTestConfig(2),
			Store:     store,
			DLQ:       &syncDLQInspector{},
			Telemetry: reporter,
		})
		if err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		wantPairs := []pipeline.PairResult{
			{PairIndex: 0, Epoch: 2, EpochResets: 1, Status: phase.Completed},
			{PairIndex: 1, Epoch: 1, EpochResets: 0, Status: phase.Completed},
		}
		if diff := cmp.Diff(wantPairs, res.Pairs); diff != "" {
			t.Fatalf("res.Pairs mismatch (-want +got):\n%s", diff)
		}
		if got := pair1ObservedDocs.Load(); got != 55 {
			t.Fatalf("DocsApplied after pair 0 reset = %d, want 55", got)
		}
	})

	t.Run("cdc-only returns ErrEpochResetNotAllowed", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		runner := pipeline.NewRunner(pipeline.PhaseRegistry{
			phase.IDPreflight: &stubPhase{name: "preflight"},
			phase.IDStreamingCDC: &funcPhase{
				name: "streaming-cdc",
				run: func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
					return phase.PhaseResult{Signal: phase.SignalResetRecoveryEpoch}, nil
				},
			},
		})

		_, err := runner.Run(context.Background(), pipeline.RunRequest{
			Mode:   config.ModeCDCOnly,
			Config: makeTestConfig(1),
			Store:  store,
			DLQ:    &syncDLQInspector{},
		})
		if !errors.Is(err, pipeline.ErrEpochResetNotAllowed) {
			t.Fatalf("Run() error = %v, want errors.Is(ErrEpochResetNotAllowed)", err)
		}
		pm, ok := store.PairManifest(0)
		if !ok {
			t.Fatal("PairManifest(0) missing")
		}
		if pm.ActiveEpoch != 1 || pm.Steps["streaming-cdc"].State != state.StepInProgress {
			t.Fatalf("PairManifest(0) = (epoch=%d, cdc=%q), want (1, in_progress)", pm.ActiveEpoch, pm.Steps["streaming-cdc"].State)
		}
	})

	t.Run("dry-run returns ErrEpochResetDryRun without writing disk", func(t *testing.T) {
		t.Parallel()

		store, stateDir := openTestStore(t, true)
		runner := pipeline.NewRunner(pipeline.PhaseRegistry{
			phase.IDPreflight:    &stubPhase{name: "preflight"},
			phase.IDCaptureToken: &stubPhase{name: "capture-token"},
			phase.IDBackfill:     &stubPhase{name: "backfill"},
			phase.IDStreamingCDC: &funcPhase{
				name: "streaming-cdc",
				run: func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
					return phase.PhaseResult{Signal: phase.SignalResetRecoveryEpoch}, nil
				},
			},
		})

		_, err := runner.Run(context.Background(), pipeline.RunRequest{
			Mode:   config.ModeBackfillAndCDC,
			Config: makeTestConfig(1),
			Store:  store,
			DryRun: true,
		})
		if !errors.Is(err, pipeline.ErrEpochResetDryRun) {
			t.Fatalf("Run() error = %v, want errors.Is(ErrEpochResetDryRun)", err)
		}
		assertPathAbsent(t, stateDir)
	})

	t.Run("returned error takes precedence over SignalResetRecoveryEpoch", func(t *testing.T) {
		t.Parallel()

		errBoom := errors.New("cdc boom")
		store, _ := openTestStore(t, false)
		runner := pipeline.NewRunner(pipeline.PhaseRegistry{
			phase.IDPreflight:    &stubPhase{name: "preflight"},
			phase.IDCaptureToken: &stubPhase{name: "capture-token"},
			phase.IDBackfill:     &stubPhase{name: "backfill"},
			phase.IDStreamingCDC: &funcPhase{
				name: "streaming-cdc",
				run: func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
					return phase.PhaseResult{Signal: phase.SignalResetRecoveryEpoch}, errBoom
				},
			},
		})

		_, err := runner.Run(context.Background(), pipeline.RunRequest{
			Mode:   config.ModeBackfillAndCDC,
			Config: makeTestConfig(1),
			Store:  store,
			DLQ:    &syncDLQInspector{},
		})
		if !errors.Is(err, errBoom) {
			t.Fatalf("Run() error = %v, want errors.Is(errBoom)", err)
		}
		if errors.Is(err, pipeline.ErrRecoveryEpochBudgetExhausted) || errors.Is(err, pipeline.ErrEpochResetNotAllowed) || errors.Is(err, pipeline.ErrEpochResetDryRun) {
			t.Fatalf("Run() error = %v, must not wrap epoch reset sentinel", err)
		}
		pm, ok := store.PairManifest(0)
		if !ok {
			t.Fatal("PairManifest(0) missing")
		}
		if pm.ActiveEpoch != 1 || pm.Steps["streaming-cdc"].State != state.StepInProgress {
			t.Fatalf("PairManifest(0) = (epoch=%d, cdc=%q), want (1, in_progress)", pm.ActiveEpoch, pm.Steps["streaming-cdc"].State)
		}
	})

	invalidOutcomes := []struct {
		name          string
		result        phase.PhaseResult
		wantSubstring string
	}{
		{
			name:          "unknown signal",
			result:        phase.PhaseResult{Status: phase.Completed, Signal: phase.Signal("unknown_sig")},
			wantSubstring: `unrecognized control signal "unknown_sig"`,
		},
		{
			name:          "unknown status",
			result:        phase.PhaseResult{Status: phase.Status("bogus")},
			wantSubstring: `invalid phase status "bogus"`,
		},
		{
			name:          "empty status without reset signal",
			result:        phase.PhaseResult{},
			wantSubstring: "empty phase status without reset signal",
		},
		{
			name:          "bogus non-empty status with reset signal",
			result:        phase.PhaseResult{Status: phase.Status("bogus"), Signal: phase.SignalResetRecoveryEpoch},
			wantSubstring: `invalid phase status "bogus"`,
		},
		{
			name:          "negative failed count",
			result:        phase.PhaseResult{Status: phase.Completed, FailedCount: -1},
			wantSubstring: "invalid failed count -1: must be >= 0",
		},
	}

	for _, tc := range invalidOutcomes {
		t.Run("invalid pair outcome/"+tc.name, func(t *testing.T) {
			t.Parallel()

			store, _ := openTestStore(t, false)
			runner := pipeline.NewRunner(pipeline.PhaseRegistry{
				phase.IDPreflight:    &stubPhase{name: "preflight"},
				phase.IDCaptureToken: &stubPhase{name: "capture-token"},
				phase.IDBackfill: &funcPhase{
					name: "backfill",
					run: func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
						return tc.result, nil
					},
				},
				phase.IDStreamingCDC: &stubPhase{name: "streaming-cdc"},
			})

			res, err := runner.Run(context.Background(), pipeline.RunRequest{
				Mode:   config.ModeBackfillAndCDC,
				Config: makeTestConfig(1),
				Store:  store,
				DLQ:    &syncDLQInspector{},
			})
			if err == nil {
				t.Fatalf("Run() error = nil, want substring %q", tc.wantSubstring)
			}
			if !strings.Contains(err.Error(), tc.wantSubstring) {
				t.Fatalf("Run() error = %q, want substring %q", err.Error(), tc.wantSubstring)
			}
			if errors.Is(err, pipeline.ErrRecoveryEpochBudgetExhausted) || errors.Is(err, pipeline.ErrEpochResetNotAllowed) || errors.Is(err, pipeline.ErrEpochResetDryRun) {
				t.Fatalf("Run() error = %v, must not wrap epoch reset sentinel", err)
			}
			if res.FinalPhase != telemetry.PhaseFailed {
				t.Fatalf("res.FinalPhase = %q, want %q", res.FinalPhase, telemetry.PhaseFailed)
			}
			pm, ok := store.PairManifest(0)
			if !ok {
				t.Fatal("PairManifest(0) missing")
			}
			if pm.ActiveEpoch != 1 || pm.Steps["backfill"].State != state.StepInProgress {
				t.Fatalf("PairManifest(0) = (epoch=%d, backfill=%q), want (1, in_progress)", pm.ActiveEpoch, pm.Steps["backfill"].State)
			}
		})
	}
}

func TestRunner_Run_DryRunReadOnlyImmutability(t *testing.T) {
	t.Parallel()

	t.Run("absent state directory defaults to epoch 1 without creating files", func(t *testing.T) {
		t.Parallel()

		store, stateDir := openTestStore(t, true)
		var observedEpoch int
		runner := pipeline.NewRunner(pipeline.PhaseRegistry{
			phase.IDPreflight:    &stubPhase{name: "preflight"},
			phase.IDCaptureToken: &stubPhase{name: "capture-token"},
			phase.IDBackfill: &funcPhase{
				name: "backfill",
				run: func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
					observedEpoch = env.Epoch
					return phase.PhaseResult{Status: phase.Completed}, nil
				},
			},
			phase.IDStreamingCDC: &stubPhase{name: "streaming-cdc"},
		})

		res, err := runner.Run(context.Background(), pipeline.RunRequest{
			Mode:   config.ModeBackfillAndCDC,
			Config: makeTestConfig(1),
			Store:  store,
			DryRun: true,
		})
		if err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if observedEpoch != 1 || res.Pairs[0].Epoch != 1 {
			t.Fatalf("epochs = (observed=%d, result=%d), want (1, 1)", observedEpoch, res.Pairs[0].Epoch)
		}
		assertPathAbsent(t, stateDir)
	})

	t.Run("existing active epoch 3 remains byte-identical", func(t *testing.T) {
		t.Parallel()

		stateDir := filepath.Join(t.TempDir(), "state")
		rwStore, err := state.Open(stateDir)
		if err != nil {
			t.Fatalf("state.Open(rw) error = %v", err)
		}
		if _, err := rwStore.EnsurePairEpoch(0); err != nil {
			t.Fatalf("EnsurePairEpoch(0) error = %v", err)
		}
		if _, err := rwStore.AdvanceEpoch(0); err != nil {
			t.Fatalf("first AdvanceEpoch(0) error = %v", err)
		}
		if _, err := rwStore.AdvanceEpoch(0); err != nil {
			t.Fatalf("second AdvanceEpoch(0) error = %v", err)
		}
		if err := rwStore.Close(); err != nil {
			t.Fatalf("rwStore.Close() error = %v", err)
		}

		before := snapshotTree(t, stateDir)
		roStore, err := state.Open(stateDir, state.WithReadOnly(true))
		if err != nil {
			t.Fatalf("state.Open(ro) error = %v", err)
		}
		t.Cleanup(func() {
			if closeErr := roStore.Close(); closeErr != nil {
				t.Errorf("roStore.Close() error = %v", closeErr)
			}
		})

		var observedEpoch int
		runner := pipeline.NewRunner(pipeline.PhaseRegistry{
			phase.IDPreflight:    &stubPhase{name: "preflight"},
			phase.IDCaptureToken: &stubPhase{name: "capture-token"},
			phase.IDBackfill: &funcPhase{
				name: "backfill",
				run: func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
					observedEpoch = env.Epoch
					return phase.PhaseResult{Status: phase.Completed}, nil
				},
			},
			phase.IDStreamingCDC: &stubPhase{name: "streaming-cdc"},
		})

		res, err := runner.Run(context.Background(), pipeline.RunRequest{
			Mode:   config.ModeBackfillAndCDC,
			Config: makeTestConfig(1),
			Store:  roStore,
			DryRun: true,
		})
		if err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if observedEpoch != 3 || res.Pairs[0].Epoch != 3 {
			t.Fatalf("epochs = (observed=%d, result=%d), want (3, 3)", observedEpoch, res.Pairs[0].Epoch)
		}
		after := snapshotTree(t, stateDir)
		if diff := cmp.Diff(before, after); diff != "" {
			t.Fatalf("read-only state directory modified during dry run (-before +after):\n%s", diff)
		}
	})
}

func TestRunner_Run_CancellationDeadlinesAndClosedStore(t *testing.T) {
	t.Parallel()

	t.Run("pre-canceled context interrupts before preflight", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		reporter := newRecordingReporter(1)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		var preflightCalls atomic.Int32
		runner := pipeline.NewRunner(pipeline.PhaseRegistry{
			phase.IDPreflight: &funcPhase{
				name: "preflight",
				run: func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
					preflightCalls.Add(1)
					return phase.PhaseResult{Status: phase.Completed}, nil
				},
			},
			phase.IDBackfill: &stubPhase{name: "backfill"},
		})

		res, err := runner.Run(ctx, pipeline.RunRequest{
			Mode:      config.ModeBackfillOnly,
			Config:    makeTestConfig(1),
			Store:     store,
			Telemetry: reporter,
		})
		if err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		want := pipeline.RunResult{Status: phase.Interrupted, FinalPhase: telemetry.PhaseInterrupted}
		if diff := cmp.Diff(want, res); diff != "" {
			t.Fatalf("Run() mismatch (-want +got):\n%s", diff)
		}
		if got := preflightCalls.Load(); got != 0 {
			t.Fatalf("preflight calls = %d, want 0", got)
		}
		drainCalls, afterFinalize := reporter.drainStats()
		if drainCalls != 1 || afterFinalize != 0 {
			t.Fatalf("drain stats = (calls=%d, afterFinalize=%d), want (1, 0)", drainCalls, afterFinalize)
		}
	})

	t.Run("pre-expired context fails without MarkDraining", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		reporter := newRecordingReporter(1)
		ctx, expire := newManualDeadlineContext()
		expire()

		var preflightCalls atomic.Int32
		runner := pipeline.NewRunner(pipeline.PhaseRegistry{
			phase.IDPreflight: &funcPhase{
				name: "preflight",
				run: func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
					preflightCalls.Add(1)
					return phase.PhaseResult{Status: phase.Completed}, nil
				},
			},
			phase.IDBackfill: &stubPhase{name: "backfill"},
		})

		res, err := runner.Run(ctx, pipeline.RunRequest{
			Mode:      config.ModeBackfillOnly,
			Config:    makeTestConfig(1),
			Store:     store,
			Telemetry: reporter,
		})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Run() error = %v, want errors.Is(context.DeadlineExceeded)", err)
		}
		want := pipeline.RunResult{FinalPhase: telemetry.PhaseFailed}
		if diff := cmp.Diff(want, res); diff != "" {
			t.Fatalf("Run() mismatch (-want +got):\n%s", diff)
		}
		if got := preflightCalls.Load(); got != 0 {
			t.Fatalf("preflight calls = %d, want 0", got)
		}
		drainCalls, afterFinalize := reporter.drainStats()
		if drainCalls != 0 || afterFinalize != 0 {
			t.Fatalf("drain stats = (calls=%d, afterFinalize=%d), want (0, 0)", drainCalls, afterFinalize)
		}
	})

	t.Run("mid-flight cancel drains before FinalizePhase and leaves StepInProgress", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		reporter := newRecordingReporter(1)
		var drainingOnce sync.Once
		drainingSeen := make(chan struct{})
		reporter.onMarkDraining = func() {
			drainingOnce.Do(func() { close(drainingSeen) })
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		runner := pipeline.NewRunner(pipeline.PhaseRegistry{
			phase.IDPreflight: &stubPhase{name: "preflight"},
			phase.IDStreamingCDC: &funcPhase{
				name: "streaming-cdc",
				run: func(runCtx context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
					cancel()
					<-runCtx.Done()
					<-drainingSeen
					return phase.PhaseResult{}, runCtx.Err()
				},
			},
		})

		res, err := runner.Run(ctx, pipeline.RunRequest{
			Mode:      config.ModeCDCOnly,
			Config:    makeTestConfig(1),
			Store:     store,
			DLQ:       &syncDLQInspector{},
			Telemetry: reporter,
		})
		if err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		want := pipeline.RunResult{
			Status:     phase.Interrupted,
			FinalPhase: telemetry.PhaseInterrupted,
			Pairs:      []pipeline.PairResult{{PairIndex: 0, Epoch: 1, Status: phase.Interrupted}},
		}
		if diff := cmp.Diff(want, res); diff != "" {
			t.Fatalf("Run() mismatch (-want +got):\n%s", diff)
		}
		drainCalls, afterFinalize := reporter.drainStats()
		if drainCalls == 0 || afterFinalize != 0 {
			t.Fatalf("drain stats = (calls=%d, afterFinalize=%d), want (>=1, 0)", drainCalls, afterFinalize)
		}
		pm, ok := store.PairManifest(0)
		if !ok {
			t.Fatal("PairManifest(0) missing")
		}
		if got := pm.Steps["streaming-cdc"].State; got != state.StepInProgress {
			t.Fatalf("streaming-cdc state = %q, want %q", got, state.StepInProgress)
		}
	})

	t.Run("mid-flight cancel aborts SignalResetRecoveryEpoch without advancing epoch", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		reporter := newRecordingReporter(1)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		runner := pipeline.NewRunner(pipeline.PhaseRegistry{
			phase.IDPreflight:    &stubPhase{name: "preflight"},
			phase.IDCaptureToken: &stubPhase{name: "capture-token"},
			phase.IDBackfill:     &stubPhase{name: "backfill"},
			phase.IDStreamingCDC: &funcPhase{
				name: "streaming-cdc",
				run: func(runCtx context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
					cancel()
					<-runCtx.Done()
					return phase.PhaseResult{Signal: phase.SignalResetRecoveryEpoch}, nil
				},
			},
		})

		res, err := runner.Run(ctx, pipeline.RunRequest{
			Mode:      config.ModeBackfillAndCDC,
			Config:    makeTestConfig(1),
			Store:     store,
			DLQ:       &syncDLQInspector{},
			Telemetry: reporter,
		})
		if err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if res.Status != phase.Interrupted || res.FinalPhase != telemetry.PhaseInterrupted {
			t.Fatalf("Run() = (%q, %q), want (%q, %q)", res.Status, res.FinalPhase, phase.Interrupted, telemetry.PhaseInterrupted)
		}
		drainCalls, afterFinalize := reporter.drainStats()
		if drainCalls == 0 || afterFinalize != 0 {
			t.Fatalf("drain stats = (calls=%d, afterFinalize=%d), want (>=1, 0)", drainCalls, afterFinalize)
		}
		pm, ok := store.PairManifest(0)
		if !ok {
			t.Fatal("PairManifest(0) missing")
		}
		if pm.ActiveEpoch != 1 || pm.EpochResetCount != 0 || pm.Steps["streaming-cdc"].State != state.StepInProgress {
			t.Fatalf("PairManifest(0) = (epoch=%d, resets=%d, cdc=%q), want (1, 0, in_progress)",
				pm.ActiveEpoch, pm.EpochResetCount, pm.Steps["streaming-cdc"].State)
		}
	})

	t.Run("voluntary phase.Interrupted drains and preserves StepInProgress", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		reporter := newRecordingReporter(1)
		runner := pipeline.NewRunner(pipeline.PhaseRegistry{
			phase.IDPreflight: &stubPhase{name: "preflight"},
			phase.IDStreamingCDC: &funcPhase{
				name: "streaming-cdc",
				run: func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
					return phase.PhaseResult{Status: phase.Interrupted}, nil
				},
			},
		})

		res, err := runner.Run(context.Background(), pipeline.RunRequest{
			Mode:      config.ModeCDCOnly,
			Config:    makeTestConfig(1),
			Store:     store,
			DLQ:       &syncDLQInspector{},
			Telemetry: reporter,
		})
		if err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if res.Status != phase.Interrupted || res.FinalPhase != telemetry.PhaseInterrupted {
			t.Fatalf("Run() = (%q, %q), want (%q, %q)", res.Status, res.FinalPhase, phase.Interrupted, telemetry.PhaseInterrupted)
		}
		drainCalls, afterFinalize := reporter.drainStats()
		if drainCalls == 0 || afterFinalize != 0 {
			t.Fatalf("drain stats = (calls=%d, afterFinalize=%d), want (>=1, 0)", drainCalls, afterFinalize)
		}
		pm, ok := store.PairManifest(0)
		if !ok {
			t.Fatal("PairManifest(0) missing")
		}
		if got := pm.Steps["streaming-cdc"].State; got != state.StepInProgress {
			t.Fatalf("streaming-cdc state = %q, want %q", got, state.StepInProgress)
		}
	})

	deadlineCases := []struct {
		name              string
		returnInterrupted bool
	}{
		{name: "phase returns ctx.Err()", returnInterrupted: false},
		{name: "phase returns voluntary Interrupted", returnInterrupted: true},
	}
	for _, tc := range deadlineCases {
		t.Run("mid-flight DeadlineExceeded/"+tc.name, func(t *testing.T) {
			t.Parallel()

			store, _ := openTestStore(t, false)
			reporter := newRecordingReporter(1)
			ctx, expire := newManualDeadlineContext()

			runner := pipeline.NewRunner(pipeline.PhaseRegistry{
				phase.IDPreflight: &stubPhase{name: "preflight"},
				phase.IDStreamingCDC: &funcPhase{
					name: "streaming-cdc",
					run: func(runCtx context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
						expire()
						<-runCtx.Done()
						if tc.returnInterrupted {
							return phase.PhaseResult{Status: phase.Interrupted}, nil
						}
						return phase.PhaseResult{}, runCtx.Err()
					},
				},
			})

			res, err := runner.Run(ctx, pipeline.RunRequest{
				Mode:      config.ModeCDCOnly,
				Config:    makeTestConfig(1),
				Store:     store,
				DLQ:       &syncDLQInspector{},
				Telemetry: reporter,
			})
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("Run() error = %v, want errors.Is(context.DeadlineExceeded)", err)
			}
			if res.Status != "" || res.FinalPhase != telemetry.PhaseFailed {
				t.Fatalf("Run() = (%q, %q), want (%q, %q)", res.Status, res.FinalPhase, "", telemetry.PhaseFailed)
			}
			drainCalls, afterFinalize := reporter.drainStats()
			if drainCalls != 0 || afterFinalize != 0 {
				t.Fatalf("drain stats = (calls=%d, afterFinalize=%d), want (0, 0)", drainCalls, afterFinalize)
			}
		})
	}

	t.Run("stray context.Canceled with active parent is fatal", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		reporter := newRecordingReporter(1)
		runner := pipeline.NewRunner(pipeline.PhaseRegistry{
			phase.IDPreflight: &stubPhase{name: "preflight"},
			phase.IDBackfill: &funcPhase{
				name: "backfill",
				run: func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
					return phase.PhaseResult{}, context.Canceled
				},
			},
		})

		res, err := runner.Run(context.Background(), pipeline.RunRequest{
			Mode:      config.ModeBackfillOnly,
			Config:    makeTestConfig(1),
			Store:     store,
			Telemetry: reporter,
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run() error = %v, want errors.Is(context.Canceled)", err)
		}
		if res.Status != "" || res.FinalPhase != telemetry.PhaseFailed {
			t.Fatalf("Run() = (%q, %q), want (%q, %q)", res.Status, res.FinalPhase, "", telemetry.PhaseFailed)
		}
		drainCalls, _ := reporter.drainStats()
		if drainCalls != 0 {
			t.Fatalf("MarkDraining calls = %d, want 0", drainCalls)
		}
	})

	t.Run("pre-closed writable store fails before preflight", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		if err := store.Close(); err != nil {
			t.Fatalf("store.Close() error = %v", err)
		}
		var preflightCalls atomic.Int32
		runner := pipeline.NewRunner(pipeline.PhaseRegistry{
			phase.IDPreflight: &funcPhase{
				name: "preflight",
				run: func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
					preflightCalls.Add(1)
					return phase.PhaseResult{Status: phase.Completed}, nil
				},
			},
			phase.IDBackfill: &stubPhase{name: "backfill"},
		})

		res, err := runner.Run(context.Background(), pipeline.RunRequest{
			Mode:   config.ModeBackfillOnly,
			Config: makeTestConfig(1),
			Store:  store,
		})
		if !errors.Is(err, state.ErrStoreClosed) {
			t.Fatalf("Run() error = %v, want errors.Is(state.ErrStoreClosed)", err)
		}
		if res.FinalPhase != telemetry.PhaseFailed || res.Pairs != nil {
			t.Fatalf("Run() = %+v, want FinalPhase=FAILED Pairs=nil", res)
		}
		if got := preflightCalls.Load(); got != 0 {
			t.Fatalf("preflight calls = %d, want 0", got)
		}
	})

	t.Run("pre-closed read-only store under dry-run fails before preflight without disk writes", func(t *testing.T) {
		t.Parallel()

		store, stateDir := openTestStore(t, true)
		if err := store.Close(); err != nil {
			t.Fatalf("store.Close() error = %v", err)
		}
		var preflightCalls atomic.Int32
		runner := pipeline.NewRunner(pipeline.PhaseRegistry{
			phase.IDPreflight: &funcPhase{
				name: "preflight",
				run: func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
					preflightCalls.Add(1)
					return phase.PhaseResult{Status: phase.Completed}, nil
				},
			},
			phase.IDBackfill: &stubPhase{name: "backfill"},
		})

		res, err := runner.Run(context.Background(), pipeline.RunRequest{
			Mode:   config.ModeBackfillOnly,
			Config: makeTestConfig(1),
			Store:  store,
			DryRun: true,
		})
		if !errors.Is(err, state.ErrStoreClosed) {
			t.Fatalf("Run() error = %v, want errors.Is(state.ErrStoreClosed)", err)
		}
		if res.FinalPhase != telemetry.PhaseFailed || res.Pairs != nil {
			t.Fatalf("Run() = %+v, want FinalPhase=FAILED Pairs=nil", res)
		}
		if got := preflightCalls.Load(); got != 0 {
			t.Fatalf("preflight calls = %d, want 0", got)
		}
		assertPathAbsent(t, stateDir)
	})

	t.Run("read-only store closed during preflight fails pair with Epoch 0 and zero disk writes", func(t *testing.T) {
		t.Parallel()

		store, stateDir := openTestStore(t, true)
		var backfillCalls atomic.Int32
		runner := pipeline.NewRunner(pipeline.PhaseRegistry{
			phase.IDPreflight: &funcPhase{
				name: "preflight",
				run: func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
					if err := store.Close(); err != nil {
						return phase.PhaseResult{}, err
					}
					return phase.PhaseResult{Status: phase.Completed}, nil
				},
			},
			phase.IDBackfill: &funcPhase{
				name: "backfill",
				run: func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
					backfillCalls.Add(1)
					return phase.PhaseResult{Status: phase.Completed}, nil
				},
			},
		})

		res, err := runner.Run(context.Background(), pipeline.RunRequest{
			Mode:   config.ModeBackfillOnly,
			Config: makeTestConfig(1),
			Store:  store,
			DryRun: true,
		})
		if !errors.Is(err, state.ErrStoreClosed) {
			t.Fatalf("Run() error = %v, want errors.Is(state.ErrStoreClosed)", err)
		}
		if res.FinalPhase != telemetry.PhaseFailed || len(res.Pairs) != 1 {
			t.Fatalf("Run() = %+v, want FinalPhase=FAILED len(Pairs)=1", res)
		}
		if res.Pairs[0].Epoch != 0 || !errors.Is(res.Pairs[0].Err, state.ErrStoreClosed) {
			t.Fatalf("res.Pairs[0] = %+v, want Epoch=0 Err=ErrStoreClosed", res.Pairs[0])
		}
		if got := backfillCalls.Load(); got != 0 {
			t.Fatalf("backfill calls = %d, want 0", got)
		}
		assertPathAbsent(t, stateDir)
	})
}

func TestRunner_Run_MultiPairFailurePropagation(t *testing.T) {
	t.Parallel()

	for _, mode := range []config.Mode{config.ModeCDCOnly, config.ModeBackfillAndCDC} {
		t.Run("streaming cancels sibling without MarkDraining/"+string(mode), func(t *testing.T) {
			t.Parallel()

			errPair0 := errors.New("pair-0-fatal")
			store, _ := openTestStore(t, false)
			reporter := newRecordingReporter(2)
			pair1Waiting := make(chan struct{})

			runner := pipeline.NewRunner(pipeline.PhaseRegistry{
				phase.IDPreflight:    &stubPhase{name: "preflight"},
				phase.IDCaptureToken: &stubPhase{name: "capture-token"},
				phase.IDBackfill:     &stubPhase{name: "backfill"},
				phase.IDStreamingCDC: &funcPhase{
					name: "streaming-cdc",
					run: func(runCtx context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
						if env.PairIndex == 1 {
							close(pair1Waiting)
							<-runCtx.Done()
							return phase.PhaseResult{}, runCtx.Err()
						}
						select {
						case <-pair1Waiting:
						case <-runCtx.Done():
							return phase.PhaseResult{}, runCtx.Err()
						}
						return phase.PhaseResult{}, errPair0
					},
				},
			})

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			res, err := runner.Run(ctx, pipeline.RunRequest{
				Mode:      mode,
				Config:    makeTestConfig(2),
				Store:     store,
				DLQ:       &syncDLQInspector{},
				Telemetry: reporter,
			})
			if !errors.Is(err, errPair0) {
				t.Fatalf("Run() error = %v, want errors.Is(errPair0)", err)
			}
			if errors.Is(err, context.Canceled) {
				t.Fatalf("Run() error = %v, must not wrap context.Canceled", err)
			}
			if res.FinalPhase != telemetry.PhaseFailed {
				t.Fatalf("res.FinalPhase = %q, want %q", res.FinalPhase, telemetry.PhaseFailed)
			}
			if res.Pairs[0].Status != "" || !errors.Is(res.Pairs[0].Err, errPair0) {
				t.Fatalf("res.Pairs[0] = %+v, want failed with errPair0", res.Pairs[0])
			}
			wantPair1 := pipeline.PairResult{PairIndex: 1, Epoch: 1, Status: phase.Interrupted}
			if diff := cmp.Diff(wantPair1, res.Pairs[1]); diff != "" {
				t.Fatalf("res.Pairs[1] mismatch (-want +got):\n%s", diff)
			}
			drainCalls, afterFinalize := reporter.drainStats()
			if drainCalls != 0 || afterFinalize != 0 {
				t.Fatalf("drain stats = (calls=%d, afterFinalize=%d), want (0, 0)", drainCalls, afterFinalize)
			}
		})
	}

	t.Run("bounded mode lets siblings finish uncanceled and joins errors in ascending PairIndex order", func(t *testing.T) {
		t.Parallel()

		errPair0 := errors.New("bounded-err-pair-0")
		errPair2 := errors.New("bounded-err-pair-2")
		store, _ := openTestStore(t, false)
		reporter := newRecordingReporter(3)
		pair2Failed := make(chan struct{})
		bothFailed := make(chan struct{})
		var pair2Once, bothOnce sync.Once
		reporter.onRecordFailure = func(count int) {
			if count == 1 {
				pair2Once.Do(func() { close(pair2Failed) })
			}
			if count == 2 {
				bothOnce.Do(func() { close(bothFailed) })
			}
		}

		var pair1CtxErr error
		runner := pipeline.NewRunner(pipeline.PhaseRegistry{
			phase.IDPreflight: &stubPhase{name: "preflight"},
			phase.IDBackfill: &funcPhase{
				name: "backfill",
				run: func(runCtx context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
					switch env.PairIndex {
					case 2:
						return phase.PhaseResult{}, errPair2
					case 0:
						select {
						case <-pair2Failed:
						case <-runCtx.Done():
							return phase.PhaseResult{}, runCtx.Err()
						}
						return phase.PhaseResult{}, errPair0
					default:
						select {
						case <-bothFailed:
						case <-runCtx.Done():
							return phase.PhaseResult{}, runCtx.Err()
						}
						pair1CtxErr = runCtx.Err()
						return phase.PhaseResult{Status: phase.Completed}, nil
					}
				},
			},
		})

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		res, err := runner.Run(ctx, pipeline.RunRequest{
			Mode:      config.ModeBackfillOnly,
			Config:    makeTestConfig(3),
			Store:     store,
			Telemetry: reporter,
		})
		if !errors.Is(err, errPair0) || !errors.Is(err, errPair2) {
			t.Fatalf("Run() error = %v, want both errPair0 and errPair2", err)
		}
		idx0 := strings.Index(err.Error(), errPair0.Error())
		idx2 := strings.Index(err.Error(), errPair2.Error())
		if idx0 < 0 || idx2 < 0 || idx0 >= idx2 {
			t.Fatalf("Run() error order = %q, want %q before %q", err.Error(), errPair0.Error(), errPair2.Error())
		}
		if res.FinalPhase != telemetry.PhaseFailed {
			t.Fatalf("res.FinalPhase = %q, want %q", res.FinalPhase, telemetry.PhaseFailed)
		}
		if pair1CtxErr != nil {
			t.Fatalf("pair 1 runCtx.Err() = %v, want nil", pair1CtxErr)
		}
		if !errors.Is(res.Pairs[0].Err, errPair0) {
			t.Fatalf("res.Pairs[0].Err = %v, want errPair0", res.Pairs[0].Err)
		}
		wantPair1 := pipeline.PairResult{PairIndex: 1, Epoch: 1, Status: phase.Completed}
		if diff := cmp.Diff(wantPair1, res.Pairs[1]); diff != "" {
			t.Fatalf("res.Pairs[1] mismatch (-want +got):\n%s", diff)
		}
		if !errors.Is(res.Pairs[2].Err, errPair2) {
			t.Fatalf("res.Pairs[2].Err = %v, want errPair2", res.Pairs[2].Err)
		}
		drainCalls, _ := reporter.drainStats()
		if drainCalls != 0 {
			t.Fatalf("MarkDraining calls = %d, want 0", drainCalls)
		}
	})
}

func TestRunner_Run_SharedRunnerConcurrentInvocations(t *testing.T) {
	t.Parallel()

	barrier := newPairBarrier(2)
	runner := pipeline.NewRunner(pipeline.PhaseRegistry{
		phase.IDPreflight:    &stubPhase{name: "preflight"},
		phase.IDCaptureToken: &stubPhase{name: "capture-token"},
		phase.IDBackfill: &funcPhase{
			name: "backfill",
			run: func(ctx context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
				if err := barrier.wait(ctx); err != nil {
					return phase.PhaseResult{}, err
				}
				return phase.PhaseResult{Status: phase.Completed}, nil
			},
		},
		phase.IDStreamingCDC: &stubPhase{name: "streaming-cdc"},
	})

	storeA, _ := openTestStore(t, false)
	storeB, _ := openTestStore(t, false)
	stores := []*state.StateStore{storeA, storeB}
	results := make([]pipeline.RunResult, 2)
	errs := make([]error, 2)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	for i := range 2 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = runner.Run(ctx, pipeline.RunRequest{
				Mode:      config.ModeBackfillAndCDC,
				Config:    makeTestConfig(1),
				Store:     stores[idx],
				DLQ:       &syncDLQInspector{},
				Telemetry: telemetry.NewRunTracker(1),
			})
		}(i)
	}
	wg.Wait()

	want := pipeline.RunResult{
		Status:     phase.Completed,
		FinalPhase: telemetry.PhaseDone,
		Pairs:      []pipeline.PairResult{{PairIndex: 0, Epoch: 1, Status: phase.Completed}},
	}
	for i := range 2 {
		if errs[i] != nil {
			t.Fatalf("run %d error = %v, want nil", i, errs[i])
		}
		if diff := cmp.Diff(want, results[i]); diff != "" {
			t.Fatalf("run %d result mismatch (-want +got):\n%s", i, diff)
		}
	}
}
