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

type recordingReporter struct {
	*telemetry.RunTracker

	mu                        sync.Mutex
	markDrainingCalls         int
	markDrainingAfterFinalize int
	failureCalls              int
	finalizeStarted           bool
	phases                    []telemetry.Phase
	pairPhases                map[int][]telemetry.Phase
	pairMarkDrainingCalls     map[int]int
	clearedPairs              []int
	onMarkDraining            func()
	onRecordFailure           func(count int)
	onPairFinalize            func(pairIndex int, state telemetry.ProcessState)
}

type recordingPairReporter struct {
	parent    *recordingReporter
	pairIndex int
	inner     telemetry.PairReporter
}

var (
	_ telemetry.Reporter     = (*recordingReporter)(nil)
	_ telemetry.PairReporter = (*recordingPairReporter)(nil)
)

func newRecordingReporter(pairCount int) *recordingReporter {
	return &recordingReporter{RunTracker: telemetry.NewRunTracker(pairCount)}
}

func (r *recordingReporter) SetPhase(p telemetry.Phase) {
	r.mu.Lock()
	if p != "" {
		r.phases = append(r.phases, p)
	}
	r.mu.Unlock()
	r.RunTracker.SetPhase(p)
}

func (r *recordingReporter) Pair(pairIndex int) telemetry.PairReporter {
	return &recordingPairReporter{
		parent:    r,
		pairIndex: pairIndex,
		inner:     r.RunTracker.Pair(pairIndex),
	}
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

func (r *recordingReporter) FinalizeProcessState(candidate telemetry.ProcessState) telemetry.ProcessState {
	r.mu.Lock()
	r.finalizeStarted = true
	r.mu.Unlock()
	return r.RunTracker.FinalizeProcessState(candidate)
}

func (r *recordingReporter) drainStats() (calls, afterFinalize int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.markDrainingCalls, r.markDrainingAfterFinalize
}

func (r *recordingReporter) totalPairDrainCalls() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	total := 0
	for _, c := range r.pairMarkDrainingCalls {
		total += c
	}
	return total
}

func (r *recordingReporter) recordedPhases() []telemetry.Phase {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.phases) == 0 {
		return nil
	}
	out := make([]telemetry.Phase, len(r.phases))
	copy(out, r.phases)
	return out
}

func (r *recordingReporter) recordedPairPhases(pairIndex int) []telemetry.Phase {
	r.mu.Lock()
	defer r.mu.Unlock()
	src := r.pairPhases[pairIndex]
	if len(src) == 0 {
		return nil
	}
	out := make([]telemetry.Phase, len(src))
	copy(out, src)
	return out
}

func (r *recordingReporter) recordedClearedPairs() []int {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.clearedPairs) == 0 {
		return nil
	}
	out := make([]int, len(r.clearedPairs))
	copy(out, r.clearedPairs)
	return out
}

func (p *recordingPairReporter) MarkRunning() {
	p.inner.MarkRunning()
}

func (p *recordingPairReporter) SetPhase(phase telemetry.Phase) {
	p.parent.mu.Lock()
	if phase != "" {
		if p.parent.pairPhases == nil {
			p.parent.pairPhases = make(map[int][]telemetry.Phase)
		}
		p.parent.pairPhases[p.pairIndex] = append(p.parent.pairPhases[p.pairIndex], phase)
	}
	p.parent.mu.Unlock()
	p.inner.SetPhase(phase)
}

func (p *recordingPairReporter) RegisterSource(phase telemetry.Phase, source telemetry.PairCounterSource) {
	p.inner.RegisterSource(phase, source)
}

func (p *recordingPairReporter) ClearSources() {
	p.parent.mu.Lock()
	p.parent.clearedPairs = append(p.parent.clearedPairs, p.pairIndex)
	p.parent.mu.Unlock()
	p.inner.ClearSources()
}

func (p *recordingPairReporter) MarkDraining() {
	p.parent.mu.Lock()
	if p.parent.pairMarkDrainingCalls == nil {
		p.parent.pairMarkDrainingCalls = make(map[int]int)
	}
	p.parent.pairMarkDrainingCalls[p.pairIndex]++
	p.parent.mu.Unlock()
	p.inner.MarkDraining()
}

func (p *recordingPairReporter) RecordFailure() {
	p.inner.RecordFailure()
}

func (p *recordingPairReporter) FinalizeProcessState(candidate telemetry.ProcessState) telemetry.ProcessState {
	res := p.inner.FinalizeProcessState(candidate)
	p.parent.mu.Lock()
	hook := p.parent.onPairFinalize
	p.parent.mu.Unlock()
	if hook != nil {
		hook(p.pairIndex, res)
	}
	return res
}

func (p *recordingPairReporter) ProcessState() telemetry.ProcessState {
	return p.inner.ProcessState()
}

func (p *recordingPairReporter) Phase() telemetry.Phase {
	return p.inner.Phase()
}

type nilPairReporter struct {
	telemetry.NoopReporter
}

func (nilPairReporter) Pair(int) telemetry.PairReporter {
	return nil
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

func baseRunRequest(mode config.Mode, store *state.StateStore) pipeline.RunRequest {
	req := pipeline.RunRequest{
		Mode:   mode,
		Config: makeTestConfig(1),
		Store:  store,
		DryRun: store.IsReadOnly(),
	}
	if !store.IsReadOnly() {
		req.DLQ = &fakeDLQInspector{}
	}
	return req
}

func mustPairManifest(t *testing.T, store *state.StateStore, pairIndex int) state.PairManifest {
	t.Helper()
	pm, ok := store.PairManifest(pairIndex)
	if !ok {
		t.Fatalf("PairManifest(%d) missing", pairIndex)
	}
	return pm
}

func assertDrained(t *testing.T, r *recordingReporter, wantDraining bool) {
	t.Helper()
	drainCalls, afterFinalize := r.drainStats()
	if afterFinalize != 0 {
		t.Fatalf("markDrainingAfterFinalize = %d, want 0", afterFinalize)
	}
	if wantDraining && drainCalls == 0 {
		t.Fatal("MarkDraining calls = 0, want >= 1")
	}
	if !wantDraining && (drainCalls != 0 || r.totalPairDrainCalls() != 0) {
		t.Fatalf("MarkDraining calls = (run=%d, pairs=%d), want (0, 0)", drainCalls, r.totalPairDrainCalls())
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

			var (
				mu   sync.Mutex
				seen []invocation
			)
			record := func(id phase.ID) phase.Phase {
				return newFuncPhase(string(id), func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
					mu.Lock()
					seen = append(seen, invocation{
						id:              id,
						pairIndex:       env.PairIndex,
						epoch:           env.Epoch,
						allowEpochReset: env.AllowEpochReset,
					})
					mu.Unlock()
					return phase.PhaseResult{Status: phase.Completed}, nil
				})
			}

			runner := pipeline.NewRunner(pipeline.PhaseRegistry{
				phase.IDPreflight:    record(phase.IDPreflight),
				phase.IDCaptureToken: record(phase.IDCaptureToken),
				phase.IDBackfill:     record(phase.IDBackfill),
				phase.IDRetryDLQ:     record(phase.IDRetryDLQ),
				phase.IDStreamingCDC: record(phase.IDStreamingCDC),
			})

			req := baseRunRequest(tc.mode, store)
			req.Telemetry = tracker
			res, err := runner.Run(context.Background(), req)
			if err != nil {
				t.Fatalf("Run(%q) error = %v, want nil", tc.mode, err)
			}
			wantRes := pipeline.RunResult{
				Status:            phase.Completed,
				FinalProcessState: telemetry.ProcessStateDone,
				Pairs: []pipeline.PairResult{
					{PairIndex: 0, Epoch: 1, EpochResets: 0, Status: phase.Completed},
				},
			}
			if diff := cmp.Diff(wantRes, res); diff != "" {
				t.Fatalf("Run(%q) result mismatch (-want +got):\n%s", tc.mode, diff)
			}
			if got := tracker.ProcessState(); got != telemetry.ProcessStateDone {
				t.Fatalf("tracker.ProcessState() = %q, want %q", got, telemetry.ProcessStateDone)
			}
			if got := tracker.Phase(); got != "" {
				t.Fatalf("tracker.Phase() = %q, want %q", got, "")
			}
			if diff := cmp.Diff(tc.wantOrder, seen, cmp.AllowUnexported(invocation{})); diff != "" {
				t.Fatalf("Run(%q) execution order mismatch (-want +got):\n%s", tc.mode, diff)
			}

			pm := mustPairManifest(t, store, 0)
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

	cases := []struct {
		name      string
		readOnly  bool
		mutate    func(runner **pipeline.Runner, ctx *context.Context, req *pipeline.RunRequest, sentinel phase.Phase)
		wantError string
	}{
		{
			name: "nil runner",
			mutate: func(runner **pipeline.Runner, _ *context.Context, _ *pipeline.RunRequest, _ phase.Phase) {
				*runner = nil
			},
			wantError: "pipeline runner is nil",
		},
		{
			name: "nil context",
			mutate: func(_ **pipeline.Runner, ctx *context.Context, _ *pipeline.RunRequest, _ phase.Phase) {
				*ctx = nil
			},
			wantError: "pipeline context is nil",
		},
		{
			name: "nil store",
			mutate: func(_ **pipeline.Runner, _ *context.Context, req *pipeline.RunRequest, _ phase.Phase) {
				req.Store = nil
			},
			wantError: "state store is required",
		},
		{
			name:     "dry-run with writable store",
			readOnly: false,
			mutate: func(_ **pipeline.Runner, _ *context.Context, req *pipeline.RunRequest, _ phase.Phase) {
				req.DryRun = true
			},
			wantError: "dry-run mode requires a read-only state store",
		},
		{
			name:     "non-dry-run with read-only store",
			readOnly: true,
			mutate: func(_ **pipeline.Runner, _ *context.Context, req *pipeline.RunRequest, _ phase.Phase) {
				req.DryRun = false
			},
			wantError: "non-dry-run mode requires a writable state store",
		},
		{
			name: "nil config",
			mutate: func(_ **pipeline.Runner, _ *context.Context, req *pipeline.RunRequest, _ phase.Phase) {
				req.Config = nil
			},
			wantError: "config is required",
		},
		{
			name: "empty database pairs",
			mutate: func(_ **pipeline.Runner, _ *context.Context, req *pipeline.RunRequest, _ phase.Phase) {
				req.Config = &config.Config{}
			},
			wantError: "config must define at least one database pair",
		},
		{
			name: "negative recovery epoch retry budget",
			mutate: func(_ **pipeline.Runner, _ *context.Context, req *pipeline.RunRequest, _ phase.Phase) {
				req.RecoveryEpochRetryBudget = intPtr(-1)
			},
			wantError: "invalid recovery epoch retry budget -1: must be >= 0",
		},
		{
			name: "unsupported mode",
			mutate: func(runner **pipeline.Runner, _ *context.Context, req *pipeline.RunRequest, sentinel phase.Phase) {
				*runner = pipeline.NewRunner(pipeline.PhaseRegistry{phase.IDPreflight: sentinel})
				req.Mode = config.Mode("unknown-mode")
			},
			wantError: `unsupported pipeline mode "unknown-mode"`,
		},
		{
			name: "missing required phase",
			mutate: func(runner **pipeline.Runner, _ *context.Context, _ *pipeline.RunRequest, sentinel phase.Phase) {
				*runner = pipeline.NewRunner(pipeline.PhaseRegistry{phase.IDPreflight: sentinel})
			},
			wantError: `missing required phase(s) for preset "backfill-only": backfill`,
		},
		{
			name: "missing retry-dlq when auto-retry active on writable run",
			mutate: func(runner **pipeline.Runner, _ *context.Context, req *pipeline.RunRequest, sentinel phase.Phase) {
				reg := stubRegistry(phase.IDCaptureToken, phase.IDBackfill, phase.IDStreamingCDC)
				reg[phase.IDPreflight] = sentinel
				*runner = pipeline.NewRunner(reg)
				req.Mode = config.ModeBackfillAndCDC
				req.AutoRetryBackfillDLQ = true
			},
			wantError: `missing required phase(s) for preset "backfill-and-cdc": retry-dlq`,
		},
		{
			name: "nil registry entry",
			mutate: func(runner **pipeline.Runner, _ *context.Context, _ *pipeline.RunRequest, sentinel phase.Phase) {
				*runner = pipeline.NewRunner(pipeline.PhaseRegistry{
					phase.IDPreflight: sentinel,
					phase.IDBackfill:  nil,
				})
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
			sentinel := countingPhase("sentinel", &calls)
			runner := pipeline.NewRunner(pipeline.PhaseRegistry{
				phase.IDPreflight: sentinel,
				phase.IDBackfill:  sentinel,
			})
			ctx := context.Background()
			req := baseRunRequest(config.ModeBackfillOnly, store)
			req.Telemetry = tracker
			req.DLQ = nil
			tc.mutate(&runner, &ctx, &req, sentinel)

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
			if got := tracker.ProcessState(); got != telemetry.ProcessStateInitializing {
				t.Fatalf("tracker.ProcessState() = %q, want %q", got, telemetry.ProcessStateInitializing)
			}
			if got := tracker.Phase(); got != "" {
				t.Fatalf("tracker.Phase() = %q, want %q", got, "")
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

		dlq := &fakeDLQInspector{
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

		reg := stubRegistry(phase.IDCaptureToken, phase.IDStreamingCDC)
		reg[phase.IDPreflight] = newFuncPhase("preflight", func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
			assertPathAbsent(t, filepath.Join(stateDir, state.ManifestFileName))
			assertPathAbsent(t, filepath.Join(stateDir, "pairs"))
			cfg.DatabasePairs[0].Source.Database = "mutated_src_0"
			cfg.DatabasePairs[1].Source.Database = "mutated_src_1"
			cdcTS.T = 999
			cdcTS.I = 99
			return phase.PhaseResult{Status: phase.Completed}, nil
		})
		reg[phase.IDBackfill] = newFuncPhase("backfill", func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
			mu.Lock()
			seenDBs[env.PairIndex] = env.Pair.Source.Database
			if env.CDCStartTimestamp != nil {
				seenTS[env.PairIndex] = *env.CDCStartTimestamp
			}
			seenWorkDir[env.PairIndex] = env.WorkDir
			mu.Unlock()
			return phase.PhaseResult{Status: phase.Completed}, nil
		})
		reg[phase.IDRetryDLQ] = newFuncPhase("retry-dlq", func(runCtx context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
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
		})

		runner := pipeline.NewRunner(reg)
		reg[phase.IDBackfill] = staticPhase("mutated-backfill", phase.PhaseResult{}, errors.New("mutated registry entry must not execute"))

		req := baseRunRequest(config.ModeBackfillAndCDC, store)
		req.Config = cfg
		req.DLQ = dlq
		req.WorkDir = "/synthetic/workdir"
		req.AutoRetryBackfillDLQ = true
		req.CDCStartTimestamp = cdcTS
		res, err := runner.Run(context.Background(), req)
		if err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if res.Status != phase.Completed || res.FinalProcessState != telemetry.ProcessStateDone {
			t.Fatalf("Run() = (%q, %q), want (%q, %q)", res.Status, res.FinalProcessState, phase.Completed, telemetry.ProcessStateDone)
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
			runner := newStubRunner(pipeline.PhaseRegistry{
				phase.IDBackfill: newFuncPhase("backfill", func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
					got = env.ShutdownTimeout
					return phase.PhaseResult{Status: phase.Completed}, nil
				}),
			})

			req := baseRunRequest(config.ModeBackfillOnly, store)
			req.ShutdownTimeout = tc.input
			if _, err := runner.Run(context.Background(), req); err != nil {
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
		{name: "custom reporter returning nil pair", reporter: nilPairReporter{}, log: nil},
	}
	for _, tc := range collaboratorCases {
		t.Run("optional collaborators/"+tc.name, func(t *testing.T) {
			t.Parallel()

			store, _ := openTestStore(t, false)
			var hasTelemetry, hasPairReporter, hasLogger bool
			runner := newStubRunner(pipeline.PhaseRegistry{
				phase.IDBackfill: newFuncPhase("backfill", func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
					hasTelemetry = env.Telemetry != nil
					hasPairReporter = env.PairReporter() != nil
					hasLogger = env.Log != nil && env.Log.Logger != nil
					env.Telemetry.SetPhase(telemetry.PhaseBackfill)
					env.PairReporter().SetPhase(telemetry.PhaseBackfill)
					env.PairReporter().RegisterSource(telemetry.PhaseBackfill, telemetry.PairCounterFunc(func() telemetry.PairCounters {
						return telemetry.PairCounters{}
					}))
					env.Log.Info("discarded test message")
					return phase.PhaseResult{Status: phase.Completed}, nil
				}),
			})

			req := baseRunRequest(config.ModeBackfillOnly, store)
			req.Telemetry = tc.reporter
			req.Log = tc.log
			res, err := runner.Run(context.Background(), req)
			if err != nil {
				t.Fatalf("Run() error = %v, want nil", err)
			}
			if res.Status != phase.Completed || res.FinalProcessState != telemetry.ProcessStateDone {
				t.Fatalf("Run() = (%q, %q), want (%q, %q)", res.Status, res.FinalProcessState, phase.Completed, telemetry.ProcessStateDone)
			}
			if !hasTelemetry || !hasPairReporter || !hasLogger {
				t.Fatalf("env collaborators = (telemetry=%v, pairReporter=%v, logger=%v), want (true, true, true)",
					hasTelemetry, hasPairReporter, hasLogger)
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
		wantFinal     telemetry.ProcessState
		wantRunPhase  telemetry.Phase
		wantErr       bool
		wantErrTarget error
		wantPairCalls int32
		wantDraining  bool
	}{
		{
			name:          "error fails run without launching pairs",
			runErr:        errBoom,
			wantFinal:     telemetry.ProcessStateFailed,
			wantRunPhase:  telemetry.PhasePreflight,
			wantErr:       true,
			wantErrTarget: errBoom,
			wantPairCalls: 0,
		},
		{
			name:          "skipped proceeds to pair execution",
			result:        phase.PhaseResult{Status: phase.Skipped, Reason: "not needed"},
			wantStatus:    phase.Completed,
			wantFinal:     telemetry.ProcessStateDone,
			wantRunPhase:  "",
			wantPairCalls: 1,
		},
		{
			name:          "interrupted marks draining and exits cleanly",
			result:        phase.PhaseResult{Status: phase.Interrupted},
			wantStatus:    phase.Interrupted,
			wantFinal:     telemetry.ProcessStateInterrupted,
			wantRunPhase:  telemetry.PhasePreflight,
			wantPairCalls: 0,
			wantDraining:  true,
		},
		{
			name:          "reset recovery epoch signal returns ErrEpochResetNotAllowed",
			result:        phase.PhaseResult{Signal: phase.SignalResetRecoveryEpoch},
			wantFinal:     telemetry.ProcessStateFailed,
			wantRunPhase:  telemetry.PhasePreflight,
			wantErr:       true,
			wantErrTarget: pipeline.ErrEpochResetNotAllowed,
			wantPairCalls: 0,
		},
		{
			name:          "unknown signal fails run",
			result:        phase.PhaseResult{Status: phase.Completed, Signal: phase.Signal("unknown_signal")},
			wantFinal:     telemetry.ProcessStateFailed,
			wantRunPhase:  telemetry.PhasePreflight,
			wantErr:       true,
			wantPairCalls: 0,
		},
		{
			name:          "unknown status fails run",
			result:        phase.PhaseResult{Status: phase.Status("bogus")},
			wantFinal:     telemetry.ProcessStateFailed,
			wantRunPhase:  telemetry.PhasePreflight,
			wantErr:       true,
			wantPairCalls: 0,
		},
		{
			name:          "empty status fails run",
			result:        phase.PhaseResult{},
			wantFinal:     telemetry.ProcessStateFailed,
			wantRunPhase:  telemetry.PhasePreflight,
			wantErr:       true,
			wantPairCalls: 0,
		},
		{
			name:          "negative failed count fails run",
			result:        phase.PhaseResult{Status: phase.Completed, FailedCount: -1},
			wantFinal:     telemetry.ProcessStateFailed,
			wantRunPhase:  telemetry.PhasePreflight,
			wantErr:       true,
			wantPairCalls: 0,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			store, _ := openTestStore(t, false)
			reporter := newRecordingReporter(1)
			var (
				pairCalls           atomic.Int32
				runStateBeforePairs telemetry.ProcessState
				runPhaseBeforePairs telemetry.Phase
			)
			runner := newStubRunner(pipeline.PhaseRegistry{
				phase.IDPreflight: staticPhase("preflight", tc.result, tc.runErr),
				phase.IDBackfill: newFuncPhase("backfill", func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
					pairCalls.Add(1)
					runStateBeforePairs = env.Telemetry.ProcessState()
					runPhaseBeforePairs = env.Telemetry.Phase()
					return phase.PhaseResult{Status: phase.Completed}, nil
				}),
			})

			req := baseRunRequest(config.ModeBackfillOnly, store)
			req.Telemetry = reporter
			res, err := runner.Run(context.Background(), req)
			if (err != nil) != tc.wantErr {
				t.Fatalf("Run() error = %v, wantErr = %v", err, tc.wantErr)
			}
			if tc.wantErrTarget != nil && !errors.Is(err, tc.wantErrTarget) {
				t.Fatalf("Run() error = %v, want errors.Is(%v)", err, tc.wantErrTarget)
			}
			if res.Status != tc.wantStatus {
				t.Fatalf("res.Status = %q, want %q", res.Status, tc.wantStatus)
			}
			if res.FinalProcessState != tc.wantFinal {
				t.Fatalf("res.FinalProcessState = %q, want %q", res.FinalProcessState, tc.wantFinal)
			}
			if reporter.ProcessState() != tc.wantFinal || reporter.Phase() != tc.wantRunPhase {
				t.Fatalf("reporter = (%q, %q), want (%q, %q)", reporter.ProcessState(), reporter.Phase(), tc.wantFinal, tc.wantRunPhase)
			}
			if tc.wantPairCalls == 0 {
				if res.Pairs != nil {
					t.Fatalf("res.Pairs = %+v, want nil", res.Pairs)
				}
				if reporter.Pair(0).ProcessState() != telemetry.ProcessStateInitializing || reporter.Pair(0).Phase() != "" {
					t.Fatalf("unstarted pair 0 = (%q, %q), want (%q, %q)",
						reporter.Pair(0).ProcessState(), reporter.Pair(0).Phase(), telemetry.ProcessStateInitializing, "")
				}
			}
			if got := pairCalls.Load(); got != tc.wantPairCalls {
				t.Fatalf("pair phase calls = %d, want %d", got, tc.wantPairCalls)
			}
			if tc.wantPairCalls > 0 {
				if runStateBeforePairs != telemetry.ProcessStateRunning || runPhaseBeforePairs != "" {
					t.Fatalf("run state before pairs = (%q, %q), want (%q, %q)",
						runStateBeforePairs, runPhaseBeforePairs, telemetry.ProcessStateRunning, "")
				}
			}
			assertDrained(t, reporter, tc.wantDraining)
		})
	}

	t.Run("parent cancel during preflight drains then releases unstarted pair to initializing", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		reporter := newRecordingReporter(1)
		drainingSeen := make(chan struct{})
		var drainingOnce sync.Once
		reporter.onMarkDraining = func() {
			drainingOnce.Do(func() { close(drainingSeen) })
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		var (
			pairCalls             atomic.Int32
			snapshotWhileDraining telemetry.RawCounters
		)
		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDPreflight: newFuncPhase("preflight", func(runCtx context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				cancel()
				<-runCtx.Done()
				<-drainingSeen
				snapshotWhileDraining = env.Telemetry.CollectRawCounters()
				return phase.PhaseResult{}, runCtx.Err()
			}),
			phase.IDBackfill: countingPhase("backfill", &pairCalls),
		})

		req := baseRunRequest(config.ModeBackfillOnly, store)
		req.Telemetry = reporter
		res, err := runner.Run(ctx, req)
		if err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if res.Status != phase.Interrupted || res.FinalProcessState != telemetry.ProcessStateInterrupted {
			t.Fatalf("Run() = (%q, %q), want (%q, %q)", res.Status, res.FinalProcessState, phase.Interrupted, telemetry.ProcessStateInterrupted)
		}
		if res.Pairs != nil {
			t.Fatalf("res.Pairs = %+v, want nil", res.Pairs)
		}
		if got := pairCalls.Load(); got != 0 {
			t.Fatalf("pair phase calls = %d, want 0", got)
		}
		if snapshotWhileDraining.ProcessState != telemetry.ProcessStateDraining || snapshotWhileDraining.Phase != telemetry.PhasePreflight {
			t.Fatalf("draining run snapshot = (%q, %q), want (%q, %q)",
				snapshotWhileDraining.ProcessState, snapshotWhileDraining.Phase, telemetry.ProcessStateDraining, telemetry.PhasePreflight)
		}
		if len(snapshotWhileDraining.Pairs) != 1 {
			t.Fatalf("len(draining snapshot Pairs) = %d, want 1", len(snapshotWhileDraining.Pairs))
		}
		if snapshotWhileDraining.Pairs[0].ProcessState != telemetry.ProcessStateDraining || snapshotWhileDraining.Pairs[0].Phase != "" {
			t.Fatalf("draining unstarted pair 0 snapshot = (%q, %q), want (%q, %q)",
				snapshotWhileDraining.Pairs[0].ProcessState, snapshotWhileDraining.Pairs[0].Phase, telemetry.ProcessStateDraining, "")
		}
		if reporter.ProcessState() != telemetry.ProcessStateInterrupted || reporter.Phase() != telemetry.PhasePreflight {
			t.Fatalf("final run telemetry = (%q, %q), want (%q, %q)",
				reporter.ProcessState(), reporter.Phase(), telemetry.ProcessStateInterrupted, telemetry.PhasePreflight)
		}
		if reporter.Pair(0).ProcessState() != telemetry.ProcessStateInitializing || reporter.Pair(0).Phase() != "" {
			t.Fatalf("final unstarted pair 0 telemetry = (%q, %q), want (%q, %q)",
				reporter.Pair(0).ProcessState(), reporter.Pair(0).Phase(), telemetry.ProcessStateInitializing, "")
		}
		assertDrained(t, reporter, true)
	})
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

			reg := stubRegistry(phase.IDPreflight, phase.IDCaptureToken, phase.IDBackfill, phase.IDRetryDLQ, phase.IDStreamingCDC)
			reg[tc.barrierStep] = newFuncPhase(string(tc.barrierStep), func(ctx context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
				if err := barrier.wait(ctx); err != nil {
					return phase.PhaseResult{}, err
				}
				return phase.PhaseResult{Status: phase.Completed}, nil
			})

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			req := baseRunRequest(tc.mode, store)
			req.Config = makeTestConfig(pairCount)
			req.Telemetry = tracker
			res, err := pipeline.NewRunner(reg).Run(ctx, req)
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

		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDCaptureToken: countingPhase("capture-token", &captureCalls),
		})

		if _, err := runner.Run(context.Background(), baseRunRequest(config.ModeBackfillAndCDC, store)); err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if got := captureCalls.Load(); got != 0 {
			t.Fatalf("capture-token calls = %d, want 0", got)
		}
		pm := mustPairManifest(t, store, 0)
		if got := pm.Steps["capture-token"].State; got != state.StepSkipped {
			t.Fatalf("capture-token state = %q, want %q", got, state.StepSkipped)
		}
	})

	t.Run("capture-resume-token executes even when valid token exists", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		seedValidResumeToken(t, store, 0, "synthetic-token-1")
		var captureCalls atomic.Int32

		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDCaptureToken: countingPhase("capture-token", &captureCalls),
		})

		if _, err := runner.Run(context.Background(), baseRunRequest(config.ModeCaptureResumeToken, store)); err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if got := captureCalls.Load(); got != 1 {
			t.Fatalf("capture-token calls = %d, want 1", got)
		}
		pm := mustPairManifest(t, store, 0)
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

		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDCaptureToken: countingPhase("capture-token", &captureCalls),
		})

		res, err := runner.Run(context.Background(), baseRunRequest(config.ModeBackfillAndCDC, store))
		if err == nil {
			t.Fatal("Run() error = nil, want corrupt checkpoint error")
		}
		if res.FinalProcessState != telemetry.ProcessStateFailed {
			t.Fatalf("res.FinalProcessState = %q, want %q", res.FinalProcessState, telemetry.ProcessStateFailed)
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
			runner := newStubRunner(pipeline.PhaseRegistry{
				phase.IDBackfill: staticPhase("backfill", tc.phaseResult, nil),
			})

			res, err := runner.Run(context.Background(), baseRunRequest(config.ModeBackfillOnly, store))
			if err != nil {
				t.Fatalf("Run() error = %v, want nil", err)
			}
			if res.Pairs[0].Status != phase.Completed {
				t.Fatalf("res.Pairs[0].Status = %q, want %q", res.Pairs[0].Status, phase.Completed)
			}
			pm := mustPairManifest(t, store, 0)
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
			beforePM := mustPairManifest(t, store, 0)
			wantRec := beforePM.Steps["backfill"]

			var captureCalls, backfillCalls atomic.Int32
			runner := newStubRunner(pipeline.PhaseRegistry{
				phase.IDCaptureToken: newFuncPhase("capture-token", func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
					captureCalls.Add(1)
					if err := commitValidResumeToken(store, 0, "unexpected-fresh-token"); err != nil {
						return phase.PhaseResult{}, err
					}
					return phase.PhaseResult{Status: phase.Completed}, nil
				}),
				phase.IDBackfill: countingPhase("backfill", &backfillCalls),
			})

			res, err := runner.Run(context.Background(), baseRunRequest(config.ModeBackfillAndCDC, store))
			if err != nil {
				t.Fatalf("Run() error = %v, want nil", err)
			}
			if res.Status != phase.Completed {
				t.Fatalf("res.Status = %q, want %q", res.Status, phase.Completed)
			}
			if captureCalls.Load() != 0 || backfillCalls.Load() != 0 {
				t.Fatalf("calls = (capture=%d, backfill=%d), want (0, 0)", captureCalls.Load(), backfillCalls.Load())
			}
			afterPM := mustPairManifest(t, store, 0)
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
			runner := newStubRunner(pipeline.PhaseRegistry{
				phase.IDCaptureToken: newFuncPhase("capture-token", func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
					captureCalls.Add(1)
					if err := commitValidResumeToken(store, 0, "post-backfill-token"); err != nil {
						return phase.PhaseResult{}, err
					}
					return phase.PhaseResult{Status: phase.Completed}, nil
				}),
				phase.IDBackfill: countingPhase("backfill", &backfillCalls),
			})

			res, err := runner.Run(context.Background(), baseRunRequest(config.ModeBackfillAndCDC, store))
			if !errors.Is(err, pipeline.ErrInvalidResumeState) {
				t.Fatalf("Run() error = %v, want errors.Is(ErrInvalidResumeState)", err)
			}
			if res.FinalProcessState != telemetry.ProcessStateFailed {
				t.Fatalf("res.FinalProcessState = %q, want %q", res.FinalProcessState, telemetry.ProcessStateFailed)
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
		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDCaptureToken: countingPhase("capture-token", &captureCalls),
			phase.IDBackfill:     countingPhase("backfill", &backfillCalls),
		})

		res, err := runner.Run(context.Background(), baseRunRequest(config.ModeBackfillAndCDC, store))
		if err == nil {
			t.Fatal("Run() error = nil, want corrupt checkpoint error")
		}
		if errors.Is(err, pipeline.ErrInvalidResumeState) {
			t.Fatalf("Run() error = %v, must not wrap ErrInvalidResumeState", err)
		}
		if res.FinalProcessState != telemetry.ProcessStateFailed {
			t.Fatalf("res.FinalProcessState = %q, want %q", res.FinalProcessState, telemetry.ProcessStateFailed)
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
		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDBackfill: countingPhase("backfill", &backfillCalls),
		})

		if _, err := runner.Run(context.Background(), baseRunRequest(config.ModeBackfillAndCDC, store)); err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if got := backfillCalls.Load(); got != 1 {
			t.Fatalf("backfill calls = %d, want 1", got)
		}
		pm := mustPairManifest(t, store, 0)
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
		dlq := &fakeDLQInspector{}
		runner := newStubRunner(nil)

		req := baseRunRequest(config.ModeBackfillAndCDC, store)
		req.DLQ = dlq
		req.AutoRetryBackfillDLQ = false
		if _, err := runner.Run(context.Background(), req); err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if got := len(dlq.recordedCalls()); got != 1 {
			t.Fatalf("DLQ CountUnresolved calls = %d, want 1 (backfill-gate only)", got)
		}
		pm := mustPairManifest(t, store, 0)
		rec := pm.Steps["auto-retry-dlq"]
		if rec.State != state.StepSkipped || rec.Reason != "auto-retry backfill DLQ disabled" {
			t.Fatalf("auto-retry-dlq record = %+v, want skipped/disabled", rec)
		}
	})

	t.Run("enabled during dry-run skips without DLQ inspector or retry phase", func(t *testing.T) {
		t.Parallel()

		store, stateDir := openTestStore(t, true)
		runner := newStubRunner(nil)

		req := baseRunRequest(config.ModeBackfillAndCDC, store)
		req.AutoRetryBackfillDLQ = true
		res, err := runner.Run(context.Background(), req)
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
		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDRetryDLQ: countingPhase("retry-dlq", &retryCalls),
		})

		req := baseRunRequest(config.ModeBackfillAndCDC, store)
		req.AutoRetryBackfillDLQ = true
		if _, err := runner.Run(context.Background(), req); err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if got := retryCalls.Load(); got != 0 {
			t.Fatalf("retry-dlq calls = %d, want 0", got)
		}
		pm := mustPairManifest(t, store, 0)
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
		dlq := &fakeDLQInspector{
			fn: func(_ context.Context, _ int, _ string) (int64, error) {
				return remaining.Load(), nil
			},
		}
		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDRetryDLQ: newFuncPhase("retry-dlq", func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				retryCalls.Add(1)
				copied := *env.Retry
				gotRetry = &copied
				remaining.Store(0)
				return phase.PhaseResult{Status: phase.Completed}, nil
			}),
		})

		req := baseRunRequest(config.ModeBackfillAndCDC, store)
		req.DLQ = dlq
		req.AutoRetryBackfillDLQ = true
		if _, err := runner.Run(context.Background(), req); err != nil {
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
		pm := mustPairManifest(t, store, 0)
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
			name:          "inspector error",
			dlq:           &fakeDLQInspector{err: errInspector},
			wantErrTarget: errInspector,
			wantSubstring: `pair 0 step "auto-retry-dlq":`,
		},
		{
			name:          "negative unresolved count",
			dlq:           &fakeDLQInspector{count: -1},
			wantSubstring: `invalid unresolved backfill DLQ count -1: must be >= 0`,
		},
	}

	for _, tc := range failureCases {
		t.Run("fails closed on "+tc.name, func(t *testing.T) {
			t.Parallel()

			store, _ := openTestStore(t, false)
			var retryCalls atomic.Int32
			runner := newStubRunner(pipeline.PhaseRegistry{
				phase.IDRetryDLQ: countingPhase("retry-dlq", &retryCalls),
			})

			req := baseRunRequest(config.ModeBackfillAndCDC, store)
			req.DLQ = tc.dlq
			req.AutoRetryBackfillDLQ = true
			res, err := runner.Run(context.Background(), req)
			if err == nil {
				t.Fatal("Run() error = nil, want error")
			}
			if tc.wantErrTarget != nil && !errors.Is(err, tc.wantErrTarget) {
				t.Fatalf("Run() error = %v, want errors.Is(%v)", err, tc.wantErrTarget)
			}
			if !strings.Contains(err.Error(), tc.wantSubstring) {
				t.Fatalf("Run() error = %q, want substring %q", err.Error(), tc.wantSubstring)
			}
			if res.FinalProcessState != telemetry.ProcessStateFailed {
				t.Fatalf("res.FinalProcessState = %q, want %q", res.FinalProcessState, telemetry.ProcessStateFailed)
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
		wantPairPhases []telemetry.Phase
	}{
		{
			mode:           config.ModeCDCOnly,
			wantPairPhases: nil,
		},
		{
			mode: config.ModeBackfillAndCDC,
			wantPairPhases: []telemetry.Phase{
				telemetry.PhaseCaptureResumeToken,
				telemetry.PhaseBackfill,
			},
		},
	}

	for _, mc := range modes {
		gateCases := []struct {
			name            string
			dlq             phase.DLQInspector
			wantGateBlocked bool
		}{
			{
				name:            "blocks with ErrGateBlocked on unresolved count 3",
				dlq:             &fakeDLQInspector{count: 3},
				wantGateBlocked: true,
			},
			{
				name:            "fails without ErrGateBlocked when DLQ is nil",
				dlq:             nil,
				wantGateBlocked: false,
			},
		}
		for _, gc := range gateCases {
			t.Run(string(mc.mode)+"/"+gc.name, func(t *testing.T) {
				t.Parallel()

				store, _ := openTestStore(t, false)
				reporter := newRecordingReporter(1)
				var cdcCalls atomic.Int32
				runner := newStubRunner(pipeline.PhaseRegistry{
					phase.IDStreamingCDC: countingPhase("streaming-cdc", &cdcCalls),
				})

				req := baseRunRequest(mc.mode, store)
				req.DLQ = gc.dlq
				req.Telemetry = reporter
				res, err := runner.Run(context.Background(), req)
				if gc.wantGateBlocked {
					if !errors.Is(err, pipeline.ErrGateBlocked) {
						t.Fatalf("Run() error = %v, want errors.Is(ErrGateBlocked)", err)
					}
				} else {
					if err == nil {
						t.Fatal("Run() error = nil, want non-nil error")
					}
					if errors.Is(err, pipeline.ErrGateBlocked) {
						t.Fatalf("Run() error = %v, must not wrap ErrGateBlocked", err)
					}
				}
				if res.FinalProcessState != telemetry.ProcessStateFailed {
					t.Fatalf("res.FinalProcessState = %q, want %q", res.FinalProcessState, telemetry.ProcessStateFailed)
				}
				if reporter.ProcessState() != telemetry.ProcessStateFailed || reporter.Phase() != "" {
					t.Fatalf("run telemetry = (%q, %q), want (%q, %q)",
						reporter.ProcessState(), reporter.Phase(), telemetry.ProcessStateFailed, "")
				}
				if reporter.Pair(0).ProcessState() != telemetry.ProcessStateFailed || reporter.Pair(0).Phase() != "" {
					t.Fatalf("pair 0 telemetry = (%q, %q), want (%q, %q)",
						reporter.Pair(0).ProcessState(), reporter.Pair(0).Phase(), telemetry.ProcessStateFailed, "")
				}
				if got := cdcCalls.Load(); got != 0 {
					t.Fatalf("streaming-cdc calls = %d, want 0", got)
				}
				pm := mustPairManifest(t, store, 0)
				if _, exists := pm.Steps["backfill-gate"]; exists {
					t.Fatalf("backfill-gate must not be persisted in manifest steps: %+v", pm.Steps)
				}
				wantRunPhases := []telemetry.Phase{telemetry.PhasePreflight}
				if diff := cmp.Diff(wantRunPhases, reporter.recordedPhases()); diff != "" {
					t.Fatalf("recorded run phases mismatch (-want +got):\n%s", diff)
				}
				if diff := cmp.Diff(mc.wantPairPhases, reporter.recordedPairPhases(0)); diff != "" {
					t.Fatalf("recorded pair 0 phases mismatch (-want +got):\n%s", diff)
				}
			})
		}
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
	dlq := &fakeDLQInspector{
		fn: func(_ context.Context, _ int, _ string) (int64, error) {
			trace = append(trace, stepTrace{step: "backfill-gate"})
			return 0, nil
		},
	}

	runner := newStubRunner(pipeline.PhaseRegistry{
		phase.IDCaptureToken: newFuncPhase("capture-token", func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
			trace = append(trace, stepTrace{step: "capture-token", epoch: env.Epoch, allowEpochReset: env.AllowEpochReset})
			docsInEpoch2Capture = env.Telemetry.CollectRawCounters().Backfill.DocsApplied
			return phase.PhaseResult{Status: phase.Completed}, nil
		}),
		phase.IDBackfill: newFuncPhase("backfill", func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
			trace = append(trace, stepTrace{step: "backfill", epoch: env.Epoch, allowEpochReset: env.AllowEpochReset})
			return phase.PhaseResult{Status: phase.Completed}, nil
		}),
		phase.IDStreamingCDC: newFuncPhase("streaming-cdc", func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
			trace = append(trace, stepTrace{step: "streaming-cdc", epoch: env.Epoch, allowEpochReset: env.AllowEpochReset})
			if env.Epoch == 1 {
				env.PairReporter().RegisterSource(telemetry.PhaseBackfill, telemetry.PairCounterFunc(func() telemetry.PairCounters {
					return telemetry.PairCounters{Backfill: telemetry.BackfillCounters{DocsApplied: 77}}
				}))
				return phase.PhaseResult{Signal: phase.SignalResetRecoveryEpoch}, nil
			}
			return phase.PhaseResult{Status: phase.Completed}, nil
		}),
	})

	req := baseRunRequest(config.ModeBackfillAndCDC, store)
	req.DLQ = dlq
	req.Telemetry = reporter
	res, err := runner.Run(context.Background(), req)
	if err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}
	wantRes := pipeline.RunResult{
		Status:            phase.Completed,
		FinalProcessState: telemetry.ProcessStateDone,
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
	pm := mustPairManifest(t, store, 0)
	if pm.ActiveEpoch != 2 || pm.EpochResetCount != 1 {
		t.Fatalf("PairManifest(0) = (epoch=%d, resetCount=%d), want (2, 1)", pm.ActiveEpoch, pm.EpochResetCount)
	}
	if reporter.ProcessState() != telemetry.ProcessStateDone || reporter.Phase() != "" {
		t.Fatalf("run telemetry = (%q, %q), want (%q, %q)",
			reporter.ProcessState(), reporter.Phase(), telemetry.ProcessStateDone, "")
	}
	if reporter.Pair(0).ProcessState() != telemetry.ProcessStateDone || reporter.Pair(0).Phase() != "" {
		t.Fatalf("pair 0 telemetry = (%q, %q), want (%q, %q)",
			reporter.Pair(0).ProcessState(), reporter.Pair(0).Phase(), telemetry.ProcessStateDone, "")
	}
	wantRunPhases := []telemetry.Phase{
		telemetry.PhasePreflight,
	}
	if diff := cmp.Diff(wantRunPhases, reporter.recordedPhases()); diff != "" {
		t.Fatalf("recorded run phases mismatch (-want +got):\n%s", diff)
	}
	wantPairPhases := []telemetry.Phase{
		telemetry.PhaseBackfill,
		telemetry.PhaseStreamingCDC,
		telemetry.PhaseCaptureResumeToken,
		telemetry.PhaseBackfill,
		telemetry.PhaseStreamingCDC,
	}
	if diff := cmp.Diff(wantPairPhases, reporter.recordedPairPhases(0)); diff != "" {
		t.Fatalf("recorded pair 0 phases mismatch (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff([]int{0}, reporter.recordedClearedPairs()); diff != "" {
		t.Fatalf("cleared pairs mismatch (-want +got):\n%s", diff)
	}
}

func TestRunner_Run_RecoveryEpochEdgeCases(t *testing.T) {
	t.Parallel()

	t.Run("second signal exhausts default budget of 1", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		reporter := newRecordingReporter(1)
		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDStreamingCDC: staticPhase("streaming-cdc", phase.PhaseResult{Signal: phase.SignalResetRecoveryEpoch}, nil),
		})

		req := baseRunRequest(config.ModeBackfillAndCDC, store)
		req.Telemetry = reporter
		res, err := runner.Run(context.Background(), req)
		if !errors.Is(err, pipeline.ErrRecoveryEpochBudgetExhausted) {
			t.Fatalf("Run() error = %v, want errors.Is(ErrRecoveryEpochBudgetExhausted)", err)
		}
		if res.FinalProcessState != telemetry.ProcessStateFailed {
			t.Fatalf("res.FinalProcessState = %q, want %q", res.FinalProcessState, telemetry.ProcessStateFailed)
		}
		if res.Pairs[0].Epoch != 2 || res.Pairs[0].EpochResets != 1 {
			t.Fatalf("res.Pairs[0] = %+v, want epoch=2 epochResets=1", res.Pairs[0])
		}
		if reporter.ProcessState() != telemetry.ProcessStateFailed || reporter.Phase() != "" {
			t.Fatalf("run telemetry = (%q, %q), want (%q, %q)",
				reporter.ProcessState(), reporter.Phase(), telemetry.ProcessStateFailed, "")
		}
		if reporter.Pair(0).ProcessState() != telemetry.ProcessStateFailed || reporter.Pair(0).Phase() != telemetry.PhaseStreamingCDC {
			t.Fatalf("pair 0 telemetry = (%q, %q), want (%q, %q)",
				reporter.Pair(0).ProcessState(), reporter.Pair(0).Phase(), telemetry.ProcessStateFailed, telemetry.PhaseStreamingCDC)
		}
		if diff := cmp.Diff([]int{0}, reporter.recordedClearedPairs()); diff != "" {
			t.Fatalf("cleared pairs mismatch (-want +got):\n%s", diff)
		}
		pm := mustPairManifest(t, store, 0)
		if pm.ActiveEpoch != 2 || pm.EpochResetCount != 1 || pm.Steps["streaming-cdc"].State != state.StepInProgress {
			t.Fatalf("PairManifest(0) = (epoch=%d, resets=%d, cdc=%q), want (2, 1, in_progress)",
				pm.ActiveEpoch, pm.EpochResetCount, pm.Steps["streaming-cdc"].State)
		}
	})

	t.Run("explicit budget 0 disables recovery epoch reset", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		reporter := newRecordingReporter(1)
		sawAllowReset := true
		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDStreamingCDC: newFuncPhase("streaming-cdc", func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				sawAllowReset = env.AllowEpochReset
				return phase.PhaseResult{Signal: phase.SignalResetRecoveryEpoch}, nil
			}),
		})

		req := baseRunRequest(config.ModeBackfillAndCDC, store)
		req.Telemetry = reporter
		req.RecoveryEpochRetryBudget = intPtr(0)
		res, err := runner.Run(context.Background(), req)
		if !errors.Is(err, pipeline.ErrRecoveryEpochBudgetExhausted) {
			t.Fatalf("Run() error = %v, want errors.Is(ErrRecoveryEpochBudgetExhausted)", err)
		}
		if res.FinalProcessState != telemetry.ProcessStateFailed {
			t.Fatalf("res.FinalProcessState = %q, want %q", res.FinalProcessState, telemetry.ProcessStateFailed)
		}
		if sawAllowReset {
			t.Fatal("env.AllowEpochReset = true, want false when budget is 0")
		}
		if res.Pairs[0].Epoch != 1 || res.Pairs[0].EpochResets != 0 {
			t.Fatalf("res.Pairs[0] = %+v, want epoch=1 epochResets=0", res.Pairs[0])
		}
		if reporter.ProcessState() != telemetry.ProcessStateFailed || reporter.Phase() != "" {
			t.Fatalf("run telemetry = (%q, %q), want (%q, %q)",
				reporter.ProcessState(), reporter.Phase(), telemetry.ProcessStateFailed, "")
		}
		if reporter.Pair(0).ProcessState() != telemetry.ProcessStateFailed || reporter.Pair(0).Phase() != telemetry.PhaseStreamingCDC {
			t.Fatalf("pair 0 telemetry = (%q, %q), want (%q, %q)",
				reporter.Pair(0).ProcessState(), reporter.Pair(0).Phase(), telemetry.ProcessStateFailed, telemetry.PhaseStreamingCDC)
		}
		if got := reporter.recordedClearedPairs(); got != nil {
			t.Fatalf("cleared pairs = %v, want nil", got)
		}
		pm := mustPairManifest(t, store, 0)
		if pm.ActiveEpoch != 1 || pm.EpochResetCount != 0 || pm.Steps["streaming-cdc"].State != state.StepInProgress {
			t.Fatalf("PairManifest(0) = (epoch=%d, resets=%d, cdc=%q), want (1, 0, in_progress)",
				pm.ActiveEpoch, pm.EpochResetCount, pm.Steps["streaming-cdc"].State)
		}
	})

	t.Run("AdvanceEpoch error locks failed streaming-cdc without clearing sources", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		reporter := newRecordingReporter(1)
		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDStreamingCDC: newFuncPhase("streaming-cdc", func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				env.PairReporter().RegisterSource(telemetry.PhaseBackfill, telemetry.PairCounterFunc(func() telemetry.PairCounters {
					return telemetry.PairCounters{Backfill: telemetry.BackfillCounters{DocsApplied: 42}}
				}))
				if err := store.Close(); err != nil {
					return phase.PhaseResult{}, err
				}
				return phase.PhaseResult{Signal: phase.SignalResetRecoveryEpoch}, nil
			}),
		})

		req := baseRunRequest(config.ModeBackfillAndCDC, store)
		req.Telemetry = reporter
		res, err := runner.Run(context.Background(), req)
		if !errors.Is(err, state.ErrStoreClosed) {
			t.Fatalf("Run() error = %v, want errors.Is(state.ErrStoreClosed)", err)
		}
		if res.FinalProcessState != telemetry.ProcessStateFailed {
			t.Fatalf("res.FinalProcessState = %q, want %q", res.FinalProcessState, telemetry.ProcessStateFailed)
		}
		if len(res.Pairs) != 1 || res.Pairs[0].Epoch != 1 || res.Pairs[0].EpochResets != 0 {
			t.Fatalf("res.Pairs = %+v, want single pair with epoch=1 epochResets=0", res.Pairs)
		}
		if reporter.ProcessState() != telemetry.ProcessStateFailed || reporter.Phase() != "" {
			t.Fatalf("run telemetry = (%q, %q), want (%q, %q)",
				reporter.ProcessState(), reporter.Phase(), telemetry.ProcessStateFailed, "")
		}
		if reporter.Pair(0).ProcessState() != telemetry.ProcessStateFailed || reporter.Pair(0).Phase() != telemetry.PhaseStreamingCDC {
			t.Fatalf("pair 0 telemetry = (%q, %q), want (%q, %q)",
				reporter.Pair(0).ProcessState(), reporter.Pair(0).Phase(), telemetry.ProcessStateFailed, telemetry.PhaseStreamingCDC)
		}
		if got := reporter.recordedClearedPairs(); got != nil {
			t.Fatalf("cleared pairs = %v, want nil", got)
		}
		raw := reporter.CollectRawCounters()
		if len(raw.Pairs) != 1 {
			t.Fatalf("len(raw.Pairs) = %d, want 1", len(raw.Pairs))
		}
		if got := raw.Pairs[0].Counters.Backfill.DocsApplied; got != 42 {
			t.Fatalf("raw.Pairs[0].Counters.Backfill.DocsApplied = %d, want 42", got)
		}
	})

	t.Run("subsequent Run receives fresh per-run retry budget while lifetime counter increments", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDCaptureToken: newFuncPhase("capture-token", func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				if err := commitValidResumeToken(store, env.PairIndex, fmt.Sprintf("epoch-%d-token", env.Epoch)); err != nil {
					return phase.PhaseResult{}, err
				}
				return phase.PhaseResult{Status: phase.Completed}, nil
			}),
			phase.IDStreamingCDC: newFuncPhase("streaming-cdc", func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				if env.AllowEpochReset {
					return phase.PhaseResult{Signal: phase.SignalResetRecoveryEpoch}, nil
				}
				return phase.PhaseResult{Status: phase.Completed}, nil
			}),
		})

		req := baseRunRequest(config.ModeBackfillAndCDC, store)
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
		pm := mustPairManifest(t, store, 0)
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
		var (
			pair1ObservedRaw         telemetry.RawCounters
			pair0Epoch2BackfillPhase telemetry.Phase
			pair0Epoch2CDCPhase      telemetry.Phase
		)

		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDCaptureToken: newFuncPhase("capture-token", func(ctx context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				if env.PairIndex == 0 && env.Epoch == 2 {
					close(pair0InEpoch2)
					select {
					case <-pair1Checked:
					case <-ctx.Done():
						return phase.PhaseResult{}, ctx.Err()
					}
				}
				return phase.PhaseResult{Status: phase.Completed}, nil
			}),
			phase.IDBackfill: newFuncPhase("backfill", func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				if env.PairIndex == 0 && env.Epoch == 2 {
					pair0Epoch2BackfillPhase = env.PairReporter().Phase()
				}
				return phase.PhaseResult{Status: phase.Completed}, nil
			}),
			phase.IDStreamingCDC: newFuncPhase("streaming-cdc", func(ctx context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				if env.Epoch == 1 {
					docs := int64(10)
					if env.PairIndex == 1 {
						docs = 55
					}
					env.PairReporter().RegisterSource(telemetry.PhaseBackfill, telemetry.PairCounterFunc(func() telemetry.PairCounters {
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
					pair1ObservedRaw = env.Telemetry.CollectRawCounters()
					close(pair1Checked)
				} else if env.PairIndex == 0 && env.Epoch == 2 {
					pair0Epoch2CDCPhase = env.PairReporter().Phase()
				}
				return phase.PhaseResult{Status: phase.Completed}, nil
			}),
		})

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		req := baseRunRequest(config.ModeBackfillAndCDC, store)
		req.Config = makeTestConfig(2)
		req.Telemetry = reporter
		res, err := runner.Run(ctx, req)
		if err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if res.FinalProcessState != telemetry.ProcessStateDone {
			t.Fatalf("res.FinalProcessState = %q, want %q", res.FinalProcessState, telemetry.ProcessStateDone)
		}
		wantPairs := []pipeline.PairResult{
			{PairIndex: 0, Epoch: 2, EpochResets: 1, Status: phase.Completed},
			{PairIndex: 1, Epoch: 1, EpochResets: 0, Status: phase.Completed},
		}
		if diff := cmp.Diff(wantPairs, res.Pairs); diff != "" {
			t.Fatalf("res.Pairs mismatch (-want +got):\n%s", diff)
		}
		if pair1ObservedRaw.ProcessState != telemetry.ProcessStateRunning || pair1ObservedRaw.Phase != "" {
			t.Fatalf("run snapshot during rollover = (%q, %q), want (%q, %q)",
				pair1ObservedRaw.ProcessState, pair1ObservedRaw.Phase, telemetry.ProcessStateRunning, "")
		}
		if len(pair1ObservedRaw.Pairs) != 2 {
			t.Fatalf("len(raw.Pairs) = %d, want 2", len(pair1ObservedRaw.Pairs))
		}
		if pair1ObservedRaw.Pairs[0].ProcessState != telemetry.ProcessStateRunning || pair1ObservedRaw.Pairs[0].Phase != telemetry.PhaseCaptureResumeToken {
			t.Fatalf("pair 0 during epoch-2 capture = (%q, %q), want (%q, %q)",
				pair1ObservedRaw.Pairs[0].ProcessState, pair1ObservedRaw.Pairs[0].Phase, telemetry.ProcessStateRunning, telemetry.PhaseCaptureResumeToken)
		}
		if pair1ObservedRaw.Pairs[1].ProcessState != telemetry.ProcessStateRunning || pair1ObservedRaw.Pairs[1].Phase != telemetry.PhaseStreamingCDC {
			t.Fatalf("pair 1 during pair 0 rollover = (%q, %q), want (%q, %q)",
				pair1ObservedRaw.Pairs[1].ProcessState, pair1ObservedRaw.Pairs[1].Phase, telemetry.ProcessStateRunning, telemetry.PhaseStreamingCDC)
		}
		if got := pair1ObservedRaw.Pairs[1].Counters.Backfill.DocsApplied; got != 55 {
			t.Fatalf("pair 1 DocsApplied after pair 0 reset = %d, want 55", got)
		}
		if got := pair1ObservedRaw.Backfill.DocsApplied; got != 55 {
			t.Fatalf("total DocsApplied after pair 0 reset = %d, want 55", got)
		}
		if pair0Epoch2BackfillPhase != telemetry.PhaseBackfill {
			t.Fatalf("pair 0 Phase() during epoch-2 backfill = %q, want %q", pair0Epoch2BackfillPhase, telemetry.PhaseBackfill)
		}
		if pair0Epoch2CDCPhase != telemetry.PhaseStreamingCDC {
			t.Fatalf("pair 0 Phase() during epoch-2 streaming-cdc = %q, want %q", pair0Epoch2CDCPhase, telemetry.PhaseStreamingCDC)
		}
		if diff := cmp.Diff([]int{0}, reporter.recordedClearedPairs()); diff != "" {
			t.Fatalf("cleared pairs mismatch (-want +got):\n%s", diff)
		}
		wantRunPhases := []telemetry.Phase{telemetry.PhasePreflight}
		if diff := cmp.Diff(wantRunPhases, reporter.recordedPhases()); diff != "" {
			t.Fatalf("recorded run phases mismatch (-want +got):\n%s", diff)
		}
		wantPair0Phases := []telemetry.Phase{
			telemetry.PhaseCaptureResumeToken,
			telemetry.PhaseBackfill,
			telemetry.PhaseStreamingCDC,
			telemetry.PhaseCaptureResumeToken,
			telemetry.PhaseBackfill,
			telemetry.PhaseStreamingCDC,
		}
		if diff := cmp.Diff(wantPair0Phases, reporter.recordedPairPhases(0)); diff != "" {
			t.Fatalf("recorded pair 0 phases mismatch (-want +got):\n%s", diff)
		}
		wantPair1Phases := []telemetry.Phase{
			telemetry.PhaseCaptureResumeToken,
			telemetry.PhaseBackfill,
			telemetry.PhaseStreamingCDC,
		}
		if diff := cmp.Diff(wantPair1Phases, reporter.recordedPairPhases(1)); diff != "" {
			t.Fatalf("recorded pair 1 phases mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("cdc-only returns ErrEpochResetNotAllowed", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDStreamingCDC: staticPhase("streaming-cdc", phase.PhaseResult{Signal: phase.SignalResetRecoveryEpoch}, nil),
		})

		_, err := runner.Run(context.Background(), baseRunRequest(config.ModeCDCOnly, store))
		if !errors.Is(err, pipeline.ErrEpochResetNotAllowed) {
			t.Fatalf("Run() error = %v, want errors.Is(ErrEpochResetNotAllowed)", err)
		}
		pm := mustPairManifest(t, store, 0)
		if pm.ActiveEpoch != 1 || pm.Steps["streaming-cdc"].State != state.StepInProgress {
			t.Fatalf("PairManifest(0) = (epoch=%d, cdc=%q), want (1, in_progress)", pm.ActiveEpoch, pm.Steps["streaming-cdc"].State)
		}
	})

	t.Run("dry-run returns ErrEpochResetDryRun without writing disk", func(t *testing.T) {
		t.Parallel()

		store, stateDir := openTestStore(t, true)
		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDStreamingCDC: staticPhase("streaming-cdc", phase.PhaseResult{Signal: phase.SignalResetRecoveryEpoch}, nil),
		})

		_, err := runner.Run(context.Background(), baseRunRequest(config.ModeBackfillAndCDC, store))
		if !errors.Is(err, pipeline.ErrEpochResetDryRun) {
			t.Fatalf("Run() error = %v, want errors.Is(ErrEpochResetDryRun)", err)
		}
		assertPathAbsent(t, stateDir)
	})

	t.Run("returned error takes precedence over SignalResetRecoveryEpoch", func(t *testing.T) {
		t.Parallel()

		errBoom := errors.New("cdc boom")
		store, _ := openTestStore(t, false)
		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDStreamingCDC: staticPhase("streaming-cdc", phase.PhaseResult{Signal: phase.SignalResetRecoveryEpoch}, errBoom),
		})

		_, err := runner.Run(context.Background(), baseRunRequest(config.ModeBackfillAndCDC, store))
		if !errors.Is(err, errBoom) {
			t.Fatalf("Run() error = %v, want errors.Is(errBoom)", err)
		}
		if errors.Is(err, pipeline.ErrRecoveryEpochBudgetExhausted) || errors.Is(err, pipeline.ErrEpochResetNotAllowed) || errors.Is(err, pipeline.ErrEpochResetDryRun) {
			t.Fatalf("Run() error = %v, must not wrap epoch reset sentinel", err)
		}
		pm := mustPairManifest(t, store, 0)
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
			runner := newStubRunner(pipeline.PhaseRegistry{
				phase.IDBackfill: staticPhase("backfill", tc.result, nil),
			})

			res, err := runner.Run(context.Background(), baseRunRequest(config.ModeBackfillAndCDC, store))
			if err == nil {
				t.Fatalf("Run() error = nil, want substring %q", tc.wantSubstring)
			}
			if !strings.Contains(err.Error(), tc.wantSubstring) {
				t.Fatalf("Run() error = %q, want substring %q", err.Error(), tc.wantSubstring)
			}
			if errors.Is(err, pipeline.ErrRecoveryEpochBudgetExhausted) || errors.Is(err, pipeline.ErrEpochResetNotAllowed) || errors.Is(err, pipeline.ErrEpochResetDryRun) {
				t.Fatalf("Run() error = %v, must not wrap epoch reset sentinel", err)
			}
			if res.FinalProcessState != telemetry.ProcessStateFailed {
				t.Fatalf("res.FinalProcessState = %q, want %q", res.FinalProcessState, telemetry.ProcessStateFailed)
			}
			pm := mustPairManifest(t, store, 0)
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
		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDBackfill: newFuncPhase("backfill", func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				observedEpoch = env.Epoch
				return phase.PhaseResult{Status: phase.Completed}, nil
			}),
		})

		res, err := runner.Run(context.Background(), baseRunRequest(config.ModeBackfillAndCDC, store))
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
		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDBackfill: newFuncPhase("backfill", func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				observedEpoch = env.Epoch
				return phase.PhaseResult{Status: phase.Completed}, nil
			}),
		})

		res, err := runner.Run(context.Background(), baseRunRequest(config.ModeBackfillAndCDC, roStore))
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

	preStartCtxCases := []struct {
		name           string
		newCtx         func() context.Context
		wantErr        error
		wantRes        pipeline.RunResult
		wantDrainCalls int
	}{
		{
			name: "pre-canceled context interrupts before preflight",
			newCtx: func() context.Context {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				return ctx
			},
			wantRes:        pipeline.RunResult{Status: phase.Interrupted, FinalProcessState: telemetry.ProcessStateInterrupted},
			wantDrainCalls: 1,
		},
		{
			name: "pre-expired context fails without MarkDraining",
			newCtx: func() context.Context {
				ctx, expire := newManualDeadlineContext()
				expire()
				return ctx
			},
			wantErr:        context.DeadlineExceeded,
			wantRes:        pipeline.RunResult{FinalProcessState: telemetry.ProcessStateFailed},
			wantDrainCalls: 0,
		},
	}
	for _, tc := range preStartCtxCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			store, _ := openTestStore(t, false)
			reporter := newRecordingReporter(1)
			ctx := tc.newCtx()

			var preflightCalls atomic.Int32
			runner := newStubRunner(pipeline.PhaseRegistry{
				phase.IDPreflight: countingPhase("preflight", &preflightCalls),
			})

			req := baseRunRequest(config.ModeBackfillOnly, store)
			req.Telemetry = reporter
			res, err := runner.Run(ctx, req)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Run() error = %v, want %v", err, tc.wantErr)
			}
			if diff := cmp.Diff(tc.wantRes, res); diff != "" {
				t.Fatalf("Run() mismatch (-want +got):\n%s", diff)
			}
			if got := preflightCalls.Load(); got != 0 {
				t.Fatalf("preflight calls = %d, want 0", got)
			}
			drainCalls, afterFinalize := reporter.drainStats()
			if drainCalls != tc.wantDrainCalls || afterFinalize != 0 {
				t.Fatalf("drain stats = (calls=%d, afterFinalize=%d), want (%d, 0)", drainCalls, afterFinalize, tc.wantDrainCalls)
			}
		})
	}

	t.Run("mid-flight cancel drains before FinalizeProcessState and leaves StepInProgress", func(t *testing.T) {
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

		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDStreamingCDC: newFuncPhase("streaming-cdc", func(runCtx context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
				cancel()
				<-runCtx.Done()
				<-drainingSeen
				return phase.PhaseResult{}, runCtx.Err()
			}),
		})

		req := baseRunRequest(config.ModeCDCOnly, store)
		req.Telemetry = reporter
		res, err := runner.Run(ctx, req)
		if err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		want := pipeline.RunResult{
			Status:            phase.Interrupted,
			FinalProcessState: telemetry.ProcessStateInterrupted,
			Pairs:             []pipeline.PairResult{{PairIndex: 0, Epoch: 1, Status: phase.Interrupted}},
		}
		if diff := cmp.Diff(want, res); diff != "" {
			t.Fatalf("Run() mismatch (-want +got):\n%s", diff)
		}
		assertDrained(t, reporter, true)
		if reporter.ProcessState() != telemetry.ProcessStateInterrupted || reporter.Phase() != "" {
			t.Fatalf("run telemetry = (%q, %q), want (%q, %q)",
				reporter.ProcessState(), reporter.Phase(), telemetry.ProcessStateInterrupted, "")
		}
		if reporter.Pair(0).ProcessState() != telemetry.ProcessStateInterrupted || reporter.Pair(0).Phase() != telemetry.PhaseStreamingCDC {
			t.Fatalf("pair 0 telemetry = (%q, %q), want (%q, %q)",
				reporter.Pair(0).ProcessState(), reporter.Pair(0).Phase(), telemetry.ProcessStateInterrupted, telemetry.PhaseStreamingCDC)
		}
		pm := mustPairManifest(t, store, 0)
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

		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDStreamingCDC: newFuncPhase("streaming-cdc", func(runCtx context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
				cancel()
				<-runCtx.Done()
				return phase.PhaseResult{Signal: phase.SignalResetRecoveryEpoch}, nil
			}),
		})

		req := baseRunRequest(config.ModeBackfillAndCDC, store)
		req.Telemetry = reporter
		res, err := runner.Run(ctx, req)
		if err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if res.Status != phase.Interrupted || res.FinalProcessState != telemetry.ProcessStateInterrupted {
			t.Fatalf("Run() = (%q, %q), want (%q, %q)", res.Status, res.FinalProcessState, phase.Interrupted, telemetry.ProcessStateInterrupted)
		}
		assertDrained(t, reporter, true)
		pm := mustPairManifest(t, store, 0)
		if pm.ActiveEpoch != 1 || pm.EpochResetCount != 0 || pm.Steps["streaming-cdc"].State != state.StepInProgress {
			t.Fatalf("PairManifest(0) = (epoch=%d, resets=%d, cdc=%q), want (1, 0, in_progress)",
				pm.ActiveEpoch, pm.EpochResetCount, pm.Steps["streaming-cdc"].State)
		}
	})

	t.Run("voluntary phase.Interrupted drains and preserves StepInProgress", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		reporter := newRecordingReporter(1)
		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDStreamingCDC: staticPhase("streaming-cdc", phase.PhaseResult{Status: phase.Interrupted}, nil),
		})

		req := baseRunRequest(config.ModeCDCOnly, store)
		req.Telemetry = reporter
		res, err := runner.Run(context.Background(), req)
		if err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if res.Status != phase.Interrupted || res.FinalProcessState != telemetry.ProcessStateInterrupted {
			t.Fatalf("Run() = (%q, %q), want (%q, %q)", res.Status, res.FinalProcessState, phase.Interrupted, telemetry.ProcessStateInterrupted)
		}
		assertDrained(t, reporter, true)
		pm := mustPairManifest(t, store, 0)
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

			runner := newStubRunner(pipeline.PhaseRegistry{
				phase.IDStreamingCDC: newFuncPhase("streaming-cdc", func(runCtx context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
					expire()
					<-runCtx.Done()
					if tc.returnInterrupted {
						return phase.PhaseResult{Status: phase.Interrupted}, nil
					}
					return phase.PhaseResult{}, runCtx.Err()
				}),
			})

			req := baseRunRequest(config.ModeCDCOnly, store)
			req.Telemetry = reporter
			res, err := runner.Run(ctx, req)
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("Run() error = %v, want errors.Is(context.DeadlineExceeded)", err)
			}
			if res.Status != "" || res.FinalProcessState != telemetry.ProcessStateFailed {
				t.Fatalf("Run() = (%q, %q), want (%q, %q)", res.Status, res.FinalProcessState, "", telemetry.ProcessStateFailed)
			}
			assertDrained(t, reporter, false)
		})
	}

	t.Run("stray context.Canceled with active parent is fatal", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		reporter := newRecordingReporter(1)
		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDBackfill: staticPhase("backfill", phase.PhaseResult{}, context.Canceled),
		})

		req := baseRunRequest(config.ModeBackfillOnly, store)
		req.Telemetry = reporter
		res, err := runner.Run(context.Background(), req)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run() error = %v, want errors.Is(context.Canceled)", err)
		}
		if res.Status != "" || res.FinalProcessState != telemetry.ProcessStateFailed {
			t.Fatalf("Run() = (%q, %q), want (%q, %q)", res.Status, res.FinalProcessState, "", telemetry.ProcessStateFailed)
		}
		assertDrained(t, reporter, false)
	})

	preClosedCases := []struct {
		name     string
		readOnly bool
	}{
		{name: "pre-closed writable store fails before preflight", readOnly: false},
		{name: "pre-closed read-only store under dry-run fails before preflight without disk writes", readOnly: true},
	}
	for _, tc := range preClosedCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			store, stateDir := openTestStore(t, tc.readOnly)
			if err := store.Close(); err != nil {
				t.Fatalf("store.Close() error = %v", err)
			}
			var preflightCalls atomic.Int32
			runner := newStubRunner(pipeline.PhaseRegistry{
				phase.IDPreflight: countingPhase("preflight", &preflightCalls),
			})

			res, err := runner.Run(context.Background(), baseRunRequest(config.ModeBackfillOnly, store))
			if !errors.Is(err, state.ErrStoreClosed) {
				t.Fatalf("Run() error = %v, want errors.Is(state.ErrStoreClosed)", err)
			}
			if res.FinalProcessState != telemetry.ProcessStateFailed || res.Pairs != nil {
				t.Fatalf("Run() = %+v, want FinalProcessState=FAILED Pairs=nil", res)
			}
			if got := preflightCalls.Load(); got != 0 {
				t.Fatalf("preflight calls = %d, want 0", got)
			}
			if tc.readOnly {
				assertPathAbsent(t, stateDir)
			}
		})
	}

	t.Run("read-only store closed during preflight fails pair with Epoch 0 and zero disk writes", func(t *testing.T) {
		t.Parallel()

		store, stateDir := openTestStore(t, true)
		var backfillCalls atomic.Int32
		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDPreflight: newFuncPhase("preflight", func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
				if err := store.Close(); err != nil {
					return phase.PhaseResult{}, err
				}
				return phase.PhaseResult{Status: phase.Completed}, nil
			}),
			phase.IDBackfill: countingPhase("backfill", &backfillCalls),
		})

		res, err := runner.Run(context.Background(), baseRunRequest(config.ModeBackfillOnly, store))
		if !errors.Is(err, state.ErrStoreClosed) {
			t.Fatalf("Run() error = %v, want errors.Is(state.ErrStoreClosed)", err)
		}
		if res.FinalProcessState != telemetry.ProcessStateFailed || len(res.Pairs) != 1 {
			t.Fatalf("Run() = %+v, want FinalProcessState=FAILED len(Pairs)=1", res)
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

			runner := newStubRunner(pipeline.PhaseRegistry{
				phase.IDStreamingCDC: newFuncPhase("streaming-cdc", func(runCtx context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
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
				}),
			})

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			req := baseRunRequest(mode, store)
			req.Config = makeTestConfig(2)
			req.Telemetry = reporter
			res, err := runner.Run(ctx, req)
			if !errors.Is(err, errPair0) {
				t.Fatalf("Run() error = %v, want errors.Is(errPair0)", err)
			}
			if errors.Is(err, context.Canceled) {
				t.Fatalf("Run() error = %v, must not wrap context.Canceled", err)
			}
			if res.FinalProcessState != telemetry.ProcessStateFailed {
				t.Fatalf("res.FinalProcessState = %q, want %q", res.FinalProcessState, telemetry.ProcessStateFailed)
			}
			if res.Pairs[0].Status != "" || !errors.Is(res.Pairs[0].Err, errPair0) {
				t.Fatalf("res.Pairs[0] = %+v, want failed with errPair0", res.Pairs[0])
			}
			wantPair1 := pipeline.PairResult{PairIndex: 1, Epoch: 1, Status: phase.Interrupted}
			if diff := cmp.Diff(wantPair1, res.Pairs[1]); diff != "" {
				t.Fatalf("res.Pairs[1] mismatch (-want +got):\n%s", diff)
			}
			assertDrained(t, reporter, false)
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
		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDBackfill: newFuncPhase("backfill", func(runCtx context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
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
			}),
		})

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		req := baseRunRequest(config.ModeBackfillOnly, store)
		req.Config = makeTestConfig(3)
		req.Telemetry = reporter
		res, err := runner.Run(ctx, req)
		if !errors.Is(err, errPair0) || !errors.Is(err, errPair2) {
			t.Fatalf("Run() error = %v, want both errPair0 and errPair2", err)
		}
		idx0 := strings.Index(err.Error(), errPair0.Error())
		idx2 := strings.Index(err.Error(), errPair2.Error())
		if idx0 < 0 || idx2 < 0 || idx0 >= idx2 {
			t.Fatalf("Run() error order = %q, want %q before %q", err.Error(), errPair0.Error(), errPair2.Error())
		}
		if res.FinalProcessState != telemetry.ProcessStateFailed {
			t.Fatalf("res.FinalProcessState = %q, want %q", res.FinalProcessState, telemetry.ProcessStateFailed)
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
		assertDrained(t, reporter, false)
	})
}

func TestRunner_Run_SharedRunnerConcurrentInvocations(t *testing.T) {
	t.Parallel()

	barrier := newPairBarrier(2)
	runner := newStubRunner(pipeline.PhaseRegistry{
		phase.IDBackfill: newFuncPhase("backfill", func(ctx context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
			if err := barrier.wait(ctx); err != nil {
				return phase.PhaseResult{}, err
			}
			return phase.PhaseResult{Status: phase.Completed}, nil
		}),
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
			req := baseRunRequest(config.ModeBackfillAndCDC, stores[idx])
			req.Telemetry = telemetry.NewRunTracker(1)
			results[idx], errs[idx] = runner.Run(ctx, req)
		}(i)
	}
	wg.Wait()

	want := pipeline.RunResult{
		Status:            phase.Completed,
		FinalProcessState: telemetry.ProcessStateDone,
		Pairs:             []pipeline.PairResult{{PairIndex: 0, Epoch: 1, Status: phase.Completed}},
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

func TestRunner_Run_PerPairTelemetryIsolation(t *testing.T) {
	t.Parallel()

	t.Run("independent pair lifecycle and active phase progression with auto-retry DLQ", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		reporter := newRecordingReporter(2)
		pair0InCDC := make(chan struct{})
		pair1ObservedCapture := make(chan struct{})
		var (
			pair1DLQCalls         atomic.Int32
			snapshotAtCapture     telemetry.RawCounters
			pair1BackfillPhase    telemetry.Phase
			pair1RetryPhase       telemetry.Phase
			pair1GateProcessState telemetry.ProcessState
			pair1GatePhase        telemetry.Phase
			pair1CDCPhase         telemetry.Phase
		)

		dlq := &fakeDLQInspector{
			fn: func(_ context.Context, pairIndex int, _ string) (int64, error) {
				if pairIndex == 0 {
					return 0, nil
				}
				if pair1DLQCalls.Add(1) == 1 {
					return 2, nil
				}
				pair1GateProcessState = reporter.Pair(1).ProcessState()
				pair1GatePhase = reporter.Pair(1).Phase()
				return 0, nil
			},
		}

		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDCaptureToken: newFuncPhase("capture-token", func(ctx context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				if env.PairIndex == 1 {
					select {
					case <-pair0InCDC:
					case <-ctx.Done():
						return phase.PhaseResult{}, ctx.Err()
					}
					snapshotAtCapture = env.Telemetry.CollectRawCounters()
					close(pair1ObservedCapture)
				}
				return phase.PhaseResult{Status: phase.Completed}, nil
			}),
			phase.IDBackfill: newFuncPhase("backfill", func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				if env.PairIndex == 1 {
					pair1BackfillPhase = env.PairReporter().Phase()
				}
				return phase.PhaseResult{Status: phase.Completed}, nil
			}),
			phase.IDRetryDLQ: newFuncPhase("retry-dlq", func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				if env.PairIndex == 1 {
					pair1RetryPhase = env.PairReporter().Phase()
				}
				return phase.PhaseResult{Status: phase.Completed}, nil
			}),
			phase.IDStreamingCDC: newFuncPhase("streaming-cdc", func(ctx context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				if env.PairIndex == 0 {
					close(pair0InCDC)
					select {
					case <-pair1ObservedCapture:
					case <-ctx.Done():
						return phase.PhaseResult{}, ctx.Err()
					}
					return phase.PhaseResult{Status: phase.Completed}, nil
				}
				pair1CDCPhase = env.PairReporter().Phase()
				return phase.PhaseResult{Status: phase.Completed}, nil
			}),
		})

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		req := baseRunRequest(config.ModeBackfillAndCDC, store)
		req.Config = makeTestConfig(2)
		req.DLQ = dlq
		req.Telemetry = reporter
		req.AutoRetryBackfillDLQ = true
		res, err := runner.Run(ctx, req)
		if err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if res.Status != phase.Completed || res.FinalProcessState != telemetry.ProcessStateDone {
			t.Fatalf("Run() = (%q, %q), want (%q, %q)", res.Status, res.FinalProcessState, phase.Completed, telemetry.ProcessStateDone)
		}
		if snapshotAtCapture.ProcessState != telemetry.ProcessStateRunning || snapshotAtCapture.Phase != "" {
			t.Fatalf("staggered run snapshot = (%q, %q), want (%q, %q)",
				snapshotAtCapture.ProcessState, snapshotAtCapture.Phase, telemetry.ProcessStateRunning, "")
		}
		if len(snapshotAtCapture.Pairs) != 2 {
			t.Fatalf("len(snapshotAtCapture.Pairs) = %d, want 2", len(snapshotAtCapture.Pairs))
		}
		if snapshotAtCapture.Pairs[0].ProcessState != telemetry.ProcessStateRunning || snapshotAtCapture.Pairs[0].Phase != telemetry.PhaseStreamingCDC {
			t.Fatalf("staggered pair 0 = (%q, %q), want (%q, %q)",
				snapshotAtCapture.Pairs[0].ProcessState, snapshotAtCapture.Pairs[0].Phase, telemetry.ProcessStateRunning, telemetry.PhaseStreamingCDC)
		}
		if snapshotAtCapture.Pairs[1].ProcessState != telemetry.ProcessStateRunning || snapshotAtCapture.Pairs[1].Phase != telemetry.PhaseCaptureResumeToken {
			t.Fatalf("staggered pair 1 = (%q, %q), want (%q, %q)",
				snapshotAtCapture.Pairs[1].ProcessState, snapshotAtCapture.Pairs[1].Phase, telemetry.ProcessStateRunning, telemetry.PhaseCaptureResumeToken)
		}
		if pair1BackfillPhase != telemetry.PhaseBackfill {
			t.Fatalf("pair 1 backfill Phase() = %q, want %q", pair1BackfillPhase, telemetry.PhaseBackfill)
		}
		if pair1RetryPhase != telemetry.PhaseRetryDLQ {
			t.Fatalf("pair 1 retry-dlq Phase() = %q, want %q", pair1RetryPhase, telemetry.PhaseRetryDLQ)
		}
		if pair1GateProcessState != telemetry.ProcessStateRunning || pair1GatePhase != "" {
			t.Fatalf("pair 1 backfill-gate = (%q, %q), want (%q, %q)",
				pair1GateProcessState, pair1GatePhase, telemetry.ProcessStateRunning, "")
		}
		if pair1CDCPhase != telemetry.PhaseStreamingCDC {
			t.Fatalf("pair 1 streaming-cdc Phase() = %q, want %q", pair1CDCPhase, telemetry.PhaseStreamingCDC)
		}
		finalRaw := reporter.CollectRawCounters()
		if finalRaw.ProcessState != telemetry.ProcessStateDone || finalRaw.Phase != "" {
			t.Fatalf("final run raw = (%q, %q), want (%q, %q)",
				finalRaw.ProcessState, finalRaw.Phase, telemetry.ProcessStateDone, "")
		}
		for i := range 2 {
			if finalRaw.Pairs[i].ProcessState != telemetry.ProcessStateDone || finalRaw.Pairs[i].Phase != "" {
				t.Fatalf("final pair %d raw = (%q, %q), want (%q, %q)",
					i, finalRaw.Pairs[i].ProcessState, finalRaw.Pairs[i].Phase, telemetry.ProcessStateDone, "")
			}
		}
		if diff := cmp.Diff([]telemetry.Phase{telemetry.PhasePreflight}, reporter.recordedPhases()); diff != "" {
			t.Fatalf("recorded run phases mismatch (-want +got):\n%s", diff)
		}
		wantPair0Phases := []telemetry.Phase{
			telemetry.PhaseCaptureResumeToken,
			telemetry.PhaseBackfill,
			telemetry.PhaseStreamingCDC,
		}
		if diff := cmp.Diff(wantPair0Phases, reporter.recordedPairPhases(0)); diff != "" {
			t.Fatalf("recorded pair 0 phases mismatch (-want +got):\n%s", diff)
		}
		wantPair1Phases := []telemetry.Phase{
			telemetry.PhaseCaptureResumeToken,
			telemetry.PhaseBackfill,
			telemetry.PhaseRetryDLQ,
			telemetry.PhaseStreamingCDC,
		}
		if diff := cmp.Diff(wantPair1Phases, reporter.recordedPairPhases(1)); diff != "" {
			t.Fatalf("recorded pair 1 phases mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("early pair completion finalizes only completed pair while sibling runs", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		reporter := newRecordingReporter(2)
		pair0Finalized := make(chan struct{})
		var pair0Once sync.Once
		reporter.onPairFinalize = func(pairIndex int, _ telemetry.ProcessState) {
			if pairIndex == 0 {
				pair0Once.Do(func() { close(pair0Finalized) })
			}
		}

		var snapshotAfterPair0Done telemetry.RawCounters
		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDCaptureToken: newFuncPhase("capture-token", func(ctx context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				if env.PairIndex == 1 {
					select {
					case <-pair0Finalized:
					case <-ctx.Done():
						return phase.PhaseResult{}, ctx.Err()
					}
					snapshotAfterPair0Done = env.Telemetry.CollectRawCounters()
				}
				return phase.PhaseResult{Status: phase.Completed}, nil
			}),
		})

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		req := baseRunRequest(config.ModeBackfillAndCDC, store)
		req.Config = makeTestConfig(2)
		req.Telemetry = reporter
		res, err := runner.Run(ctx, req)
		if err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if res.Status != phase.Completed || res.FinalProcessState != telemetry.ProcessStateDone {
			t.Fatalf("Run() = (%q, %q), want (%q, %q)", res.Status, res.FinalProcessState, phase.Completed, telemetry.ProcessStateDone)
		}
		if snapshotAfterPair0Done.ProcessState != telemetry.ProcessStateRunning || snapshotAfterPair0Done.Phase != "" {
			t.Fatalf("run snapshot while pair 1 runs = (%q, %q), want (%q, %q)",
				snapshotAfterPair0Done.ProcessState, snapshotAfterPair0Done.Phase, telemetry.ProcessStateRunning, "")
		}
		if snapshotAfterPair0Done.Pairs[0].ProcessState != telemetry.ProcessStateDone || snapshotAfterPair0Done.Pairs[0].Phase != "" {
			t.Fatalf("pair 0 after exit = (%q, %q), want (%q, %q)",
				snapshotAfterPair0Done.Pairs[0].ProcessState, snapshotAfterPair0Done.Pairs[0].Phase, telemetry.ProcessStateDone, "")
		}
		if snapshotAfterPair0Done.Pairs[1].ProcessState != telemetry.ProcessStateRunning || snapshotAfterPair0Done.Pairs[1].Phase != telemetry.PhaseCaptureResumeToken {
			t.Fatalf("pair 1 while held = (%q, %q), want (%q, %q)",
				snapshotAfterPair0Done.Pairs[1].ProcessState, snapshotAfterPair0Done.Pairs[1].Phase, telemetry.ProcessStateRunning, telemetry.PhaseCaptureResumeToken)
		}
		finalRaw := reporter.CollectRawCounters()
		if finalRaw.ProcessState != telemetry.ProcessStateDone || finalRaw.Phase != "" ||
			finalRaw.Pairs[1].ProcessState != telemetry.ProcessStateDone || finalRaw.Pairs[1].Phase != "" {
			t.Fatalf("final raw = %+v, want run and all pairs DONE/\"\"", finalRaw)
		}
	})

	t.Run("bounded mode pair failure preserves failing phase while sibling continues and finishes done", func(t *testing.T) {
		t.Parallel()

		errPair0 := errors.New("bounded-pair-0-boom")
		store, _ := openTestStore(t, false)
		reporter := newRecordingReporter(2)
		pair0Finalized := make(chan struct{})
		var pair0Once sync.Once
		reporter.onPairFinalize = func(pairIndex int, _ telemetry.ProcessState) {
			if pairIndex == 0 {
				pair0Once.Do(func() { close(pair0Finalized) })
			}
		}

		var snapshotWhilePair1Runs telemetry.RawCounters
		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDBackfill: newFuncPhase("backfill", func(ctx context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				if env.PairIndex == 0 {
					return phase.PhaseResult{}, errPair0
				}
				select {
				case <-pair0Finalized:
				case <-ctx.Done():
					return phase.PhaseResult{}, ctx.Err()
				}
				snapshotWhilePair1Runs = env.Telemetry.CollectRawCounters()
				return phase.PhaseResult{Status: phase.Completed}, nil
			}),
		})

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		req := baseRunRequest(config.ModeBackfillOnly, store)
		req.Config = makeTestConfig(2)
		req.Telemetry = reporter
		res, err := runner.Run(ctx, req)
		if !errors.Is(err, errPair0) {
			t.Fatalf("Run() error = %v, want errors.Is(errPair0)", err)
		}
		if res.FinalProcessState != telemetry.ProcessStateFailed {
			t.Fatalf("res.FinalProcessState = %q, want %q", res.FinalProcessState, telemetry.ProcessStateFailed)
		}
		if snapshotWhilePair1Runs.Pairs[0].ProcessState != telemetry.ProcessStateFailed || snapshotWhilePair1Runs.Pairs[0].Phase != telemetry.PhaseBackfill {
			t.Fatalf("pair 0 while pair 1 running = (%q, %q), want (%q, %q)",
				snapshotWhilePair1Runs.Pairs[0].ProcessState, snapshotWhilePair1Runs.Pairs[0].Phase, telemetry.ProcessStateFailed, telemetry.PhaseBackfill)
		}
		if snapshotWhilePair1Runs.Pairs[1].ProcessState != telemetry.ProcessStateRunning || snapshotWhilePair1Runs.Pairs[1].Phase != telemetry.PhaseBackfill {
			t.Fatalf("pair 1 while running = (%q, %q), want (%q, %q)",
				snapshotWhilePair1Runs.Pairs[1].ProcessState, snapshotWhilePair1Runs.Pairs[1].Phase, telemetry.ProcessStateRunning, telemetry.PhaseBackfill)
		}
		finalRaw := reporter.CollectRawCounters()
		if finalRaw.ProcessState != telemetry.ProcessStateFailed || finalRaw.Phase != "" {
			t.Fatalf("final run raw = (%q, %q), want (%q, %q)",
				finalRaw.ProcessState, finalRaw.Phase, telemetry.ProcessStateFailed, "")
		}
		if finalRaw.Pairs[0].ProcessState != telemetry.ProcessStateFailed || finalRaw.Pairs[0].Phase != telemetry.PhaseBackfill {
			t.Fatalf("final pair 0 = (%q, %q), want (%q, %q)",
				finalRaw.Pairs[0].ProcessState, finalRaw.Pairs[0].Phase, telemetry.ProcessStateFailed, telemetry.PhaseBackfill)
		}
		if finalRaw.Pairs[1].ProcessState != telemetry.ProcessStateDone || finalRaw.Pairs[1].Phase != "" {
			t.Fatalf("final pair 1 = (%q, %q), want (%q, %q)",
				finalRaw.Pairs[1].ProcessState, finalRaw.Pairs[1].Phase, telemetry.ProcessStateDone, "")
		}
		assertDrained(t, reporter, false)
	})

	t.Run("unbounded mode gate failure cancels sibling without MarkDraining and locks gate failure with empty phase", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		reporter := newRecordingReporter(2)
		pair0InCDC := make(chan struct{})

		dlq := &fakeDLQInspector{
			fn: func(ctx context.Context, pairIndex int, _ string) (int64, error) {
				if pairIndex == 1 {
					select {
					case <-pair0InCDC:
					case <-ctx.Done():
						return 0, ctx.Err()
					}
					return 3, nil
				}
				return 0, nil
			},
		}

		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDStreamingCDC: newFuncPhase("streaming-cdc", func(ctx context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				if env.PairIndex == 0 {
					close(pair0InCDC)
					<-ctx.Done()
					return phase.PhaseResult{}, ctx.Err()
				}
				return phase.PhaseResult{Status: phase.Completed}, nil
			}),
		})

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		req := baseRunRequest(config.ModeCDCOnly, store)
		req.Config = makeTestConfig(2)
		req.DLQ = dlq
		req.Telemetry = reporter
		res, err := runner.Run(ctx, req)
		if !errors.Is(err, pipeline.ErrGateBlocked) {
			t.Fatalf("Run() error = %v, want errors.Is(ErrGateBlocked)", err)
		}
		if res.FinalProcessState != telemetry.ProcessStateFailed {
			t.Fatalf("res.FinalProcessState = %q, want %q", res.FinalProcessState, telemetry.ProcessStateFailed)
		}
		finalRaw := reporter.CollectRawCounters()
		if finalRaw.ProcessState != telemetry.ProcessStateFailed || finalRaw.Phase != "" {
			t.Fatalf("final run = (%q, %q), want (%q, %q)",
				finalRaw.ProcessState, finalRaw.Phase, telemetry.ProcessStateFailed, "")
		}
		if finalRaw.Pairs[0].ProcessState != telemetry.ProcessStateInterrupted || finalRaw.Pairs[0].Phase != telemetry.PhaseStreamingCDC {
			t.Fatalf("final pair 0 = (%q, %q), want (%q, %q)",
				finalRaw.Pairs[0].ProcessState, finalRaw.Pairs[0].Phase, telemetry.ProcessStateInterrupted, telemetry.PhaseStreamingCDC)
		}
		if finalRaw.Pairs[1].ProcessState != telemetry.ProcessStateFailed || finalRaw.Pairs[1].Phase != "" {
			t.Fatalf("final pair 1 = (%q, %q), want (%q, %q)",
				finalRaw.Pairs[1].ProcessState, finalRaw.Pairs[1].Phase, telemetry.ProcessStateFailed, "")
		}
		if diff := cmp.Diff([]telemetry.Phase{telemetry.PhasePreflight}, reporter.recordedPhases()); diff != "" {
			t.Fatalf("recorded run phases mismatch (-want +got):\n%s", diff)
		}
		assertDrained(t, reporter, false)
	})

	t.Run("unbounded mode canonical phase.Interrupted sibling exit does not cascade MarkDraining", func(t *testing.T) {
		t.Parallel()

		errPair0 := errors.New("pair-0-streaming-boom")
		store, _ := openTestStore(t, false)
		reporter := newRecordingReporter(3)
		allInCDC := newPairBarrier(3)
		pair1Finalized := make(chan struct{})
		var pair1Once sync.Once
		reporter.onPairFinalize = func(pairIndex int, _ telemetry.ProcessState) {
			if pairIndex == 1 {
				pair1Once.Do(func() { close(pair1Finalized) })
			}
		}

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		var (
			pair2LiveState telemetry.ProcessState
			pair2LivePhase telemetry.Phase
		)
		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDStreamingCDC: newFuncPhase("streaming-cdc", func(runCtx context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				if err := allInCDC.wait(runCtx); err != nil {
					return phase.PhaseResult{}, err
				}
				switch env.PairIndex {
				case 0:
					return phase.PhaseResult{}, errPair0
				case 1:
					<-runCtx.Done()
					return phase.PhaseResult{Status: phase.Interrupted}, nil
				default:
					select {
					case <-pair1Finalized:
					case <-ctx.Done():
						return phase.PhaseResult{}, ctx.Err()
					}
					pair2LiveState = env.PairReporter().ProcessState()
					pair2LivePhase = env.PairReporter().Phase()
					return phase.PhaseResult{}, runCtx.Err()
				}
			}),
		})

		req := baseRunRequest(config.ModeCDCOnly, store)
		req.Config = makeTestConfig(3)
		req.Telemetry = reporter
		res, err := runner.Run(ctx, req)
		if !errors.Is(err, errPair0) {
			t.Fatalf("Run() error = %v, want errors.Is(errPair0)", err)
		}
		if res.FinalProcessState != telemetry.ProcessStateFailed {
			t.Fatalf("res.FinalProcessState = %q, want %q", res.FinalProcessState, telemetry.ProcessStateFailed)
		}
		if pair2LiveState != telemetry.ProcessStateRunning || pair2LivePhase != telemetry.PhaseStreamingCDC {
			t.Fatalf("pair 2 live telemetry after pair 1 finalized = (%q, %q), want (%q, %q)",
				pair2LiveState, pair2LivePhase, telemetry.ProcessStateRunning, telemetry.PhaseStreamingCDC)
		}
		assertDrained(t, reporter, false)
		finalRaw := reporter.CollectRawCounters()
		if finalRaw.ProcessState != telemetry.ProcessStateFailed || finalRaw.Phase != "" {
			t.Fatalf("final run = (%q, %q), want (%q, %q)",
				finalRaw.ProcessState, finalRaw.Phase, telemetry.ProcessStateFailed, "")
		}
		if finalRaw.Pairs[0].ProcessState != telemetry.ProcessStateFailed || finalRaw.Pairs[0].Phase != telemetry.PhaseStreamingCDC {
			t.Fatalf("final pair 0 = (%q, %q), want (%q, %q)",
				finalRaw.Pairs[0].ProcessState, finalRaw.Pairs[0].Phase, telemetry.ProcessStateFailed, telemetry.PhaseStreamingCDC)
		}
		if finalRaw.Pairs[1].ProcessState != telemetry.ProcessStateInterrupted || finalRaw.Pairs[1].Phase != telemetry.PhaseStreamingCDC {
			t.Fatalf("final pair 1 = (%q, %q), want (%q, %q)",
				finalRaw.Pairs[1].ProcessState, finalRaw.Pairs[1].Phase, telemetry.ProcessStateInterrupted, telemetry.PhaseStreamingCDC)
		}
		if finalRaw.Pairs[2].ProcessState != telemetry.ProcessStateInterrupted || finalRaw.Pairs[2].Phase != telemetry.PhaseStreamingCDC {
			t.Fatalf("final pair 2 = (%q, %q), want (%q, %q)",
				finalRaw.Pairs[2].ProcessState, finalRaw.Pairs[2].Phase, telemetry.ProcessStateInterrupted, telemetry.PhaseStreamingCDC)
		}
	})

	t.Run("parent cancel drains live pair with preserved phase without altering already-completed sibling", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		reporter := newRecordingReporter(2)
		pair0Finalized := make(chan struct{})
		drainingSeen := make(chan struct{})
		var (
			pair0Once    sync.Once
			drainingOnce sync.Once
		)
		reporter.onPairFinalize = func(pairIndex int, _ telemetry.ProcessState) {
			if pairIndex == 0 {
				pair0Once.Do(func() { close(pair0Finalized) })
			}
		}
		reporter.onMarkDraining = func() {
			drainingOnce.Do(func() { close(drainingSeen) })
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		var snapshotWhileDraining telemetry.RawCounters
		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDBackfill: newFuncPhase("backfill", func(runCtx context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				if env.PairIndex == 0 {
					return phase.PhaseResult{Status: phase.Completed}, nil
				}
				select {
				case <-pair0Finalized:
				case <-runCtx.Done():
					return phase.PhaseResult{}, runCtx.Err()
				}
				cancel()
				<-runCtx.Done()
				<-drainingSeen
				snapshotWhileDraining = env.Telemetry.CollectRawCounters()
				return phase.PhaseResult{}, runCtx.Err()
			}),
		})

		req := baseRunRequest(config.ModeBackfillOnly, store)
		req.Config = makeTestConfig(2)
		req.Telemetry = reporter
		res, err := runner.Run(ctx, req)
		if err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if res.Status != phase.Interrupted || res.FinalProcessState != telemetry.ProcessStateInterrupted {
			t.Fatalf("Run() = (%q, %q), want (%q, %q)", res.Status, res.FinalProcessState, phase.Interrupted, telemetry.ProcessStateInterrupted)
		}
		if snapshotWhileDraining.ProcessState != telemetry.ProcessStateDraining || snapshotWhileDraining.Phase != "" {
			t.Fatalf("draining run snapshot = (%q, %q), want (%q, %q)",
				snapshotWhileDraining.ProcessState, snapshotWhileDraining.Phase, telemetry.ProcessStateDraining, "")
		}
		if snapshotWhileDraining.Pairs[0].ProcessState != telemetry.ProcessStateDone || snapshotWhileDraining.Pairs[0].Phase != "" {
			t.Fatalf("draining pair 0 snapshot = (%q, %q), want (%q, %q)",
				snapshotWhileDraining.Pairs[0].ProcessState, snapshotWhileDraining.Pairs[0].Phase, telemetry.ProcessStateDone, "")
		}
		if snapshotWhileDraining.Pairs[1].ProcessState != telemetry.ProcessStateDraining || snapshotWhileDraining.Pairs[1].Phase != telemetry.PhaseBackfill {
			t.Fatalf("draining pair 1 snapshot = (%q, %q), want (%q, %q)",
				snapshotWhileDraining.Pairs[1].ProcessState, snapshotWhileDraining.Pairs[1].Phase, telemetry.ProcessStateDraining, telemetry.PhaseBackfill)
		}
		finalRaw := reporter.CollectRawCounters()
		if finalRaw.ProcessState != telemetry.ProcessStateInterrupted || finalRaw.Phase != "" {
			t.Fatalf("final run = (%q, %q), want (%q, %q)",
				finalRaw.ProcessState, finalRaw.Phase, telemetry.ProcessStateInterrupted, "")
		}
		if finalRaw.Pairs[0].ProcessState != telemetry.ProcessStateDone || finalRaw.Pairs[0].Phase != "" {
			t.Fatalf("final pair 0 = (%q, %q), want (%q, %q)",
				finalRaw.Pairs[0].ProcessState, finalRaw.Pairs[0].Phase, telemetry.ProcessStateDone, "")
		}
		if finalRaw.Pairs[1].ProcessState != telemetry.ProcessStateInterrupted || finalRaw.Pairs[1].Phase != telemetry.PhaseBackfill {
			t.Fatalf("final pair 1 = (%q, %q), want (%q, %q)",
				finalRaw.Pairs[1].ProcessState, finalRaw.Pairs[1].Phase, telemetry.ProcessStateInterrupted, telemetry.PhaseBackfill)
		}
		assertDrained(t, reporter, true)
	})
}
