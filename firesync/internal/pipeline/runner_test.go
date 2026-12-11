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
	"bytes"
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
	*telemetry.ProcessTracker

	mu                        sync.Mutex
	markDrainingCalls         int
	markDrainingAfterFinalize int
	failureCalls              int
	finalizeStarted           bool
	phases                    []telemetry.Phase
	jobPhases                 map[string][]telemetry.Phase
	jobMarkDrainingCalls      map[string]int
	clearedJobs               []string
	onMarkDraining            func()
	onRecordFailure           func(count int)
	onJobFinalize             func(jobID string, state telemetry.LifecycleState)
}

type recordingJobReporter struct {
	parent *recordingReporter
	jobID  string
	inner  telemetry.JobReporter
}

var (
	_ telemetry.Reporter    = (*recordingReporter)(nil)
	_ telemetry.JobReporter = (*recordingJobReporter)(nil)
)

func newRecordingReporter(jobIDs ...string) *recordingReporter {
	return &recordingReporter{ProcessTracker: telemetry.NewProcessTracker(jobIDs...)}
}

func (r *recordingReporter) SetPhase(p telemetry.Phase) {
	r.mu.Lock()
	if p != "" {
		r.phases = append(r.phases, p)
	}
	r.mu.Unlock()
	r.ProcessTracker.SetPhase(p)
}

func (r *recordingReporter) Job(jobID string) telemetry.JobReporter {
	return &recordingJobReporter{
		parent: r,
		jobID:  jobID,
		inner:  r.ProcessTracker.Job(jobID),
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
	r.ProcessTracker.MarkDraining()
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
	r.ProcessTracker.RecordFailure()
	if hook != nil {
		hook(count)
	}
}

func (r *recordingReporter) FinalizeLifecycleState(candidate telemetry.LifecycleState) telemetry.LifecycleState {
	r.mu.Lock()
	r.finalizeStarted = true
	r.mu.Unlock()
	return r.ProcessTracker.FinalizeLifecycleState(candidate)
}

func (r *recordingReporter) drainStats() (calls, afterFinalize int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.markDrainingCalls, r.markDrainingAfterFinalize
}

func (r *recordingReporter) totalJobDrainCalls() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	total := 0
	for _, c := range r.jobMarkDrainingCalls {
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

func (r *recordingReporter) recordedJobPhases(jobID string) []telemetry.Phase {
	r.mu.Lock()
	defer r.mu.Unlock()
	src := r.jobPhases[jobID]
	if len(src) == 0 {
		return nil
	}
	out := make([]telemetry.Phase, len(src))
	copy(out, src)
	return out
}

func (r *recordingReporter) recordedClearedJobs() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.clearedJobs) == 0 {
		return nil
	}
	out := make([]string, len(r.clearedJobs))
	copy(out, r.clearedJobs)
	return out
}

func (j *recordingJobReporter) MarkRunning() {
	j.inner.MarkRunning()
}

func (j *recordingJobReporter) SetPhase(phase telemetry.Phase) {
	j.parent.mu.Lock()
	if phase != "" {
		if j.parent.jobPhases == nil {
			j.parent.jobPhases = make(map[string][]telemetry.Phase)
		}
		j.parent.jobPhases[j.jobID] = append(j.parent.jobPhases[j.jobID], phase)
	}
	j.parent.mu.Unlock()
	j.inner.SetPhase(phase)
}

func (j *recordingJobReporter) RegisterSource(phase telemetry.Phase, source telemetry.JobCounterSource) {
	j.inner.RegisterSource(phase, source)
}

func (j *recordingJobReporter) ClearSources() {
	j.parent.mu.Lock()
	j.parent.clearedJobs = append(j.parent.clearedJobs, j.jobID)
	j.parent.mu.Unlock()
	j.inner.ClearSources()
}

func (j *recordingJobReporter) MarkDraining() {
	j.parent.mu.Lock()
	if j.parent.jobMarkDrainingCalls == nil {
		j.parent.jobMarkDrainingCalls = make(map[string]int)
	}
	j.parent.jobMarkDrainingCalls[j.jobID]++
	j.parent.mu.Unlock()
	j.inner.MarkDraining()
}

func (j *recordingJobReporter) RecordFailure() {
	j.inner.RecordFailure()
}

func (j *recordingJobReporter) FinalizeLifecycleState(candidate telemetry.LifecycleState) telemetry.LifecycleState {
	res := j.inner.FinalizeLifecycleState(candidate)
	j.parent.mu.Lock()
	hook := j.parent.onJobFinalize
	j.parent.mu.Unlock()
	if hook != nil {
		hook(j.jobID, res)
	}
	return res
}

func (j *recordingJobReporter) LifecycleState() telemetry.LifecycleState {
	return j.inner.LifecycleState()
}

func (j *recordingJobReporter) Phase() telemetry.Phase {
	return j.inner.Phase()
}

type nilJobReporter struct {
	telemetry.NoopReporter
}

func (nilJobReporter) Job(string) telemetry.JobReporter {
	return nil
}

type jobBarrier struct {
	mu        sync.Mutex
	remaining int
	ready     chan struct{}
}

func newJobBarrier(n int) *jobBarrier {
	return &jobBarrier{
		remaining: n,
		ready:     make(chan struct{}),
	}
}

func (b *jobBarrier) wait(ctx context.Context) error {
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

func ensureTestJob(t *testing.T, store *state.StateStore, cfg *config.Config, idx int) string {
	t.Helper()
	id, scope, tuning, err := pipeline.BuildJobConfig(cfg, cfg.DatabasePairs[idx])
	if err != nil {
		t.Fatalf("BuildJobConfig(idx=%d) error = %v", idx, err)
	}
	jobID, _, err := store.EnsureJobEpoch(id, scope, tuning)
	if err != nil {
		t.Fatalf("EnsureJobEpoch(idx=%d) error = %v", idx, err)
	}
	return jobID
}

func commitValidResumeToken(store *state.StateStore, jobID string, tokenData string) error {
	_, err := store.CommitCDCCheckpoints(jobID, state.CDCCheckpointSet{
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

func seedValidResumeToken(t *testing.T, store *state.StateStore, jobID string, tokenData string) {
	t.Helper()
	if err := commitValidResumeToken(store, jobID, tokenData); err != nil {
		t.Fatalf("CommitCDCCheckpoints(job=%s) error = %v", jobID, err)
	}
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

func mustJobManifest(t *testing.T, store *state.StateStore, jobID string) state.JobManifest {
	t.Helper()
	jm, ok := store.JobManifest(jobID)
	if !ok {
		t.Fatalf("JobManifest(%q) missing", jobID)
	}
	return jm
}

func findJobRaw(t *testing.T, raw telemetry.RawCounters, jobID string) telemetry.JobRawCounters {
	t.Helper()
	for _, j := range raw.Jobs {
		if j.JobID == jobID {
			return j
		}
	}
	t.Fatalf("job %q not found in RawCounters.Jobs (%+v)", jobID, raw.Jobs)
	return telemetry.JobRawCounters{}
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
	if !wantDraining && (drainCalls != 0 || r.totalJobDrainCalls() != 0) {
		t.Fatalf("MarkDraining calls = (process=%d, jobs=%d), want (0, 0)", drainCalls, r.totalJobDrainCalls())
	}
}

func TestRunner_Run_AllModesCompleteInCanonicalOrder(t *testing.T) {
	t.Parallel()

	type invocation struct {
		id              phase.ID
		hasJobID        bool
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
				{id: phase.IDPreflight, hasJobID: false, epoch: 0, allowEpochReset: false},
				{id: phase.IDCaptureToken, hasJobID: true, epoch: 1, allowEpochReset: false},
			},
			wantStepStates: map[string]state.StepState{
				"capture-token": state.StepCompleted,
			},
		},
		{
			mode: config.ModeBackfillOnly,
			wantOrder: []invocation{
				{id: phase.IDPreflight, hasJobID: false, epoch: 0, allowEpochReset: false},
				{id: phase.IDBackfill, hasJobID: true, epoch: 1, allowEpochReset: false},
			},
			wantStepStates: map[string]state.StepState{
				"backfill": state.StepCompleted,
			},
		},
		{
			mode: config.ModeRetryDLQ,
			wantOrder: []invocation{
				{id: phase.IDPreflight, hasJobID: false, epoch: 0, allowEpochReset: false},
				{id: phase.IDRetryDLQ, hasJobID: true, epoch: 1, allowEpochReset: false},
			},
			wantStepStates: map[string]state.StepState{
				"retry-dlq": state.StepCompleted,
			},
		},
		{
			mode: config.ModeCDCOnly,
			wantOrder: []invocation{
				{id: phase.IDPreflight, hasJobID: false, epoch: 0, allowEpochReset: false},
				{id: phase.IDStreamingCDC, hasJobID: true, epoch: 1, allowEpochReset: false},
			},
			wantStepStates: map[string]state.StepState{
				"streaming-cdc": state.StepCompleted,
			},
		},
		{
			mode: config.ModeBackfillAndCDC,
			wantOrder: []invocation{
				{id: phase.IDPreflight, hasJobID: false, epoch: 0, allowEpochReset: false},
				{id: phase.IDCaptureToken, hasJobID: true, epoch: 1, allowEpochReset: false},
				{id: phase.IDBackfill, hasJobID: true, epoch: 1, allowEpochReset: false},
				{id: phase.IDStreamingCDC, hasJobID: true, epoch: 1, allowEpochReset: false},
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
			tracker := telemetry.NewProcessTracker()

			var (
				mu        sync.Mutex
				seen      []invocation
				seenJobID string
			)
			record := func(id phase.ID) phase.Phase {
				return newFuncPhase(string(id), func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
					mu.Lock()
					if env.JobID != "" {
						seenJobID = env.JobID
					}
					seen = append(seen, invocation{
						id:              id,
						hasJobID:        env.JobID != "",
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
			if len(res.Jobs) != 1 || !state.IsValidUUID(res.Jobs[0].JobID) {
				t.Fatalf("Run(%q).Jobs = %+v, want 1 job with valid UUID", tc.mode, res.Jobs)
			}
			jobID := res.Jobs[0].JobID
			if seenJobID != jobID {
				t.Fatalf("phase env.JobID = %q, want %q", seenJobID, jobID)
			}
			wantRes := pipeline.RunResult{
				Status:              phase.Completed,
				FinalLifecycleState: telemetry.LifecycleStateDone,
				Jobs: []pipeline.JobResult{
					{JobID: jobID, Epoch: 1, EpochResets: 0, Status: phase.Completed},
				},
			}
			if diff := cmp.Diff(wantRes, res); diff != "" {
				t.Fatalf("Run(%q) result mismatch (-want +got):\n%s", tc.mode, diff)
			}
			if got := tracker.LifecycleState(); got != telemetry.LifecycleStateDone {
				t.Fatalf("tracker.LifecycleState() = %q, want %q", got, telemetry.LifecycleStateDone)
			}
			if got := tracker.Phase(); got != "" {
				t.Fatalf("tracker.Phase() = %q, want %q", got, "")
			}
			if diff := cmp.Diff(tc.wantOrder, seen, cmp.AllowUnexported(invocation{})); diff != "" {
				t.Fatalf("Run(%q) execution order mismatch (-want +got):\n%s", tc.mode, diff)
			}

			jm := mustJobManifest(t, store, jobID)
			gotStates := make(map[string]state.StepState, len(jm.Steps))
			for name, rec := range jm.Steps {
				gotStates[name] = rec.State
			}
			if diff := cmp.Diff(tc.wantStepStates, gotStates); diff != "" {
				t.Fatalf("JobManifest(%q).Steps mismatch (-want +got):\n%s", jobID, diff)
			}
		})
	}
}

func TestRunner_Run_RejectsInvalidRequestsWithoutSideEffects(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name          string
		readOnly      bool
		mutate        func(runner **pipeline.Runner, ctx *context.Context, req *pipeline.RunRequest, sentinel phase.Phase)
		wantError     string
		forbidInError []string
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
		{
			name: "malformed credential-bearing URI",
			mutate: func(_ **pipeline.Runner, _ *context.Context, req *pipeline.RunRequest, _ phase.Phase) {
				req.Config.DatabasePairs[0].Source.ConnectionString = "https://secret-user:s3cr@t:pass@src.example.com/db?tlsCertificateKeyFilePassword=secret-key-pw&authMechanismProperties=TOKEN:oauth-secret"
			},
			wantError:     "database pair 0:",
			forbidInError: []string{"secret-user", "s3cr@t:pass", "secret-key-pw", "oauth-secret"},
		},
		{
			name: "invalid bucket 2 scope",
			mutate: func(_ **pipeline.Runner, _ *context.Context, req *pipeline.RunRequest, _ phase.Phase) {
				req.Config.FullDocumentMode = "invalidMode"
			},
			wantError: "database pair 0:",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			store, stateDir := openTestStore(t, tc.readOnly)
			tracker := telemetry.NewProcessTracker()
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
			for _, secret := range tc.forbidInError {
				if strings.Contains(err.Error(), secret) {
					t.Errorf("Run() error leaked secret sentinel %q: %q", secret, err.Error())
				}
			}
			if diff := cmp.Diff(pipeline.RunResult{}, res); diff != "" {
				t.Fatalf("Run() result mismatch (-want +got):\n%s", diff)
			}
			if got := tracker.LifecycleState(); got != telemetry.LifecycleStateInitializing {
				t.Fatalf("tracker.LifecycleState() = %q, want %q", got, telemetry.LifecycleStateInitializing)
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

	t.Run("isolates registry, config pairs including nested slices, CDC timestamp, retry options, and keeps preflight lazy", func(t *testing.T) {
		t.Parallel()

		store, stateDir := openTestStore(t, false)
		cfg := makeTestConfig(2)
		cfg.DatabasePairs[0].Target.Collections = []config.CollectionConfig{
			{SourceCollection: "orders", TargetCollection: "orders_dst"},
		}
		cfg.DatabasePairs[0].Target.Indexes = []config.IndexSyncConfig{
			{SourceCollection: "orders", IndexNames: []string{"idx_created_at"}},
		}
		cdcTS := &primitive.Timestamp{T: 100, I: 7}
		job0MutatedRetry := make(chan struct{})

		var (
			mu            sync.Mutex
			dlqAttempts   = map[string]int{}
			seenDBs       = map[string]string{}
			seenTS        = map[string]primitive.Timestamp{}
			seenWorkDir   = map[string]string{}
			seenRetry     = map[string]phase.RetryOptions{}
			seenColl0     string
			seenIndexName string
		)

		dlq := &fakeDLQInspector{
			fn: func(_ context.Context, jobID string, _ string) (int64, error) {
				mu.Lock()
				defer mu.Unlock()
				dlqAttempts[jobID]++
				if dlqAttempts[jobID] == 1 {
					return 1, nil
				}
				return 0, nil
			},
		}

		reg := stubRegistry(phase.IDCaptureToken, phase.IDStreamingCDC)
		reg[phase.IDPreflight] = newFuncPhase("preflight", func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
			assertPathAbsent(t, filepath.Join(stateDir, state.ManifestFileName))
			assertPathAbsent(t, filepath.Join(stateDir, "jobs"))
			cfg.DatabasePairs[0].Source.Database = "mutated_src_0"
			cfg.DatabasePairs[1].Source.Database = "mutated_src_1"
			cfg.DatabasePairs[0].Target.Collections[0].TargetCollection = "mutated_coll_dst"
			cfg.DatabasePairs[0].Target.Indexes[0].IndexNames[0] = "mutated_idx_name"
			cdcTS.T = 999
			cdcTS.I = 99
			return phase.PhaseResult{Status: phase.Completed}, nil
		})
		reg[phase.IDBackfill] = newFuncPhase("backfill", func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
			mu.Lock()
			seenDBs[env.JobID] = env.Job.Source.Database
			if env.Job.Source.Database == "src_db_0" {
				seenColl0 = env.Job.Target.Collections[0].TargetCollection
				seenIndexName = env.Job.Target.Indexes[0].IndexNames[0]
			}
			if env.CDCStartTimestamp != nil {
				seenTS[env.JobID] = *env.CDCStartTimestamp
			}
			seenWorkDir[env.JobID] = env.WorkDir
			mu.Unlock()
			return phase.PhaseResult{Status: phase.Completed}, nil
		})
		reg[phase.IDRetryDLQ] = newFuncPhase("retry-dlq", func(runCtx context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
			if env.Job.Source.Database == "src_db_1" {
				select {
				case <-job0MutatedRetry:
				case <-runCtx.Done():
					return phase.PhaseResult{}, runCtx.Err()
				}
			}
			mu.Lock()
			seenRetry[env.JobID] = *env.Retry
			mu.Unlock()
			if env.Job.Source.Database == "src_db_0" {
				env.Retry.TargetPhase = "mutated-phase"
				env.Retry.ErrorCategory = "mutated-category"
				close(job0MutatedRetry)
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
		if res.Status != phase.Completed || res.FinalLifecycleState != telemetry.LifecycleStateDone {
			t.Fatalf("Run() = (%q, %q), want (%q, %q)", res.Status, res.FinalLifecycleState, phase.Completed, telemetry.LifecycleStateDone)
		}
		if len(res.Jobs) != 2 {
			t.Fatalf("len(res.Jobs) = %d, want 2", len(res.Jobs))
		}
		job0ID, job1ID := res.Jobs[0].JobID, res.Jobs[1].JobID
		if seenDBs[job0ID] != "src_db_0" || seenDBs[job1ID] != "src_db_1" {
			t.Fatalf("job source databases = (%q, %q), want (src_db_0, src_db_1)", seenDBs[job0ID], seenDBs[job1ID])
		}
		if seenColl0 != "orders_dst" {
			t.Fatalf("deep-cloned Target.Collections[0].TargetCollection = %q, want %q", seenColl0, "orders_dst")
		}
		if seenIndexName != "idx_created_at" {
			t.Fatalf("deep-cloned Target.Indexes[0].IndexNames[0] = %q, want %q", seenIndexName, "idx_created_at")
		}
		wantTS := primitive.Timestamp{T: 100, I: 7}
		if seenTS[job0ID] != wantTS || seenTS[job1ID] != wantTS {
			t.Fatalf("CDCStartTimestamp = (%+v, %+v), want %+v", seenTS[job0ID], seenTS[job1ID], wantTS)
		}
		if seenWorkDir[job0ID] != "/synthetic/workdir" || seenWorkDir[job1ID] != "/synthetic/workdir" {
			t.Fatalf("WorkDir = (%q, %q), want /synthetic/workdir", seenWorkDir[job0ID], seenWorkDir[job1ID])
		}
		wantRetry := phase.RetryOptions{TargetPhase: state.DLQPhaseBackfill, ErrorCategory: phase.DLQErrorCategoryTransient}
		if seenRetry[job0ID] != wantRetry || seenRetry[job1ID] != wantRetry {
			t.Fatalf("RetryOptions = (%+v, %+v), want %+v", seenRetry[job0ID], seenRetry[job1ID], wantRetry)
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

	var typedNilTracker *telemetry.ProcessTracker
	collaboratorCases := []struct {
		name     string
		reporter telemetry.Reporter
		log      *logger.Logger
	}{
		{name: "nil telemetry and nil log", reporter: nil, log: nil},
		{name: "zero value logger wrapper", reporter: telemetry.NewProcessTracker(), log: &logger.Logger{}},
		{name: "typed nil process tracker", reporter: typedNilTracker, log: nil},
		{name: "custom reporter returning nil job", reporter: nilJobReporter{}, log: nil},
	}
	for _, tc := range collaboratorCases {
		t.Run("optional collaborators/"+tc.name, func(t *testing.T) {
			t.Parallel()

			store, _ := openTestStore(t, false)
			var hasTelemetry, hasJobReporter, hasLogger bool
			runner := newStubRunner(pipeline.PhaseRegistry{
				phase.IDBackfill: newFuncPhase("backfill", func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
					hasTelemetry = env.Telemetry != nil
					hasJobReporter = env.JobReporter() != nil
					hasLogger = env.Log != nil && env.Log.Logger != nil
					env.Telemetry.SetPhase(telemetry.PhaseBackfill)
					env.JobReporter().SetPhase(telemetry.PhaseBackfill)
					env.JobReporter().RegisterSource(telemetry.PhaseBackfill, telemetry.JobCounterFunc(func() telemetry.JobCounters {
						return telemetry.JobCounters{}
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
			if res.Status != phase.Completed || res.FinalLifecycleState != telemetry.LifecycleStateDone {
				t.Fatalf("Run() = (%q, %q), want (%q, %q)", res.Status, res.FinalLifecycleState, phase.Completed, telemetry.LifecycleStateDone)
			}
			if !hasTelemetry || !hasJobReporter || !hasLogger {
				t.Fatalf("env collaborators = (telemetry=%v, jobReporter=%v, logger=%v), want (true, true, true)",
					hasTelemetry, hasJobReporter, hasLogger)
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
		wantFinal     telemetry.LifecycleState
		wantProcPhase telemetry.Phase
		wantErr       bool
		wantErrTarget error
		wantJobCalls  int32
		wantDraining  bool
	}{
		{
			name:          "error fails run without launching jobs",
			runErr:        errBoom,
			wantFinal:     telemetry.LifecycleStateFailed,
			wantProcPhase: telemetry.PhasePreflight,
			wantErr:       true,
			wantErrTarget: errBoom,
			wantJobCalls:  0,
		},
		{
			name:          "skipped proceeds to job execution",
			result:        phase.PhaseResult{Status: phase.Skipped, Reason: "not needed"},
			wantStatus:    phase.Completed,
			wantFinal:     telemetry.LifecycleStateDone,
			wantProcPhase: "",
			wantJobCalls:  1,
		},
		{
			name:          "interrupted marks draining and exits cleanly",
			result:        phase.PhaseResult{Status: phase.Interrupted},
			wantStatus:    phase.Interrupted,
			wantFinal:     telemetry.LifecycleStateInterrupted,
			wantProcPhase: telemetry.PhasePreflight,
			wantJobCalls:  0,
			wantDraining:  true,
		},
		{
			name:          "reset recovery epoch signal returns ErrEpochResetNotAllowed",
			result:        phase.PhaseResult{Signal: phase.SignalResetRecoveryEpoch},
			wantFinal:     telemetry.LifecycleStateFailed,
			wantProcPhase: telemetry.PhasePreflight,
			wantErr:       true,
			wantErrTarget: pipeline.ErrEpochResetNotAllowed,
			wantJobCalls:  0,
		},
		{
			name:          "unknown signal fails run",
			result:        phase.PhaseResult{Status: phase.Completed, Signal: phase.Signal("unknown_signal")},
			wantFinal:     telemetry.LifecycleStateFailed,
			wantProcPhase: telemetry.PhasePreflight,
			wantErr:       true,
			wantJobCalls:  0,
		},
		{
			name:          "unknown status fails run",
			result:        phase.PhaseResult{Status: phase.Status("bogus")},
			wantFinal:     telemetry.LifecycleStateFailed,
			wantProcPhase: telemetry.PhasePreflight,
			wantErr:       true,
			wantJobCalls:  0,
		},
		{
			name:          "empty status fails run",
			result:        phase.PhaseResult{},
			wantFinal:     telemetry.LifecycleStateFailed,
			wantProcPhase: telemetry.PhasePreflight,
			wantErr:       true,
			wantJobCalls:  0,
		},
		{
			name:          "negative failed count fails run",
			result:        phase.PhaseResult{Status: phase.Completed, FailedCount: -1},
			wantFinal:     telemetry.LifecycleStateFailed,
			wantProcPhase: telemetry.PhasePreflight,
			wantErr:       true,
			wantJobCalls:  0,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			store, _ := openTestStore(t, false)
			preRegID := testJobUUID(0)
			reporter := newRecordingReporter(preRegID)
			var (
				jobCalls            atomic.Int32
				procStateBeforeJobs telemetry.LifecycleState
				procPhaseBeforeJobs telemetry.Phase
			)
			runner := newStubRunner(pipeline.PhaseRegistry{
				phase.IDPreflight: staticPhase("preflight", tc.result, tc.runErr),
				phase.IDBackfill: newFuncPhase("backfill", func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
					jobCalls.Add(1)
					procStateBeforeJobs = env.Telemetry.LifecycleState()
					procPhaseBeforeJobs = env.Telemetry.Phase()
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
			if res.FinalLifecycleState != tc.wantFinal {
				t.Fatalf("res.FinalLifecycleState = %q, want %q", res.FinalLifecycleState, tc.wantFinal)
			}
			if reporter.LifecycleState() != tc.wantFinal || reporter.Phase() != tc.wantProcPhase {
				t.Fatalf("reporter = (%q, %q), want (%q, %q)", reporter.LifecycleState(), reporter.Phase(), tc.wantFinal, tc.wantProcPhase)
			}
			if tc.wantJobCalls == 0 {
				if res.Jobs != nil {
					t.Fatalf("res.Jobs = %+v, want nil", res.Jobs)
				}
				if reporter.Job(preRegID).LifecycleState() != telemetry.LifecycleStateInitializing || reporter.Job(preRegID).Phase() != "" {
					t.Fatalf("unstarted job = (%q, %q), want (%q, %q)",
						reporter.Job(preRegID).LifecycleState(), reporter.Job(preRegID).Phase(), telemetry.LifecycleStateInitializing, "")
				}
			}
			if got := jobCalls.Load(); got != tc.wantJobCalls {
				t.Fatalf("job phase calls = %d, want %d", got, tc.wantJobCalls)
			}
			if tc.wantJobCalls > 0 {
				if procStateBeforeJobs != telemetry.LifecycleStateRunning || procPhaseBeforeJobs != "" {
					t.Fatalf("process state before jobs = (%q, %q), want (%q, %q)",
						procStateBeforeJobs, procPhaseBeforeJobs, telemetry.LifecycleStateRunning, "")
				}
			}
			assertDrained(t, reporter, tc.wantDraining)
		})
	}

	t.Run("parent cancel during preflight drains then releases unstarted job to initializing", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		preRegID := testJobUUID(0)
		reporter := newRecordingReporter(preRegID)
		drainingSeen := make(chan struct{})
		var drainingOnce sync.Once
		reporter.onMarkDraining = func() {
			drainingOnce.Do(func() { close(drainingSeen) })
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		var (
			jobCalls              atomic.Int32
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
			phase.IDBackfill: countingPhase("backfill", &jobCalls),
		})

		req := baseRunRequest(config.ModeBackfillOnly, store)
		req.Telemetry = reporter
		res, err := runner.Run(ctx, req)
		if err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if res.Status != phase.Interrupted || res.FinalLifecycleState != telemetry.LifecycleStateInterrupted {
			t.Fatalf("Run() = (%q, %q), want (%q, %q)", res.Status, res.FinalLifecycleState, phase.Interrupted, telemetry.LifecycleStateInterrupted)
		}
		if res.Jobs != nil {
			t.Fatalf("res.Jobs = %+v, want nil", res.Jobs)
		}
		if got := jobCalls.Load(); got != 0 {
			t.Fatalf("job phase calls = %d, want 0", got)
		}
		if snapshotWhileDraining.LifecycleState != telemetry.LifecycleStateDraining || snapshotWhileDraining.Phase != telemetry.PhasePreflight {
			t.Fatalf("draining process snapshot = (%q, %q), want (%q, %q)",
				snapshotWhileDraining.LifecycleState, snapshotWhileDraining.Phase, telemetry.LifecycleStateDraining, telemetry.PhasePreflight)
		}
		if len(snapshotWhileDraining.Jobs) != 1 {
			t.Fatalf("len(draining snapshot Jobs) = %d, want 1", len(snapshotWhileDraining.Jobs))
		}
		if snapshotWhileDraining.Jobs[0].LifecycleState != telemetry.LifecycleStateDraining || snapshotWhileDraining.Jobs[0].Phase != "" {
			t.Fatalf("draining unstarted job snapshot = (%q, %q), want (%q, %q)",
				snapshotWhileDraining.Jobs[0].LifecycleState, snapshotWhileDraining.Jobs[0].Phase, telemetry.LifecycleStateDraining, "")
		}
		if reporter.LifecycleState() != telemetry.LifecycleStateInterrupted || reporter.Phase() != telemetry.PhasePreflight {
			t.Fatalf("final process telemetry = (%q, %q), want (%q, %q)",
				reporter.LifecycleState(), reporter.Phase(), telemetry.LifecycleStateInterrupted, telemetry.PhasePreflight)
		}
		if reporter.Job(preRegID).LifecycleState() != telemetry.LifecycleStateInitializing || reporter.Job(preRegID).Phase() != "" {
			t.Fatalf("final unstarted job telemetry = (%q, %q), want (%q, %q)",
				reporter.Job(preRegID).LifecycleState(), reporter.Job(preRegID).Phase(), telemetry.LifecycleStateInitializing, "")
		}
		assertDrained(t, reporter, true)
	})
}

func TestRunner_Run_ExecutesJobsConcurrentlyAcrossAllModes(t *testing.T) {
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

			const jobCount = 3
			store, _ := openTestStore(t, false)
			tracker := telemetry.NewProcessTracker()
			barrier := newJobBarrier(jobCount)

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
			req.Config = makeTestConfig(jobCount)
			req.Telemetry = tracker
			res, err := pipeline.NewRunner(reg).Run(ctx, req)
			if err != nil {
				t.Fatalf("Run(%q) error = %v, want nil", tc.mode, err)
			}
			if len(res.Jobs) != jobCount {
				t.Fatalf("len(res.Jobs) = %d, want %d", len(res.Jobs), jobCount)
			}
			seenIDs := make(map[string]struct{}, jobCount)
			for i, jr := range res.Jobs {
				if !state.IsValidUUID(jr.JobID) {
					t.Fatalf("res.Jobs[%d].JobID = %q, want valid UUID", i, jr.JobID)
				}
				if _, dup := seenIDs[jr.JobID]; dup {
					t.Fatalf("duplicate JobID %q across jobs", jr.JobID)
				}
				seenIDs[jr.JobID] = struct{}{}
				if jr.Epoch != 1 || jr.Status != phase.Completed || jr.Err != nil {
					t.Fatalf("res.Jobs[%d] = %+v, want epoch=1 status=completed err=nil", i, jr)
				}
			}
		})
	}
}

func TestRunner_Run_ResumeTokenSkipBehavior(t *testing.T) {
	t.Parallel()

	t.Run("backfill-and-cdc skips capture-token when valid token exists", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		req := baseRunRequest(config.ModeBackfillAndCDC, store)
		jobID := ensureTestJob(t, store, req.Config, 0)
		seedValidResumeToken(t, store, jobID, "synthetic-token-1")
		var captureCalls atomic.Int32

		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDCaptureToken: countingPhase("capture-token", &captureCalls),
		})

		if _, err := runner.Run(context.Background(), req); err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if got := captureCalls.Load(); got != 0 {
			t.Fatalf("capture-token calls = %d, want 0", got)
		}
		jm := mustJobManifest(t, store, jobID)
		if got := jm.Steps["capture-token"].State; got != state.StepSkipped {
			t.Fatalf("capture-token state = %q, want %q", got, state.StepSkipped)
		}
	})

	t.Run("capture-resume-token executes even when valid token exists", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		req := baseRunRequest(config.ModeCaptureResumeToken, store)
		jobID := ensureTestJob(t, store, req.Config, 0)
		seedValidResumeToken(t, store, jobID, "synthetic-token-1")
		var captureCalls atomic.Int32

		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDCaptureToken: countingPhase("capture-token", &captureCalls),
		})

		if _, err := runner.Run(context.Background(), req); err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if got := captureCalls.Load(); got != 1 {
			t.Fatalf("capture-token calls = %d, want 1", got)
		}
		jm := mustJobManifest(t, store, jobID)
		if got := jm.Steps["capture-token"].State; got != state.StepCompleted {
			t.Fatalf("capture-token state = %q, want %q", got, state.StepCompleted)
		}
	})

	t.Run("corrupt active checkpoint fails closed", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		req := baseRunRequest(config.ModeBackfillAndCDC, store)
		jobID := ensureTestJob(t, store, req.Config, 0)
		seedValidResumeToken(t, store, jobID, "synthetic-token-1")
		cpPath, err := store.CheckpointPath(jobID, 1, 1)
		if err != nil {
			t.Fatalf("CheckpointPath(%s, 1, 1) error = %v", jobID, err)
		}
		if err := os.WriteFile(cpPath, []byte("{corrupt"), 0o600); err != nil {
			t.Fatalf("WriteFile(%q) error = %v", cpPath, err)
		}
		var captureCalls atomic.Int32

		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDCaptureToken: countingPhase("capture-token", &captureCalls),
		})

		res, err := runner.Run(context.Background(), req)
		if err == nil {
			t.Fatal("Run() error = nil, want corrupt checkpoint error")
		}
		if res.FinalLifecycleState != telemetry.LifecycleStateFailed {
			t.Fatalf("res.FinalLifecycleState = %q, want %q", res.FinalLifecycleState, telemetry.LifecycleStateFailed)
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
			if res.Jobs[0].Status != phase.Completed {
				t.Fatalf("res.Jobs[0].Status = %q, want %q", res.Jobs[0].Status, phase.Completed)
			}
			jm := mustJobManifest(t, store, res.Jobs[0].JobID)
			rec, ok := jm.Steps["backfill"]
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
			req := baseRunRequest(config.ModeBackfillAndCDC, store)
			jobID := ensureTestJob(t, store, req.Config, 0)
			seedValidResumeToken(t, store, jobID, "synthetic-token-1")
			if err := store.RecordStep(jobID, "backfill", tc.rec); err != nil {
				t.Fatalf("RecordStep(backfill) error = %v", err)
			}
			beforeJM := mustJobManifest(t, store, jobID)
			wantRec := beforeJM.Steps["backfill"]

			var captureCalls, backfillCalls atomic.Int32
			runner := newStubRunner(pipeline.PhaseRegistry{
				phase.IDCaptureToken: newFuncPhase("capture-token", func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
					captureCalls.Add(1)
					if err := commitValidResumeToken(store, env.JobID, "unexpected-fresh-token"); err != nil {
						return phase.PhaseResult{}, err
					}
					return phase.PhaseResult{Status: phase.Completed}, nil
				}),
				phase.IDBackfill: countingPhase("backfill", &backfillCalls),
			})

			res, err := runner.Run(context.Background(), req)
			if err != nil {
				t.Fatalf("Run() error = %v, want nil", err)
			}
			if res.Status != phase.Completed {
				t.Fatalf("res.Status = %q, want %q", res.Status, phase.Completed)
			}
			if captureCalls.Load() != 0 || backfillCalls.Load() != 0 {
				t.Fatalf("calls = (capture=%d, backfill=%d), want (0, 0)", captureCalls.Load(), backfillCalls.Load())
			}
			afterJM := mustJobManifest(t, store, jobID)
			gotRec := afterJM.Steps["backfill"]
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
			req := baseRunRequest(config.ModeBackfillAndCDC, store)
			jobID := ensureTestJob(t, store, req.Config, 0)
			if err := store.RecordStep(jobID, "backfill", tc.rec); err != nil {
				t.Fatalf("RecordStep(backfill) error = %v", err)
			}

			var captureCalls, backfillCalls atomic.Int32
			runner := newStubRunner(pipeline.PhaseRegistry{
				phase.IDCaptureToken: newFuncPhase("capture-token", func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
					captureCalls.Add(1)
					if err := commitValidResumeToken(store, env.JobID, "post-backfill-token"); err != nil {
						return phase.PhaseResult{}, err
					}
					return phase.PhaseResult{Status: phase.Completed}, nil
				}),
				phase.IDBackfill: countingPhase("backfill", &backfillCalls),
			})

			res, err := runner.Run(context.Background(), req)
			if !errors.Is(err, pipeline.ErrInvalidResumeState) {
				t.Fatalf("Run() error = %v, want errors.Is(ErrInvalidResumeState)", err)
			}
			if res.FinalLifecycleState != telemetry.LifecycleStateFailed {
				t.Fatalf("res.FinalLifecycleState = %q, want %q", res.FinalLifecycleState, telemetry.LifecycleStateFailed)
			}
			if captureCalls.Load() != 0 || backfillCalls.Load() != 0 {
				t.Fatalf("calls = (capture=%d, backfill=%d), want (0, 0)", captureCalls.Load(), backfillCalls.Load())
			}
		})
	}

	t.Run("completed with corrupt checkpoint fails before capture-token without ErrInvalidResumeState", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		req := baseRunRequest(config.ModeBackfillAndCDC, store)
		jobID := ensureTestJob(t, store, req.Config, 0)
		seedValidResumeToken(t, store, jobID, "synthetic-token-1")
		if err := store.RecordStep(jobID, "backfill", state.StepRecord{State: state.StepCompleted}); err != nil {
			t.Fatalf("RecordStep(backfill) error = %v", err)
		}
		cpPath, err := store.CheckpointPath(jobID, 1, 1)
		if err != nil {
			t.Fatalf("CheckpointPath(%s, 1, 1) error = %v", jobID, err)
		}
		if err := os.WriteFile(cpPath, []byte("{corrupt"), 0o600); err != nil {
			t.Fatalf("WriteFile(%q) error = %v", cpPath, err)
		}

		var captureCalls, backfillCalls atomic.Int32
		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDCaptureToken: countingPhase("capture-token", &captureCalls),
			phase.IDBackfill:     countingPhase("backfill", &backfillCalls),
		})

		res, err := runner.Run(context.Background(), req)
		if err == nil {
			t.Fatal("Run() error = nil, want corrupt checkpoint error")
		}
		if errors.Is(err, pipeline.ErrInvalidResumeState) {
			t.Fatalf("Run() error = %v, must not wrap ErrInvalidResumeState", err)
		}
		if res.FinalLifecycleState != telemetry.LifecycleStateFailed {
			t.Fatalf("res.FinalLifecycleState = %q, want %q", res.FinalLifecycleState, telemetry.LifecycleStateFailed)
		}
		if captureCalls.Load() != 0 || backfillCalls.Load() != 0 {
			t.Fatalf("calls = (capture=%d, backfill=%d), want (0, 0)", captureCalls.Load(), backfillCalls.Load())
		}
	})

	t.Run("in_progress backfill re-runs on resume", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		req := baseRunRequest(config.ModeBackfillAndCDC, store)
		jobID := ensureTestJob(t, store, req.Config, 0)
		if err := store.RecordStep(jobID, "backfill", state.StepRecord{State: state.StepInProgress}); err != nil {
			t.Fatalf("RecordStep(backfill) error = %v", err)
		}
		var backfillCalls atomic.Int32
		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDBackfill: countingPhase("backfill", &backfillCalls),
		})

		if _, err := runner.Run(context.Background(), req); err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if got := backfillCalls.Load(); got != 1 {
			t.Fatalf("backfill calls = %d, want 1", got)
		}
		jm := mustJobManifest(t, store, jobID)
		if got := jm.Steps["backfill"].State; got != state.StepCompleted {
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
		res, err := runner.Run(context.Background(), req)
		if err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if got := len(dlq.recordedCalls()); got != 1 {
			t.Fatalf("DLQ CountUnresolved calls = %d, want 1 (backfill-gate only)", got)
		}
		jm := mustJobManifest(t, store, res.Jobs[0].JobID)
		rec := jm.Steps["auto-retry-dlq"]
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
		res, err := runner.Run(context.Background(), req)
		if err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if got := retryCalls.Load(); got != 0 {
			t.Fatalf("retry-dlq calls = %d, want 0", got)
		}
		jm := mustJobManifest(t, store, res.Jobs[0].JobID)
		rec := jm.Steps["auto-retry-dlq"]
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
			fn: func(_ context.Context, _ string, _ string) (int64, error) {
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
		res, err := runner.Run(context.Background(), req)
		if err != nil {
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
		jobID := res.Jobs[0].JobID
		wantCalls := []dlqCall{
			{jobID: jobID, dlqPhase: state.DLQPhaseBackfill},
			{jobID: jobID, dlqPhase: state.DLQPhaseBackfill},
		}
		if diff := cmp.Diff(wantCalls, dlq.recordedCalls(), cmp.AllowUnexported(dlqCall{})); diff != "" {
			t.Fatalf("DLQ calls mismatch (-want +got):\n%s", diff)
		}
		jm := mustJobManifest(t, store, jobID)
		if got := jm.Steps["auto-retry-dlq"].State; got != state.StepCompleted {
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
			wantSubstring: `step "auto-retry-dlq": DLQ inspector is nil`,
		},
		{
			name:          "inspector error",
			dlq:           &fakeDLQInspector{err: errInspector},
			wantErrTarget: errInspector,
			wantSubstring: `step "auto-retry-dlq":`,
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
			if res.FinalLifecycleState != telemetry.LifecycleStateFailed {
				t.Fatalf("res.FinalLifecycleState = %q, want %q", res.FinalLifecycleState, telemetry.LifecycleStateFailed)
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
		mode          config.Mode
		wantJobPhases []telemetry.Phase
	}{
		{
			mode:          config.ModeCDCOnly,
			wantJobPhases: nil,
		},
		{
			mode: config.ModeBackfillAndCDC,
			wantJobPhases: []telemetry.Phase{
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
				reporter := newRecordingReporter()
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
				if res.FinalLifecycleState != telemetry.LifecycleStateFailed {
					t.Fatalf("res.FinalLifecycleState = %q, want %q", res.FinalLifecycleState, telemetry.LifecycleStateFailed)
				}
				jobID := res.Jobs[0].JobID
				if reporter.LifecycleState() != telemetry.LifecycleStateFailed || reporter.Phase() != "" {
					t.Fatalf("process telemetry = (%q, %q), want (%q, %q)",
						reporter.LifecycleState(), reporter.Phase(), telemetry.LifecycleStateFailed, "")
				}
				if reporter.Job(jobID).LifecycleState() != telemetry.LifecycleStateFailed || reporter.Job(jobID).Phase() != "" {
					t.Fatalf("job telemetry = (%q, %q), want (%q, %q)",
						reporter.Job(jobID).LifecycleState(), reporter.Job(jobID).Phase(), telemetry.LifecycleStateFailed, "")
				}
				if got := cdcCalls.Load(); got != 0 {
					t.Fatalf("streaming-cdc calls = %d, want 0", got)
				}
				jm := mustJobManifest(t, store, jobID)
				if _, exists := jm.Steps["backfill-gate"]; exists {
					t.Fatalf("backfill-gate must not be persisted in manifest steps: %+v", jm.Steps)
				}
				wantProcPhases := []telemetry.Phase{telemetry.PhasePreflight}
				if diff := cmp.Diff(wantProcPhases, reporter.recordedPhases()); diff != "" {
					t.Fatalf("recorded process phases mismatch (-want +got):\n%s", diff)
				}
				if diff := cmp.Diff(mc.wantJobPhases, reporter.recordedJobPhases(jobID)); diff != "" {
					t.Fatalf("recorded job phases mismatch (-want +got):\n%s", diff)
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

	store, stateDir := openTestStore(t, false)
	req := baseRunRequest(config.ModeBackfillAndCDC, store)
	secretSentinels := []string{
		"rollover-src-user",
		"p@ss:rollover-src!",
		"rollover-dst-user",
		"tok@rollover-oauth",
		"rollover-keyfile-pw",
		"rollover-auth-prop",
	}
	req.Config.DatabasePairs[0].Source.ConnectionString = "mongodb://rollover-src-user:p@ss:rollover-src!@src-0.example.com:27017/admin?tlsCertificateKeyFilePassword=rollover-keyfile-pw"
	req.Config.DatabasePairs[0].Target.ConnectionString = "mongodb://rollover-dst-user:tok@rollover-oauth@dst-0.example.com:27017/app?authMechanismProperties=TOKEN:rollover-auth-prop"
	jobID := ensureTestJob(t, store, req.Config, 0)
	seedValidResumeToken(t, store, jobID, "epoch-1-token")
	epoch1Dir, err := store.EpochDir(jobID, 1)
	if err != nil {
		t.Fatalf("EpochDir(%s, 1) error = %v", jobID, err)
	}
	epoch1ConfigPath, err := store.EpochConfigPath(jobID, 1)
	if err != nil {
		t.Fatalf("EpochConfigPath(%s, 1) error = %v", jobID, err)
	}
	beforeEpoch1Config, err := os.ReadFile(epoch1ConfigPath)
	if err != nil {
		t.Fatalf("ReadFile(%q) error = %v", epoch1ConfigPath, err)
	}
	artifactPath := filepath.Join(epoch1Dir, "artifact.txt")
	if err := os.WriteFile(artifactPath, []byte("epoch-1-artifact"), 0o600); err != nil {
		t.Fatalf("WriteFile(%q) error = %v", artifactPath, err)
	}

	reporter := newRecordingReporter()
	var logBuf bytes.Buffer
	testLog := logger.New()
	testLog.SetOutput(&logBuf)

	var (
		trace               []stepTrace
		docsInEpoch2Capture int64 = -1
	)
	dlq := &fakeDLQInspector{
		fn: func(_ context.Context, _ string, _ string) (int64, error) {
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
				env.JobReporter().RegisterSource(telemetry.PhaseBackfill, telemetry.JobCounterFunc(func() telemetry.JobCounters {
					return telemetry.JobCounters{Backfill: telemetry.BackfillCounters{DocsApplied: 77}}
				}))
				return phase.PhaseResult{Signal: phase.SignalResetRecoveryEpoch}, nil
			}
			return phase.PhaseResult{Status: phase.Completed}, nil
		}),
	})

	req.DLQ = dlq
	req.Telemetry = reporter
	req.Log = testLog
	req.RecoveryEpochRetryBudget = intPtr(1)
	res, err := runner.Run(context.Background(), req)
	if err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}
	wantRes := pipeline.RunResult{
		Status:              phase.Completed,
		FinalLifecycleState: telemetry.LifecycleStateDone,
		Jobs: []pipeline.JobResult{
			{JobID: jobID, Epoch: 2, EpochResets: 1, Status: phase.Completed},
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
	afterEpoch1Config, err := os.ReadFile(epoch1ConfigPath)
	if err != nil {
		t.Fatalf("ReadFile(%q) after rollover error = %v", epoch1ConfigPath, err)
	}
	if !bytes.Equal(beforeEpoch1Config, afterEpoch1Config) {
		t.Fatal("e0001/config-snapshot.json was modified during epoch rollover")
	}
	if _, ok, err := store.LoadEpochConfig(jobID, 2); err != nil || !ok {
		t.Fatalf("LoadEpochConfig(%s, 2) = (ok=%v, err=%v), want (true, nil)", jobID, ok, err)
	}
	epoch2ConfigPath, err := store.EpochConfigPath(jobID, 2)
	if err != nil {
		t.Fatalf("EpochConfigPath(%s, 2) error = %v", jobID, err)
	}
	epoch2ConfigBytes, err := os.ReadFile(epoch2ConfigPath)
	if err != nil {
		t.Fatalf("ReadFile(%q) error = %v", epoch2ConfigPath, err)
	}
	manifestPath := filepath.Join(stateDir, "manifest.json")
	manifestBytes, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatalf("ReadFile(%q) error = %v", manifestPath, err)
	}
	epoch2Dir, err := store.EpochDir(jobID, 2)
	if err != nil {
		t.Fatalf("EpochDir(%s, 2) error = %v", jobID, err)
	}
	if info, err := os.Stat(epoch2Dir); err != nil || !info.IsDir() {
		t.Fatalf("os.Stat(%q) = (%v, %v), want existing directory", epoch2Dir, info, err)
	}
	jm := mustJobManifest(t, store, jobID)
	if jm.ActiveEpoch != 2 || jm.EpochResetCount != 1 {
		t.Fatalf("JobManifest(%s) = (epoch=%d, resetCount=%d), want (2, 1)", jobID, jm.ActiveEpoch, jm.EpochResetCount)
	}

	logOutput := logBuf.String()
	for _, wantField := range []string{
		"level=warning",
		"jobID=" + jobID,
		"fromEpoch=1",
		"toEpoch=2",
		"epochResetCount=1",
		"step=streaming-cdc",
	} {
		if !strings.Contains(logOutput, wantField) {
			t.Errorf("rollover WARN log missing %q:\n%s", wantField, logOutput)
		}
	}
	for _, artifact := range []struct {
		name string
		data string
	}{
		{name: "manifest.json", data: string(manifestBytes)},
		{name: "e0001/config-snapshot.json", data: string(afterEpoch1Config)},
		{name: "e0002/config-snapshot.json", data: string(epoch2ConfigBytes)},
		{name: "rollover WARN log", data: logOutput},
	} {
		for _, secret := range secretSentinels {
			if strings.Contains(artifact.data, secret) {
				t.Errorf("%s leaked secret sentinel %q", artifact.name, secret)
			}
		}
	}

	if reporter.LifecycleState() != telemetry.LifecycleStateDone || reporter.Phase() != "" {
		t.Fatalf("process telemetry = (%q, %q), want (%q, %q)",
			reporter.LifecycleState(), reporter.Phase(), telemetry.LifecycleStateDone, "")
	}
	if reporter.Job(jobID).LifecycleState() != telemetry.LifecycleStateDone || reporter.Job(jobID).Phase() != "" {
		t.Fatalf("job telemetry = (%q, %q), want (%q, %q)",
			reporter.Job(jobID).LifecycleState(), reporter.Job(jobID).Phase(), telemetry.LifecycleStateDone, "")
	}
	wantProcPhases := []telemetry.Phase{
		telemetry.PhasePreflight,
	}
	if diff := cmp.Diff(wantProcPhases, reporter.recordedPhases()); diff != "" {
		t.Fatalf("recorded process phases mismatch (-want +got):\n%s", diff)
	}
	wantJobPhases := []telemetry.Phase{
		telemetry.PhaseBackfill,
		telemetry.PhaseStreamingCDC,
		telemetry.PhaseCaptureResumeToken,
		telemetry.PhaseBackfill,
		telemetry.PhaseStreamingCDC,
	}
	if diff := cmp.Diff(wantJobPhases, reporter.recordedJobPhases(jobID)); diff != "" {
		t.Fatalf("recorded job phases mismatch (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff([]string{jobID}, reporter.recordedClearedJobs()); diff != "" {
		t.Fatalf("cleared jobs mismatch (-want +got):\n%s", diff)
	}
}

func TestRunner_Run_RecoveryEpochEdgeCases(t *testing.T) {
	t.Parallel()

	t.Run("default nil budget fails closed at epoch 1 with ErrRecoveryEpochBudgetExhausted", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		reporter := newRecordingReporter()
		sawAllowReset := true
		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDStreamingCDC: newFuncPhase("streaming-cdc", func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				sawAllowReset = env.AllowEpochReset
				return phase.PhaseResult{Signal: phase.SignalResetRecoveryEpoch}, nil
			}),
		})

		req := baseRunRequest(config.ModeBackfillAndCDC, store)
		req.Telemetry = reporter
		res, err := runner.Run(context.Background(), req)
		if !errors.Is(err, pipeline.ErrRecoveryEpochBudgetExhausted) {
			t.Fatalf("Run() error = %v, want errors.Is(ErrRecoveryEpochBudgetExhausted)", err)
		}
		if res.FinalLifecycleState != telemetry.LifecycleStateFailed {
			t.Fatalf("res.FinalLifecycleState = %q, want %q", res.FinalLifecycleState, telemetry.LifecycleStateFailed)
		}
		if sawAllowReset {
			t.Fatal("env.AllowEpochReset = true, want false when RecoveryEpochRetryBudget is nil (default 0)")
		}
		jobID := res.Jobs[0].JobID
		if res.Jobs[0].Epoch != 1 || res.Jobs[0].EpochResets != 0 {
			t.Fatalf("res.Jobs[0] = %+v, want epoch=1 epochResets=0", res.Jobs[0])
		}
		if reporter.Job(jobID).LifecycleState() != telemetry.LifecycleStateFailed || reporter.Job(jobID).Phase() != telemetry.PhaseStreamingCDC {
			t.Fatalf("job telemetry = (%q, %q), want (%q, %q)",
				reporter.Job(jobID).LifecycleState(), reporter.Job(jobID).Phase(), telemetry.LifecycleStateFailed, telemetry.PhaseStreamingCDC)
		}
		if got := reporter.recordedClearedJobs(); got != nil {
			t.Fatalf("cleared jobs = %v, want nil", got)
		}
		jm := mustJobManifest(t, store, jobID)
		if jm.ActiveEpoch != 1 || jm.EpochResetCount != 0 || jm.Steps["streaming-cdc"].State != state.StepInProgress {
			t.Fatalf("JobManifest(%s) = (epoch=%d, resets=%d, cdc=%q), want (1, 0, in_progress)",
				jobID, jm.ActiveEpoch, jm.EpochResetCount, jm.Steps["streaming-cdc"].State)
		}
	})

	t.Run("second signal exhausts explicit budget of 1", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		reporter := newRecordingReporter()
		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDStreamingCDC: staticPhase("streaming-cdc", phase.PhaseResult{Signal: phase.SignalResetRecoveryEpoch}, nil),
		})

		req := baseRunRequest(config.ModeBackfillAndCDC, store)
		req.Telemetry = reporter
		req.RecoveryEpochRetryBudget = intPtr(1)
		res, err := runner.Run(context.Background(), req)
		if !errors.Is(err, pipeline.ErrRecoveryEpochBudgetExhausted) {
			t.Fatalf("Run() error = %v, want errors.Is(ErrRecoveryEpochBudgetExhausted)", err)
		}
		if res.FinalLifecycleState != telemetry.LifecycleStateFailed {
			t.Fatalf("res.FinalLifecycleState = %q, want %q", res.FinalLifecycleState, telemetry.LifecycleStateFailed)
		}
		jobID := res.Jobs[0].JobID
		if res.Jobs[0].Epoch != 2 || res.Jobs[0].EpochResets != 1 {
			t.Fatalf("res.Jobs[0] = %+v, want epoch=2 epochResets=1", res.Jobs[0])
		}
		if reporter.LifecycleState() != telemetry.LifecycleStateFailed || reporter.Phase() != "" {
			t.Fatalf("process telemetry = (%q, %q), want (%q, %q)",
				reporter.LifecycleState(), reporter.Phase(), telemetry.LifecycleStateFailed, "")
		}
		if reporter.Job(jobID).LifecycleState() != telemetry.LifecycleStateFailed || reporter.Job(jobID).Phase() != telemetry.PhaseStreamingCDC {
			t.Fatalf("job telemetry = (%q, %q), want (%q, %q)",
				reporter.Job(jobID).LifecycleState(), reporter.Job(jobID).Phase(), telemetry.LifecycleStateFailed, telemetry.PhaseStreamingCDC)
		}
		if diff := cmp.Diff([]string{jobID}, reporter.recordedClearedJobs()); diff != "" {
			t.Fatalf("cleared jobs mismatch (-want +got):\n%s", diff)
		}
		jm := mustJobManifest(t, store, jobID)
		if jm.ActiveEpoch != 2 || jm.EpochResetCount != 1 || jm.Steps["streaming-cdc"].State != state.StepInProgress {
			t.Fatalf("JobManifest(%s) = (epoch=%d, resets=%d, cdc=%q), want (2, 1, in_progress)",
				jobID, jm.ActiveEpoch, jm.EpochResetCount, jm.Steps["streaming-cdc"].State)
		}
	})

	t.Run("explicit budget 0 disables recovery epoch reset", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		reporter := newRecordingReporter()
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
		if res.FinalLifecycleState != telemetry.LifecycleStateFailed {
			t.Fatalf("res.FinalLifecycleState = %q, want %q", res.FinalLifecycleState, telemetry.LifecycleStateFailed)
		}
		if sawAllowReset {
			t.Fatal("env.AllowEpochReset = true, want false when budget is 0")
		}
		jobID := res.Jobs[0].JobID
		if res.Jobs[0].Epoch != 1 || res.Jobs[0].EpochResets != 0 {
			t.Fatalf("res.Jobs[0] = %+v, want epoch=1 epochResets=0", res.Jobs[0])
		}
		if reporter.LifecycleState() != telemetry.LifecycleStateFailed || reporter.Phase() != "" {
			t.Fatalf("process telemetry = (%q, %q), want (%q, %q)",
				reporter.LifecycleState(), reporter.Phase(), telemetry.LifecycleStateFailed, "")
		}
		if reporter.Job(jobID).LifecycleState() != telemetry.LifecycleStateFailed || reporter.Job(jobID).Phase() != telemetry.PhaseStreamingCDC {
			t.Fatalf("job telemetry = (%q, %q), want (%q, %q)",
				reporter.Job(jobID).LifecycleState(), reporter.Job(jobID).Phase(), telemetry.LifecycleStateFailed, telemetry.PhaseStreamingCDC)
		}
		if got := reporter.recordedClearedJobs(); got != nil {
			t.Fatalf("cleared jobs = %v, want nil", got)
		}
		jm := mustJobManifest(t, store, jobID)
		if jm.ActiveEpoch != 1 || jm.EpochResetCount != 0 || jm.Steps["streaming-cdc"].State != state.StepInProgress {
			t.Fatalf("JobManifest(%s) = (epoch=%d, resets=%d, cdc=%q), want (1, 0, in_progress)",
				jobID, jm.ActiveEpoch, jm.EpochResetCount, jm.Steps["streaming-cdc"].State)
		}
	})

	t.Run("AdvanceEpoch error locks failed streaming-cdc without clearing sources", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		reporter := newRecordingReporter()
		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDStreamingCDC: newFuncPhase("streaming-cdc", func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				env.JobReporter().RegisterSource(telemetry.PhaseBackfill, telemetry.JobCounterFunc(func() telemetry.JobCounters {
					return telemetry.JobCounters{Backfill: telemetry.BackfillCounters{DocsApplied: 42}}
				}))
				if err := store.Close(); err != nil {
					return phase.PhaseResult{}, err
				}
				return phase.PhaseResult{Signal: phase.SignalResetRecoveryEpoch}, nil
			}),
		})

		req := baseRunRequest(config.ModeBackfillAndCDC, store)
		req.Telemetry = reporter
		req.RecoveryEpochRetryBudget = intPtr(1)
		res, err := runner.Run(context.Background(), req)
		if !errors.Is(err, state.ErrStoreClosed) {
			t.Fatalf("Run() error = %v, want errors.Is(state.ErrStoreClosed)", err)
		}
		if res.FinalLifecycleState != telemetry.LifecycleStateFailed {
			t.Fatalf("res.FinalLifecycleState = %q, want %q", res.FinalLifecycleState, telemetry.LifecycleStateFailed)
		}
		if len(res.Jobs) != 1 || res.Jobs[0].Epoch != 1 || res.Jobs[0].EpochResets != 0 {
			t.Fatalf("res.Jobs = %+v, want single job with epoch=1 epochResets=0", res.Jobs)
		}
		jobID := res.Jobs[0].JobID
		if reporter.LifecycleState() != telemetry.LifecycleStateFailed || reporter.Phase() != "" {
			t.Fatalf("process telemetry = (%q, %q), want (%q, %q)",
				reporter.LifecycleState(), reporter.Phase(), telemetry.LifecycleStateFailed, "")
		}
		if reporter.Job(jobID).LifecycleState() != telemetry.LifecycleStateFailed || reporter.Job(jobID).Phase() != telemetry.PhaseStreamingCDC {
			t.Fatalf("job telemetry = (%q, %q), want (%q, %q)",
				reporter.Job(jobID).LifecycleState(), reporter.Job(jobID).Phase(), telemetry.LifecycleStateFailed, telemetry.PhaseStreamingCDC)
		}
		if got := reporter.recordedClearedJobs(); got != nil {
			t.Fatalf("cleared jobs = %v, want nil", got)
		}
		raw := reporter.CollectRawCounters()
		if len(raw.Jobs) != 1 {
			t.Fatalf("len(raw.Jobs) = %d, want 1", len(raw.Jobs))
		}
		if got := raw.Jobs[0].Counters.Backfill.DocsApplied; got != 42 {
			t.Fatalf("raw.Jobs[0].Counters.Backfill.DocsApplied = %d, want 42", got)
		}
	})

	t.Run("subsequent Run receives fresh per-run retry budget while lifetime counter increments", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDCaptureToken: newFuncPhase("capture-token", func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				if err := commitValidResumeToken(store, env.JobID, fmt.Sprintf("epoch-%d-token", env.Epoch)); err != nil {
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
		req.RecoveryEpochRetryBudget = intPtr(1)
		first, err := runner.Run(context.Background(), req)
		if err != nil {
			t.Fatalf("first Run() error = %v, want nil", err)
		}
		jobID := first.Jobs[0].JobID
		if first.Jobs[0].Epoch != 2 || first.Jobs[0].EpochResets != 1 {
			t.Fatalf("first Run().Jobs[0] = %+v, want epoch=2 epochResets=1", first.Jobs[0])
		}

		second, err := runner.Run(context.Background(), req)
		if err != nil {
			t.Fatalf("second Run() error = %v, want nil", err)
		}
		if second.Jobs[0].JobID != jobID || second.Jobs[0].Epoch != 3 || second.Jobs[0].EpochResets != 1 {
			t.Fatalf("second Run().Jobs[0] = %+v, want jobID=%s epoch=3 epochResets=1", second.Jobs[0], jobID)
		}
		jm := mustJobManifest(t, store, jobID)
		if jm.ActiveEpoch != 3 || jm.EpochResetCount != 2 {
			t.Fatalf("JobManifest(%s) = (epoch=%d, resets=%d), want (3, 2)", jobID, jm.ActiveEpoch, jm.EpochResetCount)
		}
	})

	t.Run("reset is isolated to signaling job while sibling stays in epoch 1 with counters intact", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		reporter := newRecordingReporter()
		cdcBarrier := newJobBarrier(2)
		job0InEpoch2 := make(chan struct{})
		job1Checked := make(chan struct{})
		var (
			job1ObservedRaw         telemetry.RawCounters
			job0Epoch2BackfillPhase telemetry.Phase
			job0Epoch2CDCPhase      telemetry.Phase
		)

		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDCaptureToken: newFuncPhase("capture-token", func(ctx context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				if env.Job.Source.Database == "src_db_0" && env.Epoch == 2 {
					close(job0InEpoch2)
					select {
					case <-job1Checked:
					case <-ctx.Done():
						return phase.PhaseResult{}, ctx.Err()
					}
				}
				return phase.PhaseResult{Status: phase.Completed}, nil
			}),
			phase.IDBackfill: newFuncPhase("backfill", func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				if env.Job.Source.Database == "src_db_0" && env.Epoch == 2 {
					job0Epoch2BackfillPhase = env.JobReporter().Phase()
				}
				return phase.PhaseResult{Status: phase.Completed}, nil
			}),
			phase.IDStreamingCDC: newFuncPhase("streaming-cdc", func(ctx context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				if env.Epoch == 1 {
					docs := int64(10)
					if env.Job.Source.Database == "src_db_1" {
						docs = 55
					}
					env.JobReporter().RegisterSource(telemetry.PhaseBackfill, telemetry.JobCounterFunc(func() telemetry.JobCounters {
						return telemetry.JobCounters{Backfill: telemetry.BackfillCounters{DocsApplied: docs}}
					}))
					if err := cdcBarrier.wait(ctx); err != nil {
						return phase.PhaseResult{}, err
					}
					if env.Job.Source.Database == "src_db_0" {
						return phase.PhaseResult{Signal: phase.SignalResetRecoveryEpoch}, nil
					}
					select {
					case <-job0InEpoch2:
					case <-ctx.Done():
						return phase.PhaseResult{}, ctx.Err()
					}
					job1ObservedRaw = env.Telemetry.CollectRawCounters()
					close(job1Checked)
				} else if env.Job.Source.Database == "src_db_0" && env.Epoch == 2 {
					job0Epoch2CDCPhase = env.JobReporter().Phase()
				}
				return phase.PhaseResult{Status: phase.Completed}, nil
			}),
		})

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		req := baseRunRequest(config.ModeBackfillAndCDC, store)
		req.Config = makeTestConfig(2)
		req.Telemetry = reporter
		req.RecoveryEpochRetryBudget = intPtr(1)
		res, err := runner.Run(ctx, req)
		if err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if res.FinalLifecycleState != telemetry.LifecycleStateDone {
			t.Fatalf("res.FinalLifecycleState = %q, want %q", res.FinalLifecycleState, telemetry.LifecycleStateDone)
		}
		job0ID, job1ID := res.Jobs[0].JobID, res.Jobs[1].JobID
		wantJobs := []pipeline.JobResult{
			{JobID: job0ID, Epoch: 2, EpochResets: 1, Status: phase.Completed},
			{JobID: job1ID, Epoch: 1, EpochResets: 0, Status: phase.Completed},
		}
		if diff := cmp.Diff(wantJobs, res.Jobs); diff != "" {
			t.Fatalf("res.Jobs mismatch (-want +got):\n%s", diff)
		}
		if job1ObservedRaw.LifecycleState != telemetry.LifecycleStateRunning || job1ObservedRaw.Phase != "" {
			t.Fatalf("process snapshot during rollover = (%q, %q), want (%q, %q)",
				job1ObservedRaw.LifecycleState, job1ObservedRaw.Phase, telemetry.LifecycleStateRunning, "")
		}
		if len(job1ObservedRaw.Jobs) != 2 {
			t.Fatalf("len(raw.Jobs) = %d, want 2", len(job1ObservedRaw.Jobs))
		}
		rawJob0 := findJobRaw(t, job1ObservedRaw, job0ID)
		rawJob1 := findJobRaw(t, job1ObservedRaw, job1ID)
		if rawJob0.LifecycleState != telemetry.LifecycleStateRunning || rawJob0.Phase != telemetry.PhaseCaptureResumeToken {
			t.Fatalf("job 0 during epoch-2 capture = (%q, %q), want (%q, %q)",
				rawJob0.LifecycleState, rawJob0.Phase, telemetry.LifecycleStateRunning, telemetry.PhaseCaptureResumeToken)
		}
		if rawJob1.LifecycleState != telemetry.LifecycleStateRunning || rawJob1.Phase != telemetry.PhaseStreamingCDC {
			t.Fatalf("job 1 during job 0 rollover = (%q, %q), want (%q, %q)",
				rawJob1.LifecycleState, rawJob1.Phase, telemetry.LifecycleStateRunning, telemetry.PhaseStreamingCDC)
		}
		if got := rawJob1.Counters.Backfill.DocsApplied; got != 55 {
			t.Fatalf("job 1 DocsApplied after job 0 reset = %d, want 55", got)
		}
		if got := job1ObservedRaw.Backfill.DocsApplied; got != 55 {
			t.Fatalf("total DocsApplied after job 0 reset = %d, want 55", got)
		}
		if job0Epoch2BackfillPhase != telemetry.PhaseBackfill {
			t.Fatalf("job 0 Phase() during epoch-2 backfill = %q, want %q", job0Epoch2BackfillPhase, telemetry.PhaseBackfill)
		}
		if job0Epoch2CDCPhase != telemetry.PhaseStreamingCDC {
			t.Fatalf("job 0 Phase() during epoch-2 streaming-cdc = %q, want %q", job0Epoch2CDCPhase, telemetry.PhaseStreamingCDC)
		}
		if diff := cmp.Diff([]string{job0ID}, reporter.recordedClearedJobs()); diff != "" {
			t.Fatalf("cleared jobs mismatch (-want +got):\n%s", diff)
		}
		wantProcPhases := []telemetry.Phase{telemetry.PhasePreflight}
		if diff := cmp.Diff(wantProcPhases, reporter.recordedPhases()); diff != "" {
			t.Fatalf("recorded process phases mismatch (-want +got):\n%s", diff)
		}
		wantJob0Phases := []telemetry.Phase{
			telemetry.PhaseCaptureResumeToken,
			telemetry.PhaseBackfill,
			telemetry.PhaseStreamingCDC,
			telemetry.PhaseCaptureResumeToken,
			telemetry.PhaseBackfill,
			telemetry.PhaseStreamingCDC,
		}
		if diff := cmp.Diff(wantJob0Phases, reporter.recordedJobPhases(job0ID)); diff != "" {
			t.Fatalf("recorded job 0 phases mismatch (-want +got):\n%s", diff)
		}
		wantJob1Phases := []telemetry.Phase{
			telemetry.PhaseCaptureResumeToken,
			telemetry.PhaseBackfill,
			telemetry.PhaseStreamingCDC,
		}
		if diff := cmp.Diff(wantJob1Phases, reporter.recordedJobPhases(job1ID)); diff != "" {
			t.Fatalf("recorded job 1 phases mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("cdc-only returns ErrEpochResetNotAllowed", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDStreamingCDC: staticPhase("streaming-cdc", phase.PhaseResult{Signal: phase.SignalResetRecoveryEpoch}, nil),
		})

		res, err := runner.Run(context.Background(), baseRunRequest(config.ModeCDCOnly, store))
		if !errors.Is(err, pipeline.ErrEpochResetNotAllowed) {
			t.Fatalf("Run() error = %v, want errors.Is(ErrEpochResetNotAllowed)", err)
		}
		jm := mustJobManifest(t, store, res.Jobs[0].JobID)
		if jm.ActiveEpoch != 1 || jm.Steps["streaming-cdc"].State != state.StepInProgress {
			t.Fatalf("JobManifest = (epoch=%d, cdc=%q), want (1, in_progress)", jm.ActiveEpoch, jm.Steps["streaming-cdc"].State)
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

		res, err := runner.Run(context.Background(), baseRunRequest(config.ModeBackfillAndCDC, store))
		if !errors.Is(err, errBoom) {
			t.Fatalf("Run() error = %v, want errors.Is(errBoom)", err)
		}
		if errors.Is(err, pipeline.ErrRecoveryEpochBudgetExhausted) || errors.Is(err, pipeline.ErrEpochResetNotAllowed) || errors.Is(err, pipeline.ErrEpochResetDryRun) {
			t.Fatalf("Run() error = %v, must not wrap epoch reset sentinel", err)
		}
		jm := mustJobManifest(t, store, res.Jobs[0].JobID)
		if jm.ActiveEpoch != 1 || jm.Steps["streaming-cdc"].State != state.StepInProgress {
			t.Fatalf("JobManifest = (epoch=%d, cdc=%q), want (1, in_progress)", jm.ActiveEpoch, jm.Steps["streaming-cdc"].State)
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
		t.Run("invalid job outcome/"+tc.name, func(t *testing.T) {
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
			if res.FinalLifecycleState != telemetry.LifecycleStateFailed {
				t.Fatalf("res.FinalLifecycleState = %q, want %q", res.FinalLifecycleState, telemetry.LifecycleStateFailed)
			}
			jm := mustJobManifest(t, store, res.Jobs[0].JobID)
			if jm.ActiveEpoch != 1 || jm.Steps["backfill"].State != state.StepInProgress {
				t.Fatalf("JobManifest = (epoch=%d, backfill=%q), want (1, in_progress)", jm.ActiveEpoch, jm.Steps["backfill"].State)
			}
		})
	}
}

func TestRunner_Run_DryRunReadOnlyImmutability(t *testing.T) {
	t.Parallel()

	t.Run("absent state directory assigns ephemeral UUID v4 and defaults to epoch 1 without creating files", func(t *testing.T) {
		t.Parallel()

		store, stateDir := openTestStore(t, true)
		tracker := telemetry.NewProcessTracker()
		var (
			observedEpoch int
			observedJobID string
		)
		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDBackfill: newFuncPhase("backfill", func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				observedEpoch = env.Epoch
				observedJobID = env.JobID
				return phase.PhaseResult{Status: phase.Completed}, nil
			}),
		})

		req := baseRunRequest(config.ModeBackfillAndCDC, store)
		req.Telemetry = tracker
		res, err := runner.Run(context.Background(), req)
		if err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if len(res.Jobs) != 1 || !state.IsValidUUID(res.Jobs[0].JobID) {
			t.Fatalf("res.Jobs = %+v, want 1 job with valid ephemeral UUID v4", res.Jobs)
		}
		if observedJobID != res.Jobs[0].JobID {
			t.Fatalf("observed env.JobID = %q, want %q", observedJobID, res.Jobs[0].JobID)
		}
		if observedEpoch != 1 || res.Jobs[0].Epoch != 1 {
			t.Fatalf("epochs = (observed=%d, result=%d), want (1, 1)", observedEpoch, res.Jobs[0].Epoch)
		}
		raw := tracker.CollectRawCounters()
		jobRaw := findJobRaw(t, raw, res.Jobs[0].JobID)
		if jobRaw.LifecycleState != telemetry.LifecycleStateDone {
			t.Fatalf("ephemeral job telemetry state = %q, want %q", jobRaw.LifecycleState, telemetry.LifecycleStateDone)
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
		cfg := makeTestConfig(1)
		id, scope, tuning, err := pipeline.BuildJobConfig(cfg, cfg.DatabasePairs[0])
		if err != nil {
			t.Fatalf("BuildJobConfig() error = %v", err)
		}
		jobID, _, err := rwStore.EnsureJobEpoch(id, scope, tuning)
		if err != nil {
			t.Fatalf("EnsureJobEpoch() error = %v", err)
		}
		if _, err := rwStore.AdvanceEpoch(jobID, scope, tuning); err != nil {
			t.Fatalf("first AdvanceEpoch() error = %v", err)
		}
		if _, err := rwStore.AdvanceEpoch(jobID, scope, tuning); err != nil {
			t.Fatalf("second AdvanceEpoch() error = %v", err)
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

		req := baseRunRequest(config.ModeBackfillAndCDC, roStore)
		req.Config = cfg
		res, err := runner.Run(context.Background(), req)
		if err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if res.Jobs[0].JobID != jobID {
			t.Fatalf("res.Jobs[0].JobID = %q, want %q", res.Jobs[0].JobID, jobID)
		}
		if observedEpoch != 3 || res.Jobs[0].Epoch != 3 {
			t.Fatalf("epochs = (observed=%d, result=%d), want (3, 3)", observedEpoch, res.Jobs[0].Epoch)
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
			wantRes:        pipeline.RunResult{Status: phase.Interrupted, FinalLifecycleState: telemetry.LifecycleStateInterrupted},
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
			wantRes:        pipeline.RunResult{FinalLifecycleState: telemetry.LifecycleStateFailed},
			wantDrainCalls: 0,
		},
	}
	for _, tc := range preStartCtxCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			store, _ := openTestStore(t, false)
			reporter := newRecordingReporter()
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

	t.Run("mid-flight cancel drains before FinalizeLifecycleState and leaves StepInProgress", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		reporter := newRecordingReporter()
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
		if len(res.Jobs) != 1 || !state.IsValidUUID(res.Jobs[0].JobID) {
			t.Fatalf("res.Jobs = %+v, want 1 job with valid UUID", res.Jobs)
		}
		jobID := res.Jobs[0].JobID
		want := pipeline.RunResult{
			Status:              phase.Interrupted,
			FinalLifecycleState: telemetry.LifecycleStateInterrupted,
			Jobs:                []pipeline.JobResult{{JobID: jobID, Epoch: 1, Status: phase.Interrupted}},
		}
		if diff := cmp.Diff(want, res); diff != "" {
			t.Fatalf("Run() mismatch (-want +got):\n%s", diff)
		}
		assertDrained(t, reporter, true)
		if reporter.LifecycleState() != telemetry.LifecycleStateInterrupted || reporter.Phase() != "" {
			t.Fatalf("process telemetry = (%q, %q), want (%q, %q)",
				reporter.LifecycleState(), reporter.Phase(), telemetry.LifecycleStateInterrupted, "")
		}
		if reporter.Job(jobID).LifecycleState() != telemetry.LifecycleStateInterrupted || reporter.Job(jobID).Phase() != telemetry.PhaseStreamingCDC {
			t.Fatalf("job telemetry = (%q, %q), want (%q, %q)",
				reporter.Job(jobID).LifecycleState(), reporter.Job(jobID).Phase(), telemetry.LifecycleStateInterrupted, telemetry.PhaseStreamingCDC)
		}
		jm := mustJobManifest(t, store, jobID)
		if got := jm.Steps["streaming-cdc"].State; got != state.StepInProgress {
			t.Fatalf("streaming-cdc state = %q, want %q", got, state.StepInProgress)
		}
	})

	t.Run("mid-flight cancel aborts SignalResetRecoveryEpoch without advancing epoch", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		reporter := newRecordingReporter()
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
		req.RecoveryEpochRetryBudget = intPtr(1)
		res, err := runner.Run(ctx, req)
		if err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if res.Status != phase.Interrupted || res.FinalLifecycleState != telemetry.LifecycleStateInterrupted {
			t.Fatalf("Run() = (%q, %q), want (%q, %q)", res.Status, res.FinalLifecycleState, phase.Interrupted, telemetry.LifecycleStateInterrupted)
		}
		assertDrained(t, reporter, true)
		jm := mustJobManifest(t, store, res.Jobs[0].JobID)
		if jm.ActiveEpoch != 1 || jm.EpochResetCount != 0 || jm.Steps["streaming-cdc"].State != state.StepInProgress {
			t.Fatalf("JobManifest = (epoch=%d, resets=%d, cdc=%q), want (1, 0, in_progress)",
				jm.ActiveEpoch, jm.EpochResetCount, jm.Steps["streaming-cdc"].State)
		}
	})

	t.Run("voluntary phase.Interrupted drains and preserves StepInProgress", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		reporter := newRecordingReporter()
		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDStreamingCDC: staticPhase("streaming-cdc", phase.PhaseResult{Status: phase.Interrupted}, nil),
		})

		req := baseRunRequest(config.ModeCDCOnly, store)
		req.Telemetry = reporter
		res, err := runner.Run(context.Background(), req)
		if err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if res.Status != phase.Interrupted || res.FinalLifecycleState != telemetry.LifecycleStateInterrupted {
			t.Fatalf("Run() = (%q, %q), want (%q, %q)", res.Status, res.FinalLifecycleState, phase.Interrupted, telemetry.LifecycleStateInterrupted)
		}
		assertDrained(t, reporter, true)
		jm := mustJobManifest(t, store, res.Jobs[0].JobID)
		if got := jm.Steps["streaming-cdc"].State; got != state.StepInProgress {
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
			reporter := newRecordingReporter()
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
			if res.Status != "" || res.FinalLifecycleState != telemetry.LifecycleStateFailed {
				t.Fatalf("Run() = (%q, %q), want (%q, %q)", res.Status, res.FinalLifecycleState, "", telemetry.LifecycleStateFailed)
			}
			assertDrained(t, reporter, false)
		})
	}

	t.Run("stray context.Canceled with active parent is fatal", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		reporter := newRecordingReporter()
		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDBackfill: staticPhase("backfill", phase.PhaseResult{}, context.Canceled),
		})

		req := baseRunRequest(config.ModeBackfillOnly, store)
		req.Telemetry = reporter
		res, err := runner.Run(context.Background(), req)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run() error = %v, want errors.Is(context.Canceled)", err)
		}
		if res.Status != "" || res.FinalLifecycleState != telemetry.LifecycleStateFailed {
			t.Fatalf("Run() = (%q, %q), want (%q, %q)", res.Status, res.FinalLifecycleState, "", telemetry.LifecycleStateFailed)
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
			if res.FinalLifecycleState != telemetry.LifecycleStateFailed || res.Jobs != nil {
				t.Fatalf("Run() = %+v, want FinalLifecycleState=FAILED Jobs=nil", res)
			}
			if got := preflightCalls.Load(); got != 0 {
				t.Fatalf("preflight calls = %d, want 0", got)
			}
			if tc.readOnly {
				assertPathAbsent(t, stateDir)
			}
		})
	}

	t.Run("read-only store closed during preflight fails job with Epoch 0 and zero disk writes", func(t *testing.T) {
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
		if res.FinalLifecycleState != telemetry.LifecycleStateFailed || len(res.Jobs) != 1 {
			t.Fatalf("Run() = %+v, want FinalLifecycleState=FAILED len(Jobs)=1", res)
		}
		if res.Jobs[0].Epoch != 0 || !errors.Is(res.Jobs[0].Err, state.ErrStoreClosed) {
			t.Fatalf("res.Jobs[0] = %+v, want Epoch=0 Err=ErrStoreClosed", res.Jobs[0])
		}
		if got := backfillCalls.Load(); got != 0 {
			t.Fatalf("backfill calls = %d, want 0", got)
		}
		assertPathAbsent(t, stateDir)
	})
}

func TestRunner_Run_MultiJobFailurePropagation(t *testing.T) {
	t.Parallel()

	for _, mode := range []config.Mode{config.ModeCDCOnly, config.ModeBackfillAndCDC} {
		t.Run("streaming cancels sibling without MarkDraining/"+string(mode), func(t *testing.T) {
			t.Parallel()

			errJob0 := errors.New("job-0-fatal")
			store, _ := openTestStore(t, false)
			reporter := newRecordingReporter()
			job1Waiting := make(chan struct{})

			runner := newStubRunner(pipeline.PhaseRegistry{
				phase.IDStreamingCDC: newFuncPhase("streaming-cdc", func(runCtx context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
					if env.Job.Source.Database == "src_db_1" {
						close(job1Waiting)
						<-runCtx.Done()
						return phase.PhaseResult{}, runCtx.Err()
					}
					select {
					case <-job1Waiting:
					case <-runCtx.Done():
						return phase.PhaseResult{}, runCtx.Err()
					}
					return phase.PhaseResult{}, errJob0
				}),
			})

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			req := baseRunRequest(mode, store)
			req.Config = makeTestConfig(2)
			req.Telemetry = reporter
			res, err := runner.Run(ctx, req)
			if !errors.Is(err, errJob0) {
				t.Fatalf("Run() error = %v, want errors.Is(errJob0)", err)
			}
			if errors.Is(err, context.Canceled) {
				t.Fatalf("Run() error = %v, must not wrap context.Canceled", err)
			}
			if res.FinalLifecycleState != telemetry.LifecycleStateFailed {
				t.Fatalf("res.FinalLifecycleState = %q, want %q", res.FinalLifecycleState, telemetry.LifecycleStateFailed)
			}
			if res.Jobs[0].Status != "" || !errors.Is(res.Jobs[0].Err, errJob0) {
				t.Fatalf("res.Jobs[0] = %+v, want failed with errJob0", res.Jobs[0])
			}
			wantJob1 := pipeline.JobResult{JobID: res.Jobs[1].JobID, Epoch: 1, Status: phase.Interrupted}
			if diff := cmp.Diff(wantJob1, res.Jobs[1]); diff != "" {
				t.Fatalf("res.Jobs[1] mismatch (-want +got):\n%s", diff)
			}
			assertDrained(t, reporter, false)
		})
	}

	t.Run("bounded mode lets siblings finish uncanceled and joins errors in ascending config order", func(t *testing.T) {
		t.Parallel()

		errJob0 := errors.New("bounded-err-job-0")
		errJob2 := errors.New("bounded-err-job-2")
		store, _ := openTestStore(t, false)
		reporter := newRecordingReporter()
		job2Failed := make(chan struct{})
		bothFailed := make(chan struct{})
		var job2Once, bothOnce sync.Once
		reporter.onRecordFailure = func(count int) {
			if count == 1 {
				job2Once.Do(func() { close(job2Failed) })
			}
			if count == 2 {
				bothOnce.Do(func() { close(bothFailed) })
			}
		}

		var job1CtxErr error
		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDBackfill: newFuncPhase("backfill", func(runCtx context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				switch env.Job.Source.Database {
				case "src_db_2":
					return phase.PhaseResult{}, errJob2
				case "src_db_0":
					select {
					case <-job2Failed:
					case <-runCtx.Done():
						return phase.PhaseResult{}, runCtx.Err()
					}
					return phase.PhaseResult{}, errJob0
				default:
					select {
					case <-bothFailed:
					case <-runCtx.Done():
						return phase.PhaseResult{}, runCtx.Err()
					}
					job1CtxErr = runCtx.Err()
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
		if !errors.Is(err, errJob0) || !errors.Is(err, errJob2) {
			t.Fatalf("Run() error = %v, want both errJob0 and errJob2", err)
		}
		idx0 := strings.Index(err.Error(), errJob0.Error())
		idx2 := strings.Index(err.Error(), errJob2.Error())
		if idx0 < 0 || idx2 < 0 || idx0 >= idx2 {
			t.Fatalf("Run() error order = %q, want %q before %q", err.Error(), errJob0.Error(), errJob2.Error())
		}
		if res.FinalLifecycleState != telemetry.LifecycleStateFailed {
			t.Fatalf("res.FinalLifecycleState = %q, want %q", res.FinalLifecycleState, telemetry.LifecycleStateFailed)
		}
		if job1CtxErr != nil {
			t.Fatalf("job 1 runCtx.Err() = %v, want nil", job1CtxErr)
		}
		if !errors.Is(res.Jobs[0].Err, errJob0) {
			t.Fatalf("res.Jobs[0].Err = %v, want errJob0", res.Jobs[0].Err)
		}
		wantJob1 := pipeline.JobResult{JobID: res.Jobs[1].JobID, Epoch: 1, Status: phase.Completed}
		if diff := cmp.Diff(wantJob1, res.Jobs[1]); diff != "" {
			t.Fatalf("res.Jobs[1] mismatch (-want +got):\n%s", diff)
		}
		if !errors.Is(res.Jobs[2].Err, errJob2) {
			t.Fatalf("res.Jobs[2].Err = %v, want errJob2", res.Jobs[2].Err)
		}
		assertDrained(t, reporter, false)
	})
}

func TestRunner_Run_SharedRunnerConcurrentInvocations(t *testing.T) {
	t.Parallel()

	barrier := newJobBarrier(2)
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
			req.Telemetry = telemetry.NewProcessTracker()
			results[idx], errs[idx] = runner.Run(ctx, req)
		}(i)
	}
	wg.Wait()

	for i := range 2 {
		if errs[i] != nil {
			t.Fatalf("run %d error = %v, want nil", i, errs[i])
		}
		if len(results[i].Jobs) != 1 || !state.IsValidUUID(results[i].Jobs[0].JobID) {
			t.Fatalf("run %d Jobs = %+v, want 1 job with valid UUID", i, results[i].Jobs)
		}
		want := pipeline.RunResult{
			Status:              phase.Completed,
			FinalLifecycleState: telemetry.LifecycleStateDone,
			Jobs:                []pipeline.JobResult{{JobID: results[i].Jobs[0].JobID, Epoch: 1, Status: phase.Completed}},
		}
		if diff := cmp.Diff(want, results[i]); diff != "" {
			t.Fatalf("run %d result mismatch (-want +got):\n%s", i, diff)
		}
	}
}

func TestRunner_Run_PerJobTelemetryIsolation(t *testing.T) {
	t.Parallel()

	t.Run("independent job lifecycle and active phase progression with auto-retry DLQ", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		cfg := makeTestConfig(2)
		job0ID := ensureTestJob(t, store, cfg, 0)
		job1ID := ensureTestJob(t, store, cfg, 1)
		reporter := newRecordingReporter(job0ID, job1ID)
		job0InCDC := make(chan struct{})
		job1ObservedCapture := make(chan struct{})
		var (
			job1DLQCalls           atomic.Int32
			snapshotAtCapture      telemetry.RawCounters
			job1BackfillPhase      telemetry.Phase
			job1RetryPhase         telemetry.Phase
			job1GateLifecycleState telemetry.LifecycleState
			job1GatePhase          telemetry.Phase
			job1CDCPhase           telemetry.Phase
		)

		dlq := &fakeDLQInspector{
			fn: func(_ context.Context, jobID string, _ string) (int64, error) {
				if jobID == job0ID {
					return 0, nil
				}
				if job1DLQCalls.Add(1) == 1 {
					return 2, nil
				}
				job1GateLifecycleState = reporter.Job(job1ID).LifecycleState()
				job1GatePhase = reporter.Job(job1ID).Phase()
				return 0, nil
			},
		}

		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDCaptureToken: newFuncPhase("capture-token", func(ctx context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				if env.JobID == job1ID {
					select {
					case <-job0InCDC:
					case <-ctx.Done():
						return phase.PhaseResult{}, ctx.Err()
					}
					snapshotAtCapture = env.Telemetry.CollectRawCounters()
					close(job1ObservedCapture)
				}
				return phase.PhaseResult{Status: phase.Completed}, nil
			}),
			phase.IDBackfill: newFuncPhase("backfill", func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				if env.JobID == job1ID {
					job1BackfillPhase = env.JobReporter().Phase()
				}
				return phase.PhaseResult{Status: phase.Completed}, nil
			}),
			phase.IDRetryDLQ: newFuncPhase("retry-dlq", func(_ context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				if env.JobID == job1ID {
					job1RetryPhase = env.JobReporter().Phase()
				}
				return phase.PhaseResult{Status: phase.Completed}, nil
			}),
			phase.IDStreamingCDC: newFuncPhase("streaming-cdc", func(ctx context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				if env.JobID == job0ID {
					close(job0InCDC)
					select {
					case <-job1ObservedCapture:
					case <-ctx.Done():
						return phase.PhaseResult{}, ctx.Err()
					}
					return phase.PhaseResult{Status: phase.Completed}, nil
				}
				job1CDCPhase = env.JobReporter().Phase()
				return phase.PhaseResult{Status: phase.Completed}, nil
			}),
		})

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		req := baseRunRequest(config.ModeBackfillAndCDC, store)
		req.Config = cfg
		req.DLQ = dlq
		req.Telemetry = reporter
		req.AutoRetryBackfillDLQ = true
		res, err := runner.Run(ctx, req)
		if err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if res.Status != phase.Completed || res.FinalLifecycleState != telemetry.LifecycleStateDone {
			t.Fatalf("Run() = (%q, %q), want (%q, %q)", res.Status, res.FinalLifecycleState, phase.Completed, telemetry.LifecycleStateDone)
		}
		if snapshotAtCapture.LifecycleState != telemetry.LifecycleStateRunning || snapshotAtCapture.Phase != "" {
			t.Fatalf("staggered process snapshot = (%q, %q), want (%q, %q)",
				snapshotAtCapture.LifecycleState, snapshotAtCapture.Phase, telemetry.LifecycleStateRunning, "")
		}
		if len(snapshotAtCapture.Jobs) != 2 {
			t.Fatalf("len(snapshotAtCapture.Jobs) = %d, want 2", len(snapshotAtCapture.Jobs))
		}
		capJob0 := findJobRaw(t, snapshotAtCapture, job0ID)
		capJob1 := findJobRaw(t, snapshotAtCapture, job1ID)
		if capJob0.LifecycleState != telemetry.LifecycleStateRunning || capJob0.Phase != telemetry.PhaseStreamingCDC {
			t.Fatalf("staggered job 0 = (%q, %q), want (%q, %q)",
				capJob0.LifecycleState, capJob0.Phase, telemetry.LifecycleStateRunning, telemetry.PhaseStreamingCDC)
		}
		if capJob1.LifecycleState != telemetry.LifecycleStateRunning || capJob1.Phase != telemetry.PhaseCaptureResumeToken {
			t.Fatalf("staggered job 1 = (%q, %q), want (%q, %q)",
				capJob1.LifecycleState, capJob1.Phase, telemetry.LifecycleStateRunning, telemetry.PhaseCaptureResumeToken)
		}
		if job1BackfillPhase != telemetry.PhaseBackfill {
			t.Fatalf("job 1 backfill Phase() = %q, want %q", job1BackfillPhase, telemetry.PhaseBackfill)
		}
		if job1RetryPhase != telemetry.PhaseRetryDLQ {
			t.Fatalf("job 1 retry-dlq Phase() = %q, want %q", job1RetryPhase, telemetry.PhaseRetryDLQ)
		}
		if job1GateLifecycleState != telemetry.LifecycleStateRunning || job1GatePhase != "" {
			t.Fatalf("job 1 backfill-gate = (%q, %q), want (%q, %q)",
				job1GateLifecycleState, job1GatePhase, telemetry.LifecycleStateRunning, "")
		}
		if job1CDCPhase != telemetry.PhaseStreamingCDC {
			t.Fatalf("job 1 streaming-cdc Phase() = %q, want %q", job1CDCPhase, telemetry.PhaseStreamingCDC)
		}
		finalRaw := reporter.CollectRawCounters()
		if finalRaw.LifecycleState != telemetry.LifecycleStateDone || finalRaw.Phase != "" {
			t.Fatalf("final process raw = (%q, %q), want (%q, %q)",
				finalRaw.LifecycleState, finalRaw.Phase, telemetry.LifecycleStateDone, "")
		}
		for _, id := range []string{job0ID, job1ID} {
			jr := findJobRaw(t, finalRaw, id)
			if jr.LifecycleState != telemetry.LifecycleStateDone || jr.Phase != "" {
				t.Fatalf("final job %s raw = (%q, %q), want (%q, %q)",
					id, jr.LifecycleState, jr.Phase, telemetry.LifecycleStateDone, "")
			}
		}
		if diff := cmp.Diff([]telemetry.Phase{telemetry.PhasePreflight}, reporter.recordedPhases()); diff != "" {
			t.Fatalf("recorded process phases mismatch (-want +got):\n%s", diff)
		}
		wantJob0Phases := []telemetry.Phase{
			telemetry.PhaseCaptureResumeToken,
			telemetry.PhaseBackfill,
			telemetry.PhaseStreamingCDC,
		}
		if diff := cmp.Diff(wantJob0Phases, reporter.recordedJobPhases(job0ID)); diff != "" {
			t.Fatalf("recorded job 0 phases mismatch (-want +got):\n%s", diff)
		}
		wantJob1Phases := []telemetry.Phase{
			telemetry.PhaseCaptureResumeToken,
			telemetry.PhaseBackfill,
			telemetry.PhaseRetryDLQ,
			telemetry.PhaseStreamingCDC,
		}
		if diff := cmp.Diff(wantJob1Phases, reporter.recordedJobPhases(job1ID)); diff != "" {
			t.Fatalf("recorded job 1 phases mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("early job completion finalizes only completed job while sibling runs", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		cfg := makeTestConfig(2)
		job0ID := ensureTestJob(t, store, cfg, 0)
		job1ID := ensureTestJob(t, store, cfg, 1)
		reporter := newRecordingReporter(job0ID, job1ID)
		job0Finalized := make(chan struct{})
		var job0Once sync.Once
		reporter.onJobFinalize = func(jobID string, _ telemetry.LifecycleState) {
			if jobID == job0ID {
				job0Once.Do(func() { close(job0Finalized) })
			}
		}

		var snapshotAfterJob0Done telemetry.RawCounters
		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDCaptureToken: newFuncPhase("capture-token", func(ctx context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				if env.JobID == job1ID {
					select {
					case <-job0Finalized:
					case <-ctx.Done():
						return phase.PhaseResult{}, ctx.Err()
					}
					snapshotAfterJob0Done = env.Telemetry.CollectRawCounters()
				}
				return phase.PhaseResult{Status: phase.Completed}, nil
			}),
		})

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		req := baseRunRequest(config.ModeBackfillAndCDC, store)
		req.Config = cfg
		req.Telemetry = reporter
		res, err := runner.Run(ctx, req)
		if err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if res.Status != phase.Completed || res.FinalLifecycleState != telemetry.LifecycleStateDone {
			t.Fatalf("Run() = (%q, %q), want (%q, %q)", res.Status, res.FinalLifecycleState, phase.Completed, telemetry.LifecycleStateDone)
		}
		if snapshotAfterJob0Done.LifecycleState != telemetry.LifecycleStateRunning || snapshotAfterJob0Done.Phase != "" {
			t.Fatalf("process snapshot while job 1 runs = (%q, %q), want (%q, %q)",
				snapshotAfterJob0Done.LifecycleState, snapshotAfterJob0Done.Phase, telemetry.LifecycleStateRunning, "")
		}
		snapJob0 := findJobRaw(t, snapshotAfterJob0Done, job0ID)
		snapJob1 := findJobRaw(t, snapshotAfterJob0Done, job1ID)
		if snapJob0.LifecycleState != telemetry.LifecycleStateDone || snapJob0.Phase != "" {
			t.Fatalf("job 0 after exit = (%q, %q), want (%q, %q)",
				snapJob0.LifecycleState, snapJob0.Phase, telemetry.LifecycleStateDone, "")
		}
		if snapJob1.LifecycleState != telemetry.LifecycleStateRunning || snapJob1.Phase != telemetry.PhaseCaptureResumeToken {
			t.Fatalf("job 1 while held = (%q, %q), want (%q, %q)",
				snapJob1.LifecycleState, snapJob1.Phase, telemetry.LifecycleStateRunning, telemetry.PhaseCaptureResumeToken)
		}
		finalRaw := reporter.CollectRawCounters()
		finalJob1 := findJobRaw(t, finalRaw, job1ID)
		if finalRaw.LifecycleState != telemetry.LifecycleStateDone || finalRaw.Phase != "" ||
			finalJob1.LifecycleState != telemetry.LifecycleStateDone || finalJob1.Phase != "" {
			t.Fatalf("final raw = %+v, want process and all jobs DONE/\"\"", finalRaw)
		}
	})

	t.Run("bounded mode job failure preserves failing phase while sibling continues and finishes done", func(t *testing.T) {
		t.Parallel()

		errJob0 := errors.New("bounded-job-0-boom")
		store, _ := openTestStore(t, false)
		cfg := makeTestConfig(2)
		job0ID := ensureTestJob(t, store, cfg, 0)
		job1ID := ensureTestJob(t, store, cfg, 1)
		reporter := newRecordingReporter(job0ID, job1ID)
		job0Finalized := make(chan struct{})
		var job0Once sync.Once
		reporter.onJobFinalize = func(jobID string, _ telemetry.LifecycleState) {
			if jobID == job0ID {
				job0Once.Do(func() { close(job0Finalized) })
			}
		}

		var snapshotWhileJob1Runs telemetry.RawCounters
		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDBackfill: newFuncPhase("backfill", func(ctx context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				if env.JobID == job0ID {
					return phase.PhaseResult{}, errJob0
				}
				select {
				case <-job0Finalized:
				case <-ctx.Done():
					return phase.PhaseResult{}, ctx.Err()
				}
				snapshotWhileJob1Runs = env.Telemetry.CollectRawCounters()
				return phase.PhaseResult{Status: phase.Completed}, nil
			}),
		})

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		req := baseRunRequest(config.ModeBackfillOnly, store)
		req.Config = cfg
		req.Telemetry = reporter
		res, err := runner.Run(ctx, req)
		if !errors.Is(err, errJob0) {
			t.Fatalf("Run() error = %v, want errors.Is(errJob0)", err)
		}
		if res.FinalLifecycleState != telemetry.LifecycleStateFailed {
			t.Fatalf("res.FinalLifecycleState = %q, want %q", res.FinalLifecycleState, telemetry.LifecycleStateFailed)
		}
		snapJob0 := findJobRaw(t, snapshotWhileJob1Runs, job0ID)
		snapJob1 := findJobRaw(t, snapshotWhileJob1Runs, job1ID)
		if snapJob0.LifecycleState != telemetry.LifecycleStateFailed || snapJob0.Phase != telemetry.PhaseBackfill {
			t.Fatalf("job 0 while job 1 running = (%q, %q), want (%q, %q)",
				snapJob0.LifecycleState, snapJob0.Phase, telemetry.LifecycleStateFailed, telemetry.PhaseBackfill)
		}
		if snapJob1.LifecycleState != telemetry.LifecycleStateRunning || snapJob1.Phase != telemetry.PhaseBackfill {
			t.Fatalf("job 1 while running = (%q, %q), want (%q, %q)",
				snapJob1.LifecycleState, snapJob1.Phase, telemetry.LifecycleStateRunning, telemetry.PhaseBackfill)
		}
		finalRaw := reporter.CollectRawCounters()
		if finalRaw.LifecycleState != telemetry.LifecycleStateFailed || finalRaw.Phase != "" {
			t.Fatalf("final process raw = (%q, %q), want (%q, %q)",
				finalRaw.LifecycleState, finalRaw.Phase, telemetry.LifecycleStateFailed, "")
		}
		finalJob0 := findJobRaw(t, finalRaw, job0ID)
		finalJob1 := findJobRaw(t, finalRaw, job1ID)
		if finalJob0.LifecycleState != telemetry.LifecycleStateFailed || finalJob0.Phase != telemetry.PhaseBackfill {
			t.Fatalf("final job 0 = (%q, %q), want (%q, %q)",
				finalJob0.LifecycleState, finalJob0.Phase, telemetry.LifecycleStateFailed, telemetry.PhaseBackfill)
		}
		if finalJob1.LifecycleState != telemetry.LifecycleStateDone || finalJob1.Phase != "" {
			t.Fatalf("final job 1 = (%q, %q), want (%q, %q)",
				finalJob1.LifecycleState, finalJob1.Phase, telemetry.LifecycleStateDone, "")
		}
		assertDrained(t, reporter, false)
	})

	t.Run("unbounded mode gate failure cancels sibling without MarkDraining and locks gate failure with empty phase", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		cfg := makeTestConfig(2)
		job0ID := ensureTestJob(t, store, cfg, 0)
		job1ID := ensureTestJob(t, store, cfg, 1)
		reporter := newRecordingReporter(job0ID, job1ID)
		job0InCDC := make(chan struct{})

		dlq := &fakeDLQInspector{
			fn: func(ctx context.Context, jobID string, _ string) (int64, error) {
				if jobID == job1ID {
					select {
					case <-job0InCDC:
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
				if env.JobID == job0ID {
					close(job0InCDC)
					<-ctx.Done()
					return phase.PhaseResult{}, ctx.Err()
				}
				return phase.PhaseResult{Status: phase.Completed}, nil
			}),
		})

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		req := baseRunRequest(config.ModeCDCOnly, store)
		req.Config = cfg
		req.DLQ = dlq
		req.Telemetry = reporter
		res, err := runner.Run(ctx, req)
		if !errors.Is(err, pipeline.ErrGateBlocked) {
			t.Fatalf("Run() error = %v, want errors.Is(ErrGateBlocked)", err)
		}
		if res.FinalLifecycleState != telemetry.LifecycleStateFailed {
			t.Fatalf("res.FinalLifecycleState = %q, want %q", res.FinalLifecycleState, telemetry.LifecycleStateFailed)
		}
		finalRaw := reporter.CollectRawCounters()
		if finalRaw.LifecycleState != telemetry.LifecycleStateFailed || finalRaw.Phase != "" {
			t.Fatalf("final process = (%q, %q), want (%q, %q)",
				finalRaw.LifecycleState, finalRaw.Phase, telemetry.LifecycleStateFailed, "")
		}
		finalJob0 := findJobRaw(t, finalRaw, job0ID)
		finalJob1 := findJobRaw(t, finalRaw, job1ID)
		if finalJob0.LifecycleState != telemetry.LifecycleStateInterrupted || finalJob0.Phase != telemetry.PhaseStreamingCDC {
			t.Fatalf("final job 0 = (%q, %q), want (%q, %q)",
				finalJob0.LifecycleState, finalJob0.Phase, telemetry.LifecycleStateInterrupted, telemetry.PhaseStreamingCDC)
		}
		if finalJob1.LifecycleState != telemetry.LifecycleStateFailed || finalJob1.Phase != "" {
			t.Fatalf("final job 1 = (%q, %q), want (%q, %q)",
				finalJob1.LifecycleState, finalJob1.Phase, telemetry.LifecycleStateFailed, "")
		}
		if diff := cmp.Diff([]telemetry.Phase{telemetry.PhasePreflight}, reporter.recordedPhases()); diff != "" {
			t.Fatalf("recorded process phases mismatch (-want +got):\n%s", diff)
		}
		assertDrained(t, reporter, false)
	})

	t.Run("unbounded mode canonical phase.Interrupted sibling exit does not cascade MarkDraining", func(t *testing.T) {
		t.Parallel()

		errJob0 := errors.New("job-0-streaming-boom")
		store, _ := openTestStore(t, false)
		cfg := makeTestConfig(3)
		job0ID := ensureTestJob(t, store, cfg, 0)
		job1ID := ensureTestJob(t, store, cfg, 1)
		job2ID := ensureTestJob(t, store, cfg, 2)
		reporter := newRecordingReporter(job0ID, job1ID, job2ID)
		allInCDC := newJobBarrier(3)
		job1Finalized := make(chan struct{})
		var job1Once sync.Once
		reporter.onJobFinalize = func(jobID string, _ telemetry.LifecycleState) {
			if jobID == job1ID {
				job1Once.Do(func() { close(job1Finalized) })
			}
		}

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		var (
			job2LiveState telemetry.LifecycleState
			job2LivePhase telemetry.Phase
		)
		runner := newStubRunner(pipeline.PhaseRegistry{
			phase.IDStreamingCDC: newFuncPhase("streaming-cdc", func(runCtx context.Context, env *phase.ExecutionEnv) (phase.PhaseResult, error) {
				if err := allInCDC.wait(runCtx); err != nil {
					return phase.PhaseResult{}, err
				}
				switch env.JobID {
				case job0ID:
					return phase.PhaseResult{}, errJob0
				case job1ID:
					<-runCtx.Done()
					return phase.PhaseResult{Status: phase.Interrupted}, nil
				default:
					select {
					case <-job1Finalized:
					case <-ctx.Done():
						return phase.PhaseResult{}, ctx.Err()
					}
					job2LiveState = env.JobReporter().LifecycleState()
					job2LivePhase = env.JobReporter().Phase()
					return phase.PhaseResult{}, runCtx.Err()
				}
			}),
		})

		req := baseRunRequest(config.ModeCDCOnly, store)
		req.Config = cfg
		req.Telemetry = reporter
		res, err := runner.Run(ctx, req)
		if !errors.Is(err, errJob0) {
			t.Fatalf("Run() error = %v, want errors.Is(errJob0)", err)
		}
		if res.FinalLifecycleState != telemetry.LifecycleStateFailed {
			t.Fatalf("res.FinalLifecycleState = %q, want %q", res.FinalLifecycleState, telemetry.LifecycleStateFailed)
		}
		if job2LiveState != telemetry.LifecycleStateRunning || job2LivePhase != telemetry.PhaseStreamingCDC {
			t.Fatalf("job 2 live telemetry after job 1 finalized = (%q, %q), want (%q, %q)",
				job2LiveState, job2LivePhase, telemetry.LifecycleStateRunning, telemetry.PhaseStreamingCDC)
		}
		assertDrained(t, reporter, false)
		finalRaw := reporter.CollectRawCounters()
		if finalRaw.LifecycleState != telemetry.LifecycleStateFailed || finalRaw.Phase != "" {
			t.Fatalf("final process = (%q, %q), want (%q, %q)",
				finalRaw.LifecycleState, finalRaw.Phase, telemetry.LifecycleStateFailed, "")
		}
		finalJob0 := findJobRaw(t, finalRaw, job0ID)
		finalJob1 := findJobRaw(t, finalRaw, job1ID)
		finalJob2 := findJobRaw(t, finalRaw, job2ID)
		if finalJob0.LifecycleState != telemetry.LifecycleStateFailed || finalJob0.Phase != telemetry.PhaseStreamingCDC {
			t.Fatalf("final job 0 = (%q, %q), want (%q, %q)",
				finalJob0.LifecycleState, finalJob0.Phase, telemetry.LifecycleStateFailed, telemetry.PhaseStreamingCDC)
		}
		if finalJob1.LifecycleState != telemetry.LifecycleStateInterrupted || finalJob1.Phase != telemetry.PhaseStreamingCDC {
			t.Fatalf("final job 1 = (%q, %q), want (%q, %q)",
				finalJob1.LifecycleState, finalJob1.Phase, telemetry.LifecycleStateInterrupted, telemetry.PhaseStreamingCDC)
		}
		if finalJob2.LifecycleState != telemetry.LifecycleStateInterrupted || finalJob2.Phase != telemetry.PhaseStreamingCDC {
			t.Fatalf("final job 2 = (%q, %q), want (%q, %q)",
				finalJob2.LifecycleState, finalJob2.Phase, telemetry.LifecycleStateInterrupted, telemetry.PhaseStreamingCDC)
		}
	})

	t.Run("parent cancel drains live job with preserved phase without altering already-completed sibling", func(t *testing.T) {
		t.Parallel()

		store, _ := openTestStore(t, false)
		cfg := makeTestConfig(2)
		job0ID := ensureTestJob(t, store, cfg, 0)
		job1ID := ensureTestJob(t, store, cfg, 1)
		reporter := newRecordingReporter(job0ID, job1ID)
		job0Finalized := make(chan struct{})
		drainingSeen := make(chan struct{})
		var (
			job0Once     sync.Once
			drainingOnce sync.Once
		)
		reporter.onJobFinalize = func(jobID string, _ telemetry.LifecycleState) {
			if jobID == job0ID {
				job0Once.Do(func() { close(job0Finalized) })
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
				if env.JobID == job0ID {
					return phase.PhaseResult{Status: phase.Completed}, nil
				}
				select {
				case <-job0Finalized:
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
		req.Config = cfg
		req.Telemetry = reporter
		res, err := runner.Run(ctx, req)
		if err != nil {
			t.Fatalf("Run() error = %v, want nil", err)
		}
		if res.Status != phase.Interrupted || res.FinalLifecycleState != telemetry.LifecycleStateInterrupted {
			t.Fatalf("Run() = (%q, %q), want (%q, %q)", res.Status, res.FinalLifecycleState, phase.Interrupted, telemetry.LifecycleStateInterrupted)
		}
		if snapshotWhileDraining.LifecycleState != telemetry.LifecycleStateDraining || snapshotWhileDraining.Phase != "" {
			t.Fatalf("draining process snapshot = (%q, %q), want (%q, %q)",
				snapshotWhileDraining.LifecycleState, snapshotWhileDraining.Phase, telemetry.LifecycleStateDraining, "")
		}
		drainJob0 := findJobRaw(t, snapshotWhileDraining, job0ID)
		drainJob1 := findJobRaw(t, snapshotWhileDraining, job1ID)
		if drainJob0.LifecycleState != telemetry.LifecycleStateDone || drainJob0.Phase != "" {
			t.Fatalf("draining job 0 snapshot = (%q, %q), want (%q, %q)",
				drainJob0.LifecycleState, drainJob0.Phase, telemetry.LifecycleStateDone, "")
		}
		if drainJob1.LifecycleState != telemetry.LifecycleStateDraining || drainJob1.Phase != telemetry.PhaseBackfill {
			t.Fatalf("draining job 1 snapshot = (%q, %q), want (%q, %q)",
				drainJob1.LifecycleState, drainJob1.Phase, telemetry.LifecycleStateDraining, telemetry.PhaseBackfill)
		}
		finalRaw := reporter.CollectRawCounters()
		if finalRaw.LifecycleState != telemetry.LifecycleStateInterrupted || finalRaw.Phase != "" {
			t.Fatalf("final process = (%q, %q), want (%q, %q)",
				finalRaw.LifecycleState, finalRaw.Phase, telemetry.LifecycleStateInterrupted, "")
		}
		finalJob0 := findJobRaw(t, finalRaw, job0ID)
		finalJob1 := findJobRaw(t, finalRaw, job1ID)
		if finalJob0.LifecycleState != telemetry.LifecycleStateDone || finalJob0.Phase != "" {
			t.Fatalf("final job 0 = (%q, %q), want (%q, %q)",
				finalJob0.LifecycleState, finalJob0.Phase, telemetry.LifecycleStateDone, "")
		}
		if finalJob1.LifecycleState != telemetry.LifecycleStateInterrupted || finalJob1.Phase != telemetry.PhaseBackfill {
			t.Fatalf("final job 1 = (%q, %q), want (%q, %q)",
				finalJob1.LifecycleState, finalJob1.Phase, telemetry.LifecycleStateInterrupted, telemetry.PhaseBackfill)
		}
		assertDrained(t, reporter, true)
	})
}

func TestRunner_Run_RejectsDuplicateJobIdentityUpfront(t *testing.T) {
	t.Parallel()

	const (
		secretUserA = "dup-user-alpha"
		secretPassA = "dup-p@ss-alpha!"
		secretUserB = "dup-user-beta"
		secretPassB = "dup-p@ss-beta!"
		secretQuery = "dup-secret-token"
	)

	cases := []struct {
		name  string
		pairs []config.DatabasePair
	}{
		{
			name: "differing credentials and host order",
			pairs: []config.DatabasePair{
				{
					Source: config.SourceConfig{
						ConnectionString: "mongodb://" + secretUserA + ":" + secretPassA + "@b.example.com,a.example.com:27017/admin?token=" + secretQuery,
						Database:         "orders",
					},
					Target: config.TargetConfig{
						ConnectionString: "mongodb://dst.example.com:27017",
						Database:         "orders_dst",
					},
				},
				{
					Source: config.SourceConfig{
						ConnectionString: "mongodb://" + secretUserB + ":" + secretPassB + "@A.example.com:27017,B.example.com/other?tls=true",
						Database:         "orders",
					},
					Target: config.TargetConfig{
						ConnectionString: "mongodb://DST.example.com",
						Database:         "orders_dst",
					},
				},
			},
		},
		{
			name: "same endpoints with disjoint collections",
			pairs: []config.DatabasePair{
				{
					Source: config.SourceConfig{
						ConnectionString: "mongodb://" + secretUserA + ":" + secretPassA + "@src.example.com:27017",
						Database:         "shared_db",
					},
					Target: config.TargetConfig{
						ConnectionString: "mongodb://dst.example.com:27017",
						Database:         "shared_dst",
						Collections:      []config.CollectionConfig{{SourceCollection: "c1", TargetCollection: "c1"}},
					},
				},
				{
					Source: config.SourceConfig{
						ConnectionString: "mongodb://" + secretUserB + ":" + secretPassB + "@src.example.com:27017",
						Database:         "shared_db",
					},
					Target: config.TargetConfig{
						ConnectionString: "mongodb://dst.example.com:27017",
						Database:         "shared_dst",
						Collections:      []config.CollectionConfig{{SourceCollection: "c2", TargetCollection: "c2"}},
					},
				},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			store, stateDir := openTestStore(t, false)
			tracker := telemetry.NewProcessTracker()
			var calls atomic.Int32
			sentinel := countingPhase("sentinel", &calls)
			runner := pipeline.NewRunner(pipeline.PhaseRegistry{
				phase.IDPreflight: sentinel,
				phase.IDBackfill:  sentinel,
			})

			req := baseRunRequest(config.ModeBackfillOnly, store)
			req.Config = &config.Config{DatabasePairs: tc.pairs}
			req.Telemetry = tracker

			res, err := runner.Run(context.Background(), req)
			if !errors.Is(err, pipeline.ErrDuplicateJobIdentity) {
				t.Fatalf("Run() error = %v, want errors.Is(ErrDuplicateJobIdentity)", err)
			}
			for _, secret := range []string{secretUserA, secretPassA, secretUserB, secretPassB, secretQuery} {
				if strings.Contains(err.Error(), secret) {
					t.Errorf("ErrDuplicateJobIdentity error %q leaked secret %q", err.Error(), secret)
				}
			}
			if diff := cmp.Diff(pipeline.RunResult{}, res); diff != "" {
				t.Fatalf("Run() result mismatch (-want +got):\n%s", diff)
			}
			if got := calls.Load(); got != 0 {
				t.Fatalf("phase invocations = %d, want 0", got)
			}
			if tracker.LifecycleState() != telemetry.LifecycleStateInitializing || tracker.Phase() != "" {
				t.Fatalf("tracker = (%q, %q), want (%q, %q)", tracker.LifecycleState(), tracker.Phase(), telemetry.LifecycleStateInitializing, "")
			}
			assertPathAbsent(t, stateDir)
		})
	}
}

func TestRunner_Run_RestartReusesUUIDsAcrossReorderedPairsAndBucket3Changes(t *testing.T) {
	t.Parallel()

	store, stateDir := openTestStore(t, false)
	secretSentinels := []string{
		"run1-src0-user",
		"p@ss:run1-src0!",
		"run1-keyfile-0",
		"run1-dst0-user",
		"tok@run1-oauth0",
		"run1-auth-0",
		"run1-src1-user",
		"p@ss:run1-src1!",
		"run1-keyfile-1",
		"run1-dst1-user",
		"tok@run1-oauth1",
		"run1-auth-1",
		"rot-src1-user",
		"p@ss:rot-src1!",
		"rot-keyfile-1",
		"rot-dst1-user",
		"tok@rot-oauth1",
		"rot-auth-1",
		"rot-src0-user",
		"p@ss:rot-src0!",
		"rot-keyfile-0",
		"rot-dst0-user",
		"tok@rot-oauth0",
		"rot-auth-0",
	}
	cfg1 := makeTestConfig(2)
	cfg1.InitialMigrationWorkers = 4
	cfg1.RetryConfig.MaxRetries = 3
	cfg1.DatabasePairs[0].Source.ConnectionString = "mongodb://run1-src0-user:p@ss:run1-src0!@src-0.example.com:27017/admin?tlsCertificateKeyFilePassword=run1-keyfile-0"
	cfg1.DatabasePairs[0].Target.ConnectionString = "mongodb://run1-dst0-user:tok@run1-oauth0@dst-0.example.com:27017/app?authMechanismProperties=TOKEN:run1-auth-0"
	cfg1.DatabasePairs[1].Source.ConnectionString = "mongodb://run1-src1-user:p@ss:run1-src1!@src-1.example.com:27017/admin?tlsCertificateKeyFilePassword=run1-keyfile-1"
	cfg1.DatabasePairs[1].Target.ConnectionString = "mongodb://run1-dst1-user:tok@run1-oauth1@dst-1.example.com:27017/app?authMechanismProperties=TOKEN:run1-auth-1"

	runner := newStubRunner(nil)
	req1 := baseRunRequest(config.ModeBackfillOnly, store)
	req1.Config = cfg1
	res1, err := runner.Run(context.Background(), req1)
	if err != nil {
		t.Fatalf("first Run() error = %v, want nil", err)
	}
	if len(res1.Jobs) != 2 {
		t.Fatalf("len(res1.Jobs) = %d, want 2", len(res1.Jobs))
	}
	id0, id1 := res1.Jobs[0].JobID, res1.Jobs[1].JobID

	cfgPath0, err := store.EpochConfigPath(id0, 1)
	if err != nil {
		t.Fatalf("EpochConfigPath(%s, 1) error = %v", id0, err)
	}
	cfgPath1, err := store.EpochConfigPath(id1, 1)
	if err != nil {
		t.Fatalf("EpochConfigPath(%s, 1) error = %v", id1, err)
	}
	before0, err := os.ReadFile(cfgPath0)
	if err != nil {
		t.Fatalf("ReadFile(%q) error = %v", cfgPath0, err)
	}
	before1, err := os.ReadFile(cfgPath1)
	if err != nil {
		t.Fatalf("ReadFile(%q) error = %v", cfgPath1, err)
	}

	// Reorder DatabasePairs, rotate credentials, and change Bucket 3 tuning.
	cfg2 := &config.Config{
		InitialMigrationWorkers: 16,
		RetryConfig:             config.RetryConfig{MaxRetries: 10},
		DatabasePairs: []config.DatabasePair{
			{
				Source: config.SourceConfig{
					ConnectionString: "mongodb://rot-src1-user:p@ss:rot-src1!@SRC-1.example.com/admin?tls=true&tlsCertificateKeyFilePassword=rot-keyfile-1",
					Database:         "src_db_1",
				},
				Target: config.TargetConfig{
					ConnectionString: "mongodb://rot-dst1-user:tok@rot-oauth1@DST-1.example.com:27017/app?authMechanismProperties=TOKEN:rot-auth-1",
					Database:         "dst_db_1",
				},
			},
			{
				Source: config.SourceConfig{
					ConnectionString: "mongodb://rot-src0-user:p@ss:rot-src0!@SRC-0.example.com:27017/other?tlsCertificateKeyFilePassword=rot-keyfile-0",
					Database:         "src_db_0",
				},
				Target: config.TargetConfig{
					ConnectionString: "mongodb://rot-dst0-user:tok@rot-oauth0@DST-0.example.com/app?authMechanismProperties=TOKEN:rot-auth-0",
					Database:         "dst_db_0",
				},
			},
		},
	}

	req2 := baseRunRequest(config.ModeBackfillOnly, store)
	req2.Config = cfg2
	res2, err := runner.Run(context.Background(), req2)
	if err != nil {
		t.Fatalf("second Run() error = %v, want nil", err)
	}
	if len(res2.Jobs) != 2 {
		t.Fatalf("len(res2.Jobs) = %d, want 2", len(res2.Jobs))
	}
	if res2.Jobs[0].JobID != id1 || res2.Jobs[1].JobID != id0 {
		t.Fatalf("restarted JobIDs = [%s, %s], want [%s, %s]", res2.Jobs[0].JobID, res2.Jobs[1].JobID, id1, id0)
	}

	after0, err := os.ReadFile(cfgPath0)
	if err != nil {
		t.Fatalf("ReadFile(%q) after restart error = %v", cfgPath0, err)
	}
	after1, err := os.ReadFile(cfgPath1)
	if err != nil {
		t.Fatalf("ReadFile(%q) after restart error = %v", cfgPath1, err)
	}
	if !bytes.Equal(before0, after0) {
		t.Fatal("job 0 e0001/config-snapshot.json was modified across Bucket 3 restart")
	}
	if !bytes.Equal(before1, after1) {
		t.Fatal("job 1 e0001/config-snapshot.json was modified across Bucket 3 restart")
	}
	manifestBytes, err := os.ReadFile(filepath.Join(stateDir, "manifest.json"))
	if err != nil {
		t.Fatalf("ReadFile(manifest.json) error = %v", err)
	}
	for _, artifact := range []struct {
		name string
		data string
	}{
		{name: "manifest.json", data: string(manifestBytes)},
		{name: "job 0 e0001/config-snapshot.json", data: string(after0)},
		{name: "job 1 e0001/config-snapshot.json", data: string(after1)},
	} {
		for _, secret := range secretSentinels {
			if strings.Contains(artifact.data, secret) {
				t.Errorf("%s leaked secret sentinel %q", artifact.name, secret)
			}
		}
	}
}

func TestRunner_Run_Bucket2ScopeDriftFailsClosedWithTelemetry(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		dryRun bool
	}{
		{name: "writable", dryRun: false},
		{name: "dry-run", dryRun: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			stateDir := filepath.Join(t.TempDir(), "state")
			rwStore, err := state.Open(stateDir)
			if err != nil {
				t.Fatalf("state.Open(rw) error = %v", err)
			}

			origCfg := makeTestConfig(1)
			origCfg.DropEmptyFieldNames = false
			origCfg.FullDocumentMode = config.FullDocumentModeUpdateLookup
			origJobID := ensureTestJob(t, rwStore, origCfg, 0)
			if err := rwStore.Close(); err != nil {
				t.Fatalf("rwStore.Close() error = %v", err)
			}

			beforeTree := snapshotTree(t, stateDir)

			store, err := state.Open(stateDir, state.WithReadOnly(tc.dryRun))
			if err != nil {
				t.Fatalf("state.Open(readOnly=%v) error = %v", tc.dryRun, err)
			}
			t.Cleanup(func() {
				if closeErr := store.Close(); closeErr != nil {
					t.Errorf("store.Close() error = %v", closeErr)
				}
			})

			driftedCfg := makeTestConfig(1)
			driftedCfg.DropEmptyFieldNames = true
			driftedCfg.FullDocumentMode = config.FullDocumentModeRequired

			tracker := telemetry.NewProcessTracker()
			var backfillCalls atomic.Int32
			runner := newStubRunner(pipeline.PhaseRegistry{
				phase.IDBackfill: countingPhase("backfill", &backfillCalls),
			})

			req := baseRunRequest(config.ModeBackfillOnly, store)
			req.Config = driftedCfg
			req.Telemetry = tracker

			res, err := runner.Run(context.Background(), req)
			if !errors.Is(err, state.ErrScopeDrift) {
				t.Fatalf("Run() error = %v, want errors.Is(state.ErrScopeDrift)", err)
			}
			var driftErr *state.ScopeDriftError
			if !errors.As(err, &driftErr) {
				t.Fatalf("Run() error = %v, want errors.As(*state.ScopeDriftError)", err)
			}
			if driftErr.JobID != origJobID {
				t.Fatalf("driftErr.JobID = %q, want %q", driftErr.JobID, origJobID)
			}
			for _, wantDiff := range []string{
				"dropEmptyFieldNames: false -> true",
				"fullDocumentMode: updateLookup -> required",
			} {
				if !strings.Contains(err.Error(), wantDiff) {
					t.Errorf("Run() error = %q, want diff substring %q", err.Error(), wantDiff)
				}
			}

			if res.FinalLifecycleState != telemetry.LifecycleStateFailed {
				t.Fatalf("res.FinalLifecycleState = %q, want %q", res.FinalLifecycleState, telemetry.LifecycleStateFailed)
			}
			if len(res.Jobs) != 1 || res.Jobs[0].JobID != origJobID || res.Jobs[0].Epoch != 0 {
				t.Fatalf("res.Jobs = %+v, want single job with JobID=%s Epoch=0", res.Jobs, origJobID)
			}
			if !errors.Is(res.Jobs[0].Err, state.ErrScopeDrift) {
				t.Fatalf("res.Jobs[0].Err = %v, want errors.Is(state.ErrScopeDrift)", res.Jobs[0].Err)
			}
			if got := backfillCalls.Load(); got != 0 {
				t.Fatalf("backfill calls = %d, want 0", got)
			}

			raw := tracker.CollectRawCounters()
			if raw.LifecycleState != telemetry.LifecycleStateFailed {
				t.Fatalf("tracker.LifecycleState = %q, want %q", raw.LifecycleState, telemetry.LifecycleStateFailed)
			}
			jobRaw := findJobRaw(t, raw, origJobID)
			if jobRaw.LifecycleState != telemetry.LifecycleStateFailed {
				t.Fatalf("drifted job telemetry state = %q, want %q", jobRaw.LifecycleState, telemetry.LifecycleStateFailed)
			}
			if jobRaw.Phase != "" {
				t.Fatalf("drifted job telemetry phase = %q, want %q", jobRaw.Phase, "")
			}

			afterTree := snapshotTree(t, stateDir)
			if diff := cmp.Diff(beforeTree, afterTree); diff != "" {
				t.Fatalf("%s scope drift modified state directory (-before +after):\n%s", tc.name, diff)
			}
		})
	}
}
