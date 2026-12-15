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
	"maps"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/phase"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/pipeline"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/state"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
)

type stubPhase struct {
	name string
}

var _ phase.Phase = (*stubPhase)(nil)

func (s *stubPhase) Name() string {
	return s.name
}

func (s *stubPhase) Run(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
	return phase.PhaseResult{Status: phase.Completed}, nil
}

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

func newFuncPhase(name string, run func(context.Context, *phase.ExecutionEnv) (phase.PhaseResult, error)) phase.Phase {
	return &funcPhase{name: name, run: run}
}

func countingPhase(name string, calls *atomic.Int32) phase.Phase {
	return newFuncPhase(name, func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
		calls.Add(1)
		return phase.PhaseResult{Status: phase.Completed}, nil
	})
}

func staticPhase(name string, res phase.PhaseResult, err error) phase.Phase {
	return newFuncPhase(name, func(_ context.Context, _ *phase.ExecutionEnv) (phase.PhaseResult, error) {
		return res, err
	})
}

type fakeDLQInspector struct {
	count int64
	err   error
	fn    func(context.Context, string, string) (int64, error)

	mu       sync.Mutex
	calls    int
	ctx      context.Context
	jobID    string
	dlqPhase string
}

var _ phase.DLQInspector = (*fakeDLQInspector)(nil)

func (f *fakeDLQInspector) CountUnresolved(ctx context.Context, jobID string, dlqPhase string) (int64, error) {
	f.mu.Lock()
	f.calls++
	f.ctx = ctx
	f.jobID = jobID
	f.dlqPhase = dlqPhase
	fn := f.fn
	count := f.count
	err := f.err
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, jobID, dlqPhase)
	}
	return count, err
}

func (f *fakeDLQInspector) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func testJobUUID(n int) string {
	return fmt.Sprintf("00000000-0000-4000-8000-%012x", uint64(n)+1)
}

func stubRegistry(ids ...phase.ID) pipeline.PhaseRegistry {
	reg := make(pipeline.PhaseRegistry, len(ids))
	for _, id := range ids {
		reg[id] = &stubPhase{name: string(id)}
	}
	return reg
}

func newStubRunner(overrides pipeline.PhaseRegistry) *pipeline.Runner {
	reg := stubRegistry(phase.IDPreflight, phase.IDCaptureToken, phase.IDBackfill, phase.IDRetryDLQ, phase.IDStreamingCDC)
	maps.Copy(reg, overrides)
	return pipeline.NewRunner(reg)
}

func makeTestConfig(jobCount int) *config.Config {
	pairs := make([]config.DatabasePair, jobCount)
	for i := range jobCount {
		pairs[i] = config.DatabasePair{
			Source: config.SourceConfig{
				ConnectionString: fmt.Sprintf("mongodb://src-%d.example.com:27017", i),
				Database:         fmt.Sprintf("src_db_%d", i),
			},
			Target: config.TargetConfig{
				ConnectionString: fmt.Sprintf("mongodb://dst-%d.example.com:27017", i),
				Database:         fmt.Sprintf("dst_db_%d", i),
			},
		}
	}
	return &config.Config{DatabasePairs: pairs}
}

func openTestStore(t *testing.T, readOnly bool) (*state.StateStore, string) {
	t.Helper()
	stateDir := filepath.Join(t.TempDir(), "state")
	return openTestStoreAt(t, stateDir, readOnly), stateDir
}

func openTestStoreAt(t *testing.T, stateDir string, readOnly bool) *state.StateStore {
	t.Helper()
	store, err := state.Open(stateDir, state.WithReadOnly(readOnly))
	if err != nil {
		t.Fatalf("state.Open(%q, readOnly=%v) error = %v", stateDir, readOnly, err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil && !errors.Is(err, state.ErrStoreClosed) {
			t.Errorf("store.Close() error = %v", err)
		}
	})
	return store
}

// ensureTestJob registers cfg.DatabasePairs[idx] in store via BuildJobConfig
// and returns its canonical job UUID.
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

// seedResumeTokensForConfig registers every database pair in cfg and commits a
// valid initial resume token for each job so BackfillGate allows CDC execution.
func seedResumeTokensForConfig(t *testing.T, store *state.StateStore, cfg *config.Config) []string {
	t.Helper()
	jobIDs := make([]string, len(cfg.DatabasePairs))
	for i := range cfg.DatabasePairs {
		jobID := ensureTestJob(t, store, cfg, i)
		seedValidResumeToken(t, store, jobID, fmt.Sprintf("resume-token-%d", i))
		jobIDs[i] = jobID
	}
	return jobIDs
}

// ensureGateTestJob registers a deterministic job in store directly via
// state.BuildJobIdentity (avoiding config-based helpers needed only by runner tests)
// and returns its canonical job UUID.
func ensureGateTestJob(t *testing.T, store *state.StateStore, n int) string {
	t.Helper()
	id, err := state.BuildJobIdentity(
		fmt.Sprintf("mongodb://src-%d.example.com:27017", n),
		fmt.Sprintf("srcdb_%d", n),
		state.DefaultReplicationMethod,
		fmt.Sprintf("mongodb://dst-%d.example.com:27017", n),
		fmt.Sprintf("dstdb_%d", n),
	)
	if err != nil {
		t.Fatalf("state.BuildJobIdentity(%d) error = %v", n, err)
	}
	jobID, _, err := store.EnsureJobEpoch(id, state.JobScope{}, state.JobTuningSnapshot{})
	if err != nil {
		t.Fatalf("store.EnsureJobEpoch(%d) error = %v", n, err)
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
		t.Fatalf("commitValidResumeToken(%q) error = %v", jobID, err)
	}
}

func seedGateTestJobWithToken(t *testing.T, store *state.StateStore, n int) string {
	t.Helper()
	jobID := ensureGateTestJob(t, store, n)
	seedValidResumeToken(t, store, jobID, "resume-token-0")
	return jobID
}

// corruptJobCheckpoint ensures jobID has a committed checkpoint file on disk and
// overwrites it with malformed JSON so HasValidResumeToken fails closed.
func corruptJobCheckpoint(t *testing.T, store *state.StateStore, jobID string) {
	t.Helper()
	job, ok := store.JobManifest(jobID)
	if !ok {
		t.Fatalf("store.JobManifest(%q) = false, want registered job", jobID)
	}
	if job.ActiveCheckpointGen == 0 {
		seedValidResumeToken(t, store, jobID, "resume-token-0")
		job, ok = store.JobManifest(jobID)
		if !ok {
			t.Fatalf("store.JobManifest(%q) = false after commit", jobID)
		}
	}
	path, err := store.CheckpointPath(jobID, job.ActiveEpoch, job.ActiveCheckpointGen)
	if err != nil {
		t.Fatalf("store.CheckpointPath(%q, %d, %d) error = %v", jobID, job.ActiveEpoch, job.ActiveCheckpointGen, err)
	}
	if err := os.WriteFile(path, []byte("{corrupt-checkpoint-json"), 0o600); err != nil {
		t.Fatalf("os.WriteFile(%q) error = %v", path, err)
	}
}
