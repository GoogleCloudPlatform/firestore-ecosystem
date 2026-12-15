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
	"os"
	"path/filepath"
	"testing"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/phase"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/pipeline"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/state"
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

type fakeDLQInspector struct {
	count int64
	err   error

	calls    int
	ctx      context.Context
	jobID    string
	dlqPhase string
}

var _ phase.DLQInspector = (*fakeDLQInspector)(nil)

func (f *fakeDLQInspector) CountUnresolved(ctx context.Context, jobID string, dlqPhase string) (int64, error) {
	f.calls++
	f.ctx = ctx
	f.jobID = jobID
	f.dlqPhase = dlqPhase
	return f.count, f.err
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
