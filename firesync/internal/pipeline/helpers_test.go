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
	"fmt"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/phase"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/pipeline"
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
