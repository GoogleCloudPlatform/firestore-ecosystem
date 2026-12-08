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
	"maps"
	"slices"
	"sync"
	"sync/atomic"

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

type dlqCall struct {
	pairIndex int
	dlqPhase  string
}

type fakeDLQInspector struct {
	count int64
	err   error
	fn    func(context.Context, int, string) (int64, error)

	mu        sync.Mutex
	calls     int
	ctx       context.Context
	pairIndex int
	dlqPhase  string
	recorded  []dlqCall
}

var _ phase.DLQInspector = (*fakeDLQInspector)(nil)

func (f *fakeDLQInspector) CountUnresolved(ctx context.Context, pairIndex int, dlqPhase string) (int64, error) {
	f.mu.Lock()
	f.calls++
	f.ctx = ctx
	f.pairIndex = pairIndex
	f.dlqPhase = dlqPhase
	f.recorded = append(f.recorded, dlqCall{pairIndex: pairIndex, dlqPhase: dlqPhase})
	fn := f.fn
	count := f.count
	err := f.err
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, pairIndex, dlqPhase)
	}
	return count, err
}

func (f *fakeDLQInspector) recordedCalls() []dlqCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.recorded)
}

func stubRegistry(ids ...phase.ID) pipeline.PhaseRegistry {
	reg := make(pipeline.PhaseRegistry, len(ids))
	for _, id := range ids {
		reg[id] = &stubPhase{name: string(id)}
	}
	return reg
}

func newStubRunner(overrides pipeline.PhaseRegistry) *pipeline.Runner {
	reg := stubRegistry(phase.IDPreflight, phase.IDCaptureToken, phase.IDBackfill, phase.IDStreamingCDC)
	maps.Copy(reg, overrides)
	return pipeline.NewRunner(reg)
}
