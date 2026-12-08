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

package pipeline

import (
	"context"
	"errors"
	"fmt"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/phase"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/state"
)

const backfillGateName = "backfill-gate"

// ErrGateBlocked reports that a TransitionGate denied progression because its
// precondition was not met (for example, unresolved backfill DLQ records remain).
var ErrGateBlocked = errors.New("pipeline transition gate blocked")

// TransitionGate evaluates a precondition before proceeding to subsequent steps
// in a FireSync migration pipeline.
type TransitionGate interface {
	Name() string
	Check(ctx context.Context, env *phase.ExecutionEnv) error
}

// BackfillGate blocks streaming CDC when unresolved backfill DLQ records exist
// for the pair. BackfillGate is stateless and safe for concurrent use.
type BackfillGate struct{}

// Name returns the canonical identifier of the backfill transition gate.
func (BackfillGate) Name() string {
	return backfillGateName
}

// Check verifies that no unresolved backfill DLQ records remain for env.PairIndex.
//
// ErrGateBlocked is wrapped exclusively when CountUnresolved returns count > 0.
// Wiring, validation, and backend failures (nil env, negative PairIndex, nil
// env.DLQ when !env.DryRun, CountUnresolved errors, or negative counts) return
// descriptive non-ErrGateBlocked errors.
//
// When env.DryRun is true, inspection is skipped only if env.DLQ == nil; if a
// non-nil DLQ inspector is provided during a dry run, CountUnresolved is still
// evaluated and count > 0 blocks with ErrGateBlocked. Uses standard Go interface
// == nil checks for env.DLQ and forwards ctx verbatim.
func (BackfillGate) Check(ctx context.Context, env *phase.ExecutionEnv) error {
	if env == nil {
		return fmt.Errorf("%s: execution environment is nil", backfillGateName)
	}
	if env.PairIndex < 0 {
		return fmt.Errorf("%s: invalid pair index %d: must be >= 0", backfillGateName, env.PairIndex)
	}
	if env.DLQ == nil {
		if env.DryRun {
			return nil
		}
		return fmt.Errorf("%s: DLQ inspector is nil for pair %d", backfillGateName, env.PairIndex)
	}

	count, err := env.DLQ.CountUnresolved(ctx, env.PairIndex, state.DLQPhaseBackfill)
	if err != nil {
		return fmt.Errorf("%s: count unresolved backfill DLQ records for pair %d: %w", backfillGateName, env.PairIndex, err)
	}
	if count < 0 {
		return fmt.Errorf("%s: invalid unresolved backfill DLQ count %d for pair %d: must be >= 0", backfillGateName, count, env.PairIndex)
	}
	if count > 0 {
		return fmt.Errorf("%s: %w: %d unresolved backfill DLQ record(s) remain for pair %d", backfillGateName, ErrGateBlocked, count, env.PairIndex)
	}
	return nil
}
