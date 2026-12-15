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

// ErrGateBlocked reports that a TransitionGate denied progression because a
// pipeline precondition was not satisfied (such as a missing resume token or
// unresolved backfill DLQ records).
var ErrGateBlocked = errors.New("pipeline transition gate blocked")

// GateBlockedReason identifies why a TransitionGate denied progression so
// callers and future JSON envelopes can branch without parsing error prose.
type GateBlockedReason string

const (
	// GateBlockedMissingResumeToken reports that no valid persisted CDC resume
	// token exists for the job and no explicit CDCStartTimestamp was provided.
	GateBlockedMissingResumeToken GateBlockedReason = "missing_resume_token"

	// GateBlockedUnresolvedBackfillDLQ reports that unresolved backfill dead-letter
	// queue records remain for the job.
	GateBlockedUnresolvedBackfillDLQ GateBlockedReason = "unresolved_backfill_dlq"
)

// GateBlockedError describes a structured TransitionGate precondition refusal
// and wraps ErrGateBlocked for errors.Is matching.
type GateBlockedError struct {
	Gate            string
	JobID           string
	Reason          GateBlockedReason
	UnresolvedCount int64 // populated only when Reason == GateBlockedUnresolvedBackfillDLQ
}

// Error returns a descriptive summary of the blocked transition gate.
// Calling Error on a nil *GateBlockedError returns ErrGateBlocked.Error().
func (e *GateBlockedError) Error() string {
	if e == nil {
		return ErrGateBlocked.Error()
	}
	switch e.Reason {
	case GateBlockedMissingResumeToken:
		return fmt.Sprintf("%s: %s: no valid CDC resume token for job %s (%s)", e.Gate, ErrGateBlocked, e.JobID, e.Reason)
	case GateBlockedUnresolvedBackfillDLQ:
		return fmt.Sprintf("%s: %s: %d unresolved backfill DLQ record(s) remain for job %s (%s)", e.Gate, ErrGateBlocked, e.UnresolvedCount, e.JobID, e.Reason)
	default:
		if e.Reason != "" {
			return fmt.Sprintf("%s: %s: %s for job %s", e.Gate, ErrGateBlocked, e.Reason, e.JobID)
		}
		return fmt.Sprintf("%s: %s for job %s", e.Gate, ErrGateBlocked, e.JobID)
	}
}

// Unwrap returns ErrGateBlocked for errors.Is matching.
func (e *GateBlockedError) Unwrap() error {
	return ErrGateBlocked
}

// TransitionGate evaluates a precondition before proceeding to subsequent steps
// in a FireSync migration pipeline.
type TransitionGate interface {
	Name() string
	Check(ctx context.Context, env *phase.ExecutionEnv) error
}

// BackfillGate blocks streaming CDC until the job has a valid persisted resume
// token (unless CDCStartTimestamp or DryRun is set) and zero unresolved backfill
// DLQ records. BackfillGate is stateless and safe for concurrent use.
type BackfillGate struct{}

// Name returns the canonical identifier of the backfill transition gate.
func (BackfillGate) Name() string {
	return backfillGateName
}

// Check verifies backfill-to-CDC preconditions for env.JobID in strict fail-closed order:
//  1. Validate env, JobID UUID, and required collaborators (Store and DLQ when !env.DryRun).
//  2. When env.Store != nil, check HasValidResumeToken(env.JobID): any read/corruption
//     error fails closed as a non-ErrGateBlocked error even on DryRun or when
//     CDCStartTimestamp is set; a missing token blocks with *GateBlockedError
//     (GateBlockedMissingResumeToken) unless CDCStartTimestamp != nil or DryRun is true.
//  3. When env.DLQ != nil, forward ctx verbatim to CountUnresolved(ctx, env.JobID, DLQPhaseBackfill):
//     errors and negative counts return non-ErrGateBlocked errors, and count > 0
//     blocks with *GateBlockedError (GateBlockedUnresolvedBackfillDLQ).
func (BackfillGate) Check(ctx context.Context, env *phase.ExecutionEnv) error {
	if env == nil {
		return fmt.Errorf("%s: execution environment is nil", backfillGateName)
	}
	if err := state.ValidateUUID(env.JobID); err != nil {
		return fmt.Errorf("%s: invalid job ID: %w", backfillGateName, err)
	}
	if !env.DryRun && env.Store == nil {
		return fmt.Errorf("%s: state store is nil for job %s", backfillGateName, env.JobID)
	}
	if !env.DryRun && env.DLQ == nil {
		return fmt.Errorf("%s: DLQ inspector is nil for job %s", backfillGateName, env.JobID)
	}

	if env.Store != nil {
		hasToken, err := env.Store.HasValidResumeToken(env.JobID)
		if err != nil {
			return fmt.Errorf("%s: check resume token for job %s: %w", backfillGateName, env.JobID, err)
		}
		if !hasToken && env.CDCStartTimestamp == nil && !env.DryRun {
			return &GateBlockedError{
				Gate:   backfillGateName,
				JobID:  env.JobID,
				Reason: GateBlockedMissingResumeToken,
			}
		}
	}

	if env.DLQ != nil {
		count, err := env.DLQ.CountUnresolved(ctx, env.JobID, state.DLQPhaseBackfill)
		if err != nil {
			return fmt.Errorf("%s: count unresolved backfill DLQ records for job %s: %w", backfillGateName, env.JobID, err)
		}
		if count < 0 {
			return fmt.Errorf("%s: invalid unresolved backfill DLQ count %d for job %s: must be >= 0", backfillGateName, count, env.JobID)
		}
		if count > 0 {
			return &GateBlockedError{
				Gate:            backfillGateName,
				JobID:           env.JobID,
				Reason:          GateBlockedUnresolvedBackfillDLQ,
				UnresolvedCount: count,
			}
		}
	}

	return nil
}
