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

// Package phase defines the shared execution contract, identifiers, signals,
// and per-pair execution environment for FireSync migration phases.
package phase

import (
	"context"
	"io"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/state"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/telemetry"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

// ID identifies a logical migration phase in the FireSync pipeline.
type ID string

// Canonical phase identifiers used for pipeline steps and epoch state tracking.
const (
	IDPreflight    ID = "preflight"
	IDCaptureToken ID = "capture-token"
	IDBackfill     ID = "backfill"
	IDRetryDLQ     ID = "retry-dlq"
	IDStreamingCDC ID = "streaming-cdc"
)

// Status describes the non-error execution outcome of a Phase.
type Status string

// Canonical non-error phase outcomes.
const (
	Completed   Status = "completed"
	Skipped     Status = "skipped"
	Interrupted Status = "interrupted"
)

// Signal instructs the pipeline runner to perform a lifecycle transition after a Phase returns.
type Signal string

// Canonical pipeline control signals. An omitted PhaseResult.Signal defaults to SignalNone.
const (
	SignalNone               Signal = ""
	SignalResetRecoveryEpoch Signal = "reset_recovery_epoch"
)

// Canonical DLQ error categories. These intentionally mirror pkg/migration.DLQCategory*
// so internal/phase remains decoupled from legacy pkg/migration until it is removed.
const (
	DLQErrorCategoryTransient = "transient"
	DLQErrorCategoryPermanent = "permanent"
	DLQErrorCategoryUnknown   = "unknown"
)

// PhaseResult captures the outcome, optional control signal, and non-negative failure
// count reported by a Phase.Run call. FailedCount must be >= 0 (0 when none failed).
type PhaseResult struct {
	Status      Status
	Signal      Signal
	FailedCount int64
	Reason      string
}

// Phase is a single executable unit in a FireSync pipeline.
type Phase interface {
	Name() string
	Run(ctx context.Context, env *ExecutionEnv) (PhaseResult, error)
}

// DLQInspector queries unresolved dead-letter queue entries for a database pair.
// CountUnresolved expects dlqPhase to be state.DLQPhaseBackfill or state.DLQPhaseCDC.
type DLQInspector interface {
	CountUnresolved(ctx context.Context, pairIndex int, dlqPhase string) (int64, error)
}

// RetryOptions scopes a retry-dlq phase run by DLQ phase and error category.
type RetryOptions struct {
	TargetPhase   string // state.DLQPhaseBackfill or state.DLQPhaseCDC; empty means all.
	ErrorCategory string // DLQErrorCategory* constant; empty means all.
}

// ExecutionEnv carries run-scoped collaborators and pair-scoped execution context for a Phase.
// ShutdownTimeout <= 0 selects the pipeline runner's default shutdown timeout.
//
// A base ExecutionEnv shared across concurrent ForPair calls must be treated as read-only.
// Shared collaborators (Config, Store, DLQ, Telemetry, Log) are copied by reference and must
// remain read-only or concurrency-safe; Pair is shallow-copied, so any nested slices on Pair
// (such as Target.Collections and Target.Indexes) remain shared read-only across clones.
type ExecutionEnv struct {
	// PairIndex is the 0-based index of the active database pair (negative for run-scoped steps).
	PairIndex int

	Pair config.DatabasePair

	// Epoch is the pair's 1-based (>= 1) logical baseline counter (not a timestamp),
	// matching state.PairManifest.ActiveEpoch (0 for run-scoped steps). It stays unchanged
	// across normal restarts and resumes and advances only on a recovery epoch reset.
	Epoch int

	// AllowEpochReset reports whether the phase may emit SignalResetRecoveryEpoch for this
	// pair under the active mode, dry-run setting, and remaining per-run reset budget.
	AllowEpochReset bool

	Mode                 config.Mode
	Config               *config.Config
	Store                *state.StateStore
	DLQ                  DLQInspector
	Telemetry            telemetry.Reporter
	Log                  *logger.Logger
	WorkDir              string
	DryRun               bool
	AutoRetryBackfillDLQ bool
	CDCStartTimestamp    *primitive.Timestamp
	ShutdownTimeout      time.Duration
	Retry                *RetryOptions
}

// Reporter returns e.Telemetry if non-nil, or telemetry.NoopReporter{} when e or e.Telemetry
// is nil. Uses a standard interface nil check, so a typed-nil concrete reporter such as
// (*telemetry.RunTracker)(nil) is returned as-is and relies on its nil-receiver contract.
func (e *ExecutionEnv) Reporter() telemetry.Reporter {
	if e == nil || e.Telemetry == nil {
		return telemetry.NoopReporter{}
	}
	return e.Telemetry
}

// PairReporter returns the pair-scoped telemetry reporter for e.PairIndex by
// delegating to e.Reporter().Pair(e.PairIndex). Returns telemetry.NoopPairReporter{}
// when e is nil, e.PairIndex < 0 (such as run-scoped steps), e.Telemetry is nil,
// or the underlying Reporter returns nil.
func (e *ExecutionEnv) PairReporter() telemetry.PairReporter {
	if e == nil || e.PairIndex < 0 {
		return telemetry.NoopPairReporter{}
	}
	if pr := e.Reporter().Pair(e.PairIndex); pr != nil {
		return pr
	}
	return telemetry.NoopPairReporter{}
}

// Logger returns e.Log when usable, or allocates a fresh discard logger writing to io.Discard
// whenever e, e.Log, or e.Log.Logger is nil without mutating e or sharing mutable state.
func (e *ExecutionEnv) Logger() *logger.Logger {
	if e == nil || e.Log == nil || e.Log.Logger == nil {
		l := logger.New()
		l.SetOutput(io.Discard)
		return l
	}
	return e.Log
}

// ForPair returns a pair-scoped copy of e with PairIndex, Pair, Epoch, and AllowEpochReset set
// verbatim (without clamping negative pairIndex or non-positive epoch). When e is nil, it starts
// from a zero-value ExecutionEnv. Non-nil Retry and CDCStartTimestamp pointers are copied into
// fresh allocations (nil remains nil); Pair is shallow-copied.
func (e *ExecutionEnv) ForPair(pairIndex int, pair config.DatabasePair, epoch int, allowEpochReset bool) *ExecutionEnv {
	var clone ExecutionEnv
	if e != nil {
		clone = *e
		if e.Retry != nil {
			retryCopy := *e.Retry
			clone.Retry = &retryCopy
		}
		if e.CDCStartTimestamp != nil {
			tsCopy := *e.CDCStartTimestamp
			clone.CDCStartTimestamp = &tsCopy
		}
	}
	clone.PairIndex = pairIndex
	clone.Pair = pair
	clone.Epoch = epoch
	clone.AllowEpochReset = allowEpochReset
	return &clone
}
