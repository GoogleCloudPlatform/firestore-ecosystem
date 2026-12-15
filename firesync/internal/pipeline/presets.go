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

// Package pipeline defines declarative migration pipeline presets, transition
// gates, and phase registry validation for FireSync execution modes.
package pipeline

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/phase"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/telemetry"
)

// DefaultShutdownTimeout bounds graceful drain in Preset.Stop when no shorter
// shutdown timeout is configured on the execution environment or caller context.
const DefaultShutdownTimeout = 15 * time.Second

// Preset defines the uniform runtime lifecycle contract for executing and
// gracefully draining any FireSync migration pipeline mode.
// See PresetSpec for the immutable declarative definition of a pipeline mode.
type Preset interface {
	// Start executes the pipeline once and blocks until completion, stop/cancellation,
	// or failure. Implementations are single-use.
	Start(ctx context.Context, env *phase.ExecutionEnv) error

	// Stop is safe to call before Start, concurrently with Start, or idempotently
	// after completion. It initiates graceful cancellation and waits for active
	// execution to drain within min(ctx deadline, effective shutdown timeout)
	// (defaulting to DefaultShutdownTimeout).
	Stop(ctx context.Context) error
}

// StepScope specifies whether a pipeline Step runs once per FireSync process or
// independently for each configured database job.
type StepScope string

const (
	// StepScopeProcess indicates a step executes once for the entire FireSync process.
	StepScopeProcess StepScope = "process"
	// StepScopeJob indicates a step executes independently for each configured database job.
	StepScopeJob StepScope = "job"
)

// Step describes a single ordered phase invocation or transition gate in a PresetSpec.
type Step struct {
	Name           string
	Scope          StepScope
	PhaseID        phase.ID
	Gate           TransitionGate
	TelemetryPhase telemetry.Phase
}

// PresetSpec declares the immutable lifecycle policy and ordered steps for a v1.0 config.Mode.
// Use a Runner to instantiate a runtime Preset from a PresetSpec.
type PresetSpec struct {
	Mode                  config.Mode
	Name                  string
	Bounded               bool
	CancelSiblingsOnError bool
	Steps                 []Step
}

// PhaseRegistry maps canonical phase IDs to executable Phase implementations.
type PhaseRegistry map[phase.ID]phase.Phase

// Shared Step value template reused across all presets; holds no pointer fields, so struct copies stay isolated.
var preflightStep = Step{
	Name:           "preflight",
	Scope:          StepScopeProcess,
	PhaseID:        phase.IDPreflight,
	TelemetryPhase: telemetry.PhasePreflight,
}

// presetTemplates is the single source of truth for all supported v1.0 pipeline presets,
// kept in canonical order for both PresetSpecForMode and AllPresetSpecs.
var presetTemplates = []PresetSpec{
	{
		Mode:    config.ModeCaptureResumeToken,
		Name:    string(config.ModeCaptureResumeToken),
		Bounded: true,
		Steps: []Step{
			preflightStep,
			{
				Name:           "capture-token",
				Scope:          StepScopeJob,
				PhaseID:        phase.IDCaptureToken,
				TelemetryPhase: telemetry.PhaseCaptureResumeToken,
			},
		},
	},
	{
		Mode:    config.ModeBackfillOnly,
		Name:    string(config.ModeBackfillOnly),
		Bounded: true,
		Steps: []Step{
			preflightStep,
			{
				Name:           "backfill",
				Scope:          StepScopeJob,
				PhaseID:        phase.IDBackfill,
				TelemetryPhase: telemetry.PhaseBackfill,
			},
		},
	},
	{
		Mode:    config.ModeRetryDLQ,
		Name:    string(config.ModeRetryDLQ),
		Bounded: true,
		Steps: []Step{
			preflightStep,
			{
				Name:           "retry-dlq",
				Scope:          StepScopeJob,
				PhaseID:        phase.IDRetryDLQ,
				TelemetryPhase: telemetry.PhaseRetryDLQ,
			},
		},
	},
	{
		Mode:                  config.ModeCDCOnly,
		Name:                  string(config.ModeCDCOnly),
		Bounded:               false,
		CancelSiblingsOnError: true,
		Steps: []Step{
			preflightStep,
			{
				Name:  backfillGateName,
				Scope: StepScopeJob,
				Gate:  BackfillGate{},
			},
			{
				Name:           "streaming-cdc",
				Scope:          StepScopeJob,
				PhaseID:        phase.IDStreamingCDC,
				TelemetryPhase: telemetry.PhaseStreamingCDC,
			},
		},
	},
}

// PresetSpecForMode returns a deep-copied PresetSpec for the given v1.0 config.Mode.
//
// Matching is strict without whitespace trimming or case folding, and legacy
// backfill-and-cdc mode is rejected. Mutating the returned Steps slice never affects
// subsequent calls to PresetSpecForMode or AllPresetSpecs.
func PresetSpecForMode(mode config.Mode) (PresetSpec, error) {
	for _, p := range presetTemplates {
		if p.Mode == mode {
			return clonePresetSpec(p), nil
		}
	}
	return PresetSpec{}, fmt.Errorf("unsupported pipeline mode %q", mode)
}

// AllPresetSpecs returns all supported v1.0 pipeline preset specs in canonical order
// (capture-resume-token, backfill-only, retry-dlq, cdc-only).
//
// Every returned PresetSpec is deeply copied so caller mutations to the slice or
// Steps never affect subsequent calls.
func AllPresetSpecs() []PresetSpec {
	out := make([]PresetSpec, len(presetTemplates))
	for i, p := range presetTemplates {
		out[i] = clonePresetSpec(p)
	}
	return out
}

func clonePresetSpec(src PresetSpec) PresetSpec {
	cloned := src
	cloned.Steps = slices.Clone(src.Steps)
	return cloned
}

// RequiredPhaseIDs returns the unique phase.IDs needed to execute p.
//
// Always returns a non-nil slice (empty when no steps require a phase). Blank
// PhaseIDs (such as gate-only steps) are omitted; remaining IDs are deduplicated
// while preserving first-seen step order.
func (p PresetSpec) RequiredPhaseIDs() []phase.ID {
	required := make([]phase.ID, 0, len(p.Steps))
	seen := make(map[phase.ID]struct{}, len(p.Steps))
	for _, step := range p.Steps {
		if step.PhaseID == "" {
			continue
		}
		if _, exists := seen[step.PhaseID]; exists {
			continue
		}
		seen[step.PhaseID] = struct{}{}
		required = append(required, step.PhaseID)
	}
	return required
}

// ValidateForPreset verifies that every phase required by p is registered with
// a non-nil Phase implementation.
//
// Safe to call on a nil PhaseRegistry map. Uses a standard Go interface == nil
// check for registered entries, reports missing or nil phases in deterministic
// step order, and permits extra registered phases not required by p.
func (r PhaseRegistry) ValidateForPreset(p PresetSpec) error {
	required := p.RequiredPhaseIDs()
	var missing []string
	for _, id := range required {
		impl, ok := r[id]
		if !ok || impl == nil {
			missing = append(missing, string(id))
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("phase registry missing required phase(s) for preset %q: %s", p.Mode, strings.Join(missing, ", "))
	}
	return nil
}
