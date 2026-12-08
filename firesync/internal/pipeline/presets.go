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
	"fmt"
	"strings"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/phase"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/state"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/telemetry"
)

// StepScope specifies whether a pipeline Step runs once per migration run or
// independently for each database pair.
type StepScope string

const (
	// StepScopeRun indicates a step executes once for the entire migration run.
	StepScopeRun StepScope = "run"
	// StepScopePair indicates a step executes per configured database pair.
	StepScopePair StepScope = "pair"
)

// Step describes a single ordered phase invocation or transition gate in a Preset.
type Step struct {
	Name                    string
	Scope                   StepScope
	PhaseID                 phase.ID
	Gate                    TransitionGate
	TelemetryPhase          telemetry.Phase
	SkipOnManifestCompleted bool
	SkipIfValidResumeToken  bool
	OptionalAutoRetryDLQ    bool
	Retry                   *phase.RetryOptions
}

// Preset declares the lifecycle policy and ordered steps for a config.Mode.
type Preset struct {
	Mode                  config.Mode
	Name                  string
	Bounded               bool
	CancelSiblingsOnError bool
	AllowEpochReset       bool
	RecoveryRestartStep   phase.ID
	Steps                 []Step
}

// PhaseRegistry maps canonical phase IDs to executable Phase implementations.
type PhaseRegistry map[phase.ID]phase.Phase

// presetTemplates is the single source of truth for all supported pipeline presets,
// kept in canonical order for both PresetForMode and AllPresets.
var presetTemplates = []Preset{
	{
		Mode:    config.ModeCaptureResumeToken,
		Name:    string(config.ModeCaptureResumeToken),
		Bounded: true,
		Steps: []Step{
			{
				Name:           "preflight",
				Scope:          StepScopeRun,
				PhaseID:        phase.IDPreflight,
				TelemetryPhase: telemetry.PhasePreflight,
			},
			{
				Name:                   "capture-token",
				Scope:                  StepScopePair,
				PhaseID:                phase.IDCaptureToken,
				TelemetryPhase:         telemetry.PhaseCaptureResumeToken,
				SkipIfValidResumeToken: false,
			},
		},
	},
	{
		Mode:    config.ModeBackfillOnly,
		Name:    string(config.ModeBackfillOnly),
		Bounded: true,
		Steps: []Step{
			{
				Name:           "preflight",
				Scope:          StepScopeRun,
				PhaseID:        phase.IDPreflight,
				TelemetryPhase: telemetry.PhasePreflight,
			},
			{
				Name:           "backfill",
				Scope:          StepScopePair,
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
			{
				Name:           "preflight",
				Scope:          StepScopeRun,
				PhaseID:        phase.IDPreflight,
				TelemetryPhase: telemetry.PhasePreflight,
			},
			{
				Name:           "retry-dlq",
				Scope:          StepScopePair,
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
			{
				Name:           "preflight",
				Scope:          StepScopeRun,
				PhaseID:        phase.IDPreflight,
				TelemetryPhase: telemetry.PhasePreflight,
			},
			{
				Name:  "backfill-gate",
				Scope: StepScopePair,
				Gate:  BackfillGate{},
			},
			{
				Name:           "streaming-cdc",
				Scope:          StepScopePair,
				PhaseID:        phase.IDStreamingCDC,
				TelemetryPhase: telemetry.PhaseStreamingCDC,
			},
		},
	},
	{
		Mode:                  config.ModeBackfillAndCDC,
		Name:                  string(config.ModeBackfillAndCDC),
		Bounded:               false,
		CancelSiblingsOnError: true,
		AllowEpochReset:       true,
		RecoveryRestartStep:   phase.IDCaptureToken,
		Steps: []Step{
			{
				Name:           "preflight",
				Scope:          StepScopeRun,
				PhaseID:        phase.IDPreflight,
				TelemetryPhase: telemetry.PhasePreflight,
			},
			{
				Name:                   "capture-token",
				Scope:                  StepScopePair,
				PhaseID:                phase.IDCaptureToken,
				TelemetryPhase:         telemetry.PhaseCaptureResumeToken,
				SkipIfValidResumeToken: true,
			},
			{
				Name:                    "backfill",
				Scope:                   StepScopePair,
				PhaseID:                 phase.IDBackfill,
				TelemetryPhase:          telemetry.PhaseBackfill,
				SkipOnManifestCompleted: true,
			},
			{
				Name:                 "auto-retry-dlq",
				Scope:                StepScopePair,
				PhaseID:              phase.IDRetryDLQ,
				TelemetryPhase:       telemetry.PhaseRetryDLQ,
				OptionalAutoRetryDLQ: true,
				Retry: &phase.RetryOptions{
					TargetPhase:   state.DLQPhaseBackfill,
					ErrorCategory: phase.DLQErrorCategoryTransient,
				},
			},
			{
				Name:  "backfill-gate",
				Scope: StepScopePair,
				Gate:  BackfillGate{},
			},
			{
				Name:           "streaming-cdc",
				Scope:          StepScopePair,
				PhaseID:        phase.IDStreamingCDC,
				TelemetryPhase: telemetry.PhaseStreamingCDC,
			},
		},
	},
}

// PresetForMode returns a deep-copied Preset for the given config.Mode.
//
// Matching is strict without whitespace trimming or case folding. Mutating the
// returned Preset's Steps slice, step fields, or Retry pointers never affects
// subsequent calls to PresetForMode or AllPresets.
func PresetForMode(mode config.Mode) (Preset, error) {
	for _, p := range presetTemplates {
		if p.Mode == mode {
			return clonePreset(p), nil
		}
	}
	return Preset{}, fmt.Errorf("unsupported pipeline mode %q", mode)
}

// AllPresets returns all supported pipeline presets in canonical order
// (capture-resume-token, backfill-only, retry-dlq, cdc-only, backfill-and-cdc).
//
// Every returned Preset is deeply copied so caller mutations to the slice,
// Steps, or Retry options never affect subsequent calls.
func AllPresets() []Preset {
	out := make([]Preset, len(presetTemplates))
	for i, p := range presetTemplates {
		out[i] = clonePreset(p)
	}
	return out
}

func clonePreset(src Preset) Preset {
	cloned := src
	if src.Steps != nil {
		steps := make([]Step, len(src.Steps))
		for i, s := range src.Steps {
			if s.Retry != nil {
				retryCopy := *s.Retry
				s.Retry = &retryCopy
			}
			steps[i] = s
		}
		cloned.Steps = steps
	}
	return cloned
}

// RequiredPhaseIDs returns the unique phase.IDs needed to execute p under the
// given autoRetryBackfillDLQ and dryRun flags.
//
// Always returns a non-nil slice (empty when no steps require a phase). Blank
// PhaseIDs (such as gate-only steps) and OptionalAutoRetryDLQ steps when
// !autoRetryBackfillDLQ || dryRun are omitted; remaining IDs are deduplicated
// while preserving first-seen step order.
func (p Preset) RequiredPhaseIDs(autoRetryBackfillDLQ, dryRun bool) []phase.ID {
	required := make([]phase.ID, 0, len(p.Steps))
	seen := make(map[phase.ID]struct{}, len(p.Steps))
	for _, step := range p.Steps {
		if step.PhaseID == "" {
			continue
		}
		if step.OptionalAutoRetryDLQ && (!autoRetryBackfillDLQ || dryRun) {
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

// ValidateForPreset verifies that every phase required by p under the given
// autoRetryBackfillDLQ and dryRun flags is registered with a non-nil Phase.
//
// Safe to call on a nil PhaseRegistry map. Uses a standard Go interface == nil
// check for registered entries, reports missing or nil phases in deterministic
// step order, and permits extra registered phases not required by p.
func (r PhaseRegistry) ValidateForPreset(p Preset, autoRetryBackfillDLQ, dryRun bool) error {
	required := p.RequiredPhaseIDs(autoRetryBackfillDLQ, dryRun)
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
