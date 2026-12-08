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
	"strings"
	"testing"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/phase"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/pipeline"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/state"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/telemetry"
	"github.com/google/go-cmp/cmp"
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

func TestPresetForMode_MatchesCanonicalDefinitions(t *testing.T) {
	t.Parallel()

	cases := []struct {
		mode config.Mode
		want pipeline.Preset
	}{
		{
			mode: config.ModeCaptureResumeToken,
			want: pipeline.Preset{
				Mode:    config.ModeCaptureResumeToken,
				Name:    "capture-resume-token",
				Bounded: true,
				Steps: []pipeline.Step{
					{
						Name:           "preflight",
						Scope:          pipeline.StepScopeRun,
						PhaseID:        phase.IDPreflight,
						TelemetryPhase: telemetry.PhasePreflight,
					},
					{
						Name:                   "capture-token",
						Scope:                  pipeline.StepScopePair,
						PhaseID:                phase.IDCaptureToken,
						TelemetryPhase:         telemetry.PhaseCaptureResumeToken,
						SkipIfValidResumeToken: false,
					},
				},
			},
		},
		{
			mode: config.ModeBackfillOnly,
			want: pipeline.Preset{
				Mode:    config.ModeBackfillOnly,
				Name:    "backfill-only",
				Bounded: true,
				Steps: []pipeline.Step{
					{
						Name:           "preflight",
						Scope:          pipeline.StepScopeRun,
						PhaseID:        phase.IDPreflight,
						TelemetryPhase: telemetry.PhasePreflight,
					},
					{
						Name:           "backfill",
						Scope:          pipeline.StepScopePair,
						PhaseID:        phase.IDBackfill,
						TelemetryPhase: telemetry.PhaseBackfill,
					},
				},
			},
		},
		{
			mode: config.ModeRetryDLQ,
			want: pipeline.Preset{
				Mode:    config.ModeRetryDLQ,
				Name:    "retry-dlq",
				Bounded: true,
				Steps: []pipeline.Step{
					{
						Name:           "preflight",
						Scope:          pipeline.StepScopeRun,
						PhaseID:        phase.IDPreflight,
						TelemetryPhase: telemetry.PhasePreflight,
					},
					{
						Name:           "retry-dlq",
						Scope:          pipeline.StepScopePair,
						PhaseID:        phase.IDRetryDLQ,
						TelemetryPhase: telemetry.PhaseRetryDLQ,
					},
				},
			},
		},
		{
			mode: config.ModeCDCOnly,
			want: pipeline.Preset{
				Mode:                  config.ModeCDCOnly,
				Name:                  "cdc-only",
				Bounded:               false,
				CancelSiblingsOnError: true,
				Steps: []pipeline.Step{
					{
						Name:           "preflight",
						Scope:          pipeline.StepScopeRun,
						PhaseID:        phase.IDPreflight,
						TelemetryPhase: telemetry.PhasePreflight,
					},
					{
						Name:  "backfill-gate",
						Scope: pipeline.StepScopePair,
						Gate:  pipeline.BackfillGate{},
					},
					{
						Name:           "streaming-cdc",
						Scope:          pipeline.StepScopePair,
						PhaseID:        phase.IDStreamingCDC,
						TelemetryPhase: telemetry.PhaseStreamingCDC,
					},
				},
			},
		},
		{
			mode: config.ModeBackfillAndCDC,
			want: pipeline.Preset{
				Mode:                  config.ModeBackfillAndCDC,
				Name:                  "backfill-and-cdc",
				Bounded:               false,
				CancelSiblingsOnError: true,
				AllowEpochReset:       true,
				RecoveryRestartStep:   phase.IDCaptureToken,
				Steps: []pipeline.Step{
					{
						Name:           "preflight",
						Scope:          pipeline.StepScopeRun,
						PhaseID:        phase.IDPreflight,
						TelemetryPhase: telemetry.PhasePreflight,
					},
					{
						Name:                   "capture-token",
						Scope:                  pipeline.StepScopePair,
						PhaseID:                phase.IDCaptureToken,
						TelemetryPhase:         telemetry.PhaseCaptureResumeToken,
						SkipIfValidResumeToken: true,
					},
					{
						Name:                    "backfill",
						Scope:                   pipeline.StepScopePair,
						PhaseID:                 phase.IDBackfill,
						TelemetryPhase:          telemetry.PhaseBackfill,
						SkipOnManifestCompleted: true,
					},
					{
						Name:                 "auto-retry-dlq",
						Scope:                pipeline.StepScopePair,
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
						Scope: pipeline.StepScopePair,
						Gate:  pipeline.BackfillGate{},
					},
					{
						Name:           "streaming-cdc",
						Scope:          pipeline.StepScopePair,
						PhaseID:        phase.IDStreamingCDC,
						TelemetryPhase: telemetry.PhaseStreamingCDC,
					},
				},
			},
		},
	}

	for _, tc := range cases {
		t.Run(string(tc.mode), func(t *testing.T) {
			t.Parallel()

			got, err := pipeline.PresetForMode(tc.mode)
			if err != nil {
				t.Fatalf("PresetForMode(%q) error = %v, want nil", tc.mode, err)
			}
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Fatalf("PresetForMode(%q) mismatch (-want +got):\n%s", tc.mode, diff)
			}
		})
	}
}

func TestPresetForMode_RejectsUnsupportedModesStrictly(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		mode config.Mode
	}{
		{name: "empty", mode: ""},
		{name: "unknown", mode: "unknown"},
		{name: "whitespace padded", mode: " backfill-only "},
		{name: "uppercase", mode: "BACKFILL-ONLY"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got, err := pipeline.PresetForMode(tc.mode)
			if err == nil {
				t.Fatalf("PresetForMode(%q) error = nil, want error", tc.mode)
			}
			if diff := cmp.Diff(pipeline.Preset{}, got); diff != "" {
				t.Fatalf("PresetForMode(%q) returned non-zero Preset (-want +got):\n%s", tc.mode, diff)
			}
			if !strings.Contains(err.Error(), string(tc.mode)) {
				t.Fatalf("PresetForMode(%q) error = %q, want input mode quoted in error", tc.mode, err.Error())
			}
		})
	}
}

func TestAllPresets_CanonicalOrderAndUniqueStepNames(t *testing.T) {
	t.Parallel()

	wantOrder := []config.Mode{
		config.ModeCaptureResumeToken,
		config.ModeBackfillOnly,
		config.ModeRetryDLQ,
		config.ModeCDCOnly,
		config.ModeBackfillAndCDC,
	}

	presets := pipeline.AllPresets()
	if len(presets) != len(wantOrder) {
		t.Fatalf("len(AllPresets()) = %d, want %d", len(presets), len(wantOrder))
	}

	for i, wantMode := range wantOrder {
		gotPreset := presets[i]
		if gotPreset.Mode != wantMode {
			t.Fatalf("AllPresets()[%d].Mode = %q, want %q", i, gotPreset.Mode, wantMode)
		}
		wantPreset, err := pipeline.PresetForMode(wantMode)
		if err != nil {
			t.Fatalf("PresetForMode(%q) error = %v", wantMode, err)
		}
		if diff := cmp.Diff(wantPreset, gotPreset); diff != "" {
			t.Fatalf("AllPresets()[%d] mismatch vs PresetForMode(%q) (-want +got):\n%s", i, wantMode, diff)
		}

		seenNames := make(map[string]struct{}, len(gotPreset.Steps))
		for j, step := range gotPreset.Steps {
			if step.Name == "" {
				t.Fatalf("AllPresets()[%d].Steps[%d].Name is empty", i, j)
			}
			if _, dup := seenNames[step.Name]; dup {
				t.Fatalf("AllPresets()[%d] has duplicate step name %q", i, step.Name)
			}
			seenNames[step.Name] = struct{}{}
		}
	}
}

func TestPresetForMode_DeepCopyIsolation(t *testing.T) {
	t.Parallel()

	mutated, err := pipeline.PresetForMode(config.ModeBackfillAndCDC)
	if err != nil {
		t.Fatalf("PresetForMode(%q) error = %v", config.ModeBackfillAndCDC, err)
	}
	mutatedRetryPtr := mutated.Steps[3].Retry
	mutated.Steps[3].Retry.TargetPhase = "mutated-phase"
	mutated.Steps[3].Retry.ErrorCategory = "mutated-category"
	mutated.Steps[0].Name = "tampered-step"
	mutated.Steps = append(mutated.Steps[:1], pipeline.Step{Name: "injected"})

	fresh, err := pipeline.PresetForMode(config.ModeBackfillAndCDC)
	if err != nil {
		t.Fatalf("second PresetForMode(%q) error = %v", config.ModeBackfillAndCDC, err)
	}
	if fresh.Steps[0].Name != "preflight" {
		t.Fatalf("fresh.Steps[0].Name = %q, want %q", fresh.Steps[0].Name, "preflight")
	}
	if len(fresh.Steps) != 6 {
		t.Fatalf("len(fresh.Steps) = %d, want 6", len(fresh.Steps))
	}
	if fresh.Steps[3].Retry == mutatedRetryPtr {
		t.Fatal("fresh.Steps[3].Retry shares pointer with previously returned Preset")
	}
	wantRetry := &phase.RetryOptions{
		TargetPhase:   state.DLQPhaseBackfill,
		ErrorCategory: phase.DLQErrorCategoryTransient,
	}
	if diff := cmp.Diff(wantRetry, fresh.Steps[3].Retry); diff != "" {
		t.Fatalf("fresh.Steps[3].Retry mismatch (-want +got):\n%s", diff)
	}

	all := pipeline.AllPresets()
	if diff := cmp.Diff(fresh, all[4]); diff != "" {
		t.Fatalf("AllPresets()[4] affected by PresetForMode mutation (-want +got):\n%s", diff)
	}
}

func TestAllPresets_DeepCopyIsolation(t *testing.T) {
	t.Parallel()

	first := pipeline.AllPresets()
	mutatedRetryPtr := first[4].Steps[3].Retry
	first[4].Steps[3].Retry.TargetPhase = "mutated"
	first[4].Steps[0].Name = "tampered"
	first[0] = pipeline.Preset{Name: "overwritten"}

	second := pipeline.AllPresets()
	if second[0].Mode != config.ModeCaptureResumeToken {
		t.Fatalf("second[0].Mode = %q, want %q", second[0].Mode, config.ModeCaptureResumeToken)
	}
	if second[4].Steps[0].Name != "preflight" {
		t.Fatalf("second[4].Steps[0].Name = %q, want %q", second[4].Steps[0].Name, "preflight")
	}
	if second[4].Steps[3].Retry == mutatedRetryPtr {
		t.Fatal("second[4].Steps[3].Retry shares pointer with first AllPresets() call")
	}
	wantRetry := &phase.RetryOptions{
		TargetPhase:   state.DLQPhaseBackfill,
		ErrorCategory: phase.DLQErrorCategoryTransient,
	}
	if diff := cmp.Diff(wantRetry, second[4].Steps[3].Retry); diff != "" {
		t.Fatalf("second[4].Steps[3].Retry mismatch (-want +got):\n%s", diff)
	}

	fromMode, err := pipeline.PresetForMode(config.ModeBackfillAndCDC)
	if err != nil {
		t.Fatalf("PresetForMode(%q) error = %v", config.ModeBackfillAndCDC, err)
	}
	if diff := cmp.Diff(second[4], fromMode); diff != "" {
		t.Fatalf("PresetForMode affected by AllPresets mutation (-want +got):\n%s", diff)
	}
}

func TestPreset_RequiredPhaseIDs_AllModesAndFlags(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name                 string
		mode                 config.Mode
		autoRetryBackfillDLQ bool
		dryRun               bool
		want                 []phase.ID
	}{
		// capture-resume-token
		{
			name: "capture-resume-token/false/false",
			mode: config.ModeCaptureResumeToken, autoRetryBackfillDLQ: false, dryRun: false,
			want: []phase.ID{phase.IDPreflight, phase.IDCaptureToken},
		},
		{
			name: "capture-resume-token/true/false",
			mode: config.ModeCaptureResumeToken, autoRetryBackfillDLQ: true, dryRun: false,
			want: []phase.ID{phase.IDPreflight, phase.IDCaptureToken},
		},
		{
			name: "capture-resume-token/false/true",
			mode: config.ModeCaptureResumeToken, autoRetryBackfillDLQ: false, dryRun: true,
			want: []phase.ID{phase.IDPreflight, phase.IDCaptureToken},
		},
		{
			name: "capture-resume-token/true/true",
			mode: config.ModeCaptureResumeToken, autoRetryBackfillDLQ: true, dryRun: true,
			want: []phase.ID{phase.IDPreflight, phase.IDCaptureToken},
		},
		// backfill-only
		{
			name: "backfill-only/false/false",
			mode: config.ModeBackfillOnly, autoRetryBackfillDLQ: false, dryRun: false,
			want: []phase.ID{phase.IDPreflight, phase.IDBackfill},
		},
		{
			name: "backfill-only/true/false",
			mode: config.ModeBackfillOnly, autoRetryBackfillDLQ: true, dryRun: false,
			want: []phase.ID{phase.IDPreflight, phase.IDBackfill},
		},
		{
			name: "backfill-only/false/true",
			mode: config.ModeBackfillOnly, autoRetryBackfillDLQ: false, dryRun: true,
			want: []phase.ID{phase.IDPreflight, phase.IDBackfill},
		},
		{
			name: "backfill-only/true/true",
			mode: config.ModeBackfillOnly, autoRetryBackfillDLQ: true, dryRun: true,
			want: []phase.ID{phase.IDPreflight, phase.IDBackfill},
		},
		// retry-dlq (explicit retry mode always requires IDRetryDLQ, even on dryRun)
		{
			name: "retry-dlq/false/false",
			mode: config.ModeRetryDLQ, autoRetryBackfillDLQ: false, dryRun: false,
			want: []phase.ID{phase.IDPreflight, phase.IDRetryDLQ},
		},
		{
			name: "retry-dlq/true/false",
			mode: config.ModeRetryDLQ, autoRetryBackfillDLQ: true, dryRun: false,
			want: []phase.ID{phase.IDPreflight, phase.IDRetryDLQ},
		},
		{
			name: "retry-dlq/false/true",
			mode: config.ModeRetryDLQ, autoRetryBackfillDLQ: false, dryRun: true,
			want: []phase.ID{phase.IDPreflight, phase.IDRetryDLQ},
		},
		{
			name: "retry-dlq/true/true",
			mode: config.ModeRetryDLQ, autoRetryBackfillDLQ: true, dryRun: true,
			want: []phase.ID{phase.IDPreflight, phase.IDRetryDLQ},
		},
		// cdc-only (gate-only step omitted)
		{
			name: "cdc-only/false/false",
			mode: config.ModeCDCOnly, autoRetryBackfillDLQ: false, dryRun: false,
			want: []phase.ID{phase.IDPreflight, phase.IDStreamingCDC},
		},
		{
			name: "cdc-only/true/false",
			mode: config.ModeCDCOnly, autoRetryBackfillDLQ: true, dryRun: false,
			want: []phase.ID{phase.IDPreflight, phase.IDStreamingCDC},
		},
		{
			name: "cdc-only/false/true",
			mode: config.ModeCDCOnly, autoRetryBackfillDLQ: false, dryRun: true,
			want: []phase.ID{phase.IDPreflight, phase.IDStreamingCDC},
		},
		{
			name: "cdc-only/true/true",
			mode: config.ModeCDCOnly, autoRetryBackfillDLQ: true, dryRun: true,
			want: []phase.ID{phase.IDPreflight, phase.IDStreamingCDC},
		},
		// backfill-and-cdc (IDRetryDLQ included only when autoRetryBackfillDLQ && !dryRun)
		{
			name: "backfill-and-cdc/false/false",
			mode: config.ModeBackfillAndCDC, autoRetryBackfillDLQ: false, dryRun: false,
			want: []phase.ID{phase.IDPreflight, phase.IDCaptureToken, phase.IDBackfill, phase.IDStreamingCDC},
		},
		{
			name: "backfill-and-cdc/true/false",
			mode: config.ModeBackfillAndCDC, autoRetryBackfillDLQ: true, dryRun: false,
			want: []phase.ID{phase.IDPreflight, phase.IDCaptureToken, phase.IDBackfill, phase.IDRetryDLQ, phase.IDStreamingCDC},
		},
		{
			name: "backfill-and-cdc/false/true",
			mode: config.ModeBackfillAndCDC, autoRetryBackfillDLQ: false, dryRun: true,
			want: []phase.ID{phase.IDPreflight, phase.IDCaptureToken, phase.IDBackfill, phase.IDStreamingCDC},
		},
		{
			name: "backfill-and-cdc/true/true",
			mode: config.ModeBackfillAndCDC, autoRetryBackfillDLQ: true, dryRun: true,
			want: []phase.ID{phase.IDPreflight, phase.IDCaptureToken, phase.IDBackfill, phase.IDStreamingCDC},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			p, err := pipeline.PresetForMode(tc.mode)
			if err != nil {
				t.Fatalf("PresetForMode(%q) error = %v", tc.mode, err)
			}
			got := p.RequiredPhaseIDs(tc.autoRetryBackfillDLQ, tc.dryRun)
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Fatalf("RequiredPhaseIDs(%v, %v) mismatch (-want +got):\n%s", tc.autoRetryBackfillDLQ, tc.dryRun, diff)
			}
		})
	}
}

func TestPreset_RequiredPhaseIDs_DeduplicatesAndReturnsNonNilEmptySlice(t *testing.T) {
	t.Parallel()

	t.Run("deduplicates preserving first-seen order and skips gate-only steps", func(t *testing.T) {
		t.Parallel()

		custom := pipeline.Preset{
			Steps: []pipeline.Step{
				{Name: "gate", Gate: pipeline.BackfillGate{}},
				{Name: "first-backfill", PhaseID: phase.IDBackfill},
				{Name: "preflight", PhaseID: phase.IDPreflight},
				{Name: "dup-backfill", PhaseID: phase.IDBackfill},
				{Name: "streaming", PhaseID: phase.IDStreamingCDC},
				{Name: "dup-preflight", PhaseID: phase.IDPreflight},
			},
		}
		got := custom.RequiredPhaseIDs(false, false)
		want := []phase.ID{phase.IDBackfill, phase.IDPreflight, phase.IDStreamingCDC}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Fatalf("RequiredPhaseIDs() mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("empty preset returns non-nil empty slice", func(t *testing.T) {
		t.Parallel()

		got := (pipeline.Preset{}).RequiredPhaseIDs(true, false)
		if got == nil {
			t.Fatal("RequiredPhaseIDs() = nil, want non-nil empty slice")
		}
		if len(got) != 0 {
			t.Fatalf("len(RequiredPhaseIDs()) = %d, want 0", len(got))
		}
	})
}

func TestPhaseRegistry_ValidateForPreset_ValidCases(t *testing.T) {
	t.Parallel()

	backfillAndCDC, err := pipeline.PresetForMode(config.ModeBackfillAndCDC)
	if err != nil {
		t.Fatalf("PresetForMode(%q) error = %v", config.ModeBackfillAndCDC, err)
	}
	backfillOnly, err := pipeline.PresetForMode(config.ModeBackfillOnly)
	if err != nil {
		t.Fatalf("PresetForMode(%q) error = %v", config.ModeBackfillOnly, err)
	}

	cases := []struct {
		name                 string
		preset               pipeline.Preset
		registry             pipeline.PhaseRegistry
		autoRetryBackfillDLQ bool
		dryRun               bool
	}{
		{
			name:   "exact required phases without auto-retry",
			preset: backfillAndCDC,
			registry: pipeline.PhaseRegistry{
				phase.IDPreflight:    &stubPhase{name: "preflight"},
				phase.IDCaptureToken: &stubPhase{name: "capture-token"},
				phase.IDBackfill:     &stubPhase{name: "backfill"},
				phase.IDStreamingCDC: &stubPhase{name: "streaming-cdc"},
			},
			autoRetryBackfillDLQ: false,
			dryRun:               false,
		},
		{
			name:   "dry-run does not require retry-dlq even when autoRetry is true",
			preset: backfillAndCDC,
			registry: pipeline.PhaseRegistry{
				phase.IDPreflight:    &stubPhase{name: "preflight"},
				phase.IDCaptureToken: &stubPhase{name: "capture-token"},
				phase.IDBackfill:     &stubPhase{name: "backfill"},
				phase.IDStreamingCDC: &stubPhase{name: "streaming-cdc"},
			},
			autoRetryBackfillDLQ: true,
			dryRun:               true,
		},
		{
			name:   "extra registered phases permitted",
			preset: backfillOnly,
			registry: pipeline.PhaseRegistry{
				phase.IDPreflight:    &stubPhase{name: "preflight"},
				phase.IDBackfill:     &stubPhase{name: "backfill"},
				phase.IDRetryDLQ:     &stubPhase{name: "retry-dlq"},
				phase.IDStreamingCDC: &stubPhase{name: "streaming-cdc"},
			},
			autoRetryBackfillDLQ: true,
			dryRun:               false,
		},
		{
			name: "gate-only preset succeeds on nil registry",
			preset: pipeline.Preset{
				Mode: config.ModeCDCOnly,
				Steps: []pipeline.Step{
					{Name: "backfill-gate", Scope: pipeline.StepScopePair, Gate: pipeline.BackfillGate{}},
				},
			},
			registry: nil,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			if err := tc.registry.ValidateForPreset(tc.preset, tc.autoRetryBackfillDLQ, tc.dryRun); err != nil {
				t.Fatalf("ValidateForPreset() error = %v, want nil", err)
			}
		})
	}
}

func TestPhaseRegistry_ValidateForPreset_MissingOrNilPhases(t *testing.T) {
	t.Parallel()

	backfillAndCDC, err := pipeline.PresetForMode(config.ModeBackfillAndCDC)
	if err != nil {
		t.Fatalf("PresetForMode(%q) error = %v", config.ModeBackfillAndCDC, err)
	}
	cdcOnly, err := pipeline.PresetForMode(config.ModeCDCOnly)
	if err != nil {
		t.Fatalf("PresetForMode(%q) error = %v", config.ModeCDCOnly, err)
	}

	cases := []struct {
		name                 string
		preset               pipeline.Preset
		registry             pipeline.PhaseRegistry
		autoRetryBackfillDLQ bool
		dryRun               bool
		wantMissingSuffix    string
	}{
		{
			name:                 "nil registry reports all required phases in step order",
			preset:               cdcOnly,
			registry:             nil,
			autoRetryBackfillDLQ: false,
			dryRun:               false,
			wantMissingSuffix:    "preflight, streaming-cdc",
		},
		{
			name:   "auto-retry active requires retry-dlq",
			preset: backfillAndCDC,
			registry: pipeline.PhaseRegistry{
				phase.IDPreflight:    &stubPhase{name: "preflight"},
				phase.IDCaptureToken: &stubPhase{name: "capture-token"},
				phase.IDBackfill:     &stubPhase{name: "backfill"},
				phase.IDStreamingCDC: &stubPhase{name: "streaming-cdc"},
			},
			autoRetryBackfillDLQ: true,
			dryRun:               false,
			wantMissingSuffix:    "retry-dlq",
		},
		{
			name:   "nil phase entry treated as missing in deterministic step order",
			preset: backfillAndCDC,
			registry: pipeline.PhaseRegistry{
				phase.IDPreflight:    &stubPhase{name: "preflight"},
				phase.IDCaptureToken: nil,
				phase.IDBackfill:     &stubPhase{name: "backfill"},
				phase.IDStreamingCDC: nil,
			},
			autoRetryBackfillDLQ: true,
			dryRun:               false,
			wantMissingSuffix:    "capture-token, retry-dlq, streaming-cdc",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			err := tc.registry.ValidateForPreset(tc.preset, tc.autoRetryBackfillDLQ, tc.dryRun)
			if err == nil {
				t.Fatal("ValidateForPreset() = nil, want non-nil error")
			}
			msg := err.Error()
			if !strings.Contains(msg, string(tc.preset.Mode)) {
				t.Errorf("ValidateForPreset() error = %q, want mode %q", msg, tc.preset.Mode)
			}
			if !strings.HasSuffix(msg, tc.wantMissingSuffix) {
				t.Fatalf("ValidateForPreset() error = %q, want suffix %q", msg, tc.wantMissingSuffix)
			}
		})
	}
}
