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
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/phase"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/pipeline"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/telemetry"
	"github.com/google/go-cmp/cmp"
)

type stubRuntimePreset struct{}

func (stubRuntimePreset) Start(context.Context, *phase.ExecutionEnv) error { return nil }
func (stubRuntimePreset) Stop(context.Context) error                       { return nil }

var _ pipeline.Preset = stubRuntimePreset{}

func mustPresetSpecForMode(t *testing.T, mode config.Mode) pipeline.PresetSpec {
	t.Helper()

	p, err := pipeline.PresetSpecForMode(mode)
	if err != nil {
		t.Fatalf("PresetSpecForMode(%q) error = %v", mode, err)
	}
	return p
}

func TestDefaultShutdownTimeout_Contract(t *testing.T) {
	t.Parallel()

	if got, want := pipeline.DefaultShutdownTimeout, 15*time.Second; got != want {
		t.Fatalf("DefaultShutdownTimeout = %v, want %v", got, want)
	}
}

func TestPresetSpecForMode_MatchesCanonicalDefinitions(t *testing.T) {
	t.Parallel()

	cases := []struct {
		mode config.Mode
		want pipeline.PresetSpec
	}{
		{
			mode: config.ModeCaptureResumeToken,
			want: pipeline.PresetSpec{
				Mode:    config.ModeCaptureResumeToken,
				Name:    "capture-resume-token",
				Bounded: true,
				Steps: []pipeline.Step{
					{
						Name:           "preflight",
						Scope:          pipeline.StepScopeProcess,
						PhaseID:        phase.IDPreflight,
						TelemetryPhase: telemetry.PhasePreflight,
					},
					{
						Name:           "capture-token",
						Scope:          pipeline.StepScopeJob,
						PhaseID:        phase.IDCaptureToken,
						TelemetryPhase: telemetry.PhaseCaptureResumeToken,
					},
				},
			},
		},
		{
			mode: config.ModeBackfillOnly,
			want: pipeline.PresetSpec{
				Mode:    config.ModeBackfillOnly,
				Name:    "backfill-only",
				Bounded: true,
				Steps: []pipeline.Step{
					{
						Name:           "preflight",
						Scope:          pipeline.StepScopeProcess,
						PhaseID:        phase.IDPreflight,
						TelemetryPhase: telemetry.PhasePreflight,
					},
					{
						Name:           "backfill",
						Scope:          pipeline.StepScopeJob,
						PhaseID:        phase.IDBackfill,
						TelemetryPhase: telemetry.PhaseBackfill,
					},
				},
			},
		},
		{
			mode: config.ModeRetryDLQ,
			want: pipeline.PresetSpec{
				Mode:    config.ModeRetryDLQ,
				Name:    "retry-dlq",
				Bounded: true,
				Steps: []pipeline.Step{
					{
						Name:           "preflight",
						Scope:          pipeline.StepScopeProcess,
						PhaseID:        phase.IDPreflight,
						TelemetryPhase: telemetry.PhasePreflight,
					},
					{
						Name:           "retry-dlq",
						Scope:          pipeline.StepScopeJob,
						PhaseID:        phase.IDRetryDLQ,
						TelemetryPhase: telemetry.PhaseRetryDLQ,
					},
				},
			},
		},
		{
			mode: config.ModeCDCOnly,
			want: pipeline.PresetSpec{
				Mode:                  config.ModeCDCOnly,
				Name:                  "cdc-only",
				Bounded:               false,
				CancelSiblingsOnError: true,
				Steps: []pipeline.Step{
					{
						Name:           "preflight",
						Scope:          pipeline.StepScopeProcess,
						PhaseID:        phase.IDPreflight,
						TelemetryPhase: telemetry.PhasePreflight,
					},
					{
						Name:  "backfill-gate",
						Scope: pipeline.StepScopeJob,
						Gate:  pipeline.BackfillGate{},
					},
					{
						Name:           "streaming-cdc",
						Scope:          pipeline.StepScopeJob,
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

			got := mustPresetSpecForMode(t, tc.mode)
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Fatalf("PresetSpecForMode(%q) mismatch (-want +got):\n%s", tc.mode, diff)
			}
		})
	}
}

func TestPresetSpecForMode_RejectsUnsupportedModesStrictly(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		mode config.Mode
	}{
		{name: "empty", mode: ""},
		{name: "unknown", mode: "unknown"},
		{name: "whitespace padded", mode: " backfill-only "},
		{name: "uppercase", mode: "BACKFILL-ONLY"},
		{name: "removed legacy backfill-and-cdc", mode: config.ModeBackfillAndCDC},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			got, err := pipeline.PresetSpecForMode(tc.mode)
			if err == nil {
				t.Fatalf("PresetSpecForMode(%q) error = nil, want error", tc.mode)
			}
			if diff := cmp.Diff(pipeline.PresetSpec{}, got); diff != "" {
				t.Fatalf("PresetSpecForMode(%q) returned non-zero PresetSpec (-want +got):\n%s", tc.mode, diff)
			}
			if !strings.Contains(err.Error(), string(tc.mode)) {
				t.Fatalf("PresetSpecForMode(%q) error = %q, want input mode in error", tc.mode, err.Error())
			}
		})
	}
}

func TestAllPresetSpecs_CanonicalOrderAndUniqueStepNames(t *testing.T) {
	t.Parallel()

	wantOrder := []config.Mode{
		config.ModeCaptureResumeToken,
		config.ModeBackfillOnly,
		config.ModeRetryDLQ,
		config.ModeCDCOnly,
	}

	presets := pipeline.AllPresetSpecs()
	if len(presets) != len(wantOrder) {
		t.Fatalf("len(AllPresetSpecs()) = %d, want %d", len(presets), len(wantOrder))
	}

	for i, wantMode := range wantOrder {
		gotPreset := presets[i]
		if gotPreset.Mode != wantMode {
			t.Fatalf("AllPresetSpecs()[%d].Mode = %q, want %q", i, gotPreset.Mode, wantMode)
		}
		wantPreset := mustPresetSpecForMode(t, wantMode)
		if diff := cmp.Diff(wantPreset, gotPreset); diff != "" {
			t.Fatalf("AllPresetSpecs()[%d] mismatch vs PresetSpecForMode(%q) (-want +got):\n%s", i, wantMode, diff)
		}

		seenNames := make(map[string]struct{}, len(gotPreset.Steps))
		for j, step := range gotPreset.Steps {
			if step.Name == "" {
				t.Fatalf("AllPresetSpecs()[%d].Steps[%d].Name is empty", i, j)
			}
			if _, dup := seenNames[step.Name]; dup {
				t.Fatalf("AllPresetSpecs()[%d] has duplicate step name %q", i, step.Name)
			}
			seenNames[step.Name] = struct{}{}
		}
	}
}

func TestPresetSpec_DeepCopyIsolation(t *testing.T) {
	t.Parallel()

	mutated := mustPresetSpecForMode(t, config.ModeCDCOnly)
	mutated.Steps[0].Name = "tampered-step"
	mutated.Steps = append(mutated.Steps[:1], pipeline.Step{Name: "injected"})

	fresh := mustPresetSpecForMode(t, config.ModeCDCOnly)
	if fresh.Steps[0].Name != "preflight" || len(fresh.Steps) != 3 {
		t.Fatalf("PresetSpecForMode affected by caller mutation: got %+v", fresh.Steps)
	}

	first := pipeline.AllPresetSpecs()
	first[3].Steps[0].Name = "tampered"
	first[0] = pipeline.PresetSpec{Name: "overwritten"}

	second := pipeline.AllPresetSpecs()
	if second[0].Mode != config.ModeCaptureResumeToken || second[3].Steps[0].Name != "preflight" {
		t.Fatalf("AllPresetSpecs affected by caller mutation: got [0]=%q [3].Steps[0]=%q", second[0].Mode, second[3].Steps[0].Name)
	}
	if diff := cmp.Diff(fresh, second[3]); diff != "" {
		t.Fatalf("AllPresetSpecs()[3] mismatch vs PresetSpecForMode(cdc-only) (-want +got):\n%s", diff)
	}
}

func TestPresetSpec_RequiredPhaseIDs(t *testing.T) {
	t.Parallel()

	cases := []struct {
		mode config.Mode
		want []phase.ID
	}{
		{
			mode: config.ModeCaptureResumeToken,
			want: []phase.ID{phase.IDPreflight, phase.IDCaptureToken},
		},
		{
			mode: config.ModeBackfillOnly,
			want: []phase.ID{phase.IDPreflight, phase.IDBackfill},
		},
		{
			mode: config.ModeRetryDLQ,
			want: []phase.ID{phase.IDPreflight, phase.IDRetryDLQ},
		},
		{
			// Gate-only step omitted.
			mode: config.ModeCDCOnly,
			want: []phase.ID{phase.IDPreflight, phase.IDStreamingCDC},
		},
	}

	for _, tc := range cases {
		t.Run(string(tc.mode), func(t *testing.T) {
			t.Parallel()

			got := mustPresetSpecForMode(t, tc.mode).RequiredPhaseIDs()
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Fatalf("RequiredPhaseIDs() mismatch (-want +got):\n%s", diff)
			}
		})
	}

	t.Run("deduplicates preserving first-seen order and skips gate-only steps", func(t *testing.T) {
		t.Parallel()

		custom := pipeline.PresetSpec{
			Steps: []pipeline.Step{
				{Name: "gate", Gate: pipeline.BackfillGate{}},
				{Name: "first-backfill", PhaseID: phase.IDBackfill},
				{Name: "preflight", PhaseID: phase.IDPreflight},
				{Name: "dup-backfill", PhaseID: phase.IDBackfill},
				{Name: "streaming", PhaseID: phase.IDStreamingCDC},
				{Name: "dup-preflight", PhaseID: phase.IDPreflight},
			},
		}
		want := []phase.ID{phase.IDBackfill, phase.IDPreflight, phase.IDStreamingCDC}
		if diff := cmp.Diff(want, custom.RequiredPhaseIDs()); diff != "" {
			t.Fatalf("RequiredPhaseIDs() mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("empty preset returns non-nil empty slice", func(t *testing.T) {
		t.Parallel()

		got := (pipeline.PresetSpec{}).RequiredPhaseIDs()
		if got == nil || len(got) != 0 {
			t.Fatalf("RequiredPhaseIDs() = %#v, want non-nil empty slice", got)
		}
	})
}

func TestPhaseRegistry_ValidateForPreset(t *testing.T) {
	t.Parallel()

	backfillOnly := mustPresetSpecForMode(t, config.ModeBackfillOnly)
	cdcOnly := mustPresetSpecForMode(t, config.ModeCDCOnly)

	validCases := []struct {
		name     string
		preset   pipeline.PresetSpec
		registry pipeline.PhaseRegistry
	}{
		{
			name:     "exact required phases",
			preset:   cdcOnly,
			registry: stubRegistry(phase.IDPreflight, phase.IDStreamingCDC),
		},
		{
			name:     "extra registered phases permitted",
			preset:   backfillOnly,
			registry: stubRegistry(phase.IDPreflight, phase.IDBackfill, phase.IDRetryDLQ, phase.IDStreamingCDC),
		},
		{
			name: "gate-only preset succeeds on nil registry",
			preset: pipeline.PresetSpec{
				Mode: config.ModeCDCOnly,
				Steps: []pipeline.Step{
					{Name: "backfill-gate", Scope: pipeline.StepScopeJob, Gate: pipeline.BackfillGate{}},
				},
			},
			registry: nil,
		},
	}

	for _, tc := range validCases {
		t.Run("valid/"+tc.name, func(t *testing.T) {
			t.Parallel()

			if err := tc.registry.ValidateForPreset(tc.preset); err != nil {
				t.Fatalf("ValidateForPreset() error = %v, want nil", err)
			}
		})
	}

	invalidCases := []struct {
		name              string
		preset            pipeline.PresetSpec
		registry          pipeline.PhaseRegistry
		wantMissingSuffix string
	}{
		{
			name:              "nil registry reports all required phases in step order",
			preset:            cdcOnly,
			registry:          nil,
			wantMissingSuffix: "preflight, streaming-cdc",
		},
		{
			name:   "nil phase entry treated as missing in deterministic step order",
			preset: cdcOnly,
			registry: pipeline.PhaseRegistry{
				phase.IDPreflight:    nil,
				phase.IDStreamingCDC: nil,
			},
			wantMissingSuffix: "preflight, streaming-cdc",
		},
		{
			name:              "partial registry reports missing phase",
			preset:            backfillOnly,
			registry:          stubRegistry(phase.IDPreflight),
			wantMissingSuffix: "backfill",
		},
	}

	for _, tc := range invalidCases {
		t.Run("invalid/"+tc.name, func(t *testing.T) {
			t.Parallel()

			err := tc.registry.ValidateForPreset(tc.preset)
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
