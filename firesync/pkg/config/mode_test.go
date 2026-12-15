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

package config

import (
	"slices"
	"strings"
	"testing"
)

func TestParseMode(t *testing.T) {
	validCases := map[string]Mode{
		"backfill-only":        ModeBackfillOnly,
		"backfill-and-cdc":     ModeBackfillAndCDC,
		"cdc-only":             ModeCDCOnly,
		"retry-dlq":            ModeRetryDLQ,
		"capture-resume-token": ModeCaptureResumeToken,
		"verify":               ModeVerify,
	}
	// Fails when a mode is added to validModes without a case here.
	if len(validCases) != len(validModes) {
		t.Errorf("test covers %d modes, but %d are supported", len(validCases), len(validModes))
	}
	for s, want := range validCases {
		got, err := ParseMode(s)
		if err != nil || got != want {
			t.Errorf("ParseMode(%q) = %q, %v, want %q, nil", s, got, err, want)
		}
		if !want.IsValid() {
			t.Errorf("Mode(%q).IsValid() = false, want true", want)
		}
	}

	invalidCases := []string{
		"",
		"migrate",
		"live",
		"live-only",
		"invalid",
		"capture-token",
		"capture",
		"token",
		"backfill",
		"all",
		"Live",
	}
	for _, s := range invalidCases {
		got, err := ParseMode(s)
		if err == nil {
			t.Errorf("ParseMode(%q) = %q, nil, want an error", s, got)
			continue
		}
		if got != "" {
			t.Errorf("ParseMode(%q) = %q with an error, want the empty Mode", s, got)
		}
		// The error must name the rejected value and every listed mode, but not the hidden ones.
		for _, want := range []string{"invalid mode '" + s + "'", "'backfill-only'", "'cdc-only'", "'retry-dlq'", "'capture-resume-token'"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("ParseMode(%q) error = %q, want it to contain %q", s, err, want)
			}
		}
		for _, hidden := range []Mode{ModeBackfillAndCDC, ModeVerify} {
			if strings.Contains(err.Error(), string(hidden)) {
				t.Errorf("ParseMode(%q) error = %q, want it not to name %q", s, err, hidden)
			}
		}
		if Mode(s).IsValid() {
			t.Errorf("Mode(%q).IsValid() = true, want false", s)
		}
	}
}

// TestListedModes verifies that backfill-and-cdc and verify are the only valid modes
// left out of the modes named in error messages.
func TestListedModes(t *testing.T) {
	for _, m := range listedModes {
		if !m.IsValid() {
			t.Errorf("listed mode %q is not valid", m)
		}
	}
	var hidden []Mode
	for _, m := range validModes {
		if !slices.Contains(listedModes, m) {
			hidden = append(hidden, m)
		}
	}
	wantHidden := []Mode{ModeBackfillAndCDC, ModeVerify}
	if !slices.Equal(hidden, wantHidden) {
		t.Errorf("valid modes that are not listed = %v, want %v", hidden, wantHidden)
	}
}
