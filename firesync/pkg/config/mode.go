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
	"fmt"
	"slices"
	"strings"
)

// Mode is a FireSync operation mode, as selected by the -mode command-line flag.
type Mode string

// The supported operation modes. Each value is the text accepted by the -mode flag.
const (
	// ModeBackfillOnly copies existing data (and indexes, if configured) once, then exits.
	ModeBackfillOnly Mode = "backfill-only"
	// ModeBackfillAndCDC copies existing data, then continuously replicates changes.
	// It is valid but not listed: the command-line tool leaves it out of the help text
	// and refuses to run it unless it is switched on (see cmd/firesync).
	ModeBackfillAndCDC Mode = "backfill-and-cdc"
	// ModeCDCOnly continuously replicates changes without copying existing data first.
	ModeCDCOnly Mode = "cdc-only"
	// ModeRetryDLQ reprocesses the failed writes recorded in the dead letter queue, then exits.
	ModeRetryDLQ Mode = "retry-dlq"
	// ModeCaptureResumeToken saves the current change stream resume token, then exits.
	ModeCaptureResumeToken Mode = "capture-resume-token"
	// ModeVerify verifies migrated data between source MongoDB and target Firestore.
	// It is valid but not listed: the command-line tool leaves it out of the help text
	// and refuses to run it unless it is switched on (see cmd/firesync).
	ModeVerify Mode = "verify"
)

// validModes lists every mode that ParseMode accepts.
var validModes = []Mode{ModeBackfillOnly, ModeBackfillAndCDC, ModeCDCOnly, ModeRetryDLQ, ModeCaptureResumeToken, ModeVerify}

// listedModes lists the modes named in the invalid-mode error, in the order they
// are shown. ModeBackfillAndCDC and ModeVerify are valid but deliberately left out.
var listedModes = []Mode{ModeBackfillOnly, ModeCDCOnly, ModeRetryDLQ, ModeCaptureResumeToken}

// IsValid reports whether m is one of the supported modes.
func (m Mode) IsValid() bool {
	return slices.Contains(validModes, m)
}

// ParseMode converts the text of a -mode flag into a Mode. If s is not a valid
// mode, it returns an error that names the listed modes.
func ParseMode(s string) (Mode, error) {
	if m := Mode(s); m.IsValid() {
		return m, nil
	}
	names := make([]string, len(listedModes))
	for i, m := range listedModes {
		names[i] = "'" + string(m) + "'"
	}
	return "", fmt.Errorf("invalid mode '%s': must be one of %s", s, strings.Join(names, ", "))
}
