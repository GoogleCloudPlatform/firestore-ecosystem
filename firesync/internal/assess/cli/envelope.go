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

package cli

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/compat"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/reportstore"
)

// JSONEnvelopeSchemaVersion is the v1 FireSync CLI machine-readable output contract version.
const JSONEnvelopeSchemaVersion = 1

// EnvelopeError describes a structured CLI error in --json mode.
type EnvelopeError struct {
	Code        string `json:"code"`
	Message     string `json:"message"`
	Remediation string `json:"remediation,omitempty"`
}

// JSONEnvelope is the flat versioned JSON output envelope emitted on stdout when --json is active.
type JSONEnvelope struct {
	SchemaVersion int            `json:"schema_version"`
	Command       string         `json:"command"`
	Status        string         `json:"status"` // "ok" or "error"
	Data          any            `json:"data"`
	Error         *EnvelopeError `json:"error"`
	NextActions   []string       `json:"next_actions"`
}

// reportedError marks an error whose structured JSON envelope has already been written to stdout,
// while preserving ExitCode() and errors.Unwrap() semantics.
type reportedError struct {
	err error
}

func (e *reportedError) Error() string {
	if e == nil || e.err == nil {
		return ""
	}
	return e.err.Error()
}

func (e *reportedError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.err
}

func (e *reportedError) ExitCode() int {
	return ExitCode(e.err)
}

// IsAlreadyReported reports whether err has already been formatted to stdout (for example, as a
// v1 JSON error envelope under --json) so main does not emit duplicate stderr noise.
func IsAlreadyReported(err error) bool {
	var re *reportedError
	return errors.As(err, &re)
}

func nextActionCommands(actions []compat.NextAction) []string {
	if len(actions) == 0 {
		return []string{}
	}
	cmds := make([]string, 0, len(actions))
	for _, act := range actions {
		if cmd := strings.TrimSpace(act.Command); cmd != "" {
			cmds = append(cmds, cmd)
		}
	}
	return cmds
}

func writeJSONEnvelopeOK(w io.Writer, command string, data any, nextActions []string) error {
	if nextActions == nil {
		nextActions = []string{}
	}
	env := JSONEnvelope{
		SchemaVersion: JSONEnvelopeSchemaVersion,
		Command:       command,
		Status:        "ok",
		Data:          data,
		Error:         nil,
		NextActions:   nextActions,
	}
	return writeJSONStdout(w, env)
}

func writeJSONEnvelopeError(w io.Writer, command string, err error, remediation string, nextActions []string) error {
	if err == nil {
		return nil
	}
	if IsAlreadyReported(err) {
		return err
	}
	code := "RUNTIME_ERROR"
	if ExitCode(err) == ExitCodeUsage {
		code = "USAGE_ERROR"
	} else if errors.Is(err, reportstore.ErrNotFound) {
		code = "REPORT_NOT_FOUND"
	}
	if nextActions == nil {
		nextActions = []string{}
	}
	scrubbedMsg := anonymize.New(false, "").SanitizeWarning(err.Error(), nil)
	env := JSONEnvelope{
		SchemaVersion: JSONEnvelopeSchemaVersion,
		Command:       command,
		Status:        "error",
		Data:          nil,
		Error: &EnvelopeError{
			Code:        code,
			Message:     scrubbedMsg,
			Remediation: remediation,
		},
		NextActions: nextActions,
	}
	if werr := writeJSONStdout(w, env); werr != nil {
		return err
	}
	return &reportedError{err: err}
}

func writeJSONStdout(w io.Writer, v any) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(w, string(data))
	return err
}
