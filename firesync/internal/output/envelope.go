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

// Package output provides dual-mode CLI rendering for FireSync: canonical
// 6-key JSON envelopes and compact NDJSON streams under --json, and human
// terminal UI rendering via internal/tui otherwise.
package output

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"
)

const (
	// OutputVersion is the canonical top-level output_version for v1.0 JSON envelopes.
	OutputVersion = 1

	// StatusOK indicates successful command execution.
	StatusOK = "ok"
	// StatusError indicates failed command execution.
	StatusError = "error"

	// Canonical machine-readable error codes shared across CLI layers.
	CodeInternalError  = "INTERNAL_ERROR"
	CodeInvalidUsage   = "INVALID_USAGE"
	CodeNotImplemented = "NOT_IMPLEMENTED"
)

// Envelope is the canonical 6-key top-level JSON contract for all non-streaming
// commands run under --json. All 6 fields are always serialized; NextActions is
// normalized to [] (never null).
type Envelope struct {
	OutputVersion int          `json:"output_version"`
	Command       string       `json:"command"`
	Status        string       `json:"status"`
	Data          any          `json:"data"`
	Error         *ErrorDetail `json:"error"`
	NextActions   []string     `json:"next_actions"`
}

// ErrorDetail carries structured failure metadata inside Envelope.Error.
type ErrorDetail struct {
	Code        string `json:"code"`
	Message     string `json:"message"`
	Remediation string `json:"remediation,omitempty"`
}

// CommandError attaches structured error metadata to an underlying error while
// preserving errors.Is / errors.As unwrapping (including exit-code interfaces).
type CommandError struct {
	Code        string
	Message     string
	Remediation string
	Data        any
	NextActions []string
	Err         error
}

// Error returns Message if non-empty, else Err.Error() if Err != nil, else Code
// if non-empty, else "command failed". Safe on a nil receiver (returns "").
func (e *CommandError) Error() string {
	if e == nil {
		return ""
	}
	if e.Message != "" {
		return e.Message
	}
	if e.Err != nil {
		return e.Err.Error()
	}
	if e.Code != "" {
		return e.Code
	}
	return "command failed"
}

// Unwrap returns e.Err (or nil on a nil receiver).
func (e *CommandError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

type emittedError struct {
	err error
}

func (e *emittedError) Error() string {
	if e == nil || e.err == nil {
		return ""
	}
	return e.err.Error()
}

func (e *emittedError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.err
}

// IsEmitted reports whether err (or any wrapped error in its chain) has already
// been emitted by Writer.EmitError.
func IsEmitted(err error) bool {
	var emitted *emittedError
	return errors.As(err, &emitted)
}

// normalizeActions trims entries, drops blank items, and returns a non-nil
// empty slice when no non-blank actions remain so JSON encodes [] instead of null.
func normalizeActions(actions []string) []string {
	out := make([]string, 0, len(actions))
	for _, a := range actions {
		if trimmed := strings.TrimSpace(a); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func encodeEnvelopeJSON(env Envelope) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(env); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func encodeErrorEnvelope(env Envelope, compact bool) ([]byte, error) {
	encode := encodeEnvelopeJSON
	if compact {
		encode = func(e Envelope) ([]byte, error) {
			return encodeCompactJSONLine(e)
		}
	}
	payload, err := encode(env)
	if err != nil {
		env.Data = nil
		payload, err = encode(env)
	}
	return payload, err
}

func encodeCompactJSONLine(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func writeAtomicJSON(w io.Writer, env Envelope) error {
	payload, err := encodeEnvelopeJSON(env)
	if err != nil {
		return err
	}
	if w == nil {
		return nil
	}
	_, err = w.Write(payload)
	return err
}
