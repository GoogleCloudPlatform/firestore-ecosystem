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

package output

import (
	"bytes"
	"errors"
	"io"
	"strings"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/tui"
)

// Config configures a dual-mode output Writer.
type Config struct {
	JSON        bool                // Emit JSON envelopes / NDJSON instead of human TUI output.
	Out         io.Writer           // Primary output stream (stdout); nil defaults to io.Discard.
	Err         io.Writer           // Diagnostic / human error stream (stderr); nil defaults to io.Discard.
	TUI         *tui.Options        // Explicit TUI options (copied); nil auto-detects via tui.AutoOptions(Out, Getenv).
	Getenv      func(string) string // Optional env lookup for tui.AutoOptions when TUI == nil; nil uses os.Getenv.
	ErrorPrefix string              // Prefix for human error lines (e.g. "firesync"); empty defaults to "error".
}

// Result describes the dual-mode output of a single non-streaming command.
type Result struct {
	Command     string             // Command name without binary prefix (e.g. "sync start").
	Data        any                // Structured JSON payload; serialized as null when nil.
	NextActions []string           // Optional follow-up commands; normalized to [] in JSON.
	RenderHuman func() *tui.Report // Lazy human TUI builder; never invoked in JSON mode.
}

// Writer renders command results, errors, and live watch streams in either
// machine-readable JSON mode or human TUI mode.
type Writer struct {
	jsonMode    bool
	out         io.Writer
	errOut      io.Writer
	tuiOpts     tui.Options
	errorPrefix string
}

// NewWriter constructs a Writer from cfg, normalizing nil streams to io.Discard,
// copying *cfg.TUI when provided (or auto-detecting via tui.AutoOptions), and
// defaulting empty ErrorPrefix to "error".
func NewWriter(cfg Config) *Writer {
	out := cfg.Out
	if out == nil {
		out = io.Discard
	}
	errOut := cfg.Err
	if errOut == nil {
		errOut = io.Discard
	}

	var tuiOpts tui.Options
	if cfg.TUI != nil {
		tuiOpts = *cfg.TUI
	} else {
		tuiOpts = tui.AutoOptions(out, cfg.Getenv)
	}

	prefix := cfg.ErrorPrefix
	if prefix == "" {
		prefix = "error"
	}

	return &Writer{
		jsonMode:    cfg.JSON,
		out:         out,
		errOut:      errOut,
		tuiOpts:     tuiOpts,
		errorPrefix: prefix,
	}
}

func (w *Writer) effective() *Writer {
	if w != nil {
		return w
	}
	return NewWriter(Config{})
}

// IsJSON reports whether the writer emits JSON envelopes and NDJSON streams.
func (w *Writer) IsJSON() bool {
	return w.effective().jsonMode
}

// TUIOptions returns a copy of the writer's resolved human TUI options.
func (w *Writer) TUIOptions() tui.Options {
	return w.effective().tuiOpts
}

// Out returns the primary output writer.
func (w *Writer) Out() io.Writer {
	return w.effective().out
}

// Err returns the diagnostic/human error writer.
func (w *Writer) Err() io.Writer {
	return w.effective().errOut
}

// Render writes res as a 6-key JSON envelope in JSON mode (without invoking
// res.RenderHuman) or delegates to res.RenderHuman() in human mode.
func (w *Writer) Render(res Result) error {
	ew := w.effective()
	if ew.jsonMode {
		env := Envelope{
			OutputVersion: OutputVersion,
			Command:       res.Command,
			Status:        StatusOK,
			Data:          res.Data,
			Error:         nil,
			NextActions:   nonNilActions(res.NextActions),
		}
		return writeAtomicJSON(ew.out, env)
	}
	if res.RenderHuman == nil {
		return nil
	}
	return res.RenderHuman().Render(ew.out, ew.tuiOpts)
}

// EmitError emits err once as a 6-key error JSON envelope on Out (in JSON mode)
// or formatted diagnostic text on Err (in human mode), returning an error
// marked as emitted while preserving Unwrap and exit-code interfaces.
func (w *Writer) EmitError(command string, err error) error {
	if err == nil {
		return nil
	}
	if IsEmitted(err) {
		return err
	}

	ew := w.effective()
	code := CodeInternalError
	var remediation string
	var data any
	var nextActions []string

	var ce *CommandError
	if errors.As(err, &ce) && ce != nil {
		if ce.Code != "" {
			code = ce.Code
		}
		remediation = ce.Remediation
		data = ce.Data
		nextActions = ce.NextActions
	}

	if ew.jsonMode {
		env := Envelope{
			OutputVersion: OutputVersion,
			Command:       command,
			Status:        StatusError,
			Data:          data,
			Error: &ErrorDetail{
				Code:        code,
				Message:     err.Error(),
				Remediation: remediation,
			},
			NextActions: nonNilActions(nextActions),
		}
		payload, encErr := encodeEnvelopeJSON(env)
		if encErr != nil {
			env.Data = nil
			payload, encErr = encodeEnvelopeJSON(env)
		}
		if encErr == nil {
			_, _ = ew.out.Write(payload)
		}
		return &emittedError{err: err}
	}

	var buf bytes.Buffer
	buf.WriteString(ew.errorPrefix)
	buf.WriteString(": ")
	buf.WriteString(err.Error())
	buf.WriteByte('\n')

	if strings.TrimSpace(remediation) != "" {
		buf.WriteString("Remediation: ")
		buf.WriteString(remediation)
		buf.WriteByte('\n')
	}

	var filteredActions []string
	for _, a := range nextActions {
		if strings.TrimSpace(a) != "" {
			filteredActions = append(filteredActions, a)
		}
	}
	if len(filteredActions) > 0 {
		buf.WriteString("Next actions:\n")
		for _, a := range filteredActions {
			buf.WriteString("  ")
			buf.WriteString(a)
			buf.WriteByte('\n')
		}
	}

	_, _ = ew.errOut.Write(buf.Bytes())
	return &emittedError{err: err}
}
