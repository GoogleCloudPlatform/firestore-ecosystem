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

package output_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"strings"
	"testing"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/output"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/tui"
	"github.com/google/go-cmp/cmp"
)

type customExitError struct {
	code int
	msg  string
}

func (e *customExitError) Error() string { return e.msg }
func (e *customExitError) ExitCode() int { return e.code }

func TestNewWriter_DefaultsOptionsCopyAndNilReceiver(t *testing.T) {
	t.Parallel()

	t.Run("zero_config_defaults", func(t *testing.T) {
		t.Parallel()
		w := output.NewWriter(output.Config{})
		if w.IsJSON() {
			t.Error("IsJSON() = true, want false")
		}
		if w.Out() != io.Discard {
			t.Errorf("Out() = %v, want io.Discard", w.Out())
		}
		if w.Err() != io.Discard {
			t.Errorf("Err() = %v, want io.Discard", w.Err())
		}
		wantOpts := tui.AutoOptions(io.Discard, nil)
		if diff := cmp.Diff(wantOpts, w.TUIOptions()); diff != "" {
			t.Errorf("TUIOptions() mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("explicit_tui_options_copied_without_caller_mutation", func(t *testing.T) {
		t.Parallel()
		opts := tui.Options{Color: true, Interactive: true, ASCII: true, Width: 90}
		w := output.NewWriter(output.Config{TUI: &opts})

		// Mutate caller's struct after NewWriter; Writer must retain its own copy.
		opts.Color = false
		opts.Interactive = false
		opts.ASCII = false
		opts.Width = 40

		want := tui.Options{Color: true, Interactive: true, ASCII: true, Width: 90}
		if diff := cmp.Diff(want, w.TUIOptions()); diff != "" {
			t.Errorf("TUIOptions() mutated with caller struct (-want +got):\n%s", diff)
		}
	})

	t.Run("auto_options_with_getenv_and_tty", func(t *testing.T) {
		t.Parallel()
		tty := &fakeTTYWriter{mode: os.ModeCharDevice}
		env := map[string]string{
			"COLUMNS":  "100",
			"NO_COLOR": "1",
			"TERM":     "xterm-256color",
		}
		w := output.NewWriter(output.Config{
			Out: tty,
			Getenv: func(k string) string {
				return env[k]
			},
		})
		want := tui.Options{
			Color:       false,
			Interactive: true,
			Width:       100,
		}
		if diff := cmp.Diff(want, w.TUIOptions()); diff != "" {
			t.Errorf("TUIOptions() mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("nil_writer_receiver_is_safe", func(t *testing.T) {
		t.Parallel()
		var w *output.Writer
		if w.IsJSON() {
			t.Error("(*Writer)(nil).IsJSON() = true, want false")
		}
		if w.Out() != io.Discard {
			t.Errorf("(*Writer)(nil).Out() = %v, want io.Discard", w.Out())
		}
		if w.Err() != io.Discard {
			t.Errorf("(*Writer)(nil).Err() = %v, want io.Discard", w.Err())
		}
		wantOpts := tui.AutoOptions(io.Discard, nil)
		if diff := cmp.Diff(wantOpts, w.TUIOptions()); diff != "" {
			t.Errorf("(*Writer)(nil).TUIOptions() mismatch (-want +got):\n%s", diff)
		}
		if err := w.Render(output.Result{Command: "noop"}); err != nil {
			t.Errorf("(*Writer)(nil).Render() = %v, want nil", err)
		}
		if err := w.EmitError("noop", nil); err != nil {
			t.Errorf("(*Writer)(nil).EmitError(nil) = %v, want nil", err)
		}
		base := errors.New("boom")
		emitted := w.EmitError("noop", base)
		if !output.IsEmitted(emitted) {
			t.Error("(*Writer)(nil).EmitError(err) not marked emitted")
		}
		if !errors.Is(emitted, base) {
			t.Errorf("(*Writer)(nil).EmitError(err) lost wrapped error: %v", emitted)
		}
	})
}

func TestCommandError_FallbacksAndUnwrap(t *testing.T) {
	t.Parallel()

	t.Run("nil_receiver", func(t *testing.T) {
		t.Parallel()
		var ce *output.CommandError
		if got := ce.Error(); got != "" {
			t.Errorf("(*CommandError)(nil).Error() = %q, want empty", got)
		}
		if got := ce.Unwrap(); got != nil {
			t.Errorf("(*CommandError)(nil).Unwrap() = %v, want nil", got)
		}
	})

	sentinel := errors.New("underlying cause")
	cases := []struct {
		name string
		ce   *output.CommandError
		want string
	}{
		{
			name: "message_takes_precedence",
			ce: &output.CommandError{
				Code:    "CUSTOM_CODE",
				Message: "explicit message",
				Err:     sentinel,
			},
			want: "explicit message",
		},
		{
			name: "falls_back_to_err_error",
			ce: &output.CommandError{
				Code: "CUSTOM_CODE",
				Err:  sentinel,
			},
			want: "underlying cause",
		},
		{
			name: "falls_back_to_code",
			ce: &output.CommandError{
				Code: "CUSTOM_CODE",
			},
			want: "CUSTOM_CODE",
		},
		{
			name: "falls_back_to_default_message",
			ce:   &output.CommandError{},
			want: "command failed",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := tc.ce.Error(); got != tc.want {
				t.Errorf("Error() = %q, want %q", got, tc.want)
			}
		})
	}

	ce := &output.CommandError{Code: "WRAP", Err: sentinel}
	if !errors.Is(ce, sentinel) {
		t.Errorf("errors.Is(ce, sentinel) = false, want true")
	}
}

func TestWriter_Render(t *testing.T) {
	t.Parallel()

	t.Run("json_mode_normalizes_nil_fields_and_skips_render_human", func(t *testing.T) {
		t.Parallel()
		w, out, errOut := newBufWriter(output.Config{JSON: true})

		err := w.Render(output.Result{
			Command: "task check",
			Data:    nil,
			RenderHuman: func() *tui.Report {
				t.Fatal("RenderHuman must not be invoked in JSON mode")
				return nil
			},
		})
		if err != nil {
			t.Fatalf("Render() unexpected error: %v", err)
		}
		if errOut.Len() != 0 {
			t.Errorf("stderr = %q, want empty", errOut.String())
		}

		raw := decodeRawEnvelope(t, out.Bytes())
		if raw["data"] != nil {
			t.Errorf("data = %v, want null", raw["data"])
		}
		if raw["error"] != nil {
			t.Errorf("error = %v, want null", raw["error"])
		}
		actions, ok := raw["next_actions"].([]any)
		if !ok || len(actions) != 0 {
			t.Errorf("next_actions = %#v, want empty []", raw["next_actions"])
		}
	})

	t.Run("json_mode_normalizes_blank_and_whitespace_next_actions", func(t *testing.T) {
		t.Parallel()
		w, out, _ := newBufWriter(output.Config{JSON: true})

		err := w.Render(output.Result{
			Command:     "task check",
			NextActions: []string{"", "   ", "  firesync sync status  ", "\t"},
		})
		if err != nil {
			t.Fatalf("Render() unexpected error: %v", err)
		}

		var env output.Envelope
		if err := json.Unmarshal(out.Bytes(), &env); err != nil {
			t.Fatalf("json.Unmarshal error: %v", err)
		}
		if diff := cmp.Diff([]string{"firesync sync status"}, env.NextActions); diff != "" {
			t.Errorf("NextActions mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("json_mode_disables_html_escaping", func(t *testing.T) {
		t.Parallel()
		w, out, _ := newBufWriter(output.Config{JSON: true})

		err := w.Render(output.Result{
			Command: "filter test",
			Data:    map[string]string{"expr": "a < b && c > d"},
		})
		if err != nil {
			t.Fatalf("Render() unexpected error: %v", err)
		}
		if !strings.Contains(out.String(), `"expr": "a < b && c > d"`) {
			t.Errorf("expected unescaped <, >, & in JSON output, got:\n%s", out.String())
		}
	})

	t.Run("json_mode_unmarshalable_data_writes_zero_bytes", func(t *testing.T) {
		t.Parallel()

		badPayloads := []struct {
			name string
			data any
		}{
			{name: "channel", data: make(chan int)},
			{name: "nan", data: math.NaN()},
		}
		for _, tc := range badPayloads {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				w, out, _ := newBufWriter(output.Config{JSON: true})
				err := w.Render(output.Result{Command: "bad", Data: tc.data})
				if err == nil {
					t.Fatal("Render() = nil, want marshal error")
				}
				if out.Len() != 0 {
					t.Errorf("expected 0 bytes written on marshal error, got %q", out.String())
				}
			})
		}
	})

	t.Run("json_mode_propagates_write_error", func(t *testing.T) {
		t.Parallel()
		wantErr := errors.New("broken pipe")
		w := output.NewWriter(output.Config{JSON: true, Out: errWriter{err: wantErr}})
		err := w.Render(output.Result{Command: "ok"})
		if !errors.Is(err, wantErr) {
			t.Errorf("Render() = %v, want %v", err, wantErr)
		}
	})

	t.Run("human_mode_nil_renderer_and_nil_or_empty_report_write_nothing", func(t *testing.T) {
		t.Parallel()
		cases := []struct {
			name        string
			renderHuman func() *tui.Report
		}{
			{name: "nil_func", renderHuman: nil},
			{name: "nil_report", renderHuman: func() *tui.Report { return nil }},
			{name: "empty_report", renderHuman: func() *tui.Report { return &tui.Report{} }},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				w, out, errOut := newBufWriter(output.Config{JSON: false, TUI: &tui.Options{}})
				if err := w.Render(output.Result{Command: "noop", RenderHuman: tc.renderHuman}); err != nil {
					t.Fatalf("Render() = %v, want nil", err)
				}
				if out.Len() != 0 || errOut.Len() != 0 {
					t.Errorf("expected zero writes, got stdout=%q stderr=%q", out.String(), errOut.String())
				}
			})
		}
	})

	t.Run("human_mode_uses_resolved_tui_options_and_propagates_write_error", func(t *testing.T) {
		t.Parallel()
		w, out, errOut := newBufWriter(output.Config{
			JSON: false,
			TUI:  &tui.Options{Width: 12},
		})
		err := w.Render(output.Result{
			Command: "header",
			RenderHuman: func() *tui.Report {
				return &tui.Report{Header: tui.Header{Title: "Demo"}}
			},
		})
		if err != nil {
			t.Fatalf("Render() = %v, want nil", err)
		}
		if errOut.Len() != 0 {
			t.Errorf("stderr = %q, want empty", errOut.String())
		}
		want := "Demo\n============\n"
		if diff := cmp.Diff(want, out.String()); diff != "" {
			t.Errorf("human Render() mismatch (-want +got):\n%s", diff)
		}

		wantErr := errors.New("write failed")
		wErr := output.NewWriter(output.Config{
			JSON: false,
			Out:  errWriter{err: wantErr},
			TUI:  &tui.Options{},
		})
		err = wErr.Render(output.Result{
			Command: "header",
			RenderHuman: func() *tui.Report {
				return &tui.Report{Header: tui.Header{Title: "Demo"}}
			},
		})
		if !errors.Is(err, wantErr) {
			t.Errorf("human Render() write error = %v, want %v", err, wantErr)
		}
	})
}

func TestWriter_EmitError_DeduplicationAndUnwrap(t *testing.T) {
	t.Parallel()

	t.Run("nil_error_writes_nothing_and_returns_nil", func(t *testing.T) {
		t.Parallel()
		w, out, errOut := newBufWriter(output.Config{JSON: true})
		if got := w.EmitError("cmd", nil); got != nil {
			t.Errorf("EmitError(nil) = %v, want nil", got)
		}
		if output.IsEmitted(nil) {
			t.Error("IsEmitted(nil) = true, want false")
		}
		if out.Len() != 0 || errOut.Len() != 0 {
			t.Errorf("expected zero writes, got stdout=%q stderr=%q", out.String(), errOut.String())
		}
	})

	t.Run("idempotent_on_already_emitted_and_wrapped_chain", func(t *testing.T) {
		t.Parallel()
		w, out, errOut := newBufWriter(output.Config{
			JSON:        false,
			ErrorPrefix: "firesync",
		})

		exitErr := &customExitError{code: 3, msg: "bad input"}
		cmdErr := &output.CommandError{
			Code: "INVALID_INPUT",
			Err:  exitErr,
		}
		if output.IsEmitted(cmdErr) {
			t.Fatal("IsEmitted(fresh) = true, want false")
		}

		first := w.EmitError("check", cmdErr)
		if !output.IsEmitted(first) {
			t.Fatal("IsEmitted(first) = false, want true")
		}
		firstStderr := errOut.String()
		if firstStderr != "firesync: bad input\n" {
			t.Fatalf("first EmitError stderr = %q, want %q", firstStderr, "firesync: bad input\n")
		}

		// Calling EmitError again on first (or a wrapper around first) must not re-write.
		second := w.EmitError("check", first)
		if second != first {
			t.Errorf("second EmitError returned %v, want original %v", second, first)
		}
		wrapped := fmt.Errorf("outer: %w", first)
		if !output.IsEmitted(wrapped) {
			t.Error("IsEmitted(wrapped) = false, want true")
		}
		third := w.EmitError("check", wrapped)
		if third != wrapped {
			t.Errorf("third EmitError returned %v, want %v", third, wrapped)
		}
		if errOut.String() != firstStderr {
			t.Errorf("stderr changed on duplicate EmitError: got %q, want %q", errOut.String(), firstStderr)
		}
		if out.Len() != 0 {
			t.Errorf("stdout = %q, want empty", out.String())
		}

		// Verify Unwrap preserves errors.Is, errors.As, and ExitCode() interface.
		if !errors.Is(first, exitErr) {
			t.Error("errors.Is(emitted, exitErr) = false, want true")
		}
		var gotCE *output.CommandError
		if !errors.As(first, &gotCE) || gotCE != cmdErr {
			t.Errorf("errors.As(*CommandError) = %v, want %v", gotCE, cmdErr)
		}
		var ec interface{ ExitCode() int }
		if !errors.As(first, &ec) || ec.ExitCode() != 3 {
			t.Errorf("ExitCode() via errors.As = %v, want 3", ec)
		}
	})
}

func TestWriter_EmitError_JSONMode(t *testing.T) {
	t.Parallel()

	t.Run("command_error_empty_code_falls_back_to_internal_error", func(t *testing.T) {
		t.Parallel()
		w, out, errOut := newBufWriter(output.Config{JSON: true})

		ce := &output.CommandError{
			Message: "failed without explicit code",
		}
		emitted := w.EmitError("job run", ce)
		if !output.IsEmitted(emitted) {
			t.Error("IsEmitted = false, want true")
		}
		if errOut.Len() != 0 {
			t.Errorf("stderr = %q, want empty", errOut.String())
		}

		var env output.Envelope
		if err := json.Unmarshal(out.Bytes(), &env); err != nil {
			t.Fatalf("json.Unmarshal error: %v", err)
		}
		if env.Error == nil || env.Error.Code != output.CodeInternalError {
			t.Errorf("env.Error = %+v, want code %q", env.Error, output.CodeInternalError)
		}
		if env.Error.Message != "failed without explicit code" {
			t.Errorf("env.Error.Message = %q", env.Error.Message)
		}
	})

	t.Run("unmarshalable_data_falls_back_to_null_data_valid_json", func(t *testing.T) {
		t.Parallel()
		w, out, errOut := newBufWriter(output.Config{JSON: true})

		ce := &output.CommandError{
			Code:        "BAD_PAYLOAD",
			Message:     "serialization failed",
			Remediation: "check payload fields",
			Data:        make(chan int),
			NextActions: []string{"retry"},
		}
		emitted := w.EmitError("job export", ce)
		if !output.IsEmitted(emitted) {
			t.Error("IsEmitted = false, want true")
		}
		if errOut.Len() != 0 {
			t.Errorf("stderr = %q, want empty", errOut.String())
		}

		raw := decodeRawEnvelope(t, out.Bytes())
		if raw["data"] != nil {
			t.Errorf("fallback data = %v, want null", raw["data"])
		}

		var env output.Envelope
		if err := json.Unmarshal(out.Bytes(), &env); err != nil {
			t.Fatalf("json.Unmarshal(Envelope) error: %v", err)
		}
		wantEnv := output.Envelope{
			OutputVersion: output.OutputVersion,
			Command:       "job export",
			Status:        output.StatusError,
			Data:          nil,
			Error: &output.ErrorDetail{
				Code:        "BAD_PAYLOAD",
				Message:     "serialization failed",
				Remediation: "check payload fields",
			},
			NextActions: []string{"retry"},
		}
		if diff := cmp.Diff(wantEnv, env); diff != "" {
			t.Errorf("fallback envelope mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("whitespace_remediation_and_blank_next_actions_normalized_in_json", func(t *testing.T) {
		t.Parallel()
		w, out, errOut := newBufWriter(output.Config{JSON: true})

		w.EmitError("job run", &output.CommandError{
			Code:        "FAILED",
			Message:     "step failed",
			Remediation: "   \t  ",
			NextActions: []string{"", "   ", "\t"},
		})
		if errOut.Len() != 0 {
			t.Errorf("stderr = %q, want empty", errOut.String())
		}

		raw := decodeRawEnvelope(t, out.Bytes())
		errObj, ok := raw["error"].(map[string]any)
		if !ok {
			t.Fatalf("error field = %#v, want object", raw["error"])
		}
		if _, exists := errObj["remediation"]; exists {
			t.Errorf("whitespace-only remediation should be omitted from JSON, got %#v", errObj)
		}
		actions, ok := raw["next_actions"].([]any)
		if !ok || len(actions) != 0 {
			t.Errorf("next_actions = %#v, want empty []", raw["next_actions"])
		}
	})

	t.Run("out_write_error_still_marks_emitted_and_preserves_unwrap", func(t *testing.T) {
		t.Parallel()
		w := output.NewWriter(output.Config{
			JSON: true,
			Out:  errWriter{err: errors.New("broken pipe")},
		})
		base := &customExitError{code: 2, msg: "bad flag"}
		emitted := w.EmitError("root", base)
		if !output.IsEmitted(emitted) {
			t.Error("IsEmitted = false, want true even on Out write error")
		}
		if !errors.Is(emitted, base) {
			t.Error("errors.Is(emitted, base) = false, want true")
		}
	})
}

func TestWriter_EmitError_HumanMode(t *testing.T) {
	t.Parallel()

	t.Run("default_prefix_and_single_line_plain_error", func(t *testing.T) {
		t.Parallel()
		w, out, errOut := newBufWriter(output.Config{JSON: false})

		w.EmitError("cmd", errors.New("connection refused"))
		if out.Len() != 0 {
			t.Errorf("stdout = %q, want empty", out.String())
		}
		if diff := cmp.Diff("error: connection refused\n", errOut.String()); diff != "" {
			t.Errorf("stderr mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("custom_prefix_with_remediation_and_next_actions", func(t *testing.T) {
		t.Parallel()
		w, out, errOut := newBufWriter(output.Config{
			JSON:        false,
			ErrorPrefix: "firesync",
		})

		w.EmitError("job lock", sampleCommandError())
		if out.Len() != 0 {
			t.Errorf("stdout = %q, want empty", out.String())
		}
		want := strings.Join([]string{
			"firesync: target resource <node-1&2> is locked > 30s",
			"Remediation: wait for the active lease to expire or pass --force",
			"Next actions:",
			"  job status --id job-42",
			"  job unlock --resource node-1",
			"",
		}, "\n")
		if diff := cmp.Diff(want, errOut.String()); diff != "" {
			t.Errorf("stderr mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("blank_only_next_actions_and_whitespace_remediation_omitted", func(t *testing.T) {
		t.Parallel()
		w, _, errOut := newBufWriter(output.Config{
			JSON:        false,
			ErrorPrefix: "firesync",
		})

		w.EmitError("job run", &output.CommandError{
			Code:        "FAILED",
			Message:     "step failed",
			Remediation: "   \t  ",
			NextActions: []string{"", "   ", "\t"},
		})
		if diff := cmp.Diff("firesync: step failed\n", errOut.String()); diff != "" {
			t.Errorf("stderr mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("mixed_blank_and_nonblank_next_actions_filters_blank_entries", func(t *testing.T) {
		t.Parallel()
		w, _, errOut := newBufWriter(output.Config{
			JSON:        false,
			ErrorPrefix: "firesync",
		})

		w.EmitError("job run", &output.CommandError{
			Code:        "FAILED",
			Message:     "step failed",
			NextActions: []string{"", "   ", "job retry --id job-42", "\t"},
		})
		want := "firesync: step failed\nNext actions:\n  job retry --id job-42\n"
		if diff := cmp.Diff(want, errOut.String()); diff != "" {
			t.Errorf("stderr mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("err_write_error_still_marks_emitted", func(t *testing.T) {
		t.Parallel()
		w := output.NewWriter(output.Config{
			JSON: false,
			Err:  errWriter{err: errors.New("stderr closed")},
		})
		base := errors.New("boom")
		emitted := w.EmitError("root", base)
		if !output.IsEmitted(emitted) {
			t.Error("IsEmitted = false, want true even on Err write error")
		}
		if !errors.Is(emitted, base) {
			t.Error("errors.Is(emitted, base) = false, want true")
		}
	})
}
