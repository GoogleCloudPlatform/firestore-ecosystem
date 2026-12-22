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
	"strings"
	"testing"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/output"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/tui"
)

func TestGoldenEnvelopeOK(t *testing.T) {
	t.Parallel()

	w, out, errOut := newBufWriter(output.Config{JSON: true})

	res := sampleOKResult()
	res.RenderHuman = func() *tui.Report {
		t.Fatal("RenderHuman must not be invoked in JSON mode")
		return nil
	}

	if err := w.Render(res); err != nil {
		t.Fatalf("Render() unexpected error: %v", err)
	}
	if errOut.Len() != 0 {
		t.Errorf("stderr = %q, want empty", errOut.String())
	}

	got := out.String()
	assertNoANSI(t, got)
	for _, unescaped := range []string{"<", ">", "&"} {
		if !strings.Contains(got, unescaped) {
			t.Errorf("expected unescaped %q in JSON output:\n%s", unescaped, got)
		}
	}

	raw := decodeRawEnvelope(t, out.Bytes())
	if raw["error"] != nil {
		t.Errorf("error = %v, want null", raw["error"])
	}
	if actions, ok := raw["next_actions"].([]any); !ok || len(actions) == 0 {
		t.Errorf("next_actions = %#v, want non-empty slice", raw["next_actions"])
	}

	assertGolden(t, "envelope_ok.golden.json", got)
}

func TestGoldenEnvelopeError(t *testing.T) {
	t.Parallel()

	w, out, errOut := newBufWriter(output.Config{JSON: true})

	emitted := w.EmitError("job lock", sampleCommandError())
	if !output.IsEmitted(emitted) {
		t.Fatal("IsEmitted(emitted) = false, want true")
	}
	if errOut.Len() != 0 {
		t.Errorf("stderr = %q, want empty", errOut.String())
	}

	got := out.String()
	assertNoANSI(t, got)

	var env output.Envelope
	if err := json.Unmarshal(out.Bytes(), &env); err != nil {
		t.Fatalf("json.Unmarshal error: %v", err)
	}
	if env.OutputVersion != output.OutputVersion {
		t.Errorf("OutputVersion = %d, want %d", env.OutputVersion, output.OutputVersion)
	}
	if env.Status != output.StatusError {
		t.Errorf("Status = %q, want %q", env.Status, output.StatusError)
	}
	if env.Error == nil || env.Error.Code == "" || env.Error.Message == "" || env.Error.Remediation == "" {
		t.Errorf("env.Error = %+v, want populated code, message, remediation", env.Error)
	}

	assertGolden(t, "envelope_error.golden.json", got)
}

func TestGoldenEnvelopeErrorMinimal(t *testing.T) {
	t.Parallel()

	w, out, errOut := newBufWriter(output.Config{JSON: true})

	emitted := w.EmitError("job connect", errors.New("connection refused"))
	if !output.IsEmitted(emitted) {
		t.Fatal("IsEmitted(emitted) = false, want true")
	}
	if errOut.Len() != 0 {
		t.Errorf("stderr = %q, want empty", errOut.String())
	}

	got := out.String()
	assertNoANSI(t, got)

	raw := decodeRawEnvelope(t, out.Bytes())
	if raw["data"] != nil {
		t.Errorf("data = %v, want null", raw["data"])
	}
	errObj, ok := raw["error"].(map[string]any)
	if !ok {
		t.Fatalf("error = %T, want object", raw["error"])
	}
	if errObj["code"] != output.CodeInternalError {
		t.Errorf("error.code = %v, want %q", errObj["code"], output.CodeInternalError)
	}
	if _, hasRem := errObj["remediation"]; hasRem {
		t.Errorf("remediation should be omitted when empty: %+v", errObj)
	}
	if actions, ok := raw["next_actions"].([]any); !ok || len(actions) != 0 {
		t.Errorf("next_actions = %#v, want empty []", raw["next_actions"])
	}

	assertGolden(t, "envelope_error_minimal.golden.json", got)
}

func TestGoldenWatchNDJSON(t *testing.T) {
	t.Parallel()

	frames := sampleWatchFrames()
	rec := &frameRecorder{}
	w, _, errOut := newBufWriter(output.Config{
		JSON: true,
		Out:  rec,
	})

	err := runWatchSteps(t, w, len(frames), func(step int) (output.WatchFrame, bool, error) {
		f := frames[step]
		f.RenderHuman = func() *tui.Report {
			t.Error("RenderHuman must not be invoked in JSON Watch mode")
			return nil
		}
		return f, step == len(frames)-1, nil
	})
	if err != nil {
		t.Fatalf("Watch() unexpected error: %v", err)
	}
	if errOut.Len() != 0 {
		t.Errorf("stderr = %q, want empty", errOut.String())
	}

	got := rec.String()
	assertNoANSI(t, got)
	for _, unescaped := range []string{"<", ">", "&"} {
		if !strings.Contains(got, unescaped) {
			t.Errorf("expected unescaped %q in NDJSON output:\n%s", unescaped, got)
		}
	}

	lines := strings.Split(strings.TrimSuffix(got, "\n"), "\n")
	if len(lines) != len(frames) {
		t.Fatalf("NDJSON line count = %d, want %d", len(lines), len(frames))
	}
	for i, line := range lines {
		var decoded map[string]any
		if err := json.Unmarshal([]byte(line), &decoded); err != nil {
			t.Errorf("line %d invalid JSON %q: %v", i, line, err)
		}
	}

	assertGolden(t, "watch_ticks.golden.ndjson", got)
}

func TestGoldenReportHuman(t *testing.T) {
	t.Parallel()

	w, out, errOut := newBufWriter(output.Config{
		JSON: false,
		TUI:  &tui.Options{},
	})

	if err := w.Render(sampleOKResult()); err != nil {
		t.Fatalf("Render() unexpected error: %v", err)
	}
	if errOut.Len() != 0 {
		t.Errorf("stderr = %q, want empty", errOut.String())
	}

	got := out.String()
	assertNoANSI(t, got)
	assertNoTrailingSpaces(t, got)
	assertGolden(t, "report_human.golden.txt", got)
}
