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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/output"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/tui"
	"github.com/google/go-cmp/cmp"
)

var update = flag.Bool("update", false, "update golden files")

var goldenMu sync.Mutex

type fakeFileInfo struct {
	mode os.FileMode
}

func (fi fakeFileInfo) Name() string       { return "fake-tty" }
func (fi fakeFileInfo) Size() int64        { return 0 }
func (fi fakeFileInfo) Mode() os.FileMode  { return fi.mode }
func (fi fakeFileInfo) ModTime() time.Time { return time.Time{} }
func (fi fakeFileInfo) IsDir() bool        { return false }
func (fi fakeFileInfo) Sys() any           { return nil }

type fakeTTYWriter struct {
	buf  bytes.Buffer
	mode os.FileMode
}

func (w *fakeTTYWriter) Write(p []byte) (int, error) {
	return w.buf.Write(p)
}

func (w *fakeTTYWriter) Stat() (os.FileInfo, error) {
	return fakeFileInfo{mode: w.mode}, nil
}

type errWriter struct {
	err error
}

func (w errWriter) Write([]byte) (int, error) {
	return 0, w.err
}

type frameRecorder struct {
	mu      sync.Mutex
	writes  []string
	onWrite func(count int)
}

func (r *frameRecorder) Write(p []byte) (int, error) {
	r.mu.Lock()
	r.writes = append(r.writes, string(p))
	count := len(r.writes)
	cb := r.onWrite
	r.mu.Unlock()
	if cb != nil {
		cb(count)
	}
	return len(p), nil
}

func (r *frameRecorder) Frames() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.writes)
}

func (r *frameRecorder) String() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return strings.Join(r.writes, "")
}

func assertGolden(t *testing.T, filename, got string) {
	t.Helper()
	path := filepath.Join("testdata", filename)
	if *update {
		goldenMu.Lock()
		defer goldenMu.Unlock()
		if err := os.MkdirAll("testdata", 0o755); err != nil {
			t.Fatalf("create testdata dir: %v", err)
		}
		if err := os.WriteFile(path, []byte(got), 0o644); err != nil {
			t.Fatalf("write golden file %s: %v", path, err)
		}
		return
	}

	wantBytes, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read golden file %s: %v", path, err)
	}
	if diff := cmp.Diff(string(wantBytes), got); diff != "" {
		t.Errorf("golden mismatch for %s (-want +got):\n%s", filename, diff)
	}
}

func assertNoTrailingSpaces(t *testing.T, rendered string) {
	t.Helper()
	for i, line := range strings.Split(rendered, "\n") {
		if strings.HasSuffix(line, " ") || strings.HasSuffix(line, "\t") {
			t.Errorf("line %d has trailing whitespace: %q", i+1, line)
		}
	}
}

func assertNoANSI(t *testing.T, s string) {
	t.Helper()
	if strings.Contains(s, "\x1b[") || tui.StripANSI(s) != s {
		t.Errorf("output unexpectedly contains ANSI escape sequences: %q", s)
	}
}

func newBufWriter(cfg output.Config) (*output.Writer, *bytes.Buffer, *bytes.Buffer) {
	var out, errOut bytes.Buffer
	if cfg.Out == nil {
		cfg.Out = &out
	}
	if cfg.Err == nil {
		cfg.Err = &errOut
	}
	return output.NewWriter(cfg), &out, &errOut
}

func decodeRawEnvelope(t *testing.T, data []byte) map[string]any {
	t.Helper()
	var raw map[string]any
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatalf("json.Unmarshal() error: %v\npayload:\n%s", err, data)
	}
	requiredKeys := []string{"output_version", "command", "status", "data", "error", "next_actions"}
	for _, key := range requiredKeys {
		if _, ok := raw[key]; !ok {
			t.Errorf("missing required top-level key %q in:\n%s", key, data)
		}
	}
	if len(raw) != len(requiredKeys) {
		t.Errorf("envelope has %d top-level keys, want %d in:\n%s", len(raw), len(requiredKeys), data)
	}
	if raw["output_version"] != float64(output.OutputVersion) {
		t.Errorf("output_version = %v, want %d", raw["output_version"], output.OutputVersion)
	}
	return raw
}

func runWatchSteps(t *testing.T, w *output.Writer, steps int, fn func(step int) (output.WatchFrame, bool, error)) error {
	t.Helper()
	ticks := make(chan time.Time)
	polled := make(chan int)
	step := 0

	ctx := t.Context()
	errCh := make(chan error, 1)
	go func() {
		errCh <- w.Watch(ctx, output.WatchConfig{Ticks: ticks}, func(cbCtx context.Context) (output.WatchFrame, bool, error) {
			cur := step
			step++
			select {
			case polled <- cur:
			case <-cbCtx.Done():
				return output.WatchFrame{}, false, cbCtx.Err()
			}
			return fn(cur)
		})
	}()

	for i := 0; i < steps; i++ {
		select {
		case <-polled:
		case err := <-errCh:
			t.Fatalf("Watch exited early on step %d: %v", i, err)
		}
		if i < steps-1 {
			select {
			case ticks <- time.Now():
			case err := <-errCh:
				t.Fatalf("Watch exited early before tick %d: %v", i, err)
			}
		}
	}
	return <-errCh
}

func watchUntilFirstWriteThenCancel(t *testing.T, w *output.Writer, rec *frameRecorder, fn output.WatchFunc) error {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	written := make(chan struct{}, 1)
	rec.mu.Lock()
	prevOnWrite := rec.onWrite
	rec.onWrite = func(count int) {
		if prevOnWrite != nil {
			prevOnWrite(count)
		}
		select {
		case written <- struct{}{}:
		default:
		}
	}
	rec.mu.Unlock()
	defer func() {
		rec.mu.Lock()
		rec.onWrite = prevOnWrite
		rec.mu.Unlock()
	}()

	errCh := make(chan error, 1)
	go func() {
		errCh <- w.Watch(ctx, output.WatchConfig{Ticks: make(chan time.Time)}, fn)
	}()

	select {
	case <-written:
	case err := <-errCh:
		t.Fatalf("Watch exited early before writing frame: %v", err)
	}
	cancel()
	return <-errCh
}

type sampleJobPayload struct {
	ID        string `json:"id"`
	State     string `json:"state"`
	Query     string `json:"query"`
	Processed int64  `json:"processed"`
	Total     int64  `json:"total"`
}

func sampleOKResult() output.Result {
	payload := sampleJobPayload{
		ID:        "job-42",
		State:     "READY",
		Query:     "count > 0 && count < 100",
		Processed: 1250,
		Total:     5000,
	}
	return output.Result{
		Command: "job inspect",
		Data:    payload,
		NextActions: []string{
			"job run --id job-42",
			"job logs --id job-42",
		},
		RenderHuman: func() *tui.Report {
			return &tui.Report{
				Header: tui.Header{
					Title: "Job Inspection",
					Tag:   payload.ID,
				},
				Sections: []tui.Section{
					{
						Heading: "Summary",
						Blocks: []tui.Block{
							tui.KVList{
								tui.KV("Job ID", payload.ID),
								tui.KVInline("State", tui.Badge{Text: payload.State, Tone: tui.ToneSuccess}),
								tui.KV("Query", payload.Query),
								tui.KVInline("Progress", tui.Join(" ",
									tui.ProgressBar{Percent: 25},
									tui.Text(fmt.Sprintf("(%s / %s items)", tui.FormatInt(payload.Processed), tui.FormatInt(payload.Total))),
								)),
							},
						},
					},
				},
			}
		},
	}
}

type sampleLockData struct {
	Resource string `json:"resource"`
	Holder   string `json:"holder"`
}

func sampleCommandError() *output.CommandError {
	return &output.CommandError{
		Code:        "RESOURCE_BUSY",
		Message:     "target resource <node-1&2> is locked > 30s",
		Remediation: "wait for the active lease to expire or pass --force",
		Data: sampleLockData{
			Resource: "node-1&2",
			Holder:   "worker-7",
		},
		NextActions: []string{
			"job status --id job-42",
			"job unlock --resource node-1",
		},
		Err: errors.New("lock held by worker-7"),
	}
}

type sampleWatchPayload struct {
	Step      int    `json:"step"`
	State     string `json:"state"`
	Condition string `json:"condition"`
	Completed int64  `json:"completed"`
	Total     int64  `json:"total"`
}

func sampleWatchFrames() []output.WatchFrame {
	return []output.WatchFrame{
		{
			Data: sampleWatchPayload{
				Step:      1,
				State:     "STARTING",
				Condition: "queue > 0 && workers < 4",
				Completed: 0,
				Total:     100,
			},
		},
		{
			Data: sampleWatchPayload{
				Step:      2,
				State:     "RUNNING",
				Condition: "rate >= 10 && errors < 1",
				Completed: 50,
				Total:     100,
			},
		},
		{
			Data: sampleWatchPayload{
				Step:      3,
				State:     "COMPLETED",
				Condition: "completed == total & verified",
				Completed: 100,
				Total:     100,
			},
		},
	}
}
