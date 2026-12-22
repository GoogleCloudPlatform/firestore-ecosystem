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

package tui_test

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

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
	mode    os.FileMode
	statErr error
	nilInfo bool
}

func (w *fakeTTYWriter) Write(p []byte) (int, error) {
	return len(p), nil
}

func (w *fakeTTYWriter) Stat() (os.FileInfo, error) {
	if w.statErr != nil {
		return nil, w.statErr
	}
	if w.nilInfo {
		return nil, nil
	}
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

func assertColorMatchesPlain(t *testing.T, plain, color string) {
	t.Helper()
	if color == plain {
		t.Fatal("expected colored output to contain ANSI escapes")
	}
	if diff := cmp.Diff(plain, tui.StripANSI(color)); diff != "" {
		t.Errorf("StripANSI(color) mismatch (-plain +stripped):\n%s", diff)
	}
	assertNoTrailingSpaces(t, color)
}

func runWatchFrames(t *testing.T, opts tui.Options, frames ...*tui.Report) *frameRecorder {
	t.Helper()
	if len(frames) == 0 {
		t.Fatal("runWatchFrames requires at least one frame")
	}

	// Pre-fill len(frames) ticks (one more than the len(frames)-1 transitions) so:
	//   - Watch runs synchronously with zero goroutine/channel-race plumbing,
	//   - ignoring done=true triggers an extra poll error instead of deadlocking, and
	//   - len(ticks) == 1 on exit proves poll 0 ran immediately without reading a tick.
	ticks := make(chan time.Time, len(frames))
	for range frames {
		ticks <- time.Now()
	}

	rec := &frameRecorder{}
	idx := 0
	err := tui.Watch(context.Background(), rec, tui.WatchConfig{
		Options: opts,
		Ticks:   ticks,
	}, func(context.Context) (*tui.Report, bool, error) {
		if idx >= len(frames) {
			return nil, false, fmt.Errorf("Watch polled %d times, want %d", idx+1, len(frames))
		}
		r := frames[idx]
		done := idx == len(frames)-1
		idx++
		return r, done, nil
	})
	if err != nil {
		t.Fatalf("Watch(%+v) unexpected error: %v", opts, err)
	}
	if idx != len(frames) {
		t.Fatalf("Watch(%+v) polled %d frames, want %d", opts, idx, len(frames))
	}
	if got := len(ticks); got != 1 {
		t.Fatalf("Watch(%+v) left %d ticks unread, want 1", opts, got)
	}
	return rec
}

func sampleProgressDashboard() *tui.Report {
	return &tui.Report{
		Header: tui.Header{
			Title: "Batch Pipeline Status",
			Tag:   "run-202604",
		},
		Sections: []tui.Section{
			{
				Heading: "Overview",
				Blocks: []tui.Block{
					tui.KVList{
						tui.KV("Job ID", "batch-4821"),
						tui.KVInline("Status", tui.Badge{Text: "RUNNING", Tone: tui.ToneInfo}),
						tui.KV("Source", "primary-cluster"),
						tui.KV("Elapsed", tui.FormatDuration(12*time.Minute+34*time.Second)),
					},
				},
			},
			{
				Heading: "Throughput",
				Blocks: []tui.Block{
					tui.KVList{
						tui.KVInline("Progress", tui.Join(" ",
							tui.ProgressBar{Percent: 3.3},
							tui.Text(fmt.Sprintf("(%s / %s items)", tui.FormatInt(3300), tui.FormatInt(100000))),
						)),
						tui.KV("Rate", tui.FormatRate(1250.4, "items/s")),
						tui.KV("Active Workers", tui.FormatInt(16)),
					},
				},
			},
		},
	}
}

func sampleTableBadgesReport() *tui.Report {
	return &tui.Report{
		Header: tui.Header{
			Title: "Subsystem Health Report",
			Tag:   "node-a",
		},
		Sections: []tui.Section{
			{
				Heading: "Summary",
				Blocks: []tui.Block{
					tui.KVList{
						tui.KV("Region", "us-central1"),
						tui.KV("Checked At", "2026-04-01T12:00:00Z"),
					},
					tui.Line{
						Content: tui.Styled("Note: 1 subsystem reported a failure.", tui.ToneWarn),
					},
				},
			},
			{
				Heading: "Checks",
				Blocks: []tui.Block{
					tui.Table{
						Headers: []string{"Subsystem", "State", "Latency", "Details"},
						Rows: [][]tui.Inline{
							{
								tui.Text("API Gateway"),
								tui.Badge{Text: "PASS", Tone: tui.ToneSuccess},
								tui.Text("12ms"),
								tui.Text("healthy"),
							},
							{
								tui.Text("Cache Layer"),
								tui.Badge{Text: "WARN", Tone: tui.ToneWarn},
								tui.Text("145ms"),
								tui.Text("elevated miss rate"),
							},
							{
								tui.Text("Task Queue"),
								tui.Badge{Text: "FAIL", Tone: tui.ToneError},
								tui.Text("timeout"),
							},
							{
								tui.Text("Metrics Sink"),
								tui.Badge{Text: "PASS", Tone: tui.ToneSuccess},
								nil,
								tui.Text("nominal"),
							},
						},
					},
				},
			},
		},
	}
}

func sampleHeaderlessAlignedReport() *tui.Report {
	return &tui.Report{
		Sections: []tui.Section{
			{
				Heading: "Execution",
				Blocks: []tui.Block{
					tui.KVList{
						tui.KV("Mode", "streaming"),
						tui.KV("Batch Size", tui.FormatInt(500)),
					},
				},
			},
			{
				Heading: "Resilience",
				Blocks: []tui.Block{
					tui.KVList{
						tui.KV("Checkpoint Interval", tui.FormatDuration(30*time.Second)),
						tui.KV("Snapshot Compression", "zstd"),
					},
				},
			},
		},
	}
}

func sampleWatchFrames() []*tui.Report {
	frame0 := &tui.Report{
		Header: tui.Header{
			Title: "Batch Pipeline Status",
			Tag:   "run-202604",
		},
		Sections: []tui.Section{
			{
				Heading: "Overview",
				Blocks: []tui.Block{
					tui.KVList{
						tui.KVInline("Status", tui.Badge{Text: "STARTING", Tone: tui.ToneNeutral}),
					},
				},
			},
		},
	}

	frame1 := sampleProgressDashboard()

	frame2 := &tui.Report{
		Header: tui.Header{
			Title: "Batch Pipeline Status",
			Tag:   "run-202604",
		},
		Sections: []tui.Section{
			{
				Heading: "Overview",
				Blocks: []tui.Block{
					tui.KVList{
						tui.KV("Job ID", "batch-4821"),
						tui.KVInline("Status", tui.Badge{Text: "COMPLETED", Tone: tui.ToneSuccess}),
						tui.KVInline("Progress", tui.Join(" ",
							tui.ProgressBar{Percent: 100},
							tui.Text(fmt.Sprintf("(%s / %s items)", tui.FormatInt(100000), tui.FormatInt(100000))),
						)),
						tui.KV("Elapsed", tui.FormatDuration(45*time.Minute+8*time.Second)),
					},
				},
			},
		},
	}

	return []*tui.Report{frame0, frame1, frame2}
}
