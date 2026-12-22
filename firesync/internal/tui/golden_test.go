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
	"fmt"
	"strings"
	"testing"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/tui"
	"github.com/google/go-cmp/cmp"
)

func TestGoldenDashboardProgress(t *testing.T) {
	t.Parallel()

	report := sampleProgressDashboard()
	plain := report.String(tui.Options{})
	color := report.String(tui.Options{Color: true})

	assertNoTrailingSpaces(t, plain)
	assertGolden(t, "dashboard_progress.golden.txt", plain)
	assertColorMatchesPlain(t, plain, color)
}

func TestGoldenDashboardProgressASCII(t *testing.T) {
	t.Parallel()

	got := sampleProgressDashboard().String(tui.Options{ASCII: true})
	assertNoTrailingSpaces(t, got)
	assertGolden(t, "dashboard_progress_ascii.golden.txt", got)
}

func TestGoldenReportTableBadges(t *testing.T) {
	t.Parallel()

	report := sampleTableBadgesReport()
	plain := report.String(tui.Options{})
	color := report.String(tui.Options{Color: true})

	assertNoTrailingSpaces(t, plain)
	assertGolden(t, "report_table_badges.golden.txt", plain)
	assertColorMatchesPlain(t, plain, color)
}

func TestGoldenHeaderlessAlignedKV(t *testing.T) {
	t.Parallel()

	got := sampleHeaderlessAlignedReport().String(tui.Options{})
	assertNoTrailingSpaces(t, got)
	assertGolden(t, "headerless_aligned_kv.golden.txt", got)
}

func TestGoldenWatchMultiFrame(t *testing.T) {
	t.Parallel()

	frames := sampleWatchFrames()
	expectedPlain := make([]string, len(frames))
	for i, f := range frames {
		expectedPlain[i] = f.String(tui.Options{})
	}

	nonTTYRec := runWatchFrames(t, tui.Options{Interactive: false}, frames...)
	nonTTYOut := nonTTYRec.String()
	assertNoTrailingSpaces(t, nonTTYOut)
	if strings.Contains(nonTTYOut, "\x1b[") {
		t.Errorf("non-TTY Watch output unexpectedly contains ANSI escape: %q", nonTTYOut)
	}
	assertGolden(t, "watch_multi_frame.golden.txt", nonTTYOut)

	ttyRec := runWatchFrames(t, tui.Options{Interactive: true}, frames...)
	ttyWrites := ttyRec.Frames()
	if len(ttyWrites) != len(frames) {
		t.Fatalf("interactive Watch write count = %d, want %d", len(ttyWrites), len(frames))
	}
	if diff := cmp.Diff(expectedPlain[0], ttyWrites[0]); diff != "" {
		t.Errorf("interactive frame 0 mismatch (-want +got):\n%s", diff)
	}
	for i := 1; i < len(frames); i++ {
		prevLines := strings.Count(expectedPlain[i-1], "\n")
		wantWrite := fmt.Sprintf("\x1b[%dA\r\x1b[J%s", prevLines, expectedPlain[i])
		if diff := cmp.Diff(wantWrite, ttyWrites[i]); diff != "" {
			t.Errorf("interactive frame %d mismatch (-want +got):\n%s", i, diff)
		}
	}
}
