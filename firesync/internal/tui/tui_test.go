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
	"bytes"
	"errors"
	"io"
	"math"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/tui"
	"github.com/google/go-cmp/cmp"
)

func TestAutoOptions_TTYAndEnvDetection(t *testing.T) {
	t.Parallel()

	envMap := func(m map[string]string) func(string) string {
		return func(k string) string { return m[k] }
	}

	var typedNilFile *os.File

	cases := []struct {
		name   string
		writer io.Writer
		env    map[string]string
		want   tui.Options
	}{
		{
			name:   "nil_writer_fails_closed",
			writer: nil,
			want:   tui.Options{Width: tui.DefaultWidth},
		},
		{
			name:   "typed_nil_os_file_fails_closed",
			writer: typedNilFile,
			want:   tui.Options{Width: tui.DefaultWidth},
		},
		{
			name:   "bytes_buffer_non_statter",
			writer: &bytes.Buffer{},
			want:   tui.Options{Width: tui.DefaultWidth},
		},
		{
			name:   "stat_error_fails_closed",
			writer: &fakeTTYWriter{statErr: errors.New("stat failed")},
			want:   tui.Options{Width: tui.DefaultWidth},
		},
		{
			name:   "nil_file_info_fails_closed",
			writer: &fakeTTYWriter{nilInfo: true},
			want:   tui.Options{Width: tui.DefaultWidth},
		},
		{
			name:   "non_char_device_mode_fails_closed",
			writer: &fakeTTYWriter{mode: 0o644},
			want:   tui.Options{Width: tui.DefaultWidth},
		},
		{
			name:   "tty_default_env_enables_interactive_and_color",
			writer: &fakeTTYWriter{mode: os.ModeCharDevice},
			want:   tui.Options{Color: true, Interactive: true, Width: tui.DefaultWidth},
		},
		{
			name:   "tty_no_color_zero_disables_color_only",
			writer: &fakeTTYWriter{mode: os.ModeCharDevice},
			env:    map[string]string{"NO_COLOR": "0"},
			want:   tui.Options{Color: false, Interactive: true, Width: tui.DefaultWidth},
		},
		{
			name:   "tty_no_color_one_disables_color_only",
			writer: &fakeTTYWriter{mode: os.ModeCharDevice},
			env:    map[string]string{"NO_COLOR": "1"},
			want:   tui.Options{Color: false, Interactive: true, Width: tui.DefaultWidth},
		},
		{
			name:   "tty_term_dumb_lowercase_disables_both",
			writer: &fakeTTYWriter{mode: os.ModeCharDevice},
			env:    map[string]string{"TERM": "dumb"},
			want:   tui.Options{Color: false, Interactive: false, Width: tui.DefaultWidth},
		},
		{
			name:   "tty_term_dumb_uppercase_trimmed_disables_both",
			writer: &fakeTTYWriter{mode: os.ModeCharDevice},
			env:    map[string]string{"TERM": " DUMB "},
			want:   tui.Options{Color: false, Interactive: false, Width: tui.DefaultWidth},
		},
		{
			name:   "columns_valid_100",
			writer: &fakeTTYWriter{mode: os.ModeCharDevice},
			env:    map[string]string{"COLUMNS": "100"},
			want:   tui.Options{Color: true, Interactive: true, Width: 100},
		},
		{
			name:   "columns_min_1",
			writer: &bytes.Buffer{},
			env:    map[string]string{"COLUMNS": "1"},
			want:   tui.Options{Width: 1},
		},
		{
			name:   "columns_max_1000",
			writer: &bytes.Buffer{},
			env:    map[string]string{"COLUMNS": "1000"},
			want:   tui.Options{Width: 1000},
		},
		{
			name:   "columns_zero_falls_back",
			writer: &bytes.Buffer{},
			env:    map[string]string{"COLUMNS": "0"},
			want:   tui.Options{Width: tui.DefaultWidth},
		},
		{
			name:   "columns_negative_falls_back",
			writer: &bytes.Buffer{},
			env:    map[string]string{"COLUMNS": "-5"},
			want:   tui.Options{Width: tui.DefaultWidth},
		},
		{
			name:   "columns_over_max_falls_back",
			writer: &bytes.Buffer{},
			env:    map[string]string{"COLUMNS": "1001"},
			want:   tui.Options{Width: tui.DefaultWidth},
		},
		{
			name:   "columns_non_numeric_falls_back",
			writer: &bytes.Buffer{},
			env:    map[string]string{"COLUMNS": "abc"},
			want:   tui.Options{Width: tui.DefaultWidth},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := tui.AutoOptions(tc.writer, envMap(tc.env))
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("AutoOptions() mismatch (-want +got):\n%s", diff)
			}
		})
	}

	t.Run("regular_file_not_char_device", func(t *testing.T) {
		t.Parallel()
		regularFile, err := os.CreateTemp(t.TempDir(), "not-a-tty")
		if err != nil {
			t.Fatalf("create temp file: %v", err)
		}
		t.Cleanup(func() { _ = regularFile.Close() })
		if _, err := regularFile.Stat(); err != nil {
			t.Fatalf("regularFile.Stat() = %v, want open regular file", err)
		}

		want := tui.Options{Width: tui.DefaultWidth}
		got := tui.AutoOptions(regularFile, envMap(nil))
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("AutoOptions(regularFile) mismatch (-want +got):\n%s", diff)
		}
	})
}

func TestAutoOptions_NilGetenvFallsBackToOSGetenv(t *testing.T) {
	t.Setenv("COLUMNS", "88")
	t.Setenv("NO_COLOR", "1")
	t.Setenv("TERM", "xterm-256color")

	want := tui.Options{Color: false, Interactive: true, Width: 88}
	got := tui.AutoOptions(&fakeTTYWriter{mode: os.ModeCharDevice}, nil)
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("AutoOptions(&fakeTTYWriter, nil) mismatch (-want +got):\n%s", diff)
	}
}

func TestStripANSIAndVisibleWidth(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		input     string
		wantStrip string
		wantWidth int
	}{
		{
			name:      "plain_ascii",
			input:     "hello",
			wantStrip: "hello",
			wantWidth: 5,
		},
		{
			name:      "multi_param_sgr",
			input:     "\x1b[1;36m[INFO]\x1b[0m",
			wantStrip: "[INFO]",
			wantWidth: 6,
		},
		{
			name:      "cursor_and_erase_csi_with_cr",
			input:     "\x1b[3A\r\x1b[Jhello",
			wantStrip: "\rhello",
			wantWidth: 5,
		},
		{
			name:      "unterminated_csi_prefix",
			input:     "abc\x1b[1;3",
			wantStrip: "abc",
			wantWidth: 3,
		},
		{
			name:      "bare_csi_introducer",
			input:     "\x1b[",
			wantStrip: "",
			wantWidth: 0,
		},
		{
			name:      "combining_mark_and_format_char",
			input:     "e\u0301\u200b",
			wantStrip: "e\u0301\u200b",
			wantWidth: 1,
		},
		{
			name:      "ambiguous_ui_glyphs",
			input:     "█░·",
			wantStrip: "█░·",
			wantWidth: 3,
		},
		{
			name:      "wide_cjk_fullwidth_emoji",
			input:     "中Ａ🚀한あア",
			wantStrip: "中Ａ🚀한あア",
			wantWidth: 12,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := tui.StripANSI(tc.input); got != tc.wantStrip {
				t.Errorf("StripANSI(%q) = %q, want %q", tc.input, got, tc.wantStrip)
			}
			if got := tui.VisibleWidth(tc.input); got != tc.wantWidth {
				t.Errorf("VisibleWidth(%q) = %d, want %d", tc.input, got, tc.wantWidth)
			}
		})
	}
}

func TestBadge_TonesAndEmptyText(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		badge     tui.Badge
		wantPlain string
		wantColor string
	}{
		{
			name:      "empty_text",
			badge:     tui.Badge{Text: "", Tone: tui.ToneInfo},
			wantPlain: "",
			wantColor: "",
		},
		{
			name:      "whitespace_only_text",
			badge:     tui.Badge{Text: "  \t ", Tone: tui.ToneError},
			wantPlain: "",
			wantColor: "",
		},
		{
			name:      "tone_neutral",
			badge:     tui.Badge{Text: "IDLE", Tone: tui.ToneNeutral},
			wantPlain: "[IDLE]",
			wantColor: "\x1b[2m[IDLE]\x1b[0m",
		},
		{
			name:      "tone_info",
			badge:     tui.Badge{Text: "RUNNING", Tone: tui.ToneInfo},
			wantPlain: "[RUNNING]",
			wantColor: "\x1b[1;36m[RUNNING]\x1b[0m",
		},
		{
			name:      "tone_success",
			badge:     tui.Badge{Text: "PASS", Tone: tui.ToneSuccess},
			wantPlain: "[PASS]",
			wantColor: "\x1b[1;32m[PASS]\x1b[0m",
		},
		{
			name:      "tone_warn",
			badge:     tui.Badge{Text: "WARN", Tone: tui.ToneWarn},
			wantPlain: "[WARN]",
			wantColor: "\x1b[1;33m[WARN]\x1b[0m",
		},
		{
			name:      "tone_error",
			badge:     tui.Badge{Text: "FAIL", Tone: tui.ToneError},
			wantPlain: "[FAIL]",
			wantColor: "\x1b[1;31m[FAIL]\x1b[0m",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			plain := tc.badge.RenderInline(tui.Options{})
			if plain != tc.wantPlain {
				t.Errorf("plain RenderInline() = %q, want %q", plain, tc.wantPlain)
			}
			color := tc.badge.RenderInline(tui.Options{Color: true})
			if color != tc.wantColor {
				t.Errorf("color RenderInline() = %q, want %q", color, tc.wantColor)
			}
			if stripped := tui.StripANSI(color); stripped != plain {
				t.Errorf("StripANSI(color) = %q, want %q", stripped, plain)
			}
		})
	}
}

func TestProgressBar_BoundaryValuesAndStyles(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		bar  tui.ProgressBar
		opts tui.Options
		want string
	}{
		{
			name: "zero_default_width",
			bar:  tui.ProgressBar{Percent: 0},
			want: "[░░░░░░░░░░░░░░░░░░░░░░░░]   0.0%",
		},
		{
			name: "negative_zero_normalized",
			bar:  tui.ProgressBar{Percent: math.Copysign(0, -1)},
			want: "[░░░░░░░░░░░░░░░░░░░░░░░░]   0.0%",
		},
		{
			name: "negative_clamped",
			bar:  tui.ProgressBar{Percent: -10},
			want: "[░░░░░░░░░░░░░░░░░░░░░░░░]   0.0%",
		},
		{
			name: "nan_clamped",
			bar:  tui.ProgressBar{Percent: math.NaN()},
			want: "[░░░░░░░░░░░░░░░░░░░░░░░░]   0.0%",
		},
		{
			name: "neg_inf_clamped",
			bar:  tui.ProgressBar{Percent: math.Inf(-1)},
			want: "[░░░░░░░░░░░░░░░░░░░░░░░░]   0.0%",
		},
		{
			name: "pos_inf_clamped",
			bar:  tui.ProgressBar{Percent: math.Inf(1)},
			want: "[████████████████████████] 100.0%",
		},
		{
			name: "over_100_clamped",
			bar:  tui.ProgressBar{Percent: 150},
			want: "[████████████████████████] 100.0%",
		},
		{
			name: "three_point_three_percent_rounds_to_1_cell",
			bar:  tui.ProgressBar{Percent: 3.3},
			want: "[█░░░░░░░░░░░░░░░░░░░░░░░]   3.3%",
		},
		{
			name: "fifty_percent_custom_width_10_ascii",
			bar:  tui.ProgressBar{Percent: 50, Width: 10},
			opts: tui.Options{ASCII: true},
			want: "[#####-----]  50.0%",
		},
		{
			name: "color_neutral_in_progress_uses_info_and_dim",
			bar:  tui.ProgressBar{Percent: 50, Width: 4},
			opts: tui.Options{Color: true, ASCII: true},
			want: "[\x1b[36m##\x1b[0m\x1b[2m--\x1b[0m]  50.0%",
		},
		{
			name: "color_neutral_complete_uses_success",
			bar:  tui.ProgressBar{Percent: 100, Width: 4},
			opts: tui.Options{Color: true, ASCII: true},
			want: "[\x1b[32m####\x1b[0m] 100.0%",
		},
		{
			name: "color_explicit_warn_tone",
			bar:  tui.ProgressBar{Percent: 50, Width: 4, Tone: tui.ToneWarn},
			opts: tui.Options{Color: true, ASCII: true},
			want: "[\x1b[33m##\x1b[0m\x1b[2m--\x1b[0m]  50.0%",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := tc.bar.RenderInline(tc.opts)
			if got != tc.want {
				t.Errorf("RenderInline(%+v) = %q, want %q", tc.opts, got, tc.want)
			}
			if tc.opts.Color {
				plain := tc.bar.RenderInline(tui.Options{ASCII: tc.opts.ASCII})
				if stripped := tui.StripANSI(got); stripped != plain {
					t.Errorf("StripANSI(color) = %q, want %q", stripped, plain)
				}
			}
		})
	}
}

func TestJoinAndStyledText(t *testing.T) {
	t.Parallel()

	joined := tui.Join(" | ",
		nil,
		tui.Text(""),
		tui.Badge{Text: "   "},
		tui.Text("alpha"),
		tui.Styled("info", tui.ToneInfo),
		tui.Styled("ok", tui.ToneSuccess),
		tui.Styled("warn", tui.ToneWarn),
		tui.Styled("err", tui.ToneError),
		tui.Styled("plain", tui.ToneNeutral),
	)

	plain := joined.RenderInline(tui.Options{})
	if want := "alpha | info | ok | warn | err | plain"; plain != want {
		t.Errorf("plain Join() = %q, want %q", plain, want)
	}

	color := joined.RenderInline(tui.Options{Color: true})
	if want := "alpha | \x1b[36minfo\x1b[0m | \x1b[32mok\x1b[0m | \x1b[33mwarn\x1b[0m | \x1b[31merr\x1b[0m | plain"; color != want {
		t.Errorf("color Join() = %q, want %q", color, want)
	}
	if stripped := tui.StripANSI(color); stripped != plain {
		t.Errorf("StripANSI(color) = %q, want %q", stripped, plain)
	}

	emptyJoined := tui.Join(" ", nil, tui.Text(""), tui.Badge{})
	if got := emptyJoined.RenderInline(tui.Options{Color: true}); got != "" {
		t.Errorf("empty Join() = %q, want empty", got)
	}
}

func TestFormatInt(t *testing.T) {
	t.Parallel()

	cases := []struct {
		in   int64
		want string
	}{
		{0, "0"},
		{999, "999"},
		{1000, "1,000"},
		{1234567, "1,234,567"},
		{-1, "-1"},
		{-999, "-999"},
		{-1000, "-1,000"},
		{-1234567, "-1,234,567"},
		{math.MaxInt64, "9,223,372,036,854,775,807"},
		{math.MinInt64, "-9,223,372,036,854,775,808"},
	}

	for _, tc := range cases {
		if got := tui.FormatInt(tc.in); got != tc.want {
			t.Errorf("FormatInt(%d) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestFormatDuration(t *testing.T) {
	t.Parallel()

	cases := []struct {
		in   time.Duration
		want string
	}{
		{-5 * time.Second, "00:00"},
		{0, "00:00"},
		{900 * time.Millisecond, "00:00"},
		{2900 * time.Millisecond, "00:02"},
		{59*time.Minute + 59*time.Second, "59:59"},
		{time.Hour, "01:00:00"},
		{100*time.Hour + 5*time.Minute + 9*time.Second, "100:05:09"},
	}

	for _, tc := range cases {
		if got := tui.FormatDuration(tc.in); got != tc.want {
			t.Errorf("FormatDuration(%v) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestFormatRate(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		rate float64
		unit string
		want string
	}{
		{"zero", 0, "items/s", "0 items/s"},
		{"negative", -42, "items/s", "0 items/s"},
		{"nan", math.NaN(), "items/s", "0 items/s"},
		{"pos_inf", math.Inf(1), "items/s", "0 items/s"},
		{"neg_inf", math.Inf(-1), "items/s", "0 items/s"},
		{"round_down", 0.4, "items/s", "0 items/s"},
		{"round_up", 0.6, "items/s", "1 items/s"},
		{"thousands", 70400, "items/s", "70,400 items/s"},
		{"empty_unit", 70400, "", "70,400"},
		{"clamp_max_int64", 1e20, "ops/s", "9,223,372,036,854,775,807 ops/s"},
		{"clamp_2_pow_63", 0x1p63, "ops/s", "9,223,372,036,854,775,807 ops/s"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := tui.FormatRate(tc.rate, tc.unit); got != tc.want {
				t.Errorf("FormatRate(%v, %q) = %q, want %q", tc.rate, tc.unit, got, tc.want)
			}
		})
	}
}

func TestReport_NilEmptyAndWriteError(t *testing.T) {
	t.Parallel()

	var nilReport *tui.Report
	if got := nilReport.String(tui.Options{}); got != "" {
		t.Errorf("nil Report.String() = %q, want empty", got)
	}
	rec := &frameRecorder{}
	if err := nilReport.Render(rec, tui.Options{}); err != nil {
		t.Errorf("nil Report.Render() err = %v, want nil", err)
	}
	if len(rec.Frames()) != 0 {
		t.Errorf("nil Report.Render() performed %d writes, want 0", len(rec.Frames()))
	}

	emptyReport := &tui.Report{}
	if err := emptyReport.Render(rec, tui.Options{}); err != nil {
		t.Errorf("empty Report.Render() err = %v, want nil", err)
	}
	if len(rec.Frames()) != 0 {
		t.Errorf("empty Report.Render() performed %d writes, want 0", len(rec.Frames()))
	}

	nonEmpty := &tui.Report{Header: tui.Header{Title: "Status", Width: 10}}
	if err := nonEmpty.Render(nil, tui.Options{}); err != nil {
		t.Errorf("Report.Render(nil) err = %v, want nil", err)
	}

	wantErr := errors.New("broken pipe")
	if err := nonEmpty.Render(errWriter{err: wantErr}, tui.Options{}); !errors.Is(err, wantErr) {
		t.Errorf("Report.Render(errWriter) err = %v, want %v", err, wantErr)
	}
}

func TestReport_HeaderKVListAndLineEdgeCases(t *testing.T) {
	t.Parallel()

	if got := (tui.KVList{}).Render(tui.Options{}); got != "" {
		t.Errorf("empty KVList.Render() = %q, want empty", got)
	}

	r := &tui.Report{
		Header: tui.Header{
			Tag:   "only-tag",
			Width: 12,
		},
		LabelWidth: 6,
		Sections: []tui.Section{
			{
				Blocks: []tui.Block{
					nil,
					tui.Line{Content: nil},
					tui.Line{Content: tui.Text("")},
					tui.Line{Content: tui.Badge{Text: "   "}},
					tui.KVList{
						tui.KVRow{Label: "Short", Value: tui.Text("ok")},
						tui.KVRow{Label: "LongerLabel", Value: tui.Text("value")},
						tui.KVRow{Label: "NilVal", Value: nil},
						tui.KVRow{Label: "Empty", Value: tui.Text("")},
					},
					tui.Line{Content: tui.Text("footer note")},
				},
			},
		},
	}

	got := r.String(tui.Options{})
	want := strings.Join([]string{
		"[only-tag]",
		"============",
		"  Short  : ok",
		"  LongerLabel : value",
		"  NilVal :",
		"  Empty  :",
		"  footer note",
		"",
	}, "\n")

	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("Report.String() mismatch (-want +got):\n%s", diff)
	}
	assertNoTrailingSpaces(t, got)
}

func TestKVList_RenderStandalone(t *testing.T) {
	t.Parallel()

	t.Run("short_labels_align_to_default_16_columns", func(t *testing.T) {
		t.Parallel()
		kv := tui.KVList{
			tui.KV("Job", "sync-1"),
			tui.KVInline("Status", tui.Badge{Text: "PASS", Tone: tui.ToneSuccess}),
			tui.KV("Empty", ""),
		}
		plain := kv.Render(tui.Options{})
		want := strings.Join([]string{
			"  Job              : sync-1",
			"  Status           : [PASS]",
			"  Empty            :",
			"",
		}, "\n")
		if diff := cmp.Diff(want, plain); diff != "" {
			t.Errorf("KVList.Render() mismatch (-want +got):\n%s", diff)
		}
		assertNoTrailingSpaces(t, plain)

		color := kv.Render(tui.Options{Color: true})
		if color == plain {
			t.Fatal("expected colored KVList.Render() to contain ANSI escapes")
		}
		if stripped := tui.StripANSI(color); stripped != plain {
			t.Errorf("StripANSI(color) = %q, want %q", stripped, plain)
		}
		assertNoTrailingSpaces(t, color)
	})

	t.Run("label_wider_than_16_columns_auto_expands", func(t *testing.T) {
		t.Parallel()
		kv := tui.KVList{
			tui.KV("Mode", "streaming"),
			tui.KVInline("Checkpoint Interval", tui.Styled("30s", tui.ToneInfo)),
		}
		plain := kv.Render(tui.Options{})
		want := strings.Join([]string{
			"  Mode                : streaming",
			"  Checkpoint Interval : 30s",
			"",
		}, "\n")
		if diff := cmp.Diff(want, plain); diff != "" {
			t.Errorf("KVList.Render() mismatch (-want +got):\n%s", diff)
		}
		assertNoTrailingSpaces(t, plain)

		color := kv.Render(tui.Options{Color: true})
		if color == plain {
			t.Fatal("expected colored KVList.Render() to contain ANSI escapes")
		}
		if stripped := tui.StripANSI(color); stripped != plain {
			t.Errorf("StripANSI(color) = %q, want %q", stripped, plain)
		}
		assertNoTrailingSpaces(t, color)
	})
}

func TestReport_HeaderDividerWidth(t *testing.T) {
	t.Parallel()

	t.Run("zero_header_width_uses_options_width", func(t *testing.T) {
		t.Parallel()
		r := &tui.Report{
			Header: tui.Header{Title: "Sync Status"},
		}
		got := r.String(tui.Options{Width: 40})
		want := "Sync Status\n========================================\n"
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("Report.String() mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("positive_header_width_overrides_options_width", func(t *testing.T) {
		t.Parallel()
		r := &tui.Report{
			Header: tui.Header{Title: "Sync Status", Width: 20},
		}
		got := r.String(tui.Options{Width: 40})
		want := "Sync Status\n====================\n"
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("Report.String() mismatch (-want +got):\n%s", diff)
		}
	})
}

func TestReport_PointerKVListAndTypedNilBlocks(t *testing.T) {
	t.Parallel()

	var nilKV *tui.KVList
	r := &tui.Report{
		Sections: []tui.Section{
			{
				Heading: "Primary",
				Blocks: []tui.Block{
					nilKV,
					&tui.KVList{
						tui.KV("VeryLongCrossSection", "first"),
					},
				},
			},
			{
				Heading: "Secondary",
				Blocks: []tui.Block{
					tui.KVList{
						tui.KV("Short", "second"),
					},
				},
			},
		},
	}

	got := r.String(tui.Options{})
	want := strings.Join([]string{
		"Primary",
		"  VeryLongCrossSection : first",
		"Secondary",
		"  Short                : second",
		"",
	}, "\n")
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("Report.String() mismatch (-want +got):\n%s", diff)
	}
	assertNoTrailingSpaces(t, got)
}

func TestTable_EmptyRaggedAndStyledCells(t *testing.T) {
	t.Parallel()

	t.Run("completely_empty_table", func(t *testing.T) {
		t.Parallel()
		if got := (tui.Table{}).Render(tui.Options{}); got != "" {
			t.Errorf("empty Table.Render() = %q, want empty", got)
		}
	})

	t.Run("headerless_empty_with_empty_text", func(t *testing.T) {
		t.Parallel()
		tbl := tui.Table{EmptyText: "No items."}
		got := tbl.Render(tui.Options{})
		if want := "  No items.\n"; got != want {
			t.Errorf("Render() = %q, want %q", got, want)
		}
		color := tbl.Render(tui.Options{Color: true})
		if stripped := tui.StripANSI(color); stripped != got {
			t.Errorf("StripANSI(color) = %q, want %q", stripped, got)
		}
	})

	t.Run("headers_with_empty_rows_and_empty_text", func(t *testing.T) {
		t.Parallel()
		tbl := tui.Table{
			Headers:   []string{"Name", "State"},
			EmptyText: "Nothing recorded.",
		}
		got := tbl.Render(tui.Options{})
		want := strings.Join([]string{
			"  Name  State",
			"  ----  -----",
			"  Nothing recorded.",
			"",
		}, "\n")
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("Render() mismatch (-want +got):\n%s", diff)
		}
		assertNoTrailingSpaces(t, got)
	})

	t.Run("headerless_non_empty_rows", func(t *testing.T) {
		t.Parallel()
		tbl := tui.Table{
			Rows: [][]tui.Inline{
				tui.Row("alpha", "1"),
				tui.Row("longer-key", "200"),
			},
		}
		got := tbl.Render(tui.Options{})
		want := strings.Join([]string{
			"  alpha       1",
			"  longer-key  200",
			"",
		}, "\n")
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("Render() mismatch (-want +got):\n%s", diff)
		}
		assertNoTrailingSpaces(t, got)
	})

	t.Run("ragged_rows_wider_than_headers_with_nil_and_empty_rows", func(t *testing.T) {
		t.Parallel()
		tbl := tui.Table{
			Headers: []string{"Name", "State"},
			Rows: [][]tui.Inline{
				tui.Row("worker-1", "active", "extra-col"),
				{tui.Text("worker-2"), tui.Badge{Text: "WARN", Tone: tui.ToneWarn}, nil, tui.Text("col4")},
				{nil, tui.Text("")},
			},
		}
		plain := tbl.Render(tui.Options{})
		want := strings.Join([]string{
			"  Name      State",
			"  --------  ------  ---------  ----",
			"  worker-1  active  extra-col",
			"  worker-2  [WARN]             col4",
			"",
		}, "\n")
		if diff := cmp.Diff(want, plain); diff != "" {
			t.Errorf("Render() mismatch (-want +got):\n%s", diff)
		}
		assertNoTrailingSpaces(t, plain)

		color := tbl.Render(tui.Options{Color: true})
		if stripped := tui.StripANSI(color); stripped != plain {
			t.Errorf("StripANSI(color) = %q, want %q", stripped, plain)
		}
	})
}
