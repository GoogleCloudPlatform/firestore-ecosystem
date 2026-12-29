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

package tui

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Inline renders a single-line fragment within a KV value, Table cell, or Line.
type Inline interface {
	RenderInline(opts Options) string
}

// Text renders an unstyled literal string as an Inline fragment.
type Text string

// RenderInline returns the literal string value.
func (t Text) RenderInline(Options) string {
	return string(t)
}

// StyledText renders text emphasized with a semantic Tone when Color is enabled.
type StyledText struct {
	Text string
	Tone Tone
}

// Styled constructs a StyledText Inline fragment.
func Styled(text string, tone Tone) Inline {
	return StyledText{Text: text, Tone: tone}
}

// RenderInline renders s with semantic foreground SGR escapes when opts.Color is true.
func (s StyledText) RenderInline(opts Options) string {
	return sgr(opts.Color, toneFG(s.Tone), s.Text)
}

// Badge renders [TEXT] (or "" when strings.TrimSpace(Text) == "").
type Badge struct {
	Text string
	Tone Tone
}

// RenderInline renders the bracketed badge, applying bold semantic styling when opts.Color is true.
func (b Badge) RenderInline(opts Options) string {
	if strings.TrimSpace(b.Text) == "" {
		return ""
	}
	return sgr(opts.Color, badgeSGR(b.Tone), "["+b.Text+"]")
}

// ProgressBar renders [████░░░░]   3.3% with Percent clamped to [0, 100]
// (NaN/-Inf/<0 -> 0; +Inf/>100 -> 100; -0.0 normalized to +0.0).
// Width <= 0 defaults to DefaultBarWidth (24).
// Filled cells = clamp(int(math.Round(pct/100 * width)), 0, width).
// Percentage suffix is always fmt.Sprintf(" %5.1f%%", pct).
// Uses '█'/'░' by default, '#'/'-' when opts.ASCII is true.
type ProgressBar struct {
	Percent float64
	Width   int
	Tone    Tone
}

// RenderInline renders the progress bar and percentage suffix.
func (p ProgressBar) RenderInline(opts Options) string {
	pct := p.Percent
	if math.IsNaN(pct) || pct <= 0 {
		pct = 0 // Normalizes -Inf, negative values, and -0.0 to +0.0.
	} else if pct > 100 {
		pct = 100 // Clamps +Inf and values > 100.
	}

	width := p.Width
	if width <= 0 {
		width = DefaultBarWidth
	}

	filled := int(math.Round(pct / 100 * float64(width)))
	if filled < 0 {
		filled = 0
	} else if filled > width {
		filled = width
	}
	empty := width - filled

	fillChar, emptyChar := "█", "░"
	if opts.ASCII {
		fillChar, emptyChar = "#", "-"
	}

	tone := p.Tone
	if tone == ToneNeutral {
		if pct >= 100 {
			tone = ToneSuccess
		} else {
			tone = ToneInfo
		}
	}

	filledPart := sgr(opts.Color, toneFG(tone), strings.Repeat(fillChar, filled))
	emptyPart := sgr(opts.Color, "2", strings.Repeat(emptyChar, empty))
	return fmt.Sprintf("[%s%s] %5.1f%%", filledPart, emptyPart, pct)
}

type joinInline struct {
	sep   string
	parts []Inline
}

// Join concatenates non-nil Inline parts whose rendered strings are non-empty,
// separated by sep.
func Join(sep string, parts ...Inline) Inline {
	return joinInline{sep: sep, parts: slices.Clone(parts)}
}

func (j joinInline) RenderInline(opts Options) string {
	var rendered []string
	for _, p := range j.parts {
		if p == nil {
			continue
		}
		if s := p.RenderInline(opts); s != "" {
			rendered = append(rendered, s)
		}
	}
	return strings.Join(rendered, j.sep)
}

// FormatInt formats n with ',' thousands separators (safe for math.MinInt64).
func FormatInt(n int64) string {
	raw := strconv.FormatInt(n, 10)
	sign := ""
	if strings.HasPrefix(raw, "-") {
		sign = "-"
		raw = raw[1:]
	}
	if len(raw) <= 3 {
		return sign + raw
	}

	var b strings.Builder
	b.Grow(len(sign) + len(raw) + (len(raw)-1)/3)
	b.WriteString(sign)

	rem := len(raw) % 3
	if rem == 0 {
		rem = 3
	}
	b.WriteString(raw[:rem])
	for i := rem; i < len(raw); i += 3 {
		b.WriteByte(',')
		b.WriteString(raw[i : i+3])
	}
	return b.String()
}

// FormatDuration formats d as MM:SS for d < 1h and HH:MM:SS for d >= 1h,
// truncating sub-second precision and clamping negative durations to 00:00.
func FormatDuration(d time.Duration) string {
	if d <= 0 {
		return "00:00"
	}
	totalSecs := int64(d / time.Second)
	hours := totalSecs / 3600
	mins := (totalSecs % 3600) / 60
	secs := totalSecs % 60
	if hours > 0 {
		return fmt.Sprintf("%02d:%02d:%02d", hours, mins, secs)
	}
	return fmt.Sprintf("%02d:%02d", mins, secs)
}

// FormatRate rounds finite positive rate to nearest integer (clamping <=0, NaN,
// Inf to 0; clamping >= 2^63 to math.MaxInt64), formats with FormatInt, and
// appends " " + unit when unit != "".
func FormatRate(rate float64, unit string) string {
	var n int64
	if !math.IsNaN(rate) && !math.IsInf(rate, 0) && rate > 0 {
		rounded := math.Round(rate)
		// 2^63 (0x1p63) is the smallest float64 >= math.MaxInt64; guard before int64 cast.
		if rounded >= 0x1p63 {
			n = math.MaxInt64
		} else {
			n = int64(rounded)
		}
	}
	formatted := FormatInt(n)
	if unit != "" {
		return formatted + " " + unit
	}
	return formatted
}
