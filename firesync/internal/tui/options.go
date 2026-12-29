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

// Package tui provides composable, pure-stdlib terminal rendering primitives
// for sectioned dashboards, aligned key-value reports, tables, progress bars,
// and live-updating status views.
package tui

import (
	"io"
	"os"
	"reflect"
	"strconv"
	"strings"
	"time"
	"unicode"
)

const (
	// DefaultWidth is the default horizontal rule width in columns.
	DefaultWidth = 74
	// MaxAutoWidth is the maximum COLUMNS value accepted by AutoOptions
	// (larger values fall back to DefaultWidth).
	MaxAutoWidth = 1000
	// DefaultLabelWidth is the minimum aligned label width for KVList blocks.
	DefaultLabelWidth = 16
	// DefaultBarWidth is the default cell width for ProgressBar.
	DefaultBarWidth = 24
	// DefaultWatchInterval is the default polling period for Watch.
	DefaultWatchInterval = 2 * time.Second
)

// Options controls terminal rendering behaviour. The zero value renders plain,
// non-interactive UTF-8 output at DefaultWidth (74 cols) with no package-emitted
// ANSI escapes. Caller-provided strings in Text, KV, Row, and Header are passed
// through verbatim, so untrusted text containing control characters or escapes
// should be sanitized upstream.
type Options struct {
	Color       bool // Emit ANSI SGR color/style escapes.
	Interactive bool // Enable in-place ANSI cursor redraw in Watch.
	ASCII       bool // Use ASCII '#'/'-' instead of Unicode '█'/'░' in ProgressBar.
	Width       int  // Rule width in columns; <= 0 defaults to DefaultWidth (74).
}

func (o Options) effectiveWidth() int {
	if o.Width <= 0 {
		return DefaultWidth
	}
	return o.Width
}

// Tone identifies semantic visual emphasis for styled text, badges, and bars.
type Tone int

const (
	ToneNeutral Tone = iota
	ToneInfo
	ToneSuccess
	ToneWarn
	ToneError
)

// AutoOptions detects rendering defaults for w and environment lookup getenv
// (defaults to os.Getenv when nil).
//   - TTY detection checks w.(interface{ Stat() (os.FileInfo, error) }) for
//     os.ModeCharDevice (handling nil and typed-nil *os.File safely; stat errors
//     fail closed to non-TTY). Note that os.ModeCharDevice is also true for
//     non-TTY character devices such as /dev/null (NUL) and legacy Windows
//     conhost.exe consoles without VT processing enabled, so callers needing
//     strict PTY/VT guarantees should respect TERM=dumb or pass explicit Options.
//   - Interactive is true iff w is a TTY and strings.EqualFold(strings.TrimSpace(getenv("TERM")), "dumb") is false.
//   - Color is true iff Interactive && getenv("NO_COLOR") == "" (any non-empty
//     value including "0" or "1" disables color per no-color.org).
//   - Width parses trimmed COLUMNS as an integer in [1, MaxAutoWidth]; invalid,
//     non-positive, or > MaxAutoWidth values fall back to DefaultWidth (74).
//   - ASCII defaults to false.
func AutoOptions(w io.Writer, getenv func(string) string) Options {
	if getenv == nil {
		getenv = os.Getenv
	}
	interactive := isTTY(w) && !strings.EqualFold(strings.TrimSpace(getenv("TERM")), "dumb")
	color := interactive && getenv("NO_COLOR") == ""

	width := DefaultWidth
	if rawCols := strings.TrimSpace(getenv("COLUMNS")); rawCols != "" {
		if n, err := strconv.Atoi(rawCols); err == nil && n >= 1 && n <= MaxAutoWidth {
			width = n
		}
	}

	return Options{
		Color:       color,
		Interactive: interactive,
		Width:       width,
	}
}

func isTTY(w io.Writer) bool {
	if w == nil {
		return false
	}
	// Guard typed-nil pointers (e.g. (*os.File)(nil)) before asserting Stat().
	if v := reflect.ValueOf(w); v.Kind() == reflect.Pointer && v.IsNil() {
		return false
	}
	statter, ok := w.(interface{ Stat() (os.FileInfo, error) })
	if !ok {
		return false
	}
	info, err := statter.Stat()
	if err != nil || info == nil {
		return false
	}
	return info.Mode()&os.ModeCharDevice != 0
}

// StripANSI removes ANSI CSI escape sequences (ESC '[' [0x20..0x3F]* 0x40..0x7E)
// safely, handling malformed or unterminated escapes without panic, infinite
// loop, or consuming past non-CSI bytes such as newlines.
func StripANSI(s string) string {
	if !strings.ContainsRune(s, '\x1b') {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); {
		if s[i] == '\x1b' && i+1 < len(s) && s[i+1] == '[' {
			j := i + 2
			for j < len(s) && s[j] >= 0x20 && s[j] <= 0x3F {
				j++
			}
			if j < len(s) && s[j] >= 0x40 && s[j] <= 0x7E {
				j++
			}
			i = j
			continue
		}
		b.WriteByte(s[i])
		i++
	}
	return b.String()
}

// VisibleWidth returns the terminal column width of s after stripping ANSI CSI
// escapes:
//   - ANSI CSI sequences and ASCII control chars: width 0
//   - Unicode combining/format marks (Mn, Me, Cf): width 0
//   - East Asian Ambiguous UI glyphs used by this package ('█', '░', '·'): width 1
//   - East Asian Wide / Fullwidth / common emoji runes (Han, Hangul, Hiragana,
//     Katakana, U+FF01..U+FF60, U+FFE0..U+FFE6, U+1F300..U+1FAFF): width 2
//   - All other printable runes: width 1
func VisibleWidth(s string) int {
	clean := StripANSI(s)
	width := 0
	for _, r := range clean {
		switch {
		case unicode.IsControl(r):
			continue
		case unicode.Is(unicode.Mn, r), unicode.Is(unicode.Me, r), unicode.Is(unicode.Cf, r):
			continue
		// Package UI glyphs ('█', '░', '·') are East Asian Ambiguous in Unicode
		// but occupy 1 column in standard UTF-8 terminal fonts.
		case r == '█', r == '░', r == '·':
			width++
		case isWideRune(r):
			width += 2
		default:
			width++
		}
	}
	return width
}

func isWideRune(r rune) bool {
	if unicode.IsOneOf([]*unicode.RangeTable{
		unicode.Han,
		unicode.Hangul,
		unicode.Hiragana,
		unicode.Katakana,
	}, r) {
		return true
	}
	return (r >= 0xFF01 && r <= 0xFF60) ||
		(r >= 0xFFE0 && r <= 0xFFE6) ||
		(r >= 0x1F300 && r <= 0x1FAFF)
}

func sgr(enabled bool, code, text string) string {
	if !enabled || code == "" || text == "" {
		return text
	}
	return "\x1b[" + code + "m" + text + "\x1b[0m"
}

func toneFG(t Tone) string {
	switch t {
	case ToneInfo:
		return "36"
	case ToneSuccess:
		return "32"
	case ToneWarn:
		return "33"
	case ToneError:
		return "31"
	default:
		return ""
	}
}

func badgeSGR(t Tone) string {
	switch t {
	case ToneInfo:
		return "1;36"
	case ToneSuccess:
		return "1;32"
	case ToneWarn:
		return "1;33"
	case ToneError:
		return "1;31"
	default:
		return "2"
	}
}
