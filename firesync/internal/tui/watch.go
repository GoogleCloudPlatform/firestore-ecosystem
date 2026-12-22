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
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"
)

// ErrNilWatchFunc is returned by Watch when fn is nil.
var ErrNilWatchFunc = errors.New("tui: watch callback must not be nil")

// WatchFunc produces the next report frame for Watch.
type WatchFunc func(ctx context.Context) (report *Report, done bool, err error)

// WatchConfig configures polling cadence, rendering options, and optional external ticks.
type WatchConfig struct {
	Interval time.Duration    // Polling period when Ticks == nil; <= 0 defaults to DefaultWatchInterval (2s).
	Options  Options          // Rendering options (Color, Interactive, ASCII, Width).
	Ticks    <-chan time.Time // Optional external tick stream; closing Ticks stops Watch cleanly with nil.
}

// Watch polls fn immediately and then on each tick until fn returns done,
// returns a non-cancellation error, ctx is canceled/expired, or cfg.Ticks closes.
//
// Because this package uses Go stdlib only (no TIOCGWINSZ ioctl or alternate-screen
// mode), interactive redraw tracks logical line counts and assumes callers keep
// rendered lines within terminal width to avoid soft-wrap cursor drift.
func Watch(ctx context.Context, w io.Writer, cfg WatchConfig, fn WatchFunc) error {
	if fn == nil {
		return ErrNilWatchFunc
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if w == nil {
		w = io.Discard
	}

	ticks := cfg.Ticks
	if ticks == nil {
		interval := cfg.Interval
		if interval <= 0 {
			interval = DefaultWatchInterval
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		ticks = ticker.C
	}

	var hasRendered bool
	var prevLines int

	for {
		if err := ctx.Err(); err != nil {
			return watchCtxErr(err)
		}

		report, done, err := fn(ctx)
		if err != nil {
			return watchCtxErr(err)
		}

		if report != nil {
			if rendered := report.String(cfg.Options); rendered != "" {
				payload := formatWatchFrame(rendered, cfg.Options.Interactive, hasRendered, prevLines)
				if _, writeErr := w.Write([]byte(payload)); writeErr != nil {
					return writeErr
				}
				hasRendered = true
				prevLines = logicalLines(rendered)
			}
		}

		if done {
			return nil
		}

		select {
		case <-ctx.Done():
			return watchCtxErr(ctx.Err())
		case _, ok := <-ticks:
			if !ok {
				return nil
			}
		}
	}
}

func formatWatchFrame(rendered string, interactive, hasRendered bool, prevLines int) string {
	if !hasRendered {
		return rendered
	}
	if !interactive {
		return "\n" + rendered
	}
	// Guard prevLines > 0 because ANSI CSI 0A (\x1b[0A) is treated as 1 line up
	// by many terminals instead of 0.
	if prevLines > 0 {
		return fmt.Sprintf("\x1b[%dA\r\x1b[J%s", prevLines, rendered)
	}
	return "\r\x1b[J" + rendered
}

func logicalLines(s string) int {
	if s == "" {
		return 0
	}
	n := strings.Count(s, "\n")
	if !strings.HasSuffix(s, "\n") {
		n++
	}
	return n
}

func watchCtxErr(err error) error {
	if err == nil || errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}
