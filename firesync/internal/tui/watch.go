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
// returns an error, ctx is canceled/expired, or cfg.Ticks closes. Canceling ctx
// (context.Canceled) exits cleanly with nil, whereas context.DeadlineExceeded
// and callback errors—including callback-originated context.Canceled when ctx
// itself is still active—are returned non-nil.
//
// Because this package uses Go stdlib only (no TIOCGWINSZ ioctl or alternate-screen
// mode), interactive redraw tracks logical line counts and assumes callers keep
// rendered lines within terminal width and terminal height to avoid soft-wrap
// or scroll-induced cursor drift.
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
			return watchCtxErr(ctx, err)
		}

		report, done, err := fn(ctx)
		if err != nil {
			return watchCtxErr(ctx, err)
		}

		if report != nil {
			if rendered := report.String(cfg.Options); rendered != "" {
				payload := formatWatchFrame(rendered, cfg.Options.Interactive, hasRendered, prevLines)
				if _, writeErr := io.WriteString(w, payload); writeErr != nil {
					return writeErr
				}
				hasRendered = true
				prevLines = strings.Count(rendered, "\n")
			}
		}

		if done {
			return nil
		}

		select {
		case <-ctx.Done():
			return watchCtxErr(ctx, ctx.Err())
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
	// Report.String always terminates non-empty frames with '\n', so prevLines >= 1.
	return fmt.Sprintf("\x1b[%dA\r\x1b[J%s", prevLines, rendered)
}

func watchCtxErr(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) && errors.Is(ctx.Err(), context.Canceled) {
		return nil
	}
	return err
}
