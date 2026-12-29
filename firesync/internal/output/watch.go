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

package output

import (
	"context"
	"errors"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/tui"
)

// ErrNilWatchFunc is returned by (*Writer).Watch when fn is nil.
var ErrNilWatchFunc = errors.New("output: watch callback must not be nil")

// WatchFrame holds one tick's structured NDJSON payload and lazy human TUI builder.
type WatchFrame struct {
	Data        any                // Encoded as one compact NDJSON line in JSON mode; nil skips writing.
	RenderHuman func() *tui.Report // Invoked only in human mode; nil or nil *tui.Report skips writing.
}

// WatchFunc produces the next frame for (*Writer).Watch.
type WatchFunc func(ctx context.Context) (frame WatchFrame, done bool, err error)

// WatchConfig configures polling cadence, optional command metadata, and optional external ticks for Watch.
type WatchConfig struct {
	Command  string           // Command name populated in compact JSON error envelopes (e.g. "sync status").
	Interval time.Duration    // Polling period when Ticks == nil; <= 0 defaults to tui.DefaultWatchInterval (2s).
	Ticks    <-chan time.Time // Optional external tick stream; closing Ticks stops Watch cleanly with nil.
}

// Watch polls fn immediately and then on each tick until fn returns done,
// returns an error, ctx is canceled/expired, or cfg.Ticks closes.
//
// Canceling ctx (context.Canceled) exits cleanly with nil, whereas
// context.DeadlineExceeded and callback errors—including callback-originated
// context.Canceled when ctx itself is still active—are returned non-nil.
//
// In JSON mode, every tick writes one compact NDJSON line to Out. If polling,
// deadline expiration, or JSON encoding fails mid-stream, Watch emits a single
// compact 6-key error Envelope line to Out and returns the error marked as
// emitted (so callers like cli.Execute do not append multi-line indented JSON
// onto the NDJSON stream). Write errors to Out are also returned marked as
// emitted without attempting a second write to the failed stream.
func (w *Writer) Watch(ctx context.Context, cfg WatchConfig, fn WatchFunc) error {
	if fn == nil {
		return ErrNilWatchFunc
	}
	if ctx == nil {
		ctx = context.Background()
	}

	ew := w.effective()
	if !ew.jsonMode {
		return tui.Watch(ctx, ew.out, tui.WatchConfig{
			Interval: cfg.Interval,
			Options:  ew.tuiOpts,
			Ticks:    cfg.Ticks,
		}, func(ctx context.Context) (*tui.Report, bool, error) {
			frame, done, err := fn(ctx)
			if err != nil {
				return nil, false, err
			}
			if frame.RenderHuman == nil {
				return nil, done, nil
			}
			return frame.RenderHuman(), done, nil
		})
	}

	ticks := cfg.Ticks
	if ticks == nil {
		interval := cfg.Interval
		if interval <= 0 {
			interval = tui.DefaultWatchInterval
		}
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		ticks = ticker.C
	}

	for {
		if err := watchCtxErr(ctx, ctx.Err()); err != nil {
			return ew.emitError(cfg.Command, err, true)
		} else if ctx.Err() != nil {
			return nil
		}

		frame, done, err := fn(ctx)
		if err != nil {
			if retErr := watchCtxErr(ctx, err); retErr != nil {
				return ew.emitError(cfg.Command, retErr, true)
			}
			return nil
		}

		if frame.Data != nil {
			line, encErr := encodeCompactJSONLine(frame.Data)
			if encErr != nil {
				return ew.emitError(cfg.Command, encErr, true)
			}
			if _, writeErr := ew.out.Write(line); writeErr != nil {
				return &emittedError{err: writeErr}
			}
		}

		if done {
			return nil
		}

		select {
		case <-ctx.Done():
			if retErr := watchCtxErr(ctx, ctx.Err()); retErr != nil {
				return ew.emitError(cfg.Command, retErr, true)
			}
			return nil
		case _, ok := <-ticks:
			if !ok {
				return nil
			}
		}
	}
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
