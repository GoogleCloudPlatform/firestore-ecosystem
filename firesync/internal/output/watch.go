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

// WatchConfig configures polling cadence and optional external ticks for Watch.
type WatchConfig struct {
	Interval time.Duration    // Polling period when Ticks == nil; <= 0 defaults to tui.DefaultWatchInterval (2s).
	Ticks    <-chan time.Time // Optional external tick stream; closing Ticks stops Watch cleanly with nil.
}

// Watch polls fn immediately and then on each tick until fn returns done,
// returns a non-cancellation error, ctx is canceled/expired, or cfg.Ticks closes.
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
		if err := ctx.Err(); err != nil {
			return watchCtxErr(err)
		}

		frame, done, err := fn(ctx)
		if err != nil {
			return watchCtxErr(err)
		}

		if frame.Data != nil {
			line, encErr := encodeCompactJSONLine(frame.Data)
			if encErr != nil {
				return encErr
			}
			if _, writeErr := ew.out.Write(line); writeErr != nil {
				return writeErr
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

func watchCtxErr(err error) error {
	if err == nil || errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}
