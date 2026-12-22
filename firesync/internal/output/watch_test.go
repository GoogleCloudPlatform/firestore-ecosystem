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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/output"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/tui"
	"github.com/google/go-cmp/cmp"
)

func TestWatch_Guards(t *testing.T) {
	t.Parallel()

	t.Run("nil_watch_func_returns_ErrNilWatchFunc", func(t *testing.T) {
		t.Parallel()
		for _, jsonMode := range []bool{false, true} {
			w := output.NewWriter(output.Config{JSON: jsonMode, Out: &frameRecorder{}})
			err := w.Watch(context.Background(), output.WatchConfig{}, nil)
			if !errors.Is(err, output.ErrNilWatchFunc) {
				t.Errorf("Watch(json=%v, nil fn) err = %v, want ErrNilWatchFunc", jsonMode, err)
			}
		}
	})

	t.Run("nil_ctx_and_nil_writer_default_safely", func(t *testing.T) {
		t.Parallel()
		var nilWriter *output.Writer
		//lint:ignore SA1012 intentionally verifying Watch nil-context fallback contract.
		err := nilWriter.Watch(nil, output.WatchConfig{}, func(ctx context.Context) (output.WatchFrame, bool, error) {
			if ctx == nil {
				t.Error("callback received nil ctx in human mode, want non-nil default")
			}
			return output.WatchFrame{
				RenderHuman: func() *tui.Report {
					return &tui.Report{Header: tui.Header{Title: "Discarded", Width: 10}}
				},
			}, true, nil
		})
		if err != nil {
			t.Errorf("(*Writer)(nil).Watch(nil, ...) err = %v, want nil", err)
		}

		jsonWriter := output.NewWriter(output.Config{JSON: true})
		//lint:ignore SA1012 intentionally verifying Watch nil-context fallback contract.
		err = jsonWriter.Watch(nil, output.WatchConfig{}, func(ctx context.Context) (output.WatchFrame, bool, error) {
			if ctx == nil {
				t.Error("callback received nil ctx in JSON mode, want non-nil default")
			}
			return output.WatchFrame{Data: map[string]int{"ok": 1}}, true, nil
		})
		if err != nil {
			t.Errorf("jsonWriter.Watch(nil, ...) err = %v, want nil", err)
		}
	})
}

func TestWatch_JSON(t *testing.T) {
	t.Parallel()

	t.Run("skips_nil_data_and_never_calls_render_human", func(t *testing.T) {
		t.Parallel()
		rec := &frameRecorder{}
		w := output.NewWriter(output.Config{JSON: true, Out: rec})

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
				neverHuman := func() *tui.Report {
					t.Error("RenderHuman must not be invoked in JSON mode")
					return nil
				}
				switch cur {
				case 0:
					return output.WatchFrame{Data: nil, RenderHuman: neverHuman}, false, nil
				case 1:
					return output.WatchFrame{
						Data:        map[string]string{"state": "a < b & c > d"},
						RenderHuman: neverHuman,
					}, false, nil
				case 2:
					return output.WatchFrame{Data: nil, RenderHuman: neverHuman}, false, nil
				default:
					return output.WatchFrame{
						Data:        map[string]string{"state": "done"},
						RenderHuman: neverHuman,
					}, true, nil
				}
			})
		}()

		for i := 0; i < 4; i++ {
			select {
			case <-polled:
			case err := <-errCh:
				t.Fatalf("Watch exited early: %v", err)
			}
			if i < 3 {
				select {
				case ticks <- time.Now():
				case err := <-errCh:
					t.Fatalf("Watch exited early: %v", err)
				}
			}
		}
		if err := <-errCh; err != nil {
			t.Fatalf("Watch() unexpected error: %v", err)
		}

		frames := rec.Frames()
		if len(frames) != 2 {
			t.Fatalf("write count = %d, want 2 (nil Data frames skipped)", len(frames))
		}
		assertNoANSI(t, rec.String())
		if diff := cmp.Diff("{\"state\":\"a < b & c > d\"}\n", frames[0]); diff != "" {
			t.Errorf("frame 0 mismatch (-want +got):\n%s", diff)
		}
		if diff := cmp.Diff("{\"state\":\"done\"}\n", frames[1]); diff != "" {
			t.Errorf("frame 1 mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("done_with_nil_data_writes_nothing_and_exits_nil", func(t *testing.T) {
		t.Parallel()
		rec := &frameRecorder{}
		w := output.NewWriter(output.Config{JSON: true, Out: rec})

		err := w.Watch(context.Background(), output.WatchConfig{Ticks: make(chan time.Time)}, func(context.Context) (output.WatchFrame, bool, error) {
			return output.WatchFrame{Data: nil}, true, nil
		})
		if err != nil {
			t.Fatalf("Watch() err = %v, want nil", err)
		}
		if len(rec.Frames()) != 0 {
			t.Errorf("writes = %d, want 0", len(rec.Frames()))
		}
	})

	t.Run("error_wins_over_non_nil_data_and_done", func(t *testing.T) {
		t.Parallel()
		rec := &frameRecorder{}
		w := output.NewWriter(output.Config{JSON: true, Out: rec})
		sentinel := errors.New("poll failed")

		err := w.Watch(context.Background(), output.WatchConfig{Ticks: make(chan time.Time)}, func(context.Context) (output.WatchFrame, bool, error) {
			return output.WatchFrame{Data: map[string]int{"ignored": 1}}, true, sentinel
		})
		if !errors.Is(err, sentinel) {
			t.Errorf("Watch() err = %v, want %v", err, sentinel)
		}
		if len(rec.Frames()) != 0 {
			t.Errorf("writes = %d, want 0 when err != nil", len(rec.Frames()))
		}
	})

	t.Run("pre_canceled_context", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		rec := &frameRecorder{}
		w := output.NewWriter(output.Config{JSON: true, Out: rec})
		calls := 0
		err := w.Watch(ctx, output.WatchConfig{Ticks: make(chan time.Time)}, func(context.Context) (output.WatchFrame, bool, error) {
			calls++
			return output.WatchFrame{Data: map[string]int{"never": 1}}, false, nil
		})
		if err != nil {
			t.Errorf("Watch(canceled ctx) err = %v, want nil", err)
		}
		if calls != 0 {
			t.Errorf("fn called %d times, want 0", calls)
		}
		if len(rec.Frames()) != 0 {
			t.Errorf("writes = %d, want 0", len(rec.Frames()))
		}
	})

	t.Run("mid_wait_cancel_preserves_written_frames", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		written := make(chan struct{}, 1)
		rec := &frameRecorder{
			onWrite: func(int) {
				select {
				case written <- struct{}{}:
				default:
				}
			},
		}
		w := output.NewWriter(output.Config{JSON: true, Out: rec})

		errCh := make(chan error, 1)
		go func() {
			errCh <- w.Watch(ctx, output.WatchConfig{Ticks: make(chan time.Time)}, func(context.Context) (output.WatchFrame, bool, error) {
				return output.WatchFrame{Data: map[string]string{"step": "first"}}, false, nil
			})
		}()

		select {
		case <-written:
		case err := <-errCh:
			t.Fatalf("Watch exited early before writing frame: %v", err)
		}
		cancel()

		if err := <-errCh; err != nil {
			t.Fatalf("Watch() err = %v, want nil", err)
		}
		frames := rec.Frames()
		if len(frames) != 1 {
			t.Fatalf("writes = %d, want 1", len(frames))
		}
		if diff := cmp.Diff("{\"step\":\"first\"}\n", frames[0]); diff != "" {
			t.Errorf("preserved frame mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("wrapped_context_canceled_from_callback", func(t *testing.T) {
		t.Parallel()
		rec := &frameRecorder{}
		w := output.NewWriter(output.Config{JSON: true, Out: rec})

		err := w.Watch(context.Background(), output.WatchConfig{Ticks: make(chan time.Time)}, func(context.Context) (output.WatchFrame, bool, error) {
			return output.WatchFrame{Data: map[string]int{"ignored": 1}}, true, fmt.Errorf("aborted: %w", context.Canceled)
		})
		if err != nil {
			t.Errorf("Watch() err = %v, want nil on wrapped context.Canceled", err)
		}
		if len(rec.Frames()) != 0 {
			t.Errorf("writes = %d, want 0 when callback errors", len(rec.Frames()))
		}
	})

	t.Run("deadline_exceeded_propagates", func(t *testing.T) {
		t.Parallel()
		w := output.NewWriter(output.Config{JSON: true, Out: &frameRecorder{}})

		ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		defer cancel()
		err := w.Watch(ctx, output.WatchConfig{Ticks: make(chan time.Time)}, func(context.Context) (output.WatchFrame, bool, error) {
			return output.WatchFrame{}, false, nil
		})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Watch(expired ctx) err = %v, want context.DeadlineExceeded", err)
		}

		errFromFn := w.Watch(context.Background(), output.WatchConfig{Ticks: make(chan time.Time)}, func(context.Context) (output.WatchFrame, bool, error) {
			return output.WatchFrame{}, false, context.DeadlineExceeded
		})
		if !errors.Is(errFromFn, context.DeadlineExceeded) {
			t.Errorf("Watch(fn deadline exceeded) err = %v, want context.DeadlineExceeded", errFromFn)
		}
	})

	t.Run("unmarshalable_frame_writes_zero_bytes_and_returns_error", func(t *testing.T) {
		t.Parallel()
		badData := []struct {
			name string
			val  any
		}{
			{name: "channel", val: make(chan int)},
			{name: "nan", val: math.NaN()},
		}
		for _, tc := range badData {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				rec := &frameRecorder{}
				w := output.NewWriter(output.Config{JSON: true, Out: rec})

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
						if cur == 0 {
							return output.WatchFrame{Data: map[string]int{"ok": 1}}, false, nil
						}
						return output.WatchFrame{Data: tc.val}, false, nil
					})
				}()

				select {
				case <-polled:
				case err := <-errCh:
					t.Fatalf("Watch exited early: %v", err)
				}
				select {
				case ticks <- time.Now():
				case err := <-errCh:
					t.Fatalf("Watch exited early before second poll: %v", err)
				}
				select {
				case <-polled:
				case err := <-errCh:
					t.Fatalf("Watch exited early: %v", err)
				}

				err := <-errCh
				if err == nil {
					t.Fatal("Watch() = nil, want marshal error")
				}
				frames := rec.Frames()
				if len(frames) != 1 || frames[0] != "{\"ok\":1}\n" {
					t.Errorf("frames = %#v, want only first valid frame", frames)
				}
			})
		}
	})

	t.Run("write_error_propagates_immediately", func(t *testing.T) {
		t.Parallel()
		wantErr := errors.New("disk full")
		w := output.NewWriter(output.Config{JSON: true, Out: errWriter{err: wantErr}})

		calls := 0
		err := w.Watch(context.Background(), output.WatchConfig{Ticks: make(chan time.Time)}, func(context.Context) (output.WatchFrame, bool, error) {
			calls++
			return output.WatchFrame{Data: map[string]int{"n": calls}}, false, nil
		})
		if !errors.Is(err, wantErr) {
			t.Errorf("Watch() err = %v, want %v", err, wantErr)
		}
		if calls != 1 {
			t.Errorf("fn called %d times, want 1", calls)
		}
	})

	t.Run("closed_ticks_channel_exits_cleanly", func(t *testing.T) {
		t.Parallel()
		ticks := make(chan time.Time)
		close(ticks)

		rec := &frameRecorder{}
		w := output.NewWriter(output.Config{JSON: true, Out: rec})
		err := w.Watch(context.Background(), output.WatchConfig{Ticks: ticks}, func(context.Context) (output.WatchFrame, bool, error) {
			return output.WatchFrame{Data: map[string]string{"once": "yes"}}, false, nil
		})
		if err != nil {
			t.Errorf("Watch(closed ticks) err = %v, want nil", err)
		}
		if len(rec.Frames()) != 1 {
			t.Errorf("writes = %d, want 1", len(rec.Frames()))
		}
	})

	t.Run("internal_ticker_stops_cleanly", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		rec := &frameRecorder{}
		w := output.NewWriter(output.Config{JSON: true, Out: rec})
		polls := 0
		err := w.Watch(ctx, output.WatchConfig{Interval: time.Millisecond}, func(context.Context) (output.WatchFrame, bool, error) {
			polls++
			return output.WatchFrame{Data: map[string]int{"tick": polls}}, polls >= 2, nil
		})
		if err != nil {
			t.Fatalf("Watch(internal ticker) err = %v, want nil", err)
		}
		frames := rec.Frames()
		if len(frames) != 2 {
			t.Fatalf("writes = %d, want 2", len(frames))
		}
		for i, raw := range frames {
			var decoded map[string]int
			if err := json.Unmarshal([]byte(raw), &decoded); err != nil {
				t.Errorf("frame %d invalid JSON %q: %v", i, raw, err)
			}
		}
	})
}

func TestWatch_Human(t *testing.T) {
	t.Parallel()

	t.Run("non_tty_skips_nil_and_empty_reports_with_newline_separation", func(t *testing.T) {
		t.Parallel()
		f1 := &tui.Report{Header: tui.Header{Title: "Frame 1", Width: 10}}
		f2 := &tui.Report{Header: tui.Header{Title: "Frame 2", Width: 10}}

		rec := &frameRecorder{}
		w := output.NewWriter(output.Config{
			JSON: false,
			Out:  rec,
			TUI:  &tui.Options{Interactive: false},
		})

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
				switch cur {
				case 0:
					return output.WatchFrame{RenderHuman: nil}, false, nil
				case 1:
					return output.WatchFrame{RenderHuman: func() *tui.Report { return &tui.Report{} }}, false, nil
				case 2:
					return output.WatchFrame{RenderHuman: func() *tui.Report { return f1 }}, false, nil
				default:
					return output.WatchFrame{RenderHuman: func() *tui.Report { return f2 }}, true, nil
				}
			})
		}()

		for i := 0; i < 4; i++ {
			select {
			case <-polled:
			case err := <-errCh:
				t.Fatalf("Watch exited early: %v", err)
			}
			if i < 3 {
				select {
				case ticks <- time.Now():
				case err := <-errCh:
					t.Fatalf("Watch exited early: %v", err)
				}
			}
		}
		if err := <-errCh; err != nil {
			t.Fatalf("Watch() err = %v, want nil", err)
		}

		frames := rec.Frames()
		if len(frames) != 2 {
			t.Fatalf("write count = %d, want 2", len(frames))
		}
		assertNoANSI(t, rec.String())
		if diff := cmp.Diff(f1.String(tui.Options{}), frames[0]); diff != "" {
			t.Errorf("frame 0 mismatch (-want +got):\n%s", diff)
		}
		if diff := cmp.Diff("\n"+f2.String(tui.Options{}), frames[1]); diff != "" {
			t.Errorf("frame 1 mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("interactive_redraws_use_cursor_up_escapes", func(t *testing.T) {
		t.Parallel()
		f1 := &tui.Report{Header: tui.Header{Title: "Step 1", Width: 12}}
		f2 := &tui.Report{Header: tui.Header{Title: "Step 2", Width: 12}}

		rec := &frameRecorder{}
		w := output.NewWriter(output.Config{
			JSON: false,
			Out:  rec,
			TUI:  &tui.Options{Interactive: true},
		})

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
				if cur == 0 {
					return output.WatchFrame{RenderHuman: func() *tui.Report { return f1 }}, false, nil
				}
				return output.WatchFrame{RenderHuman: func() *tui.Report { return f2 }}, true, nil
			})
		}()

		select {
		case <-polled:
		case err := <-errCh:
			t.Fatalf("Watch exited early: %v", err)
		}
		select {
		case ticks <- time.Now():
		case err := <-errCh:
			t.Fatalf("Watch exited early: %v", err)
		}
		select {
		case <-polled:
		case err := <-errCh:
			t.Fatalf("Watch exited early: %v", err)
		}
		if err := <-errCh; err != nil {
			t.Fatalf("Watch() err = %v, want nil", err)
		}

		frames := rec.Frames()
		if len(frames) != 2 {
			t.Fatalf("write count = %d, want 2", len(frames))
		}
		f1Str := f1.String(tui.Options{Interactive: true})
		f2Str := f2.String(tui.Options{Interactive: true})
		if diff := cmp.Diff(f1Str, frames[0]); diff != "" {
			t.Errorf("frame 0 mismatch (-want +got):\n%s", diff)
		}
		wantRedraw := fmt.Sprintf("\x1b[%dA\r\x1b[J%s", strings.Count(f1Str, "\n"), f2Str)
		if diff := cmp.Diff(wantRedraw, frames[1]); diff != "" {
			t.Errorf("frame 1 redraw mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("error_skips_render_human_and_propagates", func(t *testing.T) {
		t.Parallel()
		rec := &frameRecorder{}
		w := output.NewWriter(output.Config{JSON: false, Out: rec, TUI: &tui.Options{}})
		sentinel := errors.New("human poll failed")

		err := w.Watch(context.Background(), output.WatchConfig{Ticks: make(chan time.Time)}, func(context.Context) (output.WatchFrame, bool, error) {
			return output.WatchFrame{
				RenderHuman: func() *tui.Report {
					t.Fatal("RenderHuman must not be called when fn returns error")
					return nil
				},
			}, true, sentinel
		})
		if !errors.Is(err, sentinel) {
			t.Errorf("Watch() err = %v, want %v", err, sentinel)
		}
		if len(rec.Frames()) != 0 {
			t.Errorf("writes = %d, want 0", len(rec.Frames()))
		}
	})

	t.Run("mid_wait_cancel_exits_nil_and_preserves_frame", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		written := make(chan struct{}, 1)
		rec := &frameRecorder{
			onWrite: func(int) {
				select {
				case written <- struct{}{}:
				default:
				}
			},
		}
		w := output.NewWriter(output.Config{JSON: false, Out: rec, TUI: &tui.Options{}})
		frame0 := &tui.Report{Header: tui.Header{Title: "Visible", Width: 10}}

		errCh := make(chan error, 1)
		go func() {
			errCh <- w.Watch(ctx, output.WatchConfig{Ticks: make(chan time.Time)}, func(context.Context) (output.WatchFrame, bool, error) {
				return output.WatchFrame{RenderHuman: func() *tui.Report { return frame0 }}, false, nil
			})
		}()

		select {
		case <-written:
		case err := <-errCh:
			t.Fatalf("Watch exited early before writing frame: %v", err)
		}
		cancel()

		if err := <-errCh; err != nil {
			t.Fatalf("Watch() err = %v, want nil", err)
		}
		if len(rec.Frames()) != 1 {
			t.Fatalf("writes = %d, want 1", len(rec.Frames()))
		}
	})

	t.Run("write_error_propagates", func(t *testing.T) {
		t.Parallel()
		wantErr := errors.New("broken pipe")
		w := output.NewWriter(output.Config{
			JSON: false,
			Out:  errWriter{err: wantErr},
			TUI:  &tui.Options{},
		})
		err := w.Watch(context.Background(), output.WatchConfig{Ticks: make(chan time.Time)}, func(context.Context) (output.WatchFrame, bool, error) {
			return output.WatchFrame{
				RenderHuman: func() *tui.Report {
					return &tui.Report{Header: tui.Header{Title: "Frame", Width: 8}}
				},
			}, false, nil
		})
		if !errors.Is(err, wantErr) {
			t.Errorf("Watch() err = %v, want %v", err, wantErr)
		}
	})
}
