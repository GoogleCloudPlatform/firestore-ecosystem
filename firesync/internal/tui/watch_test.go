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
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/tui"
	"github.com/google/go-cmp/cmp"
)

func TestWatch_InteractiveNilEmptyFirstFrameAndShrinking(t *testing.T) {
	t.Parallel()

	tall := &tui.Report{
		Header: tui.Header{Title: "Job", Width: 20},
		Sections: []tui.Section{{
			Heading: "Details",
			Blocks: []tui.Block{
				tui.KVList{
					tui.KV("State", "running"),
					tui.KV("Worker", "w-1"),
				},
			},
		}},
	}
	short := &tui.Report{
		Header: tui.Header{Title: "Job", Width: 20},
	}

	tallStr := tall.String(tui.Options{Interactive: true})
	shortStr := short.String(tui.Options{Interactive: true})

	rec := &frameRecorder{}
	ticks := make(chan time.Time)
	polled := make(chan int, 4)
	step := 0

	errCh := make(chan error, 1)
	go func() {
		errCh <- tui.Watch(context.Background(), rec, tui.WatchConfig{
			Options: tui.Options{Interactive: true},
			Ticks:   ticks,
		}, func(context.Context) (*tui.Report, bool, error) {
			cur := step
			step++
			polled <- cur
			switch cur {
			case 0:
				return nil, false, nil
			case 1:
				return &tui.Report{}, false, nil
			case 2:
				return tall, false, nil
			default:
				return short, true, nil
			}
		})
	}()

	for i := 0; i < 4; i++ {
		<-polled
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

	writes := rec.Frames()
	if len(writes) != 2 {
		t.Fatalf("write count = %d, want 2 (nil/empty frames skipped)", len(writes))
	}
	if diff := cmp.Diff(tallStr, writes[0]); diff != "" {
		t.Errorf("first rendered write mismatch (-want +got):\n%s", diff)
	}
	if strings.Contains(writes[0], "\x1b[") {
		t.Errorf("first rendered write must not contain cursor-up escape: %q", writes[0])
	}

	wantRedraw := "\x1b[5A\r\x1b[J" + shortStr
	if diff := cmp.Diff(wantRedraw, writes[1]); diff != "" {
		t.Errorf("shrinking redraw write mismatch (-want +got):\n%s", diff)
	}
}

func TestWatch_MidStreamNilAndEmptyFramesPreservePrevLines(t *testing.T) {
	t.Parallel()

	first := &tui.Report{
		Header: tui.Header{Title: "Sync", Width: 16},
		Sections: []tui.Section{{
			Blocks: []tui.Block{
				tui.KVList{tui.KV("Stage", "backfill")},
			},
		}},
	}
	second := &tui.Report{
		Header: tui.Header{Title: "Sync", Width: 16},
		Sections: []tui.Section{{
			Blocks: []tui.Block{
				tui.KVList{tui.KV("Stage", "cdc")},
			},
		}},
	}

	firstStr := first.String(tui.Options{Interactive: true})
	secondStr := second.String(tui.Options{Interactive: true})

	rec := &frameRecorder{}
	ticks := make(chan time.Time)
	polled := make(chan int, 4)
	step := 0

	errCh := make(chan error, 1)
	go func() {
		errCh <- tui.Watch(context.Background(), rec, tui.WatchConfig{
			Options: tui.Options{Interactive: true},
			Ticks:   ticks,
		}, func(context.Context) (*tui.Report, bool, error) {
			cur := step
			step++
			polled <- cur
			switch cur {
			case 0:
				return first, false, nil
			case 1:
				return nil, false, nil
			case 2:
				return &tui.Report{}, false, nil
			default:
				return second, true, nil
			}
		})
	}()

	for i := 0; i < 4; i++ {
		<-polled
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

	writes := rec.Frames()
	if len(writes) != 2 {
		t.Fatalf("write count = %d, want 2 (mid-stream nil/empty frames skipped)", len(writes))
	}
	if diff := cmp.Diff(firstStr, writes[0]); diff != "" {
		t.Errorf("first write mismatch (-want +got):\n%s", diff)
	}
	// firstStr has 3 lines (Title, divider, 1 KV row), preserved across skipped nil/empty frames.
	wantSecond := "\x1b[3A\r\x1b[J" + secondStr
	if diff := cmp.Diff(wantSecond, writes[1]); diff != "" {
		t.Errorf("second write mismatch (-want +got):\n%s", diff)
	}
}

func TestWatch_NonTTYEmptyFirstFrameAndSeparation(t *testing.T) {
	t.Parallel()

	frame1 := &tui.Report{Header: tui.Header{Title: "Frame 1", Width: 10}}
	frame2 := &tui.Report{Header: tui.Header{Title: "Frame 2", Width: 10}}

	rec := &frameRecorder{}
	ticks := make(chan time.Time)
	polled := make(chan int, 4)
	step := 0

	errCh := make(chan error, 1)
	go func() {
		errCh <- tui.Watch(context.Background(), rec, tui.WatchConfig{
			Options: tui.Options{Interactive: false},
			Ticks:   ticks,
		}, func(context.Context) (*tui.Report, bool, error) {
			cur := step
			step++
			polled <- cur
			switch cur {
			case 0:
				return nil, false, nil
			case 1:
				return &tui.Report{}, false, nil
			case 2:
				return frame1, false, nil
			default:
				return frame2, true, nil
			}
		})
	}()

	for i := 0; i < 4; i++ {
		<-polled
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

	writes := rec.Frames()
	if len(writes) != 2 {
		t.Fatalf("write count = %d, want 2", len(writes))
	}
	if strings.Contains(rec.String(), "\x1b[") {
		t.Errorf("non-TTY Watch output must not contain ANSI escapes: %q", rec.String())
	}
	if diff := cmp.Diff(frame1.String(tui.Options{}), writes[0]); diff != "" {
		t.Errorf("first frame mismatch (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff("\n"+frame2.String(tui.Options{}), writes[1]); diff != "" {
		t.Errorf("second frame mismatch (-want +got):\n%s", diff)
	}
}

func TestWatch_Cancellation(t *testing.T) {
	t.Parallel()

	t.Run("pre_canceled_context", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		rec := &frameRecorder{}
		calls := 0
		err := tui.Watch(ctx, rec, tui.WatchConfig{Ticks: make(chan time.Time)}, func(context.Context) (*tui.Report, bool, error) {
			calls++
			return &tui.Report{Header: tui.Header{Title: "Never"}}, false, nil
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

	t.Run("mid_wait_cancel_preserves_last_frame", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		frame0 := &tui.Report{Header: tui.Header{Title: "Visible", Width: 12}}
		written := make(chan struct{}, 1)
		rec := &frameRecorder{
			onWrite: func(int) {
				select {
				case written <- struct{}{}:
				default:
				}
			},
		}

		errCh := make(chan error, 1)
		go func() {
			errCh <- tui.Watch(ctx, rec, tui.WatchConfig{
				Options: tui.Options{Interactive: true},
				Ticks:   make(chan time.Time),
			}, func(context.Context) (*tui.Report, bool, error) {
				return frame0, false, nil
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
		writes := rec.Frames()
		if len(writes) != 1 {
			t.Fatalf("writes = %d, want 1", len(writes))
		}
		if diff := cmp.Diff(frame0.String(tui.Options{Interactive: true}), writes[0]); diff != "" {
			t.Errorf("preserved frame mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("wrapped_context_canceled_from_callback", func(t *testing.T) {
		t.Parallel()
		rec := &frameRecorder{}
		err := tui.Watch(context.Background(), rec, tui.WatchConfig{
			Ticks: make(chan time.Time),
		}, func(context.Context) (*tui.Report, bool, error) {
			return &tui.Report{Header: tui.Header{Title: "Ignored"}}, true, fmt.Errorf("aborted: %w", context.Canceled)
		})
		if err != nil {
			t.Errorf("Watch() err = %v, want nil on wrapped context.Canceled", err)
		}
		if len(rec.Frames()) != 0 {
			t.Errorf("writes = %d, want 0 when callback errors", len(rec.Frames()))
		}
	})
}

func TestWatch_ErrorPrecedenceAndGuards(t *testing.T) {
	t.Parallel()

	t.Run("nil_callback_returns_ErrNilWatchFunc", func(t *testing.T) {
		t.Parallel()
		err := tui.Watch(context.Background(), &frameRecorder{}, tui.WatchConfig{}, nil)
		if !errors.Is(err, tui.ErrNilWatchFunc) {
			t.Errorf("Watch(nil fn) err = %v, want ErrNilWatchFunc", err)
		}
	})

	t.Run("error_wins_over_non_nil_report_and_done", func(t *testing.T) {
		t.Parallel()
		rec := &frameRecorder{}
		sentinel := errors.New("poll failed")
		err := tui.Watch(context.Background(), rec, tui.WatchConfig{
			Ticks: make(chan time.Time),
		}, func(context.Context) (*tui.Report, bool, error) {
			return &tui.Report{Header: tui.Header{Title: "Should Not Write"}}, true, sentinel
		})
		if !errors.Is(err, sentinel) {
			t.Errorf("Watch() err = %v, want %v", err, sentinel)
		}
		if len(rec.Frames()) != 0 {
			t.Errorf("writes = %d, want 0 when err != nil", len(rec.Frames()))
		}
	})

	t.Run("deadline_exceeded_propagates", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
		defer cancel()

		err := tui.Watch(ctx, &frameRecorder{}, tui.WatchConfig{Ticks: make(chan time.Time)}, func(context.Context) (*tui.Report, bool, error) {
			return nil, false, nil
		})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Watch(expired ctx) err = %v, want context.DeadlineExceeded", err)
		}

		errFromFn := tui.Watch(context.Background(), &frameRecorder{}, tui.WatchConfig{Ticks: make(chan time.Time)}, func(context.Context) (*tui.Report, bool, error) {
			return nil, false, context.DeadlineExceeded
		})
		if !errors.Is(errFromFn, context.DeadlineExceeded) {
			t.Errorf("Watch(fn deadline exceeded) err = %v, want context.DeadlineExceeded", errFromFn)
		}
	})

	t.Run("write_error_propagates_immediately", func(t *testing.T) {
		t.Parallel()
		wantErr := errors.New("disk full")
		calls := 0
		err := tui.Watch(context.Background(), errWriter{err: wantErr}, tui.WatchConfig{
			Ticks: make(chan time.Time),
		}, func(context.Context) (*tui.Report, bool, error) {
			calls++
			return &tui.Report{Header: tui.Header{Title: "Frame"}}, false, nil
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
		err := tui.Watch(context.Background(), rec, tui.WatchConfig{Ticks: ticks}, func(context.Context) (*tui.Report, bool, error) {
			return &tui.Report{Header: tui.Header{Title: "Once", Width: 8}}, false, nil
		})
		if err != nil {
			t.Errorf("Watch(closed ticks) err = %v, want nil", err)
		}
		if len(rec.Frames()) != 1 {
			t.Errorf("writes = %d, want 1", len(rec.Frames()))
		}
	})

	t.Run("nil_ctx_and_nil_writer_default_safely", func(t *testing.T) {
		t.Parallel()
		//lint:ignore SA1012 intentionally verifying Watch nil-context fallback contract.
		err := tui.Watch(nil, nil, tui.WatchConfig{}, func(ctx context.Context) (*tui.Report, bool, error) {
			if ctx == nil {
				t.Error("callback received nil ctx, want non-nil default")
			}
			return &tui.Report{Header: tui.Header{Title: "Discarded", Width: 10}}, true, nil
		})
		if err != nil {
			t.Errorf("Watch(nil, nil) err = %v, want nil", err)
		}
	})

	t.Run("internal_ticker_stops_cleanly", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		rec := &frameRecorder{}
		polls := 0
		err := tui.Watch(ctx, rec, tui.WatchConfig{
			Interval: time.Millisecond,
		}, func(context.Context) (*tui.Report, bool, error) {
			polls++
			return &tui.Report{Header: tui.Header{Title: fmt.Sprintf("Tick %d", polls), Width: 10}}, polls >= 2, nil
		})
		if err != nil {
			t.Fatalf("Watch(internal ticker) err = %v, want nil", err)
		}
		if len(rec.Frames()) != 2 {
			t.Errorf("writes = %d, want 2", len(rec.Frames()))
		}
	})
}
