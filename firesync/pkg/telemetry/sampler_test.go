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

package telemetry

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
)

func TestSamplerStartBaselineTicksAndRollingRates(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC)
	clock, counters := newFakeClock(t0), &stubCounters{}
	s, ft := newTestSampler(t, Metadata{PID: 1234, Mode: "live"}, counters.Get, WithSampleInterval(2*time.Second), WithClock(clock.Now))

	preSnap := s.SnapshotNow()
	if preSnap.SchemaVersion != SchemaVersion || preSnap.PID != 1234 || preSnap.Mode != "live" {
		t.Fatalf("pre-Start SnapshotNow metadata = %+v", preSnap)
	}
	if diff := cmp.Diff(ThroughputRates{}, preSnap.Rates); diff != "" {
		t.Fatalf("pre-Start SnapshotNow rates mismatch (-want +got):\n%s", diff)
	}

	counters.Set(RawCounters{Phase: PhaseBackfill})
	s.Start(t.Context())
	if got := ft.waitCreated(t); got != 2*time.Second {
		t.Fatalf("newTicker interval = %v, want 2s", got)
	}

	// Verify baseline was recorded synchronously at t0 before any tick fires.
	clock.Advance(time.Second)
	counters.Set(RawCounters{
		Phase:    PhaseBackfill,
		Backfill: BackfillCounters{TargetDocs: 1000, DocsRead: 10, DocsApplied: 10, BytesRead: 1000},
		CDC:      CDCCounters{EventsRead: 2, EventsApplied: 2, BytesRead: 200},
	})
	wantPreTick := RateWindow{WindowSeconds: 1, BackfillReadDocsPerSec: 10, BackfillAppliedDocsPerSec: 10, BackfillReadBytesPerSec: 1000, CDCReadEventsPerSec: 2, CDCAppliedEventsPerSec: 2, CDCReadBytesPerSec: 200}
	if diff := cmp.Diff(wantPreTick, s.SnapshotNow().Rates.Window10s, approxFloat); diff != "" {
		t.Errorf("pre-tick Window10s mismatch (-want +got):\n%s", diff)
	}

	// Drive 15 ticks: t=1..10s at 10 bf/s (2 cdc/s); t=11..15s at 30 bf/s (6 cdc/s).
	for sec := 1; sec <= 15; sec++ {
		bfDocs, bfBytes, cdcEvents, cdcBytes := int64(sec)*10, int64(sec)*1000, int64(sec)*2, int64(sec)*200
		if sec > 10 {
			bfDocs, bfBytes = 100+int64(sec-10)*30, 10000+int64(sec-10)*3000
			cdcEvents, cdcBytes = 20+int64(sec-10)*6, 2000+int64(sec-10)*600
		}
		step := time.Second
		if sec == 1 {
			step = 0 // clock is already at t0 + 1s from pre-tick check
		}
		fireSamplerTick(t, ft, clock, counters, step, RawCounters{
			Phase:    PhaseStreamingCDC,
			Backfill: BackfillCounters{TargetDocs: 1000, DocsRead: bfDocs, DocsApplied: bfDocs, BytesRead: bfBytes},
			CDC:      CDCCounters{EventsRead: cdcEvents, EventsApplied: cdcEvents, BytesRead: cdcBytes},
		})
	}

	// At t=15s: 10s blends 5s*10 + 5s*30 => 20/s; 60s blends 10s*10 + 5s*30 => 250/15/s.
	wantRates := ThroughputRates{
		Window10s: RateWindow{WindowSeconds: 10, BackfillReadDocsPerSec: 20, BackfillAppliedDocsPerSec: 20, BackfillReadBytesPerSec: 2000, CDCReadEventsPerSec: 4, CDCAppliedEventsPerSec: 4, CDCReadBytesPerSec: 400},
		Window60s: RateWindow{WindowSeconds: 15, BackfillReadDocsPerSec: 250.0 / 15.0, BackfillAppliedDocsPerSec: 250.0 / 15.0, BackfillReadBytesPerSec: 25000.0 / 15.0, CDCReadEventsPerSec: 50.0 / 15.0, CDCAppliedEventsPerSec: 50.0 / 15.0, CDCReadBytesPerSec: 5000.0 / 15.0},
	}
	if diff := cmp.Diff(wantRates, s.SnapshotNow().Rates, approxFloat); diff != "" {
		t.Errorf("t=15s Rates mismatch (-want +got):\n%s", diff)
	}

	s.Stop()
	ft.waitStopped(t)
	if got := ft.stopCalls.Load(); got != 1 {
		t.Fatalf("ticker stop calls = %d, want 1", got)
	}
}

func TestSamplerConcurrentSnapshotNowUnderRace(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC)
	clock, counters := newFakeClock(t0), &stubCounters{}
	meta := Metadata{PID: 99, Mode: "live", DryRun: true}
	s, ft := newTestSampler(t, meta, counters.Get, WithClock(clock.Now))
	s.Start(t.Context())
	ft.waitCreated(t)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 1; i <= 50; i++ {
			d := int64(i * 10)
			counters.Set(RawCounters{
				Phase: PhaseBackfill, DatabasePairs: 2,
				Backfill: BackfillCounters{TargetDocs: 5000, DocsRead: d + 5, DocsApplied: d, DocsFailed: 1, BytesRead: d * 100},
				CDC:      CDCCounters{EventsRead: d / 2, EventsApplied: d / 2, EventsFailed: 2, InFlightEvents: 3},
			})
			select {
			case ft.tickCh <- clock.Advance(time.Second):
			case <-time.After(testSyncTimeout):
				t.Errorf("timed out sending concurrent tick %d", i)
				return
			}
		}
	}()

	for r := 0; r < 8; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				snap := s.SnapshotNow()
				if snap.SchemaVersion != SchemaVersion || snap.PID != meta.PID || !snap.DryRun {
					t.Errorf("unexpected metadata in snapshot: %+v", snap)
				}
				if snap.ErrorsTotal != snap.Backfill.DocsFailed+snap.CDC.EventsFailed {
					t.Errorf("ErrorsTotal=%d mismatch (%d+%d)", snap.ErrorsTotal, snap.Backfill.DocsFailed, snap.CDC.EventsFailed)
				}
				if snap.InFlightDocs != snap.Backfill.InFlightDocs+snap.CDC.InFlightEvents {
					t.Errorf("InFlightDocs=%d mismatch (%d+%d)", snap.InFlightDocs, snap.Backfill.InFlightDocs, snap.CDC.InFlightEvents)
				}
			}
		}()
	}

	wg.Wait()
	s.Stop()
	ft.waitStopped(t)
	if got := ft.stopCalls.Load(); got != 1 {
		t.Fatalf("ticker stop calls = %d, want 1", got)
	}
}

func TestSamplerSnapshotNowSafeAfterStop(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC)
	clock := newFakeClock(t0)
	counters := &stubCounters{rc: RawCounters{Phase: PhaseBackfill, Backfill: BackfillCounters{TargetDocs: 100}}}
	s, ft := newTestSampler(t, Metadata{PID: 77, Mode: "live"}, counters.Get, WithClock(clock.Now))
	s.Start(t.Context())
	ft.waitCreated(t)

	for sec := 1; sec <= 5; sec++ {
		fireSamplerTick(t, ft, clock, counters, time.Second, RawCounters{
			Phase:    PhaseBackfill,
			Backfill: BackfillCounters{TargetDocs: 100, DocsRead: int64(sec * 10), DocsApplied: int64(sec * 10), BytesRead: int64(sec * 1000)},
		})
	}
	s.Stop()
	ft.waitStopped(t)
	if got := ft.stopCalls.Load(); got != 1 {
		t.Fatalf("ticker stop calls = %d, want 1", got)
	}

	clock.Advance(5 * time.Second)
	counters.Set(RawCounters{Phase: PhaseDone, Backfill: BackfillCounters{TargetDocs: 100, DocsRead: 100, DocsApplied: 100, BytesRead: 10000}})

	snap1 := s.SnapshotNow()
	if diff := cmp.Diff(snap1, s.SnapshotNow()); diff != "" {
		t.Errorf("post-Stop SnapshotNow differed across calls (-want +got):\n%s", diff)
	}
	if snap1.Phase != PhaseDone {
		t.Fatalf("post-Stop Phase = %q, want DONE", snap1.Phase)
	}
	if diff := cmp.Diff(float64Ptr(100.0), snap1.Backfill.ProgressPct, approxFloat); diff != "" {
		t.Errorf("post-Stop ProgressPct mismatch (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(float64Ptr(0.0), snap1.Backfill.ETASeconds, approxFloat); diff != "" {
		t.Errorf("post-Stop ETASeconds mismatch (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(10.0, snap1.UptimeSeconds, approxFloat); diff != "" {
		t.Errorf("post-Stop UptimeSeconds mismatch (-want +got):\n%s", diff)
	}
	wantWindow := RateWindow{WindowSeconds: 10, BackfillReadDocsPerSec: 10, BackfillAppliedDocsPerSec: 10, BackfillReadBytesPerSec: 1000}
	if diff := cmp.Diff(wantWindow, snap1.Rates.Window10s, approxFloat); diff != "" {
		t.Errorf("post-Stop Window10s mismatch (-want +got):\n%s", diff)
	}
}

func TestSamplerStartStopRaceDuringInitialCollect(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC)

	t.Run("stop_during_initial_collect_skips_ticker", func(t *testing.T) {
		t.Parallel()
		clock, gate := newFakeClock(t0), newTestGate()
		defer gate.release()
		s, ft := newTestSampler(t, Metadata{PID: 55}, func() RawCounters {
			gate.enterOnce()
			return RawCounters{Phase: PhaseStarting}
		}, WithClock(clock.Now))

		startDone := make(chan struct{})
		go func() { defer close(startDone); s.Start(t.Context()) }()
		gate.waitEntered(t)

		s.mu.Lock()
		stopCh := s.stopCh
		s.mu.Unlock()
		if stopCh == nil {
			t.Fatal("expected stopCh to be initialized before collector ran")
		}

		stopDone := make(chan struct{})
		go func() { defer close(stopDone); s.Stop() }()
		// Ensure Stop() acquired s.mu and closed stopCh before releasing initial collect.
		waitSignal(t, stopCh, "Stop to close stopCh")
		gate.release()
		waitSignal(t, startDone, "Start to exit after Stop")
		waitSignal(t, stopDone, "Stop to return")

		if ft.createCalls.Load() != 0 {
			t.Fatalf("newTicker called %d times when Stop raced initial collect, want 0", ft.createCalls.Load())
		}
		if snap := s.SnapshotNow(); snap.SchemaVersion != SchemaVersion {
			t.Fatalf("SnapshotNow after aborted Start/Stop returned SchemaVersion=%d, want %d", snap.SchemaVersion, SchemaVersion)
		}
	})

	t.Run("concurrent_start_stop_no_ticker_leak", func(t *testing.T) {
		t.Parallel()
		clock := newFakeClock(t0)
		for i := 0; i < 50; i++ {
			iterSampler, ft := newTestSampler(t, Metadata{PID: 56}, func() RawCounters { return RawCounters{Phase: PhaseBackfill} }, WithClock(clock.Now))
			var wg sync.WaitGroup
			wg.Add(2)
			go func() { defer wg.Done(); iterSampler.Start(t.Context()) }()
			go func() { defer wg.Done(); iterSampler.Stop() }()
			wg.Wait()
			if created, stopped := ft.createCalls.Load(), ft.stopCalls.Load(); created != stopped {
				t.Fatalf("iteration %d: created=%d != stopped=%d", i, created, stopped)
			}
		}
	})
}

func TestSamplerLifecycleEdgeCasesAndIdempotency(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC)

	t.Run("nil_and_invalid_options", func(t *testing.T) {
		t.Parallel()
		clock := newFakeClock(t0)
		s, ft := newTestSampler(t, Metadata{PID: 10, Mode: "live"}, nil, nil,
			WithClock(clock.Now), WithSampleInterval(0), WithSampleInterval(-5*time.Second), WithClock(nil),
		)
		s.Start(t.Context())
		if got := ft.waitCreated(t); got != DefaultSampleInterval {
			t.Fatalf("newTicker interval = %v, want %v after invalid options", got, DefaultSampleInterval)
		}
		snap := s.SnapshotNow()
		if !snap.StartedAt.Equal(t0) || snap.Phase != "" || snap.Backfill.DocsRead != 0 {
			t.Fatalf("unexpected nil-collector snapshot: %+v", snap)
		}
	})

	t.Run("stop_before_start_is_noop", func(t *testing.T) {
		t.Parallel()
		var calls atomic.Int64
		s, ft := newTestSampler(t, Metadata{}, func() RawCounters { calls.Add(1); return RawCounters{} }, WithClock(newFakeClock(t0).Now))
		s.Stop()
		s.Start(t.Context())
		if calls.Load() != 0 || ft.createCalls.Load() != 0 {
			t.Fatalf("Start after Stop calls = (collector=%d, ticker=%d), want (0, 0)", calls.Load(), ft.createCalls.Load())
		}
	})

	t.Run("pre_canceled_context_records_baseline_once", func(t *testing.T) {
		t.Parallel()
		var calls atomic.Int64
		s, ft := newTestSampler(t, Metadata{PID: 20}, func() RawCounters { calls.Add(1); return RawCounters{Phase: PhaseStarting} }, WithClock(newFakeClock(t0).Now))
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		s.Start(ctx)
		if calls.Load() != 1 || ft.createCalls.Load() != 0 {
			t.Fatalf("pre-canceled Start calls = (collector=%d, ticker=%d), want (1, 0)", calls.Load(), ft.createCalls.Load())
		}
	})

	t.Run("nil_ctx_idempotent_start_and_concurrent_stop", func(t *testing.T) {
		t.Parallel()
		var calls atomic.Int64
		s, ft := newTestSampler(t, Metadata{PID: 30}, func() RawCounters { calls.Add(1); return RawCounters{Phase: PhaseBackfill} }, WithClock(newFakeClock(t0).Now))
		var nilCtx context.Context
		s.Start(nilCtx)
		s.Start(t.Context()) // second Start must be a no-op
		ft.waitCreated(t)
		if calls.Load() != 1 || ft.createCalls.Load() != 1 {
			t.Fatalf("idempotent Start calls = (collector=%d, ticker=%d), want (1, 1)", calls.Load(), ft.createCalls.Load())
		}
		var stopWG sync.WaitGroup
		for g := 0; g < 10; g++ {
			stopWG.Add(1)
			go func() { defer stopWG.Done(); s.Stop() }()
		}
		stopWG.Wait()
		s.Stop()
		ft.waitStopped(t)
		if ft.stopCalls.Load() != 1 {
			t.Fatalf("concurrent/repeated Stop called ticker stop %d times, want 1", ft.stopCalls.Load())
		}
	})

	t.Run("active_context_cancel_stops_loop", func(t *testing.T) {
		t.Parallel()
		s, ft := newTestSampler(t, Metadata{PID: 40}, func() RawCounters { return RawCounters{Phase: PhaseStreamingCDC} }, WithClock(newFakeClock(t0).Now))
		runCtx, runCancel := context.WithCancel(t.Context())
		s.Start(runCtx)
		ft.waitCreated(t)
		runCancel()
		ft.waitStopped(t)
		s.Stop()
		if ft.stopCalls.Load() != 1 {
			t.Fatalf("ctx cancel + Stop called ticker stop %d times, want 1", ft.stopCalls.Load())
		}
	})
}
