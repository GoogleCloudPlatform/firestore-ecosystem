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

	"github.com/google/go-cmp/cmp/cmpopts"
)

const testSyncTimeout = 5 * time.Second

var approxFloat = cmpopts.EquateApprox(1e-12, 1e-9)

func waitSignal(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(testSyncTimeout):
		t.Fatalf("timed out waiting for %s", what)
	}
}

type fakeClock struct {
	mu         sync.Mutex
	now        time.Time
	nextReadCh chan struct{}
}

func newFakeClock(t0 time.Time) *fakeClock { return &fakeClock{now: t0} }

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	now, ch := c.now, c.nextReadCh
	c.nextReadCh = nil
	c.mu.Unlock()
	if ch != nil {
		close(ch)
	}
	return now
}

func (c *fakeClock) Advance(d time.Duration) time.Time {
	c.mu.Lock()
	c.now = c.now.Add(d)
	now := c.now
	c.mu.Unlock()
	return now
}

// armNextRead arms a one-shot channel closed by the next Now() call.
// Callers must ensure no unrelated concurrent clock readers (such as
// Sampler.SnapshotNow) run while armed, or they may consume the signal.
func (c *fakeClock) armNextRead() <-chan struct{} {
	c.mu.Lock()
	ch := make(chan struct{})
	c.nextReadCh = ch
	c.mu.Unlock()
	return ch
}

type fakeTickerController struct {
	tickCh      chan time.Time
	createdCh   chan time.Duration
	stoppedCh   chan struct{}
	createCalls atomic.Int64
	stopCalls   atomic.Int64
}

func newFakeTickerController() *fakeTickerController {
	return &fakeTickerController{
		tickCh:    make(chan time.Time),
		createdCh: make(chan time.Duration, 16),
		stoppedCh: make(chan struct{}, 16),
	}
}

func (ft *fakeTickerController) NewTicker(d time.Duration) (<-chan time.Time, func()) {
	ft.createCalls.Add(1)
	select {
	case ft.createdCh <- d:
	default:
	}
	return ft.tickCh, func() {
		ft.stopCalls.Add(1)
		select {
		case ft.stoppedCh <- struct{}{}:
		default:
		}
	}
}

func (ft *fakeTickerController) waitCreated(t *testing.T) time.Duration {
	t.Helper()
	select {
	case d := <-ft.createdCh:
		return d
	case <-time.After(testSyncTimeout):
		t.Fatal("timed out waiting for fake ticker creation")
		return 0
	}
}

func (ft *fakeTickerController) waitStopped(t *testing.T) {
	t.Helper()
	waitSignal(t, ft.stoppedCh, "fake ticker stop")
}

type stubCounters struct {
	mu sync.Mutex
	rc RawCounters
}

func (sc *stubCounters) Get() RawCounters {
	sc.mu.Lock()
	defer sc.mu.Unlock()
	return sc.rc
}

func (sc *stubCounters) Set(rc RawCounters) { sc.mu.Lock(); sc.rc = rc; sc.mu.Unlock() }

// fireSamplerTick updates counters, advances clock by step, sends one tick on
// the unbuffered ft.tickCh, and waits until Sampler.recordOnce reads s.clock().
//
// Happens-before contract with Sampler.recordOnce(): s.collector() runs outside
// s.mu, then s.clock() executes inside s.mu.Lock() immediately before
// s.tracker.Record(now, raw). Waiting on armNextRead() proves s.mu is held for
// this tick, so any subsequent SnapshotNow() or Stop() serializes on s.mu after
// Record completes, and the unbuffered ft.tickCh prevents overlapping ticks
// before Record finishes and recordOnce returns to the select loop.
//
// Callers must not invoke SnapshotNow() concurrently with fireSamplerTick while
// armNextRead() is armed.
func fireSamplerTick(t *testing.T, ft *fakeTickerController, clock *fakeClock, counters *stubCounters, step time.Duration, rc RawCounters) {
	t.Helper()
	counters.Set(rc)
	now := clock.Advance(step)
	clockRead := clock.armNextRead()
	select {
	case ft.tickCh <- now:
	case <-time.After(testSyncTimeout):
		t.Fatal("timed out sending sampler tick")
	}
	waitSignal(t, clockRead, "sampler tick clock read")
}

type testGate struct {
	once        sync.Once
	releaseOnce sync.Once
	entered     chan struct{}
	released    chan struct{}
}

func newTestGate() *testGate {
	return &testGate{entered: make(chan struct{}), released: make(chan struct{})}
}

func (g *testGate) enterOnce() {
	g.once.Do(func() { close(g.entered); <-g.released })
}

func (g *testGate) waitEntered(t *testing.T) {
	t.Helper()
	waitSignal(t, g.entered, "testGate entry")
}

func (g *testGate) release() {
	g.releaseOnce.Do(func() { close(g.released) })
}

func newTestSampler(t *testing.T, meta Metadata, collector func() RawCounters, opts ...SamplerOption) (*Sampler, *fakeTickerController) {
	t.Helper()
	ft := newFakeTickerController()
	s := NewSampler(meta, collector, opts...)
	s.newTicker = ft.NewTicker
	t.Cleanup(s.Stop)
	return s, ft
}

type stubSnapshotter struct {
	mu         sync.Mutex
	snap       Snapshot
	calls      int
	onSnapshot func(call int, current Snapshot) Snapshot
}

func (s *stubSnapshotter) Set(snap Snapshot) { s.mu.Lock(); s.snap = snap; s.mu.Unlock() }

func (s *stubSnapshotter) Calls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func (s *stubSnapshotter) SnapshotNow() Snapshot {
	s.mu.Lock()
	s.calls++
	call, snap, hook := s.calls, s.snap, s.onSnapshot
	s.mu.Unlock()
	if hook != nil {
		return hook(call, snap)
	}
	return snap
}

func richTestSnapshot() Snapshot {
	t0 := time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC)
	return Snapshot{
		SchemaVersion: SchemaVersion,
		PID:           1234,
		Mode:          "live",
		DryRun:        true,
		Phase:         PhaseStreamingCDC,
		StartedAt:     t0,
		UpdatedAt:     t0.Add(125*time.Second + 500*time.Millisecond),
		UptimeSeconds: 125.5,
		DatabasePairs: 3,
		InFlightDocs:  42,
		DLQCount:      7,
		ErrorsTotal:   11,
		Backfill: BackfillSnapshot{
			TargetDocs:        1000,
			DocsRead:          650,
			DocsApplied:       600,
			DocsFailed:        5,
			DuplicatesSkipped: 15,
			DocsDiscarded:     8,
			BytesRead:         650000,
			BatchesFlushed:    13,
			SequentialRetries: 2,
			InFlightDocs:      25,
			ProgressPct:       float64Ptr(62.5),
			ETASeconds:        float64Ptr(123.5),
		},
		CDC: CDCSnapshot{
			EventsRead:         500,
			EventsReceived:     495,
			EventsApplied:      470,
			EventsFailed:       6,
			DuplicatesSkipped:  2,
			UpdatedThenDeleted: 3,
			BytesRead:          250000,
			BatchesFlushed:     40,
			SequentialRetries:  4,
			InFlightEvents:     17,
			Lag: CDCLagSnapshot{
				WindowSeconds:         10.0,
				Samples:               98,
				EventToReadMs:         125.0,
				ReadToWorkerReceiveMs: 12.5,
				ReceiveToApplyMs:      37.5,
				EndToEndMs:            175.0,
				EndToEndWithRetryMs:   210.0,
			},
		},
		Rates: ThroughputRates{
			Window10s: RateWindow{
				WindowSeconds:             10.0,
				BackfillReadDocsPerSec:    30.5,
				BackfillAppliedDocsPerSec: 29.5,
				BackfillReadBytesPerSec:   30500.0,
				CDCReadEventsPerSec:       12.25,
				CDCAppliedEventsPerSec:    11.75,
				CDCReadBytesPerSec:        6125.0,
			},
			Window60s: RateWindow{
				WindowSeconds:             60.0,
				BackfillReadDocsPerSec:    20.25,
				BackfillAppliedDocsPerSec: 19.75,
				BackfillReadBytesPerSec:   20250.0,
				CDCReadEventsPerSec:       8.5,
				CDCAppliedEventsPerSec:    8.25,
				CDCReadBytesPerSec:        4250.0,
			},
		},
	}
}

func newTestFileExporter(t *testing.T, path string, src Snapshotter, opts ...FileExporterOption) (*FileExporter, *fakeTickerController) {
	t.Helper()
	ft := newFakeTickerController()
	exp, err := NewFileExporter(path, src, opts...)
	if err != nil {
		t.Fatalf("NewFileExporter(%q) error = %v", path, err)
	}
	exp.newTicker = ft.NewTicker
	t.Cleanup(func() { _ = exp.StopAndFlush() })
	return exp, ft
}

func startTestHTTPServer(t *testing.T, src Snapshotter) (*HTTPServer, string) {
	t.Helper()
	srv, err := NewHTTPServer("127.0.0.1:0", src)
	if err != nil {
		t.Fatalf("NewHTTPServer() error = %v", err)
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("HTTPServer.Start() error = %v", err)
	}
	t.Cleanup(func() {
		if err := srv.Shutdown(context.Background()); err != nil {
			t.Errorf("HTTPServer.Shutdown() error = %v", err)
		}
	})
	return srv, "http://" + srv.Addr()
}
