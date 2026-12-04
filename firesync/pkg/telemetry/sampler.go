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
	"time"
)

// DefaultSampleInterval is the default periodic sampling cadence for Sampler.
const DefaultSampleInterval = time.Second

// SamplerOption configures optional Sampler behavior.
type SamplerOption func(*Sampler)

// WithSampleInterval sets the background sampling interval.
// Non-positive durations are ignored.
func WithSampleInterval(d time.Duration) SamplerOption {
	return func(s *Sampler) {
		if d > 0 {
			s.interval = d
		}
	}
}

// WithClock overrides the clock function used by Sampler and its RateTracker.
// Nil clocks are ignored.
func WithClock(clock func() time.Time) SamplerOption {
	return func(s *Sampler) {
		if clock != nil {
			s.clock = clock
		}
	}
}

// Sampler periodically collects RawCounters into a RateTracker and serves
// point-in-time Snapshot values concurrently via SnapshotNow.
type Sampler struct {
	meta      Metadata
	collector func() RawCounters
	interval  time.Duration
	clock     func() time.Time
	newTicker func(time.Duration) (<-chan time.Time, func())

	mu      sync.Mutex
	tracker *RateTracker
	started bool
	stopped bool
	stopCh  chan struct{}
	doneCh  chan struct{}
}

var _ Snapshotter = (*Sampler)(nil)

func defaultNewTicker(d time.Duration) (<-chan time.Time, func()) {
	t := time.NewTicker(d)
	return t.C, t.Stop
}

// NewSampler creates a Sampler with the provided Metadata and RawCounters collector.
// If collector is nil, a zero-value collector is used.
func NewSampler(meta Metadata, collector func() RawCounters, opts ...SamplerOption) *Sampler {
	if collector == nil {
		collector = func() RawCounters { return RawCounters{} }
	}
	s := &Sampler{
		meta:      meta,
		collector: collector,
		interval:  DefaultSampleInterval,
		clock:     time.Now,
		newTicker: defaultNewTicker,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	s.tracker = NewRateTracker(s.clock())
	return s
}

// Start records an initial baseline sample synchronously and launches the
// background sampling loop until Stop is called or ctx is canceled.
// Calling Start more than once or after Stop is a no-op.
func (s *Sampler) Start(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}

	s.mu.Lock()
	if s.started || s.stopped {
		s.mu.Unlock()
		return
	}
	s.started = true
	stopCh := make(chan struct{})
	doneCh := make(chan struct{})
	s.stopCh = stopCh
	s.doneCh = doneCh
	s.mu.Unlock()

	// Never hold s.mu while invoking s.collector to avoid lock-inversion deadlocks.
	raw := s.collector()

	s.mu.Lock()
	s.tracker.Record(s.clock(), raw)
	if s.stopped || ctx.Err() != nil {
		close(doneCh)
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()

	go s.run(ctx, stopCh, doneCh)
}

func (s *Sampler) run(ctx context.Context, stopCh <-chan struct{}, doneCh chan struct{}) {
	defer close(doneCh)

	select {
	case <-ctx.Done():
		return
	case <-stopCh:
		return
	default:
	}

	tickC, stopTicker := s.newTicker(s.interval)
	if stopTicker != nil {
		defer stopTicker()
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-stopCh:
			return
		case <-tickC:
			select {
			case <-ctx.Done():
				return
			case <-stopCh:
				return
			default:
			}
			s.recordOnce()
		}
	}
}

func (s *Sampler) recordOnce() {
	raw := s.collector()
	s.mu.Lock()
	s.tracker.Record(s.clock(), raw)
	s.mu.Unlock()
}

// SnapshotNow collects current raw counters and computes a point-in-time Snapshot
// without mutating RateTracker history. It is safe before Start, concurrently with
// background ticks, and after Stop.
func (s *Sampler) SnapshotNow() Snapshot {
	raw := s.collector()
	s.mu.Lock()
	now := s.clock()
	snap := s.tracker.Compute(now, s.meta, raw)
	s.mu.Unlock()
	return snap
}

// Stop stops the background sampling loop and waits for it to exit.
// Stop is idempotent and safe to call before Start or from multiple goroutines.
func (s *Sampler) Stop() {
	s.mu.Lock()
	wasStopped := s.stopped
	s.stopped = true
	stopCh := s.stopCh
	doneCh := s.doneCh
	s.mu.Unlock()

	if !wasStopped && stopCh != nil {
		close(stopCh)
	}
	if doneCh != nil {
		<-doneCh
	}
}
