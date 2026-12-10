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
	"cmp"
	"slices"
	"sync"
)

// PairCounters holds point-in-time raw metrics contributed by a single
// (pairIndex, phase) counter source.
type PairCounters struct {
	Backfill      BackfillCounters
	CDC           CDCCounters
	DLQCount      int64
	DLQByCategory DLQCategoryCounts
	DLQRetry      *DLQRetryCounters
	Lag           LagAccumulators
}

// PairCounterSource produces point-in-time PairCounters on demand.
// Implementations must be safe for concurrent calls by CollectRawCounters.
type PairCounterSource interface {
	CollectPairCounters() PairCounters
}

// PairCounterFunc adapts a function to PairCounterSource.
// Calling CollectPairCounters on a nil PairCounterFunc returns zero PairCounters.
type PairCounterFunc func() PairCounters

// CollectPairCounters invokes f, or returns zero PairCounters if f is nil.
func (f PairCounterFunc) CollectPairCounters() PairCounters {
	if f == nil {
		return PairCounters{}
	}
	return f()
}

// Reporter tracks the run-level lifecycle phase and aggregates raw counters
// across database pairs for Sampler consumption.
type Reporter interface {
	SetPhase(phase Phase)
	RegisterPairSource(pairIndex int, phase Phase, source PairCounterSource)
	ClearPairSources(pairIndex int)
	MarkDraining()
	RecordFailure()
	FinalizePhase(candidate Phase) Phase
	Phase() Phase
	CollectRawCounters() RawCounters
}

// NoopReporter is a stateless Reporter implementation that ignores all mutators.
// Value-receiver methods ensure both NoopReporter{} and &NoopReporter{} satisfy Reporter.
type NoopReporter struct{}

func (NoopReporter) SetPhase(Phase)                                   {}
func (NoopReporter) RegisterPairSource(int, Phase, PairCounterSource) {}
func (NoopReporter) ClearPairSources(int)                             {}
func (NoopReporter) MarkDraining()                                    {}
func (NoopReporter) RecordFailure()                                   {}
func (NoopReporter) FinalizePhase(candidate Phase) Phase {
	return resolveTerminalPhase(false, candidate)
}
func (NoopReporter) Phase() Phase                    { return PhaseStarting }
func (NoopReporter) CollectRawCounters() RawCounters { return RawCounters{Phase: PhaseStarting} }

type pairSourceKey struct {
	pairIndex int
	phase     Phase
}

type pairSourceEntry struct {
	pairIndex int
	phase     Phase
	source    PairCounterSource
}

// RunTracker is a thread-safe Reporter implementation for multi-pair pipelines.
// Both *RunTracker returned by NewRunTracker and zero-value &RunTracker{} are ready to use.
// Calling methods on a nil *RunTracker is safe.
type RunTracker struct {
	mu        sync.Mutex
	phase     Phase
	draining  bool
	hadError  bool
	finalized bool
	pairCount int
	sources   map[pairSourceKey]PairCounterSource
}

var (
	_ PairCounterSource = PairCounterFunc(nil)
	_ Reporter          = NoopReporter{}
	_ Reporter          = (*RunTracker)(nil)
)

// NewRunTracker initializes a RunTracker configured for pairCount pairs in PhaseStarting.
// Negative pairCount values are clamped to 0.
func NewRunTracker(pairCount int) *RunTracker {
	if pairCount < 0 {
		pairCount = 0
	}
	return &RunTracker{
		phase:     PhaseStarting,
		pairCount: pairCount,
		sources:   make(map[pairSourceKey]PairCounterSource),
	}
}

func (t *RunTracker) ensureInitLocked() {
	if t.phase == "" {
		t.phase = PhaseStarting
	}
	if t.sources == nil {
		t.sources = make(map[pairSourceKey]PairCounterSource)
	}
}

func resolveTerminalPhase(hadError bool, candidate Phase) Phase {
	if hadError || candidate == PhaseFailed {
		return PhaseFailed
	}
	if candidate == PhaseInterrupted {
		return PhaseInterrupted
	}
	return PhaseDone
}

// SetPhase records the current live operational phase of the run, allowing both
// forward progression and backward transitions (such as recovery epoch rollovers).
// Empty, overlay (DRAINING), and terminal (DONE, INTERRUPTED, FAILED) phases are
// ignored so draining, failure, and terminal locking remain owned exclusively by
// MarkDraining, RecordFailure, and FinalizePhase. Calls after FinalizePhase are no-ops.
func (t *RunTracker) SetPhase(phase Phase) {
	if t == nil || phase == "" {
		return
	}
	switch phase {
	case PhaseDraining, PhaseDone, PhaseInterrupted, PhaseFailed:
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.ensureInitLocked()
	if t.finalized {
		return
	}
	t.phase = phase
}

// RegisterPairSource registers or replaces the counter source for (pairIndex, phase).
// Passing a nil source unregisters the slot.
func (t *RunTracker) RegisterPairSource(pairIndex int, phase Phase, source PairCounterSource) {
	if t == nil || pairIndex < 0 || phase == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.ensureInitLocked()
	if t.finalized {
		return
	}
	key := pairSourceKey{pairIndex: pairIndex, phase: phase}
	if source == nil {
		delete(t.sources, key)
		return
	}
	t.sources[key] = source
}

// ClearPairSources removes all registered counter sources for pairIndex.
func (t *RunTracker) ClearPairSources(pairIndex int) {
	if t == nil || pairIndex < 0 {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.ensureInitLocked()
	if t.finalized {
		return
	}
	for key := range t.sources {
		if key.pairIndex == pairIndex {
			delete(t.sources, key)
		}
	}
}

// MarkDraining transitions live phase reporting to PhaseDraining unless a failure
// was already recorded or the tracker has been finalized.
func (t *RunTracker) MarkDraining() {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.ensureInitLocked()
	if t.finalized {
		return
	}
	t.draining = true
}

// RecordFailure marks the run as failed so live phase reporting returns PhaseFailed
// and FinalizePhase preserves PhaseFailed precedence.
func (t *RunTracker) RecordFailure() {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.ensureInitLocked()
	if t.finalized {
		return
	}
	t.hadError = true
}

// FinalizePhase locks and returns the absorbing terminal phase using
// FAILED > INTERRUPTED > DONE precedence. Subsequent calls and mutators are no-ops.
func (t *RunTracker) FinalizePhase(candidate Phase) Phase {
	if t == nil {
		return resolveTerminalPhase(false, candidate)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.ensureInitLocked()
	if t.finalized {
		return t.phase
	}
	t.phase = resolveTerminalPhase(t.hadError, candidate)
	t.finalized = true
	return t.phase
}

func (t *RunTracker) effectivePhaseLocked() Phase {
	if !t.finalized {
		if t.hadError {
			return PhaseFailed
		}
		if t.draining {
			return PhaseDraining
		}
	}
	if t.phase == "" {
		return PhaseStarting
	}
	return t.phase
}

// Phase returns the effective lifecycle phase of the run.
func (t *RunTracker) Phase() Phase {
	if t == nil {
		return PhaseStarting
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.effectivePhaseLocked()
}

func (t *RunTracker) distinctPairCountLocked() int {
	seen := make(map[int]struct{}, len(t.sources))
	for key := range t.sources {
		seen[key.pairIndex] = struct{}{}
	}
	return max(t.pairCount, len(seen))
}

// CollectRawCounters snapshots registered sources under lock, then invokes each
// source outside the lock in deterministic (pairIndex, phase) order and sums counters.
func (t *RunTracker) CollectRawCounters() RawCounters {
	if t == nil {
		return RawCounters{Phase: PhaseStarting}
	}

	t.mu.Lock()
	phase := t.effectivePhaseLocked()
	pairCount := t.distinctPairCountLocked()
	entries := make([]pairSourceEntry, 0, len(t.sources))
	for key, source := range t.sources {
		entries = append(entries, pairSourceEntry{
			pairIndex: key.pairIndex,
			phase:     key.phase,
			source:    source,
		})
	}
	t.mu.Unlock()

	slices.SortFunc(entries, func(a, b pairSourceEntry) int {
		if c := cmp.Compare(a.pairIndex, b.pairIndex); c != 0 {
			return c
		}
		return cmp.Compare(a.phase, b.phase)
	})

	raw := RawCounters{
		Phase:         phase,
		DatabasePairs: pairCount,
	}
	for _, entry := range entries {
		pc := entry.source.CollectPairCounters()
		raw.Backfill.TargetDocs += pc.Backfill.TargetDocs
		raw.Backfill.DocsRead += pc.Backfill.DocsRead
		raw.Backfill.DocsApplied += pc.Backfill.DocsApplied
		raw.Backfill.DocsFailed += pc.Backfill.DocsFailed
		raw.Backfill.DuplicatesSkipped += pc.Backfill.DuplicatesSkipped
		raw.Backfill.DocsDiscarded += pc.Backfill.DocsDiscarded
		raw.Backfill.BytesRead += pc.Backfill.BytesRead
		raw.Backfill.BatchesFlushed += pc.Backfill.BatchesFlushed
		raw.Backfill.SequentialRetries += pc.Backfill.SequentialRetries

		raw.CDC.EventsRead += pc.CDC.EventsRead
		raw.CDC.EventsReceived += pc.CDC.EventsReceived
		raw.CDC.EventsApplied += pc.CDC.EventsApplied
		raw.CDC.EventsFailed += pc.CDC.EventsFailed
		raw.CDC.DuplicatesSkipped += pc.CDC.DuplicatesSkipped
		raw.CDC.UpdatedThenDeleted += pc.CDC.UpdatedThenDeleted
		raw.CDC.BytesRead += pc.CDC.BytesRead
		raw.CDC.BatchesFlushed += pc.CDC.BatchesFlushed
		raw.CDC.SequentialRetries += pc.CDC.SequentialRetries
		raw.CDC.InFlightEvents += pc.CDC.InFlightEvents

		raw.DLQCount += pc.DLQCount
		raw.DLQByCategory.Transient += pc.DLQByCategory.Transient
		raw.DLQByCategory.Permanent += pc.DLQByCategory.Permanent
		raw.DLQByCategory.Unknown += pc.DLQByCategory.Unknown
		raw.Lag = raw.Lag.Add(pc.Lag)

		if pc.DLQRetry != nil {
			if raw.DLQRetry == nil {
				raw.DLQRetry = &DLQRetryCounters{}
			}
			raw.DLQRetry.RecordsTotal += pc.DLQRetry.RecordsTotal
			raw.DLQRetry.RecordsAttempted += pc.DLQRetry.RecordsAttempted
			raw.DLQRetry.RecordsSucceeded += pc.DLQRetry.RecordsSucceeded
			raw.DLQRetry.RecordsFailed += pc.DLQRetry.RecordsFailed
			raw.DLQRetry.RecordsRemaining += pc.DLQRetry.RecordsRemaining
			raw.DLQRetry.RecordsSkipped += pc.DLQRetry.RecordsSkipped
			raw.DLQRetry.TargetPhase = mergeRetryMetadata(raw.DLQRetry.TargetPhase, pc.DLQRetry.TargetPhase)
			raw.DLQRetry.ErrorCategoryFilter = mergeRetryMetadata(raw.DLQRetry.ErrorCategoryFilter, pc.DLQRetry.ErrorCategoryFilter)
		}
	}
	return raw
}

func mergeRetryMetadata(cur, next string) string {
	if next == "" {
		return cur
	}
	if cur == "" || cur == next {
		return next
	}
	return "mixed"
}
