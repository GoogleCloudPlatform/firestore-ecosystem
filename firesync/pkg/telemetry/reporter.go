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

// Reporter tracks run- and pair-level lifecycle phases and aggregates raw
// counters across database pairs for Sampler consumption.
type Reporter interface {
	SetRunPhase(phase Phase)
	SetPairPhase(pairIndex int, phase Phase)
	ResetPairPhase(pairIndex int, phase Phase)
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

func (NoopReporter) SetRunPhase(Phase)                                {}
func (NoopReporter) SetPairPhase(int, Phase)                          {}
func (NoopReporter) ResetPairPhase(int, Phase)                        {}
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
	mu         sync.Mutex
	phase      Phase
	draining   bool
	hadError   bool
	finalized  bool
	pairCount  int
	pairPhases map[int]Phase
	sources    map[pairSourceKey]PairCounterSource
}

var (
	_ PairCounterSource = PairCounterFunc(nil)
	_ Reporter          = NoopReporter{}
	_ Reporter          = (*RunTracker)(nil)
)

// NewRunTracker initializes a RunTracker seeded with pairCount pairs in PhaseStarting.
// Negative pairCount values are clamped to 0.
func NewRunTracker(pairCount int) *RunTracker {
	if pairCount < 0 {
		pairCount = 0
	}
	pairPhases := make(map[int]Phase, pairCount)
	for i := range pairCount {
		pairPhases[i] = PhaseStarting
	}
	return &RunTracker{
		phase:      PhaseStarting,
		pairCount:  pairCount,
		pairPhases: pairPhases,
		sources:    make(map[pairSourceKey]PairCounterSource),
	}
}

func (t *RunTracker) ensureInitLocked() {
	if t.phase == "" {
		t.phase = PhaseStarting
	}
	if t.pairPhases == nil {
		t.pairPhases = make(map[int]Phase)
	}
	if t.sources == nil {
		t.sources = make(map[pairSourceKey]PairCounterSource)
	}
}

func livePhaseRank(phase Phase) (int, bool) {
	switch phase {
	case PhaseStarting:
		return 0, true
	case PhasePreflight:
		return 1, true
	case PhaseCaptureResumeToken:
		return 2, true
	case PhaseBackfill:
		return 3, true
	case PhaseRetryDLQ:
		return 4, true
	case PhaseStreamingCDC:
		return 5, true
	default:
		return 0, false
	}
}

func pairPhaseRank(phase Phase) (int, bool) {
	if rank, ok := livePhaseRank(phase); ok {
		return rank, true
	}
	if phase == PhaseDone {
		return 6, true
	}
	return 0, false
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

// SetRunPhase advances the run-level live phase monotonically forward.
// Overlay, terminal, empty, and unknown phases are ignored.
func (t *RunTracker) SetRunPhase(phase Phase) {
	if t == nil {
		return
	}
	nextRank, ok := livePhaseRank(phase)
	if !ok {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.ensureInitLocked()
	if t.finalized {
		return
	}
	curRank, curOK := livePhaseRank(t.phase)
	if !curOK || nextRank > curRank {
		t.phase = phase
	}
}

// SetPairPhase advances pairIndex's phase monotonically forward and derives
// the updated run-level live phase without backward flapping.
func (t *RunTracker) SetPairPhase(pairIndex int, phase Phase) {
	if t == nil || pairIndex < 0 {
		return
	}
	nextRank, ok := pairPhaseRank(phase)
	if !ok {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.ensureInitLocked()
	if t.finalized {
		return
	}
	if cur, exists := t.pairPhases[pairIndex]; exists {
		if curRank, curOK := pairPhaseRank(cur); curOK && nextRank <= curRank {
			return
		}
	}
	t.pairPhases[pairIndex] = phase
	t.updateLivePhaseLocked(false, "")
}

// ResetPairPhase atomically clears all counter sources for pairIndex, sets its
// phase (allowing regression for recovery epochs), and recomputes the run phase.
func (t *RunTracker) ResetPairPhase(pairIndex int, phase Phase) {
	if t == nil || pairIndex < 0 {
		return
	}
	if _, ok := pairPhaseRank(phase); !ok {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.ensureInitLocked()
	if t.finalized {
		return
	}
	t.clearPairSourcesLocked(pairIndex)
	t.pairPhases[pairIndex] = phase
	t.updateLivePhaseLocked(true, phase)
}

// updateLivePhaseLocked derives t.phase from t.pairPhases: it selects the earliest
// active work phase among CAPTURE_RESUME_TOKEN, BACKFILL, and RETRY_DLQ, advances
// to STREAMING_CDC only when no pair remains in pre-work, and updates t.phase
// monotonically forward unless allowRegress is true for recovery rollovers.
func (t *RunTracker) updateLivePhaseLocked(allowRegress bool, resetTarget Phase) {
	if t.finalized {
		return
	}
	if t.phase == "" {
		t.phase = PhaseStarting
	}

	var (
		earliestWork     Phase
		earliestWorkRank int
		hasPreWork       bool
		hasPreflight     bool
		hasStreaming     bool
	)

	for _, p := range t.pairPhases {
		switch p {
		case PhaseStarting:
			hasPreWork = true
		case PhasePreflight:
			hasPreWork = true
			hasPreflight = true
		case PhaseCaptureResumeToken, PhaseBackfill, PhaseRetryDLQ:
			rank, _ := livePhaseRank(p)
			if earliestWork == "" || rank < earliestWorkRank {
				earliestWork = p
				earliestWorkRank = rank
			}
		case PhaseStreamingCDC:
			hasStreaming = true
		}
	}

	var derived Phase
	switch {
	case earliestWork != "":
		derived = earliestWork
	case hasStreaming && !hasPreWork:
		derived = PhaseStreamingCDC
	case allowRegress && (resetTarget == PhaseStarting || resetTarget == PhasePreflight):
		derived = resetTarget
	case !allowRegress && hasPreflight:
		derived = PhasePreflight
	default:
		return
	}

	if allowRegress {
		t.phase = derived
		return
	}
	curRank, curOK := livePhaseRank(t.phase)
	derivedRank, derivedOK := livePhaseRank(derived)
	if derivedOK && (!curOK || derivedRank > curRank) {
		t.phase = derived
	}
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
	t.clearPairSourcesLocked(pairIndex)
}

func (t *RunTracker) clearPairSourcesLocked(pairIndex int) {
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
	if t.finalized {
		if t.phase == "" {
			return PhaseStarting
		}
		return t.phase
	}
	if t.hadError {
		return PhaseFailed
	}
	if t.draining {
		return PhaseDraining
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
	seen := make(map[int]struct{}, len(t.pairPhases)+len(t.sources))
	for idx := range t.pairPhases {
		seen[idx] = struct{}{}
	}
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
