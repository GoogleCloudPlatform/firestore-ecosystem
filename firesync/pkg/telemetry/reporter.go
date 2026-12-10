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
	// Backfill holds cumulative backfill counters from this (pairIndex, phase) source.
	Backfill BackfillCounters

	// CDC holds cumulative change-stream CDC counters from this (pairIndex, phase) source.
	CDC CDCCounters

	// DLQCount is the active unresolved DLQ document count from this (pairIndex, phase) source.
	DLQCount int64

	// DLQByCategory holds active unresolved DLQ document counts by error category
	// from this (pairIndex, phase) source.
	DLQByCategory DLQCategoryCounts

	// DLQRetry holds DLQ retry pass counters from this (pairIndex, phase) source,
	// or nil when the source does not report a retry pass.
	DLQRetry *DLQRetryCounters

	// Lag holds cumulative CDC stage latency duration sums from this (pairIndex, phase) source.
	Lag LagAccumulators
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

// PairReporter tracks the independent lifecycle process state, active execution
// phase, and counter sources for a single database pair.
type PairReporter interface {
	MarkRunning()
	SetPhase(phase Phase)
	RegisterSource(phase Phase, source PairCounterSource)
	ClearSources()
	MarkDraining()
	RecordFailure()
	FinalizeProcessState(candidate ProcessState) ProcessState
	ProcessState() ProcessState
	Phase() Phase
}

// Reporter tracks the run-level lifecycle process state and active run-scoped
// execution phase, provides per-pair reporters, and aggregates raw counters
// across database pairs for Sampler consumption.
type Reporter interface {
	MarkRunning()
	SetPhase(phase Phase)
	Pair(pairIndex int) PairReporter
	MarkDraining()
	RecordFailure()
	FinalizeProcessState(candidate ProcessState) ProcessState
	ProcessState() ProcessState
	Phase() Phase
	CollectRawCounters() RawCounters
}

// NoopPairReporter is a stateless PairReporter implementation that ignores all mutators.
// Value-receiver methods ensure both NoopPairReporter{} and &NoopPairReporter{} satisfy PairReporter.
type NoopPairReporter struct{}

func (NoopPairReporter) MarkRunning()                            {}
func (NoopPairReporter) SetPhase(Phase)                          {}
func (NoopPairReporter) RegisterSource(Phase, PairCounterSource) {}
func (NoopPairReporter) ClearSources()                           {}
func (NoopPairReporter) MarkDraining()                           {}
func (NoopPairReporter) RecordFailure()                          {}
func (NoopPairReporter) FinalizeProcessState(candidate ProcessState) ProcessState {
	return resolveTerminalProcessState(false, candidate)
}
func (NoopPairReporter) ProcessState() ProcessState { return ProcessStateInitializing }
func (NoopPairReporter) Phase() Phase               { return "" }

// NoopReporter is a stateless Reporter implementation that ignores all mutators.
// Value-receiver methods ensure both NoopReporter{} and &NoopReporter{} satisfy Reporter.
type NoopReporter struct{}

func (NoopReporter) MarkRunning()          {}
func (NoopReporter) SetPhase(Phase)        {}
func (NoopReporter) Pair(int) PairReporter { return NoopPairReporter{} }
func (NoopReporter) MarkDraining()         {}
func (NoopReporter) RecordFailure()        {}
func (NoopReporter) FinalizeProcessState(candidate ProcessState) ProcessState {
	return resolveTerminalProcessState(false, candidate)
}
func (NoopReporter) ProcessState() ProcessState { return ProcessStateInitializing }
func (NoopReporter) Phase() Phase               { return "" }
func (NoopReporter) CollectRawCounters() RawCounters {
	return RawCounters{ProcessState: ProcessStateInitializing}
}

func isLegacyLifecyclePhase(phase Phase) bool {
	switch phase {
	case PhaseStarting, PhaseDraining, PhaseDone, PhaseInterrupted, PhaseFailed:
		return true
	default:
		return false
	}
}

func resolveTerminalProcessState(hadError bool, candidate ProcessState) ProcessState {
	if hadError || candidate == ProcessStateFailed {
		return ProcessStateFailed
	}
	if candidate == ProcessStateInterrupted {
		return ProcessStateInterrupted
	}
	return ProcessStateDone
}

// lifecycleState tracks lifecycle process state and active execution phase.
// Its zero value (state == "") canonically represents ProcessStateInitializing
// with no active phase. Newly allocated pairState entries MUST keep zero
// lifecycleState{} until a lifecycle mutator runs so pairState.isDefault()
// accurately distinguishes source-only dynamic pairs for pruning on ClearSources().
type lifecycleState struct {
	state     ProcessState
	phase     Phase
	draining  bool
	hadError  bool
	finalized bool
}

func (s *lifecycleState) markRunning() {
	if s.finalized {
		return
	}
	s.state = ProcessStateRunning
}

func (s *lifecycleState) setPhase(phase Phase) {
	if s.finalized {
		return
	}
	s.phase = phase
	if phase != "" {
		s.state = ProcessStateRunning
	}
}

func (s *lifecycleState) markDraining() {
	if s.finalized {
		return
	}
	s.draining = true
}

func (s *lifecycleState) recordFailure() {
	if s.finalized {
		return
	}
	s.hadError = true
}

func (s *lifecycleState) finalize(candidate ProcessState) ProcessState {
	if s.finalized {
		return s.effectiveProcessState(false)
	}
	terminal := resolveTerminalProcessState(s.hadError, candidate)
	s.state = terminal
	if terminal == ProcessStateDone {
		s.phase = ""
	}
	s.finalized = true
	return terminal
}

func (s lifecycleState) effectiveProcessState(inheritDraining bool) ProcessState {
	if s.finalized {
		if s.state == "" {
			return ProcessStateInitializing
		}
		return s.state
	}
	if s.hadError {
		return ProcessStateFailed
	}
	if s.draining || inheritDraining {
		return ProcessStateDraining
	}
	if s.state == "" {
		return ProcessStateInitializing
	}
	return s.state
}

type pairState struct {
	lifecycle lifecycleState
	sources   map[Phase]PairCounterSource
}

func (p *pairState) isDefault() bool {
	return p.lifecycle == (lifecycleState{}) && len(p.sources) == 0
}

type pairSourceEntry struct {
	pairIndex int
	phase     Phase
	source    PairCounterSource
}

// pairTracker is a lightweight value handle bound to a single (RunTracker, pairIndex).
// Value receivers keep handles comparable (tracker.Pair(0) == tracker.Pair(0)).
type pairTracker struct {
	run       *RunTracker
	pairIndex int
}

func (p pairTracker) MarkRunning() {
	if p.run == nil || p.pairIndex < 0 {
		return
	}
	p.run.mu.Lock()
	defer p.run.mu.Unlock()
	if p.run.runState.finalized {
		return
	}
	p.run.ensurePairLocked(p.pairIndex).lifecycle.markRunning()
}

func (p pairTracker) SetPhase(phase Phase) {
	if p.run == nil || p.pairIndex < 0 || isLegacyLifecyclePhase(phase) {
		return
	}
	p.run.mu.Lock()
	defer p.run.mu.Unlock()
	if p.run.runState.finalized {
		return
	}
	if phase == "" {
		ps := p.run.pairs[p.pairIndex]
		if ps == nil {
			return
		}
		ps.lifecycle.setPhase("")
		return
	}
	p.run.ensurePairLocked(p.pairIndex).lifecycle.setPhase(phase)
}

func (p pairTracker) RegisterSource(phase Phase, source PairCounterSource) {
	if p.run == nil || p.pairIndex < 0 || phase == "" || isLegacyLifecyclePhase(phase) {
		return
	}
	p.run.mu.Lock()
	defer p.run.mu.Unlock()
	if p.run.runState.finalized {
		return
	}
	ps := p.run.pairs[p.pairIndex]
	if source == nil {
		if ps == nil || ps.lifecycle.finalized {
			return
		}
		delete(ps.sources, phase)
		p.run.prunePairLocked(p.pairIndex)
		return
	}
	if ps != nil && ps.lifecycle.finalized {
		return
	}
	ps = p.run.ensurePairLocked(p.pairIndex)
	if ps.sources == nil {
		ps.sources = make(map[Phase]PairCounterSource)
	}
	ps.sources[phase] = source
}

func (p pairTracker) ClearSources() {
	if p.run == nil || p.pairIndex < 0 {
		return
	}
	p.run.mu.Lock()
	defer p.run.mu.Unlock()
	if p.run.runState.finalized {
		return
	}
	ps := p.run.pairs[p.pairIndex]
	if ps == nil || ps.lifecycle.finalized {
		return
	}
	ps.sources = nil
	p.run.prunePairLocked(p.pairIndex)
}

func (p pairTracker) MarkDraining() {
	if p.run == nil || p.pairIndex < 0 {
		return
	}
	p.run.mu.Lock()
	defer p.run.mu.Unlock()
	if p.run.runState.finalized {
		return
	}
	p.run.ensurePairLocked(p.pairIndex).lifecycle.markDraining()
}

func (p pairTracker) RecordFailure() {
	if p.run == nil || p.pairIndex < 0 {
		return
	}
	p.run.mu.Lock()
	defer p.run.mu.Unlock()
	if p.run.runState.finalized {
		return
	}
	p.run.ensurePairLocked(p.pairIndex).lifecycle.recordFailure()
}

func (p pairTracker) FinalizeProcessState(candidate ProcessState) ProcessState {
	if p.run == nil || p.pairIndex < 0 {
		return resolveTerminalProcessState(false, candidate)
	}
	p.run.mu.Lock()
	defer p.run.mu.Unlock()
	ps := p.run.pairs[p.pairIndex]
	if p.run.runState.finalized {
		if ps == nil {
			return ProcessStateInitializing
		}
		return ps.lifecycle.effectiveProcessState(false)
	}
	if ps != nil && ps.lifecycle.finalized {
		return ps.lifecycle.effectiveProcessState(false)
	}
	return p.run.ensurePairLocked(p.pairIndex).lifecycle.finalize(candidate)
}

func (p pairTracker) ProcessState() ProcessState {
	if p.run == nil || p.pairIndex < 0 {
		return ProcessStateInitializing
	}
	p.run.mu.Lock()
	defer p.run.mu.Unlock()
	inheritDraining := p.run.inheritDrainingLocked()
	ps := p.run.pairs[p.pairIndex]
	if ps == nil {
		return (lifecycleState{}).effectiveProcessState(inheritDraining)
	}
	return ps.lifecycle.effectiveProcessState(inheritDraining)
}

func (p pairTracker) Phase() Phase {
	if p.run == nil || p.pairIndex < 0 {
		return ""
	}
	p.run.mu.Lock()
	defer p.run.mu.Unlock()
	ps := p.run.pairs[p.pairIndex]
	if ps == nil {
		return ""
	}
	return ps.lifecycle.phase
}

// RunTracker is a thread-safe Reporter implementation for multi-pair pipelines.
// Both *RunTracker returned by NewRunTracker and zero-value &RunTracker{} are ready to use.
// Calling methods on a nil *RunTracker is safe.
type RunTracker struct {
	mu        sync.Mutex
	runState  lifecycleState
	pairCount int
	pairs     map[int]*pairState
}

var (
	_ PairCounterSource = PairCounterFunc(nil)
	_ PairReporter      = NoopPairReporter{}
	_ PairReporter      = pairTracker{}
	_ Reporter          = NoopReporter{}
	_ Reporter          = (*RunTracker)(nil)
)

// NewRunTracker initializes a RunTracker configured for pairCount pairs in
// ProcessStateInitializing with no active execution phase.
// Negative pairCount values are clamped to 0.
func NewRunTracker(pairCount int) *RunTracker {
	if pairCount < 0 {
		pairCount = 0
	}
	return &RunTracker{
		pairCount: pairCount,
		pairs:     make(map[int]*pairState),
	}
}

func (t *RunTracker) inheritDrainingLocked() bool {
	return !t.runState.finalized && t.runState.draining
}

func (t *RunTracker) ensurePairLocked(pairIndex int) *pairState {
	if t.pairs == nil {
		t.pairs = make(map[int]*pairState)
	}
	ps := t.pairs[pairIndex]
	if ps == nil {
		ps = &pairState{}
		t.pairs[pairIndex] = ps
	}
	return ps
}

func (t *RunTracker) prunePairLocked(pairIndex int) {
	if pairIndex < t.pairCount {
		return
	}
	ps := t.pairs[pairIndex]
	if ps != nil && ps.isDefault() {
		delete(t.pairs, pairIndex)
	}
}

// MarkRunning transitions the run lifecycle state to ProcessStateRunning unless
// the run has already been finalized.
func (t *RunTracker) MarkRunning() {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.runState.markRunning()
}

// SetPhase records the active global (run-scoped) execution phase, such as
// PhasePreflight (or "" to clear it once pair-scoped phases take over).
// Non-empty valid execution phases also promote ProcessStateInitializing to
// ProcessStateRunning. Legacy schema_version 1 lifecycle Phase constants are
// ignored. Calls after FinalizeProcessState are no-ops.
func (t *RunTracker) SetPhase(phase Phase) {
	if t == nil || isLegacyLifecyclePhase(phase) {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.runState.setPhase(phase)
}

// Pair returns a PairReporter handle scoped to pairIndex without mutating state.
// If t is nil or pairIndex < 0, NoopPairReporter{} is returned.
func (t *RunTracker) Pair(pairIndex int) PairReporter {
	if t == nil || pairIndex < 0 {
		return NoopPairReporter{}
	}
	return pairTracker{run: t, pairIndex: pairIndex}
}

// MarkDraining transitions live process state reporting to ProcessStateDraining
// unless a failure was already recorded or the tracker has been finalized.
// While the run is live and draining, non-finalized, non-failed pairs inherit
// ProcessStateDraining while preserving their active execution Phase.
func (t *RunTracker) MarkDraining() {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.runState.markDraining()
}

// RecordFailure marks the run as failed so live process state reporting returns
// ProcessStateFailed and FinalizeProcessState preserves ProcessStateFailed precedence.
func (t *RunTracker) RecordFailure() {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.runState.recordFailure()
}

// FinalizeProcessState locks and returns the absorbing terminal process state
// using FAILED > INTERRUPTED > DONE precedence. Finalizing to ProcessStateDone
// clears the active Phase, whereas ProcessStateFailed and ProcessStateInterrupted
// preserve the last active Phase. Subsequent mutators on the run and pairs are no-ops.
func (t *RunTracker) FinalizeProcessState(candidate ProcessState) ProcessState {
	if t == nil {
		return resolveTerminalProcessState(false, candidate)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.runState.finalize(candidate)
}

// ProcessState returns the effective lifecycle process state of the run.
func (t *RunTracker) ProcessState() ProcessState {
	if t == nil {
		return ProcessStateInitializing
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.runState.effectiveProcessState(false)
}

// Phase returns the active global (run-scoped) execution phase, or "" when none
// is active (including once pair-scoped phases take over).
func (t *RunTracker) Phase() Phase {
	if t == nil {
		return ""
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.runState.phase
}

// CollectRawCounters snapshots run and per-pair state and registered sources under
// lock, then invokes each source outside the lock in deterministic (pairIndex, phase)
// order and populates per-pair and aggregated run-level counters.
func (t *RunTracker) CollectRawCounters() RawCounters {
	if t == nil {
		return RawCounters{ProcessState: ProcessStateInitializing}
	}

	t.mu.Lock()
	runProcessState := t.runState.effectiveProcessState(false)
	runPhase := t.runState.phase
	inheritDraining := t.inheritDrainingLocked()

	pairCap := max(t.pairCount, len(t.pairs))
	var pairs []PairRawCounters
	if pairCap > 0 {
		pairs = make([]PairRawCounters, 0, pairCap)
	}
	for idx := range t.pairCount {
		var ls lifecycleState
		if ps := t.pairs[idx]; ps != nil {
			ls = ps.lifecycle
		}
		pairs = append(pairs, PairRawCounters{
			PairIndex:    idx,
			ProcessState: ls.effectiveProcessState(inheritDraining),
			Phase:        ls.phase,
		})
	}
	var entries []pairSourceEntry
	for idx, ps := range t.pairs {
		if idx >= t.pairCount {
			pairs = append(pairs, PairRawCounters{
				PairIndex:    idx,
				ProcessState: ps.lifecycle.effectiveProcessState(inheritDraining),
				Phase:        ps.lifecycle.phase,
			})
		}
		for phase, source := range ps.sources {
			entries = append(entries, pairSourceEntry{
				pairIndex: idx,
				phase:     phase,
				source:    source,
			})
		}
	}
	t.mu.Unlock()

	slices.SortFunc(pairs, func(a, b PairRawCounters) int {
		return cmp.Compare(a.PairIndex, b.PairIndex)
	})
	slices.SortFunc(entries, func(a, b pairSourceEntry) int {
		if c := cmp.Compare(a.pairIndex, b.pairIndex); c != 0 {
			return c
		}
		return cmp.Compare(a.phase, b.phase)
	})

	pairPos := 0
	for _, entry := range entries {
		pc := entry.source.CollectPairCounters()
		for pairPos < len(pairs) && pairs[pairPos].PairIndex < entry.pairIndex {
			pairPos++
		}
		if pairPos < len(pairs) && pairs[pairPos].PairIndex == entry.pairIndex {
			addPairCounters(&pairs[pairPos].Counters, pc)
		}
	}

	var total PairCounters
	for i := range pairs {
		addPairCounters(&total, pairs[i].Counters)
	}

	return RawCounters{
		ProcessState:  runProcessState,
		Phase:         runPhase,
		DatabasePairs: len(pairs),
		DLQCount:      total.DLQCount,
		DLQByCategory: total.DLQByCategory,
		Backfill:      total.Backfill,
		CDC:           total.CDC,
		DLQRetry:      total.DLQRetry,
		Lag:           total.Lag,
		Pairs:         pairs,
	}
}

func addPairCounters(dst *PairCounters, src PairCounters) {
	dst.Backfill.TargetDocs += src.Backfill.TargetDocs
	dst.Backfill.DocsRead += src.Backfill.DocsRead
	dst.Backfill.DocsApplied += src.Backfill.DocsApplied
	dst.Backfill.DocsFailed += src.Backfill.DocsFailed
	dst.Backfill.DuplicatesSkipped += src.Backfill.DuplicatesSkipped
	dst.Backfill.DocsDiscarded += src.Backfill.DocsDiscarded
	dst.Backfill.BytesRead += src.Backfill.BytesRead
	dst.Backfill.BatchesFlushed += src.Backfill.BatchesFlushed
	dst.Backfill.SequentialRetries += src.Backfill.SequentialRetries

	dst.CDC.EventsRead += src.CDC.EventsRead
	dst.CDC.EventsReceived += src.CDC.EventsReceived
	dst.CDC.EventsApplied += src.CDC.EventsApplied
	dst.CDC.EventsFailed += src.CDC.EventsFailed
	dst.CDC.DuplicatesSkipped += src.CDC.DuplicatesSkipped
	dst.CDC.UpdatedThenDeleted += src.CDC.UpdatedThenDeleted
	dst.CDC.BytesRead += src.CDC.BytesRead
	dst.CDC.BatchesFlushed += src.CDC.BatchesFlushed
	dst.CDC.SequentialRetries += src.CDC.SequentialRetries
	dst.CDC.InFlightEvents += src.CDC.InFlightEvents

	dst.DLQCount += src.DLQCount
	dst.DLQByCategory.Transient += src.DLQByCategory.Transient
	dst.DLQByCategory.Permanent += src.DLQByCategory.Permanent
	dst.DLQByCategory.Unknown += src.DLQByCategory.Unknown
	dst.Lag = dst.Lag.Add(src.Lag)

	if src.DLQRetry != nil {
		if dst.DLQRetry == nil {
			dst.DLQRetry = &DLQRetryCounters{}
		}
		dst.DLQRetry.RecordsTotal += src.DLQRetry.RecordsTotal
		dst.DLQRetry.RecordsAttempted += src.DLQRetry.RecordsAttempted
		dst.DLQRetry.RecordsSucceeded += src.DLQRetry.RecordsSucceeded
		dst.DLQRetry.RecordsFailed += src.DLQRetry.RecordsFailed
		dst.DLQRetry.RecordsRemaining += src.DLQRetry.RecordsRemaining
		dst.DLQRetry.RecordsSkipped += src.DLQRetry.RecordsSkipped
		dst.DLQRetry.TargetPhase = mergeRetryMetadata(dst.DLQRetry.TargetPhase, src.DLQRetry.TargetPhase)
		dst.DLQRetry.ErrorCategoryFilter = mergeRetryMetadata(dst.DLQRetry.ErrorCategoryFilter, src.DLQRetry.ErrorCategoryFilter)
	}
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
