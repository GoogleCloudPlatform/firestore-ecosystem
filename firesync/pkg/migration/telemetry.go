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

package migration

import (
	"reflect"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/telemetry"
)

type pairStatsEntry struct {
	backfill    *BackfillStatsManager
	incremental *IncrementalStatsManager
}

type migratorTelemetryState struct {
	phase      telemetry.Phase
	draining   bool
	hadError   bool
	finalized  bool
	pairPhases map[int]telemetry.Phase
	pairStats  map[int]pairStatsEntry
}

// ensureTelemetryInitLocked lazily initializes telemetry maps and seeds pairPhases
// for all configured database pairs so zero-value &Migrator{} values are safe.
// Caller must hold m.telemetryMu.
func (m *Migrator) ensureTelemetryInitLocked() {
	if m.telemetry.phase == "" {
		m.telemetry.phase = telemetry.PhaseStarting
	}
	if m.telemetry.pairPhases == nil {
		m.telemetry.pairPhases = make(map[int]telemetry.Phase)
	}
	if m.telemetry.pairStats == nil {
		m.telemetry.pairStats = make(map[int]pairStatsEntry)
	}
	if m.config != nil {
		for i := range m.config.DatabasePairs {
			if _, exists := m.telemetry.pairPhases[i]; !exists {
				m.telemetry.pairPhases[i] = telemetry.PhaseStarting
			}
		}
	}
}

func pairPhaseRank(phase telemetry.Phase) (int, bool) {
	switch phase {
	case telemetry.PhaseStarting:
		return 0, true
	case telemetry.PhaseBackfill:
		return 1, true
	case telemetry.PhaseStreamingCDC:
		return 2, true
	case telemetry.PhaseDone:
		return 3, true
	default:
		return 0, false
	}
}

// recomputeLivePhaseLocked derives the run-level live phase across all tracked pairs
// without regressing from STREAMING_CDC back to BACKFILL. Caller must hold telemetryMu.
func (s *migratorTelemetryState) recomputeLivePhaseLocked() {
	if s.finalized {
		return
	}
	if s.phase == "" {
		s.phase = telemetry.PhaseStarting
	}

	var hasBackfill, hasStreamingCDC, hasStarting bool
	for _, p := range s.pairPhases {
		switch p {
		case telemetry.PhaseBackfill:
			hasBackfill = true
		case telemetry.PhaseStreamingCDC:
			hasStreamingCDC = true
		case telemetry.PhaseStarting:
			hasStarting = true
		}
	}

	if hasBackfill {
		if s.phase != telemetry.PhaseStreamingCDC {
			s.phase = telemetry.PhaseBackfill
		}
		return
	}
	if hasStreamingCDC && !hasStarting {
		s.phase = telemetry.PhaseStreamingCDC
	}
}

func (s *migratorTelemetryState) effectivePhaseLocked() telemetry.Phase {
	if s.finalized {
		if s.phase == "" {
			return telemetry.PhaseStarting
		}
		return s.phase
	}
	if s.hadError {
		return telemetry.PhaseFailed
	}
	if s.draining {
		return telemetry.PhaseDraining
	}
	if s.phase == "" {
		return telemetry.PhaseStarting
	}
	return s.phase
}

func resolveTerminalPhase(hadError bool, candidate telemetry.Phase) telemetry.Phase {
	if hadError || candidate == telemetry.PhaseFailed {
		return telemetry.PhaseFailed
	}
	if candidate == telemetry.PhaseInterrupted {
		return telemetry.PhaseInterrupted
	}
	return telemetry.PhaseDone
}

// Phase returns the current lifecycle phase of the migration run.
// Calling Phase on a nil or zero-value Migrator returns PhaseStarting.
func (m *Migrator) Phase() telemetry.Phase {
	if m == nil {
		return telemetry.PhaseStarting
	}
	m.telemetryMu.Lock()
	defer m.telemetryMu.Unlock()
	return m.telemetry.effectivePhaseLocked()
}

// MarkDraining transitions live telemetry reporting to DRAINING unless a failure was
// already recorded or the phase has already been finalized.
func (m *Migrator) MarkDraining() {
	if m == nil {
		return
	}
	m.telemetryMu.Lock()
	defer m.telemetryMu.Unlock()
	m.ensureTelemetryInitLocked()
	if m.telemetry.finalized {
		return
	}
	m.telemetry.draining = true
}

// RecordFailure marks the run as having encountered a non-cancellation error so live
// telemetry reports FAILED and FinalizePhase preserves FAILED precedence.
func (m *Migrator) RecordFailure() {
	if m == nil {
		return
	}
	m.telemetryMu.Lock()
	defer m.telemetryMu.Unlock()
	m.ensureTelemetryInitLocked()
	if m.telemetry.finalized {
		return
	}
	m.telemetry.hadError = true
}

// FinalizePhase locks and returns the absorbing terminal phase using
// FAILED > INTERRUPTED > DONE precedence. Subsequent calls and mutators are no-ops.
func (m *Migrator) FinalizePhase(candidate telemetry.Phase) telemetry.Phase {
	if m == nil {
		return resolveTerminalPhase(false, candidate)
	}
	m.telemetryMu.Lock()
	defer m.telemetryMu.Unlock()
	m.ensureTelemetryInitLocked()
	if m.telemetry.finalized {
		return m.telemetry.phase
	}
	m.telemetry.phase = resolveTerminalPhase(m.telemetry.hadError, candidate)
	m.telemetry.finalized = true
	return m.telemetry.phase
}

func (m *Migrator) registerPairStats(pairIndex int, backfill *BackfillStatsManager, incremental *IncrementalStatsManager) {
	if m == nil || pairIndex < 0 {
		return
	}
	m.telemetryMu.Lock()
	defer m.telemetryMu.Unlock()
	m.ensureTelemetryInitLocked()
	if m.telemetry.finalized {
		return
	}
	m.telemetry.pairStats[pairIndex] = pairStatsEntry{
		backfill:    backfill,
		incremental: incremental,
	}
}

func (m *Migrator) setPairPhase(pairIndex int, phase telemetry.Phase) {
	if m == nil || pairIndex < 0 {
		return
	}
	nextRank, ok := pairPhaseRank(phase)
	if !ok {
		return
	}
	m.telemetryMu.Lock()
	defer m.telemetryMu.Unlock()
	m.ensureTelemetryInitLocked()
	if m.telemetry.finalized {
		return
	}
	if cur, exists := m.telemetry.pairPhases[pairIndex]; exists {
		if curRank, curOK := pairPhaseRank(cur); curOK && nextRank <= curRank {
			return
		}
	}
	m.telemetry.pairPhases[pairIndex] = phase
	m.telemetry.recomputeLivePhaseLocked()
}

func (m *Migrator) markPairDone(pairIndex int) {
	m.setPairPhase(pairIndex, telemetry.PhaseDone)
}

// CollectRawCounters aggregates point-in-time counters, CDC lag accumulators, and
// deduplicated pending DLQ counts across all registered database pairs.
func (m *Migrator) CollectRawCounters() telemetry.RawCounters {
	if m == nil {
		return telemetry.RawCounters{Phase: telemetry.PhaseStarting}
	}

	// Copy phase, pair count, and shallow manager pointers under telemetryMu so
	// external stats manager and DLQ calls never execute while holding telemetryMu.
	m.telemetryMu.Lock()
	phase := m.telemetry.effectivePhaseLocked()
	pairCount := 0
	if m.config != nil {
		pairCount = len(m.config.DatabasePairs)
	}
	if len(m.telemetry.pairStats) > pairCount {
		pairCount = len(m.telemetry.pairStats)
	}
	entries := make([]pairStatsEntry, 0, len(m.telemetry.pairStats))
	for _, entry := range m.telemetry.pairStats {
		entries = append(entries, entry)
	}
	m.telemetryMu.Unlock()

	raw := telemetry.RawCounters{
		Phase:         phase,
		DatabasePairs: pairCount,
	}
	for _, entry := range entries {
		var dlqState pairDLQState

		if entry.backfill != nil {
			bf := entry.backfill.TelemetryCounters()
			raw.Backfill.TargetDocs += bf.TargetDocs
			raw.Backfill.DocsRead += bf.DocsRead
			raw.Backfill.DocsApplied += bf.DocsApplied
			raw.Backfill.DocsFailed += bf.DocsFailed
			raw.Backfill.DuplicatesSkipped += bf.DuplicatesSkipped
			raw.Backfill.DocsDiscarded += bf.DocsDiscarded
			raw.Backfill.BytesRead += bf.BytesRead
			raw.Backfill.BatchesFlushed += bf.BatchesFlushed
			raw.Backfill.SequentialRetries += bf.SequentialRetries
			dlqState.backfill = dlqRef{
				writer:   entry.backfill.DLQ(),
				resolved: entry.backfill.ResolvedCount(),
			}
		}

		if entry.incremental != nil {
			cdc, lag := entry.incremental.TelemetryCounters()
			raw.CDC.EventsRead += cdc.EventsRead
			raw.CDC.EventsReceived += cdc.EventsReceived
			raw.CDC.EventsApplied += cdc.EventsApplied
			raw.CDC.EventsFailed += cdc.EventsFailed
			raw.CDC.DuplicatesSkipped += cdc.DuplicatesSkipped
			raw.CDC.UpdatedThenDeleted += cdc.UpdatedThenDeleted
			raw.CDC.BytesRead += cdc.BytesRead
			raw.CDC.BatchesFlushed += cdc.BatchesFlushed
			raw.CDC.SequentialRetries += cdc.SequentialRetries
			raw.CDC.InFlightEvents += cdc.InFlightEvents
			raw.Lag = raw.Lag.Add(lag)
			dlqState.incremental = dlqRef{
				writer:   entry.incremental.DLQ(),
				resolved: entry.incremental.ResolvedCount(),
			}
			if activeFailed, ok := entry.incremental.ActiveFailedCount(); ok {
				dlqState.incActiveFailed = &activeFailed
			}
		}

		raw.DLQCount += pendingPairDLQCount(dlqState)
	}
	return raw
}

type dlqRef struct {
	writer   DLQ
	resolved int64
}

type pairDLQState struct {
	backfill        dlqRef
	incremental     dlqRef
	incActiveFailed *int64 // nil when CDC active-failed ledger is not registered
}

func pendingPairDLQCount(s pairDLQState) int64 {
	if sameDLQInstance(s.backfill.writer, s.incremental.writer) {
		if s.incActiveFailed != nil {
			return max(0, *s.incActiveFailed)
		}
		return pendingDLQCount(s.backfill.writer, s.backfill.resolved+s.incremental.resolved)
	}
	var total int64
	if s.backfill.writer != nil {
		total += pendingDLQCount(s.backfill.writer, s.backfill.resolved)
	}
	if s.incActiveFailed != nil {
		total += max(0, *s.incActiveFailed)
	} else if s.incremental.writer != nil {
		total += pendingDLQCount(s.incremental.writer, s.incremental.resolved)
	}
	return total
}

func pendingDLQCount(d DLQ, statsResolved int64) int64 {
	d = unwrapDLQ(d)
	if d == nil {
		return 0
	}
	if w, ok := d.(*DLQWriter); ok {
		if w == nil {
			return 0
		}
		failed, writerResolved := w.failedAndResolvedCounts()
		return clampedPendingDLQ(failed, max(writerResolved, statsResolved))
	}
	return clampedPendingDLQ(d.Count(), statsResolved)
}

func clampedPendingDLQ(totalCount, resolvedCount int64) int64 {
	if pending := totalCount - resolvedCount; pending > 0 {
		return pending
	}
	return 0
}

func unwrapDLQ(d DLQ) DLQ {
	for {
		wrapped, ok := d.(*statsTrackingDLQ)
		if !ok {
			return d
		}
		if wrapped == nil {
			return nil
		}
		d = wrapped.underlyingDlq
	}
}

func sameDLQInstance(a, b DLQ) bool {
	a, b = unwrapDLQ(a), unwrapDLQ(b)
	if a == nil || b == nil {
		return false
	}
	ta, tb := reflect.TypeOf(a), reflect.TypeOf(b)
	if ta != tb || !ta.Comparable() {
		return false
	}
	va, vb := reflect.ValueOf(a), reflect.ValueOf(b)
	if (va.Kind() == reflect.Pointer && va.IsNil()) || (vb.Kind() == reflect.Pointer && vb.IsNil()) {
		return false
	}
	return a == b
}
