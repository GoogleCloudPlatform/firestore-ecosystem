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
	"strings"
	"sync"
)

// JobCounters holds point-in-time raw metrics contributed by a single
// (jobID, phase) counter source.
type JobCounters struct {
	// Backfill holds cumulative backfill counters from this (jobID, phase) source.
	Backfill BackfillCounters

	// CDC holds cumulative change-stream CDC counters from this (jobID, phase) source.
	CDC CDCCounters

	// DLQCount is the active unresolved DLQ document count from this (jobID, phase) source.
	DLQCount int64

	// DLQByCategory holds active unresolved DLQ document counts by error category
	// from this (jobID, phase) source.
	DLQByCategory DLQCategoryCounts

	// DLQRetry holds DLQ retry pass counters from this (jobID, phase) source,
	// or nil when the source does not report a retry pass.
	DLQRetry *DLQRetryCounters

	// Lag holds cumulative CDC stage latency duration sums from this (jobID, phase) source.
	Lag LagAccumulators
}

// JobCounterSource produces point-in-time JobCounters on demand.
// Implementations must be safe for concurrent calls by CollectRawCounters.
type JobCounterSource interface {
	CollectJobCounters() JobCounters
}

// JobCounterFunc adapts a function to JobCounterSource.
// Calling CollectJobCounters on a nil JobCounterFunc returns zero JobCounters.
type JobCounterFunc func() JobCounters

// CollectJobCounters invokes f, or returns zero JobCounters if f is nil.
func (f JobCounterFunc) CollectJobCounters() JobCounters {
	if f == nil {
		return JobCounters{}
	}
	return f()
}

// JobReporter tracks the independent lifecycle state, active execution
// phase, and counter sources for a single database job.
type JobReporter interface {
	MarkRunning()
	SetPhase(phase Phase)
	RegisterSource(phase Phase, source JobCounterSource)
	ClearSources()
	MarkDraining()
	RecordFailure()
	FinalizeLifecycleState(candidate LifecycleState) LifecycleState
	LifecycleState() LifecycleState
	Phase() Phase
}

// Reporter tracks the process-level lifecycle state and active process-scoped
// execution phase, provides per-job reporters, and aggregates raw counters
// across database jobs for Sampler consumption.
type Reporter interface {
	MarkRunning()
	SetPhase(phase Phase)
	Job(jobID string) JobReporter
	MarkDraining()
	RecordFailure()
	FinalizeLifecycleState(candidate LifecycleState) LifecycleState
	LifecycleState() LifecycleState
	Phase() Phase
	CollectRawCounters() RawCounters
}

// NoopJobReporter is a stateless JobReporter implementation that ignores all mutators.
// Value-receiver methods ensure both NoopJobReporter{} and &NoopJobReporter{} satisfy JobReporter.
type NoopJobReporter struct{}

func (NoopJobReporter) MarkRunning()                           {}
func (NoopJobReporter) SetPhase(Phase)                         {}
func (NoopJobReporter) RegisterSource(Phase, JobCounterSource) {}
func (NoopJobReporter) ClearSources()                          {}
func (NoopJobReporter) MarkDraining()                          {}
func (NoopJobReporter) RecordFailure()                         {}
func (NoopJobReporter) FinalizeLifecycleState(candidate LifecycleState) LifecycleState {
	return resolveTerminalLifecycleState(false, candidate)
}
func (NoopJobReporter) LifecycleState() LifecycleState { return LifecycleStateInitializing }
func (NoopJobReporter) Phase() Phase                   { return "" }

// NoopReporter is a stateless Reporter implementation that ignores all mutators.
// Value-receiver methods ensure both NoopReporter{} and &NoopReporter{} satisfy Reporter.
type NoopReporter struct{}

func (NoopReporter) MarkRunning()           {}
func (NoopReporter) SetPhase(Phase)         {}
func (NoopReporter) Job(string) JobReporter { return NoopJobReporter{} }
func (NoopReporter) MarkDraining()          {}
func (NoopReporter) RecordFailure()         {}
func (NoopReporter) FinalizeLifecycleState(candidate LifecycleState) LifecycleState {
	return resolveTerminalLifecycleState(false, candidate)
}
func (NoopReporter) LifecycleState() LifecycleState { return LifecycleStateInitializing }
func (NoopReporter) Phase() Phase                   { return "" }
func (NoopReporter) CollectRawCounters() RawCounters {
	return RawCounters{LifecycleState: LifecycleStateInitializing}
}

func isLegacyLifecyclePhase(phase Phase) bool {
	switch phase {
	case PhaseStarting, PhaseDraining, PhaseDone, PhaseInterrupted, PhaseFailed:
		return true
	default:
		return false
	}
}

func resolveTerminalLifecycleState(hadError bool, candidate LifecycleState) LifecycleState {
	if hadError || candidate == LifecycleStateFailed {
		return LifecycleStateFailed
	}
	if candidate == LifecycleStateInterrupted {
		return LifecycleStateInterrupted
	}
	return LifecycleStateDone
}

// lifecycleTracker tracks lifecycle state and active execution phase.
// Its zero value (state == "") canonically represents LifecycleStateInitializing
// with no active phase. Newly allocated jobState entries MUST keep zero
// lifecycleTracker{} until a lifecycle mutator runs so jobState.isDefault()
// accurately distinguishes source-only dynamic jobs for pruning on ClearSources().
type lifecycleTracker struct {
	state     LifecycleState
	phase     Phase
	draining  bool
	hadError  bool
	finalized bool
}

func (s *lifecycleTracker) markRunning() {
	if s.finalized {
		return
	}
	s.state = LifecycleStateRunning
}

func (s *lifecycleTracker) setPhase(phase Phase) {
	if s.finalized {
		return
	}
	s.phase = phase
	if phase != "" {
		s.state = LifecycleStateRunning
	}
}

func (s *lifecycleTracker) markDraining() {
	if s.finalized {
		return
	}
	s.draining = true
}

func (s *lifecycleTracker) recordFailure() {
	if s.finalized {
		return
	}
	s.hadError = true
}

func (s *lifecycleTracker) finalize(candidate LifecycleState) LifecycleState {
	if s.finalized {
		return s.effectiveState(false)
	}
	terminal := resolveTerminalLifecycleState(s.hadError, candidate)
	s.state = terminal
	if terminal == LifecycleStateDone {
		s.phase = ""
	}
	s.finalized = true
	return terminal
}

func (s lifecycleTracker) effectiveState(inheritDraining bool) LifecycleState {
	if s.finalized {
		if s.state == "" {
			return LifecycleStateInitializing
		}
		return s.state
	}
	if s.hadError {
		return LifecycleStateFailed
	}
	if s.draining || inheritDraining {
		return LifecycleStateDraining
	}
	if s.state == "" {
		return LifecycleStateInitializing
	}
	return s.state
}

type jobState struct {
	lifecycle lifecycleTracker
	sources   map[Phase]JobCounterSource
}

func (j *jobState) isDefault() bool {
	return j.lifecycle == (lifecycleTracker{}) && len(j.sources) == 0
}

type jobSourceEntry struct {
	jobID  string
	phase  Phase
	source JobCounterSource
}

// jobTracker is a lightweight value handle bound to a single (ProcessTracker, jobID).
// Value receivers keep handles comparable (tracker.Job("a") == tracker.Job("a")).
type jobTracker struct {
	proc  *ProcessTracker
	jobID string
}

func (j jobTracker) MarkRunning() {
	if j.proc == nil || strings.TrimSpace(j.jobID) == "" {
		return
	}
	j.proc.mu.Lock()
	defer j.proc.mu.Unlock()
	if j.proc.lifecycle.finalized {
		return
	}
	j.proc.ensureJobLocked(j.jobID).lifecycle.markRunning()
}

func (j jobTracker) SetPhase(phase Phase) {
	if j.proc == nil || strings.TrimSpace(j.jobID) == "" || isLegacyLifecyclePhase(phase) {
		return
	}
	j.proc.mu.Lock()
	defer j.proc.mu.Unlock()
	if j.proc.lifecycle.finalized {
		return
	}
	if phase == "" {
		js := j.proc.jobs[j.jobID]
		if js == nil {
			return
		}
		js.lifecycle.setPhase("")
		return
	}
	j.proc.ensureJobLocked(j.jobID).lifecycle.setPhase(phase)
}

func (j jobTracker) RegisterSource(phase Phase, source JobCounterSource) {
	if j.proc == nil || strings.TrimSpace(j.jobID) == "" || phase == "" || isLegacyLifecyclePhase(phase) {
		return
	}
	j.proc.mu.Lock()
	defer j.proc.mu.Unlock()
	if j.proc.lifecycle.finalized {
		return
	}
	js := j.proc.jobs[j.jobID]
	if source == nil {
		if js == nil || js.lifecycle.finalized {
			return
		}
		delete(js.sources, phase)
		j.proc.pruneJobLocked(j.jobID)
		return
	}
	if js != nil && js.lifecycle.finalized {
		return
	}
	js = j.proc.ensureJobLocked(j.jobID)
	if js.sources == nil {
		js.sources = make(map[Phase]JobCounterSource)
	}
	js.sources[phase] = source
}

func (j jobTracker) ClearSources() {
	if j.proc == nil || strings.TrimSpace(j.jobID) == "" {
		return
	}
	j.proc.mu.Lock()
	defer j.proc.mu.Unlock()
	if j.proc.lifecycle.finalized {
		return
	}
	js := j.proc.jobs[j.jobID]
	if js == nil || js.lifecycle.finalized {
		return
	}
	js.sources = nil
	j.proc.pruneJobLocked(j.jobID)
}

func (j jobTracker) MarkDraining() {
	if j.proc == nil || strings.TrimSpace(j.jobID) == "" {
		return
	}
	j.proc.mu.Lock()
	defer j.proc.mu.Unlock()
	if j.proc.lifecycle.finalized {
		return
	}
	j.proc.ensureJobLocked(j.jobID).lifecycle.markDraining()
}

func (j jobTracker) RecordFailure() {
	if j.proc == nil || strings.TrimSpace(j.jobID) == "" {
		return
	}
	j.proc.mu.Lock()
	defer j.proc.mu.Unlock()
	if j.proc.lifecycle.finalized {
		return
	}
	j.proc.ensureJobLocked(j.jobID).lifecycle.recordFailure()
}

func (j jobTracker) FinalizeLifecycleState(candidate LifecycleState) LifecycleState {
	if j.proc == nil || strings.TrimSpace(j.jobID) == "" {
		return resolveTerminalLifecycleState(false, candidate)
	}
	j.proc.mu.Lock()
	defer j.proc.mu.Unlock()
	js := j.proc.jobs[j.jobID]
	if j.proc.lifecycle.finalized {
		if js == nil {
			return LifecycleStateInitializing
		}
		return js.lifecycle.effectiveState(false)
	}
	if js != nil && js.lifecycle.finalized {
		return js.lifecycle.effectiveState(false)
	}
	return j.proc.ensureJobLocked(j.jobID).lifecycle.finalize(candidate)
}

func (j jobTracker) LifecycleState() LifecycleState {
	if j.proc == nil || strings.TrimSpace(j.jobID) == "" {
		return LifecycleStateInitializing
	}
	j.proc.mu.Lock()
	defer j.proc.mu.Unlock()
	inheritDraining := j.proc.inheritDrainingLocked()
	js := j.proc.jobs[j.jobID]
	if js == nil {
		return (lifecycleTracker{}).effectiveState(inheritDraining)
	}
	return js.lifecycle.effectiveState(inheritDraining)
}

func (j jobTracker) Phase() Phase {
	if j.proc == nil || strings.TrimSpace(j.jobID) == "" {
		return ""
	}
	j.proc.mu.Lock()
	defer j.proc.mu.Unlock()
	js := j.proc.jobs[j.jobID]
	if js == nil {
		return ""
	}
	return js.lifecycle.phase
}

// ProcessTracker is a thread-safe Reporter implementation for multi-job pipelines.
// Both *ProcessTracker returned by NewProcessTracker and zero-value &ProcessTracker{} are ready to use.
// Calling methods on a nil *ProcessTracker is safe.
type ProcessTracker struct {
	mu            sync.Mutex
	lifecycle     lifecycleTracker
	configuredIDs map[string]struct{}
	jobs          map[string]*jobState
}

var (
	_ JobCounterSource = JobCounterFunc(nil)
	_ JobReporter      = NoopJobReporter{}
	_ JobReporter      = jobTracker{}
	_ Reporter         = NoopReporter{}
	_ Reporter         = (*ProcessTracker)(nil)
)

// NewProcessTracker initializes a ProcessTracker pre-registered with jobIDs in
// LifecycleStateInitializing with no active execution phase.
// Blank IDs (strings.TrimSpace(id) == "") are ignored and duplicate IDs are deduplicated.
func NewProcessTracker(jobIDs ...string) *ProcessTracker {
	var configured map[string]struct{}
	for _, id := range jobIDs {
		if strings.TrimSpace(id) == "" {
			continue
		}
		if configured == nil {
			configured = make(map[string]struct{}, len(jobIDs))
		}
		configured[id] = struct{}{}
	}
	return &ProcessTracker{
		configuredIDs: configured,
		jobs:          make(map[string]*jobState, len(configured)),
	}
}

func (t *ProcessTracker) inheritDrainingLocked() bool {
	return !t.lifecycle.finalized && t.lifecycle.draining
}

func (t *ProcessTracker) ensureJobLocked(jobID string) *jobState {
	if t.jobs == nil {
		t.jobs = make(map[string]*jobState)
	}
	js := t.jobs[jobID]
	if js == nil {
		js = &jobState{}
		t.jobs[jobID] = js
	}
	return js
}

func (t *ProcessTracker) pruneJobLocked(jobID string) {
	if _, configured := t.configuredIDs[jobID]; configured {
		return
	}
	js := t.jobs[jobID]
	if js != nil && js.isDefault() {
		delete(t.jobs, jobID)
	}
}

// MarkRunning transitions the process lifecycle state to LifecycleStateRunning unless
// the process has already been finalized.
func (t *ProcessTracker) MarkRunning() {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.lifecycle.markRunning()
}

// SetPhase records the active global (process-scoped) execution phase, such as
// PhasePreflight (or "" to clear it once job-scoped phases take over).
// Non-empty valid execution phases also promote LifecycleStateInitializing to
// LifecycleStateRunning. Legacy schema_version 1 lifecycle Phase constants are
// ignored. Calls after FinalizeLifecycleState are no-ops.
func (t *ProcessTracker) SetPhase(phase Phase) {
	if t == nil || isLegacyLifecyclePhase(phase) {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.lifecycle.setPhase(phase)
}

// Job returns a JobReporter handle scoped to jobID without mutating state.
// If t is nil or strings.TrimSpace(jobID) == "", NoopJobReporter{} is returned.
func (t *ProcessTracker) Job(jobID string) JobReporter {
	if t == nil || strings.TrimSpace(jobID) == "" {
		return NoopJobReporter{}
	}
	return jobTracker{proc: t, jobID: jobID}
}

// MarkDraining transitions live process state reporting to LifecycleStateDraining
// unless a failure was already recorded or the tracker has been finalized.
// While the process is live and draining, non-finalized, non-failed jobs inherit
// LifecycleStateDraining while preserving their active execution Phase.
func (t *ProcessTracker) MarkDraining() {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.lifecycle.markDraining()
}

// RecordFailure marks the process as failed so live process state reporting returns
// LifecycleStateFailed and FinalizeLifecycleState preserves LifecycleStateFailed precedence.
func (t *ProcessTracker) RecordFailure() {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.lifecycle.recordFailure()
}

// FinalizeLifecycleState locks and returns the absorbing terminal lifecycle state
// using FAILED > INTERRUPTED > DONE precedence. Finalizing to LifecycleStateDone
// clears the active Phase, whereas LifecycleStateFailed and LifecycleStateInterrupted
// preserve the last active Phase. Subsequent mutators on the process and jobs are no-ops.
func (t *ProcessTracker) FinalizeLifecycleState(candidate LifecycleState) LifecycleState {
	if t == nil {
		return resolveTerminalLifecycleState(false, candidate)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.lifecycle.finalize(candidate)
}

// LifecycleState returns the effective lifecycle state of the process.
func (t *ProcessTracker) LifecycleState() LifecycleState {
	if t == nil {
		return LifecycleStateInitializing
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.lifecycle.effectiveState(false)
}

// Phase returns the active global (process-scoped) execution phase, or "" when none
// is active (including once job-scoped phases take over).
func (t *ProcessTracker) Phase() Phase {
	if t == nil {
		return ""
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.lifecycle.phase
}

// CollectRawCounters snapshots process and per-job state and registered sources under
// lock, then invokes each source outside the lock in deterministic (jobID, phase)
// order and populates per-job and aggregated process-level counters.
func (t *ProcessTracker) CollectRawCounters() RawCounters {
	if t == nil {
		return RawCounters{LifecycleState: LifecycleStateInitializing}
	}

	t.mu.Lock()
	procLifecycleState := t.lifecycle.effectiveState(false)
	procPhase := t.lifecycle.phase
	inheritDraining := t.inheritDrainingLocked()

	jobCap := max(len(t.configuredIDs), len(t.jobs))
	var jobs []JobRawCounters
	if jobCap > 0 {
		jobs = make([]JobRawCounters, 0, jobCap)
	}
	for id := range t.configuredIDs {
		var ls lifecycleTracker
		if js := t.jobs[id]; js != nil {
			ls = js.lifecycle
		}
		jobs = append(jobs, JobRawCounters{
			JobID:          id,
			LifecycleState: ls.effectiveState(inheritDraining),
			Phase:          ls.phase,
		})
	}
	var entries []jobSourceEntry
	for id, js := range t.jobs {
		if _, configured := t.configuredIDs[id]; !configured {
			jobs = append(jobs, JobRawCounters{
				JobID:          id,
				LifecycleState: js.lifecycle.effectiveState(inheritDraining),
				Phase:          js.lifecycle.phase,
			})
		}
		for phase, source := range js.sources {
			entries = append(entries, jobSourceEntry{
				jobID:  id,
				phase:  phase,
				source: source,
			})
		}
	}
	t.mu.Unlock()

	slices.SortFunc(jobs, func(a, b JobRawCounters) int {
		return cmp.Compare(a.JobID, b.JobID)
	})
	slices.SortFunc(entries, func(a, b jobSourceEntry) int {
		if c := cmp.Compare(a.jobID, b.jobID); c != 0 {
			return c
		}
		return cmp.Compare(a.phase, b.phase)
	})

	jobPos := 0
	for _, entry := range entries {
		jc := entry.source.CollectJobCounters()
		for jobPos < len(jobs) && jobs[jobPos].JobID < entry.jobID {
			jobPos++
		}
		if jobPos < len(jobs) && jobs[jobPos].JobID == entry.jobID {
			addJobCounters(&jobs[jobPos].Counters, jc)
		}
	}

	var total JobCounters
	for i := range jobs {
		addJobCounters(&total, jobs[i].Counters)
	}

	return RawCounters{
		LifecycleState: procLifecycleState,
		Phase:          procPhase,
		DatabasePairs:  len(jobs),
		DLQCount:       total.DLQCount,
		DLQByCategory:  total.DLQByCategory,
		Backfill:       total.Backfill,
		CDC:            total.CDC,
		DLQRetry:       total.DLQRetry,
		Lag:            total.Lag,
		Jobs:           jobs,
	}
}

func addJobCounters(dst *JobCounters, src JobCounters) {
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
