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

// JobReporter tracks the independent lifecycle process state, active execution
// phase, and counter sources for a single database job.
type JobReporter interface {
	MarkRunning()
	SetPhase(phase Phase)
	RegisterSource(phase Phase, source JobCounterSource)
	ClearSources()
	MarkDraining()
	RecordFailure()
	FinalizeProcessState(candidate ProcessState) ProcessState
	ProcessState() ProcessState
	Phase() Phase
}

// Reporter tracks the process-level lifecycle process state and active process-scoped
// execution phase, provides per-job reporters, and aggregates raw counters
// across database jobs for Sampler consumption.
type Reporter interface {
	MarkRunning()
	SetPhase(phase Phase)
	Job(jobID string) JobReporter
	MarkDraining()
	RecordFailure()
	FinalizeProcessState(candidate ProcessState) ProcessState
	ProcessState() ProcessState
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
func (NoopJobReporter) FinalizeProcessState(candidate ProcessState) ProcessState {
	return resolveTerminalProcessState(false, candidate)
}
func (NoopJobReporter) ProcessState() ProcessState { return ProcessStateInitializing }
func (NoopJobReporter) Phase() Phase               { return "" }

// NoopReporter is a stateless Reporter implementation that ignores all mutators.
// Value-receiver methods ensure both NoopReporter{} and &NoopReporter{} satisfy Reporter.
type NoopReporter struct{}

func (NoopReporter) MarkRunning()           {}
func (NoopReporter) SetPhase(Phase)         {}
func (NoopReporter) Job(string) JobReporter { return NoopJobReporter{} }
func (NoopReporter) MarkDraining()          {}
func (NoopReporter) RecordFailure()         {}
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
// with no active phase. Newly allocated jobState entries MUST keep zero
// lifecycleState{} until a lifecycle mutator runs so jobState.isDefault()
// accurately distinguishes source-only dynamic jobs for pruning on ClearSources().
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

type jobState struct {
	lifecycle lifecycleState
	sources   map[Phase]JobCounterSource
}

func (j *jobState) isDefault() bool {
	return j.lifecycle == (lifecycleState{}) && len(j.sources) == 0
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
	if j.proc.processState.finalized {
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
	if j.proc.processState.finalized {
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
	if j.proc.processState.finalized {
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
	if j.proc.processState.finalized {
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
	if j.proc.processState.finalized {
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
	if j.proc.processState.finalized {
		return
	}
	j.proc.ensureJobLocked(j.jobID).lifecycle.recordFailure()
}

func (j jobTracker) FinalizeProcessState(candidate ProcessState) ProcessState {
	if j.proc == nil || strings.TrimSpace(j.jobID) == "" {
		return resolveTerminalProcessState(false, candidate)
	}
	j.proc.mu.Lock()
	defer j.proc.mu.Unlock()
	js := j.proc.jobs[j.jobID]
	if j.proc.processState.finalized {
		if js == nil {
			return ProcessStateInitializing
		}
		return js.lifecycle.effectiveProcessState(false)
	}
	if js != nil && js.lifecycle.finalized {
		return js.lifecycle.effectiveProcessState(false)
	}
	return j.proc.ensureJobLocked(j.jobID).lifecycle.finalize(candidate)
}

func (j jobTracker) ProcessState() ProcessState {
	if j.proc == nil || strings.TrimSpace(j.jobID) == "" {
		return ProcessStateInitializing
	}
	j.proc.mu.Lock()
	defer j.proc.mu.Unlock()
	inheritDraining := j.proc.inheritDrainingLocked()
	js := j.proc.jobs[j.jobID]
	if js == nil {
		return (lifecycleState{}).effectiveProcessState(inheritDraining)
	}
	return js.lifecycle.effectiveProcessState(inheritDraining)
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
	processState  lifecycleState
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
// ProcessStateInitializing with no active execution phase.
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
	return !t.processState.finalized && t.processState.draining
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

// MarkRunning transitions the process lifecycle state to ProcessStateRunning unless
// the process has already been finalized.
func (t *ProcessTracker) MarkRunning() {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.processState.markRunning()
}

// SetPhase records the active global (process-scoped) execution phase, such as
// PhasePreflight (or "" to clear it once job-scoped phases take over).
// Non-empty valid execution phases also promote ProcessStateInitializing to
// ProcessStateRunning. Legacy schema_version 1 lifecycle Phase constants are
// ignored. Calls after FinalizeProcessState are no-ops.
func (t *ProcessTracker) SetPhase(phase Phase) {
	if t == nil || isLegacyLifecyclePhase(phase) {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.processState.setPhase(phase)
}

// Job returns a JobReporter handle scoped to jobID without mutating state.
// If t is nil or strings.TrimSpace(jobID) == "", NoopJobReporter{} is returned.
func (t *ProcessTracker) Job(jobID string) JobReporter {
	if t == nil || strings.TrimSpace(jobID) == "" {
		return NoopJobReporter{}
	}
	return jobTracker{proc: t, jobID: jobID}
}

// MarkDraining transitions live process state reporting to ProcessStateDraining
// unless a failure was already recorded or the tracker has been finalized.
// While the process is live and draining, non-finalized, non-failed jobs inherit
// ProcessStateDraining while preserving their active execution Phase.
func (t *ProcessTracker) MarkDraining() {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.processState.markDraining()
}

// RecordFailure marks the process as failed so live process state reporting returns
// ProcessStateFailed and FinalizeProcessState preserves ProcessStateFailed precedence.
func (t *ProcessTracker) RecordFailure() {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.processState.recordFailure()
}

// FinalizeProcessState locks and returns the absorbing terminal process state
// using FAILED > INTERRUPTED > DONE precedence. Finalizing to ProcessStateDone
// clears the active Phase, whereas ProcessStateFailed and ProcessStateInterrupted
// preserve the last active Phase. Subsequent mutators on the process and jobs are no-ops.
func (t *ProcessTracker) FinalizeProcessState(candidate ProcessState) ProcessState {
	if t == nil {
		return resolveTerminalProcessState(false, candidate)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.processState.finalize(candidate)
}

// ProcessState returns the effective lifecycle process state of the process.
func (t *ProcessTracker) ProcessState() ProcessState {
	if t == nil {
		return ProcessStateInitializing
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.processState.effectiveProcessState(false)
}

// Phase returns the active global (process-scoped) execution phase, or "" when none
// is active (including once job-scoped phases take over).
func (t *ProcessTracker) Phase() Phase {
	if t == nil {
		return ""
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.processState.phase
}

// CollectRawCounters snapshots process and per-job state and registered sources under
// lock, then invokes each source outside the lock in deterministic (jobID, phase)
// order and populates per-job and aggregated process-level counters.
func (t *ProcessTracker) CollectRawCounters() RawCounters {
	if t == nil {
		return RawCounters{ProcessState: ProcessStateInitializing}
	}

	t.mu.Lock()
	procProcessState := t.processState.effectiveProcessState(false)
	procPhase := t.processState.phase
	inheritDraining := t.inheritDrainingLocked()

	jobCap := max(len(t.configuredIDs), len(t.jobs))
	var jobs []JobRawCounters
	if jobCap > 0 {
		jobs = make([]JobRawCounters, 0, jobCap)
	}
	for id := range t.configuredIDs {
		var ls lifecycleState
		if js := t.jobs[id]; js != nil {
			ls = js.lifecycle
		}
		jobs = append(jobs, JobRawCounters{
			JobID:        id,
			ProcessState: ls.effectiveProcessState(inheritDraining),
			Phase:        ls.phase,
		})
	}
	var entries []jobSourceEntry
	for id, js := range t.jobs {
		if _, configured := t.configuredIDs[id]; !configured {
			jobs = append(jobs, JobRawCounters{
				JobID:        id,
				ProcessState: js.lifecycle.effectiveProcessState(inheritDraining),
				Phase:        js.lifecycle.phase,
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
		ProcessState:  procProcessState,
		Phase:         procPhase,
		DatabasePairs: len(jobs),
		DLQCount:      total.DLQCount,
		DLQByCategory: total.DLQByCategory,
		Backfill:      total.Backfill,
		CDC:           total.CDC,
		DLQRetry:      total.DLQRetry,
		Lag:           total.Lag,
		Jobs:          jobs,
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
