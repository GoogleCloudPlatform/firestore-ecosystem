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

import "time"

// SchemaVersion is the version of the JSON telemetry Snapshot schema.
const SchemaVersion = 1

// LifecycleState represents the process or job lifecycle state of a FireSync migration.
type LifecycleState string

const (
	LifecycleStateInitializing LifecycleState = "INITIALIZING"
	LifecycleStateRunning      LifecycleState = "RUNNING"
	LifecycleStateDraining     LifecycleState = "DRAINING"
	LifecycleStateDone         LifecycleState = "DONE"
	LifecycleStateInterrupted  LifecycleState = "INTERRUPTED"
	LifecycleStateFailed       LifecycleState = "FAILED"
)

// Phase identifies an active execution phase corresponding to a pipeline phase
// implementation, or "" when no execution phase is active.
type Phase string

const (
	// Active pipeline execution phases.
	PhasePreflight          Phase = "PREFLIGHT"
	PhaseCaptureResumeToken Phase = "CAPTURE_RESUME_TOKEN"
	PhaseBackfill           Phase = "BACKFILL"
	PhaseRetryDLQ           Phase = "RETRY_DLQ"
	PhaseStreamingCDC       Phase = "STREAMING_CDC"

	// TODO: Delete these legacy schema_version 1 lifecycle Phase constants once the
	// migration from legacy pkg/migration and schema_version 1 status/metrics to
	// the new pipeline and LifecycleState-based telemetry schema is complete.
	PhaseStarting    Phase = "STARTING"
	PhaseDraining    Phase = "DRAINING"
	PhaseDone        Phase = "DONE"
	PhaseInterrupted Phase = "INTERRUPTED"
	PhaseFailed      Phase = "FAILED"
)

// Snapshotter produces point-in-time telemetry snapshots.
type Snapshotter interface {
	SnapshotNow() Snapshot
}

const nanosPerSecond = int64(time.Second)

// LagDurationSum stores split-integer duration sums with canonical floor-division
// normalization: 0 <= Nanos < 1_000_000_000 (e.g., -1.5s => Seconds: -2, Nanos: 500_000_000).
type LagDurationSum struct {
	Seconds int64
	Nanos   int64
	Count   int64
}

// normalizeDurationParts converts (sec, nanos) into floor-division canonical
// form (0 <= nanos < 1e9) so negative NTP clock skew stays exact without
// leaking negative nanosecond remainders across adds or subtractions.
func normalizeDurationParts(sec, nanos int64) (int64, int64) {
	if nanos >= nanosPerSecond || nanos <= -nanosPerSecond {
		carry := nanos / nanosPerSecond
		nanos %= nanosPerSecond
		sec += carry
	}
	if nanos < 0 {
		nanos += nanosPerSecond
		sec--
	}
	return sec, nanos
}

// AddDuration adds d to s and increments Count, normalizing into canonical form.
// Calling AddDuration on a nil receiver is a no-op.
func (s *LagDurationSum) AddDuration(d time.Duration) {
	if s == nil {
		return
	}
	sec, nanos := normalizeDurationParts(s.Seconds, s.Nanos)
	dSec := int64(d) / nanosPerSecond
	dNanos := int64(d) % nanosPerSecond
	s.Seconds, s.Nanos = normalizeDurationParts(sec+dSec, nanos+dNanos)
	s.Count++
}

// Add returns the normalized sum of s and other.
func (s LagDurationSum) Add(other LagDurationSum) LagDurationSum {
	sSec, sNanos := normalizeDurationParts(s.Seconds, s.Nanos)
	oSec, oNanos := normalizeDurationParts(other.Seconds, other.Nanos)
	sec, nanos := normalizeDurationParts(sSec+oSec, sNanos+oNanos)
	return LagDurationSum{
		Seconds: sec,
		Nanos:   nanos,
		Count:   s.Count + other.Count,
	}
}

// Sub returns the normalized difference s - other, preserving negative duration skew
// and the exact signed Count delta.
func (s LagDurationSum) Sub(other LagDurationSum) LagDurationSum {
	sSec, sNanos := normalizeDurationParts(s.Seconds, s.Nanos)
	oSec, oNanos := normalizeDurationParts(other.Seconds, other.Nanos)
	sec, nanos := normalizeDurationParts(sSec-oSec, sNanos-oNanos)
	return LagDurationSum{
		Seconds: sec,
		Nanos:   nanos,
		Count:   s.Count - other.Count,
	}
}

// AvgMillis returns the mean duration in milliseconds, or 0.0 when Count <= 0.
func (s LagDurationSum) AvgMillis() float64 {
	if s.Count <= 0 {
		return 0.0
	}
	sec, nanos := normalizeDurationParts(s.Seconds, s.Nanos)
	return (float64(sec)*1e3 + float64(nanos)/1e6) / float64(s.Count)
}

// LagAccumulators holds cumulative duration sums for each CDC latency stage.
type LagAccumulators struct {
	EventToRead         LagDurationSum
	ReadToWorkerReceive LagDurationSum
	ReceiveToApply      LagDurationSum
	EndToEnd            LagDurationSum
	EndToEndWithRetry   LagDurationSum
}

// Add returns the element-wise sum of a and other.
func (a LagAccumulators) Add(other LagAccumulators) LagAccumulators {
	return LagAccumulators{
		EventToRead:         a.EventToRead.Add(other.EventToRead),
		ReadToWorkerReceive: a.ReadToWorkerReceive.Add(other.ReadToWorkerReceive),
		ReceiveToApply:      a.ReceiveToApply.Add(other.ReceiveToApply),
		EndToEnd:            a.EndToEnd.Add(other.EndToEnd),
		EndToEndWithRetry:   a.EndToEndWithRetry.Add(other.EndToEndWithRetry),
	}
}

// BackfillCounters holds cumulative raw counters for the backfill phase.
type BackfillCounters struct {
	TargetDocs        int64
	DocsRead          int64
	DocsApplied       int64
	DocsFailed        int64
	DuplicatesSkipped int64
	DocsDiscarded     int64
	BytesRead         int64
	BatchesFlushed    int64
	SequentialRetries int64
}

// CDCCounters holds cumulative raw counters for the change-stream CDC phase.
type CDCCounters struct {
	EventsRead         int64
	EventsReceived     int64
	EventsApplied      int64
	EventsFailed       int64
	DuplicatesSkipped  int64
	UpdatedThenDeleted int64
	BytesRead          int64
	BatchesFlushed     int64
	SequentialRetries  int64
	InFlightEvents     int64
}

// DLQCategoryCounts holds active unresolved DLQ document counts grouped by error category.
type DLQCategoryCounts struct {
	Transient int64 `json:"transient"`
	Permanent int64 `json:"permanent"`
	Unknown   int64 `json:"unknown"`
}

// DLQRetryCounters holds raw point-in-time counters for a standalone or inline
// DLQ retry pass.
type DLQRetryCounters struct {
	TargetPhase         string
	ErrorCategoryFilter string
	RecordsTotal        int64
	RecordsAttempted    int64
	RecordsSucceeded    int64
	RecordsFailed       int64
	RecordsRemaining    int64
	RecordsSkipped      int64
}

// JobRawCounters holds the point-in-time lifecycle state, active execution
// phase, and aggregated raw counters for a single database job.
type JobRawCounters struct {
	// JobID is the unique identifier for the database job within the process.
	JobID string

	// LifecycleState is the effective lifecycle state for this job. While the process
	// is live and draining, non-finalized, non-failed jobs inherit LifecycleStateDraining.
	LifecycleState LifecycleState

	// Phase is the active job-scoped execution phase. It is preserved on
	// LifecycleStateDraining, LifecycleStateInterrupted, and LifecycleStateFailed for
	// diagnostics, and is "" when idle or LifecycleStateDone.
	Phase Phase

	// Counters holds point-in-time raw counters summed across all registered
	// phase sources for this job (DLQRetry is nil unless a source reports one).
	Counters JobCounters
}

// RawCounters is the point-in-time counter input sampled by RateTracker and Sampler.
type RawCounters struct {
	// LifecycleState is the effective process-level lifecycle state
	// (LifecycleStateInitializing by default, or "" in zero-value structs and
	// legacy schema_version 1 pkg/migration snapshots).
	LifecycleState LifecycleState

	// Phase is the active global (process-scoped) execution phase, such as
	// PhasePreflight. Some execution phases can be global (process-scoped) and are
	// tracked here; Phase is "" once job-scoped phases (such as
	// PhaseCaptureResumeToken, PhaseBackfill, PhaseRetryDLQ, and
	// PhaseStreamingCDC) take over in Jobs[i].Phase, preserved on process-level
	// LifecycleStateDraining, LifecycleStateInterrupted, and LifecycleStateFailed for
	// diagnostics, cleared on LifecycleStateDone, and still populated by legacy
	// schema_version 1 pkg/migration snapshots until retired.
	Phase Phase

	// DatabasePairs is the total number of database jobs tracked in the process
	// (populated as len(Jobs) for schema_version 1 compatibility).
	DatabasePairs int

	// DLQCount is the active unresolved DLQ document count summed across all jobs.
	DLQCount int64

	// DLQByCategory holds active unresolved DLQ document counts summed across
	// all jobs and grouped by error category.
	DLQByCategory DLQCategoryCounts

	// Backfill holds cumulative backfill counters summed across all jobs.
	Backfill BackfillCounters

	// CDC holds cumulative change-stream CDC counters summed across all jobs.
	CDC CDCCounters

	// DLQRetry holds aggregated DLQ retry pass counters across all jobs, or
	// nil when no job reports a retry pass.
	DLQRetry *DLQRetryCounters

	// Lag holds cumulative CDC stage latency duration sums aggregated across all jobs.
	Lag LagAccumulators

	// Jobs holds per-job state and aggregated raw counters sorted by JobID
	// ascending, or nil when untracked (zero-job ProcessTracker) or produced by
	// legacy pkg/migration.
	Jobs []JobRawCounters
}

// Metadata holds static run-level attributes attached to every Snapshot.
type Metadata struct {
	PID    int
	Mode   string
	DryRun bool
}

// Snapshot is the schema_version 1 JSON telemetry representation.
type Snapshot struct {
	SchemaVersion int               `json:"schema_version"`
	PID           int               `json:"pid"`
	Mode          string            `json:"mode"`
	DryRun        bool              `json:"dry_run"`
	Phase         Phase             `json:"phase"`
	StartedAt     time.Time         `json:"started_at"`
	UpdatedAt     time.Time         `json:"updated_at"`
	UptimeSeconds float64           `json:"uptime_seconds"`
	DatabasePairs int               `json:"database_pairs"`
	InFlightDocs  int64             `json:"in_flight_docs"`
	DLQCount      int64             `json:"dlq_count"`
	DLQByCategory DLQCategoryCounts `json:"dlq_by_category"`
	ErrorsTotal   int64             `json:"errors_total"`
	Rates         ThroughputRates   `json:"rates"`
	Backfill      BackfillSnapshot  `json:"backfill"`
	CDC           CDCSnapshot       `json:"cdc"`
	DLQRetry      *DLQRetrySnapshot `json:"dlq_retry,omitempty"`
}

// DLQRetrySnapshot holds clamped progress counters for a standalone or inline
// DLQ retry pass.
type DLQRetrySnapshot struct {
	TargetPhase         string `json:"target_phase"`
	ErrorCategoryFilter string `json:"error_category_filter"`
	RecordsTotal        int64  `json:"records_total"`
	RecordsAttempted    int64  `json:"records_attempted"`
	RecordsSucceeded    int64  `json:"records_succeeded"`
	RecordsFailed       int64  `json:"records_failed"`
	RecordsRemaining    int64  `json:"records_remaining"`
	RecordsSkipped      int64  `json:"records_skipped"`
}

// ThroughputRates holds 10-second and 60-second rolling throughput windows.
type ThroughputRates struct {
	Window10s RateWindow `json:"window_10s"`
	Window60s RateWindow `json:"window_60s"`
}

// RateWindow reports rolling per-second rates over WindowSeconds.
type RateWindow struct {
	WindowSeconds             float64 `json:"window_seconds"`
	BackfillReadDocsPerSec    float64 `json:"backfill_read_docs_per_sec"`
	BackfillAppliedDocsPerSec float64 `json:"backfill_applied_docs_per_sec"`
	BackfillReadBytesPerSec   float64 `json:"backfill_read_bytes_per_sec"`
	CDCReadEventsPerSec       float64 `json:"cdc_read_events_per_sec"`
	CDCAppliedEventsPerSec    float64 `json:"cdc_applied_events_per_sec"`
	CDCReadBytesPerSec        float64 `json:"cdc_read_bytes_per_sec"`
}

// BackfillSnapshot holds clamped backfill counters, progress percentage, and ETA.
type BackfillSnapshot struct {
	TargetDocs        int64    `json:"target_docs"`
	DocsRead          int64    `json:"docs_read"`
	DocsApplied       int64    `json:"docs_applied"`
	DocsFailed        int64    `json:"docs_failed"`
	DuplicatesSkipped int64    `json:"duplicates_skipped"`
	DocsDiscarded     int64    `json:"docs_discarded"`
	BytesRead         int64    `json:"bytes_read"`
	BatchesFlushed    int64    `json:"batches_flushed"`
	SequentialRetries int64    `json:"sequential_retries"`
	InFlightDocs      int64    `json:"in_flight_docs"`
	ProgressPct       *float64 `json:"progress_pct"`
	ETASeconds        *float64 `json:"eta_seconds"`
}

// CDCSnapshot holds clamped CDC counters and rolling lag metrics.
type CDCSnapshot struct {
	EventsRead         int64          `json:"events_read"`
	EventsReceived     int64          `json:"events_received"`
	EventsApplied      int64          `json:"events_applied"`
	EventsFailed       int64          `json:"events_failed"`
	DuplicatesSkipped  int64          `json:"duplicates_skipped"`
	UpdatedThenDeleted int64          `json:"updated_then_deleted"`
	BytesRead          int64          `json:"bytes_read"`
	BatchesFlushed     int64          `json:"batches_flushed"`
	SequentialRetries  int64          `json:"sequential_retries"`
	InFlightEvents     int64          `json:"in_flight_events"`
	Lag                CDCLagSnapshot `json:"lag"`
}

// CDCLagSnapshot reports rolling average CDC stage latencies in milliseconds.
type CDCLagSnapshot struct {
	WindowSeconds         float64 `json:"window_seconds"`
	Samples               int64   `json:"samples"`
	EventToReadMs         float64 `json:"event_to_read_ms"`
	ReadToWorkerReceiveMs float64 `json:"read_to_worker_receive_ms"`
	ReceiveToApplyMs      float64 `json:"receive_to_apply_ms"`
	EndToEndMs            float64 `json:"end_to_end_ms"`
	EndToEndWithRetryMs   float64 `json:"end_to_end_with_retry_ms"`
}
