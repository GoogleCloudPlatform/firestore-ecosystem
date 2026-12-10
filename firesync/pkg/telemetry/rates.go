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

const (
	rateRingCapacity            = 65
	shortRateWindow             = 10 * time.Second
	longRateWindow              = 60 * time.Second
	minRateWindowSeconds        = 0.5
	minETAWindowSeconds         = 1.0
	etaWarmupThresholdSeconds   = 60.0
	defaultIdleLagWindowSeconds = 10.0
)

type rateSample struct {
	at  time.Time
	raw RawCounters
}

// RateTracker maintains a 65-sample chronological ring buffer of RawCounters to
// compute non-destructive rolling 10s/60s throughput rates, stall-aware backfill
// ETA, and rolling CDC lag averages. It is not safe for concurrent use without
// external synchronization.
type RateTracker struct {
	startedAt time.Time
	samples   [rateRingCapacity]rateSample
	head      int
	count     int
}

// NewRateTracker returns a RateTracker initialized with startedAt.
// If startedAt is zero, the first Record call latches startedAt to its timestamp.
func NewRateTracker(startedAt time.Time) *RateTracker {
	return &RateTracker{
		startedAt: startedAt,
	}
}

// Record stores a chronological RawCounters sample at timestamp now.
// Regressed timestamps earlier than the latest recorded sample are ignored,
// equal timestamps update the latest sample in place, and newer timestamps append
// into the 65-slot ring buffer.
func (rt *RateTracker) Record(now time.Time, raw RawCounters) {
	if rt == nil {
		return
	}
	// Rate windows only read Backfill, CDC, and Lag; dropping DLQRetry and Pairs
	// prevents the 65-sample ring from pinning caller-allocated structs and slices.
	raw.DLQRetry = nil
	raw.Pairs = nil
	if rt.startedAt.IsZero() {
		rt.startedAt = now
	}
	if rt.count == 0 {
		rt.samples[0] = rateSample{at: now, raw: raw}
		rt.head = 0
		rt.count = 1
		return
	}

	latestIdx := (rt.head + rt.count - 1) % rateRingCapacity
	latestAt := rt.samples[latestIdx].at
	if now.Before(latestAt) {
		return
	}
	if now.Equal(latestAt) {
		rt.samples[latestIdx] = rateSample{at: now, raw: raw}
		return
	}

	if rt.count < rateRingCapacity {
		insertIdx := (rt.head + rt.count) % rateRingCapacity
		rt.samples[insertIdx] = rateSample{at: now, raw: raw}
		rt.count++
		return
	}

	rt.samples[rt.head] = rateSample{at: now, raw: raw}
	rt.head = (rt.head + 1) % rateRingCapacity
}

// Compute builds a Snapshot from the current raw counters at timestamp now
// without mutating the tracker's recorded history.
func (rt *RateTracker) Compute(now time.Time, meta Metadata, raw RawCounters) Snapshot {
	startedAt := now
	if rt != nil && !rt.startedAt.IsZero() {
		startedAt = rt.startedAt
	}
	uptimeSeconds := max(0.0, now.Sub(startedAt).Seconds())

	bfTarget := clampNonNeg(raw.Backfill.TargetDocs)
	bfRead := clampNonNeg(raw.Backfill.DocsRead)
	bfApplied := clampNonNeg(raw.Backfill.DocsApplied)
	bfFailed := clampNonNeg(raw.Backfill.DocsFailed)
	bfDupSkipped := clampNonNeg(raw.Backfill.DuplicatesSkipped)
	bfDiscarded := clampNonNeg(raw.Backfill.DocsDiscarded)
	bfBytesRead := clampNonNeg(raw.Backfill.BytesRead)
	bfBatches := clampNonNeg(raw.Backfill.BatchesFlushed)
	bfRetries := clampNonNeg(raw.Backfill.SequentialRetries)

	bfCompleted := bfApplied + bfFailed + bfDupSkipped
	bfAccounted := bfCompleted + bfDiscarded
	bfInFlight := max(int64(0), bfRead-bfAccounted)

	cdcRead := clampNonNeg(raw.CDC.EventsRead)
	cdcReceived := clampNonNeg(raw.CDC.EventsReceived)
	cdcApplied := clampNonNeg(raw.CDC.EventsApplied)
	cdcFailed := clampNonNeg(raw.CDC.EventsFailed)
	cdcDupSkipped := clampNonNeg(raw.CDC.DuplicatesSkipped)
	cdcUpdatedThenDeleted := clampNonNeg(raw.CDC.UpdatedThenDeleted)
	cdcBytesRead := clampNonNeg(raw.CDC.BytesRead)
	cdcBatches := clampNonNeg(raw.CDC.BatchesFlushed)
	cdcRetries := clampNonNeg(raw.CDC.SequentialRetries)
	cdcInFlight := clampNonNeg(raw.CDC.InFlightEvents)

	dlqByCategory := DLQCategoryCounts{
		Transient: clampNonNeg(raw.DLQByCategory.Transient),
		Permanent: clampNonNeg(raw.DLQByCategory.Permanent),
		Unknown:   clampNonNeg(raw.DLQByCategory.Unknown),
	}

	var dlqRetry *DLQRetrySnapshot
	var retryFailed int64
	if raw.DLQRetry != nil {
		retryFailed = clampNonNeg(raw.DLQRetry.RecordsFailed)
		dlqRetry = &DLQRetrySnapshot{
			TargetPhase:         raw.DLQRetry.TargetPhase,
			ErrorCategoryFilter: raw.DLQRetry.ErrorCategoryFilter,
			RecordsTotal:        clampNonNeg(raw.DLQRetry.RecordsTotal),
			RecordsAttempted:    clampNonNeg(raw.DLQRetry.RecordsAttempted),
			RecordsSucceeded:    clampNonNeg(raw.DLQRetry.RecordsSucceeded),
			RecordsFailed:       retryFailed,
			RecordsRemaining:    clampNonNeg(raw.DLQRetry.RecordsRemaining),
			RecordsSkipped:      clampNonNeg(raw.DLQRetry.RecordsSkipped),
		}
	}

	base10 := rt.selectBaseline(now, shortRateWindow)
	base60 := rt.selectBaseline(now, longRateWindow)

	window10s := computeRateWindow(now, raw, base10)
	window60s := computeRateWindow(now, raw, base60)

	progressPct, etaSeconds := computeBackfillProgressAndETA(
		bfTarget, bfCompleted, uptimeSeconds, window60s, base60,
	)

	cdcLag := computeCDCLag(raw.Lag,
		lagWindow{windowSeconds: window10s.WindowSeconds, base: base10},
		lagWindow{windowSeconds: window60s.WindowSeconds, base: base60},
	)

	return Snapshot{
		SchemaVersion: SchemaVersion,
		PID:           meta.PID,
		Mode:          meta.Mode,
		DryRun:        meta.DryRun,
		Phase:         raw.Phase,
		StartedAt:     startedAt.UTC(),
		UpdatedAt:     now.UTC(),
		UptimeSeconds: uptimeSeconds,
		DatabasePairs: max(0, raw.DatabasePairs),
		InFlightDocs:  bfInFlight + cdcInFlight,
		DLQCount:      clampNonNeg(raw.DLQCount),
		DLQByCategory: dlqByCategory,
		ErrorsTotal:   bfFailed + cdcFailed + retryFailed,
		Rates: ThroughputRates{
			Window10s: window10s,
			Window60s: window60s,
		},
		Backfill: BackfillSnapshot{
			TargetDocs:        bfTarget,
			DocsRead:          bfRead,
			DocsApplied:       bfApplied,
			DocsFailed:        bfFailed,
			DuplicatesSkipped: bfDupSkipped,
			DocsDiscarded:     bfDiscarded,
			BytesRead:         bfBytesRead,
			BatchesFlushed:    bfBatches,
			SequentialRetries: bfRetries,
			InFlightDocs:      bfInFlight,
			ProgressPct:       progressPct,
			ETASeconds:        etaSeconds,
		},
		CDC: CDCSnapshot{
			EventsRead:         cdcRead,
			EventsReceived:     cdcReceived,
			EventsApplied:      cdcApplied,
			EventsFailed:       cdcFailed,
			DuplicatesSkipped:  cdcDupSkipped,
			UpdatedThenDeleted: cdcUpdatedThenDeleted,
			BytesRead:          cdcBytesRead,
			BatchesFlushed:     cdcBatches,
			SequentialRetries:  cdcRetries,
			InFlightEvents:     cdcInFlight,
			Lag:                cdcLag,
		},
		DLQRetry: dlqRetry,
	}
}

// selectBaseline returns a read-only pointer into rt.samples (valid until the next Record) or nil when no sample is at or before now.
func (rt *RateTracker) selectBaseline(now time.Time, window time.Duration) *rateSample {
	if rt == nil || rt.count == 0 {
		return nil
	}
	for i := rt.count - 1; i >= 0; i-- {
		idx := (rt.head + i) % rateRingCapacity
		if now.Sub(rt.samples[idx].at) >= window {
			return &rt.samples[idx]
		}
	}
	oldest := &rt.samples[rt.head]
	if now.Before(oldest.at) {
		return nil
	}
	return oldest
}

// computeRateWindow computes per-second throughput deltas against base.
// Windows shorter than minRateWindowSeconds (0.5s) still report their actual
// WindowSeconds while suppressing noisy division spikes to 0.0.
func computeRateWindow(now time.Time, curr RawCounters, base *rateSample) RateWindow {
	if base == nil {
		return RateWindow{}
	}
	elapsed := max(0.0, now.Sub(base.at).Seconds())
	w := RateWindow{
		WindowSeconds: elapsed,
	}
	if elapsed < minRateWindowSeconds {
		return w
	}
	w.BackfillReadDocsPerSec = float64(clampDelta(curr.Backfill.DocsRead, base.raw.Backfill.DocsRead)) / elapsed
	w.BackfillAppliedDocsPerSec = float64(clampDelta(curr.Backfill.DocsApplied, base.raw.Backfill.DocsApplied)) / elapsed
	w.BackfillReadBytesPerSec = float64(clampDelta(curr.Backfill.BytesRead, base.raw.Backfill.BytesRead)) / elapsed
	w.CDCReadEventsPerSec = float64(clampDelta(curr.CDC.EventsRead, base.raw.CDC.EventsRead)) / elapsed
	w.CDCAppliedEventsPerSec = float64(clampDelta(curr.CDC.EventsApplied, base.raw.CDC.EventsApplied)) / elapsed
	w.CDCReadBytesPerSec = float64(clampDelta(curr.CDC.BytesRead, base.raw.CDC.BytesRead)) / elapsed
	return w
}

// computeBackfillProgressAndETA derives progress_pct and eta_seconds from
// completed_docs (excluding discarded docs), returning (nil, nil) when target
// is unknown and (100.0, 0.0) once completed >= target. Lifetime-average ETA
// fallback is allowed only during <60s warm-up; once warmed up, a stalled 60s
// completion rate emits eta_seconds = nil instead of stale lifetime estimates.
func computeBackfillProgressAndETA(
	target, completed int64,
	uptimeSeconds float64,
	window60s RateWindow,
	base60 *rateSample,
) (*float64, *float64) {
	if target <= 0 {
		return nil, nil
	}
	if completed >= target {
		return float64Ptr(100.0), float64Ptr(0.0)
	}

	pct := float64(completed) * 100.0 / float64(target)
	remaining := float64(target - completed)

	var w60CompletedRate float64
	if base60 != nil && window60s.WindowSeconds >= minETAWindowSeconds {
		base60Completed := clampNonNeg(base60.raw.Backfill.DocsApplied) +
			clampNonNeg(base60.raw.Backfill.DocsFailed) +
			clampNonNeg(base60.raw.Backfill.DuplicatesSkipped)
		w60CompletedRate = float64(clampDelta(completed, base60Completed)) / window60s.WindowSeconds
	}

	if w60CompletedRate > 0 {
		return &pct, float64Ptr(remaining / w60CompletedRate)
	}

	warmedUp := uptimeSeconds >= etaWarmupThresholdSeconds || window60s.WindowSeconds >= etaWarmupThresholdSeconds
	if !warmedUp && uptimeSeconds >= minETAWindowSeconds && completed > 0 {
		lifetimeRate := float64(completed) / uptimeSeconds
		return &pct, float64Ptr(remaining / lifetimeRate)
	}

	return &pct, nil
}

type lagWindow struct {
	windowSeconds float64
	base          *rateSample
}

// computeCDCLag returns the first candidate window with recorded lag samples in
// priority order, falling back to an idle snapshot (WindowSeconds: 10.0,
// Samples: 0) when all candidates are nil or empty.
func computeCDCLag(curr LagAccumulators, candidates ...lagWindow) CDCLagSnapshot {
	for _, c := range candidates {
		if c.base == nil {
			continue
		}
		if lag := computeCDCLagWindow(c.windowSeconds, curr, c.base.raw.Lag); lag.Samples > 0 {
			return lag
		}
	}
	return CDCLagSnapshot{
		WindowSeconds: defaultIdleLagWindowSeconds,
	}
}

// computeCDCLagWindow computes split-integer delta averages for each of the
// five CDC lag stages over windowSeconds and sets Samples to the maximum
// positive delta count observed across all stages.
func computeCDCLagWindow(windowSeconds float64, curr, base LagAccumulators) CDCLagSnapshot {
	snap := CDCLagSnapshot{
		WindowSeconds: windowSeconds,
	}
	var maxSamples int64

	calc := func(c, b LagDurationSum) float64 {
		delta := c.Sub(b)
		if delta.Count <= 0 {
			return 0.0
		}
		if delta.Count > maxSamples {
			maxSamples = delta.Count
		}
		return delta.AvgMillis()
	}

	snap.EventToReadMs = calc(curr.EventToRead, base.EventToRead)
	snap.ReadToWorkerReceiveMs = calc(curr.ReadToWorkerReceive, base.ReadToWorkerReceive)
	snap.ReceiveToApplyMs = calc(curr.ReceiveToApply, base.ReceiveToApply)
	snap.EndToEndMs = calc(curr.EndToEnd, base.EndToEnd)
	snap.EndToEndWithRetryMs = calc(curr.EndToEndWithRetry, base.EndToEndWithRetry)
	snap.Samples = maxSamples
	return snap
}

func clampNonNeg(v int64) int64 {
	if v < 0 {
		return 0
	}
	return v
}

func clampDelta(curr, prev int64) int64 {
	d := clampNonNeg(curr) - clampNonNeg(prev)
	if d < 0 {
		return 0
	}
	return d
}

func float64Ptr(v float64) *float64 {
	return &v
}
