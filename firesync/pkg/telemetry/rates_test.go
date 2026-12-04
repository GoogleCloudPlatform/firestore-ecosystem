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
	"encoding/json"
	"maps"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
)

func mapKeys(v any) []string {
	m, ok := v.(map[string]any)
	if !ok {
		return nil
	}
	return slices.Sorted(maps.Keys(m))
}

func TestLagDurationSumArithmeticAndPrecision(t *testing.T) {
	t.Parallel()

	var nilSum *LagDurationSum
	nilSum.AddDuration(5 * time.Second)

	for _, tc := range []struct {
		name      string
		d         time.Duration
		want      LagDurationSum
		wantAvgMs float64
	}{
		{name: "zero", d: 0, want: LagDurationSum{Count: 1}, wantAvgMs: 0},
		{name: "neg_1500ms", d: -1500 * time.Millisecond, want: LagDurationSum{Seconds: -2, Nanos: 500_000_000, Count: 1}, wantAvgMs: -1500},
		{name: "neg_250ms", d: -250 * time.Millisecond, want: LagDurationSum{Seconds: -1, Nanos: 750_000_000, Count: 1}, wantAvgMs: -250},
		{name: "min_int64", d: time.Duration(math.MinInt64), want: LagDurationSum{Seconds: -9223372037, Nanos: 145_224_192, Count: 1}, wantAvgMs: -9_223_372_036_854.775808},
		{name: "max_int64", d: time.Duration(math.MaxInt64), want: LagDurationSum{Seconds: 9223372036, Nanos: 854_775_807, Count: 1}, wantAvgMs: 9_223_372_036_854.775807},
	} {
		t.Run("AddDuration/"+tc.name, func(t *testing.T) {
			t.Parallel()
			var sum LagDurationSum
			sum.AddDuration(tc.d)
			if diff := cmp.Diff(tc.want, sum); diff != "" {
				t.Errorf("AddDuration(%v) mismatch (-want +got):\n%s", tc.d, diff)
			}
			if diff := cmp.Diff(tc.wantAvgMs, sum.AvgMillis(), approxFloat); diff != "" {
				t.Errorf("AvgMillis() mismatch (-want +got):\n%s", diff)
			}
		})
	}

	// Add/Sub normalization on unnormalized inputs and signed Count delta.
	a := LagDurationSum{Seconds: 1, Nanos: 1_750_000_000, Count: 3} // 2.75s
	b := LagDurationSum{Seconds: -1, Nanos: -500_000_000, Count: 5} // -1.5s
	if diff := cmp.Diff(LagDurationSum{Seconds: 1, Nanos: 250_000_000, Count: 8}, a.Add(b)); diff != "" {
		t.Errorf("a.Add(b) mismatch (-want +got):\n%s", diff)
	}
	diffSub := b.Sub(a) // -1.5s - 2.75s = -4.25s => {-5, 750000000, 2}
	if diff := cmp.Diff(LagDurationSum{Seconds: -5, Nanos: 750_000_000, Count: 2}, diffSub); diff != "" {
		t.Errorf("b.Sub(a) mismatch (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(-2125.0, diffSub.AvgMillis(), approxFloat); diff != "" {
		t.Errorf("b.Sub(a).AvgMillis() mismatch (-want +got):\n%s", diff)
	}
	negCountDiff := a.Sub(b) // 2.75s - (-1.5s) = 4.25s, Count = -2
	if diff := cmp.Diff(LagDurationSum{Seconds: 4, Nanos: 250_000_000, Count: -2}, negCountDiff); diff != "" {
		t.Errorf("a.Sub(b) mismatch (-want +got):\n%s", diff)
	}
	if avg := negCountDiff.AvgMillis(); avg != 0.0 {
		t.Fatalf("AvgMillis() with negative Count = %v, want 0.0", avg)
	}
	if avg := (LagDurationSum{Seconds: 10, Count: 0}).AvgMillis(); avg != 0.0 {
		t.Fatalf("AvgMillis() with zero Count = %v, want 0.0", avg)
	}

	// High-magnitude sum (>300 years, would overflow int64 ns) retains split-integer AvgMillis precision.
	huge := LagDurationSum{Seconds: 10_000_000_000, Nanos: 500_000_000, Count: 2}
	if diff := cmp.Diff(5_000_000_000_250.0, huge.AvgMillis(), approxFloat); diff != "" {
		t.Errorf("huge.AvgMillis() mismatch (-want +got):\n%s", diff)
	}

	acc1 := LagAccumulators{
		EventToRead:         LagDurationSum{Seconds: 1, Nanos: 200_000_000, Count: 1},
		ReadToWorkerReceive: LagDurationSum{Seconds: 2, Nanos: 300_000_000, Count: 2},
		ReceiveToApply:      LagDurationSum{Seconds: 3, Nanos: 400_000_000, Count: 3},
		EndToEnd:            LagDurationSum{Seconds: 6, Nanos: 900_000_000, Count: 1},
		EndToEndWithRetry:   LagDurationSum{Seconds: 7, Nanos: 500_000_000, Count: 1},
	}
	acc2 := LagAccumulators{
		EventToRead:         LagDurationSum{Seconds: 0, Nanos: 900_000_000, Count: 2},
		ReadToWorkerReceive: LagDurationSum{Seconds: 1, Nanos: 800_000_000, Count: 1},
		ReceiveToApply:      LagDurationSum{Seconds: 0, Nanos: 700_000_000, Count: 4},
		EndToEnd:            LagDurationSum{Seconds: 3, Nanos: 400_000_000, Count: 2},
		EndToEndWithRetry:   LagDurationSum{Seconds: 4, Nanos: 600_000_000, Count: 2},
	}
	wantAcc := LagAccumulators{
		EventToRead:         LagDurationSum{Seconds: 2, Nanos: 100_000_000, Count: 3},
		ReadToWorkerReceive: LagDurationSum{Seconds: 4, Nanos: 100_000_000, Count: 3},
		ReceiveToApply:      LagDurationSum{Seconds: 4, Nanos: 100_000_000, Count: 7},
		EndToEnd:            LagDurationSum{Seconds: 10, Nanos: 300_000_000, Count: 3},
		EndToEndWithRetry:   LagDurationSum{Seconds: 12, Nanos: 100_000_000, Count: 3},
	}
	if diff := cmp.Diff(wantAcc, acc1.Add(acc2)); diff != "" {
		t.Errorf("LagAccumulators.Add mismatch (-want +got):\n%s", diff)
	}
}

func TestSnapshotJSONSerializationContract(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC)
	rt := NewRateTracker(t0)

	// TargetDocs == 0 => progress_pct and eta_seconds must serialize as explicit JSON null.
	snapNil := rt.Compute(t0.Add(5*time.Second), Metadata{PID: 42, Mode: "live", DryRun: true}, RawCounters{
		Phase: PhaseBackfill, DatabasePairs: 2,
	})
	rawNil, err := json.Marshal(snapNil)
	if err != nil {
		t.Fatalf("json.Marshal(snapNil) error = %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(rawNil, &decoded); err != nil {
		t.Fatalf("json.Unmarshal error = %v", err)
	}
	if decoded["schema_version"] != float64(1) {
		t.Fatalf("schema_version = %v, want 1", decoded["schema_version"])
	}

	ratesMap, _ := decoded["rates"].(map[string]any)
	bfMap, _ := decoded["backfill"].(map[string]any)
	cdcMap, _ := decoded["cdc"].(map[string]any)
	wantRateKeys := []string{
		"backfill_applied_docs_per_sec", "backfill_read_bytes_per_sec", "backfill_read_docs_per_sec",
		"cdc_applied_events_per_sec", "cdc_read_bytes_per_sec", "cdc_read_events_per_sec", "window_seconds",
	}
	for _, kc := range []struct {
		name string
		got  []string
		want []string
	}{
		{name: "top", got: mapKeys(decoded), want: []string{"backfill", "cdc", "database_pairs", "dlq_by_category", "dlq_count", "dry_run", "errors_total", "in_flight_docs", "mode", "phase", "pid", "rates", "schema_version", "started_at", "updated_at", "uptime_seconds"}},
		{name: "dlq_by_category", got: mapKeys(decoded["dlq_by_category"]), want: []string{"permanent", "transient", "unknown"}},
		{name: "rates", got: mapKeys(ratesMap), want: []string{"window_10s", "window_60s"}},
		{name: "rates.window_10s", got: mapKeys(ratesMap["window_10s"]), want: wantRateKeys},
		{name: "rates.window_60s", got: mapKeys(ratesMap["window_60s"]), want: wantRateKeys},
		{name: "backfill", got: mapKeys(bfMap), want: []string{"batches_flushed", "bytes_read", "docs_applied", "docs_discarded", "docs_failed", "docs_read", "duplicates_skipped", "eta_seconds", "in_flight_docs", "progress_pct", "sequential_retries", "target_docs"}},
		{name: "cdc", got: mapKeys(cdcMap), want: []string{"batches_flushed", "bytes_read", "duplicates_skipped", "events_applied", "events_failed", "events_read", "events_received", "in_flight_events", "lag", "sequential_retries", "updated_then_deleted"}},
		{name: "cdc.lag", got: mapKeys(cdcMap["lag"]), want: []string{"end_to_end_ms", "end_to_end_with_retry_ms", "event_to_read_ms", "read_to_worker_receive_ms", "receive_to_apply_ms", "samples", "window_seconds"}},
	} {
		if diff := cmp.Diff(kc.want, kc.got); diff != "" {
			t.Errorf("%s JSON keys mismatch (-want +got):\n%s", kc.name, diff)
		}
	}
	if bfMap["progress_pct"] != nil || bfMap["eta_seconds"] != nil {
		t.Fatalf("TargetDocs==0 produced (%v, %v), want explicit (nil, nil)", bfMap["progress_pct"], bfMap["eta_seconds"])
	}

	// Completed backfill => progress_pct: 100.0 and eta_seconds: 0.0 (not null, not omitted).
	snapDone := rt.Compute(t0.Add(10*time.Second), Metadata{PID: 42, Mode: "live"}, RawCounters{
		Phase: PhaseDone, Backfill: BackfillCounters{TargetDocs: 100, DocsApplied: 100},
	})
	rawDone, err := json.Marshal(snapDone)
	if err != nil {
		t.Fatalf("json.Marshal(snapDone) error = %v", err)
	}
	var decodedDone map[string]any
	if err := json.Unmarshal(rawDone, &decodedDone); err != nil {
		t.Fatalf("json.Unmarshal(snapDone) error = %v", err)
	}
	bfDone, _ := decodedDone["backfill"].(map[string]any)
	if bfDone["progress_pct"] != 100.0 || bfDone["eta_seconds"] != 0.0 {
		t.Fatalf("completed backfill = (%v, %v), want (100.0, 0.0)", bfDone["progress_pct"], bfDone["eta_seconds"])
	}

	// Non-nil DLQRetry in PhaseRetryDLQ includes "dlq_retry" with exact 8 keys and "phase": "RETRY_DLQ".
	snapRetry := rt.Compute(t0.Add(15*time.Second), Metadata{PID: 42, Mode: "retry-dlq"}, RawCounters{
		Phase:         PhaseRetryDLQ,
		DLQCount:      6,
		DLQByCategory: DLQCategoryCounts{Transient: 3, Permanent: 2, Unknown: 1},
		DLQRetry: &DLQRetryCounters{
			TargetPhase:         "BACKFILL",
			ErrorCategoryFilter: "transient",
			RecordsTotal:        10,
			RecordsAttempted:    8,
			RecordsSucceeded:    5,
			RecordsFailed:       2,
			RecordsRemaining:    2,
			RecordsSkipped:      1,
		},
	})
	rawRetry, err := json.Marshal(snapRetry)
	if err != nil {
		t.Fatalf("json.Marshal(snapRetry) error = %v", err)
	}
	var decodedRetry map[string]any
	if err := json.Unmarshal(rawRetry, &decodedRetry); err != nil {
		t.Fatalf("json.Unmarshal(snapRetry) error = %v", err)
	}
	if decodedRetry["phase"] != "RETRY_DLQ" {
		t.Fatalf("phase = %v, want %q", decodedRetry["phase"], "RETRY_DLQ")
	}
	wantTopWithRetry := []string{"backfill", "cdc", "database_pairs", "dlq_by_category", "dlq_count", "dlq_retry", "dry_run", "errors_total", "in_flight_docs", "mode", "phase", "pid", "rates", "schema_version", "started_at", "updated_at", "uptime_seconds"}
	if diff := cmp.Diff(wantTopWithRetry, mapKeys(decodedRetry)); diff != "" {
		t.Errorf("top-level keys with dlq_retry mismatch (-want +got):\n%s", diff)
	}
	wantDLQRetryKeys := []string{"error_category_filter", "records_attempted", "records_failed", "records_remaining", "records_skipped", "records_succeeded", "records_total", "target_phase"}
	if diff := cmp.Diff(wantDLQRetryKeys, mapKeys(decodedRetry["dlq_retry"])); diff != "" {
		t.Errorf("dlq_retry JSON keys mismatch (-want +got):\n%s", diff)
	}

	// Non-nil zero-value &DLQRetryCounters{} still emits "dlq_retry" object (not omitted by omitempty).
	snapZeroRetry := rt.Compute(t0.Add(20*time.Second), Metadata{PID: 42, Mode: "retry-dlq"}, RawCounters{
		Phase:    PhaseRetryDLQ,
		DLQRetry: &DLQRetryCounters{},
	})
	rawZeroRetry, err := json.Marshal(snapZeroRetry)
	if err != nil {
		t.Fatalf("json.Marshal(snapZeroRetry) error = %v", err)
	}
	var decodedZeroRetry map[string]any
	if err := json.Unmarshal(rawZeroRetry, &decodedZeroRetry); err != nil {
		t.Fatalf("json.Unmarshal(snapZeroRetry) error = %v", err)
	}
	if diff := cmp.Diff(wantDLQRetryKeys, mapKeys(decodedZeroRetry["dlq_retry"])); diff != "" {
		t.Errorf("zero dlq_retry JSON keys mismatch (-want +got):\n%s", diff)
	}
}

func TestRateTrackerBackfillCompletedAccountedAndInFlight(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC)
	rt := NewRateTracker(t0)
	rt.Record(t0, RawCounters{})

	// completed=50+5+15=70 (excludes 20 discarded); accounted=70+20=90 => Backfill.InFlightDocs=10, total=14, errors=8.
	snap := rt.Compute(t0.Add(10*time.Second), Metadata{PID: 7, Mode: "live"}, RawCounters{
		Phase: PhaseBackfill, DatabasePairs: 3, DLQCount: 8,
		Backfill: BackfillCounters{TargetDocs: 200, DocsRead: 100, DocsApplied: 50, DocsFailed: 5, DuplicatesSkipped: 15, DocsDiscarded: 20},
		CDC:      CDCCounters{EventsFailed: 3, InFlightEvents: 4},
	})
	wantWindow := RateWindow{WindowSeconds: 10, BackfillReadDocsPerSec: 10, BackfillAppliedDocsPerSec: 5}
	wantSnap := Snapshot{
		SchemaVersion: SchemaVersion, PID: 7, Mode: "live", Phase: PhaseBackfill,
		StartedAt: t0, UpdatedAt: t0.Add(10 * time.Second), UptimeSeconds: 10,
		DatabasePairs: 3, InFlightDocs: 14, DLQCount: 8, ErrorsTotal: 8,
		Rates: ThroughputRates{Window10s: wantWindow, Window60s: wantWindow},
		Backfill: BackfillSnapshot{
			TargetDocs: 200, DocsRead: 100, DocsApplied: 50, DocsFailed: 5, DuplicatesSkipped: 15, DocsDiscarded: 20,
			InFlightDocs: 10, ProgressPct: float64Ptr(35.0), ETASeconds: float64Ptr(130.0 / 7.0),
		},
		CDC: CDCSnapshot{EventsFailed: 3, InFlightEvents: 4, Lag: CDCLagSnapshot{WindowSeconds: 10}},
	}
	if diff := cmp.Diff(wantSnap, snap, approxFloat); diff != "" {
		t.Errorf("Snapshot mismatch (-want +got):\n%s", diff)
	}

	// Accounted > DocsRead clamps Backfill.InFlightDocs at 0 while preserving CDC in-flight.
	snapClamped := rt.Compute(t0.Add(10*time.Second), Metadata{}, RawCounters{
		Backfill: BackfillCounters{TargetDocs: 100, DocsRead: 50, DocsApplied: 40, DocsDiscarded: 30},
		CDC:      CDCCounters{InFlightEvents: 2},
	})
	if snapClamped.Backfill.InFlightDocs != 0 || snapClamped.InFlightDocs != 2 {
		t.Fatalf("clamped in-flight = (%d, %d), want (0, 2)", snapClamped.Backfill.InFlightDocs, snapClamped.InFlightDocs)
	}

	// DocsDiscarded alone cannot push ProgressPct to 100% (Completed=80 < Target=100).
	snapPartial := rt.Compute(t0.Add(10*time.Second), Metadata{}, RawCounters{
		Backfill: BackfillCounters{TargetDocs: 100, DocsApplied: 80, DocsDiscarded: 50},
	})
	if diff := cmp.Diff(float64Ptr(80.0), snapPartial.Backfill.ProgressPct, approxFloat); diff != "" {
		t.Errorf("ProgressPct with discarded docs mismatch (-want +got):\n%s", diff)
	}
}

func TestRateTrackerRollingWindowsAndRingWrapAround(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC)
	rt := NewRateTracker(t0)

	emptySnap := rt.Compute(t0.Add(5*time.Second), Metadata{}, RawCounters{Backfill: BackfillCounters{DocsRead: 100}})
	if diff := cmp.Diff(ThroughputRates{}, emptySnap.Rates); diff != "" {
		t.Fatalf("empty tracker rates mismatch (-want +got):\n%s", diff)
	}

	rt.Record(t0, RawCounters{})
	subHalf := rt.Compute(t0.Add(250*time.Millisecond), Metadata{}, RawCounters{
		Backfill: BackfillCounters{DocsRead: 50, DocsApplied: 25, BytesRead: 5000},
		CDC:      CDCCounters{EventsRead: 10, EventsApplied: 5, BytesRead: 1000},
	})
	wantSubHalf := ThroughputRates{Window10s: RateWindow{WindowSeconds: 0.25}, Window60s: RateWindow{WindowSeconds: 0.25}}
	if diff := cmp.Diff(wantSubHalf, subHalf.Rates, approxFloat); diff != "" {
		t.Errorf("sub-0.5s rates mismatch (-want +got):\n%s", diff)
	}

	// Record 80 1s ticks wrapping the 65-slot ring: t=1..50 at 10 bf/s (2 cdc/s); t=51..80 at 30 bf/s (6 cdc/s).
	makeCountersAt := func(sec int) RawCounters {
		bfDocs, bfBytes, cdcEvents, cdcBytes := int64(sec)*10, int64(sec)*1000, int64(sec)*2, int64(sec)*200
		if sec > 50 {
			bfDocs, bfBytes = 500+int64(sec-50)*30, 50000+int64(sec-50)*3000
			cdcEvents, cdcBytes = 100+int64(sec-50)*6, 10000+int64(sec-50)*600
		}
		return RawCounters{
			Phase:    PhaseStreamingCDC,
			Backfill: BackfillCounters{DocsRead: bfDocs, DocsApplied: bfDocs, BytesRead: bfBytes},
			CDC:      CDCCounters{EventsRead: cdcEvents, EventsApplied: cdcEvents, BytesRead: cdcBytes},
		}
	}
	for sec := 1; sec <= 80; sec++ {
		rt.Record(t0.Add(time.Duration(sec)*time.Second), makeCountersAt(sec))
	}

	// At t=80s: 10s baseline is t=70s (pure Phase 2); 60s baseline is t=20s (30s Phase 1 + 30s Phase 2).
	curr := makeCountersAt(80)
	snap := rt.Compute(t0.Add(80*time.Second), Metadata{}, curr)
	wantRates := ThroughputRates{
		Window10s: RateWindow{WindowSeconds: 10, BackfillReadDocsPerSec: 30, BackfillAppliedDocsPerSec: 30, BackfillReadBytesPerSec: 3000, CDCReadEventsPerSec: 6, CDCAppliedEventsPerSec: 6, CDCReadBytesPerSec: 600},
		Window60s: RateWindow{WindowSeconds: 60, BackfillReadDocsPerSec: 20, BackfillAppliedDocsPerSec: 20, BackfillReadBytesPerSec: 2000, CDCReadEventsPerSec: 4, CDCAppliedEventsPerSec: 4, CDCReadBytesPerSec: 400},
	}
	if diff := cmp.Diff(wantRates, snap.Rates, approxFloat); diff != "" {
		t.Errorf("wrapped ring rates mismatch (-want +got):\n%s", diff)
	}

	// Compute must be strictly read-only across arbitrary timestamps.
	_ = rt.Compute(t0.Add(80500*time.Millisecond), Metadata{}, curr)
	if diff := cmp.Diff(snap, rt.Compute(t0.Add(80*time.Second), Metadata{}, curr)); diff != "" {
		t.Errorf("Compute mutated tracker state (-want +got):\n%s", diff)
	}
}

func TestRateTrackerETA(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC)

	type sample struct {
		offset  time.Duration
		applied int64
	}
	for _, tc := range []struct {
		name         string
		startedAt    time.Time
		records      []sample
		queryAt      time.Duration
		queryApplied int64
		wantUptime   float64
		wantWin60    float64
		wantETA      *float64
	}{
		{
			name:         "warmup_short_window_fallback",
			startedAt:    t0,
			records:      []sample{{offset: 5 * time.Second, applied: 100}},
			queryAt:      5500 * time.Millisecond,
			queryApplied: 110,
			wantUptime:   5.5,
			wantWin60:    0.5,
			wantETA:      float64Ptr(44.5),
		},
		{
			name:         "warmup_stalled_fallback",
			startedAt:    t0,
			records:      []sample{{offset: 10 * time.Second, applied: 200}},
			queryAt:      20 * time.Second,
			queryApplied: 200,
			wantUptime:   20.0,
			wantWin60:    10.0,
			wantETA:      float64Ptr(80.0),
		},
		{
			name:         "post_warmup_window60_stall_gate",
			startedAt:    t0.Add(5 * time.Second),
			records:      []sample{{offset: 0, applied: 100}, {offset: 60 * time.Second, applied: 100}},
			queryAt:      60 * time.Second,
			queryApplied: 100,
			wantUptime:   55.0,
			wantWin60:    60.0,
			wantETA:      nil,
		},
		{
			name:         "post_warmup_uptime_stall_gate",
			startedAt:    t0,
			records:      []sample{{offset: 50 * time.Second, applied: 200}},
			queryAt:      60 * time.Second,
			queryApplied: 200,
			wantUptime:   60.0,
			wantWin60:    10.0,
			wantETA:      nil,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rt := NewRateTracker(tc.startedAt)
			for _, rec := range tc.records {
				rt.Record(t0.Add(rec.offset), RawCounters{Backfill: BackfillCounters{TargetDocs: 1000, DocsApplied: rec.applied}})
			}
			snap := rt.Compute(t0.Add(tc.queryAt), Metadata{}, RawCounters{Backfill: BackfillCounters{TargetDocs: 1000, DocsApplied: tc.queryApplied}})
			if diff := cmp.Diff(tc.wantUptime, snap.UptimeSeconds, approxFloat); diff != "" {
				t.Errorf("UptimeSeconds mismatch (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(tc.wantWin60, snap.Rates.Window60s.WindowSeconds, approxFloat); diff != "" {
				t.Errorf("Window60s.WindowSeconds mismatch (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(tc.wantETA, snap.Backfill.ETASeconds, approxFloat); diff != "" {
				t.Errorf("ETASeconds mismatch (-want +got):\n%s", diff)
			}
		})
	}

	t.Run("jittered_stall_ages_out_and_wraps_ring", func(t *testing.T) {
		t.Parallel()
		rt := NewRateTracker(t0)
		rt.Record(t0, RawCounters{Backfill: BackfillCounters{TargetDocs: 1000}})
		var elapsed time.Duration
		raw := RawCounters{Backfill: BackfillCounters{TargetDocs: 1000, DocsApplied: 100}}
		for i := 1; i <= 65; i++ {
			if i%2 == 1 {
				elapsed += 1040 * time.Millisecond
			} else {
				elapsed += 960 * time.Millisecond
			}
			tickAt := t0.Add(elapsed)
			rt.Record(tickAt, raw)
			if i == 60 {
				snap := rt.Compute(tickAt, Metadata{}, raw)
				if diff := cmp.Diff(float64Ptr(540.0), snap.Backfill.ETASeconds, approxFloat); diff != "" {
					t.Errorf("i=60 ETASeconds mismatch (-want +got):\n%s", diff)
				}
			} else if i == 61 || i == 65 {
				snap := rt.Compute(tickAt, Metadata{}, raw)
				if snap.Rates.Window60s.WindowSeconds < 60.0 || snap.Backfill.ETASeconds != nil {
					t.Errorf("i=%d (win60=%v, eta=%v), want win60>=60 and nil eta", i, snap.Rates.Window60s.WindowSeconds, snap.Backfill.ETASeconds)
				}
			}
		}
	})

	t.Run("fast_950ms_ticks_wrap_ring_without_false_eta", func(t *testing.T) {
		t.Parallel()
		rt := NewRateTracker(t0)
		stalled := RawCounters{Backfill: BackfillCounters{TargetDocs: 1000, DocsApplied: 100}}
		rt.Record(t0, stalled)
		for i := 1; i <= 70; i++ {
			tickAt := t0.Add(time.Duration(i) * 950 * time.Millisecond)
			rt.Record(tickAt, stalled)
			if i >= 65 {
				snap := rt.Compute(tickAt, Metadata{}, stalled)
				if diff := cmp.Diff(60.8, snap.Rates.Window60s.WindowSeconds, approxFloat); diff != "" {
					t.Errorf("tick %d Window60s.WindowSeconds mismatch (-want +got):\n%s", i, diff)
				}
				if snap.Backfill.ETASeconds != nil {
					t.Errorf("tick %d ETASeconds = %v, want nil", i, *snap.Backfill.ETASeconds)
				}
			}
		}
	})
}

func TestRateTrackerRollingCDCLagAndFallbacks(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC)
	rt := NewRateTracker(t0)
	wantIdle := CDCLagSnapshot{WindowSeconds: 10.0}
	if diff := cmp.Diff(wantIdle, rt.Compute(t0, Metadata{}, RawCounters{}).CDC.Lag); diff != "" {
		t.Errorf("idle empty CDC.Lag mismatch (-want +got):\n%s", diff)
	}

	var lag20 LagAccumulators
	lag20.EventToRead.AddDuration(-5 * time.Millisecond)
	lag20.EventToRead.AddDuration(-5 * time.Millisecond)
	lag20.ReadToWorkerReceive.AddDuration(10 * time.Millisecond)
	lag20.ReadToWorkerReceive.AddDuration(20 * time.Millisecond)
	lag20.ReceiveToApply.AddDuration(30 * time.Millisecond)
	lag20.ReceiveToApply.AddDuration(50 * time.Millisecond)
	lag20.EndToEnd.AddDuration(40 * time.Millisecond)
	lag20.EndToEnd.AddDuration(60 * time.Millisecond)
	lag20.EndToEndWithRetry.AddDuration(80 * time.Millisecond)

	rt.Record(t0, RawCounters{})
	rt.Record(t0.Add(20*time.Second), RawCounters{Lag: lag20})

	// At t=25s, 10s window baseline is t=0s (2 samples, including negative NTP skew).
	want25 := CDCLagSnapshot{
		WindowSeconds: 25, Samples: 2,
		EventToReadMs: -5, ReadToWorkerReceiveMs: 15, ReceiveToApplyMs: 40, EndToEndMs: 50, EndToEndWithRetryMs: 80,
	}
	if diff := cmp.Diff(want25, rt.Compute(t0.Add(25*time.Second), Metadata{}, RawCounters{Lag: lag20}).CDC.Lag, approxFloat); diff != "" {
		t.Errorf("t=25s 10s-window CDC.Lag mismatch (-want +got):\n%s", diff)
	}

	// Add post-t=20s samples with distinct counts and averages; at t=30s, base10 is t=20s
	// so CDC.Lag must report strictly the rolling delta (not cumulative averages).
	lag30 := lag20
	lag30.EventToRead.AddDuration(25 * time.Millisecond)
	lag30.ReadToWorkerReceive.AddDuration(55 * time.Millisecond)
	lag30.ReceiveToApply.AddDuration(100 * time.Millisecond)
	lag30.ReceiveToApply.AddDuration(120 * time.Millisecond)
	lag30.ReceiveToApply.AddDuration(140 * time.Millisecond)
	lag30.EndToEnd.AddDuration(200 * time.Millisecond)
	lag30.EndToEndWithRetry.AddDuration(300 * time.Millisecond)

	wantDelta10 := CDCLagSnapshot{
		WindowSeconds: 10, Samples: 3,
		EventToReadMs: 25, ReadToWorkerReceiveMs: 55, ReceiveToApplyMs: 120, EndToEndMs: 200, EndToEndWithRetryMs: 300,
	}
	if diff := cmp.Diff(wantDelta10, rt.Compute(t0.Add(30*time.Second), Metadata{}, RawCounters{Lag: lag30}).CDC.Lag, approxFloat); diff != "" {
		t.Errorf("t=30s rolling delta 10s-window CDC.Lag mismatch (-want +got):\n%s", diff)
	}
	rt.Record(t0.Add(30*time.Second), RawCounters{Lag: lag30})

	// Unchanged lag at t=75s => at t=85s, 10s (baseline t=75s) has 0 samples so it falls back
	// to 60s (baseline t=20s), still reporting strictly the post-t=20s delta.
	rt.Record(t0.Add(75*time.Second), RawCounters{Lag: lag30})
	wantDelta60 := CDCLagSnapshot{
		WindowSeconds: 65, Samples: 3,
		EventToReadMs: 25, ReadToWorkerReceiveMs: 55, ReceiveToApplyMs: 120, EndToEndMs: 200, EndToEndWithRetryMs: 300,
	}
	if diff := cmp.Diff(wantDelta60, rt.Compute(t0.Add(85*time.Second), Metadata{}, RawCounters{Lag: lag30}).CDC.Lag, approxFloat); diff != "" {
		t.Errorf("t=85s 60s-fallback CDC.Lag mismatch (-want +got):\n%s", diff)
	}

	// Unchanged lag at t=100s => at t=160s, both windows have 0 samples => idle fallback.
	rt.Record(t0.Add(100*time.Second), RawCounters{Lag: lag30})
	if diff := cmp.Diff(wantIdle, rt.Compute(t0.Add(160*time.Second), Metadata{}, RawCounters{Lag: lag30}).CDC.Lag); diff != "" {
		t.Errorf("idle after quiet 60s CDC.Lag mismatch (-want +got):\n%s", diff)
	}
}

func TestRateTrackerNegativeInputsAndRegressions(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC)
	(*RateTracker)(nil).Record(t0, RawCounters{})

	// Zero startedAt latches on first Record; regressed t0+5s is ignored; equal t0+10s overwrites in place.
	rt := NewRateTracker(time.Time{})
	rt.Record(t0.Add(10*time.Second), RawCounters{
		Backfill: BackfillCounters{DocsRead: 100, DocsApplied: 100, BytesRead: 1000},
		CDC:      CDCCounters{EventsRead: 50, EventsApplied: 50, BytesRead: 500},
	})
	rt.Record(t0.Add(5*time.Second), RawCounters{Backfill: BackfillCounters{DocsRead: 9999}})
	rt.Record(t0.Add(10*time.Second), RawCounters{
		Backfill: BackfillCounters{DocsRead: 200, DocsApplied: 150, BytesRead: 2000},
		CDC:      CDCCounters{EventsRead: 60, EventsApplied: 55, BytesRead: 600},
	})

	snapBetween := rt.Compute(t0.Add(7*time.Second), Metadata{PID: 9, Mode: "live"}, RawCounters{Backfill: BackfillCounters{DocsRead: 10050, DocsApplied: 200}})
	if diff := cmp.Diff(ThroughputRates{}, snapBetween.Rates); diff != "" {
		t.Errorf("Compute at t0+7s rates mismatch (-want +got):\n%s", diff)
	}

	snapPos := rt.Compute(t0.Add(20*time.Second), Metadata{PID: 9, Mode: "live"}, RawCounters{
		Backfill: BackfillCounters{DocsRead: 300, DocsApplied: 250, BytesRead: 3000},
		CDC:      CDCCounters{EventsRead: 80, EventsApplied: 75, BytesRead: 900},
	})
	wantPosW := RateWindow{WindowSeconds: 10, BackfillReadDocsPerSec: 10, BackfillAppliedDocsPerSec: 10, BackfillReadBytesPerSec: 100, CDCReadEventsPerSec: 2, CDCAppliedEventsPerSec: 2, CDCReadBytesPerSec: 30}
	if diff := cmp.Diff(ThroughputRates{Window10s: wantPosW, Window60s: wantPosW}, snapPos.Rates, approxFloat); diff != "" {
		t.Errorf("positive rates after overwrite mismatch (-want +got):\n%s", diff)
	}

	// Negative raw counters clamp to 0; regressed counters clamp deltas to 0.
	snapNeg := rt.Compute(t0.Add(20*time.Second), Metadata{PID: 9, Mode: "live"}, RawCounters{
		Phase:         PhaseFailed,
		DatabasePairs: -3,
		DLQCount:      -10,
		Backfill: BackfillCounters{
			TargetDocs:        -1,
			DocsRead:          -5,
			DocsApplied:       -2,
			DocsFailed:        -4,
			DuplicatesSkipped: -6,
			DocsDiscarded:     -7,
			BytesRead:         -8,
			BatchesFlushed:    -9,
			SequentialRetries: -11,
		},
		CDC: CDCCounters{
			EventsRead:         -1,
			EventsReceived:     -2,
			EventsApplied:      -3,
			EventsFailed:       -4,
			DuplicatesSkipped:  -5,
			UpdatedThenDeleted: -6,
			BytesRead:          -7,
			BatchesFlushed:     -8,
			SequentialRetries:  -9,
			InFlightEvents:     -10,
		},
	})
	wantClamped := Snapshot{
		SchemaVersion: SchemaVersion, PID: 9, Mode: "live", Phase: PhaseFailed,
		StartedAt: t0.Add(10 * time.Second), UpdatedAt: t0.Add(20 * time.Second), UptimeSeconds: 10,
		Rates: ThroughputRates{Window10s: RateWindow{WindowSeconds: 10}, Window60s: RateWindow{WindowSeconds: 10}},
		CDC:   CDCSnapshot{Lag: CDCLagSnapshot{WindowSeconds: 10}},
	}
	if diff := cmp.Diff(wantClamped, snapNeg, approxFloat); diff != "" {
		t.Errorf("negative inputs Snapshot mismatch (-want +got):\n%s", diff)
	}

	// Mixed positive/negative counters preserve ErrorsTotal and InFlightDocs invariants.
	snapMixed := rt.Compute(t0.Add(20*time.Second), Metadata{}, RawCounters{
		Backfill: BackfillCounters{DocsRead: 10, DocsFailed: 4},
		CDC:      CDCCounters{EventsFailed: -3, InFlightEvents: -2},
	})
	if snapMixed.ErrorsTotal != 4 || snapMixed.InFlightDocs != 6 {
		t.Fatalf("mixed (ErrorsTotal, InFlightDocs) = (%d, %d), want (4, 6)", snapMixed.ErrorsTotal, snapMixed.InFlightDocs)
	}

	// Compute preceding startedAt and all samples clamps uptime to 0 and returns empty windows.
	snapPast := rt.Compute(t0, Metadata{}, RawCounters{})
	if snapPast.UptimeSeconds != 0.0 {
		t.Fatalf("snapPast.UptimeSeconds = %v, want 0.0", snapPast.UptimeSeconds)
	}
	if diff := cmp.Diff(ThroughputRates{}, snapPast.Rates); diff != "" {
		t.Errorf("snapPast.Rates mismatch (-want +got):\n%s", diff)
	}
}

func TestRateTrackerDLQCategoriesAndRetryClampingAndIsolation(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC)
	rt := NewRateTracker(t0)

	// Record a sample carrying a non-nil DLQRetry pointer, then mutate it before
	// Compute to exercise the DLQRetry = nil clearing path in RateTracker.Record.
	recordedRetry := &DLQRetryCounters{
		TargetPhase:   "BACKFILL",
		RecordsTotal:  10,
		RecordsFailed: 2,
	}
	rt.Record(t0, RawCounters{
		Phase:         PhaseRetryDLQ,
		DLQCount:      5,
		DLQByCategory: DLQCategoryCounts{Transient: 5},
		Backfill:      BackfillCounters{DocsRead: 100, DocsApplied: 100},
		DLQRetry:      recordedRetry,
	})
	recordedRetry.TargetPhase = "MUTATED_AFTER_RECORD"
	recordedRetry.RecordsFailed = 999

	// Negative DLQByCategory and DLQRetry counts clamp to 0; strings copy verbatim;
	// DLQCount stays independent of DLQByCategory.
	callerRetry := &DLQRetryCounters{
		TargetPhase:         "STREAMING_CDC",
		ErrorCategoryFilter: "transient",
		RecordsTotal:        -10,
		RecordsAttempted:    25,
		RecordsSucceeded:    -3,
		RecordsFailed:       -7,
		RecordsRemaining:    -1,
		RecordsSkipped:      4,
	}
	snap := rt.Compute(t0.Add(10*time.Second), Metadata{PID: 11, Mode: "retry-dlq"}, RawCounters{
		Phase:         PhaseRetryDLQ,
		DLQCount:      9,
		DLQByCategory: DLQCategoryCounts{Transient: -2, Permanent: 3, Unknown: -5},
		Backfill:      BackfillCounters{DocsRead: 200, DocsApplied: 200},
		DLQRetry:      callerRetry,
	})

	// Mutating callerRetry after Compute must not affect the returned Snapshot.DLQRetry.
	callerRetry.TargetPhase = "MUTATED_AFTER_COMPUTE"
	callerRetry.ErrorCategoryFilter = "permanent"
	callerRetry.RecordsAttempted = 9999
	callerRetry.RecordsFailed = 8888

	if snap.DLQCount != 9 {
		t.Fatalf("DLQCount = %d, want 9 (independent of DLQByCategory)", snap.DLQCount)
	}
	if diff := cmp.Diff(DLQCategoryCounts{Transient: 0, Permanent: 3, Unknown: 0}, snap.DLQByCategory); diff != "" {
		t.Errorf("DLQByCategory mismatch (-want +got):\n%s", diff)
	}
	wantRetry := &DLQRetrySnapshot{
		TargetPhase:         "STREAMING_CDC",
		ErrorCategoryFilter: "transient",
		RecordsTotal:        0,
		RecordsAttempted:    25,
		RecordsSucceeded:    0,
		RecordsFailed:       0,
		RecordsRemaining:    0,
		RecordsSkipped:      4,
	}
	if diff := cmp.Diff(wantRetry, snap.DLQRetry); diff != "" {
		t.Errorf("DLQRetry mismatch (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(10.0, snap.Rates.Window10s.BackfillAppliedDocsPerSec, approxFloat); diff != "" {
		t.Errorf("BackfillAppliedDocsPerSec after DLQRetry Record mismatch (-want +got):\n%s", diff)
	}

	// Nil *RateTracker receiver safely clamps DLQByCategory and DLQRetry.
	nilSnap := (*RateTracker)(nil).Compute(t0, Metadata{PID: 12, Mode: "retry-dlq"}, RawCounters{
		Phase:         PhaseRetryDLQ,
		DLQCount:      -4,
		DLQByCategory: DLQCategoryCounts{Transient: -1, Permanent: 4, Unknown: -2},
		DLQRetry: &DLQRetryCounters{
			TargetPhase:      "BACKFILL",
			RecordsTotal:     -5,
			RecordsSucceeded: 2,
			RecordsFailed:    3,
		},
	})
	if nilSnap.DLQCount != 0 || nilSnap.ErrorsTotal != 3 {
		t.Fatalf("nil receiver (DLQCount, ErrorsTotal) = (%d, %d), want (0, 3)", nilSnap.DLQCount, nilSnap.ErrorsTotal)
	}
	if diff := cmp.Diff(DLQCategoryCounts{Permanent: 4}, nilSnap.DLQByCategory); diff != "" {
		t.Errorf("nil receiver DLQByCategory mismatch (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(&DLQRetrySnapshot{TargetPhase: "BACKFILL", RecordsSucceeded: 2, RecordsFailed: 3}, nilSnap.DLQRetry); diff != "" {
		t.Errorf("nil receiver DLQRetry mismatch (-want +got):\n%s", diff)
	}
}

func TestRateTrackerErrorsTotalWithDLQRetryAcrossPhases(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 11, 27, 10, 0, 0, 0, time.UTC)
	rt := NewRateTracker(t0)

	for _, tc := range []struct {
		name         string
		phase        Phase
		bfDocsRead   int64
		bfApplied    int64
		bfFailed     int64
		cdcFailed    int64
		cdcInFlight  int64
		dlqRetry     *DLQRetryCounters
		wantErrors   int64
		wantInFlight int64
	}{
		{
			name:         "nil_dlq_retry_backfill",
			phase:        PhaseBackfill,
			bfDocsRead:   10,
			bfApplied:    3,
			bfFailed:     2,
			cdcFailed:    3,
			cdcInFlight:  1,
			dlqRetry:     nil,
			wantErrors:   5,
			wantInFlight: 6,
		},
		{
			name:  "standalone_retry_dlq",
			phase: PhaseRetryDLQ,
			dlqRetry: &DLQRetryCounters{
				TargetPhase:      "BACKFILL",
				RecordsTotal:     20,
				RecordsAttempted: 15,
				RecordsSucceeded: 11,
				RecordsFailed:    4,
				RecordsRemaining: 5,
			},
			wantErrors:   4,
			wantInFlight: 0,
		},
		{
			name:        "inline_retry_persisted_in_streaming_cdc",
			phase:       PhaseStreamingCDC,
			bfFailed:    5,
			cdcFailed:   2,
			cdcInFlight: 3,
			dlqRetry: &DLQRetryCounters{
				TargetPhase:      "BACKFILL",
				RecordsFailed:    3,
				RecordsRemaining: 7,
			},
			wantErrors:   10,
			wantInFlight: 3,
		},
		{
			name:      "negative_dlq_retry_failed_clamped_before_sum",
			phase:     PhaseRetryDLQ,
			bfFailed:  4,
			cdcFailed: 1,
			dlqRetry: &DLQRetryCounters{
				RecordsFailed: -9,
			},
			wantErrors:   5,
			wantInFlight: 0,
		},
		{
			name:      "negative_bf_and_cdc_with_positive_dlq_retry_failed",
			phase:     PhaseStreamingCDC,
			bfFailed:  -4,
			cdcFailed: -2,
			dlqRetry: &DLQRetryCounters{
				RecordsFailed: 6,
			},
			wantErrors:   6,
			wantInFlight: 0,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			snap := rt.Compute(t0.Add(5*time.Second), Metadata{PID: 1, Mode: "live"}, RawCounters{
				Phase: tc.phase,
				Backfill: BackfillCounters{
					DocsRead:    tc.bfDocsRead,
					DocsApplied: tc.bfApplied,
					DocsFailed:  tc.bfFailed,
				},
				CDC: CDCCounters{
					EventsFailed:   tc.cdcFailed,
					InFlightEvents: tc.cdcInFlight,
				},
				DLQRetry: tc.dlqRetry,
			})
			if snap.ErrorsTotal != tc.wantErrors {
				t.Errorf("ErrorsTotal = %d, want %d", snap.ErrorsTotal, tc.wantErrors)
			}
			if snap.InFlightDocs != tc.wantInFlight {
				t.Errorf("InFlightDocs = %d, want %d", snap.InFlightDocs, tc.wantInFlight)
			}
			if (snap.DLQRetry != nil) != (tc.dlqRetry != nil) {
				t.Errorf("DLQRetry non-nil = %v, want %v", snap.DLQRetry != nil, tc.dlqRetry != nil)
			}
		})
	}
}
