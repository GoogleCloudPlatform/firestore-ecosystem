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
	"math"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/telemetry"
	"github.com/google/go-cmp/cmp"
)

func TestLagTrackerAccumulationAndFlush(t *testing.T) {
	tracker := NewLagTracker()

	now := time.Now()

	// op1: Succeeded after retry (SuccessAfterRetry: true)
	// EventTime = now - 500ms, ReadTime = now - 400ms, WorkerReceiveTime = now - 200ms, SuccessTime = now - 100ms
	// readToEventTimeLag: 100ms
	// workerReceivedToReadTimeLag: 200ms
	// successWithRetryTimeToEventTime: 400ms
	// successWithRetryLagToWorkerReceivedTime: 100ms
	op1 := WriteOperation{
		EventTime:         now.Add(-500 * time.Millisecond),
		ReadTime:          now.Add(-400 * time.Millisecond),
		WorkerReceiveTime: now.Add(-200 * time.Millisecond),
		SuccessTime:       now.Add(-100 * time.Millisecond),
		SuccessAfterRetry: true,
	}

	// op2: Ignored (no SuccessTime)
	op2 := WriteOperation{
		EventTime:         now.Add(-500 * time.Millisecond),
		ReadTime:          now.Add(-400 * time.Millisecond),
		WorkerReceiveTime: now.Add(-200 * time.Millisecond),
	}

	// op3: Succeeded on first attempt (SuccessAfterRetry: false)
	// EventTime = now - 1000ms, ReadTime = now - 900ms, WorkerReceiveTime = now - 700ms, SuccessTime = now - 600ms
	// readToEventTimeLag: 100ms
	// workerReceivedToReadTimeLag: 200ms
	// successTimeToWorkerReceivedLag: 100ms
	// successTimeToEventTimeLag: 400ms
	op3 := WriteOperation{
		EventTime:         now.Add(-1000 * time.Millisecond),
		ReadTime:          now.Add(-900 * time.Millisecond),
		WorkerReceiveTime: now.Add(-700 * time.Millisecond),
		SuccessTime:       now.Add(-600 * time.Millisecond),
		SuccessAfterRetry: false,
	}

	tracker.RecordLags([]WriteOperation{op1, op2, op3})

	// Flush the metrics
	res := tracker.Flush()

	// readToEventTimeLag: (100ms + 100ms) / 2 = 100ms
	if res.EventToReadLag != 100*time.Millisecond {
		t.Errorf("expected EventToReadLag 100ms, got %v", res.EventToReadLag)
	}
	// workerReceivedToReadTimeLag: (200ms + 200ms) / 2 = 200ms
	if res.ReadToWorkerReceiveLag != 200*time.Millisecond {
		t.Errorf("expected ReadToWorkerReceiveLag 200ms, got %v", res.ReadToWorkerReceiveLag)
	}

	// successTimeToWorkerReceivedLag (from op3 only): 100ms
	if res.ReceiveToApplyLag != 100*time.Millisecond {
		t.Errorf("expected ReceiveToApplyLag 100ms, got %v", res.ReceiveToApplyLag)
	}
	// successTimeToEventTimeLag (from op3 only): 400ms
	if res.EndToEndLag != 400*time.Millisecond {
		t.Errorf("expected EndToEndLag 400ms, got %v", res.EndToEndLag)
	}

	// successWithRetryTimeToEventTime (from op1 only): 400ms
	if res.EndToEndWithRetryLag != 400*time.Millisecond {
		t.Errorf("expected EndToEndWithRetryLag 400ms, got %v", res.EndToEndWithRetryLag)
	}
	// successWithRetryLagToWorkerReceivedTime (from op1 only): 100ms
	if res.ReceiveToApplyWithRetryLag != 100*time.Millisecond {
		t.Errorf("expected ReceiveToApplyWithRetryLag 100ms, got %v", res.ReceiveToApplyWithRetryLag)
	}

	// Verify counters reset after Flush
	res2 := tracker.Flush()
	if res2.EventToReadLag != 0 || res2.ReadToWorkerReceiveLag != 0 || res2.ReceiveToApplyLag != 0 || res2.EndToEndLag != 0 || res2.EndToEndWithRetryLag != 0 || res2.ReceiveToApplyWithRetryLag != 0 {
		t.Errorf("expected flushed metrics to reset to 0, got %+v", res2)
	}
}

func TestLagTrackerHighThroughputOverflow(t *testing.T) {
	tracker := NewLagTracker()

	// Simulate 6,000,000 operations, each with 2 hours (7,200s) of lag.
	// Total accumulated nanoseconds = 6,000,000 * 7,200 * 10^9 = 4.32 * 10^19 ns.
	// In signed int64, MaxInt64 is ~9.22 * 10^18 ns.
	// With the previous int64 accumulator, 4.32 * 10^19 would wrap around multiple times,
	// resulting in a negative average duration.
	eventTime := time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)
	readTime := eventTime.Add(2 * time.Hour)

	const numOps = 6000000
	for i := 0; i < numOps; i++ {
		tracker.RecordEventToRead(eventTime, readTime)
	}

	res := tracker.Flush()
	expected := 2 * time.Hour
	if res.EventToReadLag != expected {
		t.Errorf("expected EventToReadLag %v, got %v", expected, res.EventToReadLag)
	}

	// Verify reset
	resAfterReset := tracker.Flush()
	if resAfterReset.EventToReadLag != 0 {
		t.Errorf("expected EventToReadLag after flush to be 0, got %v", resAfterReset.EventToReadLag)
	}
}

func TestLagTrackerBoundarySaturation(t *testing.T) {
	mPositive := metricAccumulator{
		totalNs: float64(math.MaxInt64) * 2,
		count:   1,
	}
	if mPositive.Average() != time.Duration(math.MaxInt64) {
		t.Errorf("expected MaxInt64 saturation, got %v", mPositive.Average())
	}

	mNegative := metricAccumulator{
		totalNs: float64(math.MinInt64) * 2,
		count:   1,
	}
	if mNegative.Average() != time.Duration(math.MinInt64) {
		t.Errorf("expected MinInt64 saturation, got %v", mNegative.Average())
	}
}

func TestLagTrackerCumulativeSurvivesFlush(t *testing.T) {
	tracker := NewLagTracker()
	base := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

	// Interval 1: 1 non-retry op + 1 ignored op (zero SuccessTime).
	tracker.RecordLags([]WriteOperation{
		{
			EventTime:         base,
			ReadTime:          base.Add(100 * time.Millisecond),
			WorkerReceiveTime: base.Add(300 * time.Millisecond),
			SuccessTime:       base.Add(450 * time.Millisecond),
		},
		{
			EventTime:         base,
			ReadTime:          base.Add(50 * time.Millisecond),
			WorkerReceiveTime: base.Add(100 * time.Millisecond),
		},
	})

	wantRes1 := LagFlushResult{
		EventToReadLag:         100 * time.Millisecond,
		ReadToWorkerReceiveLag: 200 * time.Millisecond,
		ReceiveToApplyLag:      150 * time.Millisecond,
		EndToEndLag:            450 * time.Millisecond,
	}
	if diff := cmp.Diff(wantRes1, tracker.Flush()); diff != "" {
		t.Fatalf("interval 1 Flush() mismatch (-want +got):\n%s", diff)
	}

	// Interval 2: 1 retry op + 1 RecordEventToRead sample.
	t2 := base.Add(10 * time.Second)
	tracker.RecordLags([]WriteOperation{{
		EventTime:         t2,
		ReadTime:          t2.Add(250 * time.Millisecond),
		WorkerReceiveTime: t2.Add(450 * time.Millisecond),
		SuccessTime:       t2.Add(950 * time.Millisecond),
		SuccessAfterRetry: true,
	}})
	tracker.RecordEventToRead(base.Add(20*time.Second), base.Add(20*time.Second+150*time.Millisecond))

	wantRes2 := LagFlushResult{
		EventToReadLag:             200 * time.Millisecond,
		ReadToWorkerReceiveLag:     200 * time.Millisecond,
		EndToEndWithRetryLag:       950 * time.Millisecond,
		ReceiveToApplyWithRetryLag: 500 * time.Millisecond,
	}
	if diff := cmp.Diff(wantRes2, tracker.Flush()); diff != "" {
		t.Fatalf("interval 2 Flush() mismatch (-want +got):\n%s", diff)
	}

	// Empty interval flush resets interval averages but preserves cumulative sums.
	if diff := cmp.Diff(LagFlushResult{}, tracker.Flush()); diff != "" {
		t.Fatalf("empty interval Flush() mismatch (-want +got):\n%s", diff)
	}

	want := telemetry.LagAccumulators{
		EventToRead:         telemetry.LagDurationSum{Nanos: int64(500 * time.Millisecond), Count: 3},
		ReadToWorkerReceive: telemetry.LagDurationSum{Nanos: int64(400 * time.Millisecond), Count: 2},
		ReceiveToApply:      telemetry.LagDurationSum{Nanos: int64(150 * time.Millisecond), Count: 1},
		EndToEnd:            telemetry.LagDurationSum{Nanos: int64(450 * time.Millisecond), Count: 1},
		EndToEndWithRetry:   telemetry.LagDurationSum{Nanos: int64(950 * time.Millisecond), Count: 1},
	}
	if diff := cmp.Diff(want, tracker.CumulativeSnapshot()); diff != "" {
		t.Fatalf("CumulativeSnapshot() mismatch (-want +got):\n%s", diff)
	}
}

func TestLagTrackerCumulativeHighPrecisionDelta(t *testing.T) {
	tracker := NewLagTracker()
	base := time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)
	readTwoHours := base.Add(2 * time.Hour)

	const bulkCount = 10000
	for i := 0; i < bulkCount; i++ {
		tracker.RecordEventToRead(base, readTwoHours)
	}

	beforeDelta := tracker.CumulativeSnapshot()

	const deltaNs = 123456 * time.Nanosecond
	tracker.RecordEventToRead(base, base.Add(deltaNs))

	afterDelta := tracker.CumulativeSnapshot()
	want := telemetry.LagDurationSum{Seconds: 72000000, Nanos: 123456, Count: bulkCount + 1}
	if diff := cmp.Diff(want, afterDelta.EventToRead); diff != "" {
		t.Fatalf("CumulativeSnapshot().EventToRead mismatch (-want +got):\n%s", diff)
	}

	wantDelta := telemetry.LagDurationSum{Nanos: 123456, Count: 1}
	if diff := cmp.Diff(wantDelta, afterDelta.EventToRead.Sub(beforeDelta.EventToRead)); diff != "" {
		t.Fatalf("Sub() delta mismatch (-want +got):\n%s", diff)
	}

	_ = tracker.Flush()
	if diff := cmp.Diff(want, tracker.CumulativeSnapshot().EventToRead); diff != "" {
		t.Fatalf("CumulativeSnapshot() after Flush mismatch (-want +got):\n%s", diff)
	}
}

func TestLagTrackerCumulativeNegativeSkewAndNilSafety(t *testing.T) {
	base := time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)

	var nilTracker *LagTracker
	nilTracker.RecordLags([]WriteOperation{{
		EventTime:         base,
		ReadTime:          base.Add(time.Second),
		WorkerReceiveTime: base.Add(2 * time.Second),
		SuccessTime:       base.Add(3 * time.Second),
	}})
	nilTracker.RecordEventToRead(base, base.Add(time.Second))
	if diff := cmp.Diff(LagFlushResult{}, nilTracker.Flush()); diff != "" {
		t.Fatalf("nilTracker.Flush() mismatch (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(telemetry.LagAccumulators{}, nilTracker.CumulativeSnapshot()); diff != "" {
		t.Fatalf("nilTracker.CumulativeSnapshot() mismatch (-want +got):\n%s", diff)
	}

	tracker := NewLagTracker()
	// Negative NTP skew: EventTime 250ms ahead of ReadTime => -250ms => (-1s, +750ms).
	tracker.RecordEventToRead(base.Add(250*time.Millisecond), base)
	want1 := telemetry.LagDurationSum{Seconds: -1, Nanos: int64(750 * time.Millisecond), Count: 1}
	if diff := cmp.Diff(want1, tracker.CumulativeSnapshot().EventToRead); diff != "" {
		t.Fatalf("negative skew EventToRead mismatch (-want +got):\n%s", diff)
	}

	// Add a batch op with positive read lag (+100ms) and negative apply/end-to-end skew.
	tracker.RecordLags([]WriteOperation{{
		EventTime:         base.Add(500 * time.Millisecond),
		ReadTime:          base.Add(600 * time.Millisecond),
		WorkerReceiveTime: base.Add(700 * time.Millisecond),
		SuccessTime:       base.Add(400 * time.Millisecond),
	}})

	want2 := telemetry.LagAccumulators{
		EventToRead:         telemetry.LagDurationSum{Seconds: -1, Nanos: int64(850 * time.Millisecond), Count: 2},
		ReadToWorkerReceive: telemetry.LagDurationSum{Seconds: 0, Nanos: int64(100 * time.Millisecond), Count: 1},
		ReceiveToApply:      telemetry.LagDurationSum{Seconds: -1, Nanos: int64(700 * time.Millisecond), Count: 1},
		EndToEnd:            telemetry.LagDurationSum{Seconds: -1, Nanos: int64(900 * time.Millisecond), Count: 1},
	}
	if diff := cmp.Diff(want2, tracker.CumulativeSnapshot()); diff != "" {
		t.Fatalf("CumulativeSnapshot() after negative skew batch mismatch (-want +got):\n%s", diff)
	}
}
