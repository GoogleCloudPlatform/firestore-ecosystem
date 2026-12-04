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
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/telemetry"
)

// LagFlushResult represents the averaged lag metrics flushed from LagTracker
type LagFlushResult struct {
	EventToReadLag             time.Duration
	ReadToWorkerReceiveLag     time.Duration
	ReceiveToApplyLag          time.Duration
	EndToEndLag                time.Duration
	EndToEndWithRetryLag       time.Duration
	ReceiveToApplyWithRetryLag time.Duration
}

// metricAccumulator unifies duration sum and event count for simple averaging
// without signed 64-bit integer overflow under high-throughput conditions.
type metricAccumulator struct {
	totalNs float64
	count   int64
}

func (m *metricAccumulator) Add(d time.Duration) {
	m.totalNs += float64(d.Nanoseconds())
	m.count++
}

func (m *metricAccumulator) Average() time.Duration {
	if m.count > 0 {
		avgNs := m.totalNs / float64(m.count)
		if avgNs >= float64(math.MaxInt64) {
			return time.Duration(math.MaxInt64)
		}
		if avgNs <= float64(math.MinInt64) {
			return time.Duration(math.MinInt64)
		}
		return time.Duration(avgNs)
	}
	return 0
}

func (m *metricAccumulator) Reset() {
	m.totalNs = 0
	m.count = 0
}

// LagTracker tracks replication lag measurements
type LagTracker struct {
	eventToRead             metricAccumulator
	readToWorkerReceive     metricAccumulator
	receiveToApply          metricAccumulator
	endToEnd                metricAccumulator
	endToEndWithRetry       metricAccumulator
	receiveToApplyWithRetry metricAccumulator

	cumulative telemetry.LagAccumulators
}

// NewPartitionTracker creates a new instance of LagTracker (NewLagTracker signature alias)
func NewLagTracker() *LagTracker {
	return &LagTracker{}
}

// RecordLags records the replication lag metrics for a batch of write operations
func (lt *LagTracker) RecordLags(ops []WriteOperation) {
	if lt == nil {
		return
	}
	for _, op := range ops {
		if op.SuccessTime.IsZero() {
			continue
		}

		if !op.ReadTime.IsZero() && !op.EventTime.IsZero() {
			d := op.ReadTime.Sub(op.EventTime)
			lt.eventToRead.Add(d)
			lt.cumulative.EventToRead.AddDuration(d)
		}

		if !op.WorkerReceiveTime.IsZero() && !op.ReadTime.IsZero() {
			d := op.WorkerReceiveTime.Sub(op.ReadTime)
			lt.readToWorkerReceive.Add(d)
			lt.cumulative.ReadToWorkerReceive.AddDuration(d)
		}

		if op.SuccessAfterRetry {
			if !op.EventTime.IsZero() {
				d := op.SuccessTime.Sub(op.EventTime)
				lt.endToEndWithRetry.Add(d)
				lt.cumulative.EndToEndWithRetry.AddDuration(d)
			}
			if !op.WorkerReceiveTime.IsZero() {
				lt.receiveToApplyWithRetry.Add(op.SuccessTime.Sub(op.WorkerReceiveTime))
			}
		} else {
			if !op.WorkerReceiveTime.IsZero() {
				d := op.SuccessTime.Sub(op.WorkerReceiveTime)
				lt.receiveToApply.Add(d)
				lt.cumulative.ReceiveToApply.AddDuration(d)
			}
			if !op.EventTime.IsZero() {
				d := op.SuccessTime.Sub(op.EventTime)
				lt.endToEnd.Add(d)
				lt.cumulative.EndToEnd.AddDuration(d)
			}
		}
	}
}

// RecordEventToRead records only the event-to-read lag metric.
// This is useful in dry-run mode where full WriteOperations are not constructed.
func (lt *LagTracker) RecordEventToRead(eventTime, readTime time.Time) {
	if lt == nil {
		return
	}
	if !readTime.IsZero() && !eventTime.IsZero() {
		d := readTime.Sub(eventTime)
		lt.eventToRead.Add(d)
		lt.cumulative.EventToRead.AddDuration(d)
	}
}

// Flush returns the accumulated lag averages, then resets internal interval counters
func (lt *LagTracker) Flush() LagFlushResult {
	if lt == nil {
		return LagFlushResult{}
	}
	res := LagFlushResult{
		EventToReadLag:             lt.eventToRead.Average(),
		ReadToWorkerReceiveLag:     lt.readToWorkerReceive.Average(),
		ReceiveToApplyLag:          lt.receiveToApply.Average(),
		EndToEndLag:                lt.endToEnd.Average(),
		EndToEndWithRetryLag:       lt.endToEndWithRetry.Average(),
		ReceiveToApplyWithRetryLag: lt.receiveToApplyWithRetry.Average(),
	}

	lt.eventToRead.Reset()
	lt.readToWorkerReceive.Reset()
	lt.receiveToApply.Reset()
	lt.endToEnd.Reset()
	lt.endToEndWithRetry.Reset()
	lt.receiveToApplyWithRetry.Reset()

	return res
}

// CumulativeSnapshot returns the non-destructive cumulative lag accumulators
// across all intervals since the LagTracker was created.
func (lt *LagTracker) CumulativeSnapshot() telemetry.LagAccumulators {
	if lt == nil {
		return telemetry.LagAccumulators{}
	}
	return lt.cumulative
}
