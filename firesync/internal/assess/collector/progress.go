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

package collector

import (
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/capturefile"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

// ProgressSnapshot captures point-in-time run progress and collected telemetry counts
// during a live `firesync assess start` execution (strictly zero-PII).
type ProgressSnapshot struct {
	Phase                     string
	WindowStartedAt           time.Time
	EstimatedEndAt            time.Time
	Duration                  time.Duration
	PriorDuration             time.Duration
	DatabasesScanned          int
	CollectionsCount          int
	TotalIndexes              int
	SampledDocuments          int
	SnapshotsCount            int
	QueryOpsSampled           int
	ChangeStreamBursts        int
	ChangeStreamEvents        int
	ChangeStreamInsertEvents  int
	ChangeStreamUpdateEvents  int
	ChangeStreamReplaceEvents int
	ChangeStreamDeleteEvents  int
	ObservedReadOps           int64
	ObservedWriteOps          int64
	ObservedInsertOps         int64
	ObservedQueryOps          int64
	ObservedUpdateOps         int64
	ObservedDeleteOps         int64
	ObservedGetMoreOps        int64
	ObservedDocsReturned      int64
	ObservedDocsInserted      int64
	ObservedDocsUpdated       int64
	ObservedDocsDeleted       int64
	WarningsCount             int
}

type cumulativeOpCounters struct {
	insertOps    int64
	queryOps     int64
	updateOps    int64
	deleteOps    int64
	getMoreOps   int64
	docsReturned int64
	docsInserted int64
	docsUpdated  int64
	docsDeleted  int64
}

func (c *cumulativeOpCounters) addSnapshotDelta(cur, prev schema.NodeCounterSnapshot) {
	restarted := cur.UptimeSeconds < prev.UptimeSeconds
	c.insertOps += capturefile.PositiveCounterDelta(cur.OpInsert, prev.OpInsert, restarted)
	c.queryOps += capturefile.PositiveCounterDelta(cur.OpQuery, prev.OpQuery, restarted)
	c.updateOps += capturefile.PositiveCounterDelta(cur.OpUpdate, prev.OpUpdate, restarted)
	c.deleteOps += capturefile.PositiveCounterDelta(cur.OpDelete, prev.OpDelete, restarted)
	c.getMoreOps += capturefile.PositiveCounterDelta(cur.OpGetMore, prev.OpGetMore, restarted)
	c.docsReturned += capturefile.PositiveCounterDelta(cur.DocReturned, prev.DocReturned, restarted)
	c.docsInserted += capturefile.PositiveCounterDelta(cur.DocInserted, prev.DocInserted, restarted)
	c.docsUpdated += capturefile.PositiveCounterDelta(cur.DocUpdated, prev.DocUpdated, restarted)
	c.docsDeleted += capturefile.PositiveCounterDelta(cur.DocDeleted, prev.DocDeleted, restarted)
}

func (s *captureSession) updateQueryOpsSampled() {
	count := 0
	if s.profileAcc != nil {
		count = max(s.profileAcc.summary.TotalSampledOps, s.profileAcc.summary.DMLTotalSampled)
	}
	if count == 0 && s.currentOpAcc != nil {
		count = max(s.currentOpAcc.summary.TotalSampledOps, s.currentOpAcc.summary.DMLTotalSampled)
	}
	s.capMu.Lock()
	s.queryOpsSampled = count
	s.capMu.Unlock()
}

func (s *captureSession) emitProgress(phase string) {
	if s.opts.OnProgress == nil {
		return
	}
	s.capMu.Lock()
	if phase != "" {
		s.currentPhase = phase
	}
	effectivePhase := s.currentPhase
	if effectivePhase == "" {
		effectivePhase = "running"
	}
	snap := ProgressSnapshot{
		Phase:                effectivePhase,
		WindowStartedAt:      s.windowStartedAt,
		EstimatedEndAt:       s.deadline,
		Duration:             s.opts.Duration,
		PriorDuration:        s.priorDuration,
		DatabasesScanned:     len(s.capture.Cluster.DatabasesScanned),
		CollectionsCount:     len(s.capture.Collections),
		SnapshotsCount:       len(s.capture.Snapshots) + s.priorSnapshotsCount,
		QueryOpsSampled:      s.queryOpsSampled + s.priorQueryOpsSampled,
		ChangeStreamBursts:   len(s.capture.ChangeStreamBursts) + len(s.priorBursts),
		ObservedInsertOps:    s.opTotals.insertOps + s.priorOpTotals.InsertOps,
		ObservedQueryOps:     s.opTotals.queryOps + s.priorOpTotals.QueryOps,
		ObservedUpdateOps:    s.opTotals.updateOps + s.priorOpTotals.UpdateOps,
		ObservedDeleteOps:    s.opTotals.deleteOps + s.priorOpTotals.DeleteOps,
		ObservedGetMoreOps:   s.opTotals.getMoreOps + s.priorOpTotals.GetMoreOps,
		ObservedReadOps:      (s.opTotals.queryOps + s.opTotals.getMoreOps) + (s.priorOpTotals.QueryOps + s.priorOpTotals.GetMoreOps),
		ObservedWriteOps:     (s.opTotals.insertOps + s.opTotals.updateOps + s.opTotals.deleteOps) + (s.priorOpTotals.InsertOps + s.priorOpTotals.UpdateOps + s.priorOpTotals.DeleteOps),
		ObservedDocsReturned: s.opTotals.docsReturned + s.priorOpTotals.DocsReturned,
		ObservedDocsInserted: s.opTotals.docsInserted + s.priorOpTotals.DocsInserted,
		ObservedDocsUpdated:  s.opTotals.docsUpdated + s.priorOpTotals.DocsUpdated,
		ObservedDocsDeleted:  s.opTotals.docsDeleted + s.priorOpTotals.DocsDeleted,
		WarningsCount:        len(s.capture.Warnings),
	}
	for _, c := range s.capture.Collections {
		snap.TotalIndexes += len(c.Indexes)
		if c.SampledDocs > 0 {
			snap.SampledDocuments += c.SampledDocs
		} else {
			snap.SampledDocuments += len(c.DocSamples)
		}
	}
	for _, b := range s.priorBursts {
		snap.ChangeStreamEvents += b.TotalEvents
		snap.ChangeStreamInsertEvents += b.InsertEvents
		snap.ChangeStreamUpdateEvents += b.UpdateEvents
		snap.ChangeStreamReplaceEvents += b.ReplaceEvents
		snap.ChangeStreamDeleteEvents += b.DeleteEvents
	}
	for _, b := range s.capture.ChangeStreamBursts {
		snap.ChangeStreamEvents += b.TotalEvents
		snap.ChangeStreamInsertEvents += b.InsertEvents
		snap.ChangeStreamUpdateEvents += b.UpdateEvents
		snap.ChangeStreamReplaceEvents += b.ReplaceEvents
		snap.ChangeStreamDeleteEvents += b.DeleteEvents
	}
	s.capMu.Unlock()

	s.opts.OnProgress(snap)
}
