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
	"sync"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

func TestCumulativeOpCounters_AddSnapshotDeltaAndNodeRestart(t *testing.T) {
	t.Parallel()

	var c cumulativeOpCounters
	snap1 := schema.NodeCounterSnapshot{
		NodeID:        "node-1",
		UptimeSeconds: 1000,
		OpQuery:       500,
		OpGetMore:     100,
		OpInsert:      50,
		OpUpdate:      75,
		OpDelete:      25,
		DocReturned:   2000,
		DocInserted:   50,
		DocUpdated:    70,
		DocDeleted:    20,
	}
	snap2 := schema.NodeCounterSnapshot{
		NodeID:        "node-1",
		UptimeSeconds: 1030,
		OpQuery:       800,  // +300
		OpGetMore:     150,  // +50
		OpInsert:      90,   // +40
		OpUpdate:      125,  // +50
		OpDelete:      35,   // +10
		DocReturned:   3500, // +1500
		DocInserted:   90,   // +40
		DocUpdated:    110,  // +40
		DocDeleted:    30,   // +10
	}
	c.addSnapshotDelta(snap2, snap1)
	if c.queryOps != 300 || c.getMoreOps != 50 || c.insertOps != 40 || c.updateOps != 50 || c.deleteOps != 10 {
		t.Fatalf("unexpected normal op deltas: %+v", c)
	}
	if c.docsReturned != 1500 || c.docsInserted != 40 || c.docsUpdated != 40 || c.docsDeleted != 10 {
		t.Fatalf("unexpected normal doc deltas: %+v", c)
	}

	// Simulate node restart (UptimeSeconds drops below previous): counts post-restart totals.
	snap3 := schema.NodeCounterSnapshot{
		NodeID:        "node-1",
		UptimeSeconds: 15,
		OpQuery:       20,
		OpGetMore:     5,
		OpInsert:      12,
		OpUpdate:      8,
		OpDelete:      3,
		DocReturned:   60,
		DocInserted:   12,
		DocUpdated:    8,
		DocDeleted:    3,
	}
	c.addSnapshotDelta(snap3, snap2)
	if c.queryOps != 320 || c.getMoreOps != 55 || c.insertOps != 52 || c.updateOps != 58 || c.deleteOps != 13 {
		t.Fatalf("unexpected post-restart op totals: %+v", c)
	}
}

func TestCaptureSession_EmitProgressConcurrentSafe(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	var got []ProgressSnapshot
	s, err := newCaptureSession(Options{
		URI:      "mongodb://src.example.com:27017/?tls=true",
		Duration: 10 * time.Minute,
		OnProgress: func(ps ProgressSnapshot) {
			mu.Lock()
			got = append(got, ps)
			mu.Unlock()
		},
	})
	if err != nil {
		t.Fatalf("newCaptureSession: %v", err)
	}

	now := time.Now().UTC()
	s.capture.Cluster.DatabasesScanned = []string{"shop"}
	s.capture.Collections = []schema.CollectionCapture{
		{
			Database:    "shop",
			Collection:  "orders",
			SampledDocs: 200,
			Indexes:     []schema.IndexCapture{{Name: "_id_"}, {Name: "email_1"}},
		},
	}
	s.capMu.Lock()
	s.windowStartedAt = now
	s.deadline = now.Add(10 * time.Minute)
	s.capture.Snapshots = []schema.NodeCounterSnapshot{{NodeID: "n1"}, {NodeID: "n1"}}
	s.opTotals.queryOps = 120
	s.opTotals.getMoreOps = 30
	s.opTotals.insertOps = 40
	s.opTotals.updateOps = 50
	s.opTotals.deleteOps = 10
	s.queryOpsSampled = 75
	s.capture.ChangeStreamBursts = []schema.ChangeStreamBurst{
		{TotalEvents: 60, InsertEvents: 25, UpdateEvents: 20, ReplaceEvents: 5, DeleteEvents: 10},
	}
	s.capMu.Unlock()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		s.emitProgress("polling")
	}()
	go func() {
		defer wg.Done()
		s.emitProgress("")
	}()
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	if len(got) != 2 {
		t.Fatalf("len(progress) = %d, want 2", len(got))
	}
	last := got[len(got)-1]
	if last.SampledDocuments != 200 || last.SnapshotsCount != 2 || last.QueryOpsSampled != 75 ||
		last.ChangeStreamBursts != 1 || last.ChangeStreamEvents != 60 ||
		last.ObservedReadOps != 150 || last.ObservedWriteOps != 100 {
		t.Errorf("unexpected progress snapshot: %+v", last)
	}
}
