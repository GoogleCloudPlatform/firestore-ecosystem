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

package capturefile

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

func TestObservedDurationAndOpTotals_IgnoresOfflineGapAndHandlesRestart(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)
	// Session 1: 10:00 -> 10:02 (2m across 30s polls).
	// Offline gap: 10:02 -> 12:00 (1h58m -> ignored!).
	// Session 2: 12:00 -> 12:01 (1m across 30s polls, with node restart at 12:00:30).
	snaps := []schema.NodeCounterSnapshot{
		{Timestamp: t0, NodeID: "n1", UptimeSeconds: 1000, OpQuery: 100, OpInsert: 10},
		{Timestamp: t0.Add(1 * time.Minute), NodeID: "n1", UptimeSeconds: 1060, OpQuery: 200, OpInsert: 25},
		{Timestamp: t0.Add(2 * time.Minute), NodeID: "n1", UptimeSeconds: 1120, OpQuery: 350, OpInsert: 45},
		// Offline gap here (should NOT count toward duration or op delta!)
		{Timestamp: t0.Add(2 * time.Hour), NodeID: "n1", UptimeSeconds: 8200, OpQuery: 9000, OpInsert: 500},
		{Timestamp: t0.Add(2*time.Hour + 30*time.Second), NodeID: "n1", UptimeSeconds: 10, OpQuery: 40, OpInsert: 5}, // restarted
		{Timestamp: t0.Add(2*time.Hour + 1*time.Minute), NodeID: "n1", UptimeSeconds: 40, OpQuery: 90, OpInsert: 15},
	}

	dur := ObservedDuration(snaps, 30*time.Second)
	if dur != 3*time.Minute {
		t.Fatalf("ObservedDuration = %s, want 3m0s", dur)
	}

	ops := ObservedOpTotals(snaps, 30*time.Second)
	// Session 1: query +100 +150 = 250, insert +15 +20 = 35
	// Session 2: restart +40 +50 = 90, insert +5 +10 = 15
	if ops.QueryOps != 340 || ops.InsertOps != 50 {
		t.Errorf("ObservedOpTotals = (query=%d, insert=%d), want (340, 50)", ops.QueryOps, ops.InsertOps)
	}
}

func TestMergeCaptures_AdditiveAcrossSessions(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)
	prior := &schema.WorkloadCapture{
		SchemaVersion: schema.CurrentSchemaVersion,
		ToolVersion:   "v1",
		GeneratedAt:   t0.Add(1 * time.Hour),
		Cluster:       schema.ClusterMetadata{TopologyType: "replicaset", MongoDBVersion: "7.0", NodeCount: 3, DatabasesScanned: []string{"shop"}},
		Collections: []schema.CollectionCapture{
			{Database: "shop", Collection: "orders", DocumentCount: 100, ObservedReadOps: 500, ObservedWriteOps: 200},
		},
		Snapshots: []schema.NodeCounterSnapshot{
			{Timestamp: t0, NodeID: "n1", OpQuery: 100},
			{Timestamp: t0.Add(1 * time.Minute), NodeID: "n1", OpQuery: 200},
		},
		ChangeStreamBursts: []schema.ChangeStreamBurst{
			{StartedAt: t0, DurationSeconds: 30, TotalEvents: 40, InsertEvents: 40},
		},
		QueryProfile: schema.QueryProfileCapture{
			Source:           "system.profile",
			TotalSampledOps:  100,
			PointLookupCount: 60,
			IXScanCount:      40,
			OperatorsSeen:    map[string]int{"$eq": 50},
		},
		Warnings: []string{"warn-1"},
	}

	cur := &schema.WorkloadCapture{
		SchemaVersion: schema.CurrentSchemaVersion,
		ToolVersion:   "v1",
		GeneratedAt:   t0.Add(2 * time.Hour),
		Cluster:       schema.ClusterMetadata{TopologyType: "replicaset", MongoDBVersion: "7.0", NodeCount: 3, DatabasesScanned: []string{"shop", "billing"}},
		Collections: []schema.CollectionCapture{
			{Database: "shop", Collection: "orders", DocumentCount: 120, ObservedReadOps: 300, ObservedWriteOps: 150},
		},
		Snapshots: []schema.NodeCounterSnapshot{
			{Timestamp: t0.Add(1 * time.Hour), NodeID: "n1", OpQuery: 500},
			{Timestamp: t0.Add(1*time.Hour + 1*time.Minute), NodeID: "n1", OpQuery: 650},
		},
		ChangeStreamBursts: []schema.ChangeStreamBurst{
			{StartedAt: t0.Add(1 * time.Hour), DurationSeconds: 30, TotalEvents: 60, UpdateEvents: 60},
		},
		QueryProfile: schema.QueryProfileCapture{
			Source:           "system.profile",
			TotalSampledOps:  50,
			PointLookupCount: 20,
			IXScanCount:      30,
			OperatorsSeen:    map[string]int{"$eq": 25, "$in": 10},
		},
		Warnings: []string{"warn-1", "warn-2"},
	}

	merged := MergeCaptures(prior, cur)
	if len(merged.Snapshots) != 4 {
		t.Errorf("len(Snapshots) = %d, want 4", len(merged.Snapshots))
	}
	if len(merged.ChangeStreamBursts) != 2 {
		t.Errorf("len(ChangeStreamBursts) = %d, want 2", len(merged.ChangeStreamBursts))
	}
	if merged.Collections[0].ObservedReadOps != 800 || merged.Collections[0].ObservedWriteOps != 350 || merged.Collections[0].DocumentCount != 120 {
		t.Errorf("merged collection = %+v, want reads=800 writes=350 docs=120", merged.Collections[0])
	}
	if merged.QueryProfile.TotalSampledOps != 150 || merged.QueryProfile.OperatorsSeen["$eq"] != 75 || merged.QueryProfile.OperatorsSeen["$in"] != 10 {
		t.Errorf("merged QueryProfile = %+v", merged.QueryProfile)
	}
	if len(merged.Warnings) != 2 {
		t.Errorf("merged Warnings = %v, want 2 unique", merged.Warnings)
	}
}

func TestLoadExistingCapture_PrefersLongerObservedDuration(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	t0 := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)

	outPath := filepath.Join(dir, "capture.json")
	shortCap := schema.WorkloadCapture{
		SchemaVersion: schema.CurrentSchemaVersion,
		Snapshots: []schema.NodeCounterSnapshot{
			{Timestamp: t0, NodeID: "n1"},
			{Timestamp: t0.Add(1 * time.Minute), NodeID: "n1"},
		},
	}
	raw, _ := json.Marshal(shortCap)
	if err := os.WriteFile(outPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}

	cpPath := filepath.Join(dir, "checkpoint.jsonl")
	rec1, _ := json.Marshal(schema.CheckpointRecord{RecordType: "snapshot", Snapshot: &schema.NodeCounterSnapshot{Timestamp: t0, NodeID: "n1"}})
	rec2, _ := json.Marshal(schema.CheckpointRecord{RecordType: "snapshot", Snapshot: &schema.NodeCounterSnapshot{Timestamp: t0.Add(3 * time.Minute), NodeID: "n1"}})
	if err := os.WriteFile(cpPath, append(append(rec1, '\n'), append(rec2, '\n')...), 0o600); err != nil {
		t.Fatal(err)
	}

	got, src, dur := LoadExistingCapture(cpPath, outPath, 30*time.Second, nil)
	if got == nil || src != cpPath || dur != 3*time.Minute {
		t.Fatalf("LoadExistingCapture = (cap!=nil:%v, src=%q, dur=%s), want (true, %q, 3m0s)", got != nil, src, dur, cpPath)
	}
}

func TestDefaultCheckpointPath(t *testing.T) {
	t.Parallel()
	cases := []struct {
		in   string
		want string
	}{
		{"", ""},
		{"   ", ""},
		{"workload_capture.json", "workload_capture.checkpoint.jsonl"},
		{"/tmp/dir/peak.json", filepath.Join("/tmp/dir", "peak.checkpoint.jsonl")},
		{"/tmp/dir/PEAK.JSON", filepath.Join("/tmp/dir", "PEAK.checkpoint.jsonl")},
		{"/tmp/dir/capture.out", filepath.Join("/tmp/dir", "capture.out.checkpoint.jsonl")},
	}
	for _, tc := range cases {
		if got := DefaultCheckpointPath(tc.in); got != tc.want {
			t.Errorf("DefaultCheckpointPath(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestMergeCaptures_PreservesDocCompatMetricsAndWeightsFilteredCounts(t *testing.T) {
	t.Parallel()

	prior := &schema.WorkloadCapture{
		SchemaVersion:          schema.CurrentSchemaVersion,
		CompatibilityCollected: true,
		Collections: []schema.CollectionCapture{
			{
				Database: "shop", Collection: "orders",
				SampledDocs: 50, MaxSampledBSONBytes: 8192, MaxNestingDepth: 7,
				EmptyFieldNameHits: 2, DBRefHits: 4, ReservedFieldNameHits: 1,
				BSONTypeCounts: map[string]int{"string": 100},
				IDTypeCounts:   map[string]int{"objectId": 50},
				Indexes:        []schema.IndexCapture{{Name: "idx_coll", HasCollation: true}},
				DocSamples:     []schema.DocShapeSample{{RawBSONBytes: 256}},
			},
			{
				Database: "shop", Collection: "users",
				SampledDocs: 20, DBRefHits: 5, OutOfRangeDateHits: 2,
				DocSamples: []schema.DocShapeSample{{RawBSONBytes: 128}},
			},
		},
		QueryProfile: schema.QueryProfileCapture{
			Source:                   "system.profile",
			TotalSampledOps:          10,
			CountOnlyCount:           10,
			UnfilteredCountOnlyCount: 8, // 2 filtered counts with avg 100 keys
			AvgCountKeysExamined:     100,
		},
	}
	current := &schema.WorkloadCapture{
		SchemaVersion:          schema.CurrentSchemaVersion,
		CompatibilityCollected: false,
		Collections: []schema.CollectionCapture{
			// Session 2 ran with --sample-docs 0 on orders
			{
				Database: "shop", Collection: "orders",
				Indexes: []schema.IndexCapture{{Name: "idx_coll"}},
			},
			// Session 2 sampled docs on users without --compatibility
			{
				Database: "shop", Collection: "users",
				SampledDocs: 20,
				DocSamples:  []schema.DocShapeSample{{RawBSONBytes: 140}},
			},
		},
		QueryProfile: schema.QueryProfileCapture{
			Source:                   "system.profile",
			TotalSampledOps:          2,
			CountOnlyCount:           2,
			UnfilteredCountOnlyCount: 0, // 2 filtered counts with avg 200 keys -> merged avg must be 150
			AvgCountKeysExamined:     200,
		},
	}

	merged := MergeCaptures(prior, current)
	if !merged.CompatibilityCollected {
		t.Fatalf("expected merged CompatibilityCollected=true")
	}
	orders := merged.Collections[0]
	if orders.MaxSampledBSONBytes != 8192 || orders.MaxNestingDepth != 7 || orders.EmptyFieldNameHits != 2 || orders.DBRefHits != 4 || orders.ReservedFieldNameHits != 1 || orders.BSONTypeCounts["string"] != 100 || !orders.Indexes[0].HasCollation {
		t.Errorf("orders lost prior doc/compat metrics: %+v", orders)
	}
	users := merged.Collections[1]
	if users.DBRefHits != 5 || users.OutOfRangeDateHits != 2 {
		t.Errorf("users lost prior compat hit counters when session 2 ran without --compatibility: %+v", users)
	}
	if merged.QueryProfile.AvgCountKeysExamined != 150 {
		t.Errorf("AvgCountKeysExamined = %.2f, want 150.00 (weighted by filtered counts 2 and 2)", merged.QueryProfile.AvgCountKeysExamined)
	}
}

func TestSummarizeSnapshotWindow_SkipsOfflineGapPreservesTwoSnapshotSpan(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC)

	// 2-snapshot synthetic 24h capture preserves full span.
	twoSnaps := []schema.NodeCounterSnapshot{
		{Timestamp: t0, NodeID: "n1", UptimeSeconds: 100, OpQuery: 100, OpInsert: 10},
		{Timestamp: t0.Add(24 * time.Hour), NodeID: "n1", UptimeSeconds: 86500, OpQuery: 1100, OpInsert: 110},
	}
	s2 := SummarizeSnapshotWindow(twoSnaps)
	if s2.WindowSeconds != 86400 || s2.ReadOps != 1000 || s2.WriteOps != 100 {
		t.Fatalf("2-snapshot summary = %+v, want 86400s / 1000r / 100w", s2)
	}

	// Resumed multi-session capture with 3h offline gap between two 5m sessions.
	resumed := []schema.NodeCounterSnapshot{
		{Timestamp: t0, NodeID: "n1", UptimeSeconds: 100, OpQuery: 100, OpInsert: 10},
		{Timestamp: t0.Add(5 * time.Minute), NodeID: "n1", UptimeSeconds: 400, OpQuery: 200, OpInsert: 20},
		// 3-hour offline gap where 50,000 uncaptured ops occurred
		{Timestamp: t0.Add(3*time.Hour + 5*time.Minute), NodeID: "n1", UptimeSeconds: 11200, OpQuery: 50200, OpInsert: 5020},
		{Timestamp: t0.Add(3*time.Hour + 10*time.Minute), NodeID: "n1", UptimeSeconds: 11500, OpQuery: 50350, OpInsert: 5050},
	}
	sr := SummarizeSnapshotWindow(resumed)
	if sr.WindowSeconds != 600 || sr.ReadOps != 250 || sr.WriteOps != 40 {
		t.Fatalf("resumed summary = %+v, want 600s / 250r / 40w (excluding 3h offline gap)", sr)
	}

	// Long poll interval (> 15m) with a short finalization interval ([0m, 20m, 40m, 41m]) must
	// retain all 3 intervals rather than letting minStep=1m drop the 20m intervals.
	longPoll := []schema.NodeCounterSnapshot{
		{Timestamp: t0, NodeID: "n1", UptimeSeconds: 100, OpQuery: 100, OpInsert: 10},
		{Timestamp: t0.Add(20 * time.Minute), NodeID: "n1", UptimeSeconds: 1300, OpQuery: 300, OpInsert: 30},
		{Timestamp: t0.Add(40 * time.Minute), NodeID: "n1", UptimeSeconds: 2500, OpQuery: 500, OpInsert: 50},
		{Timestamp: t0.Add(41 * time.Minute), NodeID: "n1", UptimeSeconds: 2560, OpQuery: 510, OpInsert: 51},
	}
	sl := SummarizeSnapshotWindow(longPoll)
	if sl.WindowSeconds != 2460 || sl.ReadOps != 410 || sl.WriteOps != 41 {
		t.Fatalf("long-poll summary = %+v, want 2460s / 410r / 41w", sl)
	}
}
