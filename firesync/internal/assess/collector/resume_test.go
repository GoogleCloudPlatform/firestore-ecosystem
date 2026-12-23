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
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/capturefile"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/mongoclient"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

func TestEnableSampledProfilers_PreservesLeftoverBaselineSidecar(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	statePath := filepath.Join(dir, "capture.json.profiler_state.json")

	// Simulate leftover sidecar from a previously crashed --enable-profiler run where
	// the true pre-assess baseline was was=0, slowms=100 (even though MongoDB currently
	// still has our crashed level=1, slowms=0 active!).
	priorState := PersistedProfilerState{
		CreatedAt: time.Now().UTC().Add(-1 * time.Hour),
		Entries: []PersistedProfilerEntry{
			{Host: "node1:27017", DBName: "app", Was: 0, SlowMS: 100, HasSlowMS: true},
		},
	}
	raw, err := json.Marshal(priorState)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(statePath, raw, 0o600); err != nil {
		t.Fatal(err)
	}

	var restoredLevel int64 = -1
	var restoredSlowMS int64 = -1
	fc := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			if len(cmd) == 0 || cmd[0].Key != "profile" {
				return nil, errors.New("unexpected command")
			}
			switch v := cmd[0].Value.(type) {
			case int:
				if v == -1 {
					// If probeProfilerState were called, it would wrongly see our crashed level 1!
					t.Errorf("probeProfilerState should not overwrite saved baseline for (node1:27017, app)")
					return bson.Marshal(bson.D{{Key: "was", Value: int64(1)}, {Key: "slowms", Value: int64(0)}})
				}
				return bson.Marshal(bson.D{{Key: "ok", Value: 1}})
			case int64:
				restoredLevel = v
				for _, kv := range cmd {
					if kv.Key == "slowms" {
						if ms, ok := kv.Value.(int64); ok {
							restoredSlowMS = ms
						}
					}
				}
				return bson.Marshal(bson.D{{Key: "ok", Value: 1}})
			}
			return bson.Marshal(bson.D{{Key: "ok", Value: 1}})
		},
	}

	restoreList, _, err := enableSampledProfilers(
		context.Background(),
		[]mongoclient.Client{fc},
		[]string{"node1:27017"},
		[]string{"app"},
		0.02,
		statePath,
		anonymize.New(false, ""),
	)
	if err != nil {
		t.Fatalf("enableSampledProfilers: %v", err)
	}
	if len(restoreList) != 1 || restoreList[0].was != 0 || restoreList[0].slowms != 100 {
		t.Fatalf("restoreList = %+v, want preserved baseline was=0 slowms=100", restoreList)
	}

	if ok := restoreProfilers(context.Background(), restoreList, nil, statePath); !ok {
		t.Fatal("restoreProfilers returned false")
	}
	if restoredLevel != 0 || restoredSlowMS != 100 {
		t.Errorf("restored (level=%d, slowms=%d), want (0, 100)", restoredLevel, restoredSlowMS)
	}
}

func TestCaptureSession_AdditiveResumeLoadsPriorCaptureAndSubtractsDuration(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	outPath := filepath.Join(dir, "capture.json")
	t0 := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)

	prior := &schema.WorkloadCapture{
		SchemaVersion: schema.CurrentSchemaVersion,
		ToolVersion:   "v1",
		GeneratedAt:   t0.Add(5 * time.Minute),
		Cluster:       schema.ClusterMetadata{TopologyType: "replicaset", MongoDBVersion: "7.0", NodeCount: 1, DatabasesScanned: []string{"shop"}},
		Snapshots: []schema.NodeCounterSnapshot{
			{Timestamp: t0, NodeID: "n1", UptimeSeconds: 100, OpQuery: 100, OpInsert: 10},
			{Timestamp: t0.Add(5 * time.Minute), NodeID: "n1", UptimeSeconds: 400, OpQuery: 600, OpInsert: 60},
		},
		ChangeStreamBursts: []schema.ChangeStreamBurst{
			{StartedAt: t0, DurationSeconds: 30, TotalEvents: 25, InsertEvents: 25},
		},
		// TotalSampledOps (80) already includes DMLTotalSampled (30); progress must not double-count to 110.
		QueryProfile: schema.QueryProfileCapture{Source: "system.profile", TotalSampledOps: 80, DMLTotalSampled: 30},
	}
	if err := WriteCaptureJSON(outPath, prior); err != nil {
		t.Fatalf("WriteCaptureJSON(prior): %v", err)
	}

	var gotProgress ProgressSnapshot
	s, err := newCaptureSession(Options{
		URI:          "mongodb://src.example.com:27017/?tls=true",
		Duration:     10 * time.Minute,
		PollInterval: 30 * time.Second,
		OutputPath:   outPath,
		OnProgress: func(ps ProgressSnapshot) {
			gotProgress = ps
		},
	})
	if err != nil {
		t.Fatalf("newCaptureSession: %v", err)
	}

	s.loadPriorCapture()
	if s.priorDuration != 5*time.Minute {
		t.Fatalf("priorDuration = %s, want 5m0s", s.priorDuration)
	}
	s.emitProgress("discovering")
	if gotProgress.PriorDuration != 5*time.Minute || gotProgress.SnapshotsCount != 2 ||
		gotProgress.ChangeStreamBursts != 1 || gotProgress.ChangeStreamEvents != 25 ||
		gotProgress.QueryOpsSampled != 80 || gotProgress.ObservedReadOps != 500 || gotProgress.ObservedWriteOps != 50 {
		t.Errorf("resumed progress snapshot = %+v", gotProgress)
	}

	// Emit final outputs with a new snapshot and verify output JSON is additive (3 snapshots total).
	s.capture.Snapshots = []schema.NodeCounterSnapshot{
		{Timestamp: t0.Add(1 * time.Hour), NodeID: "n1", UptimeSeconds: 3700, OpQuery: 900, OpInsert: 90},
	}
	if err := s.emitFinalOutputs(); err != nil {
		t.Fatalf("emitFinalOutputs: %v", err)
	}
	if len(s.capture.Snapshots) != 3 {
		t.Errorf("merged capture snapshots = %d, want 3 (2 prior + 1 new)", len(s.capture.Snapshots))
	}
}

func TestAutoCheckpoint_SeedsFromPriorAndCleansUpOnCompletion(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	outPath := filepath.Join(dir, "workload_capture.json")
	autoCP := capturefile.DefaultCheckpointPath(outPath)
	t0 := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)

	// Session 1 completed cleanly: only workload_capture.json exists on disk.
	prior := &schema.WorkloadCapture{
		SchemaVersion: schema.CurrentSchemaVersion,
		Snapshots: []schema.NodeCounterSnapshot{
			{Timestamp: t0, NodeID: "n1", UptimeSeconds: 100, OpQuery: 100},
			{Timestamp: t0.Add(5 * time.Minute), NodeID: "n1", UptimeSeconds: 400, OpQuery: 400},
		},
	}
	if err := WriteCaptureJSON(outPath, prior); err != nil {
		t.Fatalf("WriteCaptureJSON: %v", err)
	}

	// Session 2 starts without CheckpointPath; auto-checkpoint should be created and seeded.
	s, err := newCaptureSession(Options{
		URI:          "mongodb://src.example.com:27017/?tls=true",
		Duration:     10 * time.Minute,
		PollInterval: 30 * time.Second,
		OutputPath:   outPath,
	})
	if err != nil {
		t.Fatalf("newCaptureSession: %v", err)
	}
	if !s.autoCheckpoint || s.checkpointPath != autoCP {
		t.Fatalf("autoCheckpoint=%v checkpointPath=%q, want true & %q", s.autoCheckpoint, s.checkpointPath, autoCP)
	}
	s.loadPriorCapture()
	if !s.priorFromOutputOnly {
		t.Fatalf("expected priorFromOutputOnly=true when resuming from %q without existing checkpoint", outPath)
	}
	if err := s.openCheckpoint(); err != nil {
		t.Fatalf("openCheckpoint: %v", err)
	}
	// Simulate a new snapshot appended mid-session before a crash.
	s.capMu.Lock()
	snap := schema.NodeCounterSnapshot{Timestamp: t0.Add(1 * time.Hour), NodeID: "n1", UptimeSeconds: 3700, OpQuery: 900}
	s.capture.Snapshots = append(s.capture.Snapshots, snap)
	s.appendCheckpointLocked(schema.CheckpointRecord{RecordType: "snapshot", RecordedAt: snap.Timestamp, Snapshot: &snap})
	s.capMu.Unlock()
	s.closeCheckpoint()

	// Verify the auto-checkpoint on disk contains BOTH prior (2) + new (1) = 3 snapshots if crashed.
	replayed, err := capturefile.Load(autoCP, nil)
	if err != nil {
		t.Fatalf("capturefile.Load(autoCP): %v", err)
	}
	if len(replayed.Snapshots) != 3 {
		t.Fatalf("replayed auto-checkpoint snapshots = %d, want 3", len(replayed.Snapshots))
	}

	// Now simulate Session 3 resuming automatically from the leftover auto-checkpoint and completing cleanly.
	s3, err := newCaptureSession(Options{
		URI:          "mongodb://src.example.com:27017/?tls=true",
		Duration:     10 * time.Minute,
		PollInterval: 30 * time.Second,
		OutputPath:   outPath,
	})
	if err != nil {
		t.Fatalf("newCaptureSession s3: %v", err)
	}
	s3.loadPriorCapture()
	if s3.priorFromOutputOnly {
		t.Fatalf("expected priorFromOutputOnly=false when resuming from leftover auto-checkpoint")
	}
	if len(s3.priorCapture.Snapshots) != 3 {
		t.Fatalf("s3 prior snapshots = %d, want 3", len(s3.priorCapture.Snapshots))
	}
	if err := s3.openCheckpoint(); err != nil {
		t.Fatalf("s3 openCheckpoint: %v", err)
	}
	if err := s3.emitFinalOutputs(); err != nil {
		t.Fatalf("s3 emitFinalOutputs: %v", err)
	}
	// On clean completion, the automatic checkpoint sidecar must be removed while outPath persists.
	if _, err := os.Stat(autoCP); !os.IsNotExist(err) {
		t.Errorf("expected auto-checkpoint %q to be cleaned up on completion, stat err = %v", autoCP, err)
	}
	finalCap, err := capturefile.Load(outPath, nil)
	if err != nil {
		t.Fatalf("capturefile.Load(outPath): %v", err)
	}
	if len(finalCap.Snapshots) != 3 {
		t.Errorf("final merged snapshots = %d, want 3", len(finalCap.Snapshots))
	}
}

func TestEnableSampledProfilers_RetainsUntargetedAndFailedPriorSidecarEntries(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	statePath := filepath.Join(dir, "capture.json.profiler_state.json")

	// Simulate Run 1 crashing after enabling profiling on both db1 and db2.
	priorState := PersistedProfilerState{
		CreatedAt: time.Now().UTC().Add(-30 * time.Minute),
		Entries: []PersistedProfilerEntry{
			{Host: "node1:27017", DBName: "db1", Was: 0, SlowMS: 100, HasSlowMS: true, SampleRate: 1.0, HasSampleRate: true},
			{Host: "node1:27017", DBName: "db2", Was: 0, SlowMS: 100, HasSlowMS: true, SampleRate: 1.0, HasSampleRate: true},
		},
	}
	raw, _ := json.Marshal(priorState)
	if err := os.WriteFile(statePath, raw, 0o600); err != nil {
		t.Fatal(err)
	}

	// Case 1: Run 2 retries with subset --db db1. On clean exit, db1 is restored and pruned,
	// while db2's original crash-recovery baseline remains preserved in statePath.
	var restoredDBs []string
	fc := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			if len(cmd) > 0 && cmd[0].Key == "profile" {
				if v, ok := cmd[0].Value.(int64); ok && v == 0 {
					restoredDBs = append(restoredDBs, db)
				}
				return bson.Marshal(bson.M{"was": int64(1), "slowms": int64(0), "sampleRate": 0.02, "ok": 1})
			}
			return nil, errors.New("unexpected command")
		},
	}

	restoreList, _, err := enableSampledProfilers(context.Background(), []mongoclient.Client{fc}, []string{"node1:27017"}, []string{"db1"}, 0.02, statePath, anonymize.New(false, ""))
	if err != nil {
		t.Fatalf("enableSampledProfilers subset: %v", err)
	}
	if len(restoreList) != 1 || restoreList[0].dbName != "db1" {
		t.Fatalf("restoreList = %+v, want [db1]", restoreList)
	}
	// Sidecar must still hold both db1 and db2 while db1 is active.
	midState, err := loadPriorProfilerState(statePath)
	if err != nil || len(midState.Entries) != 2 {
		t.Fatalf("mid-run sidecar entries = %+v (err=%v), want 2", midState, err)
	}
	if fullyCleared := restoreProfilers(context.Background(), restoreList, nil, statePath); fullyCleared {
		t.Fatalf("expected restoreProfilers to return false while untargeted db2 remains in sidecar")
	}
	afterState, err := loadPriorProfilerState(statePath)
	if err != nil || len(afterState.Entries) != 1 || afterState.Entries[0].DBName != "db2" {
		t.Fatalf("post-restore sidecar entries = %+v (err=%v), want only [db2]", afterState, err)
	}

	// Case 2: Run 3 retries db2, but applySampledProfiler fails with permission error.
	// db2's prior sidecar baseline must NOT be deleted and must remain in restoreList.
	failFC := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			return nil, errors.New("not authorized to enableProfiler")
		},
	}
	restoreList3, _, err := enableSampledProfilers(context.Background(), []mongoclient.Client{failFC}, []string{"node1:27017"}, []string{"db2"}, 0.02, statePath, anonymize.New(false, ""))
	if err != nil {
		t.Fatalf("enableSampledProfilers failed-enable: %v", err)
	}
	if len(restoreList3) != 1 || restoreList3[0].dbName != "db2" {
		t.Fatalf("expected prior-sidecar db2 to stay in restoreList after enable failure, got %+v", restoreList3)
	}
	stillSaved, err := loadPriorProfilerState(statePath)
	if err != nil || len(stillSaved.Entries) != 1 || stillSaved.Entries[0].DBName != "db2" {
		t.Fatalf("sidecar after failed enable = %+v (err=%v), want [db2] preserved", stillSaved, err)
	}
}

func TestCaptureSession_ResumeNeverAddsLifetimeTopCounters(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	outPath := filepath.Join(dir, "capture.json")
	t0 := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)

	prior := &schema.WorkloadCapture{
		SchemaVersion: schema.CurrentSchemaVersion,
		Cluster:       schema.ClusterMetadata{TopologyType: "replicaset", MongoDBVersion: "7.0", NodeCount: 1},
		Collections: []schema.CollectionCapture{
			{
				Database:          "shop",
				Collection:        "orders",
				ObservedReadOps:   100,
				ObservedWriteOps:  40,
				ObservedInsertOps: 25,
				ObservedUpdateOps: 10,
				ObservedDeleteOps: 5,
			},
		},
		Snapshots: []schema.NodeCounterSnapshot{
			{Timestamp: t0, NodeID: "n1", UptimeSeconds: 1000, OpQuery: 1000},
			{Timestamp: t0.Add(10 * time.Minute), NodeID: "n1", UptimeSeconds: 1600, OpQuery: 1100},
		},
	}
	if err := WriteCaptureJSON(outPath, prior); err != nil {
		t.Fatalf("WriteCaptureJSON: %v", err)
	}

	// Simulate a node with huge lifetime cumulative `top` counters (1,000,000 queries / 500,000 inserts).
	topCalls := 0
	fc := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			if len(cmd) == 0 {
				return nil, errors.New("empty cmd")
			}
			switch cmd[0].Key {
			case "top":
				topCalls++
				// Second call increments by only +3 reads / +2 inserts.
				q := int64(1_000_000)
				ins := int64(500_000)
				if topCalls > 1 {
					q += 3
					ins += 2
				}
				return bson.Marshal(bson.M{
					"totals": bson.M{
						"shop.orders": bson.M{
							"queries": bson.M{"count": q},
							"insert":  bson.M{"count": ins},
						},
					},
					"ok": 1,
				})
			case "serverStatus":
				return bson.Marshal(bson.M{"uptime": int64(2000), "opcounters": bson.M{"query": int64(1200)}, "ok": 1})
			default:
				return nil, errors.New("unsupported in test")
			}
		},
	}

	// Subcase A: Resuming an already-complete capture (remainingDur == 0).
	sComplete, err := newCaptureSession(Options{
		URI:          "mongodb://src.example.com:27017/?tls=true",
		Duration:     10 * time.Minute,
		PollInterval: 30 * time.Second,
		OutputPath:   outPath,
	})
	if err != nil {
		t.Fatal(err)
	}
	sComplete.loadPriorCapture()
	sComplete.client = fc
	sComplete.nodeClients = map[string]mongoclient.Client{"n1": fc}
	sComplete.nodeRoles = map[string]string{"n1": "primary"}
	sComplete.capture.Collections = []schema.CollectionCapture{{Database: "shop", Collection: "orders"}}

	sComplete.pollWindow(context.Background())
	sComplete.finalizeWindow(context.Background())
	sComplete.collectQueryProfileAndActivity()
	if err := sComplete.emitFinalOutputs(); err != nil {
		t.Fatal(err)
	}
	if sComplete.capture.Collections[0].ObservedReadOps != 100 || sComplete.capture.Collections[0].ObservedWriteOps != 40 {
		t.Fatalf("completed resume corrupted ops with lifetime counters: %+v", sComplete.capture.Collections[0])
	}

	// Subcase B: Resuming with remainingDur > 0 but interrupted within <5s must diff topEnd-topStart (+3/+2),
	// never falling back to lifetime 1,000,000 / 500,000 totals.
	topCalls = 0
	sShort, err := newCaptureSession(Options{
		URI:          "mongodb://src.example.com:27017/?tls=true",
		Duration:     12 * time.Minute, // 2m remaining > 0
		PollInterval: 30 * time.Second,
		OutputPath:   outPath,
	})
	if err != nil {
		t.Fatal(err)
	}
	sShort.loadPriorCapture()
	sShort.client = fc
	sShort.nodeClients = map[string]mongoclient.Client{"n1": fc}
	sShort.nodeRoles = map[string]string{"n1": "primary"}
	sShort.capture.Collections = []schema.CollectionCapture{{Database: "shop", Collection: "orders"}}

	cancelCtx, cancel := context.WithCancel(context.Background())
	cancel() // interrupt immediately (<5s)
	sShort.pollWindow(cancelCtx)
	sShort.finalizeWindow(cancelCtx)
	sShort.collectQueryProfileAndActivity()
	if err := sShort.emitFinalOutputs(); err != nil {
		t.Fatal(err)
	}
	got := sShort.capture.Collections[0]
	if got.ObservedReadOps != 103 || got.ObservedWriteOps != 42 || got.ObservedInsertOps != 27 {
		t.Fatalf("short resumed capture ops = (read=%d, write=%d, insert=%d), want (103, 42, 27)",
			got.ObservedReadOps, got.ObservedWriteOps, got.ObservedInsertOps)
	}
}

func TestEnableSampledProfilers_PreSeedsHostProcessWideBaselineFromPriorSidecar(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	statePath := filepath.Join(dir, "capture.json.profiler_state.json")

	// Run 1 crashed on (node1:27017, shop) with true pre-assess baseline slowms=100, sampleRate=1.0.
	priorState := PersistedProfilerState{
		CreatedAt: time.Now().UTC().Add(-20 * time.Minute),
		Entries: []PersistedProfilerEntry{
			{Host: "node1:27017", DBName: "shop", Was: 0, SlowMS: 100, HasSlowMS: true, SampleRate: 1.0, HasSampleRate: true},
		},
	}
	raw, _ := json.Marshal(priorState)
	if err := os.WriteFile(statePath, raw, 0o600); err != nil {
		t.Fatal(err)
	}

	// Run 2 probes an unrecorded DB ("analytics") BEFORE "shop" on the same host while mongod
	// still reports Run 1's crashed process-wide slowms=0, sampleRate=0.02.
	var lastRestoredSlowMS int64 = -1
	var lastRestoredSampleRate float64 = -1
	fc := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			if len(cmd) == 0 || cmd[0].Key != "profile" {
				return nil, errors.New("unexpected command")
			}
			switch v := cmd[0].Value.(type) {
			case int:
				if v == -1 {
					return bson.Marshal(bson.D{
						{Key: "was", Value: int64(0)},
						{Key: "slowms", Value: int64(0)},
						{Key: "sampleRate", Value: 0.02},
						{Key: "ok", Value: 1},
					})
				}
				return bson.Marshal(bson.D{{Key: "ok", Value: 1}})
			case int64:
				for _, kv := range cmd {
					if kv.Key == "slowms" {
						if ms, ok := kv.Value.(int64); ok {
							lastRestoredSlowMS = ms
						}
					}
					if kv.Key == "sampleRate" {
						if sr, ok := kv.Value.(float64); ok {
							lastRestoredSampleRate = sr
						}
					}
				}
				return bson.Marshal(bson.D{{Key: "ok", Value: 1}})
			}
			return bson.Marshal(bson.D{{Key: "ok", Value: 1}})
		},
	}

	restoreList, _, err := enableSampledProfilers(context.Background(), []mongoclient.Client{fc}, []string{"node1:27017"}, []string{"analytics", "shop"}, 0.02, statePath, anonymize.New(false, ""))
	if err != nil {
		t.Fatalf("enableSampledProfilers: %v", err)
	}
	if len(restoreList) != 2 {
		t.Fatalf("restoreList len = %d, want 2", len(restoreList))
	}
	if !restoreProfilers(context.Background(), restoreList, nil, statePath) {
		t.Fatalf("expected restoreProfilers to succeed and clear sidecar")
	}
	if lastRestoredSlowMS != 100 || lastRestoredSampleRate != 1.0 {
		t.Fatalf("final restored process-wide settings = (slowms=%d, sampleRate=%.2f), want (100, 1.00)",
			lastRestoredSlowMS, lastRestoredSampleRate)
	}
}
