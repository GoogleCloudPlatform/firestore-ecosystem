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

package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/collector"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/reportstore"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

func TestAssessStatus_LiveRunningProgressAndStats(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	stateDir := filepath.Join(dir, ".firesync")
	capPath := filepath.Join(dir, "capture.json")

	baseTime := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)
	winStart := baseTime.Add(5 * time.Second)
	estEnd := winStart.Add(1 * time.Hour)

	progressReady := make(chan struct{})
	releaseRun := make(chan struct{})
	runDone := make(chan error, 1)

	go func() {
		var startOut, startErr bytes.Buffer
		runDone <- RunWithOptions(context.Background(), []string{
			"start",
			"--uri", "mongodb://src.example.com:27017/?tls=true",
			"--duration", "1h",
			"--out", capPath,
			"--state-dir", stateDir,
		}, RuntimeOptions{
			Stdout:  &startOut,
			Stderr:  &startErr,
			Getenv:  func(string) string { return "" },
			NowFunc: func() time.Time { return winStart.Add(15 * time.Minute) },
			CollectorFunc: func(_ context.Context, opts collector.Options) (*schema.WorkloadCapture, error) {
				if opts.OnProgress != nil {
					opts.OnProgress(collector.ProgressSnapshot{
						Phase:                     "polling",
						WindowStartedAt:           winStart,
						EstimatedEndAt:            estEnd,
						Duration:                  opts.Duration,
						DatabasesScanned:          2,
						CollectionsCount:          6,
						TotalIndexes:              18,
						SampledDocuments:          1200,
						SnapshotsCount:            30,
						QueryOpsSampled:           640,
						ChangeStreamBursts:        2,
						ChangeStreamEvents:        350,
						ChangeStreamInsertEvents:  150,
						ChangeStreamUpdateEvents:  140,
						ChangeStreamReplaceEvents: 10,
						ChangeStreamDeleteEvents:  50,
						ObservedReadOps:           8500,
						ObservedWriteOps:          2400,
						ObservedQueryOps:          7000,
						ObservedGetMoreOps:        1500,
						ObservedInsertOps:         1000,
						ObservedUpdateOps:         1100,
						ObservedDeleteOps:         300,
						ObservedDocsReturned:      25000,
						ObservedDocsInserted:      1000,
						ObservedDocsUpdated:       1050,
						ObservedDocsDeleted:       290,
						WarningsCount:             1,
					})
				}
				close(progressReady)
				<-releaseRun
				cap := &schema.WorkloadCapture{
					SchemaVersion: schema.CurrentSchemaVersion,
					ToolVersion:   "test",
					GeneratedAt:   estEnd,
					Cluster:       schema.ClusterMetadata{TopologyType: "replicaset", MongoDBVersion: "7.0.14", NodeCount: 3, DatabasesScanned: []string{"shop", "billing"}},
					Collections:   []schema.CollectionCapture{{Database: "shop", Collection: "orders", SampledDocs: 1200}},
					Snapshots: []schema.NodeCounterSnapshot{
						{Timestamp: winStart, NodeID: "n1", UptimeSeconds: 100, OpQuery: 100, OpInsert: 10},
						{Timestamp: estEnd, NodeID: "n1", UptimeSeconds: 3700, OpQuery: 9100, OpInsert: 3010},
					},
					ChangeStreamBursts: []schema.ChangeStreamBurst{
						{TotalEvents: 500, InsertEvents: 200, UpdateEvents: 250, DeleteEvents: 50},
					},
				}
				if err := collector.WriteCaptureJSON(opts.OutputPath, cap); err != nil {
					return nil, err
				}
				return cap, nil
			},
		})
	}()

	<-progressReady

	// 1. Human-readable `firesync assess status` at 30m into a 60m run -> 50.0%, 30m0s left + all collected stats.
	var humanOut, humanErr bytes.Buffer
	if err := RunWithOptions(context.Background(), []string{
		"status",
		"--state-dir", stateDir,
	}, RuntimeOptions{
		Stdout:  &humanOut,
		Stderr:  &humanErr,
		Getenv:  func(string) string { return "" },
		NowFunc: func() time.Time { return winStart.Add(30 * time.Minute) },
	}); err != nil {
		t.Fatalf("assess status (live human): %v", err)
	}
	outText := humanOut.String()
	for _, want := range []string{
		"RUNNING (phase=polling",
		"50.0%",
		"30m0s / 1h0m0s",
		"Time Left      : 30m0s",
		"1200 sampled document(s)",
		"30 serverStatus snapshot(s)",
		"640 query op(s) sampled",
		"2 burst(s), 350 event(s) (inserts=150, updates=140, replaces=10, deletes=50)",
		"Observed Reads : 8500 op(s) (query=7000, getmore=1500) | 25000 doc(s) returned",
		"Observed Writes: 2400 op(s) (insert=1000, update=1100, delete=300)",
	} {
		if !strings.Contains(outText, want) {
			t.Errorf("live human status missing %q:\n%s", want, outText)
		}
	}

	// 2. Machine-readable `--json assess status` at 45m into a 60m run -> 75.0%, 900s left.
	var jsonOut, jsonErr bytes.Buffer
	if err := RunWithOptions(context.Background(), []string{
		"status",
		"--state-dir", stateDir,
	}, RuntimeOptions{
		Stdout:     &jsonOut,
		Stderr:     &jsonErr,
		JSONOutput: true,
		Getenv:     func(string) string { return "" },
		NowFunc:    func() time.Time { return winStart.Add(45 * time.Minute) },
	}); err != nil {
		t.Fatalf("assess status (live json): %v", err)
	}
	var env struct {
		Status string                    `json:"status"`
		Data   reportstore.LiveRunStatus `json:"data"`
	}
	if err := json.Unmarshal(jsonOut.Bytes(), &env); err != nil {
		t.Fatalf("unmarshal live json envelope: %v\n%s", err, jsonOut.String())
	}
	if env.Status != "ok" || env.Data.State != reportstore.LiveStateRunning {
		t.Fatalf("unexpected live json envelope: %+v", env)
	}
	if env.Data.ProgressPercent != 75.0 || env.Data.RemainingSeconds != 900.0 || env.Data.DurationSeconds != 3600.0 {
		t.Errorf("json progress = (%.1f%%, rem=%.1fs, dur=%.1fs), want (75.0%%, 900.0s, 3600.0s)",
			env.Data.ProgressPercent, env.Data.RemainingSeconds, env.Data.DurationSeconds)
	}
	if env.Data.Stats.SampledDocuments != 1200 || env.Data.Stats.ChangeStreamEvents != 350 ||
		env.Data.Stats.ObservedReadOps != 8500 || env.Data.Stats.ObservedWriteOps != 2400 {
		t.Errorf("unexpected json live stats: %+v", env.Data.Stats)
	}

	// 3. Passing --compatibility while run is active returns actionable in-progress error.
	var compatOut, compatErr bytes.Buffer
	cerr := RunWithOptions(context.Background(), []string{
		"status",
		"--compatibility",
		"--state-dir", stateDir,
	}, RuntimeOptions{
		Stdout:  &compatOut,
		Stderr:  &compatErr,
		Getenv:  func(string) string { return "" },
		NowFunc: func() time.Time { return winStart.Add(30 * time.Minute) },
	})
	if cerr == nil || !strings.Contains(cerr.Error(), "currently in progress") || !strings.Contains(cerr.Error(), "50.0%") {
		t.Errorf("expected in-progress error for --compatibility while running, got: %v", cerr)
	}

	// 4. Finish the run and verify `firesync assess status` switches cleanly to the completed report
	//    including Change Stream event count and observed read/write ops.
	close(releaseRun)
	if err := <-runDone; err != nil {
		t.Fatalf("assess start completion failed: %v", err)
	}
	var doneOut, doneErr bytes.Buffer
	if err := RunWithOptions(context.Background(), []string{
		"status",
		"--state-dir", stateDir,
	}, RuntimeOptions{
		Stdout: &doneOut,
		Stderr: &doneErr,
		Getenv: func(string) string { return "" },
	}); err != nil {
		t.Fatalf("assess status (completed): %v", err)
	}
	doneText := doneOut.String()
	for _, want := range []string{
		"FireSync Assessment Report",
		"CS Bursts: 1 (500 events)",
		"Observed Ops   : reads=9000 | writes=3000",
	} {
		if !strings.Contains(doneText, want) {
			t.Errorf("completed report status missing %q:\n%s", want, doneText)
		}
	}
}

func TestAssessStatus_ShowsFailedRunWhenNoReportExists(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	stateDir := filepath.Join(dir, ".firesync")

	var startOut, startErr bytes.Buffer
	err := RunWithOptions(context.Background(), []string{
		"start",
		"--uri", "mongodb://src.example.com:27017/?tls=true",
		"--duration", "1h",
		"--state-dir", stateDir,
	}, RuntimeOptions{
		Stdout: &startOut,
		Stderr: &startErr,
		Getenv: func(string) string { return "" },
		CollectorFunc: func(_ context.Context, _ collector.Options) (*schema.WorkloadCapture, error) {
			return nil, errors.New("connection refused")
		},
	})
	if err == nil {
		t.Fatal("expected start error on collector failure")
	}

	var statusOut, statusErr bytes.Buffer
	if err := RunWithOptions(context.Background(), []string{
		"status",
		"--state-dir", stateDir,
	}, RuntimeOptions{
		Stdout: &statusOut,
		Stderr: &statusErr,
		Getenv: func(string) string { return "" },
	}); err != nil {
		t.Fatalf("assess status after failed first run returned error: %v", err)
	}
	if !strings.Contains(statusOut.String(), "State          : FAILED") || !strings.Contains(statusOut.String(), "connection refused") {
		t.Errorf("expected failed run status output, got:\n%s", statusOut.String())
	}
}
