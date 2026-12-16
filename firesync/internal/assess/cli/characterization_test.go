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
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

// TestCharacterization_JSONLCheckpointMerge locks the exact JSONL checkpoint loading and
// multi-session merge behavior in internal/assess/capturefile.
func TestCharacterization_JSONLCheckpointMerge(t *testing.T) {
	t.Parallel()

	t1 := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 6, 1, 10, 5, 0, 0, time.UTC)

	records := []schema.CheckpointRecord{
		{
			RecordType: "header",
			Header: &schema.WorkloadCapture{
				SchemaVersion:     schema.CurrentSchemaVersion,
				ToolVersion:       "1.0.0",
				GeneratedAt:       t1,
				Label:             "peak",
				WindowWeightHours: 4,
				Cluster: schema.ClusterMetadata{
					TopologyType:     "replicaset",
					MongoDBVersion:   "7.0.14",
					ReplicaSetName:   "rs0",
					NodeCount:        3,
					NodesDiscovered:  []string{"n1:27017"},
					DatabasesScanned: []string{"app"},
				},
				Warnings: []string{"w1"},
			},
		},
		{
			RecordType: "collection",
			Collection: &schema.CollectionCapture{
				Database:            "app",
				Collection:          "orders",
				DocumentCount:       100,
				ObservedReadOps:     50,
				ObservedWriteOps:    20,
				IndexUpdateFreq:     map[string]float64{"status_1": 0.4},
				HasPreAndPostImages: true,
			},
		},
		{
			RecordType: "snapshot",
			Snapshot:   &schema.NodeCounterSnapshot{Timestamp: t1, NodeID: "n1:27017", OpQuery: 100},
		},
		{
			RecordType: "changestream_usage",
			CSUsage: &schema.ChangeStreamUsageCapture{
				Detected:               true,
				MaxConcurrentConsumers: 2,
				UsesUpdateLookup:       true,
				NamespacesObserved:     1,
				DetectionSources:       []string{"currentOp"},
			},
		},
		{
			RecordType: "header",
			Header: &schema.WorkloadCapture{
				Anonymized: true,
				Cluster: schema.ClusterMetadata{
					NodesDiscovered:    []string{"n2:27017"},
					DatabasesScanned:   []string{"billing"},
					OplogWindowSeconds: 7200,
				},
				Warnings: []string{"w1", "w2"},
			},
		},
		{
			RecordType: "collection",
			Collection: &schema.CollectionCapture{
				Database:      "app",
				Collection:    "orders",
				DocumentCount: 120,
			},
		},
		{
			RecordType: "snapshot",
			Snapshot:   &schema.NodeCounterSnapshot{Timestamp: t2, NodeID: "n1:27017", OpQuery: 250},
		},
		{
			RecordType: "changestream_usage",
			CSUsage: &schema.ChangeStreamUsageCapture{
				Detected:                    true,
				MaxConcurrentConsumers:      5,
				UsesHistoricalPrePostImages: true,
				NamespacesObserved:          3,
				DetectionSources:            []string{"log_file"},
			},
		},
		{
			RecordType: "query_profile",
			QueryProf: &schema.QueryProfileCapture{
				Source:           "system.profile",
				DMLTotalSampled:  12,
				DMLUpdateSampled: 12,
			},
		},
		{
			RecordType: "query_profile",
			QueryProf:  &schema.QueryProfileCapture{Source: "system.profile"},
		},
		{
			RecordType: "warnings",
			Warnings:   []string{"w2", "w3"},
		},
	}

	var buf strings.Builder
	for _, rec := range records {
		b, err := json.Marshal(rec)
		if err != nil {
			t.Fatalf("json.Marshal: %v", err)
		}
		buf.Write(b)
		buf.WriteByte('\n')
	}
	buf.WriteString(`{"record_type":"snapshot","snapshot":`)

	path := filepath.Join(t.TempDir(), "capture.jsonl")
	if err := os.WriteFile(path, []byte(buf.String()), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	var stderr bytes.Buffer
	got, err := loadCapture(path, &stderr)
	if err != nil {
		t.Fatalf("loadCapture: %v", err)
	}
	if !strings.Contains(stderr.String(), "skipped 1 malformed/truncated line(s)") {
		t.Errorf("expected truncated line notice on stderr, got %q", stderr.String())
	}

	want := &schema.WorkloadCapture{
		SchemaVersion:     schema.CurrentSchemaVersion,
		ToolVersion:       "1.0.0",
		GeneratedAt:       t1,
		Label:             "peak",
		WindowWeightHours: 4,
		Anonymized:        true,
		Cluster: schema.ClusterMetadata{
			TopologyType:       "replicaset",
			MongoDBVersion:     "7.0.14",
			ReplicaSetName:     "rs0",
			NodeCount:          3,
			NodesDiscovered:    []string{"n1:27017", "n2:27017"},
			DatabasesScanned:   []string{"app", "billing"},
			OplogWindowSeconds: 7200,
		},
		Collections: []schema.CollectionCapture{
			{
				Database:            "app",
				Collection:          "orders",
				DocumentCount:       120,
				ObservedReadOps:     50,
				ObservedWriteOps:    20,
				IndexUpdateFreq:     map[string]float64{"status_1": 0.4},
				HasPreAndPostImages: true,
			},
		},
		Snapshots: []schema.NodeCounterSnapshot{
			{Timestamp: t1, NodeID: "n1:27017", OpQuery: 100},
			{Timestamp: t2, NodeID: "n1:27017", OpQuery: 250},
		},
		ChangeStreamUsage: &schema.ChangeStreamUsageCapture{
			Detected:                    true,
			MaxConcurrentConsumers:      5,
			UsesUpdateLookup:            true,
			UsesHistoricalPrePostImages: true,
			NamespacesObserved:          3,
			DetectionSources:            []string{"currentOp", "log_file"},
		},
		QueryProfile: schema.QueryProfileCapture{
			Source:           "system.profile",
			DMLTotalSampled:  12,
			DMLUpdateSampled: 12,
		},
		Warnings: []string{"w1", "w2", "w3"},
	}

	if !reflect.DeepEqual(got, want) {
		gotJSON, _ := json.MarshalIndent(got, "", "  ")
		wantJSON, _ := json.MarshalIndent(want, "", "  ")
		t.Fatalf("merged checkpoint mismatch:\ngot:\n%s\nwant:\n%s", gotJSON, wantJSON)
	}
}

func TestValidateStartOptions_GuardsNaNInfAndBounds(t *testing.T) {
	t.Parallel()

	base := StartOptions{
		Duration:           time.Minute,
		PollInterval:       30 * time.Second,
		SampleDocsPerColl:  200,
		ProfilerSampleRate: 0.02,
	}
	if err := validateStartOptions(base, RuntimeOptions{}); err != nil {
		t.Fatalf("validateStartOptions(valid) unexpected error: %v", err)
	}

	cases := []struct {
		name    string
		mutate  func(*StartOptions)
		wantSub string
	}{
		{"profiler_and_log", func(o *StartOptions) { o.EnableProfiler = true; o.MongoLogFilePath = "a.log" }, "cannot be used together"},
		{"neg_duration", func(o *StartOptions) { o.Duration = -time.Second }, "--duration must be >= 0"},
		{"zero_poll", func(o *StartOptions) { o.PollInterval = 0 }, "--poll-interval must be > 0"},
		{"nan_weight", func(o *StartOptions) { o.WindowWeightHours = math.NaN() }, "--window-weight-hours"},
		{"inf_weight", func(o *StartOptions) { o.WindowWeightHours = math.Inf(1) }, "--window-weight-hours"},
		{"neg_weight", func(o *StartOptions) { o.WindowWeightHours = -1 }, "--window-weight-hours"},
		{"neg_samples", func(o *StartOptions) { o.SampleDocsPerColl = -1 }, "--sample-docs must be >= 0"},
		{"nan_rate", func(o *StartOptions) { o.ProfilerSampleRate = math.NaN() }, "--profiler-sample-rate"},
		{"inf_rate", func(o *StartOptions) { o.ProfilerSampleRate = math.Inf(-1) }, "--profiler-sample-rate"},
		{"zero_rate", func(o *StartOptions) { o.ProfilerSampleRate = 0 }, "--profiler-sample-rate"},
		{"gt1_rate", func(o *StartOptions) { o.ProfilerSampleRate = 1.5 }, "--profiler-sample-rate"},
		{"probe_writes_no_config", func(o *StartOptions) { o.ProbeWrites = true }, "--probe-writes requires --config"},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			opts := base
			tc.mutate(&opts)
			err := validateStartOptions(opts, RuntimeOptions{})
			if err == nil {
				t.Fatalf("validateStartOptions(%s) = nil, want error containing %q", tc.name, tc.wantSub)
			}
			if ExitCode(err) != ExitCodeUsage {
				t.Errorf("ExitCode = %d, want %d", ExitCode(err), ExitCodeUsage)
			}
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Errorf("err = %q, want substring %q", err.Error(), tc.wantSub)
			}
		})
	}
}
