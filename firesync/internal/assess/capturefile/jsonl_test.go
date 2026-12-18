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
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

func TestLoad_JSONAndMalformedJSONL(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()

	// Standard JSON file round-trip.
	jsonPath := filepath.Join(dir, "capture.json")
	orig := schema.WorkloadCapture{
		SchemaVersion: schema.CurrentSchemaVersion,
		Label:         "offpeak",
		Cluster:       schema.ClusterMetadata{TopologyType: "standalone", MongoDBVersion: "8.0.0"},
	}
	encoded, err := json.Marshal(orig)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	if err := os.WriteFile(jsonPath, encoded, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	got, err := Load(jsonPath, nil)
	if err != nil {
		t.Fatalf("Load(json): %v", err)
	}
	if got.Label != "offpeak" || got.Cluster.MongoDBVersion != "8.0.0" {
		t.Fatalf("Load(json) = %+v, want offpeak / 8.0.0", got)
	}

	// All-malformed JSONL must return an error.
	badPath := filepath.Join(dir, "corrupt.jsonl")
	if err := os.WriteFile(badPath, []byte("{not-json\n{\"foo\":\"bar\"}\n"), 0o600); err != nil {
		t.Fatalf("WriteFile(corrupt): %v", err)
	}
	var stderr bytes.Buffer
	if _, err := Load(badPath, &stderr); err == nil || !strings.Contains(err.Error(), "0 valid records") {
		t.Fatalf("Load(corrupt) err = %v, want 0 valid records error", err)
	}
}

func TestLoadJSONL_MultiSessionQueryProfileAndVerbShardPreservation(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	cpPath := filepath.Join(dir, "multi.checkpoint.jsonl")

	records := []schema.CheckpointRecord{
		// Session 1
		{RecordType: "header", Header: &schema.WorkloadCapture{SchemaVersion: schema.CurrentSchemaVersion, CompatibilityCollected: true}},
		{RecordType: "collection", Collection: &schema.CollectionCapture{
			Database: "shop", Collection: "orders",
			ObservedReadOps: 100, ObservedWriteOps: 50,
			ObservedInsertOps: 30, ObservedUpdateOps: 15, ObservedDeleteOps: 5,
			SampledDocs: 10, MaxSampledBSONBytes: 4096, DBRefHits: 3,
			DocSamples: []schema.DocShapeSample{{RawBSONBytes: 512}},
			ShardDistribution: map[string]schema.ShardCollectionShare{
				"shard0": {DocumentCount: 500, ObservedReadOps: 100, ObservedWriteOps: 50, ObservedInsertOps: 30},
			},
		}},
		{RecordType: "query_profile", QueryProf: &schema.QueryProfileCapture{Source: "system.profile", TotalSampledOps: 20, IXScanCount: 20}},
		// Intra-session replacement (cumulative within session 1 = 40, not 20+40)
		{RecordType: "query_profile", QueryProf: &schema.QueryProfileCapture{Source: "system.profile", TotalSampledOps: 40, IXScanCount: 40}},
		// Session 2 resumes without --compatibility, emits initial collection metadata with 0 ops/samples and new profile ops
		{RecordType: "header", Header: &schema.WorkloadCapture{SchemaVersion: schema.CurrentSchemaVersion, CompatibilityCollected: false}},
		{RecordType: "collection", Collection: &schema.CollectionCapture{
			Database: "shop", Collection: "orders",
			ShardDistribution: map[string]schema.ShardCollectionShare{
				"shard0": {DocumentCount: 510},
			},
		}},
		{RecordType: "query_profile", QueryProf: &schema.QueryProfileCapture{Source: "system.profile", TotalSampledOps: 15, PointLookupCount: 15}},
	}

	var buf bytes.Buffer
	for _, r := range records {
		b, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		buf.Write(b)
		buf.WriteByte('\n')
	}
	if err := os.WriteFile(cpPath, buf.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}

	got, err := Load(cpPath, nil)
	if err != nil {
		t.Fatalf("Load(multi): %v", err)
	}
	if got.QueryProfile.TotalSampledOps != 55 || got.QueryProfile.IXScanCount != 40 || got.QueryProfile.PointLookupCount != 15 {
		t.Fatalf("multi-session QueryProfile = %+v, want total=55 ix=40 point=15", got.QueryProfile)
	}
	if len(got.Collections) != 1 {
		t.Fatalf("collections = %d, want 1", len(got.Collections))
	}
	c := got.Collections[0]
	if c.ObservedInsertOps != 30 || c.ObservedUpdateOps != 15 || c.ObservedDeleteOps != 5 {
		t.Errorf("verb ops lost on session-2 initial collection: %+v", c)
	}
	if c.MaxSampledBSONBytes != 4096 || c.DBRefHits != 3 || c.SampledDocs != 10 {
		t.Errorf("doc/compat metrics lost on session-2 empty DocSamples: %+v", c)
	}
	sh0 := c.ShardDistribution["shard0"]
	if sh0.DocumentCount != 510 || sh0.ObservedReadOps != 100 || sh0.ObservedInsertOps != 30 {
		t.Errorf("shard0 ops lost on session-2 initial collection: %+v", sh0)
	}
}
