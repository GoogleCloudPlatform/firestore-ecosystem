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

package partition_test

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/bsonutil"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/mongotest"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/tools/sync/partition"
	"github.com/google/go-cmp/cmp"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/event"
)

var updateGolden = flag.Bool("update-golden", false, "regenerate golden files under testdata/partition_golden")

type partitionGoldenSnapshot struct {
	Scenario               string                `json:"scenario"`
	Collection             string                `json:"collection"`
	SeedSummary            goldenSeedSummary     `json:"seedSummary"`
	PartitionerConfig      goldenPartitionConfig `json:"partitionerConfig"`
	Stage1SizingQueries    []json.RawMessage     `json:"stage1SizingQueries"`
	Stage2TypeBoundQueries []json.RawMessage     `json:"stage2TypeBoundQueries"`
	Stage3SampleQueries    []json.RawMessage     `json:"stage3SampleQueries"`
	Stage4GapProbeQueries  []json.RawMessage     `json:"stage4GapProbeQueries"`
	Stage5SplitFilters     []json.RawMessage     `json:"stage5SplitFilters"`
}

type goldenSeedSummary struct {
	TotalDocs   int             `json:"totalDocs"`
	TypeCounts  map[string]int  `json:"typeCounts"`
	GlobalMinID json.RawMessage `json:"globalMinId,omitempty"`
	GlobalMaxID json.RawMessage `json:"globalMaxId,omitempty"`
}

type goldenPartitionConfig struct {
	MaxPartitions       int `json:"maxPartitions"`
	MinDocsPerPartition int `json:"minDocsPerPartition"`
	SampleSize          int `json:"sampleSize"`
}

type goldenScenario struct {
	name                string
	collection          string
	maxPartitions       int
	minDocsPerPartition int
	sampleSize          int
	failSample          bool
	failMidpointProbes  bool
	seedIDs             func() []any
}

func TestPartitionQueriesGolden(t *testing.T) {
	scenarios := []goldenScenario{
		{
			name:                "all_objectids_skewed_burst",
			collection:          "events",
			maxPartitions:       6,
			minDocsPerPartition: 1000,
			sampleSize:          64,
			seedIDs: func() []any {
				// 20,000 ObjectIds across 3 bursts separated by 2 wide empty historical gaps:
				// 1,000 in burst 1, 1,000 in burst 2, and 18,000 in recent burst 3.
				procs := []string{"1111111111", "2222222222", "3333333333", "4444444444", "5555555555"}
				ids := make([]any, 0, 20000)
				for i := 0; i < 1000; i++ {
					ids = append(ids, mongotest.MustMakeOID(t, uint32(1700000000+i), procs[i%len(procs)], uint32(i+1)))
				}
				for i := 0; i < 1000; i++ {
					ids = append(ids, mongotest.MustMakeOID(t, uint32(1705000000+i), procs[i%len(procs)], uint32(2000+i)))
				}
				for i := 0; i < 18000; i++ {
					ids = append(ids, mongotest.MustMakeOID(t, uint32(1710000000+i/50), procs[i%len(procs)], uint32(10000+i)))
				}
				return ids
			},
		},
		{
			name:                "all_objectids_uniform",
			collection:          "audit_logs",
			maxPartitions:       4,
			minDocsPerPartition: 1000,
			sampleSize:          64,
			seedIDs: func() []any {
				// 20,000 evenly spaced ObjectIds with no wide gaps (Stage 4 skips unnecessary midpoint seeks).
				procs := []string{"1111111111", "2222222222", "3333333333", "4444444444"}
				ids := make([]any, 20000)
				for i := 0; i < 20000; i++ {
					ids[i] = mongotest.MustMakeOID(t, uint32(1700000000+i*10), procs[i%len(procs)], uint32(i+1))
				}
				return ids
			},
		},
		{
			name:                "all_objectids_unsampled_interpolation",
			collection:          "burst_logs",
			maxPartitions:       4,
			minDocsPerPartition: 1000,
			sampleSize:          64,
			failSample:          true,
			failMidpointProbes:  true,
			seedIDs: func() []any {
				// 20,000 same-second, same-process ObjectIds spanning a 24-bit counter burst.
				ids := make([]any, 20000)
				for i := 0; i < 20000; i++ {
					ids[i] = mongotest.MustMakeOID(t, 1715000000, "9988776655", uint32(1000+i))
				}
				return ids
			},
		},
		{
			name:                "all_strings",
			collection:          "tenants",
			maxPartitions:       4,
			minDocsPerPartition: 1000,
			sampleSize:          64,
			seedIDs: func() []any {
				// 20,000 string _ids: 5,000 in cold tenant_a and 15,000 in hot tenant_b.
				ids := make([]any, 0, 20000)
				for i := 0; i < 5000; i++ {
					ids = append(ids, fmt.Sprintf("tenant_a_%05d", i))
				}
				for i := 0; i < 15000; i++ {
					ids = append(ids, fmt.Sprintf("tenant_b_%05d", i))
				}
				return ids
			},
		},
		{
			name:                "all_numbers",
			collection:          "ledger_entries",
			maxPartitions:       4,
			minDocsPerPartition: 1000,
			sampleSize:          64,
			seedIDs: func() []any {
				// 20,000 numeric _ids mixing int32, float64, and >2^53 int64 values.
				const above2Pow53 = int64(1)<<53 + 100
				ids := make([]any, 0, 20000)
				for i := 0; i < 5000; i++ {
					ids = append(ids, int32(i+1))
				}
				for i := 0; i < 5000; i++ {
					ids = append(ids, float64(100000+i)+0.5)
				}
				for i := 0; i < 10000; i++ {
					ids = append(ids, above2Pow53+int64(i*10))
				}
				return ids
			},
		},
		{
			name:                "all_numbers_unsampled_interpolation",
			collection:          "sequences",
			maxPartitions:       4,
			minDocsPerPartition: 1000,
			sampleSize:          64,
			failSample:          true,
			seedIDs: func() []any {
				// 20,000 >2^53 int64 _ids when $sample is unavailable (exercises contiguous int64 interpolation).
				const startID = int64(1)<<53 + 1000
				ids := make([]any, 20000)
				for i := 0; i < 20000; i++ {
					ids[i] = startID + int64(i)
				}
				return ids
			},
		},
		{
			name:                "mixed_bson_types",
			collection:          "legacy_entities",
			maxPartitions:       8,
			minDocsPerPartition: 1000,
			sampleSize:          64,
			seedIDs: func() []any {
				// 25,000 heterogeneous _ids: 6,000 int64, 5,000 string, 13,998 ObjectId (with gap + burst), and 2 bool.
				ids := make([]any, 0, 25000)
				for i := 0; i < 6000; i++ {
					ids = append(ids, int64(10000+i))
				}
				for i := 0; i < 5000; i++ {
					ids = append(ids, fmt.Sprintf("item_%05d", i))
				}
				for i := 0; i < 1000; i++ {
					ids = append(ids, mongotest.MustMakeOID(t, uint32(1700000000+i), "abcdef0123", uint32(i+1)))
				}
				for i := 0; i < 12998; i++ {
					ids = append(ids, mongotest.MustMakeOID(t, uint32(1720000000+i/40), "abcdef0123", uint32(5000+i)))
				}
				ids = append(ids, false, true)
				return ids
			},
		},
		{
			name:                "subthreshold_single_scan",
			collection:          "small_config",
			maxPartitions:       8,
			minDocsPerPartition: 5000,
			sampleSize:          64,
			seedIDs: func() []any {
				// 500 documents (< minDocsPerPartition=5000): exits at Stage 1 with a single unpartitioned scan.
				ids := make([]any, 500)
				for i := 0; i < 500; i++ {
					ids[i] = mongotest.MustMakeOID(t, uint32(1710000000+i), "1234567890", uint32(i+1))
				}
				return ids
			},
		},
		{
			name:                "nan_endpoint_fallback",
			collection:          "sensor_metrics",
			maxPartitions:       4,
			minDocsPerPartition: 1000,
			sampleSize:          64,
			seedIDs: func() []any {
				// 15,000 numeric _ids including NaN (sorts first in MongoDB's number bucket, triggering Stage 2 safety fallback).
				ids := make([]any, 0, 15000)
				ids = append(ids, math.NaN())
				for i := 1; i < 15000; i++ {
					ids = append(ids, float64(i))
				}
				return ids
			},
		},
	}

	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			store := mongotest.NewBTreeCollection(sc.seedIDs(), sc.failSample, sc.failMidpointProbes)
			var recordedCmds []bson.D
			client := mongotest.NewBTreeClient(t, store, func(cse *event.CommandStartedEvent) {
				recordedCmds = append(recordedCmds, mongotest.SanitizeStartedCommand(cse.Command))
			})

			coll := client.Database("firesync_golden").Collection(sc.collection)
			partitioner := partition.NewCollectionPartitioner(coll, nil, sc.maxPartitions, sc.minDocsPerPartition, sc.sampleSize, "auto")

			splits, err := partitioner.Partition(t.Context())
			if err != nil {
				t.Fatalf("Partition() unexpected error: %v", err)
			}

			// Verify the generated Stage 5 split filters partition all seeded documents with 0 drops and 0 overlaps.
			store.AssertExactPartitionCoverage(t, splits)

			snapshot := buildGoldenSnapshot(t, sc, store, recordedCmds, splits)
			encoded, err := marshalGoldenSnapshot(snapshot)
			if err != nil {
				t.Fatalf("marshalGoldenSnapshot() failed: %v", err)
			}

			goldenPath := filepath.Join("testdata", "partition_golden", sc.name+".golden.json")
			if *updateGolden {
				if mkErr := os.MkdirAll(filepath.Dir(goldenPath), 0755); mkErr != nil {
					t.Fatalf("MkdirAll failed: %v", mkErr)
				}
				if wrErr := os.WriteFile(goldenPath, encoded, 0644); wrErr != nil {
					t.Fatalf("WriteFile(%s) failed: %v", goldenPath, wrErr)
				}
			}

			wantBytes, err := os.ReadFile(goldenPath)
			if err != nil {
				t.Fatalf("ReadFile(%s) failed (run with -update-golden to generate): %v", goldenPath, err)
			}
			if diff := cmp.Diff(string(wantBytes), string(encoded)); diff != "" {
				t.Errorf("golden mismatch for %s (-want +got):\n%s", goldenPath, diff)
			}
		})
	}
}

func TestPartition_SampleCapBelowFivePercentAndNoServerSort(t *testing.T) {
	ids := make([]any, 10_000)
	for i := range ids {
		ids[i] = int64(i + 1)
	}

	store := mongotest.NewBTreeCollection(ids, false, false)
	var recordedCmds []bson.D
	client := mongotest.NewBTreeClient(t, store, func(cse *event.CommandStartedEvent) {
		recordedCmds = append(recordedCmds, mongotest.SanitizeStartedCommand(cse.Command))
	})

	coll := client.Database("firesync_test").Collection("cap_check")
	// 16 splits * 64 samplesPerSplit = 1024 (> 5% of 10k); must cap at 4% (400) and omit $sort.
	p := partition.NewCollectionPartitioner(coll, nil, 16, 100, 1000, "auto")
	splits, err := p.Partition(t.Context())
	if err != nil {
		t.Fatalf("Partition() unexpected error: %v", err)
	}
	if len(splits) != 16 {
		t.Fatalf("Partition() len = %d, want 16", len(splits))
	}
	store.AssertExactPartitionCoverage(t, splits)

	var foundSample bool
	for _, cmd := range recordedCmds {
		if len(cmd) == 0 || cmd[0].Key != "aggregate" {
			continue
		}
		foundSample = true
		var hasCollation bool
		var sampleSize int64
		for _, elem := range cmd {
			switch elem.Key {
			case "collation":
				if cDoc, ok := elem.Value.(bson.D); ok {
					for _, ce := range cDoc {
						if ce.Key == "locale" && ce.Value == "simple" {
							hasCollation = true
						}
					}
				}
			case "pipeline":
				stages, _ := elem.Value.(bson.A)
				for _, rawStage := range stages {
					stage, _ := rawStage.(bson.D)
					for _, se := range stage {
						if se.Key == "$sort" {
							t.Errorf("Stage 3 $sample pipeline unexpectedly contains redundant $sort: %v", cmd)
						}
						if se.Key == "$sample" {
							if sDoc, ok := se.Value.(bson.D); ok {
								for _, sse := range sDoc {
									if sse.Key == "size" {
										sampleSize, _ = bsonutil.ToInt64(sse.Value)
									}
								}
							}
						}
					}
				}
			}
		}
		if !hasCollation {
			t.Errorf("Stage 3 aggregate missing simple collation: %v", cmd)
		}
		if sampleSize != 400 {
			t.Errorf("Stage 3 $sample size = %d, want 400 (4%% cap below MongoDB's 5%% random-cursor threshold)", sampleSize)
		}
	}
	if !foundSample {
		t.Fatalf("no Stage 3 aggregate command recorded")
	}
}

func TestCollectionPartitioner_FallbackForRegexAndMaxKey(t *testing.T) {
	oid1 := mongotest.MustMakeOID(t, 0x60a00000, "0000000000", 1)
	oid2 := mongotest.MustMakeOID(t, 0x60a00000, "0000000000", 0x99)

	tests := []struct {
		name      string
		minID     any
		maxID     any
		sampleIDs []any
	}{
		{
			name:  "homogeneous_regex_endpoints",
			minID: primitive.Regex{Pattern: "^a", Options: ""},
			maxID: primitive.Regex{Pattern: "^z", Options: ""},
		},
		{
			name:  "mixed_objectId_and_maxKey_endpoints",
			minID: oid1,
			maxID: primitive.MaxKey{},
		},
		{
			name:      "stage3_sample_discovers_regex",
			minID:     oid1,
			maxID:     oid2,
			sampleIDs: []any{oid1, primitive.Regex{Pattern: "^mid", Options: "i"}, oid2},
		},
		{
			name:      "stage3_sample_discovers_maxKey",
			minID:     oid1,
			maxID:     oid2,
			sampleIDs: []any{oid1, primitive.MaxKey{}},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			coll := mongotest.NewCollection(t, "src", "items", func(_ context.Context, cmdName string, cmd bson.Raw, _ int) bson.D {
				switch cmdName {
				case "count":
					return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int64(200)}}
				case "find":
					sortDir := 1
					if sVal, err := cmd.LookupErr("sort", "_id"); err == nil {
						if d, ok := sVal.AsInt64OK(); ok && d < 0 {
							sortDir = -1
						}
					}
					id := tc.minID
					if sortDir < 0 {
						id = tc.maxID
					}
					return mongotest.FirstBatchCursor("src.items", []bson.D{{{Key: "_id", Value: id}}})
				case "aggregate":
					batch := make([]bson.D, len(tc.sampleIDs))
					for i, id := range tc.sampleIDs {
						batch[i] = bson.D{{Key: "_id", Value: id}}
					}
					return mongotest.FirstBatchCursor("src.items", batch)
				default:
					return bson.D{{Key: "ok", Value: 1}}
				}
			})

			p := partition.NewCollectionPartitioner(coll, nil, 4, 10, 64, "auto")
			got, err := p.Partition(t.Context())
			if err != nil {
				t.Fatalf("Partition() error = %v", err)
			}
			want := []bson.D{{}}
			if diff := cmp.Diff(want, got); diff != "" {
				t.Errorf("Partition() fallback mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestDiscoverPresentBSONTypes_IncludesRegexAndMaxKey(t *testing.T) {
	oid := mongotest.MustMakeOID(t, 0x60a00000, "0000000000", 1)
	source := mongotest.NewCollection(t, "src", "items", func(_ context.Context, cmdName string, cmd bson.Raw, _ int) bson.D {
		switch cmdName {
		case "find":
			if sVal, err := cmd.LookupErr("sort", "_id"); err == nil {
				if d, ok := sVal.AsInt64OK(); ok && d < 0 {
					return mongotest.FirstBatchCursor("src.items", []bson.D{{{Key: "_id", Value: primitive.MaxKey{}}}})
				}
			}
			return mongotest.FirstBatchCursor("src.items", []bson.D{{{Key: "_id", Value: oid}}})
		case "aggregate":
			pipeline := mongotest.ParsePipeline(cmd)
			var probedType string
			if len(pipeline) > 0 {
				if typeVal, err := mongotest.GetBSONValue(pipeline[0], "$match", "_id"); err == nil {
					if typeDoc, ok := typeVal.(bson.D); ok {
						for _, elem := range typeDoc {
							if elem.Key == "$type" {
								probedType, _ = elem.Value.(string)
							}
						}
					}
				}
			}
			batch := []bson.D{}
			if probedType == string(bsonutil.TypeRegex) {
				batch = append(batch, bson.D{{Key: "_id", Value: int32(1)}, {Key: "n", Value: int64(1)}})
			}
			return mongotest.FirstBatchCursor("src.items", batch)
		default:
			return bson.D{{Key: "ok", Value: 1}}
		}
	})

	types, err := partition.DiscoverPresentBSONTypes(t.Context(), source)
	if err != nil {
		t.Fatalf("DiscoverPresentBSONTypes() error = %v", err)
	}
	want := []bsonutil.Type{bsonutil.TypeObjectID, bsonutil.TypeRegex, bsonutil.TypeMaxKey}
	if diff := cmp.Diff(want, types); diff != "" {
		t.Fatalf("DiscoverPresentBSONTypes() mismatch (-want +got):\n%s", diff)
	}
}

func buildGoldenSnapshot(t *testing.T, sc goldenScenario, store *mongotest.BTreeCollection, cmds []bson.D, splits []bson.D) partitionGoldenSnapshot {
	t.Helper()
	typeCounts := make(map[string]int)
	for _, id := range store.IDs {
		bType := string(bsonutil.TypeOf(id))
		if bType == "" {
			bType = "unlisted"
		}
		typeCounts[bType]++
	}

	summary := goldenSeedSummary{
		TotalDocs:  len(store.IDs),
		TypeCounts: typeCounts,
	}
	if len(store.IDs) > 0 {
		summary.GlobalMinID = mustExtJSONValue(t, store.IDs[0])
		summary.GlobalMaxID = mustExtJSONValue(t, store.IDs[len(store.IDs)-1])
	}

	stage1Cmds := []json.RawMessage{}
	stage2Cmds := []json.RawMessage{}
	stage3Cmds := []json.RawMessage{}
	stage4Cmds := []json.RawMessage{}
	for _, c := range cmds {
		encoded := mustExtJSONDoc(t, c)
		switch classifyStageForCommand(c) {
		case 1:
			stage1Cmds = append(stage1Cmds, encoded)
		case 2:
			stage2Cmds = append(stage2Cmds, encoded)
		case 3:
			stage3Cmds = append(stage3Cmds, encoded)
		case 4:
			stage4Cmds = append(stage4Cmds, encoded)
		default:
			t.Fatalf("unclassified command in golden test: %v", c)
		}
	}

	splitJSON := make([]json.RawMessage, len(splits))
	for i, s := range splits {
		splitJSON[i] = mustExtJSONDoc(t, s)
	}

	return partitionGoldenSnapshot{
		Scenario:    sc.name,
		Collection:  sc.collection,
		SeedSummary: summary,
		PartitionerConfig: goldenPartitionConfig{
			MaxPartitions:       sc.maxPartitions,
			MinDocsPerPartition: sc.minDocsPerPartition,
			SampleSize:          sc.sampleSize,
		},
		Stage1SizingQueries:    stage1Cmds,
		Stage2TypeBoundQueries: stage2Cmds,
		Stage3SampleQueries:    stage3Cmds,
		Stage4GapProbeQueries:  stage4Cmds,
		Stage5SplitFilters:     splitJSON,
	}
}

func classifyStageForCommand(cmd bson.D) int {
	if len(cmd) == 0 {
		return 0
	}
	switch cmd[0].Key {
	case "count":
		return 1
	case "aggregate":
		return 3
	case "find":
		for _, elem := range cmd {
			if elem.Key == "filter" {
				if filterDoc, ok := elem.Value.(bson.D); ok && mongotest.IsMidpointProbeFilter(filterDoc) {
					return 4
				}
			}
		}
		return 2
	default:
		return 0
	}
}

func mustExtJSONDoc(t *testing.T, doc bson.D) json.RawMessage {
	t.Helper()
	b, err := bson.MarshalExtJSON(doc, false, false)
	if err != nil {
		t.Fatalf("MarshalExtJSON(%v) failed: %v", doc, err)
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, b); err != nil {
		t.Fatalf("json.Compact failed: %v", err)
	}
	return json.RawMessage(buf.Bytes())
}

func mustExtJSONValue(t *testing.T, val any) json.RawMessage {
	t.Helper()
	wrapped, err := bson.MarshalExtJSON(bson.D{{Key: "v", Value: val}}, false, false)
	if err != nil {
		t.Fatalf("MarshalExtJSON(val=%v) failed: %v", val, err)
	}
	dec := json.NewDecoder(bytes.NewReader(wrapped))
	dec.UseNumber()
	var m map[string]json.RawMessage
	if err := dec.Decode(&m); err != nil {
		t.Fatalf("Decode wrapped extJSON failed: %v", err)
	}
	return m["v"]
}

func marshalGoldenSnapshot(snap partitionGoldenSnapshot) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(snap); err != nil {
		return nil, err
	}
	return []byte(strings.TrimRight(buf.String(), "\n") + "\n"), nil
}
