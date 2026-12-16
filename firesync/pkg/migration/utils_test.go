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
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
)

// TestExtractEventTime validates the extraction of standard event timestamps from different potential change event fields (clusterTime and wallTime) with various data typings.
func TestExtractEventTime(t *testing.T) {
	// Arrange: initialize current second boundaries
	nowSec := time.Now().Unix()
	expectedTime := time.Unix(nowSec, 0)

	// Table-driven mock events: contains standard valid and invalid types/formats
	tests := []struct {
		name     string
		event    bson.M
		wantZero bool
	}{
		{
			name: "primitive.Timestamp clusterTime",
			event: bson.M{
				"clusterTime": primitive.Timestamp{T: uint32(nowSec), I: 1},
			},
			wantZero: false,
		},
		{
			name: "primitive.DateTime wallTime",
			event: bson.M{
				"wallTime": primitive.NewDateTimeFromTime(expectedTime),
			},
			wantZero: false,
		},
		{
			name: "nested/interface primitive.Timestamp clusterTime",
			event: bson.M{
				"clusterTime": interface{}(primitive.Timestamp{T: uint32(nowSec), I: 1}),
			},
			wantZero: false,
		},
		{
			name:     "empty event",
			event:    bson.M{},
			wantZero: true,
		},
		{
			name: "invalid types",
			event: bson.M{
				"clusterTime": "not-a-timestamp",
				"wallTime":    12345,
			},
			wantZero: true,
		},
	}

	// Act & Assert loops: run table tests
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := ExtractEventTime(tt.event)
			if tt.wantZero {
				if !got.IsZero() {
					t.Errorf("ExtractEventTime() = %v, want zero time", got)
				}
			} else {
				if got.IsZero() {
					t.Fatalf("ExtractEventTime() returned zero time, want %v", expectedTime)
				}
				if got.Unix() != nowSec {
					t.Errorf("ExtractEventTime() = %v, want %v", got, expectedTime)
				}
			}
		})
	}
}

// TestBuildPartitionPipelineRedundantStreamsCount verifies that when totalStreams <= 1 and no filters are set, an empty pipeline is safely returned.
func TestBuildPartitionPipelineRedundantStreamsCount(t *testing.T) {
	// Act: build pipeline for single-stream partition index 0 of 1 total stream
	p1 := BuildPartitionPipeline(0, 1, "", nil)
	// Assert: pipeline must be completely empty
	if len(p1) != 0 {
		t.Errorf("BuildPartitionPipeline(0, 1) returned len %d, want empty", len(p1))
	}
	// Act 2: build pipeline for boundary stream count 0
	p0 := BuildPartitionPipeline(0, 0, "", nil)
	// Assert: pipeline must be completely empty
	if len(p0) != 0 {
		t.Errorf("BuildPartitionPipeline(0, 0) returned len %d, want empty", len(p0))
	}
}

// TestBuildPartitionPipelineValidStructure verifies the exact BSON stage operators structure for valid partitions.
func TestBuildPartitionPipelineValidStructure(t *testing.T) {
	// Arrange: set up target partition index (2) and total partition streams (4)
	streamIndex := 2
	totalStreams := 4
	// Act: build the partition aggregation query match stage
	pipeline := BuildPartitionPipeline(streamIndex, totalStreams, "", nil)

	// Assert 1: Must contain exactly one match stage
	if len(pipeline) != 1 {
		t.Fatalf("BuildPartitionPipeline returned len %d, want 1 stage", len(pipeline))
	}

	// Marshal and unmarshal to generic BSON map to easily traverse the BSON tree paths
	var doc bson.M
	bytes, err := bson.Marshal(pipeline[0])
	if err != nil {
		t.Fatalf("Failed to marshal BSON pipeline stage: %v", err)
	}
	if err := bson.Unmarshal(bytes, &doc); err != nil {
		t.Fatalf("Failed to unmarshal BSON pipeline stage: %v", err)
	}

	// Assert 2: Verify root stage is a '$match' operator
	matchVal, exists := doc["$match"]
	if !exists {
		t.Fatalf("Pipeline stage does not contain '$match' operator: %v", doc)
	}

	matchDoc, ok := matchVal.(bson.M)
	if !ok {
		t.Fatalf("'$match' value is not a BSON document: %T", matchVal)
	}

	// Assert 3: Verify match contains '$or' combining collection drop passthrough and '$expr' hash filter
	orVal, exists := matchDoc["$or"]
	if !exists {
		t.Fatalf("'$match' doc does not contain '$or' condition: %v", matchDoc)
	}

	orArray, ok := orVal.(primitive.A)
	if !ok || len(orArray) != 2 {
		t.Fatalf("'$or' value is not a 2-element BSON array: %T (%v)", orVal, orVal)
	}

	dropDoc, ok := orArray[0].(bson.M)
	if !ok || dropDoc["operationType"] != "drop" || len(dropDoc) != 1 {
		t.Fatalf("First '$or' branch = %v, want {operationType: \"drop\"}", orArray[0])
	}

	exprBranch, ok := orArray[1].(bson.M)
	if !ok {
		t.Fatalf("Second '$or' branch is not a BSON document: %T", orArray[1])
	}

	exprVal, exists := exprBranch["$expr"]
	if !exists {
		t.Fatalf("Second '$or' branch does not contain '$expr' condition: %v", exprBranch)
	}

	exprDoc, ok := exprVal.(bson.M)
	if !ok {
		t.Fatalf("'$expr' value is not a BSON document: %T", exprVal)
	}

	// Assert 4: Verify '$expr' binds idStr via '$let' and checks equality via '$eq'
	letVal, exists := exprDoc["$let"]
	if !exists {
		t.Fatalf("'$expr' doc does not contain '$let' operator: %v", exprDoc)
	}

	letDoc, ok := letVal.(bson.M)
	if !ok {
		t.Fatalf("'$let' value is not a BSON document: %T", letVal)
	}

	inDoc, ok := letDoc["in"].(bson.M)
	if !ok {
		t.Fatalf("'$let.in' value is not a BSON document: %T", letDoc["in"])
	}

	eqVal, exists := inDoc["$eq"]
	if !exists {
		t.Fatalf("'$let.in' doc does not contain '$eq' operator: %v", inDoc)
	}

	eqArray, ok := eqVal.(primitive.A)
	if !ok {
		t.Fatalf("'$eq' value is not a BSON array: %T", eqVal)
	}

	if len(eqArray) != 2 {
		t.Fatalf("'$eq' array len is %d, want 2 operands", len(eqArray))
	}

	// Assert 5: Verify the target stream index parameter is mapped correctly as the second operand
	var indexVal int
	switch gotVal := eqArray[1].(type) {
	case int32:
		indexVal = int(gotVal)
	case int64:
		indexVal = int(gotVal)
	case int:
		indexVal = gotVal
	default:
		t.Fatalf("Second operand is not an integer: %T (%v)", eqArray[1], eqArray[1])
	}

	if indexVal != streamIndex {
		t.Errorf("Second operand value is %d, want streamIndex %d", indexVal, streamIndex)
	}
}

// TestBuildPartitionPipelineWithNamespaceAndCollections verifies that namespace filtering and ID partitioning are composed correctly.
func TestBuildPartitionPipelineWithNamespaceAndCollections(t *testing.T) {
	sourceDB := "ecommerce"
	collections := []config.CollectionConfig{
		{SourceCollection: "orders", TargetCollection: "orders"},
		{SourceCollection: "users", TargetCollection: "users"},
	}

	// Case 1: Partitioned stream (totalStreams = 4) -> 2 stages (match namespace + match partition hash)
	pipeline := BuildPartitionPipeline(1, 4, sourceDB, collections)
	if len(pipeline) != 2 {
		t.Fatalf("Expected 2 stages for partitioned stream with collections, got %d", len(pipeline))
	}

	// Check stage 0 (namespace filtering)
	var stage0 bson.M
	b0, err := bson.Marshal(pipeline[0])
	if err != nil {
		t.Fatalf("Failed to marshal stage 0: %v", err)
	}
	if err := bson.Unmarshal(b0, &stage0); err != nil {
		t.Fatalf("Failed to unmarshal stage 0: %v", err)
	}

	matchDoc0, ok := stage0["$match"].(bson.M)
	if !ok {
		t.Fatalf("Stage 0 is not a $match doc: %v", stage0)
	}
	if matchDoc0["ns.db"] != "ecommerce" {
		t.Errorf("Expected ns.db 'ecommerce', got %v", matchDoc0["ns.db"])
	}
	collDoc, ok := matchDoc0["ns.coll"].(bson.M)
	if !ok {
		t.Fatalf("Expected ns.coll to be bson.M, got %T (%v)", matchDoc0["ns.coll"], matchDoc0["ns.coll"])
	}
	inList, ok := collDoc["$in"].(primitive.A)
	if !ok {
		t.Fatalf("Expected $in to be primitive.A, got %T", collDoc["$in"])
	}
	if len(inList) != 2 || inList[0] != "orders" || inList[1] != "users" {
		t.Errorf("Unexpected $in list: %v", inList)
	}

	// Case 2: Single stream (totalStreams = 1) -> 1 stage (match namespace only, no partition hash)
	singlePipeline := BuildPartitionPipeline(0, 1, sourceDB, collections)
	if len(singlePipeline) != 1 {
		t.Fatalf("Expected 1 stage for single stream with collections, got %d", len(singlePipeline))
	}
}

// TestBuildPartitionPipelineDatabaseOnly verifies full database mode without collection restriction.
func TestBuildPartitionPipelineDatabaseOnly(t *testing.T) {
	sourceDB := "ecommerce"

	pipeline := BuildPartitionPipeline(0, 1, sourceDB, nil)
	if len(pipeline) != 1 {
		t.Fatalf("Expected 1 stage, got %d", len(pipeline))
	}

	var stage bson.M
	b, err := bson.Marshal(pipeline[0])
	if err != nil {
		t.Fatalf("Failed to marshal stage: %v", err)
	}
	if err := bson.Unmarshal(b, &stage); err != nil {
		t.Fatalf("Failed to unmarshal stage: %v", err)
	}

	matchDoc, ok := stage["$match"].(bson.M)
	if !ok {
		t.Fatalf("Stage is not a $match doc: %v", stage)
	}
	if matchDoc["ns.db"] != "ecommerce" {
		t.Errorf("Expected ns.db 'ecommerce', got %v", matchDoc["ns.db"])
	}
	if _, exists := matchDoc["ns.coll"]; exists {
		t.Errorf("Expected no ns.coll in full database mode, but got %v", matchDoc["ns.coll"])
	}
}

// buildPartitionPipelineFull represents a helper model of the full-string hashing aggregation pipeline (our baseline)
func buildPartitionPipelineFull(streamIndex, totalStreams int) mongo.Pipeline {
	if totalStreams <= 1 {
		return mongo.Pipeline{}
	}

	const asciiString = " !\"#$%&'()*+,-./0123456789:;<=>?@ABCDEFGHIJKLMNOPQRSTUVWXYZ[\\]^_`abcdefghijklmnopqrstuvwxyz{|}~"

	stringHash := bson.D{
		bson.E{Key: "$reduce", Value: bson.D{
			bson.E{Key: "input", Value: bson.D{
				bson.E{Key: "$split", Value: bson.A{
					bson.D{bson.E{Key: "$toString", Value: "$documentKey._id"}},
					"",
				}},
			}},
			bson.E{Key: "initialValue", Value: int64(2166136261)},
			bson.E{Key: "in", Value: bson.D{
				bson.E{Key: "$mod", Value: bson.A{
					bson.D{
						bson.E{Key: "$add", Value: bson.A{
							bson.D{bson.E{Key: "$multiply", Value: bson.A{int64(16777619), "$$value"}}},
							bson.D{
								bson.E{Key: "$add", Value: bson.A{
									32,
									bson.D{
										bson.E{Key: "$indexOfCP", Value: bson.A{
											asciiString,
											"$$this",
										}},
									},
								}},
							},
						}},
					},
					int64(4294967296),
				}},
			}},
		}},
	}

	return mongo.Pipeline{
		bson.D{
			bson.E{Key: "$match", Value: bson.D{
				bson.E{Key: "$expr", Value: bson.D{
					bson.E{Key: "$eq", Value: bson.A{
						bson.D{
							bson.E{Key: "$mod", Value: bson.A{
								stringHash,
								totalStreams,
							}},
						},
						streamIndex,
					}},
				}},
			}},
		},
	}
}

// BenchmarkBuildPartitionPipelineFull evaluates the client-side CPU compile performance of the full-string baseline BSON pipeline builder in Go memory.
func BenchmarkBuildPartitionPipelineFull(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = buildPartitionPipelineFull(i%4, 4)
	}
}

// BenchmarkBuildPartitionPipelineTrailing4 evaluates the Go-side CPU compile performance of the highly optimized flat loopless FNV-inspired BSON partition pipeline builder.
func BenchmarkBuildPartitionPipelineTrailing4(b *testing.B) {
	for i := 0; i < b.N; i++ {
		_ = BuildPartitionPipeline(i%4, 4, "testdb", nil)
	}
}

// TestExtractNamespaceFromRawEvent validates BSON lookup parsing, data typing constraints, and field boundary coverage for namespace paths in raw change events.
func TestExtractNamespaceFromRawEvent(t *testing.T) {
	tests := []struct {
		name     string
		event    bson.M
		expected string
	}{
		{
			name: "valid namespace",
			event: bson.M{
				"ns": bson.M{
					"db":   "testdb",
					"coll": "testcoll",
				},
			},
			expected: "testdb.testcoll",
		},
		{
			name:     "missing ns key",
			event:    bson.M{},
			expected: "",
		},
		{
			name: "non-document ns type",
			event: bson.M{
				"ns": "not-a-document",
			},
			expected: "",
		},
		{
			name: "missing db key inside ns",
			event: bson.M{
				"ns": bson.M{
					"coll": "testcoll",
				},
			},
			expected: "",
		},
		{
			name: "missing coll key inside ns",
			event: bson.M{
				"ns": bson.M{
					"db": "testdb",
				},
			},
			expected: "",
		},
		{
			name: "non-string db type inside ns",
			event: bson.M{
				"ns": bson.M{
					"db":   12345,
					"coll": "testcoll",
				},
			},
			expected: "",
		},
		{
			name: "non-string coll type inside ns",
			event: bson.M{
				"ns": bson.M{
					"db":   "testdb",
					"coll": true,
				},
			},
			expected: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rawBytes, err := bson.Marshal(tt.event)
			if err != nil {
				t.Fatalf("failed to marshal target BSON: %v", err)
			}
			rawEvent := bson.Raw(rawBytes)
			got := ExtractNamespaceFromRawEvent(rawEvent)
			if got != tt.expected {
				t.Errorf("ExtractNamespaceFromRawEvent() = %q, want %q", got, tt.expected)
			}
		})
	}
}

// TestBuildPartitionHashSafeConvertAST recursively walks the BSON AST of the partition hash
// $match stage to verify that:
//  1. Every $convert node co-locates input:"$documentKey._id", to:"string",
//     onError:{"$type":"$documentKey._id"}, and onNull:"null".
//  2. Zero bare $toString operators or unguarded $documentKey._id references exist anywhere in
//     the stage outside the guarded $convert node.
func TestBuildPartitionHashSafeConvertAST(t *testing.T) {
	cases := []struct {
		name        string
		sourceDB    string
		collections []config.CollectionConfig
		wantStages  int
		hashStage   int
	}{
		{
			name:       "database filter plus partition hash",
			sourceDB:   "srcdb",
			wantStages: 2,
			hashStage:  1,
		},
		{
			name:       "cluster-wide partition hash only",
			wantStages: 1,
			hashStage:  0,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			const totalStreams = 4
			for streamIndex := 0; streamIndex < totalStreams; streamIndex++ {
				pipeline := BuildPartitionPipeline(streamIndex, totalStreams, tc.sourceDB, tc.collections)
				if len(pipeline) != tc.wantStages {
					t.Fatalf("stream %d: got %d stages, want %d", streamIndex, len(pipeline), tc.wantStages)
				}

				stageDoc := roundTripBSONDoc(t, pipeline[tc.hashStage])
				convertCount := 0
				validatePartitionStageAST(t, "$root", stageDoc, &convertCount)
				if convertCount != 1 {
					t.Errorf("stream %d: expected exactly 1 $convert node (bound via $let), got %d", streamIndex, convertCount)
				}
			}
		})
	}
}

// TestBuildPartitionHashDropPassthroughAllPartitions verifies that collection drop events
// (operationType == "drop") pass through the partition $match stage on every partition 0..N-1.
func TestBuildPartitionHashDropPassthroughAllPartitions(t *testing.T) {
	cases := []struct {
		name         string
		totalStreams int
		sourceDB     string
		collections  []config.CollectionConfig
		hashStage    int
	}{
		{
			name:         "2 partitions cluster-wide",
			totalStreams: 2,
			hashStage:    0,
		},
		{
			name:         "4 partitions database-scoped",
			totalStreams: 4,
			sourceDB:     "srcdb",
			collections: []config.CollectionConfig{
				{SourceCollection: "orders", TargetCollection: "orders"},
			},
			hashStage: 1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for streamIndex := 0; streamIndex < tc.totalStreams; streamIndex++ {
				pipeline := BuildPartitionPipeline(streamIndex, tc.totalStreams, tc.sourceDB, tc.collections)
				if len(pipeline) <= tc.hashStage {
					t.Fatalf("stream %d: expected at least %d stages, got %d", streamIndex, tc.hashStage+1, len(pipeline))
				}

				stageDoc := roundTripBSONDoc(t, pipeline[tc.hashStage])
				matchVal, ok := lookupBSONElem(stageDoc, "$match")
				if !ok {
					t.Fatalf("stream %d: missing $match stage: %v", streamIndex, stageDoc)
				}
				matchDoc, ok := matchVal.(bson.D)
				if !ok {
					t.Fatalf("stream %d: $match is %T, want bson.D", streamIndex, matchVal)
				}
				orVal, ok := lookupBSONElem(matchDoc, "$or")
				if !ok {
					t.Fatalf("stream %d: $match missing $or for drop passthrough: %v", streamIndex, matchDoc)
				}
				orBranches, ok := orVal.(primitive.A)
				if !ok {
					t.Fatalf("stream %d: $or is %T, want primitive.A", streamIndex, orVal)
				}

				hasDropBranch := false
				hasPartitionExpr := false
				for _, branch := range orBranches {
					branchDoc, ok := branch.(bson.D)
					if !ok {
						continue
					}
					if len(branchDoc) == 1 && branchDoc[0].Key == "operationType" && branchDoc[0].Value == "drop" {
						hasDropBranch = true
					}
					if exprVal, ok := lookupBSONElem(branchDoc, "$expr"); ok {
						if exprMatchesPartition(exprVal, streamIndex, tc.totalStreams) {
							hasPartitionExpr = true
						}
					}
				}

				if !hasDropBranch {
					t.Errorf("stream %d/%d: partition $match missing {operationType: \"drop\"} passthrough branch: %v",
						streamIndex, tc.totalStreams, orBranches)
				}
				if !hasPartitionExpr {
					t.Errorf("stream %d/%d: partition $match missing $expr targeting streamIndex=%d totalStreams=%d: %v",
						streamIndex, tc.totalStreams, streamIndex, tc.totalStreams, orBranches)
				}
			}
		})
	}
}

func roundTripBSONDoc(t *testing.T, stage bson.D) bson.D {
	t.Helper()
	raw, err := bson.Marshal(stage)
	if err != nil {
		t.Fatalf("bson.Marshal failed: %v", err)
	}
	var out bson.D
	if err := bson.Unmarshal(raw, &out); err != nil {
		t.Fatalf("bson.Unmarshal failed: %v", err)
	}
	return out
}

func lookupBSONElem(doc bson.D, key string) (interface{}, bool) {
	for _, elem := range doc {
		if elem.Key == key {
			return elem.Value, true
		}
	}
	return nil, false
}

func exprMatchesPartition(exprVal interface{}, wantStreamIndex, wantTotalStreams int) bool {
	exprDoc, ok := exprVal.(bson.D)
	if !ok {
		return false
	}
	letVal, ok := lookupBSONElem(exprDoc, "$let")
	if !ok {
		return false
	}
	letDoc, ok := letVal.(bson.D)
	if !ok {
		return false
	}
	inVal, ok := lookupBSONElem(letDoc, "in")
	if !ok {
		return false
	}
	inDoc, ok := inVal.(bson.D)
	if !ok {
		return false
	}
	eqVal, ok := lookupBSONElem(inDoc, "$eq")
	if !ok {
		return false
	}
	eqArr, ok := eqVal.(primitive.A)
	if !ok || len(eqArr) != 2 {
		return false
	}
	modDoc, ok := eqArr[0].(bson.D)
	if !ok {
		return false
	}
	modVal, ok := lookupBSONElem(modDoc, "$mod")
	if !ok {
		return false
	}
	modArr, ok := modVal.(primitive.A)
	if !ok || len(modArr) != 2 {
		return false
	}
	gotTotal, ok1 := bsonIntValue(modArr[1])
	gotIndex, ok2 := bsonIntValue(eqArr[1])
	return ok1 && ok2 && gotTotal == wantTotalStreams && gotIndex == wantStreamIndex
}

func bsonIntValue(v interface{}) (int, bool) {
	switch n := v.(type) {
	case int32:
		return int(n), true
	case int64:
		return int(n), true
	case int:
		return n, true
	default:
		return 0, false
	}
}

func validatePartitionStageAST(t *testing.T, path string, node interface{}, convertCount *int) {
	t.Helper()
	switch v := node.(type) {
	case bson.D:
		for _, elem := range v {
			elemPath := path + "." + elem.Key
			if elem.Key == "$toString" || strings.Contains(elem.Key, "$documentKey") {
				t.Errorf("forbidden operator or field key %q at %s", elem.Key, elemPath)
			}
			if elem.Key == "$convert" {
				*convertCount++
				validateConvertNode(t, elemPath, elem.Value)
				continue
			}
			validatePartitionStageAST(t, elemPath, elem.Value, convertCount)
		}
	case primitive.A:
		for idx, item := range v {
			validatePartitionStageAST(t, path+"["+strconv.Itoa(idx)+"]", item, convertCount)
		}
	case string:
		if v == "$toString" || strings.Contains(v, "$documentKey") {
			t.Errorf("unguarded reference %q at %s outside $convert", v, path)
		}
	}
}

func validateConvertNode(t *testing.T, path string, val interface{}) {
	t.Helper()
	doc, ok := val.(bson.D)
	if !ok {
		t.Fatalf("%s: $convert value is %T, want bson.D", path, val)
	}

	seen := make(map[string]interface{}, len(doc))
	for _, elem := range doc {
		if elem.Key == "$toString" {
			t.Errorf("%s: $convert must not contain $toString", path)
		}
		if _, dup := seen[elem.Key]; dup {
			t.Errorf("%s: duplicate key %q in $convert", path, elem.Key)
		}
		seen[elem.Key] = elem.Value
	}

	if got := seen["input"]; got != "$documentKey._id" {
		t.Errorf("%s.input = %v, want \"$documentKey._id\"", path, got)
	}
	if got := seen["to"]; got != "string" {
		t.Errorf("%s.to = %v, want \"string\"", path, got)
	}
	if got := seen["onNull"]; got != "null" {
		t.Errorf("%s.onNull = %v, want \"null\"", path, got)
	}

	onErrorDoc, ok := seen["onError"].(bson.D)
	if !ok || len(onErrorDoc) != 1 || onErrorDoc[0].Key != "$type" || onErrorDoc[0].Value != "$documentKey._id" {
		t.Errorf("%s.onError = %v, want {\"$type\": \"$documentKey._id\"}", path, seen["onError"])
	}

	if len(seen) != 4 {
		t.Errorf("%s: unexpected keys in $convert document: %v", path, doc)
	}
}

func TestBuildPartitionPipelineWithExcludes(t *testing.T) {
	pExcl := BuildPartitionPipelineWithExcludes(0, 1, "orders", nil, []string{"tmp_exports", "audit_archive"})
	if len(pExcl) != 1 || pExcl[0][0].Key != "$match" {
		t.Fatalf("unexpected pipeline for excludes: %+v", pExcl)
	}
	matchDoc, ok := pExcl[0][0].Value.(bson.D)
	if !ok {
		t.Fatalf("$match value is %T, want bson.D", pExcl[0][0].Value)
	}
	foundNin := false
	for _, elem := range matchDoc {
		if elem.Key == "ns.coll" {
			if sub, ok := elem.Value.(bson.D); ok && len(sub) == 1 && sub[0].Key == "$nin" {
				foundNin = true
			}
		}
	}
	if !foundNin {
		t.Errorf("expected ns.coll $nin filter when collections empty and excludes provided, got: %+v", matchDoc)
	}

	// Explicit collections ($in) takes precedence over excludes.
	pInc := BuildPartitionPipelineWithExcludes(0, 1, "orders", []config.CollectionConfig{{SourceCollection: "customers", TargetCollection: "customers"}}, []string{"tmp_exports"})
	matchInc := pInc[0][0].Value.(bson.D)
	for _, elem := range matchInc {
		if elem.Key == "ns.coll" {
			sub := elem.Value.(bson.D)
			if len(sub) != 1 || sub[0].Key != "$in" {
				t.Errorf("expected $in when explicit collections set, got: %+v", sub)
			}
		}
	}
}
