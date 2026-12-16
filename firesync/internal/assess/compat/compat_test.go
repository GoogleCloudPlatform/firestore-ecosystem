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

package compat

import (
	"strings"
	"testing"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

func boolPtr(v bool) *bool { return &v }

func TestDefaultMatrix_PublicHygieneAndSupportedIDs(t *testing.T) {
	t.Parallel()

	m, err := DefaultMatrix()
	if err != nil {
		t.Fatalf("DefaultMatrix: %v", err)
	}
	if m.MongoDBAPIVersion != "8.0" {
		t.Errorf("MongoDBAPIVersion = %q, want 8.0", m.MongoDBAPIVersion)
	}
	for _, idType := range []string{"ObjectID", "String", "Int32", "Int64", "Double", "Binary", "Document", "Boolean"} {
		if !m.IsSupportedIDType(idType) {
			t.Errorf("expected _id type %q to be supported", idType)
		}
	}
	for _, unsupported := range []string{"Date", "Array", "Null", "Decimal128", "Timestamp"} {
		if m.IsSupportedIDType(unsupported) {
			t.Errorf("expected _id type %q to be unsupported", unsupported)
		}
	}

	// Ensure embedded public matrix never contains internal billing or Google-internal terminology.
	lower := strings.ToLower(string(embeddedMatrixJSON))
	for _, forbidden := range []string{"billed", "pricing", "read unit", "write unit", "delete unit", "spanner", "google3", "go/", "b/", "cl/"} {
		if strings.Contains(lower, forbidden) {
			t.Errorf("embedded compat_matrix.json contains forbidden public-boundary string %q", forbidden)
		}
	}
}

func TestEvaluatePrerequisites(t *testing.T) {
	t.Parallel()

	cap := &schema.WorkloadCapture{
		Cluster: schema.ClusterMetadata{
			TopologyType:                       "replicaset",
			MongoDBVersion:                     "7.0.14",
			ReplicaSetName:                     "rs0",
			NodeCount:                          3,
			OplogWindowSeconds:                 36 * 3600,
			PreAndPostImagesExpireAfterSeconds: 3600,
		},
		Collections: []schema.CollectionCapture{
			{Database: "app", Collection: "orders", CollectionType: "collection", HasPreAndPostImages: true},
			{Database: "app", Collection: "audit_v", CollectionType: "view"},
		},
	}

	checks := EvaluatePrerequisites(cap, PrereqOptions{FullDocumentMode: "required"})
	if len(checks) != 4 {
		t.Fatalf("len(checks) = %d, want 4", len(checks))
	}
	for _, ch := range checks {
		if ch.Status != StatusPass {
			t.Errorf("prereq %q status = %q (%s), want pass", ch.Name, ch.Status, ch.Summary)
		}
	}

	// Standalone + old MongoDB 4.0.10 + short oplog + missing pre/post-images under required mode.
	badCap := &schema.WorkloadCapture{
		Cluster: schema.ClusterMetadata{
			TopologyType:   "standalone",
			MongoDBVersion: "4.0.10",
			NodeCount:      1,
		},
		Collections: []schema.CollectionCapture{
			{Database: "app", Collection: "orders", CollectionType: "collection", HasPreAndPostImages: false},
		},
	}
	badChecks := EvaluatePrerequisites(badCap, PrereqOptions{FullDocumentMode: "required"})
	byName := make(map[string]PrerequisiteCheck)
	for _, ch := range badChecks {
		byName[ch.Name] = ch
	}
	for _, name := range []string{"source_version", "source_topology", "oplog_retention", "pre_and_post_images"} {
		if byName[name].Status != StatusFail {
			t.Errorf("badCap prereq %q = %q, want fail", name, byName[name].Status)
		}
	}

	// MongoDB 5.0 with required mode must fail (requires 6.0+).
	v5Cap := &schema.WorkloadCapture{
		Cluster: schema.ClusterMetadata{TopologyType: "replicaset", MongoDBVersion: "5.0.24", NodeCount: 3, OplogWindowSeconds: 12 * 3600},
	}
	v5Checks := EvaluatePrerequisites(v5Cap, PrereqOptions{FullDocumentMode: "required"})
	if v5Checks[0].Status != StatusFail {
		t.Errorf("MongoDB 5.0 + required mode status = %q, want fail", v5Checks[0].Status)
	}
	if v5Checks[2].Status != StatusWarn {
		t.Errorf("12h oplog window status = %q, want warn", v5Checks[2].Status)
	}
}

func TestEvaluate_ComprehensiveCompatibilityFindingsAndSuggestions(t *testing.T) {
	t.Parallel()

	cap := &schema.WorkloadCapture{
		SchemaVersion:          schema.CurrentSchemaVersion,
		CompatibilityCollected: true,
		Cluster: schema.ClusterMetadata{
			TopologyType:   "replicaset",
			MongoDBVersion: "7.0.14",
			NodeCount:      3,
		},
		Collections: []schema.CollectionCapture{
			{
				Database:                "app",
				Collection:              "orders",
				CollectionType:          "collection",
				CollectionNameUTF8Len:   6,
				DocumentCount:           100,
				SampledDocs:             10,
				Capped:                  true,
				HasValidator:            true,
				HasCollation:            true,
				IsClustered:             true,
				MaxSampledBSONBytes:     17 * 1024 * 1024,
				MaxNestingDepth:         24,
				MaxFieldNameBytes:       1600,
				NestedLongFieldNameHits: 3,
				EmptyFieldNameHits:      2,
				ReservedFieldNameHits:   1,
				DBRefHits:               4,
				InvalidCompositeIDHits:  2,
				OutOfRangeDateHits:      1,
				InvalidRegexOptionHits:  1,
				BSONTypeCounts: map[string]int{
					"JavaScript": 2,
					"String":     50,
				},
				IDTypeCounts: map[string]int{
					"ObjectID": 8,
					"Boolean":  1, // Supported!
					"Date":     1, // Unsupported!
				},
				DocSamples: []schema.DocShapeSample{
					{
						IndexSamples: []schema.IndexEntrySample{
							{IndexName: "big_idx", EntryCount: 40001, MaxSingleEntryRawBytes: 8000},
						},
					},
				},
				Indexes: []schema.IndexCapture{
					{Name: "_id_", KeyFields: []string{"_id"}, KeyTypes: []string{"asc"}},
					{Name: "geo_2d", KeyFields: []string{"loc"}, KeyTypes: []string{"2d"}},
					{Name: "wild_1", KeyFields: []string{"$**"}, KeyTypes: []string{"wildcard"}, HasPartialFilter: true, Hidden: true, HasCollation: true},
					{Name: "unused_1", KeyFields: []string{"unused"}, KeyTypes: []string{"asc"}, AccessOps: 0, AccessOpsKnown: boolPtr(true)},
				},
			},
			{
				Database:       "app",
				Collection:     "orders_view",
				CollectionType: "view",
			},
			{
				Database:       "app",
				Collection:     "uploads.files",
				CollectionType: "collection",
			},
		},
		QueryProfile: schema.QueryProfileCapture{
			Source:          "mongodb_log",
			TotalSampledOps: 5,
			OperatorsSeen: map[string]int{
				"$where":           2,
				"$meta":            1,
				"$eq":              10,
				"$setWindowFields": 1, // Supported!
			},
			CommandsSeen: map[string]int{
				"find":            4,
				"convertToCapped": 1,
				"dropIndexes":     1, // Supported!
			},
			CommandOptionsSeen: map[string]int{
				"find.collation": 2,
				"find.tailable":  1,
			},
		},
		SourceScan: &schema.SourceScanCapture{
			RootDir:      "/repo",
			FilesScanned: 3,
			OperatorsFound: map[string]int{
				"$graphLookup": 1,
			},
			CommandsFound: map[string]int{
				"GridFS": 2,
			},
			SampleLocationLists: map[string][]string{
				"$graphLookup": {"svc.js:42"},
				"GridFS":       {"upload.js:10"},
			},
		},
	}

	res, err := Evaluate(cap)
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	if res.Summary.Status != "blocked" {
		t.Errorf("Summary.Status = %q, want blocked", res.Summary.Status)
	}

	gotIDs := make(map[string]Finding)
	for _, f := range res.Findings {
		gotIDs[f.ID+":"+f.Feature] = f
	}
	for _, wantKey := range []string{
		"COLLECTION_VIEW:MongoDB View",
		"COLLECTION_CAPPED:Capped Collection",
		"COLLECTION_COLLATION:Collection Collation",
		"COLLECTION_VALIDATOR:Collection Schema Validator",
		"COLLECTION_CLUSTERED:Clustered Collection",
		"COLLECTION_GRIDFS:GridFS Bucket",
		"UNSUPPORTED_BSON_TYPE:BSON JavaScript",
		"DBREF_SUBDOCUMENT:DBRef",
		"UNSUPPORTED_ID_TYPE:_id type: Date",
		"INVALID_COMPOSITE_ID:Composite Object _id",
		"DOCUMENT_TOO_LARGE:Document Size (>16 MiB)",
		"NESTING_DEPTH_EXCEEDED:Nesting Depth (>20)",
		"FIELD_NAME_TOO_LONG:Field Name Length (>1,500 B)",
		"EMPTY_FIELD_NAME:Empty Field Name (\"\")",
		"RESERVED_FIELD_NAME:Reserved Field Name (__fs_*/__.{1,3}:*/__esc*)",
		"DATE_OUT_OF_RANGE:BSON Date Range",
		"INVALID_REGEX_OPTIONS:BSON Regex Options",
		"INDEX_ENTRIES_PER_DOC_EXCEEDED:Index Entries Per Document (>40,000)",
		"INDEX_ENTRY_TOO_LARGE:Index Entry Size (>7.5 KiB)",
		"UNSUPPORTED_INDEX_TYPE:Index type: 2d",
		"UNSUPPORTED_INDEX_TYPE:Index type: wildcard",
		"UNSUPPORTED_INDEX_PARTIAL:Partial Index (partialFilterExpression)",
		"UNSUPPORTED_INDEX_HIDDEN:Hidden Index",
		"UNSUPPORTED_INDEX_COLLATION:Index Collation",
		"UNUSED_INDEX:Unused Index (0 accesses)",
		"UNSUPPORTED_OPERATOR:$where",
		"UNSUPPORTED_OPERATOR:$graphLookup",
		"PARTIAL_OPERATOR:$meta",
		"UNSUPPORTED_COMMAND:convertToCapped",
		"UNSUPPORTED_COMMAND:GridFS",
		"UNSUPPORTED_COMMAND_OPTION:find.collation",
		"UNSUPPORTED_COMMAND_OPTION:find.tailable",
	} {
		if _, ok := gotIDs[wantKey]; !ok {
			t.Errorf("missing expected finding %q", wantKey)
		}
	}

	// Supported items must NOT be flagged.
	for _, forbiddenKey := range []string{
		"UNSUPPORTED_ID_TYPE:_id type: Boolean",
		"UNSUPPORTED_OPERATOR:$eq",
		"UNSUPPORTED_OPERATOR:$setWindowFields",
		"UNSUPPORTED_COMMAND:find",
		"UNSUPPORTED_COMMAND:dropIndexes",
	} {
		if _, exists := gotIDs[forbiddenKey]; exists {
			t.Errorf("supported feature erroneously flagged: %q", forbiddenKey)
		}
	}

	// Proposed FireSync config must recommend all 3 transform flags.
	proposedFlags := make(map[string]bool)
	for _, p := range res.ProposedConfig {
		proposedFlags[p.Flag] = p.Value
	}
	for _, wantFlag := range []string{"retryConfig.convertInvalidIds", "convertLongFieldNamesInNestedDocs", "dropEmptyFieldNames"} {
		if !proposedFlags[wantFlag] {
			t.Errorf("missing proposed FireSync config flag %q (got %+v)", wantFlag, res.ProposedConfig)
		}
	}
}

func TestEvaluate_AnonymizedFlagsAtlasSearchAndReconciledOperators(t *testing.T) {
	t.Parallel()

	cap := &schema.WorkloadCapture{
		SchemaVersion:          schema.CurrentSchemaVersion,
		Anonymized:             true,
		CompatibilityCollected: true,
		Collections: []schema.CollectionCapture{
			{
				Database:        "db_abc12",
				Collection:      "coll_001",
				CollectionType:  "collection",
				HasReservedName: true,
				IsGridFS:        true,
				Indexes: []schema.IndexCapture{
					{Name: "idx_atlas", KeyFields: []string{"field_a"}, KeyTypes: []string{"text"}, IsAtlasSearch: true},
				},
			},
		},
		QueryProfile: schema.QueryProfileCapture{
			Source:          "mongodb_log",
			TotalSampledOps: 6,
			OperatorsSeen: map[string]int{
				"$text":         2,
				"$search":       2, // paired with $text -> must NOT trigger Atlas $search blocker
				"$near":         1,
				"$geometry":     1, // paired with $near -> must NOT trigger partial warning
				"$function":     1, // unsupported JS -> BLOCKER
				"$searchMeta":   1, // unsupported Atlas -> BLOCKER
				"$unsetField":   1, // unsupported -> BLOCKER
				"$vectorSearch": 1, // partial -> WARNING
				"$$SEARCH_META": 1, // unsupported -> BLOCKER
			},
		},
	}

	res, err := Evaluate(cap)
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	got := make(map[string]Finding)
	for _, f := range res.Findings {
		got[f.ID+":"+f.Feature] = f
	}
	for _, want := range []string{
		"COLLECTION_NAME_RESERVED:Reserved Collection Name",
		"COLLECTION_GRIDFS:GridFS Bucket",
		"UNSUPPORTED_INDEX_TYPE:Index type: atlas_search",
		"UNSUPPORTED_OPERATOR:$function",
		"UNSUPPORTED_OPERATOR:$searchMeta",
		"UNSUPPORTED_OPERATOR:$unsetField",
		"UNSUPPORTED_OPERATOR:$$SEARCH_META",
		"PARTIAL_OPERATOR:$vectorSearch",
	} {
		if _, ok := got[want]; !ok {
			t.Errorf("missing expected finding %q (all=%+v)", want, res.Findings)
		}
	}
	for _, unexpected := range []string{
		"UNSUPPORTED_OPERATOR:$search",
		"PARTIAL_OPERATOR:$geometry",
	} {
		if _, exists := got[unexpected]; exists {
			t.Errorf("false positive finding emitted: %q", unexpected)
		}
	}
}

func TestEvaluate_VectorIndexExemptFromSingleEntryByteLimit(t *testing.T) {
	t.Parallel()

	cap := &schema.WorkloadCapture{
		SchemaVersion:          schema.CurrentSchemaVersion,
		CompatibilityCollected: true,
		Collections: []schema.CollectionCapture{
			{
				Database:       "app",
				Collection:     "embeddings",
				CollectionType: "collection",
				Indexes: []schema.IndexCapture{
					{Name: "_id_", KeyFields: []string{"_id"}, KeyTypes: []string{"asc"}},
					{Name: "vec_idx", KeyFields: []string{"embedding"}, KeyTypes: []string{"vector"}},
				},
				DocSamples: []schema.DocShapeSample{
					{
						IndexSamples: []schema.IndexEntrySample{
							{
								IndexName:              "vec_idx",
								EntryCount:             1,
								MaxSingleEntryRawBytes: 21504, // 1,536-dim embedding vector (> 7.5 KiB B-tree limit)
								EntryShapes: []schema.BSONShapeMetrics{
									{VectorCount: 1, VectorTotalDims: 1536},
								},
							},
						},
					},
				},
			},
			{
				Database:       "app",
				Collection:     "articles",
				CollectionType: "collection",
				Indexes: []schema.IndexCapture{
					{Name: "_id_", KeyFields: []string{"_id"}, KeyTypes: []string{"asc"}},
					{Name: "body_1", KeyFields: []string{"body"}, KeyTypes: []string{"asc"}},
				},
				DocSamples: []schema.DocShapeSample{
					{
						IndexSamples: []schema.IndexEntrySample{
							{
								IndexName:              "body_1",
								EntryCount:             1,
								MaxSingleEntryRawBytes: 8000, // Regular B-tree entry > 7.5 KiB must still block
							},
						},
					},
				},
			},
		},
	}

	res, err := Evaluate(cap)
	if err != nil {
		t.Fatalf("Evaluate: %v", err)
	}
	var sawVectorWarning, sawVectorEntryBlocker, sawBTreeEntryBlocker bool
	for _, f := range res.Findings {
		if f.ID == "PARTIAL_INDEX_TYPE" && f.Location == "app.embeddings (vec_idx)" {
			sawVectorWarning = true
		}
		if f.ID == "INDEX_ENTRY_TOO_LARGE" && strings.HasPrefix(f.Location, "app.embeddings") {
			sawVectorEntryBlocker = true
		}
		if f.ID == "INDEX_ENTRY_TOO_LARGE" && f.Location == "app.articles" {
			sawBTreeEntryBlocker = true
		}
	}
	if !sawVectorWarning {
		t.Errorf("expected PARTIAL_INDEX_TYPE warning for vector index on app.embeddings, got %+v", res.Findings)
	}
	if sawVectorEntryBlocker {
		t.Errorf("vector index should be exempt from 7.5 KiB B-tree INDEX_ENTRY_TOO_LARGE blocker")
	}
	if !sawBTreeEntryBlocker {
		t.Errorf("expected INDEX_ENTRY_TOO_LARGE blocker for oversized B-tree index on app.articles")
	}
}

func TestEvaluateWithMatrix_CustomNilAndAtlasSearchIsolation(t *testing.T) {
	t.Parallel()

	// Custom Matrix struct without DefaultMatrix initialization must still classify SupportedIDTypes.
	custom := &Matrix{
		MatrixVersion:    "test",
		SupportedIDTypes: []string{"ObjectID", "String"},
		Limits: MatrixLimits{
			MaxIndexesPerDatabase: 1,
			MaxFieldsPerIndex:     10,
		},
	}
	cap := &schema.WorkloadCapture{
		SchemaVersion:          schema.CurrentSchemaVersion,
		CompatibilityCollected: true,
		Collections: []schema.CollectionCapture{
			{
				Database:       "app",
				Collection:     "items",
				CollectionType: "collection",
				IDTypeCounts:   map[string]int{"ObjectID": 5, "String": 3, "Date": 1},
				Indexes: []schema.IndexCapture{
					{Name: "_id_", KeyFields: []string{"_id"}, KeyTypes: []string{"asc"}},
					{Name: "status_1", KeyFields: []string{"status"}, KeyTypes: []string{"asc"}, AccessOps: 10, AccessOpsKnown: boolPtr(true)},
					// Atlas Search index must emit UNSUPPORTED_INDEX_TYPE only — NOT UNUSED_INDEX or DB_INDEX_QUOTA_EXCEEDED.
					{Name: "atlas_default", KeyFields: []string{"body"}, KeyTypes: []string{"text"}, IsAtlasSearch: true, AccessOps: 0, AccessOpsKnown: boolPtr(true)},
				},
			},
		},
	}
	res := EvaluateWithMatrix(cap, custom)
	got := make(map[string]bool)
	for _, f := range res.Findings {
		got[f.ID+":"+f.Feature] = true
	}
	if !got["UNSUPPORTED_ID_TYPE:_id type: Date"] {
		t.Errorf("expected Date _id blocker with custom Matrix, got %+v", res.Findings)
	}
	if got["UNSUPPORTED_ID_TYPE:_id type: ObjectID"] || got["UNSUPPORTED_ID_TYPE:_id type: String"] {
		t.Errorf("custom Matrix erroneously rejected supported _id types: %+v", res.Findings)
	}
	if !got["UNSUPPORTED_INDEX_TYPE:Index type: atlas_search"] {
		t.Errorf("expected atlas_search blocker, got %+v", res.Findings)
	}
	for _, f := range res.Findings {
		if f.ID == "UNUSED_INDEX" || f.ID == "DB_INDEX_QUOTA_EXCEEDED" {
			t.Errorf("Atlas Search index leaked into %s finding: %+v", f.ID, f)
		}
	}

	// Nil matrix must fall back safely without panicking.
	nilRes := EvaluateWithMatrix(cap, nil)
	if nilRes == nil || nilRes.MatrixVersion == "" {
		t.Errorf("EvaluateWithMatrix(cap, nil) = %+v, want fallback default matrix result", nilRes)
	}
}

func TestMatrix_IsSupportedIndex(t *testing.T) {
	t.Parallel()

	m, err := DefaultMatrix()
	if err != nil {
		t.Fatalf("DefaultMatrix: %v", err)
	}

	tooManyFields := make([]string, 101)
	for i := range tooManyFields {
		tooManyFields[i] = "f"
	}

	cases := []struct {
		name    string
		matrix  *Matrix
		idx     schema.IndexCapture
		wantOK  bool
		wantSub string
	}{
		{
			name:   "supported compound asc/desc",
			matrix: m,
			idx:    schema.IndexCapture{Name: "a_1_b_-1", KeyFields: []string{"a", "b"}, KeyTypes: []string{"asc", "desc"}},
			wantOK: true,
		},
		{
			name:   "supported text and 2dsphere",
			matrix: m,
			idx:    schema.IndexCapture{Name: "geo_txt", KeyFields: []string{"loc"}, KeyTypes: []string{"2dsphere"}},
			wantOK: true,
		},
		{
			name:    "atlas search flag",
			matrix:  m,
			idx:     schema.IndexCapture{Name: "search_1", IsAtlasSearch: true, KeyFields: []string{"body"}, KeyTypes: []string{"text"}},
			wantOK:  false,
			wantSub: "Atlas Search",
		},
		{
			name:    "exceeds MaxFieldsPerIndex",
			matrix:  m,
			idx:     schema.IndexCapture{Name: "wide", KeyFields: tooManyFields, KeyTypes: []string{"asc"}},
			wantOK:  false,
			wantSub: "101 fields",
		},
		{
			name:    "wildcard key type",
			matrix:  m,
			idx:     schema.IndexCapture{Name: "wild", KeyFields: []string{"$**"}, KeyTypes: []string{"wildcard"}},
			wantOK:  false,
			wantSub: "wildcard",
		},
		{
			name:    "hashed key type",
			matrix:  m,
			idx:     schema.IndexCapture{Name: "h", KeyFields: []string{"a"}, KeyTypes: []string{"hashed"}},
			wantOK:  false,
			wantSub: "hashed",
		},
		{
			name:    "2d key type",
			matrix:  m,
			idx:     schema.IndexCapture{Name: "g", KeyFields: []string{"loc"}, KeyTypes: []string{"2d"}},
			wantOK:  false,
			wantSub: "2d",
		},
		{
			name:    "partial filter expression",
			matrix:  m,
			idx:     schema.IndexCapture{Name: "p", KeyFields: []string{"a"}, KeyTypes: []string{"asc"}, HasPartialFilter: true},
			wantOK:  false,
			wantSub: "partialFilterExpression",
		},
		{
			name:    "hidden option",
			matrix:  m,
			idx:     schema.IndexCapture{Name: "hid", KeyFields: []string{"a"}, KeyTypes: []string{"asc"}, Hidden: true},
			wantOK:  false,
			wantSub: "hidden",
		},
		{
			name:    "case-insensitive collation checked independently",
			matrix:  &Matrix{IndexProperties: map[string]FeatureSpec{"collation": {Status: "supported"}, "collation_case_insensitive": {Status: "unsupported"}}},
			idx:     schema.IndexCapture{Name: "ci", KeyFields: []string{"a"}, KeyTypes: []string{"asc"}, HasCaseInsensitiveCollation: true},
			wantOK:  false,
			wantSub: "case-insensitive",
		},
		{
			name:   "plain collation allowed when only case-insensitive unsupported",
			matrix: &Matrix{IndexProperties: map[string]FeatureSpec{"collation": {Status: "supported"}, "collation_case_insensitive": {Status: "unsupported"}}},
			idx:    schema.IndexCapture{Name: "col", KeyFields: []string{"a"}, KeyTypes: []string{"asc"}, HasCollation: true},
			wantOK: true,
		},
		{
			name:    "storageEngine option",
			matrix:  m,
			idx:     schema.IndexCapture{Name: "se", KeyFields: []string{"a"}, KeyTypes: []string{"asc"}, HasStorageEngine: true},
			wantOK:  false,
			wantSub: "storageEngine",
		},
		{
			name:    "dropDups option",
			matrix:  m,
			idx:     schema.IndexCapture{Name: "dd", KeyFields: []string{"a"}, KeyTypes: []string{"asc"}, HasDropDups: true},
			wantOK:  false,
			wantSub: "dropDups",
		},
		{
			name:    "nil matrix fallback rejects atlas_search",
			matrix:  nil,
			idx:     schema.IndexCapture{Name: "as", KeyFields: []string{"a"}, KeyTypes: []string{"atlas_search"}},
			wantOK:  false,
			wantSub: "atlas_search",
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ok, reason := tc.matrix.IsSupportedIndex(tc.idx)
			if ok != tc.wantOK {
				t.Fatalf("IsSupportedIndex() = (%v, %q), want ok=%v", ok, reason, tc.wantOK)
			}
			if tc.wantSub != "" && !strings.Contains(reason, tc.wantSub) {
				t.Errorf("reason = %q, want substring %q", reason, tc.wantSub)
			}
		})
	}
}
