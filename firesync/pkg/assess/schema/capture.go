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

// Package schema defines the neutral, PII-free MongoDB workload capture JSON contract
// produced by firesync assess. No document values, query literals, or credentials are persisted.
package schema

import "time"

// CurrentSchemaVersion identifies the wire schema version written into WorkloadCapture files.
const CurrentSchemaVersion = "mongo-capture/1.0"

// WorkloadCapture is the self-contained, PII-free output file produced by firesync assess.
// It captures MongoDB cluster topology, collection/index metadata, anonymous BSON structural
// shape samples, serverStatus counter time-series, query plan statistics, and Change Stream
// mutation bursts. It records only neutral structural counts, operation counters, and execution metrics.
type WorkloadCapture struct {
	SchemaVersion          string                    `json:"schema_version"`
	ToolVersion            string                    `json:"tool_version"`
	GeneratedAt            time.Time                 `json:"generated_at"`
	Label                  string                    `json:"label"`
	WindowWeightHours      float64                   `json:"window_weight_hours,omitempty"`
	Anonymized             bool                      `json:"anonymized"`
	CompatibilityCollected bool                      `json:"compatibility_collected,omitempty"`
	Cluster                ClusterMetadata           `json:"cluster"`
	Collections            []CollectionCapture       `json:"collections"`
	Snapshots              []NodeCounterSnapshot     `json:"snapshots"`
	QueryProfile           QueryProfileCapture       `json:"query_profile"`
	ChangeStreamBursts     []ChangeStreamBurst       `json:"change_stream_bursts,omitempty"`
	ChangeStreamUsage      *ChangeStreamUsageCapture `json:"change_stream_usage,omitempty"`
	SourceScan             *SourceScanCapture        `json:"source_scan,omitempty"`
	Warnings               []string                  `json:"warnings,omitempty"`
}

// CheckpointRecord supports crash-safe, resumable append-only JSONL logging during multi-day captures.
type CheckpointRecord struct {
	RecordType  string                    `json:"record_type"` // "header", "collection", "collections", "snapshot", "changestream_burst", "changestream_usage", "query_profile", "source_scan", "warnings"
	RecordedAt  time.Time                 `json:"recorded_at"`
	Header      *WorkloadCapture          `json:"header,omitempty"`
	Collection  *CollectionCapture        `json:"collection,omitempty"`
	Collections []CollectionCapture       `json:"collections,omitempty"`
	Snapshot    *NodeCounterSnapshot      `json:"snapshot,omitempty"`
	CSBurst     *ChangeStreamBurst        `json:"change_stream_burst,omitempty"`
	CSUsage     *ChangeStreamUsageCapture `json:"change_stream_usage,omitempty"`
	QueryProf   *QueryProfileCapture      `json:"query_profile,omitempty"`
	SourceScan  *SourceScanCapture        `json:"source_scan,omitempty"`
	Warnings    []string                  `json:"warnings,omitempty"`
}

// ClusterMetadata describes source MongoDB deployment topology.
type ClusterMetadata struct {
	ClusterID                          string   `json:"cluster_id,omitempty"`
	TopologyType                       string   `json:"topology_type"` // "standalone", "replicaset", "sharded"
	MongoDBVersion                     string   `json:"mongodb_version"`
	IsAtlas                            bool     `json:"is_atlas"`
	ReplicaSetName                     string   `json:"replica_set_name,omitempty"`
	ShardCount                         int      `json:"shard_count,omitempty"`
	NodeCount                          int      `json:"node_count"`
	NodesDiscovered                    []string `json:"nodes_discovered,omitempty"`
	NodesUnreachable                   int      `json:"nodes_unreachable,omitempty"`
	DatabasesScanned                   []string `json:"databases_scanned,omitempty"`
	OplogWindowSeconds                 int64    `json:"oplog_window_seconds,omitempty"`                     // Oldest-to-newest local.oplog.rs span in seconds (minimum across reachable shards on sharded clusters; 0 if unavailable or standalone)
	PreAndPostImagesExpireAfterSeconds int64    `json:"pre_and_post_images_expire_after_seconds,omitempty"` // MongoDB 6.0+ cluster parameter changeStreamOptions.preAndPostImages.expireAfterSeconds (>0 if configured; 0 if "off", unset, or unavailable)
}

// CollectionCapture holds MongoDB-native storage stats, index definitions, activity weights,
// and anonymous BSON structural samples for a single collection.
type CollectionCapture struct {
	Database                string                          `json:"database"`
	Collection              string                          `json:"collection"`
	CollectionType          string                          `json:"collection_type,omitempty"` // "collection", "view", "timeseries"
	CollectionNameUTF8Len   int                             `json:"collection_name_utf8_len"`  // Original UTF-8 byte length preserved even when anonymized
	DocumentCount           int64                           `json:"document_count"`
	LogicalBSONBytes        int64                           `json:"logical_bson_bytes"`
	CompressedStorageBytes  int64                           `json:"compressed_storage_bytes"`
	AvgBSONBytes            float64                         `json:"avg_bson_bytes"`
	Capped                  bool                            `json:"capped,omitempty"`
	HasPreAndPostImages     bool                            `json:"has_pre_and_post_images,omitempty"` // True when collection options.changeStreamPreAndPostImages.enabled is set
	HasValidator            bool                            `json:"has_validator,omitempty"`           // Populated only when --compatibility is enabled
	HasCollation            bool                            `json:"has_collation,omitempty"`           // Populated only when --compatibility is enabled
	IsClustered             bool                            `json:"is_clustered,omitempty"`            // Populated only when --compatibility is enabled
	HasReservedName         bool                            `json:"has_reserved_name,omitempty"`       // Pre-redaction __.*__ match; populated only when --compatibility is enabled
	IsGridFS                bool                            `json:"is_gridfs,omitempty"`               // Pre-redaction *.files/*.chunks match; populated only when --compatibility is enabled
	SampledDocs             int                             `json:"sampled_docs"`
	ObservedReadOps         int64                           `json:"observed_read_ops,omitempty"`
	ObservedWriteOps        int64                           `json:"observed_write_ops,omitempty"`
	ObservedInsertOps       int64                           `json:"observed_insert_ops,omitempty"`
	ObservedUpdateOps       int64                           `json:"observed_update_ops,omitempty"`
	ObservedDeleteOps       int64                           `json:"observed_delete_ops,omitempty"`
	ShardDistribution       map[string]ShardCollectionShare `json:"shard_distribution,omitempty"`
	MaxSampledBSONBytes     int64                           `json:"max_sampled_bson_bytes"`
	MaxNestingDepth         int                             `json:"max_nesting_depth"`
	MaxFieldNameBytes       int                             `json:"max_field_name_bytes,omitempty"`
	MaxFieldPathBytes       int                             `json:"max_field_path_bytes,omitempty"`
	MaxFieldValueBytes      int64                           `json:"max_field_value_bytes,omitempty"`
	EmptyFieldNameHits      int                             `json:"empty_field_name_hits,omitempty"`
	InvalidUTF8FieldHits    int                             `json:"invalid_utf8_field_hits,omitempty"`
	DunderFieldNameHits     int                             `json:"dunder_field_name_hits,omitempty"`
	DBRefHits               int                             `json:"dbref_hits,omitempty"`                  // Populated only when --compatibility is enabled
	NestedLongFieldNameHits int                             `json:"nested_long_field_name_hits,omitempty"` // Populated only when --compatibility is enabled
	ReservedFieldNameHits   int                             `json:"reserved_field_name_hits,omitempty"`    // Populated only when --compatibility is enabled
	InvalidCompositeIDHits  int                             `json:"invalid_composite_id_hits,omitempty"`   // Populated only when --compatibility is enabled
	OutOfRangeDateHits      int                             `json:"out_of_range_date_hits,omitempty"`      // Populated only when --compatibility is enabled
	InvalidRegexOptionHits  int                             `json:"invalid_regex_option_hits,omitempty"`   // Populated only when --compatibility is enabled
	BSONTypeCounts          map[string]int                  `json:"bson_type_counts,omitempty"`
	IDTypeCounts            map[string]int                  `json:"id_type_counts,omitempty"`
	MaxIDBytes              int64                           `json:"max_id_bytes,omitempty"`
	IDInvalidUTF8Hits       int                             `json:"id_invalid_utf8_hits,omitempty"`
	IDDunderHits            int                             `json:"id_dunder_hits,omitempty"`
	Indexes                 []IndexCapture                  `json:"indexes"`
	IndexUpdateFreq         map[string]float64              `json:"index_update_frequency,omitempty"`
	DocSamples              []DocShapeSample                `json:"doc_samples,omitempty"`
}

// ShardCollectionShare records one shard's document/storage share and observed operation counts
// for a collection on a sharded MongoDB cluster.
type ShardCollectionShare struct {
	DocumentCount     int64 `json:"document_count,omitempty"`
	LogicalBSONBytes  int64 `json:"logical_bson_bytes,omitempty"`
	ObservedReadOps   int64 `json:"observed_read_ops,omitempty"`
	ObservedWriteOps  int64 `json:"observed_write_ops,omitempty"`
	ObservedInsertOps int64 `json:"observed_insert_ops,omitempty"`
	ObservedUpdateOps int64 `json:"observed_update_ops,omitempty"`
	ObservedDeleteOps int64 `json:"observed_delete_ops,omitempty"`
}

// BSONShapeMetrics records strictly numeric, value-free BSON structural measurements.
// No field names or values are stored.
type BSONShapeMetrics struct {
	FieldCount                int   `json:"field_count"`
	FieldNameUTF8Bytes        int64 `json:"field_name_utf8_bytes"`
	NullOrBoolCount           int   `json:"null_or_bool_count"`
	Int32Count                int   `json:"int32_count"`
	Int64DoubleTimeCount      int   `json:"int64_double_time_count"`
	ObjectIDCount             int   `json:"objectid_count"`
	Decimal128Count           int   `json:"decimal128_count"`
	StringCount               int   `json:"string_count"`
	StringUTF8Bytes           int64 `json:"string_utf8_bytes"`
	BinaryBytes               int64 `json:"binary_bytes"`
	BinaryNonZeroSubtypeCount int   `json:"binary_nonzero_subtype_count,omitempty"`
	RegexCount                int   `json:"regex_count,omitempty"`
	RegexUTF8Bytes            int64 `json:"regex_utf8_bytes,omitempty"`
	NestedObjectCount         int   `json:"nested_object_count"`
	EmptyObjectCount          int   `json:"empty_object_count,omitempty"`
	ArrayCount                int   `json:"array_count,omitempty"`
	EmptyArrayCount           int   `json:"empty_array_count,omitempty"`
	VectorCount               int   `json:"vector_count,omitempty"`
	VectorTotalDims           int   `json:"vector_total_dims,omitempty"`
	EmptyVectorCount          int   `json:"empty_vector_count,omitempty"`
	OtherBSONBytes            int64 `json:"other_bson_bytes,omitempty"`
}

// DocShapeSample captures the complete anonymous BSON structural shape of one sampled document
// and its corresponding per-index entry measurements.
type DocShapeSample struct {
	RawBSONBytes    int64              `json:"raw_bson_bytes"`
	MaxNestingDepth int                `json:"max_nesting_depth"`
	IDType          string             `json:"id_type"`
	IDShape         BSONShapeMetrics   `json:"id_shape"`
	BodyShape       BSONShapeMetrics   `json:"body_shape"`
	IndexSamples    []IndexEntrySample `json:"index_samples,omitempty"`
}

// IndexEntrySample captures neutral value-byte and fanout measurements for one secondary index
// on one sampled document.
type IndexEntrySample struct {
	IndexName                 string             `json:"index_name"`
	EntryCount                int                `json:"entry_count"`
	PresentFieldCount         int                `json:"present_field_count"`
	PresentFieldPathUTF8Bytes int64              `json:"present_field_path_utf8_bytes"`
	AbsentFieldCount          int                `json:"absent_field_count,omitempty"`
	EntryShapes               []BSONShapeMetrics `json:"entry_shapes,omitempty"` // Up to 32 exact entries; if EntryCount > len(EntryShapes), OverflowSumShape/OverflowEntryCount store the exact un-divided sum of overflow entries
	AvgEntryShape             *BSONShapeMetrics  `json:"avg_entry_shape,omitempty"`
	OverflowSumShape          *BSONShapeMetrics  `json:"overflow_sum_shape,omitempty"`
	OverflowEntryCount        int                `json:"overflow_entry_count,omitempty"`
	MaxSingleEntryRawBytes    int64              `json:"max_single_entry_raw_bytes,omitempty"`
	TextStringCount           int                `json:"text_string_count,omitempty"`
	TextStringUTF8Bytes       int64              `json:"text_string_utf8_bytes,omitempty"`
	GeoPointCount             int                `json:"geo_point_count,omitempty"`
	NonTextValueShape         *BSONShapeMetrics  `json:"non_text_value_shape,omitempty"`
}

// IndexCapture describes a MongoDB index definition, usage counters, and BSON storage size.
type IndexCapture struct {
	Name                        string   `json:"name"`
	KeyFields                   []string `json:"key_fields"`
	KeyFieldUTF8Lens            []int    `json:"key_field_utf8_lens,omitempty"`
	KeyTypes                    []string `json:"key_types"` // "asc", "desc", "2dsphere", "2d", "text", "hashed", "wildcard", "vector"
	Unique                      bool     `json:"unique,omitempty"`
	Sparse                      bool     `json:"sparse,omitempty"`
	Hidden                      bool     `json:"hidden,omitempty"`
	HasPartialFilter            bool     `json:"has_partial_filter,omitempty"`
	HasCaseInsensitiveCollation bool     `json:"has_case_insensitive_collation,omitempty"`
	HasCollation                bool     `json:"has_collation,omitempty"`      // Any non-simple collation; populated only when --compatibility is enabled
	HasStorageEngine            bool     `json:"has_storage_engine,omitempty"` // Populated only when --compatibility is enabled
	HasDropDups                 bool     `json:"has_drop_dups,omitempty"`      // Populated only when --compatibility is enabled
	IsAtlasSearch               bool     `json:"is_atlas_search,omitempty"`    // Atlas Search ($listSearchIndexes non-vector); populated only when --compatibility is enabled
	IsTTL                       bool     `json:"is_ttl,omitempty"`
	ExpireAfterSeconds          *int64   `json:"expire_after_seconds,omitempty"`
	AccessOps                   int64    `json:"access_ops"`
	AccessOpsKnown              *bool    `json:"access_ops_known,omitempty"`
	MongoStorageBytes           int64    `json:"mongo_storage_bytes"`
}

// NodeCounterSnapshot holds a point-in-time serverStatus reading from one MongoDB node.
type NodeCounterSnapshot struct {
	Timestamp           time.Time `json:"timestamp"`
	NodeID              string    `json:"node_id"`
	Role                string    `json:"role"` // "primary", "secondary", "shard-primary", "shard-secondary", "mongos", "standalone"
	ShardID             string    `json:"shard_id,omitempty"`
	UptimeSeconds       int64     `json:"uptime_seconds"`
	OpInsert            int64     `json:"op_insert"`
	OpQuery             int64     `json:"op_query"`
	OpUpdate            int64     `json:"op_update"`
	OpDelete            int64     `json:"op_delete"`
	OpGetMore           int64     `json:"op_getmore"`
	OpCommand           int64     `json:"op_command"`
	DocInserted         int64     `json:"doc_inserted"`
	DocUpdated          int64     `json:"doc_updated"`
	DocDeleted          int64     `json:"doc_deleted"`
	DocReturned         int64     `json:"doc_returned"`
	KeysExamined        int64     `json:"keys_examined"`
	DocsExamined        int64     `json:"docs_examined"`
	TTLDeletedDocuments int64     `json:"ttl_deleted_documents"`
	NetworkBytesOut     int64     `json:"network_bytes_out"`
}

// QueryScanSample records one anonymous profiled/logged read operation's scan metrics (zero literals).
type QueryScanSample struct {
	Namespace         string `json:"namespace,omitempty"`
	PlanType          string `json:"plan_type"` // "point_lookup", "ixscan", "collscan", "count_only", "distinct_scan", "text_search", "geo_search"
	KeysExamined      int64  `json:"keys_examined"`
	DocsExamined      int64  `json:"docs_examined"`
	DocsReturned      int64  `json:"docs_returned"`
	TextTerms         int    `json:"text_terms,omitempty"`
	TextScored        bool   `json:"text_scored,omitempty"`
	IsUnfilteredCount bool   `json:"is_unfiltered_count,omitempty"`
}

// QueryProfileCapture summarizes read and DML execution shapes gathered from
// system.profile, $currentOp, or offline MongoDB slow-query JSON logs.
type QueryProfileCapture struct {
	Source                   string                        `json:"source"` // "system.profile", "mongodb_log", "currentOp", "none"
	TotalSampledOps          int                           `json:"total_sampled_ops"`
	PointLookupCount         int                           `json:"point_lookup_count"`
	IXScanCount              int                           `json:"ixscan_count"`
	CollScanCount            int                           `json:"collscan_count"`
	CountOnlyCount           int                           `json:"count_only_count"`
	UnfilteredCountOnlyCount int                           `json:"unfiltered_count_only_count,omitempty"`
	DistinctScanCount        int                           `json:"distinct_scan_count,omitempty"`
	TextSearchCount          int                           `json:"text_search_count,omitempty"`
	GeoSearchCount           int                           `json:"geo_search_count,omitempty"`
	AvgIXScanKeysExamined    float64                       `json:"avg_ixscan_keys_examined"`
	AvgIXScanDocsExamined    float64                       `json:"avg_ixscan_docs_examined"`
	AvgCollScanDocs          float64                       `json:"avg_collscan_docs"`
	AvgCountKeysExamined     float64                       `json:"avg_count_keys_examined"`
	AvgDistinctScanKeys      float64                       `json:"avg_distinct_scan_keys,omitempty"`
	AvgTextSearchKeys        float64                       `json:"avg_text_search_keys,omitempty"`
	AvgTextSearchDocs        float64                       `json:"avg_text_search_docs,omitempty"`
	AvgTextSearchTerms       float64                       `json:"avg_text_search_terms,omitempty"`
	TextScoredFraction       float64                       `json:"text_scored_fraction,omitempty"`
	AvgGeoSearchKeys         float64                       `json:"avg_geo_search_keys,omitempty"`
	AvgGeoSearchDocs         float64                       `json:"avg_geo_search_docs,omitempty"`
	DMLTotalSampled          int                           `json:"dml_total_sampled"`
	DMLNonIDFilterCount      int                           `json:"dml_non_id_filter_count"`
	DMLIDInBulkCount         int                           `json:"dml_id_in_bulk_count,omitempty"`
	AvgDMLNonIDKeys          float64                       `json:"avg_dml_non_id_keys"`
	AvgDMLNonIDDocs          float64                       `json:"avg_dml_non_id_docs"`
	DMLUpdateSampled         int                           `json:"dml_update_sampled,omitempty"`
	DMLUpdateMatchedNoOp     int                           `json:"dml_update_matched_noop,omitempty"` // nMatched > 0 && nModified == 0
	DMLUpdateUnmatched       int                           `json:"dml_update_unmatched,omitempty"`    // nMatched == 0
	DMLUpdateUpserted        int                           `json:"dml_update_upserted,omitempty"`
	DMLUpdateShrinkOps       int                           `json:"dml_update_shrink_ops,omitempty"` // $unset / $pull / $pullAll / $pop
	DMLUpdateArrayIncr       int                           `json:"dml_update_array_incr,omitempty"`
	AvgDMLKeysInserted       float64                       `json:"avg_dml_keys_inserted,omitempty"`
	AvgDMLKeysDeleted        float64                       `json:"avg_dml_keys_deleted,omitempty"`
	DMLKeyWriteSampled       int                           `json:"dml_key_write_sampled,omitempty"`
	DMLFindAndModifyCount    int                           `json:"dml_find_and_modify_count,omitempty"`
	DMLFindAndModifyIDCount  int                           `json:"dml_find_and_modify_id_count,omitempty"`
	DMLDeleteSampled         int                           `json:"dml_delete_sampled,omitempty"`
	DMLDeleteNoOp            int                           `json:"dml_delete_noop,omitempty"` // nDeleted == 0
	SlowQueryLogOnly         bool                          `json:"slow_query_log_only,omitempty"`
	ProfileCollectionWrapped bool                          `json:"profile_collection_wrapped,omitempty"`
	QuerySamples             []QueryScanSample             `json:"query_samples,omitempty"` // Bounded per-query scan metrics (up to 2,000)
	OperatorsSeen            map[string]int                `json:"operators_seen,omitempty"`
	CommandsSeen             map[string]int                `json:"commands_seen,omitempty"`
	CommandOptionsSeen       map[string]int                `json:"command_options_seen,omitempty"` // Populated only when --compatibility is enabled
	CollScanNamespaces       []string                      `json:"collscan_namespaces,omitempty"`
	ReadOpsByColl            map[string]int                `json:"read_ops_by_coll,omitempty"`
	WriteOpsByColl           map[string]int                `json:"write_ops_by_coll,omitempty"`
	DMLByColl                map[string]CollectionDMLStats `json:"dml_by_coll,omitempty"`
}

// CollectionDMLStats records per-namespace DML execution counts observed via profiler or logs.
type CollectionDMLStats struct {
	DMLSampled       int   `json:"dml_sampled,omitempty"`
	NonIDFilterCount int   `json:"non_id_filter_count,omitempty"`
	UpdateSampled    int   `json:"update_sampled,omitempty"`
	UpdateNoOpCount  int   `json:"update_noop_count,omitempty"`
	ShrinkOps        int   `json:"shrink_ops,omitempty"`
	KeysInsertedSum  int64 `json:"keys_inserted_sum,omitempty"`
	KeysDeletedSum   int64 `json:"keys_deleted_sum,omitempty"`
}

// ChangeStreamBurst holds mutation statistics observed during a duty-cycled Change Stream watch window.
type ChangeStreamBurst struct {
	StartedAt                 time.Time      `json:"started_at"`
	DurationSeconds           float64        `json:"duration_seconds"`
	TotalEvents               int            `json:"total_events"`
	InsertEvents              int            `json:"insert_events"`
	UpdateEvents              int            `json:"update_events"`
	ReplaceEvents             int            `json:"replace_events"`
	DeleteEvents              int            `json:"delete_events"`
	AvgDiffBytes              float64        `json:"avg_diff_bytes"`
	ShrinkUpdateEvents        int            `json:"shrink_update_events,omitempty"`
	AvgRemovedFieldsPerShrink float64        `json:"avg_removed_fields_per_shrink,omitempty"`
	TransactionEvents         int            `json:"transaction_events,omitempty"`
	IndexHitsByCollIdx        map[string]int `json:"index_hits_by_coll_idx,omitempty"`
	InsertsByColl             map[string]int `json:"inserts_by_coll,omitempty"`
	UpdatesByColl             map[string]int `json:"updates_by_coll,omitempty"`
	DeletesByColl             map[string]int `json:"deletes_by_coll,omitempty"`
}

// ChangeStreamUsageCapture records anonymous, zero-PII signals of customer Change Stream
// consumption observed from open cursors ($currentOp idleCursors), system.profile, MongoDB logs,
// or collection changeStreamPreAndPostImages configuration.
type ChangeStreamUsageCapture struct {
	Detected                    bool     `json:"detected"`
	MaxConcurrentConsumers      int      `json:"max_concurrent_consumers,omitempty"`
	UsesDefaultMode             bool     `json:"uses_default_mode,omitempty"`
	UsesUpdateLookup            bool     `json:"uses_update_lookup,omitempty"`
	UsesHistoricalPrePostImages bool     `json:"uses_historical_pre_post_images,omitempty"`
	NamespacesObserved          int      `json:"namespaces_observed,omitempty"`
	DetectionSources            []string `json:"detection_sources,omitempty"`
}

// SourceScanCapture holds strictly OPTIONAL static code scan inventory of raw MongoDB
// $-operator and $$system-variable tokens (no code snippets or literal values).
type SourceScanCapture struct {
	RootDir             string              `json:"root_dir"`
	FilesScanned        int                 `json:"files_scanned"`
	LinesScanned        int                 `json:"lines_scanned"`
	OperatorsFound      map[string]int      `json:"operators_found,omitempty"`
	CommandsFound       map[string]int      `json:"commands_found,omitempty"`        // Populated only when --compatibility is enabled
	SampleLocations     map[string]string   `json:"sample_locations,omitempty"`      // operator -> relative "file:line"
	SampleLocationLists map[string][]string `json:"sample_location_lists,omitempty"` // operator/command -> up to 5 relative "file:line" locations; populated only when --compatibility is enabled
}
