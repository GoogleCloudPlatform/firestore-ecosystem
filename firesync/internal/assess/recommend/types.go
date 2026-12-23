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

// Package recommend computes workload-, source-capacity-, and VM-aware FireSync
// migration configuration recommendations from a zero-PII WorkloadCapture and
// local/overridden host resource limits.
package recommend

import (
	"fmt"
	"strings"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/hostenv"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
)

// SourceImpact controls how aggressively recommended backfill readers and change
// streams load the source MongoDB cluster.
type SourceImpact string

const (
	// SourceImpactLow prioritizes protecting production primary/shared clusters.
	SourceImpactLow SourceImpact = "low"
	// SourceImpactBalanced is the default production trade-off between speed and source safety.
	SourceImpactBalanced SourceImpact = "balanced"
	// SourceImpactHigh maximizes migration throughput for dedicated windows or multi-secondary NVMe clusters.
	SourceImpactHigh SourceImpact = "high"
)

// ParseSourceImpact validates and normalizes a --source-impact flag value.
func ParseSourceImpact(raw string) (SourceImpact, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", string(SourceImpactBalanced):
		return SourceImpactBalanced, nil
	case string(SourceImpactLow):
		return SourceImpactLow, nil
	case string(SourceImpactHigh):
		return SourceImpactHigh, nil
	default:
		return "", fmt.Errorf("invalid --source-impact %q: must be one of low, balanced, high", raw)
	}
}

// Write QPS provenance values recorded in WorkloadSummary.WriteQPSSource.
const (
	WriteQPSSourceOverride   = "user_override"
	WriteQPSSourceSnapshots  = "server_status"
	WriteQPSSourceCSBurst    = "changestream_burst"
	WriteQPSSourceUnobserved = "unobserved_default"
)

// VM fit status classifications recorded in VMSizingAdvice.FitStatus.
const (
	VMFitRecommended = "recommended"
	VMFitSufficient  = "sufficient"
	VMFitUndersized  = "undersized"
	VMFitUnknown     = "unknown"
)

// Placeholder URIs and secret file paths that strictly satisfy FireSync's TLS 1.2+
// config validation while never containing real credentials.
const (
	PlaceholderTargetURI      = "mongodb://<FIRESTORE_USER>:<FIRESTORE_PASSWORD>@<FIRESTORE_HOST>:443/?loadBalanced=true&tls=true&authMechanism=SCRAM-SHA-256&retryWrites=false"
	PlaceholderTargetDatabase = "<TARGET_FIRESTORE_DATABASE_ID>"
	PlaceholderSourceURI      = "mongodb://<SOURCE_USER>:<SOURCE_PASSWORD>@<SOURCE_HOST>:27017/?tls=true"
	PlaceholderSourceSRVURI   = "mongodb+srv://<SOURCE_USER>:<SOURCE_PASSWORD>@<SOURCE_HOST>/?readPreference=secondary"
	PlaceholderSourceDatabase = "<SOURCE_DATABASE>"
)

// SourceClusterCapacity holds aggregate, zero-PII hardware and connection capacity signals
// collected from reachable source MongoDB nodes when --recommend-config is enabled.
// It is kept in memory and persisted only inside AssessReport (never written into
// mongo-capture/1.0 JSON captures or JSONL checkpoints).
type SourceClusterCapacity struct {
	DataNodeCount               int     `json:"data_node_count,omitempty"`
	SecondaryCount              int     `json:"secondary_count,omitempty"`
	MinNodeCPUCores             int     `json:"min_node_cpu_cores,omitempty"`
	TotalDataNodeCPUCores       int     `json:"total_data_node_cpu_cores,omitempty"`
	MinNodeMemoryBytes          int64   `json:"min_node_memory_bytes,omitempty"`
	MinWiredTigerCacheBytes     int64   `json:"min_wiredtiger_cache_bytes,omitempty"`
	MaxWiredTigerCacheFillRatio float64 `json:"max_wiredtiger_cache_fill_ratio,omitempty"`
	MaxWiredTigerDirtyRatio     float64 `json:"max_wiredtiger_dirty_ratio,omitempty"`
	MinReadTicketsAvailable     int64   `json:"min_read_tickets_available,omitempty"`
	HasReadTicketsAvailable     bool    `json:"has_read_tickets_available,omitempty"`
	MinConnectionsAvailable     int64   `json:"min_connections_available,omitempty"`
	HasConnectionsAvailable     bool    `json:"has_connections_available,omitempty"`
	MaxConnectionsCurrent       int64   `json:"max_connections_current,omitempty"`
	HostInfoInspectedNodes      int     `json:"host_info_inspected_nodes,omitempty"`
}

// HasConnHeadroom reports whether source available connection headroom was observed (including 0).
func (s *SourceClusterCapacity) HasConnHeadroom() bool {
	return s != nil && (s.HasConnectionsAvailable || s.MinConnectionsAvailable > 0)
}

// HasReadTickets reports whether source WiredTiger read ticket headroom was observed (including 0).
func (s *SourceClusterCapacity) HasReadTickets() bool {
	return s != nil && (s.HasReadTicketsAvailable || s.MinReadTicketsAvailable > 0)
}

// Options configures Evaluate.
type Options struct {
	AssessMigrationVM      bool                   // Opt-in (--assess-migration-vm): tune config to Host instead of recommended VM to provision
	Host                   hostenv.HostProfile    // Populated only when AssessMigrationVM is true (or explicitly set in library/unit tests)
	SourceCapacity         *SourceClusterCapacity // Optional live source headroom collected in memory during assess start --recommend-config
	SourceImpact           SourceImpact
	ExpectedWriteQPS       *float64
	SourceURIHint          string // Optional source URI; credentials are ALWAYS scrubbed/replaced before output
	AllowInsecureTransport bool
	// Optional single-source-of-truth compatibility predicates injected from compat.DefaultMatrix().
	// When nil, built-in Firestore MongoDB 8.0 compatibility defaults are used.
	IndexSupportFn    func(schema.IndexCapture) (supported bool, reason string)
	IDTypeSupportedFn func(bsonType string) bool
}

// WorkloadSummary captures the distilled source database, collection, document-size,
// index, write-rate, and topology signals driving the recommended configuration.
type WorkloadSummary struct {
	DatabasesCount              int     `json:"databases_count"`
	MigratableCollections       int     `json:"migratable_collections"`
	ExcludedCollections         int     `json:"excluded_collections,omitempty"`
	RenameRequiredCollections   int     `json:"rename_required_collections,omitempty"`
	TotalDocuments              int64   `json:"total_documents"`
	TotalLogicalBSONBytes       int64   `json:"total_logical_bson_bytes"`
	MaxCollectionDocs           int64   `json:"max_collection_docs"`
	MaxCollectionBytes          int64   `json:"max_collection_bytes"`
	LargestCollectionShare      float64 `json:"largest_collection_share,omitempty"`
	WeightedAvgDocBytes         int64   `json:"weighted_avg_doc_bytes"`
	P95SampledDocBytes          int64   `json:"p95_sampled_doc_bytes,omitempty"`
	MaxDocBytes                 int64   `json:"max_doc_bytes,omitempty"`
	EffectiveDocBytes           int64   `json:"effective_doc_bytes"`
	SecondaryIndexesTotal       int     `json:"secondary_indexes_total"`
	SupportedSecondaryIndexes   int     `json:"supported_secondary_indexes"`
	UnsupportedSecondaryIndexes int     `json:"unsupported_secondary_indexes,omitempty"`
	UniqueSecondaryIndexes      int     `json:"unique_secondary_indexes,omitempty"`
	HasNonObjectIDKeys          bool    `json:"has_non_objectid_keys,omitempty"`
	HasMixedIDTypes             bool    `json:"has_mixed_id_types,omitempty"`
	HasUnsupportedIDTypes       bool    `json:"has_unsupported_id_types,omitempty"`
	HasOversizedIDs             bool    `json:"has_oversized_ids,omitempty"`
	HasReservedIDs              bool    `json:"has_reserved_ids,omitempty"`
	HasEmptyFieldNames          bool    `json:"has_empty_field_names,omitempty"`
	HasNestedLongFieldNames     bool    `json:"has_nested_long_field_names,omitempty"`
	DesignWriteQPS              float64 `json:"design_write_qps"`
	ObservedAvgWriteQPS         float64 `json:"observed_avg_write_qps,omitempty"`
	ObservedPeakWriteQPS        float64 `json:"observed_peak_write_qps,omitempty"`
	WriteQPSSource              string  `json:"write_qps_source"`
	UpdateReplaceFraction       float64 `json:"update_replace_fraction,omitempty"`
	TopologyType                string  `json:"topology_type"`
	MongoDBVersion              string  `json:"mongodb_version,omitempty"`
	IsAtlas                     bool    `json:"is_atlas,omitempty"`
	ShardCount                  int     `json:"shard_count,omitempty"`
	SecondaryCount              int     `json:"secondary_count,omitempty"`
	OplogWindowSeconds          int64   `json:"oplog_window_seconds,omitempty"`
	AllPrePostImagesEnabled     bool    `json:"all_pre_post_images_enabled,omitempty"`
	SourceMinCPUCores           int     `json:"source_min_cpu_cores,omitempty"`
	SourceMinMemoryBytes        int64   `json:"source_min_memory_bytes,omitempty"`
	SourceMinConnectionsAvail   int64   `json:"source_min_connections_available,omitempty"`
	HasSourceConnectionsAvail   bool    `json:"has_source_connections_available,omitempty"`
	SourceMinWiredTigerCache    int64   `json:"source_min_wiredtiger_cache_bytes,omitempty"`
	SourceMaxWTCacheFillRatio   float64 `json:"source_max_wt_cache_fill_ratio,omitempty"`
	SourceMaxWTDirtyRatio       float64 `json:"source_max_wt_dirty_ratio,omitempty"`
	SourceMinReadTicketsAvail   int64   `json:"source_min_read_tickets_available,omitempty"`
	HasSourceReadTicketsAvail   bool    `json:"has_source_read_tickets_available,omitempty"`
	ExistingChangeStreams       int     `json:"existing_change_streams,omitempty"`
	AvgIndexMutationsPerDoc     float64 `json:"avg_index_mutations_per_doc,omitempty"`
}

func (w WorkloadSummary) hasConnHeadroom() bool {
	return w.HasSourceConnectionsAvail || w.SourceMinConnectionsAvail > 0
}

func (w WorkloadSummary) hasReadTickets() bool {
	return w.HasSourceReadTicketsAvail || w.SourceMinReadTicketsAvail > 0
}

// ResourceBudget records the computed memory, connection, file descriptor, and disk
// safety ceilings enforced while sizing the recommended config.
type ResourceBudget struct {
	UsableMemoryBytes           int64 `json:"usable_memory_bytes"`
	EstimatedBackfillPeakBytes  int64 `json:"estimated_backfill_peak_bytes"`
	EstimatedCDCStaticChanBytes int64 `json:"estimated_cdc_static_chan_bytes"`
	EstimatedCDCPeakBytes       int64 `json:"estimated_cdc_peak_bytes"`
	SourcePoolCapPerPair        int   `json:"source_pool_cap_per_pair"`
	MaxTargetPoolByFD           int   `json:"max_target_pool_by_fd"`
	EstimatedDiskNeededBytes    int64 `json:"estimated_disk_needed_bytes"`
	MemoryClamped               bool  `json:"memory_clamped,omitempty"`
	FDClamped                   bool  `json:"fd_clamped,omitempty"`
	SourceConstrained           bool  `json:"source_constrained,omitempty"`
}

// VMSizingAdvice describes the migration VM tier recommended for the workload and how
// the detected/target HostProfile compares against it.
type VMSizingAdvice struct {
	Tier               string `json:"tier"` // "small", "medium", "large", "xlarge"
	MinVCPUs           int    `json:"min_vcpus"`
	MinMemoryGiB       int    `json:"min_memory_gib"`
	RecommendedDiskGiB int    `json:"recommended_disk_gib"`
	NetworkTier        string `json:"network_tier"`
	ExampleMachineType string `json:"example_machine_type"`
	FitStatus          string `json:"fit_status"` // "sufficient", "undersized", "unknown"
	Reason             string `json:"reason"`
}

// ParameterRationale explains why a specific FireSync configuration parameter was chosen.
type ParameterRationale struct {
	Parameter string `json:"parameter"`
	Value     any    `json:"value"`
	Reason    string `json:"reason"`
}

// Result holds the complete migration configuration recommendation, rationale,
// resource budgets, VM sizing advisory, and any file-output outcome.
type Result struct {
	HostProfile        hostenv.HostProfile    `json:"host_profile"`
	SourceCapacity     *SourceClusterCapacity `json:"source_capacity,omitempty"`
	SourceImpact       string                 `json:"source_impact"`
	WorkloadProfile    WorkloadSummary        `json:"workload_profile"`
	ResourceBudget     ResourceBudget         `json:"resource_budget"`
	RecommendedVM      VMSizingAdvice         `json:"recommended_vm"`
	Config             config.Config          `json:"config"`
	ParameterRationale []ParameterRationale   `json:"parameter_rationale"`
	RequiredUserInputs []string               `json:"required_user_inputs,omitempty"`
	Advisories         []string               `json:"advisories,omitempty"`
	ConfigOutPath      string                 `json:"config_out_path,omitempty"`
}
