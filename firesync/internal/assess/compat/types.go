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
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/recommend"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

// Finding severity constants.
const (
	SeverityBlocker = "BLOCKER"
	SeverityWarning = "WARNING"
	SeverityInfo    = "INFO"
)

// Prerequisite status constants.
const (
	StatusPass    = "pass"
	StatusWarn    = "warn"
	StatusFail    = "fail"
	StatusUnknown = "unknown"
)

// Finding describes a single Firestore Enterprise MongoDB compatibility observation.
type Finding struct {
	ID                string   `json:"id"`
	Severity          string   `json:"severity"` // "BLOCKER", "WARNING", "INFO"
	Category          string   `json:"category"` // "data_type", "document_id", "document_limit", "collection", "index", "operator", "command", "command_option", "coverage"
	Feature           string   `json:"feature"`
	Location          string   `json:"location,omitempty"`
	SampleLocations   []string `json:"sample_locations,omitempty"`
	Occurrences       int      `json:"occurrences,omitempty"`
	Detail            string   `json:"detail"`
	Remediation       string   `json:"remediation,omitempty"`
	AutoTransformFlag string   `json:"auto_transform_flag,omitempty"`
}

// PrerequisiteCheck records the outcome of one FireSync source readiness check.
type PrerequisiteCheck struct {
	Name        string `json:"name"`
	Status      string `json:"status"` // "pass", "warn", "fail", "unknown"
	Summary     string `json:"summary"`
	Remediation string `json:"remediation,omitempty"`
}

// ProposedConfigChange suggests a FireSync configuration flag derived from sampled findings.
type ProposedConfigChange struct {
	Flag   string `json:"flag"`
	Value  bool   `json:"value"`
	Reason string `json:"reason"`
}

// CompatibilitySummary holds severity counts and overall compatibility readiness.
type CompatibilitySummary struct {
	Status   string `json:"status"` // "pass", "warn", "blocked"
	Blockers int    `json:"blockers"`
	Warnings int    `json:"warnings"`
	Info     int    `json:"info"`
}

// CompatibilityResult holds the full Firestore Enterprise compatibility assessment when --compatibility is enabled.
type CompatibilityResult struct {
	MatrixVersion          string                 `json:"matrix_version"`
	MongoDBAPIVersion      string                 `json:"mongodb_api_version"`
	CompatibilityCollected bool                   `json:"compatibility_collected"`
	Summary                CompatibilitySummary   `json:"summary"`
	Findings               []Finding              `json:"findings"`
	ProposedConfig         []ProposedConfigChange `json:"proposed_config,omitempty"`
}

// TargetProbeResult records one opt-in target Firestore write probe case (--probe-writes).
type TargetProbeResult struct {
	PairIndex      int    `json:"pair_index"`
	TargetDatabase string `json:"target_database"`
	Category       string `json:"category"`
	TestName       string `json:"test_name"`
	Supported      bool   `json:"supported"`
	Error          string `json:"error,omitempty"`
}

// CaptureSummary gives high-level neutral counts of a WorkloadCapture.
type CaptureSummary struct {
	Label                 string   `json:"label,omitempty"`
	DatabasesCount        int      `json:"databases_count"`
	CollectionsCount      int      `json:"collections_count"`
	ViewsCount            int      `json:"views_count,omitempty"`
	TimeSeriesCount       int      `json:"timeseries_count,omitempty"`
	CappedCount           int      `json:"capped_count,omitempty"`
	TotalIndexes          int      `json:"total_indexes"`
	TotalDocuments        int64    `json:"total_documents"`
	TotalLogicalBSONBytes int64    `json:"total_logical_bson_bytes"`
	SampledDocuments      int      `json:"sampled_documents"`
	SnapshotsCount        int      `json:"snapshots_count"`
	QueryProfileSource    string   `json:"query_profile_source"`
	QueryOpsSampled       int      `json:"query_ops_sampled"`
	ChangeStreamBursts    int      `json:"change_stream_bursts"`
	SourceFilesScanned    int      `json:"source_files_scanned,omitempty"`
	DistinctOperators     int      `json:"distinct_operators,omitempty"`
	DistinctCommands      int      `json:"distinct_commands,omitempty"`
	ObservedWindowSecs    float64  `json:"observed_window_seconds,omitempty"`
	NodesObserved         []string `json:"nodes_observed,omitempty"`
}

// PrivacyAuditSummary reports local zero-PII audit verification on the capture artifact.
type PrivacyAuditSummary struct {
	Pass       bool     `json:"pass"`
	Anonymized bool     `json:"anonymized"`
	Failures   []string `json:"failures,omitempty"`
}

// NextAction suggests a follow-up CLI command for human operators and coding agents.
type NextAction struct {
	Command     string `json:"command"`
	Description string `json:"description"`
}

// AssessReport is the immutable diagnostic artifact written to the lock-free ReportStore
// by `firesync assess start` and read back by `firesync assess status`.
type AssessReport struct {
	ReportID             string                 `json:"report_id"`
	GeneratedAt          time.Time              `json:"generated_at"`
	ToolVersion          string                 `json:"tool_version"`
	CaptureSchemaVersion string                 `json:"capture_schema_version"`
	CapturePath          string                 `json:"capture_path,omitempty"`
	ReportPath           string                 `json:"report_path,omitempty"`
	ConfigPath           string                 `json:"config_path,omitempty"`
	Anonymized           bool                   `json:"anonymized"`
	CompatibilityChecked bool                   `json:"compatibility_checked"`
	ConfigRecommended    bool                   `json:"config_recommended,omitempty"`
	TargetWriteProbesRun bool                   `json:"target_write_probes_run"`
	Cluster              schema.ClusterMetadata `json:"cluster"`
	Prerequisites        []PrerequisiteCheck    `json:"prerequisites"`
	CaptureSummary       CaptureSummary         `json:"capture_summary"`
	PrivacyAudit         PrivacyAuditSummary    `json:"privacy_audit"`
	Compatibility        *CompatibilityResult   `json:"compatibility,omitempty"`
	ConfigRecommendation *recommend.Result      `json:"config_recommendation,omitempty"`
	TargetProbes         []TargetProbeResult    `json:"target_probes,omitempty"`
	Warnings             []string               `json:"warnings,omitempty"`
	NextActions          []NextAction           `json:"next_actions,omitempty"`
}
