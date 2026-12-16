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

package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"

	"go.yaml.in/yaml/v3"
)

const (
	// SchemaVersionV1 is the versioned FireSync v1 configuration schema (YAML or JSON).
	SchemaVersionV1 = 1

	// DefaultConfigV1Path is the default filename for newly generated schemaVersion 1 YAML configs.
	DefaultConfigV1Path = "firesync_config.yaml"

	// DefaultStateDir is the default state directory for snapshots, checkpoints, DLQ, and reports.
	DefaultStateDir = "./.firesync"

	// DefaultV1SchemaRef is the relative JSON Schema reference embedded in generated v1 configs.
	DefaultV1SchemaRef = "./schemas/firesync-config.v1.schema.json"

	maxConfigFileBytes           = 16 << 20 // 16 MiB guard against malformed inputs
	maxConnectionStringFileBytes = 64 << 10 // 64 KiB guard for URI secret files
)

// Target duplicate handling strategies for TargetEndpointV1.OnDuplicate.
const (
	OnDuplicateUpsert = "upsert"
	OnDuplicateSkip   = "skip"
	OnDuplicateDLQ    = "dlq"
)

// Index build timing options for IndexDefinitionV1.BuildTiming.
const (
	IndexBuildBeforeBackfill = "beforeBackfill"
	IndexBuildAfterBackfill  = "afterBackfill"
	IndexBuildManual         = "manual"
)

// Backfill execution backends for BackfillConfigV1.Runner.
const (
	BackfillRunnerLocal    = "local"
	BackfillRunnerDataflow = "dataflow"
)

// Document/field transform actions for TransformsConfigV1.
const (
	TransformActionStringify       = "stringify"
	TransformActionHashSHA256      = "hash_sha256"
	TransformActionPrefix          = "prefix"
	TransformActionDrop            = "drop"
	TransformActionStringifyParent = "stringify_parent"
	TransformActionDLQ             = "dlq"
	TransformActionFail            = "fail"
)

// Default transform parameters matching the FireSync v1 specification.
const (
	DefaultUnsupportedIDPrefix = "_converted:"
	DefaultOversizedIDMaxBytes = 1500
	DefaultOversizedIDPrefix   = "_sha256:"
	DefaultReservedIDPrefix    = "_esc:"
	DefaultLongNestedFieldLen  = 1000
)

// ConfigV1 represents the FireSync schemaVersion 1 configuration (YAML or JSON)
// separating the immutable migration schema from mutable runtime tuning.
type ConfigV1 struct {
	SchemaRef              string                  `yaml:"$schema,omitempty" json:"$schema,omitempty"`
	SchemaVersion          int                     `yaml:"schemaVersion" json:"schemaVersion"`
	Schema                 SchemaConfigV1          `yaml:"schema" json:"schema"`
	Indexes                *IndexesRuntimeConfigV1 `yaml:"indexes,omitempty" json:"indexes,omitempty"`
	Backfill               *BackfillConfigV1       `yaml:"backfill,omitempty" json:"backfill,omitempty"`
	CDC                    *CDCConfigV1            `yaml:"cdc,omitempty" json:"cdc,omitempty"`
	Retry                  *RetryConfigV1          `yaml:"retry,omitempty" json:"retry,omitempty"`
	TargetPool             *TargetPoolConfigV1     `yaml:"targetPool,omitempty" json:"targetPool,omitempty"`
	Logging                *LoggingConfigV1        `yaml:"logging,omitempty" json:"logging,omitempty"`
	Verify                 *VerifyConfigV1         `yaml:"verify,omitempty" json:"verify,omitempty"`
	Telemetry              *TelemetryConfig        `yaml:"telemetry,omitempty" json:"telemetry,omitempty"`
	AllowInsecureTransport bool                    `yaml:"allowInsecureTransport,omitempty" json:"allowInsecureTransport,omitempty"`
}

// SchemaConfigV1 defines the immutable migration contract (database pairs, collection
// filters/renames, index specs, and deterministic transforms).
type SchemaConfigV1 struct {
	StateDir      string              `yaml:"stateDir,omitempty" json:"stateDir,omitempty"`
	DatabasePairs []DatabasePairV1    `yaml:"databasePairs" json:"databasePairs"`
	Transforms    *TransformsConfigV1 `yaml:"transforms,omitempty" json:"transforms,omitempty"`
}

// DatabasePairV1 pairs a source MongoDB database with a target Firestore database.
type DatabasePairV1 struct {
	Source      SourceEndpointV1       `yaml:"source" json:"source"`
	Target      TargetEndpointV1       `yaml:"target" json:"target"`
	Collections *CollectionsConfigV1   `yaml:"collections,omitempty" json:"collections,omitempty"`
	Indexes     *IndexesSchemaConfigV1 `yaml:"indexes,omitempty" json:"indexes,omitempty"`
}

// SourceEndpointV1 identifies the source MongoDB connection and database.
// Exactly one of ConnectionStringFile or ConnectionString must be specified.
type SourceEndpointV1 struct {
	ConnectionStringFile string `yaml:"connectionStringFile,omitempty" json:"connectionStringFile,omitempty"`
	ConnectionString     string `yaml:"connectionString,omitempty" json:"connectionString,omitempty"`
	Database             string `yaml:"database" json:"database"`
}

// TargetEndpointV1 identifies the target Firestore (MongoDB-compatible) connection and database.
// Exactly one of ConnectionStringFile or ConnectionString must be specified.
type TargetEndpointV1 struct {
	ConnectionStringFile string `yaml:"connectionStringFile,omitempty" json:"connectionStringFile,omitempty"`
	ConnectionString     string `yaml:"connectionString,omitempty" json:"connectionString,omitempty"`
	Database             string `yaml:"database" json:"database"`
	OnDuplicate          string `yaml:"onDuplicate,omitempty" json:"onDuplicate,omitempty"`
}

// CollectionsConfigV1 specifies collection allow/deny filters and optional renames.
// Exclude always takes precedence over Include.
type CollectionsConfigV1 struct {
	Include []string          `yaml:"include,omitempty" json:"include,omitempty"`
	Exclude []string          `yaml:"exclude,omitempty" json:"exclude,omitempty"`
	Rename  map[string]string `yaml:"rename,omitempty" json:"rename,omitempty"`
}

// IndexesSchemaConfigV1 specifies either automatic sync of all non-_id_ source indexes
// (SyncAll: true) or an explicit list of index definitions (Include). The two are mutually exclusive.
type IndexesSchemaConfigV1 struct {
	SyncAll bool                `yaml:"syncAll,omitempty" json:"syncAll,omitempty"`
	Include []IndexDefinitionV1 `yaml:"include,omitempty" json:"include,omitempty"`
}

// IndexDefinitionV1 defines a single secondary index to create on the target.
type IndexDefinitionV1 struct {
	Collection         string       `yaml:"collection" json:"collection"`
	Name               string       `yaml:"name" json:"name"`
	Key                IndexKeySpec `yaml:"key" json:"key"`
	Unique             bool         `yaml:"unique,omitempty" json:"unique,omitempty"`
	Sparse             bool         `yaml:"sparse,omitempty" json:"sparse,omitempty"`
	ExpireAfterSeconds *int64       `yaml:"expireAfterSeconds,omitempty" json:"expireAfterSeconds,omitempty"`
	BuildTiming        string       `yaml:"buildTiming" json:"buildTiming"`
}

// IndexKeyField represents one ordered field entry in a MongoDB index key specification.
type IndexKeyField struct {
	Field string
	Value any // int (1 or -1) or string ("text", "2dsphere", etc.)
}

// IndexKeySpec is an ordered MongoDB index key map (preserving compound key order
// across both YAML and JSON serialization).
type IndexKeySpec []IndexKeyField

// MarshalYAML encodes IndexKeySpec as an ordered inline YAML mapping (e.g. {email: 1}).
func (k IndexKeySpec) MarshalYAML() (any, error) {
	node := &yaml.Node{
		Kind:  yaml.MappingNode,
		Tag:   "!!map",
		Style: yaml.FlowStyle,
	}
	for _, f := range k {
		kn := &yaml.Node{Kind: yaml.ScalarNode, Tag: "!!str", Value: f.Field}
		vn := &yaml.Node{}
		if err := vn.Encode(f.Value); err != nil {
			return nil, fmt.Errorf("encode index key value for %q: %w", f.Field, err)
		}
		node.Content = append(node.Content, kn, vn)
	}
	return node, nil
}

// UnmarshalYAML decodes a YAML mapping node into IndexKeySpec preserving exact key order.
func (k *IndexKeySpec) UnmarshalYAML(value *yaml.Node) error {
	if value.Kind != yaml.MappingNode {
		return fmt.Errorf("index key must be a mapping")
	}
	seen := make(map[string]struct{}, len(value.Content)/2)
	fields := make([]IndexKeyField, 0, len(value.Content)/2)
	for i := 0; i+1 < len(value.Content); i += 2 {
		kn := value.Content[i]
		vn := value.Content[i+1]
		if kn.Kind != yaml.ScalarNode || strings.TrimSpace(kn.Value) == "" {
			return fmt.Errorf("index key field name must be a non-empty string")
		}
		if _, dup := seen[kn.Value]; dup {
			return fmt.Errorf("duplicate index key field %q", kn.Value)
		}
		seen[kn.Value] = struct{}{}
		val, err := parseIndexKeyYAMLValue(kn.Value, vn)
		if err != nil {
			return err
		}
		fields = append(fields, IndexKeyField{Field: kn.Value, Value: val})
	}
	*k = fields
	return nil
}

func parseIndexKeyYAMLValue(field string, n *yaml.Node) (any, error) {
	if n.Kind != yaml.ScalarNode {
		return nil, fmt.Errorf("index key %q value must be 1, -1, or a string index type", field)
	}
	switch n.Tag {
	case "!!int":
		v, err := strconv.Atoi(n.Value)
		if err != nil || (v != 1 && v != -1) {
			return nil, fmt.Errorf("index key %q integer value must be 1 or -1, got %q", field, n.Value)
		}
		return v, nil
	case "!!str":
		s := strings.TrimSpace(n.Value)
		if s == "" {
			return nil, fmt.Errorf("index key %q string type must not be empty", field)
		}
		return s, nil
	default:
		return nil, fmt.Errorf("index key %q value must be 1, -1, or a string index type (got %q)", field, n.Value)
	}
}

// MarshalJSON encodes IndexKeySpec as an ordered JSON object.
func (k IndexKeySpec) MarshalJSON() ([]byte, error) {
	var buf bytes.Buffer
	buf.WriteByte('{')
	for i, f := range k {
		if i > 0 {
			buf.WriteByte(',')
		}
		kb, err := json.Marshal(f.Field)
		if err != nil {
			return nil, err
		}
		vb, err := json.Marshal(f.Value)
		if err != nil {
			return nil, err
		}
		buf.Write(kb)
		buf.WriteByte(':')
		buf.Write(vb)
	}
	buf.WriteByte('}')
	return buf.Bytes(), nil
}

// UnmarshalJSON decodes a JSON object into IndexKeySpec preserving exact key order.
func (k *IndexKeySpec) UnmarshalJSON(data []byte) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	tok, err := dec.Token()
	if err != nil {
		return fmt.Errorf("invalid index key JSON: %w", err)
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '{' {
		return fmt.Errorf("index key must be a JSON object")
	}
	seen := make(map[string]struct{})
	var fields []IndexKeyField
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return fmt.Errorf("invalid index key field: %w", err)
		}
		field, ok := keyTok.(string)
		if !ok || strings.TrimSpace(field) == "" {
			return fmt.Errorf("index key field name must be a non-empty string")
		}
		if _, dup := seen[field]; dup {
			return fmt.Errorf("duplicate index key field %q", field)
		}
		seen[field] = struct{}{}
		valTok, err := dec.Token()
		if err != nil {
			return fmt.Errorf("invalid index key value for %q: %w", field, err)
		}
		switch v := valTok.(type) {
		case json.Number:
			iv, ierr := v.Int64()
			if ierr != nil || (iv != 1 && iv != -1) {
				return fmt.Errorf("index key %q integer value must be 1 or -1, got %s", field, v.String())
			}
			fields = append(fields, IndexKeyField{Field: field, Value: int(iv)})
		case string:
			s := strings.TrimSpace(v)
			if s == "" {
				return fmt.Errorf("index key %q string type must not be empty", field)
			}
			fields = append(fields, IndexKeyField{Field: field, Value: s})
		default:
			return fmt.Errorf("index key %q value must be 1, -1, or a string index type", field)
		}
	}
	if _, err := dec.Token(); err != nil {
		return fmt.Errorf("unterminated index key JSON object: %w", err)
	}
	*k = fields
	return nil
}

// TransformsConfigV1 defines immutable deterministic transforms shared across
// backfill, CDC, DLQ replay, and verify stages.
type TransformsConfigV1 struct {
	DocumentID *DocumentIDTransformsV1 `yaml:"documentId,omitempty" json:"documentId,omitempty"`
	Fields     *FieldTransformsV1      `yaml:"fields,omitempty" json:"fields,omitempty"`
}

// DocumentIDTransformsV1 configures _id normalization rules.
type DocumentIDTransformsV1 struct {
	PreserveOriginalField    string                    `yaml:"preserveOriginalField,omitempty" json:"preserveOriginalField,omitempty"`
	OnPreserveFieldCollision string                    `yaml:"onPreserveFieldCollision,omitempty" json:"onPreserveFieldCollision,omitempty"`
	UnsupportedType          *IDTransformRuleV1        `yaml:"unsupportedType,omitempty" json:"unsupportedType,omitempty"`
	Oversized                *OversizedIDTransformRule `yaml:"oversized,omitempty" json:"oversized,omitempty"`
	Reserved                 *IDTransformRuleV1        `yaml:"reserved,omitempty" json:"reserved,omitempty"`
}

// IDTransformRuleV1 specifies an action and optional prefix for _id rewriting.
type IDTransformRuleV1 struct {
	Action string `yaml:"action" json:"action"`
	Prefix string `yaml:"prefix,omitempty" json:"prefix,omitempty"`
}

// OversizedIDTransformRule specifies size threshold and action for oversized string _id values.
type OversizedIDTransformRule struct {
	MaxBytes int    `yaml:"maxBytes,omitempty" json:"maxBytes,omitempty"`
	Action   string `yaml:"action" json:"action"`
	Prefix   string `yaml:"prefix,omitempty" json:"prefix,omitempty"`
}

// FieldTransformsV1 configures document field name remediation rules.
type FieldTransformsV1 struct {
	EmptyFieldName      *EmptyFieldNameTransformV1      `yaml:"emptyFieldName,omitempty" json:"emptyFieldName,omitempty"`
	LongNestedFieldName *LongNestedFieldNameTransformV1 `yaml:"longNestedFieldName,omitempty" json:"longNestedFieldName,omitempty"`
}

// EmptyFieldNameTransformV1 configures handling of empty ("") field names.
type EmptyFieldNameTransformV1 struct {
	Action string `yaml:"action" json:"action"`
}

// LongNestedFieldNameTransformV1 configures handling of long nested field names.
type LongNestedFieldNameTransformV1 struct {
	MaxLength int    `yaml:"maxLength,omitempty" json:"maxLength,omitempty"`
	Action    string `yaml:"action" json:"action"`
}

// IndexesRuntimeConfigV1 defines mutable runtime tuning for index builds.
type IndexesRuntimeConfigV1 struct {
	Concurrency int `yaml:"concurrency,omitempty" json:"concurrency,omitempty"`
}

// BackfillConfigV1 defines mutable runtime tuning for the initial backfill phase.
type BackfillConfigV1 struct {
	Runner string                 `yaml:"runner,omitempty" json:"runner,omitempty"`
	Local  *BackfillLocalConfigV1 `yaml:"local,omitempty" json:"local,omitempty"`
}

// BackfillLocalConfigV1 defines local backfill concurrency, batching, partitioning, and ramp-up.
type BackfillLocalConfigV1 struct {
	Workers                 int               `yaml:"workers,omitempty" json:"workers,omitempty"`
	ReadBatchSize           int               `yaml:"readBatchSize,omitempty" json:"readBatchSize,omitempty"`
	WriteBatchSize          int               `yaml:"writeBatchSize,omitempty" json:"writeBatchSize,omitempty"`
	MaxReadPartitions       int               `yaml:"maxReadPartitions,omitempty" json:"maxReadPartitions,omitempty"`
	IDTypeForPartition      string            `yaml:"idTypeForPartition,omitempty" json:"idTypeForPartition,omitempty"`
	ConcurrentCollections   int               `yaml:"concurrentCollections,omitempty" json:"concurrentCollections,omitempty"`
	ChannelBufferSize       int               `yaml:"channelBufferSize,omitempty" json:"channelBufferSize,omitempty"`
	ParallelReadsEnabled    *bool             `yaml:"parallelReadsEnabled,omitempty" json:"parallelReadsEnabled,omitempty"`
	MaxBackfillSplits       int               `yaml:"maxBackfillSplits,omitempty" json:"maxBackfillSplits,omitempty"`
	MinDocsPerPartition     int               `yaml:"minDocsPerPartition,omitempty" json:"minDocsPerPartition,omitempty"`
	MinDocsForParallelReads int               `yaml:"minDocsForParallelReads,omitempty" json:"minDocsForParallelReads,omitempty"`
	SampleSize              int               `yaml:"sampleSize,omitempty" json:"sampleSize,omitempty"`
	WorkersPerPartition     int               `yaml:"workersPerPartition,omitempty" json:"workersPerPartition,omitempty"`
	RampUp                  *BackfillRampUpV1 `yaml:"rampUp,omitempty" json:"rampUp,omitempty"`
}

// BackfillRampUpV1 defines backfill write QPS ramp-up throttling.
type BackfillRampUpV1 struct {
	Enabled             bool    `yaml:"enabled" json:"enabled"`
	Strategy            string  `yaml:"strategy,omitempty" json:"strategy,omitempty"`
	StartQps            float64 `yaml:"startQps,omitempty" json:"startQps,omitempty"`
	MaxQps              float64 `yaml:"maxQps,omitempty" json:"maxQps,omitempty"`
	RampRatePerMin      float64 `yaml:"rampRatePerMin,omitempty" json:"rampRatePerMin,omitempty"`
	UpdateIntervalMs    int     `yaml:"updateIntervalMs,omitempty" json:"updateIntervalMs,omitempty"`
	UseStaggeredWorkers bool    `yaml:"useStaggeredWorkers,omitempty" json:"useStaggeredWorkers,omitempty"`
	WorkerDelayMs       int     `yaml:"workerDelayMs,omitempty" json:"workerDelayMs,omitempty"`
}

// CDCConfigV1 defines incremental change stream replication settings.
// Note: StreamPartitions is immutable within an active epoch (included in state.JobScope).
type CDCConfigV1 struct {
	StreamPartitions       int                    `yaml:"streamPartitions,omitempty" json:"streamPartitions,omitempty"`
	ReadBatchSize          int                    `yaml:"readBatchSize,omitempty" json:"readBatchSize,omitempty"`
	WriteBatchSize         int                    `yaml:"writeBatchSize,omitempty" json:"writeBatchSize,omitempty"`
	Workers                int                    `yaml:"workers,omitempty" json:"workers,omitempty"`
	FlushIntervalMs        int                    `yaml:"flushIntervalMs,omitempty" json:"flushIntervalMs,omitempty"`
	ForceOrderedOperations bool                   `yaml:"forceOrderedOperations,omitempty" json:"forceOrderedOperations,omitempty"`
	GroupOpsByDistinctId   bool                   `yaml:"groupOpsByDistinctId,omitempty" json:"groupOpsByDistinctId,omitempty"`
	FullDocumentMode       string                 `yaml:"fullDocumentMode,omitempty" json:"fullDocumentMode,omitempty"`
	IncomingQueueSize      int                    `yaml:"incomingQueueSize,omitempty" json:"incomingQueueSize,omitempty"`
	ProcessingQueueSize    int                    `yaml:"processingQueueSize,omitempty" json:"processingQueueSize,omitempty"`
	Checkpoint             *CDCCheckpointConfigV1 `yaml:"checkpoint,omitempty" json:"checkpoint,omitempty"`
}

// CDCCheckpointConfigV1 defines resume-token checkpoint frequency.
type CDCCheckpointConfigV1 struct {
	SaveThreshold   int `yaml:"saveThreshold,omitempty" json:"saveThreshold,omitempty"`
	IntervalMinutes int `yaml:"intervalMinutes,omitempty" json:"intervalMinutes,omitempty"`
}

// RetryConfigV1 defines mutable transient-write retry and batch-splitting tuning.
type RetryConfigV1 struct {
	MaxRetries           int   `yaml:"maxRetries,omitempty" json:"maxRetries,omitempty"`
	BaseDelayMs          int   `yaml:"baseDelayMs,omitempty" json:"baseDelayMs,omitempty"`
	MaxDelayMs           int   `yaml:"maxDelayMs,omitempty" json:"maxDelayMs,omitempty"`
	EnableBatchSplitting *bool `yaml:"enableBatchSplitting,omitempty" json:"enableBatchSplitting,omitempty"`
	MinBatchSize         int   `yaml:"minBatchSize,omitempty" json:"minBatchSize,omitempty"`
}

// TargetPoolConfigV1 defines target Firestore connection pool sizing.
type TargetPoolConfigV1 struct {
	MinSize            int `yaml:"minSize,omitempty" json:"minSize,omitempty"`
	MaxSize            int `yaml:"maxSize,omitempty" json:"maxSize,omitempty"`
	MaxConnIdleSeconds int `yaml:"maxConnIdleSeconds,omitempty" json:"maxConnIdleSeconds,omitempty"`
}

// LoggingConfigV1 defines log verbosity, optional file path, and stats interval.
type LoggingConfigV1 struct {
	Level                string `yaml:"level,omitempty" json:"level,omitempty"`
	File                 string `yaml:"file,omitempty" json:"file,omitempty"`
	StatsIntervalMinutes int    `yaml:"statsIntervalMinutes,omitempty" json:"statsIntervalMinutes,omitempty"`
}

// VerifyConfigV1 defines optional post-migration verification settings.
type VerifyConfigV1 struct {
	Enabled    bool `yaml:"enabled,omitempty" json:"enabled,omitempty"`
	SampleSize int  `yaml:"sampleSize,omitempty" json:"sampleSize,omitempty"`
}

// PeekSchemaVersion inspects raw YAML or JSON config bytes, validates that the input
// is a single mapping document, and extracts the integer schemaVersion if present.
// It returns (nil, isJSON, nil) when schemaVersion is omitted (legacy unversioned config).
func PeekSchemaVersion(data []byte) (version *int, isJSON bool, err error) {
	v, j, _, err := peekSchemaVersion(data)
	return v, j, err
}

func peekSchemaVersion(data []byte) (version *int, isJSON bool, trimmed []byte, err error) {
	if len(data) > maxConfigFileBytes {
		return nil, false, nil, fmt.Errorf("config file exceeds maximum supported size (%d bytes)", maxConfigFileBytes)
	}
	trimmed = bytes.TrimSpace(bytes.TrimPrefix(data, []byte{0xEF, 0xBB, 0xBF}))
	if len(trimmed) == 0 {
		return nil, false, nil, fmt.Errorf("config file is empty")
	}

	// Native RFC 8259 JSON path first so legacy and v1 JSON configs never hit
	// YAML scanner limitations (such as \/ escapes or UTF-16 surrogate pairs).
	if trimmed[0] == '{' {
		var top map[string]json.RawMessage
		jdec := json.NewDecoder(bytes.NewReader(trimmed))
		if jerr := jdec.Decode(&top); jerr == nil {
			var extra any
			if terr := jdec.Decode(&extra); terr == nil {
				return nil, true, nil, fmt.Errorf("config file must contain a single YAML/JSON document")
			} else if !errors.Is(terr, io.EOF) {
				return nil, true, nil, fmt.Errorf("error parsing config file: %w", terr)
			}
			if rawVer, ok := top["schemaVersion"]; ok {
				rawStr := strings.TrimSpace(string(rawVer))
				v, convErr := strconv.Atoi(rawStr)
				if convErr != nil {
					return nil, true, nil, fmt.Errorf("schemaVersion must be an integer (got %s)", rawStr)
				}
				return &v, true, trimmed, nil
			}
			return nil, true, trimmed, nil
		}
		// Fall through to YAML only if input was not valid JSON (for example flow-style YAML).
	}

	dec := yaml.NewDecoder(bytes.NewReader(trimmed))
	var root yaml.Node
	if err := dec.Decode(&root); err != nil {
		return nil, false, nil, fmt.Errorf("error parsing config file: %w", err)
	}
	var extra yaml.Node
	if err := dec.Decode(&extra); err != nil && !errors.Is(err, io.EOF) {
		return nil, false, nil, fmt.Errorf("error parsing config file: %w", err)
	} else if err == nil {
		return nil, false, nil, fmt.Errorf("config file must contain a single YAML/JSON document")
	}

	if root.Kind != yaml.DocumentNode || len(root.Content) != 1 || root.Content[0].Kind != yaml.MappingNode {
		return nil, false, nil, fmt.Errorf("config root must be a YAML/JSON object")
	}
	m := root.Content[0]
	for i := 0; i+1 < len(m.Content); i += 2 {
		if m.Content[i].Kind == yaml.ScalarNode && m.Content[i].Value == "schemaVersion" {
			vn := m.Content[i+1]
			if vn.Kind != yaml.ScalarNode || vn.Tag != "!!int" {
				return nil, false, nil, fmt.Errorf("schemaVersion must be an integer (got %q)", vn.Value)
			}
			v, convErr := strconv.Atoi(vn.Value)
			if convErr != nil {
				return nil, false, nil, fmt.Errorf("invalid schemaVersion %q: %w", vn.Value, convErr)
			}
			return &v, false, trimmed, nil
		}
	}
	return nil, false, trimmed, nil
}

// parseConfigV1AfterPeek decodes and validates a schemaVersion 1 YAML/JSON payload
// whose single-document structure and schemaVersion have already been verified by peekSchemaVersion.
func parseConfigV1AfterPeek(trimmed []byte, isJSON bool, opts LoadOptions) (*ConfigV1, error) {
	var cfg ConfigV1
	if isJSON {
		dec := json.NewDecoder(bytes.NewReader(trimmed))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&cfg); err != nil {
			return nil, fmt.Errorf("error parsing schemaVersion 1 config (unrecognized or invalid fields): %w", err)
		}
	} else {
		dec := yaml.NewDecoder(bytes.NewReader(trimmed))
		dec.KnownFields(true)
		if err := dec.Decode(&cfg); err != nil {
			return nil, fmt.Errorf("error parsing schemaVersion 1 config (unrecognized or invalid fields): %w", err)
		}
	}
	if opts.AllowInsecureTransport != nil {
		cfg.AllowInsecureTransport = *opts.AllowInsecureTransport
	}
	if err := ValidateConfigV1(&cfg); err != nil {
		return nil, err
	}
	return &cfg, nil
}

// ParseConfigV1Bytes strictly decodes and validates a schemaVersion 1 YAML or JSON config
// without reading external connectionStringFile paths from disk. Any inline connectionString
// values are still validated against the TLS 1.2+ transport policy unless allowInsecureTransport is set.
func ParseConfigV1Bytes(data []byte, opts LoadOptions) (*ConfigV1, error) {
	ver, isJSON, trimmed, err := peekSchemaVersion(data)
	if err != nil {
		return nil, err
	}
	if ver == nil {
		return nil, fmt.Errorf("missing required schemaVersion (expected %d)", SchemaVersionV1)
	}
	if *ver != SchemaVersionV1 {
		return nil, fmt.Errorf("unsupported schemaVersion %d (this binary supports legacy unversioned JSON or schemaVersion %d)", *ver, SchemaVersionV1)
	}
	return parseConfigV1AfterPeek(trimmed, isJSON, opts)
}

// LoadConfigV1Raw inspects configPath on disk using default LoadOptions.
func LoadConfigV1Raw(configPath string) (*ConfigV1, bool, error) {
	return LoadConfigV1RawWithOptions(configPath, LoadOptions{})
}

// LoadConfigV1RawWithOptions inspects configPath on disk with CLI overrides.
// If the file uses schemaVersion 1 (YAML or JSON), it returns the strictly validated ConfigV1
// WITHOUT reading or expanding external connectionStringFile paths (so secret files are never
// pulled into memory or leaked on rewrite), alongside isYAML=true for YAML files.
// If the file is a legacy unversioned JSON config (schemaVersion absent), it returns (nil, false, nil).
func LoadConfigV1RawWithOptions(configPath string, opts LoadOptions) (*ConfigV1, bool, error) {
	data, err := os.ReadFile(configPath)
	if err != nil {
		return nil, false, fmt.Errorf("error reading config file: %w", err)
	}
	ver, isJSON, trimmed, err := peekSchemaVersion(data)
	if err != nil {
		return nil, false, err
	}
	if ver == nil {
		if !isJSON {
			return nil, false, fmt.Errorf("config file %q is missing required schemaVersion (set schemaVersion: %d for YAML configs, or provide a legacy unversioned JSON config)", configPath, SchemaVersionV1)
		}
		return nil, false, nil
	}
	if *ver != SchemaVersionV1 {
		return nil, false, fmt.Errorf("unsupported schemaVersion %d (this binary supports legacy unversioned JSON or schemaVersion %d)", *ver, SchemaVersionV1)
	}
	cfg, err := parseConfigV1AfterPeek(trimmed, isJSON, opts)
	if err != nil {
		return nil, false, err
	}
	return cfg, !isJSON, nil
}

// LoadConfigV1 loads and validates a schemaVersion 1 YAML/JSON config file from disk,
// resolving any connectionStringFile paths and validating TLS 1.2+ transport security.
func LoadConfigV1(configPath string) (*ConfigV1, *Config, error) {
	return LoadConfigV1WithOptions(configPath, LoadOptions{})
}

// LoadConfigV1WithOptions loads a schemaVersion 1 YAML/JSON config file with CLI overrides,
// resolving any connectionStringFile paths and translating into the runtime *Config.
func LoadConfigV1WithOptions(configPath string, opts LoadOptions) (*ConfigV1, *Config, error) {
	if configPath == "" {
		configPath = DefaultConfigV1Path
	}
	data, err := os.ReadFile(configPath)
	if err != nil {
		return nil, nil, fmt.Errorf("error reading config file: %w", err)
	}
	v1Cfg, err := ParseConfigV1Bytes(data, opts)
	if err != nil {
		return nil, nil, err
	}
	runtimeCfg, err := translateV1ToRuntimeConfig(v1Cfg, filepath.Dir(configPath))
	if err != nil {
		return nil, nil, err
	}
	return v1Cfg, runtimeCfg, nil
}

// ValidateConfigV1 validates structural, enum, range, mutual-exclusivity, and inline
// transport security rules on a ConfigV1 without performing filesystem reads for
// connectionStringFile placeholders.
func ValidateConfigV1(cfg *ConfigV1) error {
	if cfg == nil {
		return fmt.Errorf("config must not be nil")
	}
	if cfg.SchemaVersion != SchemaVersionV1 {
		return fmt.Errorf("unsupported schemaVersion %d (expected %d)", cfg.SchemaVersion, SchemaVersionV1)
	}
	if cfg.Schema.StateDir != "" {
		if strings.TrimSpace(cfg.Schema.StateDir) == "" {
			return fmt.Errorf("invalid schema.stateDir: must not be whitespace-only")
		}
		if strings.HasPrefix(strings.ToLower(strings.TrimSpace(cfg.Schema.StateDir)), "gs://") {
			return fmt.Errorf("GCS schema.stateDir %q is not yet supported in this version; use a local directory path", cfg.Schema.StateDir)
		}
	}
	if len(cfg.Schema.DatabasePairs) == 0 {
		return fmt.Errorf("no database pairs specified in schema.databasePairs")
	}
	if len(cfg.Schema.DatabasePairs) != 1 {
		return fmt.Errorf("schemaVersion 1 supports exactly 1 entry in schema.databasePairs (got %d); split multi-database migrations into separate config files", len(cfg.Schema.DatabasePairs))
	}

	for i, pair := range cfg.Schema.DatabasePairs {
		if err := validateEndpointV1(i, "source", pair.Source.ConnectionString, pair.Source.ConnectionStringFile, pair.Source.Database, cfg.AllowInsecureTransport); err != nil {
			return err
		}
		if err := validateEndpointV1(i, "target", pair.Target.ConnectionString, pair.Target.ConnectionStringFile, pair.Target.Database, cfg.AllowInsecureTransport); err != nil {
			return err
		}
		switch pair.Target.OnDuplicate {
		case "", OnDuplicateUpsert:
		case OnDuplicateSkip, OnDuplicateDLQ:
			return fmt.Errorf("schema.databasePairs[%d].target.onDuplicate %q is not yet supported in this version; use %q",
				i, pair.Target.OnDuplicate, OnDuplicateUpsert)
		default:
			return fmt.Errorf("invalid schema.databasePairs[%d].target.onDuplicate %q: must be %q, %q, or %q",
				i, pair.Target.OnDuplicate, OnDuplicateUpsert, OnDuplicateSkip, OnDuplicateDLQ)
		}
		if pair.Collections != nil {
			if err := validateCollectionsV1(i, pair.Collections); err != nil {
				return err
			}
		}
		if pair.Indexes != nil {
			if err := validateIndexesSchemaV1(i, pair.Indexes); err != nil {
				return err
			}
		}
	}

	if cfg.Schema.Transforms != nil {
		if err := validateTransformsV1(cfg.Schema.Transforms); err != nil {
			return err
		}
	}

	if cfg.Indexes != nil && cfg.Indexes.Concurrency < 0 {
		return fmt.Errorf("invalid indexes.concurrency: %d (must be >= 1)", cfg.Indexes.Concurrency)
	}

	if cfg.Backfill != nil {
		if err := validateBackfillV1(cfg.Backfill); err != nil {
			return err
		}
	}

	if cfg.CDC != nil {
		if err := validateCDCV1(cfg.CDC); err != nil {
			return err
		}
	}

	if cfg.Retry != nil {
		if cfg.Retry.MaxRetries < 0 || cfg.Retry.BaseDelayMs < 0 || cfg.Retry.MaxDelayMs < 0 || cfg.Retry.MinBatchSize < 0 {
			return fmt.Errorf("retry tuning values must be >= 0")
		}
	}

	if cfg.TargetPool != nil {
		if cfg.TargetPool.MinSize < 0 || cfg.TargetPool.MaxSize < 0 || cfg.TargetPool.MaxConnIdleSeconds < 0 {
			return fmt.Errorf("targetPool values must be >= 0")
		}
	}

	if cfg.Logging != nil {
		switch cfg.Logging.Level {
		case "", "debug", "info", "warn", "error":
		default:
			return fmt.Errorf("invalid logging.level %q: must be debug, info, warn, or error", cfg.Logging.Level)
		}
		if cfg.Logging.File != "" && strings.TrimSpace(cfg.Logging.File) == "" {
			return fmt.Errorf("invalid logging.file: must not be whitespace-only")
		}
		if cfg.Logging.StatsIntervalMinutes < 0 {
			return fmt.Errorf("invalid logging.statsIntervalMinutes: %d (must be >= 0)", cfg.Logging.StatsIntervalMinutes)
		}
	}

	if cfg.Verify != nil {
		if cfg.Verify.SampleSize < 0 {
			return fmt.Errorf("invalid verify.sampleSize: %d (must be >= 0)", cfg.Verify.SampleSize)
		}
		if cfg.Verify.Enabled {
			return fmt.Errorf("verify.enabled: true is not yet supported in this version; omit verify or set verify.enabled: false")
		}
	}

	if cfg.Telemetry != nil {
		if err := cfg.Telemetry.Validate(); err != nil {
			return err
		}
	}

	return nil
}

// ResolveSourceURIForV1 resolves and transport-validates ONLY the source
// connection string for a validated schemaVersion 1 config, without reading
// target.connectionStringFile. This allows read-only workflows such as
// `firesync assess start --config <v1.yaml>` to run before target credentials
// exist locally.
func ResolveSourceURIForV1(v1 *ConfigV1, configDir string) (string, error) {
	if v1 == nil {
		return "", fmt.Errorf("config must not be nil")
	}
	if len(v1.Schema.DatabasePairs) == 0 {
		return "", fmt.Errorf("no database pairs specified in schema.databasePairs")
	}
	pair := v1.Schema.DatabasePairs[0]
	uri, err := resolveEndpointConnectionString(configDir, 0, "source", pair.Source.ConnectionString, pair.Source.ConnectionStringFile)
	if err != nil {
		return "", err
	}
	if err := validateEndpointTransport(0, "source", uri, v1.AllowInsecureTransport); err != nil {
		return "", err
	}
	return uri, nil
}

func validateEndpointTransport(pairIdx int, role, rawURI string, allowInsecure bool) error {
	issues, err := InspectConnectionTransport(rawURI)
	if err != nil {
		return fmt.Errorf("database pair %d %s connectionString: %w", pairIdx, role, err)
	}
	if len(issues) > 0 && !allowInsecure {
		return fmt.Errorf(
			"database pair %d %s connectionString (%q) rejected by transport security policy (%s): enable TLS 1.2+ (for example ?tls=true or mongodb+srv://) or pass -allow-insecure-transport / set allowInsecureTransport: true for local or debug environments",
			pairIdx, role, SanitizeConnectionString(rawURI), strings.Join(issues, "; "),
		)
	}
	return nil
}

func validateEndpointV1(pairIdx int, role, rawURI, uriFile, dbName string, allowInsecure bool) error {
	hasURI := strings.TrimSpace(rawURI) != ""
	hasFile := strings.TrimSpace(uriFile) != ""
	if hasURI && hasFile {
		return fmt.Errorf("schema.databasePairs[%d].%s must specify either connectionStringFile or connectionString, not both", pairIdx, role)
	}
	if !hasURI && !hasFile {
		return fmt.Errorf("schema.databasePairs[%d].%s requires connectionStringFile or connectionString", pairIdx, role)
	}
	if strings.TrimSpace(dbName) == "" {
		return fmt.Errorf("schema.databasePairs[%d].%s.database is required", pairIdx, role)
	}
	if hasURI {
		return validateEndpointTransport(pairIdx, role, rawURI, allowInsecure)
	}
	return nil
}

func validateCollectionsV1(pairIdx int, colls *CollectionsConfigV1) error {
	excluded := make(map[string]struct{}, len(colls.Exclude))
	for j, name := range colls.Exclude {
		if strings.TrimSpace(name) == "" {
			return fmt.Errorf("schema.databasePairs[%d].collections.exclude[%d] must not be empty", pairIdx, j)
		}
		excluded[name] = struct{}{}
	}
	included := make(map[string]struct{}, len(colls.Include))
	for j, name := range colls.Include {
		if strings.TrimSpace(name) == "" {
			return fmt.Errorf("schema.databasePairs[%d].collections.include[%d] must not be empty", pairIdx, j)
		}
		included[name] = struct{}{}
	}
	targetToSource := make(map[string]string, len(colls.Rename))
	for src, dst := range colls.Rename {
		if strings.TrimSpace(src) == "" || strings.TrimSpace(dst) == "" {
			return fmt.Errorf("schema.databasePairs[%d].collections.rename keys and values must be non-empty", pairIdx)
		}
		if _, isExcl := excluded[src]; isExcl {
			continue
		}
		if prev, dup := targetToSource[dst]; dup && prev != src {
			return fmt.Errorf("schema.databasePairs[%d].collections.rename maps both %q and %q to target collection %q", pairIdx, prev, src, dst)
		}
		targetToSource[dst] = src
	}
	// Check for rename colliding with an unrenamed included collection, and reject an
	// explicit include list that becomes completely empty after applying exclude.
	effectiveIncluded := 0
	for name := range included {
		if _, isExcl := excluded[name]; isExcl {
			continue
		}
		effectiveIncluded++
		target := name
		if renamed, ok := colls.Rename[name]; ok {
			target = renamed
		}
		if prev, dup := targetToSource[target]; dup && prev != name {
			return fmt.Errorf("schema.databasePairs[%d].collections maps both %q and %q to target collection %q", pairIdx, prev, name, target)
		}
		targetToSource[target] = name
	}
	if len(colls.Include) > 0 && effectiveIncluded == 0 {
		return fmt.Errorf("schema.databasePairs[%d].collections.exclude excludes all collections listed in include", pairIdx)
	}
	return nil
}

func validateIndexesSchemaV1(pairIdx int, idx *IndexesSchemaConfigV1) error {
	if idx.SyncAll && len(idx.Include) > 0 {
		return fmt.Errorf("schema.databasePairs[%d].indexes cannot specify both syncAll: true and include[]", pairIdx)
	}
	seen := make(map[string]struct{}, len(idx.Include))
	for j, def := range idx.Include {
		if strings.TrimSpace(def.Collection) == "" {
			return fmt.Errorf("schema.databasePairs[%d].indexes.include[%d].collection is required", pairIdx, j)
		}
		if strings.TrimSpace(def.Name) == "" {
			return fmt.Errorf("schema.databasePairs[%d].indexes.include[%d].name is required", pairIdx, j)
		}
		if len(def.Key) == 0 {
			return fmt.Errorf("schema.databasePairs[%d].indexes.include[%d].key must contain at least one field", pairIdx, j)
		}
		for _, kf := range def.Key {
			if strings.TrimSpace(kf.Field) == "" {
				return fmt.Errorf("schema.databasePairs[%d].indexes.include[%d].key contains an empty field name", pairIdx, j)
			}
			switch v := kf.Value.(type) {
			case int:
				if v != 1 && v != -1 {
					return fmt.Errorf("schema.databasePairs[%d].indexes.include[%d].key[%q] must be 1 or -1", pairIdx, j, kf.Field)
				}
			case string:
				if strings.TrimSpace(v) == "" {
					return fmt.Errorf("schema.databasePairs[%d].indexes.include[%d].key[%q] must not be empty", pairIdx, j, kf.Field)
				}
			default:
				return fmt.Errorf("schema.databasePairs[%d].indexes.include[%d].key[%q] must be 1, -1, or a string index type", pairIdx, j, kf.Field)
			}
		}
		if def.ExpireAfterSeconds != nil && *def.ExpireAfterSeconds < 0 {
			return fmt.Errorf("schema.databasePairs[%d].indexes.include[%d].expireAfterSeconds must be >= 0", pairIdx, j)
		}
		switch def.BuildTiming {
		case IndexBuildBeforeBackfill, IndexBuildAfterBackfill, IndexBuildManual:
		default:
			return fmt.Errorf("invalid schema.databasePairs[%d].indexes.include[%d].buildTiming %q: must be %q, %q, or %q",
				pairIdx, j, def.BuildTiming, IndexBuildBeforeBackfill, IndexBuildAfterBackfill, IndexBuildManual)
		}
		idKey := def.Collection + "\x00" + def.Name
		if _, dup := seen[idKey]; dup {
			return fmt.Errorf("duplicate index %q on collection %q in schema.databasePairs[%d].indexes.include", def.Name, def.Collection, pairIdx)
		}
		seen[idKey] = struct{}{}
	}
	return nil
}

func validateTransformsV1(tr *TransformsConfigV1) error {
	if tr.DocumentID != nil {
		d := tr.DocumentID
		if d.PreserveOriginalField != "" {
			if strings.HasPrefix(d.PreserveOriginalField, "__") && strings.HasSuffix(d.PreserveOriginalField, "__") {
				return fmt.Errorf("schema.transforms.documentId.preserveOriginalField %q must not use Firestore-reserved __.*__ pattern", d.PreserveOriginalField)
			}
			return fmt.Errorf("schema.transforms.documentId.preserveOriginalField is not yet supported in this version")
		}
		switch d.OnPreserveFieldCollision {
		case "", TransformActionDLQ:
		case TransformActionFail:
			return fmt.Errorf("schema.transforms.documentId.onPreserveFieldCollision %q is not yet supported in this version; use %q", d.OnPreserveFieldCollision, TransformActionDLQ)
		default:
			return fmt.Errorf("invalid schema.transforms.documentId.onPreserveFieldCollision %q: must be %q or %q",
				d.OnPreserveFieldCollision, TransformActionDLQ, TransformActionFail)
		}
		if d.UnsupportedType != nil {
			switch d.UnsupportedType.Action {
			case TransformActionStringify:
				if d.UnsupportedType.Prefix != "" && d.UnsupportedType.Prefix != DefaultUnsupportedIDPrefix {
					return fmt.Errorf("custom schema.transforms.documentId.unsupportedType.prefix %q is not yet supported in this version; use %q",
						d.UnsupportedType.Prefix, DefaultUnsupportedIDPrefix)
				}
			case TransformActionDLQ:
			case TransformActionHashSHA256, TransformActionFail:
				return fmt.Errorf("schema.transforms.documentId.unsupportedType.action %q is not yet supported in this version; use %q or %q",
					d.UnsupportedType.Action, TransformActionStringify, TransformActionDLQ)
			default:
				return fmt.Errorf("invalid schema.transforms.documentId.unsupportedType.action %q", d.UnsupportedType.Action)
			}
		}
		if d.Oversized != nil {
			return fmt.Errorf("schema.transforms.documentId.oversized is not yet supported in this version")
		}
		if d.Reserved != nil {
			return fmt.Errorf("schema.transforms.documentId.reserved is not yet supported in this version")
		}
	}
	if tr.Fields != nil {
		f := tr.Fields
		if f.EmptyFieldName != nil {
			switch f.EmptyFieldName.Action {
			case TransformActionDrop, TransformActionDLQ:
			case TransformActionFail:
				return fmt.Errorf("schema.transforms.fields.emptyFieldName.action %q is not yet supported in this version; use %q or %q",
					f.EmptyFieldName.Action, TransformActionDrop, TransformActionDLQ)
			default:
				return fmt.Errorf("invalid schema.transforms.fields.emptyFieldName.action %q", f.EmptyFieldName.Action)
			}
		}
		if f.LongNestedFieldName != nil {
			if f.LongNestedFieldName.MaxLength < 0 {
				return fmt.Errorf("schema.transforms.fields.longNestedFieldName.maxLength must be >= 1")
			}
			if f.LongNestedFieldName.MaxLength > 0 && f.LongNestedFieldName.MaxLength != DefaultLongNestedFieldLen {
				return fmt.Errorf("custom schema.transforms.fields.longNestedFieldName.maxLength %d is not yet supported in this version; use %d",
					f.LongNestedFieldName.MaxLength, DefaultLongNestedFieldLen)
			}
			switch f.LongNestedFieldName.Action {
			case TransformActionStringifyParent, TransformActionDLQ:
			case TransformActionFail:
				return fmt.Errorf("schema.transforms.fields.longNestedFieldName.action %q is not yet supported in this version; use %q or %q",
					f.LongNestedFieldName.Action, TransformActionStringifyParent, TransformActionDLQ)
			default:
				return fmt.Errorf("invalid schema.transforms.fields.longNestedFieldName.action %q", f.LongNestedFieldName.Action)
			}
		}
	}
	return nil
}

func validateBackfillV1(bf *BackfillConfigV1) error {
	switch bf.Runner {
	case "", BackfillRunnerLocal:
	case BackfillRunnerDataflow:
		return fmt.Errorf("backfill.runner %q is not yet supported in this version; use %q", bf.Runner, BackfillRunnerLocal)
	default:
		return fmt.Errorf("invalid backfill.runner %q: must be %q", bf.Runner, BackfillRunnerLocal)
	}
	if bf.Local != nil {
		loc := bf.Local
		if loc.Workers < 0 || loc.ReadBatchSize < 0 || loc.WriteBatchSize < 0 ||
			loc.MaxReadPartitions < 0 || loc.ConcurrentCollections < 0 ||
			loc.ChannelBufferSize < 0 || loc.MaxBackfillSplits < 0 ||
			loc.MinDocsPerPartition < 0 || loc.MinDocsForParallelReads < 0 ||
			loc.SampleSize < 0 || loc.WorkersPerPartition < 0 {
			return fmt.Errorf("backfill.local numeric values must be >= 0")
		}
		switch loc.IDTypeForPartition {
		case "", "auto", "mixed", "objectid", "numeric":
		default:
			return fmt.Errorf("invalid backfill.local.idTypeForPartition %q: must be 'auto', 'mixed', 'objectid', or 'numeric'", loc.IDTypeForPartition)
		}
		if loc.RampUp != nil {
			ru := loc.RampUp
			switch ru.Strategy {
			case "", "static", "adaptive":
			default:
				return fmt.Errorf("invalid backfill.local.rampUp.strategy %q: must be 'static' or 'adaptive'", ru.Strategy)
			}
			if math.IsNaN(ru.StartQps) || math.IsInf(ru.StartQps, 0) || ru.StartQps < 0 {
				return fmt.Errorf("invalid backfill.local.rampUp.startQps: must be finite and >= 0")
			}
			if math.IsNaN(ru.MaxQps) || math.IsInf(ru.MaxQps, 0) || ru.MaxQps < 0 {
				return fmt.Errorf("invalid backfill.local.rampUp.maxQps: must be finite and >= 0")
			}
			if math.IsNaN(ru.RampRatePerMin) || math.IsInf(ru.RampRatePerMin, 0) || ru.RampRatePerMin < 0 {
				return fmt.Errorf("invalid backfill.local.rampUp.rampRatePerMin: must be finite and >= 0")
			}
			if ru.MaxQps > 0 && ru.StartQps > ru.MaxQps {
				return fmt.Errorf("invalid backfill.local.rampUp: startQps (%.1f) cannot exceed maxQps (%.1f)", ru.StartQps, ru.MaxQps)
			}
			if ru.UpdateIntervalMs < 0 || ru.WorkerDelayMs < 0 {
				return fmt.Errorf("backfill.local.rampUp interval/delay values must be >= 0")
			}
		}
	}
	return nil
}

func validateCDCV1(cdc *CDCConfigV1) error {
	if cdc.StreamPartitions < 0 || cdc.ReadBatchSize < 0 || cdc.WriteBatchSize < 0 ||
		cdc.Workers < 0 || cdc.FlushIntervalMs < 0 ||
		cdc.IncomingQueueSize < 0 || cdc.ProcessingQueueSize < 0 {
		return fmt.Errorf("cdc numeric values must be >= 0")
	}
	switch cdc.FullDocumentMode {
	case "", FullDocumentModeUpdateLookup, FullDocumentModeWhenAvailable, FullDocumentModeRequired, FullDocumentModeDefault:
	default:
		return fmt.Errorf("invalid cdc.fullDocumentMode %q: must be %q, %q, %q, or %q",
			cdc.FullDocumentMode, FullDocumentModeUpdateLookup, FullDocumentModeWhenAvailable, FullDocumentModeRequired, FullDocumentModeDefault)
	}
	if cdc.Checkpoint != nil {
		if cdc.Checkpoint.SaveThreshold < 0 || cdc.Checkpoint.IntervalMinutes < 0 {
			return fmt.Errorf("cdc.checkpoint values must be >= 0")
		}
	}
	return nil
}

func resolveEndpointConnectionString(configDir string, pairIdx int, role, rawURI, uriFile string) (string, error) {
	if strings.TrimSpace(rawURI) != "" {
		return strings.TrimSpace(rawURI), nil
	}
	resolvedPath := strings.TrimSpace(uriFile)
	if !filepath.IsAbs(resolvedPath) && configDir != "" {
		resolvedPath = filepath.Join(configDir, resolvedPath)
	}
	f, err := os.Open(resolvedPath)
	if err != nil {
		return "", fmt.Errorf("read schema.databasePairs[%d].%s.connectionStringFile %q: %w", pairIdx, role, uriFile, err)
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return "", fmt.Errorf("stat schema.databasePairs[%d].%s.connectionStringFile %q: %w", pairIdx, role, uriFile, err)
	}
	if info.IsDir() {
		return "", fmt.Errorf("schema.databasePairs[%d].%s.connectionStringFile %q is a directory", pairIdx, role, uriFile)
	}
	raw, err := io.ReadAll(io.LimitReader(f, maxConnectionStringFileBytes+1))
	if err != nil {
		return "", fmt.Errorf("read schema.databasePairs[%d].%s.connectionStringFile %q: %w", pairIdx, role, uriFile, err)
	}
	if len(raw) > maxConnectionStringFileBytes {
		return "", fmt.Errorf("schema.databasePairs[%d].%s.connectionStringFile %q exceeds %d bytes", pairIdx, role, uriFile, maxConnectionStringFileBytes)
	}
	uri := strings.TrimSpace(string(raw))
	if uri == "" {
		return "", fmt.Errorf("schema.databasePairs[%d].%s.connectionStringFile %q is empty", pairIdx, role, uriFile)
	}
	if strings.ContainsAny(uri, "\r\n") {
		return "", fmt.Errorf("schema.databasePairs[%d].%s.connectionStringFile %q must contain a single-line URI", pairIdx, role, uriFile)
	}
	return uri, nil
}

func translateV1ToRuntimeConfig(v1 *ConfigV1, configDir string) (*Config, error) {
	stateDir := strings.TrimSpace(v1.Schema.StateDir)
	if stateDir == "" {
		stateDir = DefaultStateDir
	}

	cfg := &Config{
		SchemaVersion:          SchemaVersionV1,
		StateDir:               stateDir,
		AllowInsecureTransport: v1.AllowInsecureTransport,
		IndexConcurrency:       1,
	}

	cfg.DatabasePairs = make([]DatabasePair, 0, len(v1.Schema.DatabasePairs))
	for i, pair := range v1.Schema.DatabasePairs {
		srcURI, err := resolveEndpointConnectionString(configDir, i, "source", pair.Source.ConnectionString, pair.Source.ConnectionStringFile)
		if err != nil {
			return nil, err
		}
		dstURI, err := resolveEndpointConnectionString(configDir, i, "target", pair.Target.ConnectionString, pair.Target.ConnectionStringFile)
		if err != nil {
			return nil, err
		}

		onDup := pair.Target.OnDuplicate
		if onDup == "" {
			onDup = OnDuplicateUpsert
		}

		target := TargetConfig{
			ConnectionString: dstURI,
			Database:         pair.Target.Database,
			UpsertMode:       onDup == OnDuplicateUpsert,
			OnDuplicate:      onDup,
		}

		if pair.Collections != nil {
			excludedSet := make(map[string]struct{}, len(pair.Collections.Exclude))
			for _, ex := range pair.Collections.Exclude {
				excludedSet[ex] = struct{}{}
			}
			if len(pair.Collections.Include) > 0 {
				colls := make([]CollectionConfig, 0, len(pair.Collections.Include))
				seen := make(map[string]struct{}, len(pair.Collections.Include))
				for _, inc := range pair.Collections.Include {
					if _, isExcl := excludedSet[inc]; isExcl {
						continue
					}
					if _, dup := seen[inc]; dup {
						continue
					}
					seen[inc] = struct{}{}
					dstName := inc
					if r, ok := pair.Collections.Rename[inc]; ok && r != "" {
						dstName = r
					}
					colls = append(colls, CollectionConfig{
						SourceCollection: inc,
						TargetCollection: dstName,
						UpsertMode:       target.UpsertMode,
					})
				}
				target.Collections = colls
			} else {
				if len(pair.Collections.Exclude) > 0 {
					target.ExcludeCollections = slices.Clone(pair.Collections.Exclude)
				}
				if len(pair.Collections.Rename) > 0 {
					target.RenameCollections = make(map[string]string, len(pair.Collections.Rename))
					for k, v := range pair.Collections.Rename {
						if _, isExcl := excludedSet[k]; !isExcl {
							target.RenameCollections[k] = v
						}
					}
				}
			}
		}

		if pair.Indexes != nil {
			target.SyncAllIndexes = pair.Indexes.SyncAll
			if len(pair.Indexes.Include) > 0 {
				beforeByColl := make(map[string][]string)
				afterByColl := make(map[string][]string)
				for _, def := range pair.Indexes.Include {
					switch def.BuildTiming {
					case IndexBuildBeforeBackfill:
						beforeByColl[def.Collection] = append(beforeByColl[def.Collection], def.Name)
					case IndexBuildAfterBackfill:
						afterByColl[def.Collection] = append(afterByColl[def.Collection], def.Name)
					case IndexBuildManual:
						// Manual indexes are never auto-created during migration.
					}
				}
				target.Indexes = sortedIndexSyncConfigs(beforeByColl)
				target.AfterBackfillIndexes = sortedIndexSyncConfigs(afterByColl)
			}
		}

		cfg.DatabasePairs = append(cfg.DatabasePairs, DatabasePair{
			Source: SourceConfig{
				ConnectionString:  srcURI,
				Database:          pair.Source.Database,
				ReplicationMethod: "changestream",
			},
			Target: target,
		})
	}

	// Immutable transforms -> runtime flags.
	// Default documentId.unsupportedType matches legacy auto-remediation ("stringify" -> true),
	// whereas explicit "dlq"/"fail" maps to false (preserving the user's choice).
	convertInvalidIds := true
	if v1.Schema.Transforms != nil {
		if v1.Schema.Transforms.DocumentID != nil && v1.Schema.Transforms.DocumentID.UnsupportedType != nil {
			act := v1.Schema.Transforms.DocumentID.UnsupportedType.Action
			convertInvalidIds = act == TransformActionStringify || act == TransformActionHashSHA256
		}
		if v1.Schema.Transforms.Fields != nil {
			if v1.Schema.Transforms.Fields.EmptyFieldName != nil {
				cfg.DropEmptyFieldNames = v1.Schema.Transforms.Fields.EmptyFieldName.Action == TransformActionDrop
			}
			if v1.Schema.Transforms.Fields.LongNestedFieldName != nil {
				cfg.ConvertLongFieldNamesInNestedDocs = v1.Schema.Transforms.Fields.LongNestedFieldName.Action == TransformActionStringifyParent
			}
		}
	}
	cfg.RetryConfig.ConvertInvalidIds = convertInvalidIds

	// Runtime blocks.
	if v1.Indexes != nil && v1.Indexes.Concurrency > 0 {
		cfg.IndexConcurrency = v1.Indexes.Concurrency
	}
	if v1.Backfill != nil && v1.Backfill.Local != nil {
		loc := v1.Backfill.Local
		cfg.InitialMigrationWorkers = loc.Workers
		cfg.InitialReadBatchSize = loc.ReadBatchSize
		cfg.InitialWriteBatchSize = loc.WriteBatchSize
		cfg.MaxReadPartitions = loc.MaxReadPartitions
		cfg.IDTypeForPartition = loc.IDTypeForPartition
		cfg.ConcurrentCollections = loc.ConcurrentCollections
		cfg.InitialChannelBufferSize = loc.ChannelBufferSize
		if loc.ParallelReadsEnabled != nil {
			cfg.ParallelReadsEnabled = *loc.ParallelReadsEnabled
		}
		cfg.MaxBackfillSplits = loc.MaxBackfillSplits
		cfg.MinDocsPerPartition = loc.MinDocsPerPartition
		cfg.MinDocsForParallelReads = loc.MinDocsForParallelReads
		cfg.SampleSize = loc.SampleSize
		cfg.WorkersPerPartition = loc.WorkersPerPartition
		if loc.RampUp != nil {
			cfg.BackfillRampUp = BackfillRampUpConfig{
				Enabled:             loc.RampUp.Enabled,
				Strategy:            loc.RampUp.Strategy,
				StartQps:            loc.RampUp.StartQps,
				MaxQps:              loc.RampUp.MaxQps,
				RampRatePerMin:      loc.RampUp.RampRatePerMin,
				UpdateIntervalMs:    loc.RampUp.UpdateIntervalMs,
				UseStaggeredWorkers: loc.RampUp.UseStaggeredWorkers,
				WorkerDelayMs:       loc.RampUp.WorkerDelayMs,
			}
		}
	}
	if v1.CDC != nil {
		cfg.IncrementalStreamPartitions = v1.CDC.StreamPartitions
		cfg.IncrementalReadBatchSize = v1.CDC.ReadBatchSize
		cfg.IncrementalWriteBatchSize = v1.CDC.WriteBatchSize
		cfg.IncrementalWorkerCount = v1.CDC.Workers
		cfg.FlushIntervalMs = v1.CDC.FlushIntervalMs
		cfg.ForceOrderedOperations = v1.CDC.ForceOrderedOperations
		cfg.GroupOpsByDistinctId = v1.CDC.GroupOpsByDistinctId
		cfg.FullDocumentMode = v1.CDC.FullDocumentMode
		cfg.IncrementalIncomingQueueSize = v1.CDC.IncomingQueueSize
		cfg.IncrementalProcessingQueueSize = v1.CDC.ProcessingQueueSize
		if v1.CDC.Checkpoint != nil {
			cfg.SaveThreshold = v1.CDC.Checkpoint.SaveThreshold
			cfg.CheckpointIntervalMinutes = v1.CDC.Checkpoint.IntervalMinutes
		}
	}
	if v1.Retry != nil {
		cfg.RetryConfig.MaxRetries = v1.Retry.MaxRetries
		cfg.RetryConfig.BaseDelayMs = v1.Retry.BaseDelayMs
		cfg.RetryConfig.MaxDelayMs = v1.Retry.MaxDelayMs
		if v1.Retry.EnableBatchSplitting != nil {
			cfg.RetryConfig.EnableBatchSplitting = *v1.Retry.EnableBatchSplitting
		}
		cfg.RetryConfig.MinBatchSize = v1.Retry.MinBatchSize
	}
	if v1.TargetPool != nil {
		cfg.TargetMinPoolSize = v1.TargetPool.MinSize
		cfg.TargetMaxPoolSize = v1.TargetPool.MaxSize
		cfg.TargetMaxConnIdleSeconds = v1.TargetPool.MaxConnIdleSeconds
	}
	if v1.Logging != nil {
		cfg.Logging = *v1.Logging
		cfg.StatsIntervalMinutes = v1.Logging.StatsIntervalMinutes
	}
	if v1.Verify != nil {
		cfg.Verify = *v1.Verify
	}
	if v1.Telemetry != nil {
		cfg.Telemetry = *v1.Telemetry
	}

	if err := validateConfig(cfg); err != nil {
		return nil, err
	}
	applyRuntimeDefaults(cfg, false)
	return cfg, nil
}

// MarshalConfigV1YAML serializes cfg as 2-space-indented YAML.
func MarshalConfigV1YAML(cfg *ConfigV1) ([]byte, error) {
	if cfg == nil {
		return nil, fmt.Errorf("config must not be nil")
	}
	var buf bytes.Buffer
	enc := yaml.NewEncoder(&buf)
	enc.SetIndent(2)
	if err := enc.Encode(cfg); err != nil {
		_ = enc.Close()
		return nil, fmt.Errorf("marshal schemaVersion 1 YAML: %w", err)
	}
	if err := enc.Close(); err != nil {
		return nil, fmt.Errorf("close YAML encoder: %w", err)
	}
	return buf.Bytes(), nil
}

// MarshalConfigV1JSON serializes cfg as 2-space-indented JSON without HTML escaping.
func MarshalConfigV1JSON(cfg *ConfigV1) ([]byte, error) {
	if cfg == nil {
		return nil, fmt.Errorf("config must not be nil")
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(cfg); err != nil {
		return nil, fmt.Errorf("marshal schemaVersion 1 JSON: %w", err)
	}
	return buf.Bytes(), nil
}

func sortedIndexSyncConfigs(byColl map[string][]string) []IndexSyncConfig {
	if len(byColl) == 0 {
		return nil
	}
	colls := make([]string, 0, len(byColl))
	for c := range byColl {
		colls = append(colls, c)
	}
	sort.Strings(colls)
	out := make([]IndexSyncConfig, 0, len(colls))
	for _, c := range colls {
		out = append(out, IndexSyncConfig{
			SourceCollection: c,
			IndexNames:       byColl[c],
		})
	}
	return out
}

func clonePtr[T any](p *T) *T {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneIndexSyncSlice(in []IndexSyncConfig) []IndexSyncConfig {
	if in == nil {
		return nil
	}
	out := make([]IndexSyncConfig, len(in))
	for i, idx := range in {
		out[i] = IndexSyncConfig{
			SourceCollection: idx.SourceCollection,
			IndexNames:       slices.Clone(idx.IndexNames),
		}
	}
	return out
}

// Clone returns a deep copy of DatabasePair so callers can mutate slices or maps
// without aliasing the original configuration.
func (p DatabasePair) Clone() DatabasePair {
	cp := p
	cp.Target.Collections = slices.Clone(p.Target.Collections)
	cp.Target.ExcludeCollections = slices.Clone(p.Target.ExcludeCollections)
	cp.Target.RenameCollections = maps.Clone(p.Target.RenameCollections)
	cp.Target.Indexes = cloneIndexSyncSlice(p.Target.Indexes)
	cp.Target.AfterBackfillIndexes = cloneIndexSyncSlice(p.Target.AfterBackfillIndexes)
	return cp
}

// Clone returns a deep copy of ConfigV1 so callers can mutate it without aliasing.
func (c *ConfigV1) Clone() *ConfigV1 {
	if c == nil {
		return nil
	}
	cp := *c
	if c.Schema.DatabasePairs != nil {
		cp.Schema.DatabasePairs = make([]DatabasePairV1, len(c.Schema.DatabasePairs))
		for i, p := range c.Schema.DatabasePairs {
			pc := p
			if p.Collections != nil {
				pc.Collections = &CollectionsConfigV1{
					Include: slices.Clone(p.Collections.Include),
					Exclude: slices.Clone(p.Collections.Exclude),
					Rename:  maps.Clone(p.Collections.Rename),
				}
			}
			if p.Indexes != nil {
				ic := &IndexesSchemaConfigV1{SyncAll: p.Indexes.SyncAll}
				if p.Indexes.Include != nil {
					ic.Include = make([]IndexDefinitionV1, len(p.Indexes.Include))
					for j, def := range p.Indexes.Include {
						dc := def
						dc.Key = slices.Clone(def.Key)
						dc.ExpireAfterSeconds = clonePtr(def.ExpireAfterSeconds)
						ic.Include[j] = dc
					}
				}
				pc.Indexes = ic
			}
			cp.Schema.DatabasePairs[i] = pc
		}
	}
	if c.Schema.Transforms != nil {
		tc := &TransformsConfigV1{}
		if d := clonePtr(c.Schema.Transforms.DocumentID); d != nil {
			d.UnsupportedType = clonePtr(d.UnsupportedType)
			d.Oversized = clonePtr(d.Oversized)
			d.Reserved = clonePtr(d.Reserved)
			tc.DocumentID = d
		}
		if f := clonePtr(c.Schema.Transforms.Fields); f != nil {
			f.EmptyFieldName = clonePtr(f.EmptyFieldName)
			f.LongNestedFieldName = clonePtr(f.LongNestedFieldName)
			tc.Fields = f
		}
		cp.Schema.Transforms = tc
	}
	cp.Indexes = clonePtr(c.Indexes)
	if bf := clonePtr(c.Backfill); bf != nil {
		if loc := clonePtr(bf.Local); loc != nil {
			loc.ParallelReadsEnabled = clonePtr(loc.ParallelReadsEnabled)
			loc.RampUp = clonePtr(loc.RampUp)
			bf.Local = loc
		}
		cp.Backfill = bf
	}
	if cdc := clonePtr(c.CDC); cdc != nil {
		cdc.Checkpoint = clonePtr(cdc.Checkpoint)
		cp.CDC = cdc
	}
	if r := clonePtr(c.Retry); r != nil {
		r.EnableBatchSplitting = clonePtr(r.EnableBatchSplitting)
		cp.Retry = r
	}
	cp.TargetPool = clonePtr(c.TargetPool)
	cp.Logging = clonePtr(c.Logging)
	cp.Verify = clonePtr(c.Verify)
	cp.Telemetry = clonePtr(c.Telemetry)
	return &cp
}

// Sanitized returns a deep copy of ConfigV1 with any inline connectionString credentials masked.
func (c *ConfigV1) Sanitized() *ConfigV1 {
	cp := c.Clone()
	if cp == nil {
		return nil
	}
	for i := range cp.Schema.DatabasePairs {
		if cp.Schema.DatabasePairs[i].Source.ConnectionString != "" {
			cp.Schema.DatabasePairs[i].Source.ConnectionString = SanitizeConnectionString(cp.Schema.DatabasePairs[i].Source.ConnectionString)
		}
		if cp.Schema.DatabasePairs[i].Target.ConnectionString != "" {
			cp.Schema.DatabasePairs[i].Target.ConnectionString = SanitizeConnectionString(cp.Schema.DatabasePairs[i].Target.ConnectionString)
		}
	}
	return cp
}

// applyRuntimeDefaults populates unset runtime defaults on Config.
// When forceConvertInvalidIdsTrue is true (legacy unversioned JSON), false ConvertInvalidIds
// is promoted to true to preserve legacy behavior; schemaVersion 1 passes false so explicit
// "dlq"/"fail" transform policies are respected.
func applyRuntimeDefaults(cfg *Config, forceConvertInvalidIdsTrue bool) {
	if cfg.SaveThreshold <= 0 {
		cfg.SaveThreshold = 100
	}
	if cfg.CheckpointIntervalMinutes <= 0 {
		cfg.CheckpointIntervalMinutes = 5
	}
	if cfg.IncrementalReadBatchSize <= 0 {
		cfg.IncrementalReadBatchSize = 8192
	}
	if cfg.IncrementalStreamPartitions <= 0 {
		cfg.IncrementalStreamPartitions = 1
	}
	if cfg.IncrementalWriteBatchSize <= 0 {
		cfg.IncrementalWriteBatchSize = 128
	}
	if cfg.IncrementalWorkerCount <= 0 {
		cfg.IncrementalWorkerCount = runtime.NumCPU()
	}
	if cfg.IncrementalIncomingQueueSize <= 0 {
		cfg.IncrementalIncomingQueueSize = 8192
	}
	if cfg.IncrementalProcessingQueueSize <= 0 {
		cfg.IncrementalProcessingQueueSize = 4096
	}
	if cfg.StatsIntervalMinutes <= 0 {
		cfg.StatsIntervalMinutes = 5
	}
	if cfg.FlushIntervalMs <= 0 {
		cfg.FlushIntervalMs = 500
	}
	if cfg.TargetMinPoolSize <= 0 {
		cfg.TargetMinPoolSize = 128
	}
	if cfg.TargetMaxPoolSize <= 0 {
		cfg.TargetMaxPoolSize = 256
	}
	if cfg.TargetMaxPoolSize < cfg.TargetMinPoolSize {
		cfg.TargetMaxPoolSize = cfg.TargetMinPoolSize
	}
	if cfg.InitialReadBatchSize <= 0 {
		cfg.InitialReadBatchSize = 8192
	}
	if cfg.InitialWriteBatchSize <= 0 {
		cfg.InitialWriteBatchSize = 128
	}
	if cfg.InitialChannelBufferSize <= 0 {
		cfg.InitialChannelBufferSize = 10
	}
	if cfg.InitialMigrationWorkers <= 0 {
		cfg.InitialMigrationWorkers = 5
	}
	if cfg.ConcurrentCollections <= 0 {
		cfg.ConcurrentCollections = 4
	}
	if cfg.MaxReadPartitions <= 0 {
		cfg.MaxReadPartitions = 8
	}
	if cfg.MaxBackfillSplits <= 0 {
		cfg.MaxBackfillSplits = cfg.MaxReadPartitions * 16
	}
	if cfg.MinDocsPerPartition <= 0 {
		cfg.MinDocsPerPartition = 10000
	}
	if cfg.MinDocsForParallelReads <= 0 {
		cfg.MinDocsForParallelReads = 50000
	}
	if cfg.SampleSize <= 0 {
		cfg.SampleSize = 1000
	}
	if cfg.WorkersPerPartition <= 0 {
		cfg.WorkersPerPartition = 3
	}
	if cfg.IDTypeForPartition == "" {
		cfg.IDTypeForPartition = "auto"
	}
	if cfg.RetryConfig.MaxRetries <= 0 {
		cfg.RetryConfig.MaxRetries = 5
	}
	if cfg.RetryConfig.BaseDelayMs <= 0 {
		cfg.RetryConfig.BaseDelayMs = 100
	}
	if cfg.RetryConfig.MaxDelayMs <= 0 {
		cfg.RetryConfig.MaxDelayMs = 5000
	}
	if cfg.RetryConfig.MinBatchSize <= 0 {
		cfg.RetryConfig.MinBatchSize = 10
	}
	if forceConvertInvalidIdsTrue && !cfg.RetryConfig.ConvertInvalidIds {
		cfg.RetryConfig.ConvertInvalidIds = true
	}
	if cfg.BackfillRampUp.RampRatePerMin <= 0 {
		cfg.BackfillRampUp.RampRatePerMin = 10000.0
	}
	if cfg.BackfillRampUp.UpdateIntervalMs <= 0 {
		cfg.BackfillRampUp.UpdateIntervalMs = 1000
	}
	if cfg.BackfillRampUp.Strategy == "" {
		cfg.BackfillRampUp.Strategy = "static"
	}
	if cfg.FullDocumentMode == "" {
		cfg.FullDocumentMode = FullDocumentModeUpdateLookup
	}
}
