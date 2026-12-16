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
	"os"
	"path/filepath"
	"strings"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/telemetry"
)

// DefaultConfigPath is the default configuration file path used when none is specified.
const DefaultConfigPath = "mongodb_replication_config.json"

// Supported change stream full document modes for Config.FullDocumentMode.
const (
	FullDocumentModeUpdateLookup  = "updateLookup"
	FullDocumentModeWhenAvailable = "whenAvailable"
	FullDocumentModeRequired      = "required"
	FullDocumentModeDefault       = "default"
)

// Config represents the main configuration structure
type Config struct {
	DatabasePairs             []DatabasePair `json:"databasePairs"`
	SaveThreshold             int            `json:"saveThreshold"`             // Number of processed events before saving a resume token checkpoint
	CheckpointIntervalMinutes int            `json:"checkpointIntervalMinutes"` // Checkpoint interval in minutes
	ForceOrderedOperations    bool           `json:"forceOrderedOperations"`    // Force ordered operations for all types
	FlushIntervalMs           int            `json:"flushIntervalMs"`           // Flush interval in milliseconds
	TargetMaxConnIdleSeconds  int            `json:"targetMaxConnIdleSeconds"`  // Maximum connection idle time for target in seconds
	TargetMinPoolSize         int            `json:"targetMinPoolSize"`         // Minimum connection pool size for target
	TargetMaxPoolSize         int            `json:"targetMaxPoolSize"`         // Maximum connection pool size for target
	IndexConcurrency          int            `json:"indexConcurrency"`          // Max concurrent async index builds (default 1 for Firestore)

	// Parameters for initial migration
	InitialReadBatchSize     int `json:"initialReadBatchSize"`     // Number of documents to read in a batch during initial migration
	InitialWriteBatchSize    int `json:"initialWriteBatchSize"`    // Number of documents to write in a batch during initial migration
	InitialChannelBufferSize int `json:"initialChannelBufferSize"` // Size of channel buffer for batches during initial migration
	InitialMigrationWorkers  int `json:"initialMigrationWorkers"`  // Number of worker goroutines for batch processing
	ConcurrentCollections    int `json:"concurrentCollections"`    // Number of collections to process concurrently

	// Parameters for incremental replication
	IncrementalReadBatchSize       int  `json:"incrementalReadBatchSize"`       // Number of change events to read at once
	IncrementalStreamPartitions    int  `json:"incrementalStreamPartitions"`    // Number of parallel change stream partitions
	IncrementalWriteBatchSize      int  `json:"incrementalWriteBatchSize"`      // Maximum size of operation groups
	IncrementalWorkerCount         int  `json:"incrementalWorkerCount"`         // Number of worker goroutines
	StatsIntervalMinutes           int  `json:"statsIntervalMinutes"`           // Interval for reporting change stream statistics in minutes
	GroupOpsByDistinctId           bool `json:"groupOpsByDistinctId"`           // Enable key-collision grouping instead of optype grouping
	IncrementalIncomingQueueSize   int  `json:"incrementalIncomingQueueSize"`   // Buffer size of workers' raw events queue
	IncrementalProcessingQueueSize int  `json:"incrementalProcessingQueueSize"` // Buffer size of workers' writing batches queue

	// Parallel read configuration for large collections
	ParallelReadsEnabled    bool   `json:"parallelReadsEnabled"`    // Enable parallel reads for large collections
	MaxReadPartitions       int    `json:"maxReadPartitions"`       // Maximum number of concurrent reader cursors for parallel reads
	MaxBackfillSplits       int    `json:"maxBackfillSplits"`       // Maximum number of fine-grained range splits for work-stealing backfill (defaults to maxReadPartitions * 16)
	MinDocsPerPartition     int    `json:"minDocsPerPartition"`     // Minimum number of documents per partition
	MinDocsForParallelReads int    `json:"minDocsForParallelReads"` // Minimum collection size for parallel reads
	SampleSize              int    `json:"sampleSize"`              // Number of documents to sample for partitioning
	WorkersPerPartition     int    `json:"workersPerPartition"`     // Number of worker goroutines per active reader cursor
	IDTypeForPartition      string `json:"idTypeForPartition"`      // Legacy/diagnostic ID hint ("auto", "mixed", "objectid", or "numeric"); parallel backfill auto-isolates discovered BSON _id types

	// Write ramp-up configuration for initial migration
	BackfillRampUp BackfillRampUpConfig `json:"backfillRampUp"`

	// Retry configuration
	RetryConfig RetryConfig `json:"retryConfig"` // Configuration for retry mechanisms

	// Drop empty field names (defaults to false)
	DropEmptyFieldNames bool `json:"dropEmptyFieldNames"`

	// Convert long field names in nested documents (defaults to false)
	ConvertLongFieldNamesInNestedDocs bool `json:"convertLongFieldNamesInNestedDocs"`

	// Change stream full document mode: "updateLookup" (default), "whenAvailable", "required", or "default"
	FullDocumentMode string `json:"fullDocumentMode,omitempty"`

	// Optional HTTP and JSON file telemetry configuration
	Telemetry TelemetryConfig `json:"telemetry"`

	// Explicit opt-in required to allow plaintext or weakened-TLS database URIs
	AllowInsecureTransport bool `json:"allowInsecureTransport,omitempty"`

	// Runtime metadata populated exclusively when loaded from a schemaVersion 1 YAML/JSON config.
	// Tagged json:"-" so legacy unversioned JSON decoding (DisallowUnknownFields) remains invariant.
	SchemaVersion int             `json:"-"`
	StateDir      string          `json:"-"`
	Logging       LoggingConfigV1 `json:"-"`
	Verify        VerifyConfigV1  `json:"-"`
}

// TelemetryConfig represents optional HTTP and JSON file telemetry settings.
type TelemetryConfig struct {
	HTTPAddr         string `yaml:"httpAddr,omitempty" json:"httpAddr"`
	AllowNonLoopback bool   `yaml:"allowNonLoopback,omitempty" json:"allowNonLoopback"`
	MetricsFile      string `yaml:"metricsFile,omitempty" json:"metricsFile"`
}

// Validate checks the telemetry listen address and metrics file path.
func (c TelemetryConfig) Validate() error {
	if c.HTTPAddr != "" {
		if err := telemetry.ValidateListenAddr(c.HTTPAddr, c.AllowNonLoopback); err != nil {
			return fmt.Errorf("invalid telemetry.httpAddr: %w", err)
		}
	}
	if c.MetricsFile != "" && strings.TrimSpace(c.MetricsFile) == "" {
		return fmt.Errorf("invalid telemetry.metricsFile: path must not be whitespace-only")
	}
	return nil
}

// BackfillRampUpConfig represents write ramp-up configuration for initial backfill
type BackfillRampUpConfig struct {
	Enabled             bool    `json:"enabled"`
	Strategy            string  `json:"strategy"` // "static" or "adaptive"
	StartQps            float64 `json:"startQps"`
	MaxQps              float64 `json:"-"` // Populated from schemaVersion 1 backfill.local.rampUp.maxQps (0 = uncapped)
	RampRatePerMin      float64 `json:"rampRatePerMin"`
	UpdateIntervalMs    int     `json:"updateIntervalMs"`
	UseStaggeredWorkers bool    `json:"useStaggeredWorkers"`
	WorkerDelayMs       int     `json:"workerDelayMs"`
}

// RetryConfig represents retry configuration
type RetryConfig struct {
	MaxRetries           int  `json:"maxRetries"`           // Maximum number of retries
	BaseDelayMs          int  `json:"baseDelayMs"`          // Base delay in milliseconds
	MaxDelayMs           int  `json:"maxDelayMs"`           // Maximum delay in milliseconds
	EnableBatchSplitting bool `json:"enableBatchSplitting"` // Enable batch splitting for contention errors
	MinBatchSize         int  `json:"minBatchSize"`         // Minimum batch size for splitting
	ConvertInvalidIds    bool `json:"convertInvalidIds"`    // Convert invalid _id types to string
}

// DatabasePair represents a source and target database pair
type DatabasePair struct {
	Source SourceConfig `json:"source"`
	Target TargetConfig `json:"target"`
}

// SourceConfig represents the source MongoDB configuration
type SourceConfig struct {
	ConnectionString  string `json:"connectionString"`
	Database          string `json:"database"`
	ReplicationMethod string `json:"replicationMethod,omitempty"` // "changestream" (default when omitted)
}

// TargetConfig represents the target MongoDB configuration
type TargetConfig struct {
	ConnectionString     string             `json:"connectionString"`
	Database             string             `json:"database"`
	Collections          []CollectionConfig `json:"collections,omitempty"`
	SyncAllIndexes       bool               `json:"syncAllIndexes,omitempty"` // Sync all indexes (excluding _id_) from source
	IndexOnly            bool               `json:"indexOnly,omitempty"`      // Only sync indexes, skip data migration
	UpsertMode           bool               `json:"upsertMode,omitempty"`     // Use upsert by default for all collections in this database target
	Indexes              []IndexSyncConfig  `json:"indexes,omitempty"`
	AfterBackfillIndexes []IndexSyncConfig  `json:"-"` // Populated from schemaVersion 1 indexes.include[] with buildTiming: afterBackfill
	OnDuplicate          string             `json:"-"` // Populated from schemaVersion 1 target.onDuplicate ("upsert")
	ExcludeCollections   []string           `json:"-"` // Populated from schemaVersion 1 collections.exclude
	RenameCollections    map[string]string  `json:"-"` // Populated from schemaVersion 1 collections.rename
}

// CollectionConfig represents a collection mapping
type CollectionConfig struct {
	SourceCollection string `json:"sourceCollection"`
	TargetCollection string `json:"targetCollection"`
	UpsertMode       bool   `json:"upsertMode,omitempty"` // Use upsert by default instead of insert
}

// IndexSyncConfig represents index sync configuration for a collection
type IndexSyncConfig struct {
	SourceCollection string   `json:"sourceCollection"`
	IndexNames       []string `json:"indexNames"`
}

// LoadOptions holds CLI-supplied overrides applied before config validation.
type LoadOptions struct {
	AllowInsecureTransport *bool
}

// LoadConfig loads the configuration from a file
func LoadConfig(configPath string) (*Config, error) {
	return LoadConfigWithOptions(configPath, LoadOptions{})
}

// LoadConfigWithOptions loads the configuration from a file (supporting both
// schemaVersion 1 YAML/JSON and legacy unversioned JSON), applies opts, and validates it.
func LoadConfigWithOptions(configPath string, opts LoadOptions) (*Config, error) {
	// Set default config path if not provided
	if configPath == "" {
		configPath = DefaultConfigPath
	}

	// Read the config file
	data, err := os.ReadFile(configPath)
	if err != nil {
		return nil, fmt.Errorf("error reading config file: %w", err)
	}

	ver, isJSON, trimmed, err := peekSchemaVersion(data)
	if err != nil {
		return nil, err
	}

	if ver != nil {
		if *ver != SchemaVersionV1 {
			return nil, fmt.Errorf("unsupported schemaVersion %d (this binary supports legacy unversioned JSON or schemaVersion %d)", *ver, SchemaVersionV1)
		}
		v1Cfg, err := parseConfigV1AfterPeek(trimmed, isJSON, opts)
		if err != nil {
			return nil, err
		}
		return translateV1ToRuntimeConfig(v1Cfg, filepath.Dir(configPath))
	}

	if !isJSON {
		return nil, fmt.Errorf("config file %q is missing required schemaVersion (set schemaVersion: %d for YAML configs, or provide a legacy unversioned JSON config)", configPath, SchemaVersionV1)
	}

	// Legacy unversioned JSON config: parse strictly (fail on unrecognized fields)
	var config Config
	decoder := json.NewDecoder(bytes.NewReader(bytes.TrimPrefix(data, []byte{0xEF, 0xBB, 0xBF})))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&config); err != nil {
		return nil, fmt.Errorf("error parsing config file (unrecognized configuration fields present): %w", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("error parsing config file: %w", err)
	} else if err == nil {
		return nil, fmt.Errorf("error parsing config file: unexpected trailing JSON value")
	}

	if opts.AllowInsecureTransport != nil {
		config.AllowInsecureTransport = *opts.AllowInsecureTransport
	}

	// Validate the config
	if err := validateConfig(&config); err != nil {
		return nil, err
	}

	applyRuntimeDefaults(&config, true)
	return &config, nil
}

// validateConfig validates the configuration
func validateConfig(config *Config) error {
	if len(config.DatabasePairs) == 0 {
		return fmt.Errorf("no database pairs specified in config")
	}

	for i, pair := range config.DatabasePairs {
		// Validate source config
		if pair.Source.ConnectionString == "" {
			return fmt.Errorf("source connection string is required for database pair %d", i)
		}
		if pair.Source.Database == "" {
			return fmt.Errorf("source database name is required for database pair %d", i)
		}
		switch pair.Source.ReplicationMethod {
		case "", "changestream":
		default:
			return fmt.Errorf("invalid replicationMethod %q for database pair %d: must be \"changestream\"", pair.Source.ReplicationMethod, i)
		}

		// Validate target config
		if pair.Target.ConnectionString == "" {
			return fmt.Errorf("target connection string is required for database pair %d", i)
		}
		if pair.Target.Database == "" {
			return fmt.Errorf("target database name is required for database pair %d", i)
		}

		// Validate collection configs if provided
		for j, coll := range pair.Target.Collections {
			if coll.SourceCollection == "" {
				return fmt.Errorf("source collection name is required for collection mapping at index %d in database pair %d", j, i)
			}
			if coll.TargetCollection == "" {
				return fmt.Errorf("target collection name is required for collection mapping at index %d in database pair %d", j, i)
			}
		}
	}

	if config.IDTypeForPartition != "" && config.IDTypeForPartition != "auto" && config.IDTypeForPartition != "mixed" && config.IDTypeForPartition != "objectid" && config.IDTypeForPartition != "numeric" {
		return fmt.Errorf("invalid idTypeForPartition: %s. Must be 'auto', 'mixed', 'objectid', or 'numeric'", config.IDTypeForPartition)
	}

	if config.MaxBackfillSplits < 0 {
		return fmt.Errorf("invalid maxBackfillSplits: %d. Must be >= 0", config.MaxBackfillSplits)
	}

	if err := config.Telemetry.Validate(); err != nil {
		return err
	}

	if err := config.ValidateTransportSecurity(); err != nil {
		return err
	}

	return nil
}

// GetMaxWorkersForLive returns the maximum concurrent workers based on the operation mode.
// It considers initial migration workers for 'backfill-and-cdc' mode,
// and uses strictly the incremental worker count for 'cdc-only' mode.
func (c *Config) GetMaxWorkersForLive(mode Mode) int {
	maxWorkers := c.IncrementalWorkerCount
	if mode != ModeCDCOnly {
		maxWorkers = max(maxWorkers, c.ConcurrentCollections*c.InitialMigrationWorkers)
	}
	return maxWorkers
}
