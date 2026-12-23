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
	"fmt"
	"os"
	"runtime"
	"strings"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/state"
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
	StateDir                  string         `json:"stateDir,omitempty"`        // Directory for runtime state files (relative to working directory; defaults to ".firesync")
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

	// Optional verification configuration (-mode=verify)
	Verify VerifyConfig `json:"verify,omitzero"`
}

// Supported values for VerifyConfig.OnUnresolvedDLQ.
const (
	VerifyOnUnresolvedDLQExcludeAndWarn = "exclude_and_warn"
	VerifyOnUnresolvedDLQFail           = "fail"
)

// VerifyConfig holds tuning settings for FireSync's verification mode (-mode=verify).
// Zero values defer to the verifier package's defaults.
type VerifyConfig struct {
	Workers                    int    `json:"workers,omitempty"`                    // Number of concurrent workers verifying partitions in parallel (0 uses verifier default)
	BatchSize                  int    `json:"batchSize,omitempty"`                  // Number of documents read and compared per batch (0 uses verifier default)
	MaxPartitionsPerCollection int    `json:"maxPartitionsPerCollection,omitempty"` // Upper bound on partitions planned per collection (0 uses verifier default)
	MinDocsPerPartition        int    `json:"minDocsPerPartition,omitempty"`        // Target minimum number of documents per partition (0 uses verifier default)
	MaxMismatches              int    `json:"maxMismatches,omitempty"`              // Maximum mismatches to tolerate before stopping verification early (0 means no limit)
	SamplePercent              *int   `json:"samplePercent,omitempty"`              // Percentage of documents to compare (0..100; nil defaults to 100 for full compare, 0 for count-only)
	OnUnresolvedDLQ            string `json:"onUnresolvedDlq,omitempty"`            // Behavior when unresolved DLQ records exist: "exclude_and_warn" (default) or "fail"
}

// Validate checks that all verification settings are within valid bounds (0 means unset/default,
// except MaxMismatches where 0 explicitly means no limit, and SamplePercent where nil means
// default 100 while 0 means count-only).
func (c VerifyConfig) Validate() error {
	if c.Workers < 0 {
		return fmt.Errorf("invalid verify.workers: %d. Must be >= 0", c.Workers)
	}
	if c.BatchSize < 0 {
		return fmt.Errorf("invalid verify.batchSize: %d. Must be >= 0", c.BatchSize)
	}
	if c.MaxPartitionsPerCollection < 0 {
		return fmt.Errorf("invalid verify.maxPartitionsPerCollection: %d. Must be >= 0", c.MaxPartitionsPerCollection)
	}
	if c.MinDocsPerPartition < 0 {
		return fmt.Errorf("invalid verify.minDocsPerPartition: %d. Must be >= 0", c.MinDocsPerPartition)
	}
	// 0 means no limit on max mismatches.
	if c.MaxMismatches < 0 {
		return fmt.Errorf("invalid verify.maxMismatches: %d. Must be >= 0 (0 means no limit)", c.MaxMismatches)
	}
	if c.SamplePercent != nil && (*c.SamplePercent < 0 || *c.SamplePercent > 100) {
		return fmt.Errorf("invalid verify.samplePercent: %d. Must be between 0 and 100", *c.SamplePercent)
	}
	switch c.OnUnresolvedDLQ {
	case "", VerifyOnUnresolvedDLQExcludeAndWarn, VerifyOnUnresolvedDLQFail:
	default:
		return fmt.Errorf("invalid verify.onUnresolvedDlq: %q. Must be %q or %q",
			c.OnUnresolvedDLQ, VerifyOnUnresolvedDLQExcludeAndWarn, VerifyOnUnresolvedDLQFail)
	}
	return nil
}

// TelemetryConfig represents optional HTTP and JSON file telemetry settings.
type TelemetryConfig struct {
	HTTPAddr         string `json:"httpAddr"`
	AllowNonLoopback bool   `json:"allowNonLoopback"`
	MetricsFile      string `json:"metricsFile"`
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
	ConnectionString string             `json:"connectionString"`
	Database         string             `json:"database"`
	Collections      []CollectionConfig `json:"collections,omitempty"`
	SyncAllIndexes   bool               `json:"syncAllIndexes,omitempty"` // Sync all indexes (excluding _id_) from source
	IndexOnly        bool               `json:"indexOnly,omitempty"`      // Only sync indexes, skip data migration
	UpsertMode       bool               `json:"upsertMode,omitempty"`     // Use upsert by default for all collections in this database target
	Indexes          []IndexSyncConfig  `json:"indexes,omitempty"`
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

// LoadConfigWithOptions loads the configuration from a file, applies opts, and validates it.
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

	// Parse the config strictly (fail on unrecognized fields)
	var config Config
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&config); err != nil {
		return nil, fmt.Errorf("error parsing config file (unrecognized configuration fields present): %w", err)
	}

	if opts.AllowInsecureTransport != nil {
		config.AllowInsecureTransport = *opts.AllowInsecureTransport
	}

	// Validate the config
	if err := validateConfig(&config); err != nil {
		return nil, err
	}

	config.StateDir = state.ResolveDir(config.StateDir)

	// Set default save threshold if not provided
	if config.SaveThreshold <= 0 {
		config.SaveThreshold = 100
	}

	// Set default checkpoint interval in minutes if not provided
	if config.CheckpointIntervalMinutes <= 0 {
		config.CheckpointIntervalMinutes = 5 // Default to 5 minutes
	}

	// Set default values for incremental replication parameters
	if config.IncrementalReadBatchSize <= 0 {
		config.IncrementalReadBatchSize = 8192 // Default to 8192 change events
	}

	if config.IncrementalStreamPartitions <= 0 {
		config.IncrementalStreamPartitions = 1
	}

	if config.IncrementalWriteBatchSize <= 0 {
		config.IncrementalWriteBatchSize = 128 // Default to 128 operations per group
	}

	if config.IncrementalWorkerCount <= 0 {
		config.IncrementalWorkerCount = runtime.NumCPU() // Default to number of CPU cores
	}

	if config.IncrementalIncomingQueueSize <= 0 {
		config.IncrementalIncomingQueueSize = 8192 // Default to 8192 change events
	}

	if config.IncrementalProcessingQueueSize <= 0 {
		config.IncrementalProcessingQueueSize = 4096 // Default to 4096 groups
	}

	if config.StatsIntervalMinutes <= 0 {
		config.StatsIntervalMinutes = 5 // Default to 5 minutes
	}

	// Set default flush interval if not provided
	if config.FlushIntervalMs <= 0 {
		config.FlushIntervalMs = 500 // Default to 500 milliseconds
	}

	// Set default min and max pool size if not provided
	if config.TargetMinPoolSize <= 0 {
		config.TargetMinPoolSize = 128
	}
	if config.TargetMaxPoolSize <= 0 {
		config.TargetMaxPoolSize = 256
	}
	// Ensure max pool size is >= min pool size
	if config.TargetMaxPoolSize < config.TargetMinPoolSize {
		config.TargetMaxPoolSize = config.TargetMinPoolSize
	}

	// Set default values for initial migration parameters
	if config.InitialReadBatchSize <= 0 {
		config.InitialReadBatchSize = 8192 // Default to 8192 documents
	}

	if config.InitialWriteBatchSize <= 0 {
		config.InitialWriteBatchSize = 128 // Default to 128 documents
	}

	if config.InitialChannelBufferSize <= 0 {
		config.InitialChannelBufferSize = 10 // Default to buffer for 10 batches
	}

	if config.InitialMigrationWorkers <= 0 {
		config.InitialMigrationWorkers = 5 // Default to 5 worker goroutines
	}

	if config.ConcurrentCollections <= 0 {
		config.ConcurrentCollections = 4 // Default to 4 concurrent collections
	}

	// Already set default values for incremental replication parameters above

	// Set default values for parallel reads
	if config.MaxReadPartitions <= 0 {
		config.MaxReadPartitions = 8 // Default to 8 concurrent reader cursors
	}

	if config.MaxBackfillSplits <= 0 {
		config.MaxBackfillSplits = config.MaxReadPartitions * 16 // Default to 16 work-stealing splits per reader
	}

	if config.MinDocsPerPartition <= 0 {
		config.MinDocsPerPartition = 10000 // Default to 10,000 docs per partition
	}

	if config.MinDocsForParallelReads <= 0 {
		config.MinDocsForParallelReads = 50000 // Default to 50,000 docs for parallel reads
	}

	if config.SampleSize <= 0 {
		config.SampleSize = 1000 // Default to 1,000 samples
	}

	if config.WorkersPerPartition <= 0 {
		config.WorkersPerPartition = 3 // Default to 3 workers per partition
	}

	if config.IDTypeForPartition == "" {
		config.IDTypeForPartition = "auto"
	}

	// Set default values for retry configuration
	if config.RetryConfig.MaxRetries <= 0 {
		config.RetryConfig.MaxRetries = 5 // Default to 5 retries
	}

	if config.RetryConfig.BaseDelayMs <= 0 {
		config.RetryConfig.BaseDelayMs = 100 // Default to 100ms base delay
	}

	if config.RetryConfig.MaxDelayMs <= 0 {
		config.RetryConfig.MaxDelayMs = 5000 // Default to 5s max delay
	}

	if config.RetryConfig.MinBatchSize <= 0 {
		config.RetryConfig.MinBatchSize = 10 // Default to 10 docs per batch
	}

	// Set default value for ConvertInvalidIds
	// Default to true to automatically convert invalid _id types
	if !config.RetryConfig.ConvertInvalidIds {
		config.RetryConfig.ConvertInvalidIds = true
	}

	// Initialize default values for BackfillRampUpConfig
	// targetQps == 0 or omitted signifies uncapped linear growth (no ceiling).
	if config.BackfillRampUp.RampRatePerMin <= 0 {
		config.BackfillRampUp.RampRatePerMin = 10000.0 // Balanced profile: 10K QPS increase per minute
	}
	if config.BackfillRampUp.UpdateIntervalMs <= 0 {
		config.BackfillRampUp.UpdateIntervalMs = 1000 // Default to 1 second
	}
	if config.BackfillRampUp.Strategy == "" {
		config.BackfillRampUp.Strategy = "static"
	}

	// Set default value for FullDocumentMode (defaults to "updateLookup" for backwards compatibility)
	if config.FullDocumentMode == "" {
		config.FullDocumentMode = FullDocumentModeUpdateLookup
	}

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

	if config.StateDir != "" {
		if _, err := state.CleanDir(config.StateDir); err != nil {
			return fmt.Errorf("invalid stateDir: %w", err)
		}
	}

	if err := config.Telemetry.Validate(); err != nil {
		return err
	}

	if err := config.Verify.Validate(); err != nil {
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
