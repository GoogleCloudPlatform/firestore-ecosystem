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
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"slices"
	"strings"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/state"
)

// SyncConfig v1 schema version, allowed full-document modes, and default tuning values.
const (
	SyncConfigVersion1    = 1
	DefaultSyncConfigPath = "firesync.yaml"

	FullDocumentModeUpdateLookup = "updateLookup"
	FullDocumentModePostImage    = "postImage"

	VerifyOnUnresolvedDLQExcludeAndWarn = "exclude_and_warn"
	VerifyOnUnresolvedDLQFail           = "fail"

	DefaultBackfillConcurrentCollections = 4
	DefaultBackfillReadWorkers           = 8
	DefaultBackfillReadBatchSize         = 8192
	DefaultBackfillWriteWorkers          = 16
	DefaultBackfillWriteBatchSize        = 128
	DefaultBackfillRampUpStartQPS        = 2000.0
	DefaultBackfillRampUpRatePerMin      = 10000.0

	DefaultCDCStreamPartitions = 1
	DefaultCDCReadBatchSize    = 8192
	DefaultCDCWriteWorkers     = 16
	DefaultCDCWriteBatchSize   = 128

	DefaultRetryMaxRetries = 5

	DefaultVerifyWorkers                    = 32
	DefaultVerifyBatchSize                  = 1000
	DefaultVerifyMaxPartitionsPerCollection = 512
	DefaultVerifyMinDocsPerPartition        = 25000
	DefaultVerifyMaxMismatches              = 0
	DefaultVerifySamplePercent              = 100
	DefaultVerifyOnUnresolvedDLQ            = VerifyOnUnresolvedDLQExcludeAndWarn
)

// SyncConfig defines a FireSync v1 sync configuration matching sync-config.v1.schema.json.
type SyncConfig struct {
	Schema            string          `yaml:"$schema,omitempty" json:"$schema,omitempty"`
	SyncConfigVersion int             `yaml:"syncConfigVersion" json:"syncConfigVersion"`
	Spec              SyncSpec        `yaml:"spec" json:"spec"`
	Backfill          BackfillConfig  `yaml:"backfill" json:"backfill"`
	CDC               CDCConfig       `yaml:"cdc" json:"cdc"`
	Retry             RetryConfig     `yaml:"retry" json:"retry"`
	Logging           LoggingConfig   `yaml:"logging" json:"logging"`
	Telemetry         TelemetryConfig `yaml:"telemetry" json:"telemetry"`
	Verify            VerifyConfig    `yaml:"verify" json:"verify"`
}

// SyncSpec identifies the source database, target database, collection scope,
// and runtime state directory for a sync run.
type SyncSpec struct {
	StateDir    string            `yaml:"stateDir" json:"stateDir"`
	Source      EndpointConfig    `yaml:"source" json:"source"`
	Target      EndpointConfig    `yaml:"target" json:"target"`
	Collections CollectionsConfig `yaml:"collections" json:"collections"`
}

// CollectionsConfig specifies an optional source allowlist and target rename map.
// Both omitted and empty Include migrate all collections in the source database.
type CollectionsConfig struct {
	Include []string          `yaml:"include,omitempty" json:"include,omitempty"`
	Rename  map[string]string `yaml:"rename,omitempty" json:"rename,omitempty"`
}

// BackfillConfig controls initial bulk copy concurrency and write throttling.
type BackfillConfig struct {
	ConcurrentCollections int                 `yaml:"concurrentCollections" json:"concurrentCollections"`
	Read                  BackfillReadConfig  `yaml:"read" json:"read"`
	Write                 BackfillWriteConfig `yaml:"write" json:"write"`
}

// BackfillReadConfig controls source MongoDB cursor concurrency and batch size.
type BackfillReadConfig struct {
	Workers   int `yaml:"workers" json:"workers"`
	BatchSize int `yaml:"batchSize" json:"batchSize"`
}

// BackfillWriteConfig controls target Firestore write concurrency, batching, and ramp-up.
type BackfillWriteConfig struct {
	Workers   int                  `yaml:"workers" json:"workers"`
	BatchSize int                  `yaml:"batchSize" json:"batchSize"`
	RampUp    BackfillRampUpConfig `yaml:"rampUp" json:"rampUp"`
}

// BackfillRampUpConfig configures optional write-QPS ramp-up throttling.
// StartQPS and RampRatePerMin are validated even when Enabled is false.
type BackfillRampUpConfig struct {
	Enabled        bool    `yaml:"enabled" json:"enabled"`
	StartQPS       float64 `yaml:"startQps" json:"startQps"`
	RampRatePerMin float64 `yaml:"rampRatePerMin" json:"rampRatePerMin"`
}

// CDCConfig controls live Change Data Capture read and write settings.
type CDCConfig struct {
	Read  CDCReadConfig  `yaml:"read" json:"read"`
	Write CDCWriteConfig `yaml:"write" json:"write"`
}

// CDCReadConfig controls change-stream partitioning, batching, and update document lookup.
// FullDocumentMode must be FullDocumentModeUpdateLookup or FullDocumentModePostImage.
type CDCReadConfig struct {
	StreamPartitions int    `yaml:"streamPartitions" json:"streamPartitions"`
	BatchSize        int    `yaml:"batchSize" json:"batchSize"`
	FullDocumentMode string `yaml:"fullDocumentMode" json:"fullDocumentMode"`
}

// CDCWriteConfig controls target Firestore CDC writer concurrency and batching.
type CDCWriteConfig struct {
	Workers   int `yaml:"workers" json:"workers"`
	BatchSize int `yaml:"batchSize" json:"batchSize"`
}

// RetryConfig configures retry attempts for transient target Firestore write errors.
type RetryConfig struct {
	MaxRetries int `yaml:"maxRetries" json:"maxRetries"`
}

// VerifyConfig configures offline parity verification (`firesync verify start`).
type VerifyConfig struct {
	Workers                    int    `yaml:"workers" json:"workers"`
	BatchSize                  int    `yaml:"batchSize" json:"batchSize"`
	MaxPartitionsPerCollection int    `yaml:"maxPartitionsPerCollection" json:"maxPartitionsPerCollection"`
	MinDocsPerPartition        int    `yaml:"minDocsPerPartition" json:"minDocsPerPartition"`
	MaxMismatches              int    `yaml:"maxMismatches" json:"maxMismatches"`
	SamplePercent              int    `yaml:"samplePercent" json:"samplePercent"`
	OnUnresolvedDLQ            string `yaml:"onUnresolvedDlq" json:"onUnresolvedDlq"`
}

func defaultSyncConfig() SyncConfig {
	return SyncConfig{
		Spec: SyncSpec{
			StateDir: state.DefaultStateDir,
		},
		Backfill: BackfillConfig{
			ConcurrentCollections: DefaultBackfillConcurrentCollections,
			Read: BackfillReadConfig{
				Workers:   DefaultBackfillReadWorkers,
				BatchSize: DefaultBackfillReadBatchSize,
			},
			Write: BackfillWriteConfig{
				Workers:   DefaultBackfillWriteWorkers,
				BatchSize: DefaultBackfillWriteBatchSize,
				RampUp: BackfillRampUpConfig{
					Enabled:        false,
					StartQPS:       DefaultBackfillRampUpStartQPS,
					RampRatePerMin: DefaultBackfillRampUpRatePerMin,
				},
			},
		},
		CDC: CDCConfig{
			Read: CDCReadConfig{
				StreamPartitions: DefaultCDCStreamPartitions,
				BatchSize:        DefaultCDCReadBatchSize,
				FullDocumentMode: FullDocumentModeUpdateLookup,
			},
			Write: CDCWriteConfig{
				Workers:   DefaultCDCWriteWorkers,
				BatchSize: DefaultCDCWriteBatchSize,
			},
		},
		Retry: RetryConfig{
			MaxRetries: DefaultRetryMaxRetries,
		},
		Logging: defaultLoggingConfig(),
		Verify: VerifyConfig{
			Workers:                    DefaultVerifyWorkers,
			BatchSize:                  DefaultVerifyBatchSize,
			MaxPartitionsPerCollection: DefaultVerifyMaxPartitionsPerCollection,
			MinDocsPerPartition:        DefaultVerifyMinDocsPerPartition,
			MaxMismatches:              DefaultVerifyMaxMismatches,
			SamplePercent:              DefaultVerifySamplePercent,
			OnUnresolvedDLQ:            DefaultVerifyOnUnresolvedDLQ,
		},
	}
}

// LoadSync reads a YAML or JSON sync config file from path, applies defaults,
// validates all schema and semantic rules offline, and returns a Config with Sync populated.
func LoadSync(path string) (*Config, error) {
	syncCfg := defaultSyncConfig()
	if err := decodeStrictFile(path, &syncCfg); err != nil {
		return nil, err
	}
	return cleanAndValidateSync(&syncCfg)
}

// ParseSync decodes YAML or JSON bytes into a validated Config with Sync populated.
func ParseSync(data []byte) (*Config, error) {
	syncCfg := defaultSyncConfig()
	if err := decodeStrict(data, &syncCfg); err != nil {
		return nil, err
	}
	return cleanAndValidateSync(&syncCfg)
}

func cleanAndValidateSync(syncCfg *SyncConfig) (*Config, error) {
	cleanedDir, err := state.CleanDir(syncCfg.Spec.StateDir)
	if err != nil {
		return nil, fmt.Errorf("spec.stateDir: %w", err)
	}
	syncCfg.Spec.StateDir = cleanedDir

	cfg := &Config{Sync: syncCfg}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

// Validate checks all schema and semantic constraints on c without mutating c.
// Returns a descriptive error when c is nil.
func (c *SyncConfig) Validate() error {
	if c == nil {
		return errors.New("sync config must not be nil")
	}
	if c.Schema != "" && strings.TrimSpace(c.Schema) == "" {
		return errors.New("$schema must not be whitespace-only")
	}
	if c.SyncConfigVersion != SyncConfigVersion1 {
		return fmt.Errorf("syncConfigVersion must be %d, got %d", SyncConfigVersion1, c.SyncConfigVersion)
	}
	if _, err := state.CleanDir(c.Spec.StateDir); err != nil {
		return fmt.Errorf("spec.stateDir: %w", err)
	}
	if err := validateEndpoint("spec.source", c.Spec.Source); err != nil {
		return err
	}
	if err := validateEndpoint("spec.target", c.Spec.Target); err != nil {
		return err
	}
	if err := validateCollections(c.Spec.Collections); err != nil {
		return err
	}
	if err := validateBackfill(c.Backfill); err != nil {
		return err
	}
	if err := validateCDC(c.CDC); err != nil {
		return err
	}
	if c.Retry.MaxRetries < 1 {
		return fmt.Errorf("retry.maxRetries must be >= 1, got %d", c.Retry.MaxRetries)
	}
	if err := validateLogging(c.Logging); err != nil {
		return err
	}
	if err := validateTelemetry(c.Telemetry); err != nil {
		return err
	}
	if err := validateVerify(c.Verify); err != nil {
		return err
	}
	return nil
}

// EffectiveMetricsFile returns Telemetry.MetricsFile when non-blank,
// "<stateDir>/metrics.json" on non-dry-run runs when unset/blank, or "" on dry-run
// runs (or when c is nil).
func (c *SyncConfig) EffectiveMetricsFile(dryRun bool) string {
	if c == nil {
		return ""
	}
	if strings.TrimSpace(c.Telemetry.MetricsFile) != "" {
		return c.Telemetry.MetricsFile
	}
	if dryRun {
		return ""
	}
	return filepath.Join(state.ResolveDir(c.Spec.StateDir), state.DefaultMetricsFileName)
}

func validateCollections(col CollectionsConfig) error {
	includeSet := make(map[string]struct{}, len(col.Include))
	for i, name := range col.Include {
		if strings.TrimSpace(name) == "" {
			return fmt.Errorf("spec.collections.include[%d] must not be empty", i)
		}
		if _, dup := includeSet[name]; dup {
			return fmt.Errorf("spec.collections.include contains duplicate collection %q", name)
		}
		includeSet[name] = struct{}{}
	}

	renameKeys := make([]string, 0, len(col.Rename))
	for src := range col.Rename {
		renameKeys = append(renameKeys, src)
	}
	slices.Sort(renameKeys)

	for _, src := range renameKeys {
		dst := col.Rename[src]
		if strings.TrimSpace(src) == "" {
			return errors.New("spec.collections.rename keys must not be empty")
		}
		if strings.TrimSpace(dst) == "" {
			return fmt.Errorf("spec.collections.rename[%q] target must not be empty", src)
		}
		if len(col.Include) > 0 {
			if _, ok := includeSet[src]; !ok {
				return fmt.Errorf("spec.collections.rename key %q is not present in spec.collections.include", src)
			}
		}
	}

	// Check target collisions deterministically. When include is empty/omitted,
	// only explicitly renamed sources are known statically at config-load time.
	sources := col.Include
	if len(sources) == 0 {
		sources = renameKeys
	}
	targetOwners := make(map[string]string, len(sources))
	for _, src := range sources {
		target := src
		if renamed, ok := col.Rename[src]; ok {
			target = renamed
		}
		if prevSrc, collision := targetOwners[target]; collision {
			return fmt.Errorf("spec.collections target name %q is claimed by both %q and %q", target, prevSrc, src)
		}
		targetOwners[target] = src
	}
	return nil
}

func validateBackfill(b BackfillConfig) error {
	if b.ConcurrentCollections < 1 {
		return fmt.Errorf("backfill.concurrentCollections must be >= 1, got %d", b.ConcurrentCollections)
	}
	if b.Read.Workers < 1 {
		return fmt.Errorf("backfill.read.workers must be >= 1, got %d", b.Read.Workers)
	}
	if b.Read.BatchSize < 1 {
		return fmt.Errorf("backfill.read.batchSize must be >= 1, got %d", b.Read.BatchSize)
	}
	if b.Write.Workers < 1 {
		return fmt.Errorf("backfill.write.workers must be >= 1, got %d", b.Write.Workers)
	}
	if b.Write.BatchSize < 1 {
		return fmt.Errorf("backfill.write.batchSize must be >= 1, got %d", b.Write.BatchSize)
	}
	if err := validateFiniteMin("backfill.write.rampUp.startQps", b.Write.RampUp.StartQPS, 1); err != nil {
		return err
	}
	if err := validateFiniteMin("backfill.write.rampUp.rampRatePerMin", b.Write.RampUp.RampRatePerMin, 1); err != nil {
		return err
	}
	return nil
}

func validateCDC(c CDCConfig) error {
	if c.Read.StreamPartitions < 1 {
		return fmt.Errorf("cdc.read.streamPartitions must be >= 1, got %d", c.Read.StreamPartitions)
	}
	if c.Read.BatchSize < 1 {
		return fmt.Errorf("cdc.read.batchSize must be >= 1, got %d", c.Read.BatchSize)
	}
	switch c.Read.FullDocumentMode {
	case FullDocumentModeUpdateLookup, FullDocumentModePostImage:
	default:
		return fmt.Errorf("cdc.read.fullDocumentMode must be %q or %q, got %q", FullDocumentModeUpdateLookup, FullDocumentModePostImage, c.Read.FullDocumentMode)
	}
	if c.Write.Workers < 1 {
		return fmt.Errorf("cdc.write.workers must be >= 1, got %d", c.Write.Workers)
	}
	if c.Write.BatchSize < 1 {
		return fmt.Errorf("cdc.write.batchSize must be >= 1, got %d", c.Write.BatchSize)
	}
	return nil
}

func validateVerify(v VerifyConfig) error {
	if v.Workers < 1 {
		return fmt.Errorf("verify.workers must be >= 1, got %d", v.Workers)
	}
	if v.BatchSize < 1 {
		return fmt.Errorf("verify.batchSize must be >= 1, got %d", v.BatchSize)
	}
	if v.MaxPartitionsPerCollection < 1 {
		return fmt.Errorf("verify.maxPartitionsPerCollection must be >= 1, got %d", v.MaxPartitionsPerCollection)
	}
	if v.MinDocsPerPartition < 1 {
		return fmt.Errorf("verify.minDocsPerPartition must be >= 1, got %d", v.MinDocsPerPartition)
	}
	if v.MaxMismatches < 0 {
		return fmt.Errorf("verify.maxMismatches must be >= 0, got %d", v.MaxMismatches)
	}
	if v.SamplePercent < 0 || v.SamplePercent > 100 {
		return fmt.Errorf("verify.samplePercent must be between 0 and 100, got %d", v.SamplePercent)
	}
	switch v.OnUnresolvedDLQ {
	case VerifyOnUnresolvedDLQExcludeAndWarn, VerifyOnUnresolvedDLQFail:
	default:
		return fmt.Errorf("verify.onUnresolvedDlq must be %q or %q, got %q",
			VerifyOnUnresolvedDLQExcludeAndWarn, VerifyOnUnresolvedDLQFail, v.OnUnresolvedDLQ)
	}
	return nil
}

func validateFiniteMin(field string, value, min float64) error {
	if math.IsNaN(value) || math.IsInf(value, 0) || value < min {
		return fmt.Errorf("%s must be a finite number >= %g, got %v", field, min, value)
	}
	return nil
}
