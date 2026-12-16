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

package state

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/mongouri"
)

const (
	// DefaultReplicationMethod is the canonical default replication method for Bucket 1 identity.
	DefaultReplicationMethod = "changestream"

	// DefaultFullDocumentMode is the canonical default change stream fullDocument mode for Bucket 2 scope.
	DefaultFullDocumentMode = "updateLookup"

	// EpochConfigFileName is the immutable per-epoch configuration snapshot filename inside e<NNNN>/.
	EpochConfigFileName = "config-snapshot.json"

	scopeHashPrefix = "sha256:"
	scopeHashLength = len(scopeHashPrefix) + 64
)

var (
	// ErrScopeDrift indicates that a job's current Bucket 2 scope differs from the active epoch's stored scopeHash.
	ErrScopeDrift = errors.New("job epoch scope config drift detected")

	// ErrJobNotFound indicates that an operation referenced a valid job UUID absent from the state manifest.
	ErrJobNotFound = errors.New("job not found in state manifest")
)

// JobIdentity is the Bucket 1 immutable, credential-free, database-scoped identity
// used to match a configured job to its persisted UUID across restarts.
type JobIdentity struct {
	SourceScheme      string   `json:"sourceScheme"`
	SourceHosts       []string `json:"sourceHosts"`
	SourceDatabase    string   `json:"sourceDatabase"`
	ReplicationMethod string   `json:"replicationMethod"`
	TargetScheme      string   `json:"targetScheme"`
	TargetHosts       []string `json:"targetHosts"`
	TargetDatabase    string   `json:"targetDatabase"`
}

// BuildJobIdentity parses source and target endpoint URIs offline and returns
// a normalized, credential-free JobIdentity.
func BuildJobIdentity(srcURI, srcDB, replicationMethod, dstURI, dstDB string) (JobIdentity, error) {
	srcScheme, srcHosts, err := mongouri.ParseEndpoint(srcURI)
	if err != nil {
		return JobIdentity{}, fmt.Errorf("invalid source URI: %w", err)
	}
	dstScheme, dstHosts, err := mongouri.ParseEndpoint(dstURI)
	if err != nil {
		return JobIdentity{}, fmt.Errorf("invalid target URI: %w", err)
	}
	return (JobIdentity{
		SourceScheme:      srcScheme,
		SourceHosts:       srcHosts,
		SourceDatabase:    srcDB,
		ReplicationMethod: replicationMethod,
		TargetScheme:      dstScheme,
		TargetHosts:       dstHosts,
		TargetDatabase:    dstDB,
	}).Normalized()
}

// Normalized validates and canonicalizes a JobIdentity without mutating the receiver.
// It lowercases schemes and hostnames, appends default port 27017 for mongodb hosts,
// sorts and deduplicates host lists, and defaults an empty ReplicationMethod to DefaultReplicationMethod.
func (id JobIdentity) Normalized() (JobIdentity, error) {
	srcScheme := strings.ToLower(strings.TrimSpace(id.SourceScheme))
	if srcScheme != mongouri.SchemeMongoDB && srcScheme != mongouri.SchemeMongoDBSRV {
		return JobIdentity{}, errors.New("invalid job identity sourceScheme: must be mongodb or mongodb+srv")
	}
	srcHosts, err := mongouri.NormalizeHosts(srcScheme, id.SourceHosts)
	if err != nil {
		return JobIdentity{}, fmt.Errorf("invalid job identity sourceHosts: %w", err)
	}
	if strings.TrimSpace(id.SourceDatabase) == "" {
		return JobIdentity{}, errors.New("invalid job identity: sourceDatabase must not be empty")
	}

	replMethod := id.ReplicationMethod
	if replMethod == "" {
		replMethod = DefaultReplicationMethod
	}
	if replMethod != DefaultReplicationMethod {
		return JobIdentity{}, fmt.Errorf("invalid job identity replicationMethod %q: must be %q", replMethod, DefaultReplicationMethod)
	}

	dstScheme := strings.ToLower(strings.TrimSpace(id.TargetScheme))
	if dstScheme != mongouri.SchemeMongoDB && dstScheme != mongouri.SchemeMongoDBSRV {
		return JobIdentity{}, errors.New("invalid job identity targetScheme: must be mongodb or mongodb+srv")
	}
	dstHosts, err := mongouri.NormalizeHosts(dstScheme, id.TargetHosts)
	if err != nil {
		return JobIdentity{}, fmt.Errorf("invalid job identity targetHosts: %w", err)
	}
	if strings.TrimSpace(id.TargetDatabase) == "" {
		return JobIdentity{}, errors.New("invalid job identity: targetDatabase must not be empty")
	}

	return JobIdentity{
		SourceScheme:      srcScheme,
		SourceHosts:       srcHosts,
		SourceDatabase:    id.SourceDatabase,
		ReplicationMethod: replMethod,
		TargetScheme:      dstScheme,
		TargetHosts:       dstHosts,
		TargetDatabase:    id.TargetDatabase,
	}, nil
}

// Equal reports whether id and other normalize to the same JobIdentity.
// It returns false if either side fails validation.
func (id JobIdentity) Equal(other JobIdentity) bool {
	a, err := id.Normalized()
	if err != nil {
		return false
	}
	b, err := other.Normalized()
	if err != nil {
		return false
	}
	return a.SourceScheme == b.SourceScheme &&
		slices.Equal(a.SourceHosts, b.SourceHosts) &&
		a.SourceDatabase == b.SourceDatabase &&
		a.ReplicationMethod == b.ReplicationMethod &&
		a.TargetScheme == b.TargetScheme &&
		slices.Equal(a.TargetHosts, b.TargetHosts) &&
		a.TargetDatabase == b.TargetDatabase
}

// CanonicalKey returns a deterministic canonical JSON representation of the
// normalized JobIdentity, or "" if id is invalid.
func (id JobIdentity) CanonicalKey() string {
	norm, err := id.Normalized()
	if err != nil {
		return ""
	}
	encoded, err := json.Marshal(norm)
	if err != nil {
		return ""
	}
	return string(encoded)
}

func cloneJobIdentity(src JobIdentity) JobIdentity {
	dst := src
	dst.SourceHosts = slices.Clone(src.SourceHosts)
	dst.TargetHosts = slices.Clone(src.TargetHosts)
	return dst
}

// CollectionScope defines a single collection mapping within Bucket 2 JobScope.
type CollectionScope struct {
	SourceCollection string `json:"sourceCollection"`
	TargetCollection string `json:"targetCollection"`
	UpsertMode       bool   `json:"upsertMode,omitempty"`
}

// IndexSyncScope defines index synchronization selection for one collection within Bucket 2 JobScope.
type IndexSyncScope struct {
	SourceCollection string   `json:"sourceCollection"`
	IndexNames       []string `json:"indexNames"`
}

// JobScope is the Bucket 2 epoch-scoped configuration that governs data, index,
// and partition semantics. Changes within an active epoch fail closed as scope drift.
type JobScope struct {
	Collections                       []CollectionScope `json:"collections"`
	ExcludeCollections                []string          `json:"excludeCollections,omitempty"`
	RenameCollections                 map[string]string `json:"renameCollections,omitempty"`
	UpsertMode                        bool              `json:"upsertMode"`
	SyncAllIndexes                    bool              `json:"syncAllIndexes"`
	IndexOnly                         bool              `json:"indexOnly"`
	Indexes                           []IndexSyncScope  `json:"indexes"`
	AfterBackfillIndexes              []IndexSyncScope  `json:"afterBackfillIndexes,omitempty"`
	DropEmptyFieldNames               bool              `json:"dropEmptyFieldNames"`
	ConvertLongFieldNamesInNestedDocs bool              `json:"convertLongFieldNamesInNestedDocs"`
	ConvertInvalidIds                 bool              `json:"convertInvalidIds"`
	FullDocumentMode                  string            `json:"fullDocumentMode"`
	IncrementalStreamPartitions       int               `json:"incrementalStreamPartitions"`
}

// Normalized validates and canonicalizes a JobScope so logically equivalent scopes
// produce identical JSON and SHA-256 ScopeHash values.
// It converts nil slices to empty non-nil slices, sorts collections and indexes by SourceCollection,
// sorts and deduplicates index names, and defaults empty FullDocumentMode to DefaultFullDocumentMode
// and zero IncrementalStreamPartitions to 1.
func (s JobScope) Normalized() (JobScope, error) {
	colls := make([]CollectionScope, 0, len(s.Collections))
	for _, c := range s.Collections {
		if strings.TrimSpace(c.SourceCollection) == "" {
			return JobScope{}, errors.New("invalid job scope: collection sourceCollection must not be empty")
		}
		if strings.TrimSpace(c.TargetCollection) == "" {
			return JobScope{}, errors.New("invalid job scope: collection targetCollection must not be empty")
		}
		colls = append(colls, c)
	}
	slices.SortFunc(colls, func(a, b CollectionScope) int {
		return strings.Compare(a.SourceCollection, b.SourceCollection)
	})
	for i := 1; i < len(colls); i++ {
		if colls[i].SourceCollection == colls[i-1].SourceCollection {
			return JobScope{}, fmt.Errorf("invalid job scope: duplicate sourceCollection %q in collections", colls[i].SourceCollection)
		}
	}

	var excludeColls []string
	if len(s.ExcludeCollections) > 0 {
		excludeColls = make([]string, 0, len(s.ExcludeCollections))
		for _, name := range s.ExcludeCollections {
			if strings.TrimSpace(name) == "" {
				return JobScope{}, errors.New("invalid job scope: excludeCollections entry must not be empty")
			}
			excludeColls = append(excludeColls, name)
		}
		slices.Sort(excludeColls)
		excludeColls = slices.Compact(excludeColls)
	}

	var renameColls map[string]string
	if len(s.RenameCollections) > 0 {
		renameColls = make(map[string]string, len(s.RenameCollections))
		for src, dst := range s.RenameCollections {
			if strings.TrimSpace(src) == "" || strings.TrimSpace(dst) == "" {
				return JobScope{}, errors.New("invalid job scope: renameCollections keys and values must not be empty")
			}
			renameColls[src] = dst
		}
	}

	indexes, err := normalizeIndexSyncScopes(s.Indexes, "indexes", false)
	if err != nil {
		return JobScope{}, err
	}
	afterBackfillIndexes, err := normalizeIndexSyncScopes(s.AfterBackfillIndexes, "afterBackfillIndexes", true)
	if err != nil {
		return JobScope{}, err
	}

	fullDocMode := s.FullDocumentMode
	if fullDocMode == "" {
		fullDocMode = DefaultFullDocumentMode
	}
	switch fullDocMode {
	case "updateLookup", "whenAvailable", "required", "default":
	default:
		return JobScope{}, fmt.Errorf("invalid job scope fullDocumentMode %q: must be updateLookup, whenAvailable, required, or default", fullDocMode)
	}

	if s.IncrementalStreamPartitions < 0 {
		return JobScope{}, fmt.Errorf("invalid job scope incrementalStreamPartitions %d: must be >= 0", s.IncrementalStreamPartitions)
	}
	partitions := s.IncrementalStreamPartitions
	if partitions == 0 {
		partitions = 1
	}

	return JobScope{
		Collections:                       colls,
		ExcludeCollections:                excludeColls,
		RenameCollections:                 renameColls,
		UpsertMode:                        s.UpsertMode,
		SyncAllIndexes:                    s.SyncAllIndexes,
		IndexOnly:                         s.IndexOnly,
		Indexes:                           indexes,
		AfterBackfillIndexes:              afterBackfillIndexes,
		DropEmptyFieldNames:               s.DropEmptyFieldNames,
		ConvertLongFieldNamesInNestedDocs: s.ConvertLongFieldNamesInNestedDocs,
		ConvertInvalidIds:                 s.ConvertInvalidIds,
		FullDocumentMode:                  fullDocMode,
		IncrementalStreamPartitions:       partitions,
	}, nil
}

func normalizeIndexSyncScopes(raw []IndexSyncScope, fieldName string, nilWhenEmpty bool) ([]IndexSyncScope, error) {
	if len(raw) == 0 && nilWhenEmpty {
		return nil, nil
	}
	indexes := make([]IndexSyncScope, 0, len(raw))
	for _, idx := range raw {
		if strings.TrimSpace(idx.SourceCollection) == "" {
			return nil, fmt.Errorf("invalid job scope: %s sourceCollection must not be empty", fieldName)
		}
		names := make([]string, 0, len(idx.IndexNames))
		for _, name := range idx.IndexNames {
			if strings.TrimSpace(name) == "" {
				return nil, fmt.Errorf("invalid job scope: index name for collection %q in %s must not be empty", idx.SourceCollection, fieldName)
			}
			names = append(names, name)
		}
		slices.Sort(names)
		names = slices.Compact(names)
		indexes = append(indexes, IndexSyncScope{
			SourceCollection: idx.SourceCollection,
			IndexNames:       names,
		})
	}
	slices.SortFunc(indexes, func(a, b IndexSyncScope) int {
		return strings.Compare(a.SourceCollection, b.SourceCollection)
	})
	for i := 1; i < len(indexes); i++ {
		if indexes[i].SourceCollection == indexes[i-1].SourceCollection {
			return nil, fmt.Errorf("invalid job scope: duplicate sourceCollection %q in %s", indexes[i].SourceCollection, fieldName)
		}
	}
	return indexes, nil
}

// Hash returns the canonical SHA-256 hash of the normalized JobScope
// formatted as "sha256:<64-lowercase-hex>".
func (s JobScope) Hash() (string, error) {
	norm, err := s.Normalized()
	if err != nil {
		return "", err
	}
	encoded, err := json.Marshal(norm)
	if err != nil {
		return "", fmt.Errorf("marshal normalized job scope: %w", err)
	}
	sum := sha256.Sum256(encoded)
	return scopeHashPrefix + hex.EncodeToString(sum[:]), nil
}

// ValidateScopeHash validates that hash has the canonical format "sha256:<64-lowercase-hex>".
func ValidateScopeHash(hash string) error {
	if len(hash) != scopeHashLength || !strings.HasPrefix(hash, scopeHashPrefix) {
		return errors.New("invalid scope hash: must be formatted as sha256:<64-lowercase-hex>")
	}
	for i := len(scopeHashPrefix); i < len(hash); i++ {
		if !isLowerHexDigit(hash[i]) {
			return errors.New("invalid scope hash: digest must contain only lowercase hexadecimal digits")
		}
	}
	return nil
}

func isLowerHexDigit(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')
}

// ScopeFieldDiff describes a single Bucket 2 field change between two JobScope values.
type ScopeFieldDiff struct {
	Field string
	Old   string
	New   string
}

// DiffJobScopes computes deterministic field-level diffs between oldScope and newScope.
func DiffJobScopes(oldScope, newScope JobScope) []ScopeFieldDiff {
	if normOld, err := oldScope.Normalized(); err == nil {
		oldScope = normOld
	}
	if normNew, err := newScope.Normalized(); err == nil {
		newScope = normNew
	}

	var diffs []ScopeFieldDiff
	if !slices.Equal(oldScope.Collections, newScope.Collections) {
		diffs = append(diffs, ScopeFieldDiff{
			Field: "collections",
			Old:   marshalCompactJSON(oldScope.Collections),
			New:   marshalCompactJSON(newScope.Collections),
		})
	}
	if !slices.Equal(oldScope.ExcludeCollections, newScope.ExcludeCollections) {
		diffs = append(diffs, ScopeFieldDiff{
			Field: "excludeCollections",
			Old:   marshalCompactJSON(nonNilStringSlice(oldScope.ExcludeCollections)),
			New:   marshalCompactJSON(nonNilStringSlice(newScope.ExcludeCollections)),
		})
	}
	if !maps.Equal(oldScope.RenameCollections, newScope.RenameCollections) {
		diffs = append(diffs, ScopeFieldDiff{
			Field: "renameCollections",
			Old:   marshalCompactJSON(nonNilStringMap(oldScope.RenameCollections)),
			New:   marshalCompactJSON(nonNilStringMap(newScope.RenameCollections)),
		})
	}
	if oldScope.UpsertMode != newScope.UpsertMode {
		diffs = append(diffs, ScopeFieldDiff{
			Field: "upsertMode",
			Old:   strconv.FormatBool(oldScope.UpsertMode),
			New:   strconv.FormatBool(newScope.UpsertMode),
		})
	}
	if oldScope.SyncAllIndexes != newScope.SyncAllIndexes {
		diffs = append(diffs, ScopeFieldDiff{
			Field: "syncAllIndexes",
			Old:   strconv.FormatBool(oldScope.SyncAllIndexes),
			New:   strconv.FormatBool(newScope.SyncAllIndexes),
		})
	}
	if oldScope.IndexOnly != newScope.IndexOnly {
		diffs = append(diffs, ScopeFieldDiff{
			Field: "indexOnly",
			Old:   strconv.FormatBool(oldScope.IndexOnly),
			New:   strconv.FormatBool(newScope.IndexOnly),
		})
	}
	if !indexSyncSlicesEqual(oldScope.Indexes, newScope.Indexes) {
		diffs = append(diffs, ScopeFieldDiff{
			Field: "indexes",
			Old:   marshalCompactJSON(oldScope.Indexes),
			New:   marshalCompactJSON(newScope.Indexes),
		})
	}
	if !indexSyncSlicesEqual(oldScope.AfterBackfillIndexes, newScope.AfterBackfillIndexes) {
		diffs = append(diffs, ScopeFieldDiff{
			Field: "afterBackfillIndexes",
			Old:   marshalCompactJSON(nonNilIndexSyncSlice(oldScope.AfterBackfillIndexes)),
			New:   marshalCompactJSON(nonNilIndexSyncSlice(newScope.AfterBackfillIndexes)),
		})
	}
	if oldScope.DropEmptyFieldNames != newScope.DropEmptyFieldNames {
		diffs = append(diffs, ScopeFieldDiff{
			Field: "dropEmptyFieldNames",
			Old:   strconv.FormatBool(oldScope.DropEmptyFieldNames),
			New:   strconv.FormatBool(newScope.DropEmptyFieldNames),
		})
	}
	if oldScope.ConvertLongFieldNamesInNestedDocs != newScope.ConvertLongFieldNamesInNestedDocs {
		diffs = append(diffs, ScopeFieldDiff{
			Field: "convertLongFieldNamesInNestedDocs",
			Old:   strconv.FormatBool(oldScope.ConvertLongFieldNamesInNestedDocs),
			New:   strconv.FormatBool(newScope.ConvertLongFieldNamesInNestedDocs),
		})
	}
	if oldScope.ConvertInvalidIds != newScope.ConvertInvalidIds {
		diffs = append(diffs, ScopeFieldDiff{
			Field: "convertInvalidIds",
			Old:   strconv.FormatBool(oldScope.ConvertInvalidIds),
			New:   strconv.FormatBool(newScope.ConvertInvalidIds),
		})
	}
	if oldScope.FullDocumentMode != newScope.FullDocumentMode {
		diffs = append(diffs, ScopeFieldDiff{
			Field: "fullDocumentMode",
			Old:   oldScope.FullDocumentMode,
			New:   newScope.FullDocumentMode,
		})
	}
	if oldScope.IncrementalStreamPartitions != newScope.IncrementalStreamPartitions {
		diffs = append(diffs, ScopeFieldDiff{
			Field: "incrementalStreamPartitions",
			Old:   strconv.Itoa(oldScope.IncrementalStreamPartitions),
			New:   strconv.Itoa(newScope.IncrementalStreamPartitions),
		})
	}
	return diffs
}

func indexSyncSlicesEqual(a, b []IndexSyncScope) bool {
	return slices.EqualFunc(a, b, func(x, y IndexSyncScope) bool {
		return x.SourceCollection == y.SourceCollection && slices.Equal(x.IndexNames, y.IndexNames)
	})
}

func nonNilStringSlice(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}

func nonNilStringMap(m map[string]string) map[string]string {
	if m == nil {
		return map[string]string{}
	}
	return m
}

func nonNilIndexSyncSlice(s []IndexSyncScope) []IndexSyncScope {
	if s == nil {
		return []IndexSyncScope{}
	}
	return s
}

func marshalCompactJSON(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return "[]"
	}
	return string(b)
}

// BackfillRampUpSnapshot records Bucket 3 backfill ramp-up tuning settings.
type BackfillRampUpSnapshot struct {
	Enabled             bool    `json:"enabled"`
	Strategy            string  `json:"strategy"`
	StartQps            float64 `json:"startQps"`
	MaxQps              float64 `json:"maxQps,omitempty"`
	RampRatePerMin      float64 `json:"rampRatePerMin"`
	UpdateIntervalMs    int     `json:"updateIntervalMs"`
	UseStaggeredWorkers bool    `json:"useStaggeredWorkers"`
	WorkerDelayMs       int     `json:"workerDelayMs"`
}

// RetryTuningSnapshot records Bucket 3 retry backoff and batch-splitting settings.
type RetryTuningSnapshot struct {
	MaxRetries           int  `json:"maxRetries"`
	BaseDelayMs          int  `json:"baseDelayMs"`
	MaxDelayMs           int  `json:"maxDelayMs"`
	EnableBatchSplitting bool `json:"enableBatchSplitting"`
	MinBatchSize         int  `json:"minBatchSize"`
}

// TelemetryTuningSnapshot records Bucket 3 telemetry endpoint and metrics-file settings.
type TelemetryTuningSnapshot struct {
	HTTPAddr         string `json:"httpAddr"`
	AllowNonLoopback bool   `json:"allowNonLoopback"`
	MetricsFile      string `json:"metricsFile"`
}

// JobTuningSnapshot records credential-free Bucket 3 runtime tuning settings captured once
// when an epoch is created. Changes to Bucket 3 fields never affect ScopeHash or trigger drift.
type JobTuningSnapshot struct {
	SaveThreshold                  int                     `json:"saveThreshold"`
	CheckpointIntervalMinutes      int                     `json:"checkpointIntervalMinutes"`
	ForceOrderedOperations         bool                    `json:"forceOrderedOperations"`
	FlushIntervalMs                int                     `json:"flushIntervalMs"`
	TargetMaxConnIdleSeconds       int                     `json:"targetMaxConnIdleSeconds"`
	TargetMinPoolSize              int                     `json:"targetMinPoolSize"`
	TargetMaxPoolSize              int                     `json:"targetMaxPoolSize"`
	IndexConcurrency               int                     `json:"indexConcurrency"`
	InitialReadBatchSize           int                     `json:"initialReadBatchSize"`
	InitialWriteBatchSize          int                     `json:"initialWriteBatchSize"`
	InitialChannelBufferSize       int                     `json:"initialChannelBufferSize"`
	InitialMigrationWorkers        int                     `json:"initialMigrationWorkers"`
	ConcurrentCollections          int                     `json:"concurrentCollections"`
	IncrementalReadBatchSize       int                     `json:"incrementalReadBatchSize"`
	IncrementalWriteBatchSize      int                     `json:"incrementalWriteBatchSize"`
	IncrementalWorkerCount         int                     `json:"incrementalWorkerCount"`
	StatsIntervalMinutes           int                     `json:"statsIntervalMinutes"`
	GroupOpsByDistinctId           bool                    `json:"groupOpsByDistinctId"`
	IncrementalIncomingQueueSize   int                     `json:"incrementalIncomingQueueSize"`
	IncrementalProcessingQueueSize int                     `json:"incrementalProcessingQueueSize"`
	ParallelReadsEnabled           bool                    `json:"parallelReadsEnabled"`
	MaxReadPartitions              int                     `json:"maxReadPartitions"`
	MaxBackfillSplits              int                     `json:"maxBackfillSplits"`
	MinDocsPerPartition            int                     `json:"minDocsPerPartition"`
	MinDocsForParallelReads        int                     `json:"minDocsForParallelReads"`
	SampleSize                     int                     `json:"sampleSize"`
	WorkersPerPartition            int                     `json:"workersPerPartition"`
	IDTypeForPartition             string                  `json:"idTypeForPartition"`
	BackfillRampUp                 BackfillRampUpSnapshot  `json:"backfillRampUp"`
	Retry                          RetryTuningSnapshot     `json:"retry"`
	Telemetry                      TelemetryTuningSnapshot `json:"telemetry"`
	AllowInsecureTransport         bool                    `json:"allowInsecureTransport"`
}

// EpochConfigSnapshot is the immutable credential-free configuration snapshot persisted
// once per epoch in jobs/<uuid>/epochs/e<NNNN>/config-snapshot.json.
type EpochConfigSnapshot struct {
	CapturedAt    time.Time         `json:"capturedAt"`
	ScopeHash     string            `json:"scopeHash"`
	Identity      JobIdentity       `json:"identity"`
	Scope         JobScope          `json:"scope"`
	InitialTuning JobTuningSnapshot `json:"initialTuning"`
}

// ScopeDriftError describes a Bucket 2 scope mismatch between the persisted manifest
// and the current run configuration. When config-snapshot.json is missing, unreadable,
// or invalid, ConfigErr holds the snapshot error and Diffs is nil. It wraps ErrScopeDrift.
type ScopeDriftError struct {
	JobID     string
	Epoch     int
	OldHash   string
	NewHash   string
	Diffs     []ScopeFieldDiff
	ConfigErr error
}

// Error returns an actionable multi-line summary of the immutable config drift
// and 'firesync reset' guidance without a leading "Error: " prefix.
// When ConfigErr is set, its message is normalized to a single line by collapsing
// whitespace into single spaces and redacting credentials in any "://" URIs.
// Calling Error on a nil *ScopeDriftError returns ErrScopeDrift.Error().
func (e *ScopeDriftError) Error() string {
	if e == nil {
		return ErrScopeDrift.Error()
	}
	var b strings.Builder
	fmt.Fprintf(&b, "immutable config change detected for job %s (epoch %d):", e.JobID, e.Epoch)
	for _, d := range e.Diffs {
		fmt.Fprintf(&b, "\n  - %s: %s -> %s", d.Field, d.Old, d.New)
	}
	if len(e.Diffs) == 0 && (e.OldHash != "" || e.NewHash != "") {
		fmt.Fprintf(&b, "\n  - scopeHash: %s -> %s", e.OldHash, e.NewHash)
	}
	if e.ConfigErr != nil {
		fmt.Fprintf(&b, "\n  - epoch config error: %s", sanitizeConfigErr(e.ConfigErr))
	}
	b.WriteString("\nRun 'firesync reset' to archive the current run and start fresh with the new config, or revert the immutable changes above.")
	b.WriteString("\n(Mutable runtime tuning such as worker counts requires no reset.)")
	return b.String()
}

// sanitizeConfigErr collapses whitespace runs into single spaces and redacts
// credentials in every "://" URI within err, returning "unknown error" if err
// has no non-whitespace text.
func sanitizeConfigErr(err error) string {
	fields := strings.Fields(err.Error())
	if len(fields) == 0 {
		return "unknown error"
	}
	for i, field := range fields {
		fields[i] = sanitizeURIToken(field)
	}
	return strings.Join(fields, " ")
}

// sanitizeURIToken redacts credentials in every "://" URI within a single
// whitespace-delimited token. Because mongouri.Sanitize only inspects the
// first "://" in its input, multi-URI tokens are partitioned at each subsequent
// "://" boundary so every URI is sanitized without splitting inside passwords.
func sanitizeURIToken(token string) string {
	const sep = "://"
	first := strings.Index(token, sep)
	if first == -1 {
		return token
	}
	nextRel := strings.Index(token[first+len(sep):], sep)
	if nextRel == -1 {
		return mongouri.Sanitize(token)
	}

	var b strings.Builder
	b.Grow(len(token))
	splitAt := first + len(sep) + nextRel
	b.WriteString(mongouri.Sanitize(token[:splitAt]))
	for rest := token[splitAt:]; ; {
		rel := strings.Index(rest[len(sep):], sep)
		if rel == -1 {
			b.WriteString(mongouri.Sanitize(rest))
			return b.String()
		}
		cut := len(sep) + rel
		b.WriteString(mongouri.Sanitize(rest[:cut]))
		rest = rest[cut:]
	}
}

// Unwrap returns ErrScopeDrift for errors.Is matching.
func (e *ScopeDriftError) Unwrap() error {
	return ErrScopeDrift
}

func writeEpochConfigAtomic(path string, snap EpochConfigSnapshot) error {
	normID, err := snap.Identity.Normalized()
	if err != nil {
		return fmt.Errorf("invalid epoch config identity: %w", err)
	}
	normScope, err := snap.Scope.Normalized()
	if err != nil {
		return fmt.Errorf("invalid epoch config scope: %w", err)
	}
	computedHash, err := normScope.Hash()
	if err != nil {
		return fmt.Errorf("compute epoch config scope hash: %w", err)
	}
	if snap.ScopeHash != "" && snap.ScopeHash != computedHash {
		return errors.New("epoch config scopeHash does not match normalized scope")
	}

	if snap.CapturedAt.IsZero() {
		snap.CapturedAt = time.Now().UTC().Round(0)
	} else {
		snap.CapturedAt = snap.CapturedAt.UTC().Round(0)
	}
	snap.Identity = normID
	snap.Scope = normScope
	snap.ScopeHash = computedHash

	encoded, err := json.MarshalIndent(snap, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal epoch config snapshot: %w", err)
	}
	encoded = append(encoded, '\n')
	return writeFileAtomic(path, encoded)
}

func loadEpochConfigSnapshot(path string) (EpochConfigSnapshot, bool, error) {
	data, ok, err := readRegularFileOrNotExist(path, "epoch config file")
	if err != nil || !ok {
		return EpochConfigSnapshot{}, ok, err
	}

	var snap EpochConfigSnapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		return EpochConfigSnapshot{}, true, errors.New("parse epoch config file: malformed JSON")
	}

	normID, err := snap.Identity.Normalized()
	if err != nil {
		return EpochConfigSnapshot{}, true, fmt.Errorf("invalid epoch config file: %w", err)
	}
	normScope, err := snap.Scope.Normalized()
	if err != nil {
		return EpochConfigSnapshot{}, true, fmt.Errorf("invalid epoch config file: %w", err)
	}
	if err := ValidateScopeHash(snap.ScopeHash); err != nil {
		return EpochConfigSnapshot{}, true, fmt.Errorf("invalid epoch config file: %w", err)
	}
	computedHash, err := normScope.Hash()
	if err != nil {
		return EpochConfigSnapshot{}, true, fmt.Errorf("invalid epoch config file: %w", err)
	}
	if snap.ScopeHash != computedHash {
		return EpochConfigSnapshot{}, true, errors.New("epoch config file scopeHash does not match stored scope")
	}

	snap.Identity = normID
	snap.Scope = normScope
	return snap, true, nil
}

func buildScopeDriftError(configPath, jobID string, epoch int, oldHash, newHash string, newScope JobScope) *ScopeDriftError {
	driftErr := &ScopeDriftError{
		JobID:   jobID,
		Epoch:   epoch,
		OldHash: oldHash,
		NewHash: newHash,
	}

	loaded, ok, err := loadEpochConfigSnapshot(configPath)
	if err != nil {
		driftErr.ConfigErr = err
		return driftErr
	}
	if !ok {
		driftErr.ConfigErr = errors.New("epoch config file not found")
		return driftErr
	}

	recomputedHash, hashErr := loaded.Scope.Hash()
	if hashErr != nil || loaded.ScopeHash != oldHash || recomputedHash != oldHash {
		driftErr.ConfigErr = errors.New("epoch config file scope hash does not match manifest scopeHash")
		return driftErr
	}

	driftErr.Diffs = DiffJobScopes(loaded.Scope, newScope)
	return driftErr
}
