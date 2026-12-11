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
	"net"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
)

const (
	// DefaultReplicationMethod is the canonical default replication method for Bucket 1 identity.
	DefaultReplicationMethod = "changestream"

	// DefaultFullDocumentMode is the canonical default change stream fullDocument mode for Bucket 2 scope.
	DefaultFullDocumentMode = "updateLookup"

	// EpochConfigFileName is the immutable per-epoch configuration snapshot filename inside e<NNNN>/.
	EpochConfigFileName = "config.json"

	defaultMongoPort = 27017
	scopeHashPrefix  = "sha256:"
	scopeHashLength  = len(scopeHashPrefix) + 64
)

var (
	// ErrScopeDrift indicates that a job's current Bucket 2 scope differs from the active epoch's stored scopeHash.
	ErrScopeDrift = errors.New("job epoch scope config drift detected")

	// ErrJobNotFound indicates that an operation referenced a valid job UUID absent from the state manifest.
	ErrJobNotFound = errors.New("job not found in state manifest")
)

// ParseEndpointURI parses a MongoDB connection URI strictly offline (zero DNS or SRV lookups).
// It strips userinfo, path, query, and fragment, normalizes the scheme and host list, and never
// echoes rawURI, credentials, tokens, or query parameters in returned errors.
func ParseEndpointURI(rawURI string) (scheme string, hosts []string, err error) {
	trimmed := strings.TrimSpace(rawURI)
	if trimmed == "" {
		return "", nil, errors.New("endpoint URI must not be empty")
	}

	rawScheme, rest, ok := strings.Cut(trimmed, "://")
	if !ok {
		return "", nil, errors.New("endpoint URI must include scheme separator ://")
	}

	scheme = strings.ToLower(rawScheme)
	if scheme != "mongodb" && scheme != "mongodb+srv" {
		return "", nil, errors.New("unsupported endpoint URI scheme: must be mongodb or mongodb+srv")
	}

	authority := rest
	if idx := strings.IndexAny(rest, "/?#"); idx >= 0 {
		authority = rest[:idx]
	}

	hostList := authority
	if at := strings.LastIndex(authority, "@"); at >= 0 {
		hostList = authority[at+1:]
	}
	if hostList == "" {
		return "", nil, errors.New("endpoint URI must include at least one host")
	}
	if strings.IndexFunc(hostList, unicode.IsSpace) >= 0 {
		return "", nil, errors.New("endpoint URI host list must not contain whitespace")
	}

	rawHosts := strings.Split(hostList, ",")
	normalized, err := parseHostList(scheme, rawHosts)
	if err != nil {
		return "", nil, err
	}
	return scheme, normalized, nil
}

// parseHostList validates rawHosts for scheme, canonicalizing each host entry and sorting/deduplicating mongodb host lists.
func parseHostList(scheme string, rawHosts []string) ([]string, error) {
	if len(rawHosts) == 0 {
		return nil, errors.New("endpoint URI must include at least one host")
	}

	if scheme == "mongodb+srv" {
		if len(rawHosts) != 1 {
			return nil, errors.New("mongodb+srv URI must specify exactly one host")
		}
		host, err := parseSRVHost(rawHosts[0])
		if err != nil {
			return nil, err
		}
		return []string{host}, nil
	}

	hosts := make([]string, 0, len(rawHosts))
	for _, seg := range rawHosts {
		hostPort, err := parseMongoHostPort(seg)
		if err != nil {
			return nil, err
		}
		hosts = append(hosts, hostPort)
	}
	slices.Sort(hosts)
	hosts = slices.Compact(hosts)
	return hosts, nil
}

// parseSRVHost validates a single mongodb+srv hostname (rejecting ports, brackets, whitespace, forbidden URI delimiters, and empty DNS labels) and lowercases it.
func parseSRVHost(raw string) (string, error) {
	if raw == "" {
		return "", errors.New("mongodb+srv host must not be empty")
	}
	if strings.IndexFunc(raw, unicode.IsSpace) >= 0 {
		return "", errors.New("mongodb+srv host must not contain whitespace")
	}
	if strings.ContainsAny(raw, ":[]") {
		return "", errors.New("mongodb+srv host must not specify a port or brackets")
	}
	if strings.ContainsAny(raw, "@?#/,") {
		return "", errors.New("mongodb+srv host contains forbidden URI delimiter")
	}
	host := strings.ToLower(raw)
	for _, label := range strings.Split(host, ".") {
		if label == "" {
			return "", errors.New("mongodb+srv host must not contain empty DNS labels")
		}
	}
	return host, nil
}

func parseMongoHostPort(seg string) (string, error) {
	if seg == "" {
		return "", errors.New("endpoint URI contains empty host entry")
	}
	if strings.IndexFunc(seg, unicode.IsSpace) >= 0 {
		return "", errors.New("endpoint URI host must not contain whitespace")
	}
	if strings.ContainsAny(seg, "@?#/,") {
		return "", errors.New("endpoint URI host contains forbidden URI delimiter")
	}

	if strings.HasPrefix(seg, "[") {
		closeIdx := strings.IndexByte(seg, ']')
		if closeIdx < 0 {
			return "", errors.New("endpoint URI contains unclosed IPv6 bracket")
		}
		hostPart := seg[1:closeIdx]
		after := seg[closeIdx+1:]
		if hostPart == "" {
			return "", errors.New("endpoint URI contains empty bracketed host")
		}
		if strings.ContainsAny(hostPart, "[]") {
			return "", errors.New("endpoint URI contains invalid nested brackets")
		}

		port := defaultMongoPort
		if after != "" {
			if after[0] != ':' {
				return "", errors.New("endpoint URI contains invalid suffix after IPv6 bracket")
			}
			var err error
			port, err = parseStrictPort(after[1:])
			if err != nil {
				return "", err
			}
		}

		addr, err := netip.ParseAddr(hostPart)
		if err != nil || !addr.Is6() {
			return "", errors.New("endpoint URI bracketed host must be a valid IPv6 literal")
		}
		return net.JoinHostPort(addr.String(), strconv.Itoa(port)), nil
	}

	if strings.ContainsAny(seg, "[]") {
		return "", errors.New("endpoint URI contains unexpected bracket in host")
	}

	colonCount := strings.Count(seg, ":")
	if colonCount > 1 {
		return "", errors.New("endpoint URI IPv6 address must be enclosed in brackets")
	}

	hostPart := seg
	port := defaultMongoPort
	if colonCount == 1 {
		var portStr string
		hostPart, portStr, _ = strings.Cut(seg, ":")
		var err error
		port, err = parseStrictPort(portStr)
		if err != nil {
			return "", err
		}
	}
	if hostPart == "" {
		return "", errors.New("endpoint URI contains empty host")
	}

	if addr, err := netip.ParseAddr(hostPart); err == nil {
		hostPart = addr.String()
	} else {
		hostPart = strings.ToLower(hostPart)
	}
	return net.JoinHostPort(hostPart, strconv.Itoa(port)), nil
}

func parseStrictPort(s string) (int, error) {
	if s == "" {
		return 0, errors.New("endpoint URI port must not be empty")
	}
	if s[0] == '0' {
		return 0, errors.New("endpoint URI port must not have leading zeros")
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, errors.New("endpoint URI port must contain only ASCII digits")
		}
	}
	port, err := strconv.Atoi(s)
	if err != nil || port < 1 || port > 65535 {
		return 0, errors.New("endpoint URI port must be between 1 and 65535")
	}
	return port, nil
}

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
	srcScheme, srcHosts, err := ParseEndpointURI(srcURI)
	if err != nil {
		return JobIdentity{}, fmt.Errorf("invalid source URI: %w", err)
	}
	dstScheme, dstHosts, err := ParseEndpointURI(dstURI)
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
	if srcScheme != "mongodb" && srcScheme != "mongodb+srv" {
		return JobIdentity{}, errors.New("invalid job identity sourceScheme: must be mongodb or mongodb+srv")
	}
	srcHosts, err := parseHostList(srcScheme, id.SourceHosts)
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
	if dstScheme != "mongodb" && dstScheme != "mongodb+srv" {
		return JobIdentity{}, errors.New("invalid job identity targetScheme: must be mongodb or mongodb+srv")
	}
	dstHosts, err := parseHostList(dstScheme, id.TargetHosts)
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
	UpsertMode                        bool              `json:"upsertMode"`
	SyncAllIndexes                    bool              `json:"syncAllIndexes"`
	IndexOnly                         bool              `json:"indexOnly"`
	Indexes                           []IndexSyncScope  `json:"indexes"`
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

	indexes := make([]IndexSyncScope, 0, len(s.Indexes))
	for _, idx := range s.Indexes {
		if strings.TrimSpace(idx.SourceCollection) == "" {
			return JobScope{}, errors.New("invalid job scope: index sourceCollection must not be empty")
		}
		names := make([]string, 0, len(idx.IndexNames))
		for _, name := range idx.IndexNames {
			if strings.TrimSpace(name) == "" {
				return JobScope{}, fmt.Errorf("invalid job scope: index name for collection %q must not be empty", idx.SourceCollection)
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
			return JobScope{}, fmt.Errorf("invalid job scope: duplicate sourceCollection %q in indexes", indexes[i].SourceCollection)
		}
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
		UpsertMode:                        s.UpsertMode,
		SyncAllIndexes:                    s.SyncAllIndexes,
		IndexOnly:                         s.IndexOnly,
		Indexes:                           indexes,
		DropEmptyFieldNames:               s.DropEmptyFieldNames,
		ConvertLongFieldNamesInNestedDocs: s.ConvertLongFieldNamesInNestedDocs,
		ConvertInvalidIds:                 s.ConvertInvalidIds,
		FullDocumentMode:                  fullDocMode,
		IncrementalStreamPartitions:       partitions,
	}, nil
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
// once per epoch in jobs/<uuid>/epochs/e<NNNN>/config.json.
type EpochConfigSnapshot struct {
	CapturedAt    time.Time         `json:"capturedAt"`
	ScopeHash     string            `json:"scopeHash"`
	Identity      JobIdentity       `json:"identity"`
	Scope         JobScope          `json:"scope"`
	InitialTuning JobTuningSnapshot `json:"initialTuning"`
}

// ScopeDriftError describes a Bucket 2 scope mismatch between the persisted manifest
// and the current run configuration. It wraps ErrScopeDrift.
type ScopeDriftError struct {
	JobID     string
	Epoch     int
	OldHash   string
	NewHash   string
	Diffs     []ScopeFieldDiff
	ConfigErr error
}

// Error returns a human-readable summary of the scope drift without exposing credentials.
func (e *ScopeDriftError) Error() string {
	if e == nil {
		return ErrScopeDrift.Error()
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%s for job %s (epoch %d): stored=%s current=%s",
		ErrScopeDrift.Error(), e.JobID, e.Epoch, e.OldHash, e.NewHash)
	if len(e.Diffs) > 0 {
		b.WriteString("; diffs: ")
		for i, d := range e.Diffs {
			if i > 0 {
				b.WriteString(", ")
			}
			fmt.Fprintf(&b, "%s: %s -> %s", d.Field, d.Old, d.New)
		}
	}
	if e.ConfigErr != nil {
		fmt.Fprintf(&b, "; epoch config error: %v", e.ConfigErr)
	}
	return b.String()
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
