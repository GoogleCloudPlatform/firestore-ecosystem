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

// Package assessconfig implements the dedicated JSON configuration schema for
// `firesync assess`, sharing a source_connection configuration block with
// FireSync while keeping the migration config definition independent.
package assessconfig

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	migrateconfig "github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
)

// DefaultAssessConfigPath is the conventional filename for a dedicated assess JSON config.
const DefaultAssessConfigPath = "assess_config.json"

// SourceConnectionConfig is the shared source MongoDB connection block used by assess
// configs (inline as "source_connection", referenced via "source_connection_file", or
// loaded from a standalone source_connection.json file) and mapped from migrate's
// databasePairs[].source when a migrate JSON config is passed to --config.
type SourceConnectionConfig struct {
	ConnectionString       string `json:"connectionString,omitempty"`
	ConnectionStringFile   string `json:"connectionStringFile,omitempty"`
	AllowInsecureTransport *bool  `json:"allowInsecureTransport,omitempty"`
}

// RecommendAssessConfig holds optional --recommend-config defaults inside an assess JSON config.
type RecommendAssessConfig struct {
	Enabled           *bool    `json:"enabled,omitempty"`
	AssessMigrationVM *bool    `json:"assess_migration_vm,omitempty"`
	ConfigOut         string   `json:"config_out,omitempty"`
	Overwrite         *bool    `json:"overwrite,omitempty"`
	SourceImpact      string   `json:"source_impact,omitempty"`
	ExpectedWriteQPS  *float64 `json:"expected_write_qps,omitempty"`
}

// AssessConfig is the dedicated JSON configuration schema for `firesync assess start`.
type AssessConfig struct {
	SourceConnection     *SourceConnectionConfig `json:"source_connection,omitempty"`
	SourceConnectionFile string                  `json:"source_connection_file,omitempty"`
	Databases            []string                `json:"databases,omitempty"`
	ExcludeDatabases     []string                `json:"exclude_databases,omitempty"`
	Duration             string                  `json:"duration,omitempty"`
	PollInterval         string                  `json:"poll_interval,omitempty"`
	Label                string                  `json:"label,omitempty"`
	WindowWeightHours    *float64                `json:"window_weight_hours,omitempty"`
	SampleDocs           *int                    `json:"sample_docs,omitempty"`
	MaxSampleTime        string                  `json:"max_sample_time,omitempty"`
	Compatibility        *bool                   `json:"compatibility,omitempty"`
	EnableProfiler       *bool                   `json:"enable_profiler,omitempty"`
	ProfilerSampleRate   *float64                `json:"profiler_sample_rate,omitempty"`
	EnableChangeStreams  *bool                   `json:"enable_changestreams,omitempty"`
	WatchBurstDuration   string                  `json:"watch_burst_duration,omitempty"`
	WatchBurstInterval   string                  `json:"watch_burst_interval,omitempty"`
	WatchMaxEvents       *int                    `json:"watch_max_events,omitempty"`
	WatchFullDocument    *bool                   `json:"watch_full_document,omitempty"`
	MongoLogFile         string                  `json:"mongo_log_file,omitempty"`
	SourceDir            string                  `json:"source_dir,omitempty"`
	AnonymizeNames       *bool                   `json:"anonymize_names,omitempty"`
	AnonymizeSalt        string                  `json:"anonymize_salt,omitempty"`
	Out                  string                  `json:"out,omitempty"`
	ReportOut            string                  `json:"report_out,omitempty"`
	RecommendConfig      *RecommendAssessConfig  `json:"recommend_config,omitempty"`
}

// ParsedDurations holds parsed Go durations from string fields in AssessConfig.
type ParsedDurations struct {
	Duration           *time.Duration
	PollInterval       *time.Duration
	MaxSampleTime      *time.Duration
	WatchBurstDuration *time.Duration
	WatchBurstInterval *time.Duration
}

// LoadedConfig represents a validated config loaded by `firesync assess --config`,
// normalized to the shared SourceConnection plus optional AssessConfig overrides.
type LoadedConfig struct {
	SourceKind             string // "assess", "source_connection", or "migrate"
	SourceURI              string
	AllowInsecureTransport bool
	Databases              []string
	FullDocumentMode       string
	Assess                 *AssessConfig
	Durations              ParsedDurations
}

// Load reads and validates a JSON configuration file for `firesync assess`.
// It accepts:
//  1. A dedicated assess JSON config (with "source_connection" or "source_connection_file"),
//  2. A standalone shared source_connection JSON file ("connectionString" / "connectionStringFile"), or
//  3. An existing FireSync migrate JSON config ("databasePairs"), extracting only source connection
//     and database scope without connecting to the target database.
func Load(path string, allowInsecureOverride *bool) (*LoadedConfig, error) {
	cleanPath := filepath.Clean(strings.TrimSpace(path))
	data, err := os.ReadFile(cleanPath)
	if err != nil {
		return nil, fmt.Errorf("read config %q: %w", cleanPath, err)
	}
	var rawMap map[string]json.RawMessage
	if err := json.Unmarshal(data, &rawMap); err != nil {
		return nil, fmt.Errorf("parse JSON config %q: %w", cleanPath, err)
	}
	if _, hasPairs := rawMap["databasePairs"]; hasPairs {
		return loadFromMigrateJSON(cleanPath, allowInsecureOverride)
	}
	if isStandaloneSourceConnection(rawMap) {
		var sc SourceConnectionConfig
		if err := decodeStrictJSON(data, &sc); err != nil {
			return nil, fmt.Errorf("parse source_connection config %q: %w", cleanPath, err)
		}
		uri, allowInsecure, err := resolveSourceConnection(&sc, filepath.Dir(cleanPath), allowInsecureOverride)
		if err != nil {
			return nil, err
		}
		return &LoadedConfig{
			SourceKind:             "source_connection",
			SourceURI:              uri,
			AllowInsecureTransport: allowInsecure,
		}, nil
	}

	var cfg AssessConfig
	if err := decodeStrictJSON(data, &cfg); err != nil {
		return nil, fmt.Errorf("parse assess config %q: %w", cleanPath, err)
	}
	if cfg.SourceConnection != nil && strings.TrimSpace(cfg.SourceConnectionFile) != "" {
		return nil, fmt.Errorf("assess config %q cannot set both source_connection and source_connection_file", cleanPath)
	}
	baseDir := filepath.Dir(cleanPath)
	sc := cfg.SourceConnection
	scBaseDir := baseDir
	if strings.TrimSpace(cfg.SourceConnectionFile) != "" {
		scPath := resolveRelativePath(baseDir, cfg.SourceConnectionFile)
		scData, err := os.ReadFile(scPath)
		if err != nil {
			return nil, fmt.Errorf("read source_connection_file %q: %w", scPath, err)
		}
		var loadedSC SourceConnectionConfig
		if err := decodeStrictJSON(scData, &loadedSC); err != nil {
			return nil, fmt.Errorf("parse source_connection_file %q: %w", scPath, err)
		}
		sc = &loadedSC
		scBaseDir = filepath.Dir(scPath)
	}

	var uri string
	allowInsecure := false
	if allowInsecureOverride != nil {
		allowInsecure = *allowInsecureOverride
	}
	if sc != nil {
		uri, allowInsecure, err = resolveSourceConnection(sc, scBaseDir, allowInsecureOverride)
		if err != nil {
			return nil, err
		}
	}

	durations, err := parseDurations(&cfg)
	if err != nil {
		return nil, fmt.Errorf("assess config %q: %w", cleanPath, err)
	}

	return &LoadedConfig{
		SourceKind:             "assess",
		SourceURI:              uri,
		AllowInsecureTransport: allowInsecure,
		Databases:              append([]string(nil), cfg.Databases...),
		Assess:                 &cfg,
		Durations:              durations,
	}, nil
}

func isStandaloneSourceConnection(raw map[string]json.RawMessage) bool {
	if len(raw) == 0 {
		return false
	}
	hasConn := false
	for k := range raw {
		switch k {
		case "connectionString", "connectionStringFile":
			hasConn = true
		case "allowInsecureTransport":
		default:
			return false
		}
	}
	return hasConn
}

func loadFromMigrateJSON(path string, allowInsecureOverride *bool) (*LoadedConfig, error) {
	cfg, err := migrateconfig.LoadConfigWithOptions(path, migrateconfig.LoadOptions{
		AllowInsecureTransport: allowInsecureOverride,
	})
	if err != nil {
		return nil, fmt.Errorf("load migrate config %q: %w", path, err)
	}
	var uri string
	var dbs []string
	seen := make(map[string]bool)
	for _, pair := range cfg.DatabasePairs {
		if pair.Source.ConnectionString != "" {
			if uri == "" {
				uri = pair.Source.ConnectionString
			} else if uri != pair.Source.ConnectionString {
				return nil, fmt.Errorf("config %q defines multiple distinct source connectionStrings; pass --uri explicitly to choose one source cluster", path)
			}
		}
		if pair.Source.Database != "" && !seen[pair.Source.Database] {
			seen[pair.Source.Database] = true
			dbs = append(dbs, pair.Source.Database)
		}
	}
	return &LoadedConfig{
		SourceKind:             "migrate",
		SourceURI:              uri,
		AllowInsecureTransport: cfg.AllowInsecureTransport,
		Databases:              dbs,
		FullDocumentMode:       cfg.FullDocumentMode,
	}, nil
}

func resolveSourceConnection(sc *SourceConnectionConfig, baseDir string, allowInsecureOverride *bool) (string, bool, error) {
	inline := strings.TrimSpace(sc.ConnectionString)
	fileRef := strings.TrimSpace(sc.ConnectionStringFile)
	if inline != "" && fileRef != "" {
		return "", false, fmt.Errorf("source_connection cannot set both connectionString and connectionStringFile")
	}
	uri := inline
	if fileRef != "" {
		resolved := resolveRelativePath(baseDir, fileRef)
		raw, err := os.ReadFile(resolved)
		if err != nil {
			return "", false, fmt.Errorf("read source_connection.connectionStringFile %q: %w", resolved, err)
		}
		uri = strings.TrimSpace(string(raw))
		if uri == "" {
			return "", false, fmt.Errorf("source_connection.connectionStringFile %q is empty", resolved)
		}
		if strings.ContainsAny(uri, "\r\n") {
			return "", false, fmt.Errorf("source_connection.connectionStringFile %q must contain a single-line URI", resolved)
		}
	}
	allowInsecure := false
	if sc.AllowInsecureTransport != nil {
		allowInsecure = *sc.AllowInsecureTransport
	}
	if allowInsecureOverride != nil {
		allowInsecure = *allowInsecureOverride
	}
	return uri, allowInsecure, nil
}

func parseDurations(cfg *AssessConfig) (ParsedDurations, error) {
	var out ParsedDurations
	parseField := func(name, raw string) (*time.Duration, error) {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			return nil, nil
		}
		d, err := time.ParseDuration(trimmed)
		if err != nil {
			return nil, fmt.Errorf("invalid %s %q: %w", name, trimmed, err)
		}
		return &d, nil
	}
	var err error
	if out.Duration, err = parseField("duration", cfg.Duration); err != nil {
		return out, err
	}
	if out.PollInterval, err = parseField("poll_interval", cfg.PollInterval); err != nil {
		return out, err
	}
	if out.MaxSampleTime, err = parseField("max_sample_time", cfg.MaxSampleTime); err != nil {
		return out, err
	}
	if out.WatchBurstDuration, err = parseField("watch_burst_duration", cfg.WatchBurstDuration); err != nil {
		return out, err
	}
	if out.WatchBurstInterval, err = parseField("watch_burst_interval", cfg.WatchBurstInterval); err != nil {
		return out, err
	}
	return out, nil
}

func resolveRelativePath(baseDir, p string) string {
	trimmed := strings.TrimSpace(p)
	if trimmed == "" || filepath.IsAbs(trimmed) || baseDir == "" || baseDir == "." {
		return filepath.Clean(trimmed)
	}
	return filepath.Clean(filepath.Join(baseDir, trimmed))
}

func decodeStrictJSON(data []byte, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return fmt.Errorf("unexpected trailing JSON content")
	}
	return nil
}
