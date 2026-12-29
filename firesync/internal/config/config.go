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

// Package config loads, strictly decodes, and validates FireSync v1
// YAML and JSON configuration files.
package config

import (
	"errors"
	"fmt"
	"strings"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/telemetry"
)

// Default shared logging settings matching the FireSync v1 schemas.
const (
	DefaultLoggingLevel                = logger.LevelInfo
	DefaultLoggingStatsIntervalMinutes = 5
)

// Config holds loaded FireSync v1 configurations, with one field per config file.
type Config struct {
	Sync *SyncConfig `yaml:"sync,omitempty" json:"sync,omitempty"`
}

// EndpointConfig identifies a MongoDB-compatible endpoint and database without
// embedding credentials inline.
type EndpointConfig struct {
	ConnectionStringFile string `yaml:"connectionStringFile" json:"connectionStringFile"`
	Database             string `yaml:"database" json:"database"`
}

// LoggingConfig controls log verbosity, optional file output, and periodic stats logs.
type LoggingConfig struct {
	Level                string `yaml:"level" json:"level"`
	File                 string `yaml:"file" json:"file"`
	StatsIntervalMinutes int    `yaml:"statsIntervalMinutes" json:"statsIntervalMinutes"`
}

// TelemetryConfig configures optional HTTP /status metrics and JSON file snapshots.
type TelemetryConfig struct {
	HTTPAddr         string `yaml:"httpAddr" json:"httpAddr"`
	AllowNonLoopback bool   `yaml:"allowNonLoopback" json:"allowNonLoopback"`
	MetricsFile      string `yaml:"metricsFile" json:"metricsFile"`
}

// Validate checks every populated config section in c. Returns a descriptive error
// when c is nil or no sub-config is populated.
func (c *Config) Validate() error {
	if c == nil {
		return errors.New("config must not be nil")
	}
	if c.Sync == nil {
		return errors.New("config has no populated sub-configuration")
	}
	return c.Sync.Validate()
}

func defaultLoggingConfig() LoggingConfig {
	return LoggingConfig{
		Level:                DefaultLoggingLevel,
		StatsIntervalMinutes: DefaultLoggingStatsIntervalMinutes,
	}
}

func validateEndpoint(section string, ep EndpointConfig) error {
	if strings.TrimSpace(ep.ConnectionStringFile) == "" {
		return fmt.Errorf("%s.connectionStringFile must not be empty", section)
	}
	if strings.TrimSpace(ep.Database) == "" {
		return fmt.Errorf("%s.database must not be empty", section)
	}
	return nil
}

func validateLogging(l LoggingConfig) error {
	switch l.Level {
	case logger.LevelDebug, logger.LevelInfo, logger.LevelWarn, logger.LevelError:
	default:
		return fmt.Errorf("logging.level must be one of debug, info, warn, error; got %q", l.Level)
	}
	if l.File != "" && strings.TrimSpace(l.File) == "" {
		return errors.New("logging.file must not be whitespace-only")
	}
	if l.StatsIntervalMinutes < 1 {
		return fmt.Errorf("logging.statsIntervalMinutes must be >= 1, got %d", l.StatsIntervalMinutes)
	}
	return nil
}

func validateTelemetry(t TelemetryConfig) error {
	// Empty httpAddr disables the HTTP metrics server even when allowNonLoopback is true.
	if t.HTTPAddr != "" {
		if err := telemetry.ValidateListenAddr(t.HTTPAddr, t.AllowNonLoopback); err != nil {
			return fmt.Errorf("telemetry.httpAddr: %w", err)
		}
	}
	if t.MetricsFile != "" && strings.TrimSpace(t.MetricsFile) == "" {
		return errors.New("telemetry.metricsFile must not be whitespace-only")
	}
	return nil
}
