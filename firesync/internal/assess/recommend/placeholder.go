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

package recommend

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/atomicfile"
	assessconfig "github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
)

const (
	// PlaceholderSchemaStatus marks --config-out JSON output as a temporary placeholder
	// until the final FireSync migration config schema is finalized.
	PlaceholderSchemaStatus = "placeholder"

	// PlaceholderConfigNotice explains the temporary status of --config-out output.
	PlaceholderConfigNotice = "Placeholder recommended migration configuration output. The final FireSync migration configuration schema is pending finalization; use these sizing recommendations as a reference when configuring your migration."
)

// PlaceholderMigrationConfig is the temporary JSON structure written by --config-out.
// It shares the assess source_connection block and exposes computed sizing parameters
// without coupling to an unfinalized migration config schema.
type PlaceholderMigrationConfig struct {
	SchemaStatus          string                              `json:"schema_status"`
	Notice                string                              `json:"notice"`
	SourceConnection      assessconfig.SourceConnectionConfig `json:"source_connection"`
	RecommendedVM         VMSizingAdvice                      `json:"recommended_vm"`
	RecommendedParameters config.Config                       `json:"recommended_parameters"`
}

// BuildPlaceholderConfig constructs a credential-safe placeholder JSON payload from rec.
func BuildPlaceholderConfig(rec *Result) *PlaceholderMigrationConfig {
	if rec == nil {
		return nil
	}
	allowInsecure := rec.Config.AllowInsecureTransport
	sourceURI := PlaceholderSourceSRVURI
	if len(rec.Config.DatabasePairs) > 0 && rec.Config.DatabasePairs[0].Source.ConnectionString != "" {
		sourceURI = rec.Config.DatabasePairs[0].Source.ConnectionString
	}
	return &PlaceholderMigrationConfig{
		SchemaStatus: PlaceholderSchemaStatus,
		Notice:       PlaceholderConfigNotice,
		SourceConnection: assessconfig.SourceConnectionConfig{
			ConnectionString:       sourceURI,
			AllowInsecureTransport: &allowInsecure,
		},
		RecommendedVM:         rec.RecommendedVM,
		RecommendedParameters: rec.Config,
	}
}

// WritePlaceholderConfigFile atomically writes the placeholder recommendation JSON to path
// with owner-only (0600) permissions. Refuses to overwrite existing files unless allowOverwrite is true.
func WritePlaceholderConfigFile(path string, rec *Result, allowOverwrite bool) error {
	if rec == nil {
		return fmt.Errorf("recommendation result must not be nil")
	}
	cleanPath := filepath.Clean(path)
	payload := BuildPlaceholderConfig(rec)
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(payload); err != nil {
		return fmt.Errorf("marshal placeholder config JSON: %w", err)
	}
	return writeAtomicConfigBytes(cleanPath, buf.Bytes(), allowOverwrite)
}

func writeAtomicConfigBytes(clean string, raw []byte, allowOverwrite bool) error {
	const perm = os.FileMode(0o600)
	if existingInfo, statErr := os.Stat(clean); statErr == nil {
		if existingInfo.IsDir() {
			return fmt.Errorf("config output path %q is a directory", clean)
		}
		if !allowOverwrite {
			return fmt.Errorf("config output file %q already exists (pass --overwrite to replace it)", clean)
		}
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return fmt.Errorf("stat config output path %q: %w", clean, statErr)
	}

	if !allowOverwrite {
		if err := atomicfile.WriteExclusive(clean, raw, perm); err != nil {
			if errors.Is(err, os.ErrExist) {
				return fmt.Errorf("config output file %q already exists (pass --overwrite to replace it)", clean)
			}
			return err
		}
		return nil
	}
	if err := atomicfile.WriteReplace(clean, raw, perm); err != nil {
		return fmt.Errorf("replace config file %q: %w", clean, err)
	}
	return nil
}
