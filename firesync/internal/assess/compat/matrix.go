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

// Package compat evaluates zero-PII MongoDB workload captures against Firestore Enterprise
// MongoDB compatibility rules and FireSync source migration prerequisites.
package compat

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"slices"
	"sync"
)

//go:embed compat_matrix.json
var embeddedMatrixJSON []byte

// MatrixLimits holds Firestore Enterprise documented structural and quota limits.
type MatrixLimits struct {
	MaxDocumentBytes           int64 `json:"max_document_bytes"`
	MaxFieldValueBytes         int64 `json:"max_field_value_bytes"`
	MaxNestingDepth            int   `json:"max_nesting_depth"`
	MaxCollectionNameBytes     int   `json:"max_collection_name_bytes"`
	MaxFieldNameBytes          int   `json:"max_field_name_bytes"`
	MaxFieldPathBytes          int   `json:"max_field_path_bytes"`
	MaxIDBytes                 int64 `json:"max_id_bytes"`
	MaxIndexesPerDatabase      int   `json:"max_indexes_per_database"`
	MaxIndexEntriesPerDocument int   `json:"max_index_entries_per_document"`
	MaxFieldsPerIndex          int   `json:"max_fields_per_index"`
	MaxIndexEntryBytes         int64 `json:"max_index_entry_bytes"`
	MaxTTLConfigsPerDatabase   int   `json:"max_ttl_configs_per_database"`
}

// FeatureSpec records the support status and user-facing remediation note for a MongoDB feature.
type FeatureSpec struct {
	Category string `json:"category,omitempty"`
	Status   string `json:"status"` // "supported", "partial", "unsupported"
	Note     string `json:"note,omitempty"`
}

// Matrix represents the embedded Firestore Enterprise MongoDB 8.0 compatibility catalog.
type Matrix struct {
	SchemaVersion             string                 `json:"schema_version"`
	MatrixVersion             string                 `json:"matrix_version"`
	MongoDBAPIVersion         string                 `json:"mongodb_api_version"`
	Source                    string                 `json:"source"`
	Limits                    MatrixLimits           `json:"limits"`
	UnsupportedBSONTypes      map[string]string      `json:"unsupported_bson_types"`
	SupportedIDTypes          []string               `json:"supported_id_types"`
	IndexTypes                map[string]FeatureSpec `json:"index_types"`
	IndexProperties           map[string]FeatureSpec `json:"index_properties"`
	Operators                 map[string]FeatureSpec `json:"operators"`
	Commands                  map[string]FeatureSpec `json:"commands"`
	UnsupportedCommandOptions map[string]string      `json:"unsupported_command_options"`

	supportedIDSet map[string]bool
}

var (
	defaultMatrixOnce sync.Once
	defaultMatrix     *Matrix
	defaultMatrixErr  error
)

// DefaultMatrix returns the embedded Firestore Enterprise MongoDB 8.0 compatibility catalog.
func DefaultMatrix() (*Matrix, error) {
	defaultMatrixOnce.Do(func() {
		var m Matrix
		if err := json.Unmarshal(embeddedMatrixJSON, &m); err != nil {
			defaultMatrixErr = fmt.Errorf("parse embedded compat_matrix.json: %w", err)
			return
		}
		m.supportedIDSet = make(map[string]bool, len(m.SupportedIDTypes))
		for _, t := range m.SupportedIDTypes {
			m.supportedIDSet[t] = true
		}
		defaultMatrix = &m
	})
	return defaultMatrix, defaultMatrixErr
}

// IsSupportedIDType reports whether bsonType is a supported top-level _id type.
func (m *Matrix) IsSupportedIDType(bsonType string) bool {
	if m == nil {
		return false
	}
	if m.supportedIDSet != nil {
		return m.supportedIDSet[bsonType]
	}
	return slices.Contains(m.SupportedIDTypes, bsonType)
}
