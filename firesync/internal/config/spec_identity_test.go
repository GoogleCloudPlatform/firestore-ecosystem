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

package config_test

import (
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/config"
)

func baseTestSyncSpec() config.SyncSpec {
	return config.SyncSpec{
		StateDir: filepath.Join("runs", "state-a"),
		Source: config.EndpointConfig{
			ConnectionStringFile: filepath.Join("secrets", "source-a.uri"),
			Database:             "orders",
		},
		Target: config.EndpointConfig{
			ConnectionStringFile: filepath.Join("secrets", "target-a.uri"),
			Database:             "orders-db",
		},
		Collections: config.CollectionsConfig{
			Include: []string{"orders", "customers"},
			Rename:  map[string]string{"customers": "app_customers"},
		},
	}
}

func TestSyncSpecIdentity_EquivalentSpecsMatch(t *testing.T) {
	base := baseTestSyncSpec()
	baseID := base.Identity()
	baseFP := baseID.Fingerprint()

	if len(baseFP) != 64 || baseFP != strings.ToLower(baseFP) {
		t.Fatalf("Fingerprint() = %q (len %d), want 64-char lowercase hex SHA-256", baseFP, len(baseFP))
	}

	tests := []struct {
		name   string
		mutate func(*config.SyncSpec)
	}{
		{
			name: "different stateDir",
			mutate: func(s *config.SyncSpec) {
				s.StateDir = filepath.Join("other", "nested", "state-b")
			},
		},
		{
			name: "different connectionStringFile paths",
			mutate: func(s *config.SyncSpec) {
				s.Source.ConnectionStringFile = filepath.Join("rotated", "source-b.uri")
				s.Target.ConnectionStringFile = filepath.Join("rotated", "target-b.uri")
			},
		},
		{
			name: "reordered include list",
			mutate: func(s *config.SyncSpec) {
				s.Collections.Include = []string{"customers", "orders"}
			},
		},
		{
			name: "duplicate include entries",
			mutate: func(s *config.SyncSpec) {
				s.Collections.Include = []string{"orders", "customers", "orders"}
			},
		},
		{
			name: "no-op identity rename entry",
			mutate: func(s *config.SyncSpec) {
				s.Collections.Rename = map[string]string{
					"customers": "app_customers",
					"orders":    "orders",
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			variant := baseTestSyncSpec()
			tc.mutate(&variant)

			gotID := variant.Identity()
			if !baseID.Equal(gotID) || !gotID.Equal(baseID) {
				t.Errorf("Equal mismatch for %s: base=%+v got=%+v", tc.name, baseID, gotID)
			}
			if gotFP := gotID.Fingerprint(); gotFP != baseFP {
				t.Errorf("Fingerprint(%s) = %q, want %q", tc.name, gotFP, baseFP)
			}
			if diff := cmp.Diff(baseID, gotID); diff != "" {
				t.Errorf("canonical Identity(%s) mismatch (-want +got):\n%s", tc.name, diff)
			}
		})
	}
}

func TestSyncSpecIdentity_EmptyIncludeAndRenameNormalizedToNil(t *testing.T) {
	omitted := config.SyncSpec{
		Source: config.EndpointConfig{Database: "orders"},
		Target: config.EndpointConfig{Database: "orders-db"},
	}

	omittedID := omitted.Identity()
	omittedFP := omittedID.Fingerprint()
	if omittedID.Include != nil || omittedID.Rename != nil {
		t.Fatalf("omitted.Identity() = %#v, want nil Include and nil Rename", omittedID)
	}

	rawJSON, err := json.Marshal(omittedID)
	if err != nil {
		t.Fatalf("json.Marshal(omittedID) failed: %v", err)
	}
	if strings.Contains(string(rawJSON), `"include"`) || strings.Contains(string(rawJSON), `"rename"`) {
		t.Errorf("json.Marshal(omittedID) = %s, want include and rename omitted", rawJSON)
	}

	cases := []struct {
		name string
		spec config.SyncSpec
	}{
		{
			name: "explicit empty slice and map",
			spec: config.SyncSpec{
				Source: config.EndpointConfig{Database: "orders"},
				Target: config.EndpointConfig{Database: "orders-db"},
				Collections: config.CollectionsConfig{
					Include: []string{},
					Rename:  map[string]string{},
				},
			},
		},
		{
			name: "identity renames only",
			spec: config.SyncSpec{
				Source: config.EndpointConfig{Database: "orders"},
				Target: config.EndpointConfig{Database: "orders-db"},
				Collections: config.CollectionsConfig{
					Include: []string{},
					Rename:  map[string]string{"orders": "orders", "customers": "customers"},
				},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotID := tc.spec.Identity()
			if gotID.Include != nil || gotID.Rename != nil {
				t.Errorf("Identity() = %#v, want nil Include and nil Rename", gotID)
			}
			if !omittedID.Equal(gotID) {
				t.Errorf("omittedID.Equal(gotID) = false, want true")
			}
			if gotFP := gotID.Fingerprint(); gotFP != omittedFP {
				t.Errorf("Fingerprint() = %q, want %q", gotFP, omittedFP)
			}
		})
	}
}

func TestSyncSpecIdentity_UncanonicalizedManualValues(t *testing.T) {
	canonical := config.SyncSpecIdentity{
		SourceDatabase: "orders",
		TargetDatabase: "orders-db",
		Include:        []string{"customers", "orders"},
		Rename:         map[string]string{"customers": "app_customers"},
	}
	uncanonical := config.SyncSpecIdentity{
		SourceDatabase: "orders",
		TargetDatabase: "orders-db",
		Include:        []string{"orders", "customers", "orders"},
		Rename:         map[string]string{"orders": "orders", "customers": "app_customers"},
	}

	if !canonical.Equal(uncanonical) || !uncanonical.Equal(canonical) {
		t.Fatalf("Equal failed for manually constructed uncanonicalized SyncSpecIdentity")
	}
	if got, want := uncanonical.Fingerprint(), canonical.Fingerprint(); got != want {
		t.Fatalf("Fingerprint(uncanonical) = %q, want %q", got, want)
	}

	// Verify Equal/Fingerprint did not mutate the caller's slice or map.
	wantOrigInclude := []string{"orders", "customers", "orders"}
	if diff := cmp.Diff(wantOrigInclude, uncanonical.Include); diff != "" {
		t.Errorf("uncanonical.Include was mutated (-want +got):\n%s", diff)
	}
	if _, ok := uncanonical.Rename["orders"]; !ok {
		t.Errorf("uncanonical.Rename was mutated: missing identity entry")
	}

	nilEmpty := config.SyncSpecIdentity{
		SourceDatabase: "orders",
		TargetDatabase: "orders-db",
	}
	sliceEmpty := config.SyncSpecIdentity{
		SourceDatabase: "orders",
		TargetDatabase: "orders-db",
		Include:        []string{},
		Rename:         map[string]string{"a": "a"},
	}
	if !nilEmpty.Equal(sliceEmpty) {
		t.Errorf("nilEmpty.Equal(sliceEmpty) = false, want true")
	}
	if got, want := sliceEmpty.Fingerprint(), nilEmpty.Fingerprint(); got != want {
		t.Errorf("Fingerprint(sliceEmpty) = %q, want %q", got, want)
	}
}

func TestSyncSpecIdentity_JSONRoundTrip(t *testing.T) {
	cases := []struct {
		name      string
		id        config.SyncSpecIdentity
		wantEmpty bool
	}{
		{
			name: "populated identity",
			id: config.SyncSpecIdentity{
				SourceDatabase: "orders",
				TargetDatabase: "orders-db",
				Include:        []string{"customers", "orders"},
				Rename:         map[string]string{"customers": "app_customers"},
			},
		},
		{
			name:      "zero-value identity",
			id:        config.SyncSpecIdentity{},
			wantEmpty: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			data, err := json.Marshal(tc.id)
			if err != nil {
				t.Fatalf("json.Marshal(%s) failed: %v", tc.name, err)
			}
			if tc.wantEmpty {
				if strings.Contains(string(data), `"include"`) || strings.Contains(string(data), `"rename"`) {
					t.Errorf("json.Marshal(zero) = %s, want include and rename omitted", data)
				}
			}

			var decoded config.SyncSpecIdentity
			if err := json.Unmarshal(data, &decoded); err != nil {
				t.Fatalf("json.Unmarshal(%s) failed: %v", tc.name, err)
			}
			if !tc.id.Equal(decoded) {
				t.Errorf("round-tripped Equal(%s) = false: orig=%+v decoded=%+v", tc.name, tc.id, decoded)
			}
			if got, want := decoded.Fingerprint(), tc.id.Fingerprint(); got != want {
				t.Errorf("round-tripped Fingerprint(%s) = %q, want %q", tc.name, got, want)
			}
			if diff := cmp.Diff(tc.id, decoded); diff != "" {
				t.Errorf("round-tripped SyncSpecIdentity(%s) mismatch (-want +got):\n%s", tc.name, diff)
			}
		})
	}
}

func TestSyncSpecIdentity_DistinctScopesDiffer(t *testing.T) {
	baseID := baseTestSyncSpec().Identity()
	baseFP := baseID.Fingerprint()

	tests := []struct {
		name   string
		mutate func(*config.SyncSpec)
	}{
		{
			name:   "changed source database",
			mutate: func(s *config.SyncSpec) { s.Source.Database = "orders_v2" },
		},
		{
			name:   "changed target database",
			mutate: func(s *config.SyncSpec) { s.Target.Database = "orders-db-2" },
		},
		{
			name:   "added include collection",
			mutate: func(s *config.SyncSpec) { s.Collections.Include = []string{"orders", "customers", "invoices"} },
		},
		{
			name:   "removed include collection",
			mutate: func(s *config.SyncSpec) { s.Collections.Include = []string{"customers"} },
		},
		{
			name:   "all collections vs explicit include subset",
			mutate: func(s *config.SyncSpec) { s.Collections.Include = nil },
		},
		{
			name:   "changed rename target",
			mutate: func(s *config.SyncSpec) { s.Collections.Rename = map[string]string{"customers": "buyers"} },
		},
		{
			name: "added effective rename",
			mutate: func(s *config.SyncSpec) {
				s.Collections.Rename = map[string]string{
					"customers": "app_customers",
					"orders":    "app_orders",
				}
			},
		},
		{
			name:   "removed effective rename",
			mutate: func(s *config.SyncSpec) { s.Collections.Rename = nil },
		},
		{
			name: "swap rename",
			mutate: func(s *config.SyncSpec) {
				s.Collections.Rename = map[string]string{
					"customers": "orders",
					"orders":    "customers",
				}
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			variant := baseTestSyncSpec()
			tc.mutate(&variant)

			gotID := variant.Identity()
			if baseID.Equal(gotID) || gotID.Equal(baseID) {
				t.Errorf("Equal(%s) = true, want false", tc.name)
			}
			if gotFP := gotID.Fingerprint(); gotFP == baseFP {
				t.Errorf("Fingerprint(%s) collided with base %q", tc.name, baseFP)
			}
		})
	}
}

func TestSyncSpecIdentity_ClonesCollections(t *testing.T) {
	spec := config.SyncSpec{
		Source: config.EndpointConfig{Database: "orders"},
		Target: config.EndpointConfig{Database: "orders-db"},
		Collections: config.CollectionsConfig{
			Include: []string{"orders", "customers"},
			Rename:  map[string]string{"customers": "app_customers"},
		},
	}
	id := spec.Identity()
	wantFP := id.Fingerprint()

	spec.Collections.Include[0] = "mutated"
	spec.Collections.Rename["customers"] = "mutated_target"
	spec.Collections.Rename["extra"] = "extra_target"

	want := config.SyncSpecIdentity{
		SourceDatabase: "orders",
		TargetDatabase: "orders-db",
		Include:        []string{"customers", "orders"},
		Rename:         map[string]string{"customers": "app_customers"},
	}
	if diff := cmp.Diff(want, id); diff != "" {
		t.Fatalf("Identity() was aliased to SyncSpec (-want +got):\n%s", diff)
	}
	if gotFP := id.Fingerprint(); gotFP != wantFP {
		t.Errorf("Fingerprint() changed after mutating SyncSpec: got %q, want %q", gotFP, wantFP)
	}
}
