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

package migration

import (
	"strings"
	"testing"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/firesyncrules"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

func TestValidatePrePostImageRequirements(t *testing.T) {
	log := logger.New()

	collections := []config.CollectionConfig{
		{SourceCollection: "users", TargetCollection: "users"},
		{SourceCollection: "orders", TargetCollection: "orders"},
	}

	testCases := []struct {
		name             string
		mode             string
		statusMap        map[string]bool
		expectAllEnabled bool
		expectErr        bool
		errSubstring     string
	}{
		{
			name:             "RequiredMode_AllEnabled_Passes",
			mode:             "required",
			statusMap:        map[string]bool{"users": true, "orders": true},
			expectAllEnabled: true,
			expectErr:        false,
		},
		{
			name:             "RequiredMode_MissingCollection_FailsFast",
			mode:             "required",
			statusMap:        map[string]bool{"users": true, "orders": false},
			expectAllEnabled: false,
			expectErr:        true,
			errSubstring:     "pre/post-images are NOT enabled on: [orders]",
		},
		{
			name:             "WhenAvailableMode_Missing_WarnsAndReturnsAllEnabledFalse",
			mode:             "whenAvailable",
			statusMap:        map[string]bool{"users": true, "orders": false},
			expectAllEnabled: false,
			expectErr:        false,
		},
		{
			name:             "WhenAvailableMode_AllEnabled_ReturnsAllEnabledTrue",
			mode:             "whenAvailable",
			statusMap:        map[string]bool{"users": true, "orders": true},
			expectAllEnabled: true,
			expectErr:        false,
		},
		{
			name:             "UpdateLookupMode_Missing_ReturnsAllEnabledFalse",
			mode:             "updateLookup",
			statusMap:        map[string]bool{"users": false, "orders": false},
			expectAllEnabled: false,
			expectErr:        false,
		},
		{
			name:             "UpdateLookupMode_AllEnabled_ReturnsAllEnabledTrue",
			mode:             "updateLookup",
			statusMap:        map[string]bool{"users": true, "orders": true},
			expectAllEnabled: true,
			expectErr:        false,
		},
		{
			name:             "DefaultMode_EmptyString_DefaultsToUpdateLookup",
			mode:             "",
			statusMap:        map[string]bool{"users": false, "orders": false},
			expectAllEnabled: false,
			expectErr:        false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			mode := strings.ToLower(tc.mode)
			if mode == "" {
				mode = "updatelookup"
			}
			allEnabled, err := validatePrePostImageRequirements("testdb", collections, tc.statusMap, mode, log)
			if tc.expectErr {
				if err == nil {
					t.Fatalf("expected error, but got nil")
				}
				if !strings.Contains(err.Error(), tc.errSubstring) {
					t.Errorf("expected error containing %q, got %q", tc.errSubstring, err.Error())
				}
			} else {
				if err != nil {
					t.Fatalf("expected no error, got: %v", err)
				}
			}
			if allEnabled != tc.expectAllEnabled {
				t.Errorf("expected allEnabled=%v, got %v", tc.expectAllEnabled, allEnabled)
			}
		})
	}
}

func TestParsePostImageExpiration(t *testing.T) {
	testCases := []struct {
		name        string
		res         bson.M
		expectSec   float64
		expectIsSet bool
	}{
		{
			name: "StandardClusterParametersPrimitiveA",
			res: bson.M{
				"clusterParameters": primitive.A{
					bson.M{
						"_id": "changeStreamOptions",
						"preAndPostImages": bson.M{
							"expireAfterSeconds": int32(1800),
						},
					},
				},
				"ok": 1,
			},
			expectSec:   1800,
			expectIsSet: true,
		},
		{
			name: "StandardClusterParametersSliceInterface",
			res: bson.M{
				"clusterParameters": []interface{}{
					bson.M{
						"_id": "changeStreamOptions",
						"preAndPostImages": bson.M{
							"expireAfterSeconds": float64(3600),
						},
					},
				},
				"ok": 1,
			},
			expectSec:   3600,
			expectIsSet: true,
		},
		{
			name: "FallbackDirectChangeStreamOptionsMap",
			res: bson.M{
				"changeStreamOptions": bson.M{
					"preAndPostImages": bson.M{
						"expireAfterSeconds": int64(900),
					},
				},
				"ok": 1,
			},
			expectSec:   900,
			expectIsSet: true,
		},
		{
			name: "ExpireAfterSecondsOff",
			res: bson.M{
				"clusterParameters": primitive.A{
					bson.M{
						"_id": "changeStreamOptions",
						"preAndPostImages": bson.M{
							"expireAfterSeconds": "off",
						},
					},
				},
				"ok": 1,
			},
			expectSec:   0,
			expectIsSet: false,
		},
		{
			name: "NoPreAndPostImages",
			res: bson.M{
				"clusterParameters": primitive.A{
					bson.M{
						"_id": "otherParameter",
					},
				},
				"ok": 1,
			},
			expectSec:   0,
			expectIsSet: false,
		},
		{
			name:        "EmptyResponse",
			res:         bson.M{},
			expectSec:   0,
			expectIsSet: false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			sec, isSet := parsePostImageExpiration(tc.res)
			if isSet != tc.expectIsSet {
				t.Fatalf("expected isSet=%v, got %v", tc.expectIsSet, isSet)
			}
			if sec != tc.expectSec {
				t.Fatalf("expected sec=%v, got %v", tc.expectSec, sec)
			}
		})
	}
}

func TestParseMongoVersion(t *testing.T) {
	tests := []struct {
		name      string
		buildInfo bson.M
		want      firesyncrules.MongoVersion
		wantErr   bool
	}{
		{
			name:      "versionArray_primitiveA",
			buildInfo: bson.M{"versionArray": primitive.A{int32(4), int32(0), int32(21), int32(0)}, "version": "4.0.21"},
			want:      firesyncrules.MongoVersion{Major: 4, Minor: 0, Patch: 21},
		},
		{
			name:      "versionArray_sliceInterface",
			buildInfo: bson.M{"versionArray": []interface{}{7, 0, 14, 0}},
			want:      firesyncrules.MongoVersion{Major: 7, Minor: 0, Patch: 14},
		},
		{
			name:      "version_string_with_prerelease_suffix",
			buildInfo: bson.M{"version": "4.4.2-rc0"},
			want:      firesyncrules.MongoVersion{Major: 4, Minor: 4, Patch: 2},
		},
		{
			name:      "version_string_with_build_metadata",
			buildInfo: bson.M{"version": "6.0.15+ent"},
			want:      firesyncrules.MongoVersion{Major: 6, Minor: 0, Patch: 15},
		},
		{
			name:      "missing_fields",
			buildInfo: bson.M{"ok": 1},
			wantErr:   true,
		},
		{
			name:      "invalid_version_string",
			buildInfo: bson.M{"version": "invalid"},
			wantErr:   true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseMongoVersion(tc.buildInfo)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("parseMongoVersion() error = nil, want non-nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("parseMongoVersion() unexpected error = %v", err)
			}
			if got != tc.want {
				t.Fatalf("parseMongoVersion() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestValidateMongoServerVersion(t *testing.T) {
	log := logger.New()
	tests := []struct {
		name    string
		ver     firesyncrules.MongoVersion
		mode    string
		wantErr bool
	}{
		{name: "3.6_rejected", ver: firesyncrules.MongoVersion{Major: 3, Minor: 6, Patch: 23}, mode: "updatelookup", wantErr: true},
		{name: "4.0.20_rejected", ver: firesyncrules.MongoVersion{Major: 4, Minor: 0, Patch: 20}, mode: "updatelookup", wantErr: true},
		{name: "4.0.21_accepted", ver: firesyncrules.MongoVersion{Major: 4, Minor: 0, Patch: 21}, mode: "updatelookup", wantErr: false},
		{name: "4.1.0_odd_dev_rejected", ver: firesyncrules.MongoVersion{Major: 4, Minor: 1, Patch: 0}, mode: "updatelookup", wantErr: true},
		{name: "4.2.9_rejected", ver: firesyncrules.MongoVersion{Major: 4, Minor: 2, Patch: 9}, mode: "updatelookup", wantErr: true},
		{name: "4.2.10_accepted", ver: firesyncrules.MongoVersion{Major: 4, Minor: 2, Patch: 10}, mode: "updatelookup", wantErr: false},
		{name: "4.3.0_odd_dev_rejected", ver: firesyncrules.MongoVersion{Major: 4, Minor: 3, Patch: 0}, mode: "updatelookup", wantErr: true},
		{name: "4.4.1_rejected", ver: firesyncrules.MongoVersion{Major: 4, Minor: 4, Patch: 1}, mode: "updatelookup", wantErr: true},
		{name: "4.4.2_accepted", ver: firesyncrules.MongoVersion{Major: 4, Minor: 4, Patch: 2}, mode: "updatelookup", wantErr: false},
		{name: "5.0.0_updatelookup_accepted", ver: firesyncrules.MongoVersion{Major: 5, Minor: 0, Patch: 0}, mode: "updatelookup", wantErr: false},
		{name: "5.0.0_default_accepted", ver: firesyncrules.MongoVersion{Major: 5, Minor: 0, Patch: 0}, mode: "default", wantErr: false},
		{name: "5.0.30_whenavailable_rejected", ver: firesyncrules.MongoVersion{Major: 5, Minor: 0, Patch: 30}, mode: "whenavailable", wantErr: true},
		{name: "5.0.30_required_rejected", ver: firesyncrules.MongoVersion{Major: 5, Minor: 0, Patch: 30}, mode: "required", wantErr: true},
		{name: "4.4.2_whenavailable_rejected", ver: firesyncrules.MongoVersion{Major: 4, Minor: 4, Patch: 2}, mode: "whenavailable", wantErr: true},
		{name: "6.0.0_whenavailable_accepted", ver: firesyncrules.MongoVersion{Major: 6, Minor: 0, Patch: 0}, mode: "whenavailable", wantErr: false},
		{name: "6.0.0_required_accepted", ver: firesyncrules.MongoVersion{Major: 6, Minor: 0, Patch: 0}, mode: "required", wantErr: false},
		{name: "7.0.14_accepted", ver: firesyncrules.MongoVersion{Major: 7, Minor: 0, Patch: 14}, mode: "required", wantErr: false},
		{name: "8.0.4_accepted", ver: firesyncrules.MongoVersion{Major: 8, Minor: 0, Patch: 4}, mode: "updatelookup", wantErr: false},
		{name: "9.0.0_warn_and_accepted", ver: firesyncrules.MongoVersion{Major: 9, Minor: 0, Patch: 0}, mode: "updatelookup", wantErr: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := validateMongoServerVersion(tc.ver, tc.mode, log)
			if tc.wantErr && err == nil {
				t.Fatalf("validateMongoServerVersion(%s, %q) = nil, want error", tc.ver, tc.mode)
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("validateMongoServerVersion(%s, %q) unexpected error = %v", tc.ver, tc.mode, err)
			}
		})
	}
}

func TestValidateSourceTopology(t *testing.T) {
	tests := []struct {
		name        string
		helloRes    bson.M
		wantSharded bool
		wantErr     bool
	}{
		{
			name:        "replica_set",
			helloRes:    bson.M{"isWritablePrimary": true, "setName": "rs0"},
			wantSharded: false,
			wantErr:     false,
		},
		{
			name:        "sharded_mongos",
			helloRes:    bson.M{"isWritablePrimary": true, "msg": "isdbgrid"},
			wantSharded: true,
			wantErr:     false,
		},
		{
			name:     "standalone_rejected",
			helloRes: bson.M{"isWritablePrimary": true, "ismaster": true},
			wantErr:  true,
		},
		{
			name:     "empty_rejected",
			helloRes: bson.M{},
			wantErr:  true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotSharded, err := validateSourceTopology(tc.helloRes)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("validateSourceTopology() error = nil, want error")
				}
				return
			}
			if err != nil {
				t.Fatalf("validateSourceTopology() unexpected error = %v", err)
			}
			if gotSharded != tc.wantSharded {
				t.Fatalf("validateSourceTopology() isSharded = %v, want %v", gotSharded, tc.wantSharded)
			}
		})
	}
}
