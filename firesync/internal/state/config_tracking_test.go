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
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestEpochConfigFileName_UsesSnapshotFilename(t *testing.T) {
	if EpochConfigFileName != "config-snapshot.json" {
		t.Errorf("EpochConfigFileName = %q, want %q", EpochConfigFileName, "config-snapshot.json")
	}
}

func TestBuildJobIdentity_MatchesEquivalentURIsAndRejectsInvalidEquality(t *testing.T) {
	idA, err := BuildJobIdentity(
		"mongodb://userA:passA@B.example.com:27017,a.example.com/ignored?tls=true&authSource=admin",
		"AppDB",
		"",
		"mongodb+srv://dstUser:dstPass@Target.Example.NET/ignored?retryWrites=false",
		"TargetDB",
	)
	if err != nil {
		t.Fatalf("BuildJobIdentity(idA) error = %v", err)
	}
	if idA.SourceScheme != "mongodb" {
		t.Errorf("idA.SourceScheme = %q, want %q", idA.SourceScheme, "mongodb")
	}
	if wantSrcHosts := []string{"a.example.com:27017", "b.example.com:27017"}; !slices.Equal(idA.SourceHosts, wantSrcHosts) {
		t.Errorf("idA.SourceHosts = %v, want %v", idA.SourceHosts, wantSrcHosts)
	}
	if idA.TargetScheme != "mongodb+srv" {
		t.Errorf("idA.TargetScheme = %q, want %q", idA.TargetScheme, "mongodb+srv")
	}
	if wantDstHosts := []string{"target.example.net"}; !slices.Equal(idA.TargetHosts, wantDstHosts) {
		t.Errorf("idA.TargetHosts = %v, want %v", idA.TargetHosts, wantDstHosts)
	}

	idB, err := BuildJobIdentity(
		"mongodb://rotatedUser:newPass@a.example.com:27017,b.example.com/other?readPreference=secondary",
		"AppDB",
		"changestream",
		"mongodb+srv://otherUser:otherPass@target.example.net",
		"TargetDB",
	)
	if err != nil {
		t.Fatalf("BuildJobIdentity(idB) error = %v", err)
	}

	if !idA.Equal(idB) {
		t.Errorf("idA.Equal(idB) = false, want true\nidA=%+v\nidB=%+v", idA, idB)
	}
	if idA.CanonicalKey() == "" || idA.CanonicalKey() != idB.CanonicalKey() {
		t.Errorf("CanonicalKey mismatch: idA=%q idB=%q", idA.CanonicalKey(), idB.CanonicalKey())
	}

	// Database names are case-sensitive.
	idDifferentDB, err := BuildJobIdentity(
		"mongodb://a.example.com,b.example.com",
		"appdb",
		"changestream",
		"mongodb+srv://target.example.net",
		"TargetDB",
	)
	if err != nil {
		t.Fatalf("BuildJobIdentity(idDifferentDB) error = %v", err)
	}
	if idA.Equal(idDifferentDB) {
		t.Errorf("idA.Equal(idDifferentDB) = true, want false for case-different database names")
	}

	// Two invalid identities must never compare equal.
	invalidA := JobIdentity{SourceScheme: "http"}
	invalidB := JobIdentity{SourceScheme: "http"}
	if invalidA.Equal(invalidB) {
		t.Errorf("invalidA.Equal(invalidB) = true, want false")
	}
	if invalidA.CanonicalKey() != "" {
		t.Errorf("invalidA.CanonicalKey() = %q, want empty string", invalidA.CanonicalKey())
	}

	// Normalized() must return fresh host slices isolated from receiver mutations.
	norm, err := idA.Normalized()
	if err != nil {
		t.Fatalf("idA.Normalized() error = %v", err)
	}
	norm.SourceHosts[0] = "mutated.example.com:27017"
	norm.TargetHosts[0] = "mutated.example.net"
	if idA.SourceHosts[0] == "mutated.example.com:27017" {
		t.Errorf("Normalized() aliased SourceHosts backing array")
	}
	if idA.TargetHosts[0] == "mutated.example.net" {
		t.Errorf("Normalized() aliased TargetHosts backing array")
	}
}

func TestJobIdentity_NormalizedRejectsInvalidFields(t *testing.T) {
	validBase := func() JobIdentity {
		return JobIdentity{
			SourceScheme:      "mongodb",
			SourceHosts:       []string{"src.example.com:27017"},
			SourceDatabase:    "srcdb",
			ReplicationMethod: DefaultReplicationMethod,
			TargetScheme:      "mongodb+srv",
			TargetHosts:       []string{"dst.example.com"},
			TargetDatabase:    "dstdb",
		}
	}

	cases := []struct {
		name   string
		mutate func(*JobIdentity)
	}{
		{
			name:   "invalid_source_scheme",
			mutate: func(id *JobIdentity) { id.SourceScheme = "https" },
		},
		{
			name:   "empty_source_hosts",
			mutate: func(id *JobIdentity) { id.SourceHosts = nil },
		},
		{
			name:   "source_host_with_at_delimiter",
			mutate: func(id *JobIdentity) { id.SourceHosts = []string{"user@src.example.com:27017"} },
		},
		{
			name:   "source_host_with_question_delimiter",
			mutate: func(id *JobIdentity) { id.SourceHosts = []string{"src.example.com:27017?tls=true"} },
		},
		{
			name:   "source_host_with_hash_delimiter",
			mutate: func(id *JobIdentity) { id.SourceHosts = []string{"src.example.com:27017#frag"} },
		},
		{
			name:   "source_host_with_slash_delimiter",
			mutate: func(id *JobIdentity) { id.SourceHosts = []string{"src.example.com:27017/db"} },
		},
		{
			name:   "source_host_with_comma_delimiter",
			mutate: func(id *JobIdentity) { id.SourceHosts = []string{"a.example.com:27017,b.example.com:27017"} },
		},
		{
			name:   "blank_source_database",
			mutate: func(id *JobIdentity) { id.SourceDatabase = "   " },
		},
		{
			name:   "unsupported_replication_method",
			mutate: func(id *JobIdentity) { id.ReplicationMethod = "oplog" },
		},
		{
			name:   "invalid_target_scheme",
			mutate: func(id *JobIdentity) { id.TargetScheme = "http" },
		},
		{
			name:   "empty_target_hosts",
			mutate: func(id *JobIdentity) { id.TargetHosts = []string{} },
		},
		{
			name:   "srv_target_host_with_at_delimiter",
			mutate: func(id *JobIdentity) { id.TargetHosts = []string{"user@dst.example.com"} },
		},
		{
			name:   "srv_target_host_with_question_delimiter",
			mutate: func(id *JobIdentity) { id.TargetHosts = []string{"dst.example.com?tls=true"} },
		},
		{
			name:   "srv_target_host_with_hash_delimiter",
			mutate: func(id *JobIdentity) { id.TargetHosts = []string{"dst.example.com#frag"} },
		},
		{
			name:   "srv_target_host_with_slash_delimiter",
			mutate: func(id *JobIdentity) { id.TargetHosts = []string{"dst.example.com/db"} },
		},
		{
			name:   "srv_target_host_with_comma_delimiter",
			mutate: func(id *JobIdentity) { id.TargetHosts = []string{"a.example.com,b.example.com"} },
		},
		{
			name:   "blank_target_database",
			mutate: func(id *JobIdentity) { id.TargetDatabase = "" },
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			id := validBase()
			tc.mutate(&id)
			if _, err := id.Normalized(); err == nil {
				t.Errorf("Normalized() error = nil, want non-nil error for %+v", id)
			}
			if key := id.CanonicalKey(); key != "" {
				t.Errorf("CanonicalKey() = %q, want empty string", key)
			}
		})
	}
}

func TestBuildJobIdentity_RejectsInvalidInputsWithoutLeakingSecrets(t *testing.T) {
	const (
		secretUser  = "secret_identity_user"
		secretPass  = "s3cr3t_identity_pass"
		secretToken = "secret_identity_token"
	)

	validSrcURI := "mongodb://" + secretUser + ":" + secretPass + "@src.example.com:27017/app?token=" + secretToken
	validDstURI := "mongodb+srv://" + secretUser + ":" + secretPass + "@dst.example.com/app?token=" + secretToken

	cases := []struct {
		name              string
		srcURI            string
		srcDB             string
		replicationMethod string
		dstURI            string
		dstDB             string
	}{
		{
			name:              "invalid_source_uri",
			srcURI:            "https://" + secretUser + ":" + secretPass + "@src.example.com?token=" + secretToken,
			srcDB:             "app",
			replicationMethod: DefaultReplicationMethod,
			dstURI:            validDstURI,
			dstDB:             "app",
		},
		{
			name:              "invalid_target_uri",
			srcURI:            validSrcURI,
			srcDB:             "app",
			replicationMethod: DefaultReplicationMethod,
			dstURI:            "mongodb+srv://" + secretUser + ":" + secretPass + "@dst.example.com:27017?token=" + secretToken,
			dstDB:             "app",
		},
		{
			name:              "blank_source_database",
			srcURI:            validSrcURI,
			srcDB:             " ",
			replicationMethod: DefaultReplicationMethod,
			dstURI:            validDstURI,
			dstDB:             "app",
		},
		{
			name:              "blank_target_database",
			srcURI:            validSrcURI,
			srcDB:             "app",
			replicationMethod: DefaultReplicationMethod,
			dstURI:            validDstURI,
			dstDB:             "",
		},
		{
			name:              "unsupported_replication_method",
			srcURI:            validSrcURI,
			srcDB:             "app",
			replicationMethod: "oplog",
			dstURI:            validDstURI,
			dstDB:             "app",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := BuildJobIdentity(tc.srcURI, tc.srcDB, tc.replicationMethod, tc.dstURI, tc.dstDB)
			assertNoSentinels(t, err, secretUser, secretPass, secretToken)
		})
	}
}

func TestJobScope_HashIsCanonicalAcrossOrderAndNilVsEmptySlices(t *testing.T) {
	scopeNil := JobScope{
		Collections:                 nil,
		Indexes:                     nil,
		FullDocumentMode:            "",
		IncrementalStreamPartitions: 0,
	}
	scopeEmpty := JobScope{
		Collections:                 []CollectionScope{},
		Indexes:                     []IndexSyncScope{},
		FullDocumentMode:            DefaultFullDocumentMode,
		IncrementalStreamPartitions: 1,
	}

	hashNil, err := scopeNil.Hash()
	if err != nil {
		t.Fatalf("scopeNil.Hash() error = %v", err)
	}
	hashEmpty, err := scopeEmpty.Hash()
	if err != nil {
		t.Fatalf("scopeEmpty.Hash() error = %v", err)
	}
	if err := ValidateScopeHash(hashNil); err != nil {
		t.Fatalf("ValidateScopeHash(%q) error = %v", hashNil, err)
	}
	if hashNil != hashEmpty {
		t.Errorf("nil vs empty scope hash mismatch: %q != %q", hashNil, hashEmpty)
	}

	scopeOrderA := JobScope{
		Collections: []CollectionScope{
			{SourceCollection: "users", TargetCollection: "users_dst", UpsertMode: true},
			{SourceCollection: "orders", TargetCollection: "orders_dst"},
		},
		Indexes: []IndexSyncScope{
			{SourceCollection: "users", IndexNames: []string{"idx_b", "idx_a", "idx_b"}},
			{SourceCollection: "orders", IndexNames: nil},
		},
		FullDocumentMode:            "whenAvailable",
		IncrementalStreamPartitions: 4,
	}
	scopeOrderB := JobScope{
		Collections: []CollectionScope{
			{SourceCollection: "orders", TargetCollection: "orders_dst"},
			{SourceCollection: "users", TargetCollection: "users_dst", UpsertMode: true},
		},
		Indexes: []IndexSyncScope{
			{SourceCollection: "orders", IndexNames: []string{}},
			{SourceCollection: "users", IndexNames: []string{"idx_a", "idx_b"}},
		},
		FullDocumentMode:            "whenAvailable",
		IncrementalStreamPartitions: 4,
	}

	hashA, err := scopeOrderA.Hash()
	if err != nil {
		t.Fatalf("scopeOrderA.Hash() error = %v", err)
	}
	hashB, err := scopeOrderB.Hash()
	if err != nil {
		t.Fatalf("scopeOrderB.Hash() error = %v", err)
	}
	if hashA != hashB {
		t.Errorf("reordered equivalent scope hash mismatch: %q != %q", hashA, hashB)
	}
	if diffs := DiffJobScopes(scopeOrderA, scopeOrderB); len(diffs) != 0 {
		t.Errorf("DiffJobScopes(equivalent) = %+v, want empty", diffs)
	}
}

func TestJobScope_NormalizedRejectsInvalidInputs(t *testing.T) {
	cases := []struct {
		name  string
		scope JobScope
	}{
		{
			name: "blank_source_collection",
			scope: JobScope{
				Collections: []CollectionScope{{SourceCollection: " ", TargetCollection: "dst"}},
			},
		},
		{
			name: "blank_target_collection",
			scope: JobScope{
				Collections: []CollectionScope{{SourceCollection: "src", TargetCollection: ""}},
			},
		},
		{
			name: "duplicate_source_collection",
			scope: JobScope{
				Collections: []CollectionScope{
					{SourceCollection: "orders", TargetCollection: "orders_a"},
					{SourceCollection: "orders", TargetCollection: "orders_b"},
				},
			},
		},
		{
			name: "blank_index_source_collection",
			scope: JobScope{
				Indexes: []IndexSyncScope{{SourceCollection: "", IndexNames: []string{"idx_a"}}},
			},
		},
		{
			name: "blank_index_name",
			scope: JobScope{
				Indexes: []IndexSyncScope{{SourceCollection: "orders", IndexNames: []string{"idx_a", " "}}},
			},
		},
		{
			name: "duplicate_index_source_collection",
			scope: JobScope{
				Indexes: []IndexSyncScope{
					{SourceCollection: "orders", IndexNames: []string{"idx_a"}},
					{SourceCollection: "orders", IndexNames: []string{"idx_b"}},
				},
			},
		},
		{
			name: "invalid_full_document_mode",
			scope: JobScope{
				FullDocumentMode: "invalidMode",
			},
		},
		{
			name: "negative_stream_partitions",
			scope: JobScope{
				IncrementalStreamPartitions: -1,
			},
		},
		{
			name: "blank_exclude_collection",
			scope: JobScope{
				ExcludeCollections: []string{"tmp", " "},
			},
		},
		{
			name: "blank_rename_key",
			scope: JobScope{
				RenameCollections: map[string]string{" ": "dst"},
			},
		},
		{
			name: "blank_rename_value",
			scope: JobScope{
				RenameCollections: map[string]string{"src": ""},
			},
		},
		{
			name: "blank_after_backfill_index_name",
			scope: JobScope{
				AfterBackfillIndexes: []IndexSyncScope{{SourceCollection: "orders", IndexNames: []string{""}}},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := tc.scope.Normalized(); err == nil {
				t.Errorf("Normalized() error = nil, want non-nil error")
			}
			if _, err := tc.scope.Hash(); err == nil {
				t.Errorf("Hash() error = nil, want non-nil error")
			}
		})
	}
}

func TestJobScope_EveryBucket2FieldFlipsHashAndProducesExactDiff(t *testing.T) {
	base := testJobScope()
	baseHash, err := base.Hash()
	if err != nil {
		t.Fatalf("base.Hash() error = %v", err)
	}

	mutations := []struct {
		field  string
		mutate func(*JobScope)
	}{
		{
			field: "collections",
			mutate: func(s *JobScope) {
				s.Collections = []CollectionScope{{SourceCollection: "orders", TargetCollection: "orders"}}
			},
		},
		{
			field: "excludeCollections",
			mutate: func(s *JobScope) {
				s.ExcludeCollections = []string{"tmp_exports"}
			},
		},
		{
			field: "renameCollections",
			mutate: func(s *JobScope) {
				s.RenameCollections = map[string]string{"customers": "app_customers"}
			},
		},
		{
			field:  "upsertMode",
			mutate: func(s *JobScope) { s.UpsertMode = true },
		},
		{
			field:  "syncAllIndexes",
			mutate: func(s *JobScope) { s.SyncAllIndexes = true },
		},
		{
			field:  "indexOnly",
			mutate: func(s *JobScope) { s.IndexOnly = true },
		},
		{
			field: "indexes",
			mutate: func(s *JobScope) {
				s.Indexes = []IndexSyncScope{{SourceCollection: "orders", IndexNames: []string{"idx_ts"}}}
			},
		},
		{
			field: "afterBackfillIndexes",
			mutate: func(s *JobScope) {
				s.AfterBackfillIndexes = []IndexSyncScope{{SourceCollection: "orders", IndexNames: []string{"idx_after"}}}
			},
		},
		{
			field:  "dropEmptyFieldNames",
			mutate: func(s *JobScope) { s.DropEmptyFieldNames = true },
		},
		{
			field:  "convertLongFieldNamesInNestedDocs",
			mutate: func(s *JobScope) { s.ConvertLongFieldNamesInNestedDocs = true },
		},
		{
			field:  "convertInvalidIds",
			mutate: func(s *JobScope) { s.ConvertInvalidIds = false },
		},
		{
			field:  "fullDocumentMode",
			mutate: func(s *JobScope) { s.FullDocumentMode = "required" },
		},
		{
			field:  "incrementalStreamPartitions",
			mutate: func(s *JobScope) { s.IncrementalStreamPartitions = 4 },
		},
	}

	for _, m := range mutations {
		t.Run(m.field, func(t *testing.T) {
			next := base
			m.mutate(&next)

			nextHash, err := next.Hash()
			if err != nil {
				t.Fatalf("next.Hash() error = %v", err)
			}
			if nextHash == baseHash {
				t.Errorf("mutating %q did not change ScopeHash (%s)", m.field, baseHash)
			}

			diffs := DiffJobScopes(base, next)
			if len(diffs) != 1 {
				t.Fatalf("DiffJobScopes() len = %d (%+v), want 1", len(diffs), diffs)
			}
			if diffs[0].Field != m.field {
				t.Errorf("diff field = %q, want %q", diffs[0].Field, m.field)
			}
			if diffs[0].Old == diffs[0].New {
				t.Errorf("diff old == new (%q), want distinct values", diffs[0].Old)
			}
		})
	}
}

func TestValidateScopeHash_RejectsInvalidFormats(t *testing.T) {
	validHash, err := testJobScope().Hash()
	if err != nil {
		t.Fatalf("Hash() error = %v", err)
	}
	if err := ValidateScopeHash(validHash); err != nil {
		t.Fatalf("ValidateScopeHash(%q) error = %v, want nil", validHash, err)
	}

	cases := []struct {
		name string
		hash string
	}{
		{name: "empty", hash: ""},
		{name: "missing_prefix", hash: strings.TrimPrefix(validHash, "sha256:")},
		{name: "wrong_prefix", hash: "md5:" + strings.TrimPrefix(validHash, "sha256:")},
		{name: "uppercase_hex", hash: "sha256:" + strings.ToUpper(strings.TrimPrefix(validHash, "sha256:"))},
		{name: "too_short", hash: validHash[:len(validHash)-1]},
		{name: "too_long", hash: validHash + "a"},
		{name: "non_hex", hash: validHash[:len(validHash)-1] + "z"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidateScopeHash(tc.hash); err == nil {
				t.Errorf("ValidateScopeHash(%q) error = nil, want non-nil error", tc.hash)
			}
		})
	}
}

func TestEpochConfigSnapshot_PersistsWithoutCredentialsAndDetectsTamperOnDrift(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "state")
	store := openTestStore(t, stateDir)

	const (
		secretPass  = "super_secret_password"
		secretToken = "secret_query_token"
	)

	identity, err := BuildJobIdentity(
		"mongodb://admin:"+secretPass+"@src.example.com:27017/app?authMechanismProperties=TOKEN:"+secretToken,
		"app",
		DefaultReplicationMethod,
		"mongodb+srv://dstuser:"+secretPass+"@dst.example.com/app?tls=true",
		"app",
	)
	if err != nil {
		t.Fatalf("BuildJobIdentity() error = %v", err)
	}

	oldScope := testJobScope()
	oldHash, err := oldScope.Hash()
	if err != nil {
		t.Fatalf("oldScope.Hash() error = %v", err)
	}

	jobID, _, err := store.EnsureJobEpoch(identity, oldScope, testJobTuning())
	if err != nil {
		t.Fatalf("EnsureJobEpoch() error = %v", err)
	}

	configPath, err := store.EpochConfigPath(jobID, 1)
	if err != nil {
		t.Fatalf("EpochConfigPath() error = %v", err)
	}
	assertPOSIXPerm(t, configPath, FilePerm)
	assertNoTempFiles(t, filepath.Dir(configPath))

	rawJSON := string(mustReadFile(t, configPath))
	for _, forbidden := range []string{secretPass, secretToken, "connectionString", "password"} {
		if strings.Contains(rawJSON, forbidden) {
			t.Errorf("config-snapshot.json leaked forbidden string %q", forbidden)
		}
	}

	loaded, ok, err := store.LoadEpochConfig(jobID, 1)
	if err != nil || !ok {
		t.Fatalf("LoadEpochConfig() = (%+v, %v, %v), want ok=true, err=nil", loaded, ok, err)
	}
	if loaded.ScopeHash != oldHash || !loaded.Identity.Equal(identity) {
		t.Errorf("loaded snapshot mismatch: got hash=%q identity=%+v", loaded.ScopeHash, loaded.Identity)
	}

	// Happy-path drift error includes field-level diffs and wraps ErrScopeDrift.
	newScope := oldScope
	newScope.UpsertMode = true

	err = store.VerifyJobScope(jobID, newScope)
	var driftErr *ScopeDriftError
	if !errors.As(err, &driftErr) || !errors.Is(err, ErrScopeDrift) {
		t.Fatalf("VerifyJobScope(drifted) error = %v, want *ScopeDriftError wrapping ErrScopeDrift", err)
	}
	if driftErr.ConfigErr != nil {
		t.Fatalf("driftErr.ConfigErr = %v, want nil", driftErr.ConfigErr)
	}
	if len(driftErr.Diffs) != 1 || driftErr.Diffs[0].Field != "upsertMode" {
		t.Errorf("driftErr.Diffs = %+v, want single upsertMode diff", driftErr.Diffs)
	}
	if !strings.Contains(driftErr.Error(), "upsertMode: false -> true") {
		t.Errorf("driftErr.Error() = %q, want field diff", driftErr.Error())
	}

	// Tampered config-snapshot.json (scope mutated while scopeHash left stale) fails closed on both LoadEpochConfig and VerifyJobScope.
	var tampered map[string]any
	if err := json.Unmarshal([]byte(rawJSON), &tampered); err != nil {
		t.Fatalf("json.Unmarshal(rawJSON) error = %v", err)
	}
	tamperedScope := tampered["scope"].(map[string]any)
	tamperedScope["upsertMode"] = true
	tamperedBytes, err := json.Marshal(tampered)
	if err != nil {
		t.Fatalf("json.Marshal(tampered) error = %v", err)
	}
	mustWriteFile(t, configPath, tamperedBytes, FilePerm)

	if _, _, err := store.LoadEpochConfig(jobID, 1); err == nil {
		t.Fatalf("LoadEpochConfig(tampered) error = nil, want non-nil error")
	}

	err = store.VerifyJobScope(jobID, newScope)
	var tamperDrift *ScopeDriftError
	if !errors.As(err, &tamperDrift) || !errors.Is(err, ErrScopeDrift) {
		t.Fatalf("VerifyJobScope(tampered) error = %v, want *ScopeDriftError wrapping ErrScopeDrift", err)
	}
	if tamperDrift.ConfigErr == nil {
		t.Fatalf("tamperDrift.ConfigErr = nil, want non-nil tamper error")
	}

	// Malformed JSON fails closed without echoing raw file contents on both LoadEpochConfig and VerifyJobScope.
	const rawLeakSentinel = "RAW_JSON_SECRET_SENTINEL_XYZ"
	mustWriteFile(t, configPath, []byte("{broken:"+rawLeakSentinel), FilePerm)

	_, _, loadCorruptErr := store.LoadEpochConfig(jobID, 1)
	assertNoSentinels(t, loadCorruptErr, rawLeakSentinel)

	err = store.VerifyJobScope(jobID, newScope)
	var corruptDrift *ScopeDriftError
	if !errors.As(err, &corruptDrift) || !errors.Is(err, ErrScopeDrift) {
		t.Fatalf("VerifyJobScope(corrupt) error = %v, want *ScopeDriftError wrapping ErrScopeDrift", err)
	}
	assertNoSentinels(t, corruptDrift.ConfigErr, rawLeakSentinel)
	assertNoSentinels(t, corruptDrift, rawLeakSentinel)

	// Symlinked config-snapshot.json fails closed on both LoadEpochConfig and VerifyJobScope.
	targetPath := filepath.Join(t.TempDir(), "real-config.json")
	mustWriteFile(t, targetPath, []byte(rawJSON), FilePerm)
	if err := os.Remove(configPath); err != nil {
		t.Fatalf("os.Remove(%q) error = %v", configPath, err)
	}
	createTestSymlink(t, targetPath, configPath)

	if _, _, err := store.LoadEpochConfig(jobID, 1); err == nil {
		t.Fatalf("LoadEpochConfig(symlink) error = nil, want non-nil error")
	}

	err = store.VerifyJobScope(jobID, newScope)
	var symlinkDrift *ScopeDriftError
	if !errors.As(err, &symlinkDrift) || !errors.Is(err, ErrScopeDrift) {
		t.Fatalf("VerifyJobScope(symlink) error = %v, want *ScopeDriftError wrapping ErrScopeDrift", err)
	}
	if symlinkDrift.ConfigErr == nil {
		t.Fatalf("symlinkDrift.ConfigErr = nil, want non-nil error for symlink")
	}
}

func TestScopeDriftError_Error_ActionableMultiLineFormat(t *testing.T) {
	const (
		guidanceFooter = "Run 'firesync reset' to archive the current run and start fresh with the new config, or revert the immutable changes above.\n" +
			"(Mutable runtime tuning such as worker counts requires no reset.)"
		secretPass  = "s3cr3tDriftPass"
		secretPass2 = "p@ss:secondSecret"
		secretToken = "fs-test-oauth-secret-token"
	)

	cases := []struct {
		name      string
		err       *ScopeDriftError
		want      string
		sentinels []string
	}{
		{
			name: "multi_diff",
			err: &ScopeDriftError{
				JobID:   "00000000-0000-4000-8000-000000000001",
				Epoch:   1,
				OldHash: "sha256:old",
				NewHash: "sha256:new",
				Diffs: []ScopeFieldDiff{
					{Field: "upsertMode", Old: "false", New: "true"},
					{Field: "incrementalStreamPartitions", Old: "1", New: "4"},
				},
			},
			want: "immutable config change detected for job 00000000-0000-4000-8000-000000000001 (epoch 1):\n" +
				"  - upsertMode: false -> true\n" +
				"  - incrementalStreamPartitions: 1 -> 4\n" +
				guidanceFooter,
		},
		{
			name: "missing_or_corrupt_config_sanitized",
			err: &ScopeDriftError{
				JobID:     "00000000-0000-4000-8000-000000000002",
				Epoch:     2,
				OldHash:   "sha256:aaa",
				NewHash:   "sha256:bbb",
				ConfigErr: errors.New("open mongodb://alice:" + secretPass + "@db.example.com:27017/app: permission denied\nraw-line"),
			},
			want: "immutable config change detected for job 00000000-0000-4000-8000-000000000002 (epoch 2):\n" +
				"  - scopeHash: sha256:aaa -> sha256:bbb\n" +
				"  - epoch config error: open mongodb://alice:*****@db.example.com:27017/app: permission denied raw-line\n" +
				guidanceFooter,
			sentinels: []string{secretPass},
		},
		{
			name: "missing_config_without_hashes_omits_scope_hash",
			err: &ScopeDriftError{
				JobID:     "00000000-0000-4000-8000-000000000003",
				Epoch:     1,
				ConfigErr: errors.New("epoch config file not found"),
			},
			want: "immutable config change detected for job 00000000-0000-4000-8000-000000000003 (epoch 1):\n" +
				"  - epoch config error: epoch config file not found\n" +
				guidanceFooter,
		},
		{
			name: "diffs_and_config_err",
			err: &ScopeDriftError{
				JobID:     "00000000-0000-4000-8000-000000000004",
				Epoch:     3,
				OldHash:   "sha256:old",
				NewHash:   "sha256:new",
				Diffs:     []ScopeFieldDiff{{Field: "indexOnly", Old: "false", New: "true"}},
				ConfigErr: errors.New("epoch config file not found"),
			},
			want: "immutable config change detected for job 00000000-0000-4000-8000-000000000004 (epoch 3):\n" +
				"  - indexOnly: false -> true\n" +
				"  - epoch config error: epoch config file not found\n" +
				guidanceFooter,
		},
		{
			name: "whitespace_only_config_err_uses_fallback",
			err: &ScopeDriftError{
				JobID:     "00000000-0000-4000-8000-000000000005",
				Epoch:     1,
				ConfigErr: errors.New(" \n\t "),
			},
			want: "immutable config change detected for job 00000000-0000-4000-8000-000000000005 (epoch 1):\n" +
				"  - epoch config error: unknown error\n" +
				guidanceFooter,
		},
		{
			name: "multi_uri_compact_json_sanitized",
			err: &ScopeDriftError{
				JobID:     "00000000-0000-4000-8000-000000000006",
				Epoch:     2,
				ConfigErr: errors.New(`invalid config: {"source":"mongodb://src:27017/app","target":"mongodb://access_token:` + secretToken + `@uid.firestore.goog:443/prod"}`),
			},
			want: "immutable config change detected for job 00000000-0000-4000-8000-000000000006 (epoch 2):\n" +
				`  - epoch config error: invalid config: {"source":"mongodb://src:27017/app","target":"mongodb://access_token:*****@uid.firestore.goog:443/prod"}` + "\n" +
				guidanceFooter,
			sentinels: []string{secretToken},
		},
		{
			name: "multi_uri_two_credentialed_no_whitespace",
			err: &ScopeDriftError{
				JobID:     "00000000-0000-4000-8000-000000000007",
				Epoch:     2,
				ConfigErr: errors.New(`src="mongodb://alice:` + secretPass + `@h1:27017",dst="mongodb+srv://bob:` + secretPass2 + `@h2.example.net/db"`),
			},
			want: "immutable config change detected for job 00000000-0000-4000-8000-000000000007 (epoch 2):\n" +
				`  - epoch config error: src="mongodb://alice:*****@h1:27017",dst="mongodb+srv://bob:*****@h2.example.net/db"` + "\n" +
				guidanceFooter,
			sentinels: []string{secretPass, secretPass2},
		},
		{
			name: "three_uris_in_single_token_sanitized",
			err: &ScopeDriftError{
				JobID:     "00000000-0000-4000-8000-000000000008",
				Epoch:     2,
				ConfigErr: errors.New("file:///tmp/cfg.json:mongodb://alice:" + secretPass + "@h1:27017/db,mongodb://bob:" + secretPass2 + "@h2:27017/db"),
			},
			want: "immutable config change detected for job 00000000-0000-4000-8000-000000000008 (epoch 2):\n" +
				"  - epoch config error: file:///tmp/cfg.json:mongodb://alice:*****@h1:27017/db,mongodb://bob:*****@h2:27017/db\n" +
				guidanceFooter,
			sentinels: []string{secretPass, secretPass2},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.err.Error()
			if strings.HasPrefix(got, "Error: ") {
				t.Errorf("Error() has unexpected leading \"Error: \" prefix: %q", got)
			}
			if got != tc.want {
				t.Errorf("Error() mismatch\ngot:\n%s\nwant:\n%s", got, tc.want)
			}
			assertNoSentinels(t, tc.err, tc.sentinels...)
		})
	}

	t.Run("nil_receiver", func(t *testing.T) {
		var nilErr *ScopeDriftError
		if got := nilErr.Error(); got != ErrScopeDrift.Error() {
			t.Errorf("(*ScopeDriftError)(nil).Error() = %q, want %q", got, ErrScopeDrift.Error())
		}
	})

	t.Run("errors_is_and_as", func(t *testing.T) {
		var err error = &ScopeDriftError{
			JobID: "00000000-0000-4000-8000-000000000004",
			Epoch: 1,
		}
		if !errors.Is(err, ErrScopeDrift) {
			t.Errorf("errors.Is(err, ErrScopeDrift) = false, want true")
		}
		var target *ScopeDriftError
		if !errors.As(err, &target) {
			t.Fatalf("errors.As(err, &target) = false, want true")
		}
		if target.JobID != "00000000-0000-4000-8000-000000000004" {
			t.Errorf("target.JobID = %q, want %q", target.JobID, "00000000-0000-4000-8000-000000000004")
		}
	})
}
