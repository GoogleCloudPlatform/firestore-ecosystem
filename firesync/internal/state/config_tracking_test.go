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

func TestParseEndpointURI_NormalizesValidOfflineURIs(t *testing.T) {
	cases := []struct {
		name       string
		rawURI     string
		wantScheme string
		wantHosts  []string
	}{
		{
			name:       "default_port_and_lowercasing",
			rawURI:     "  MONGODB://HostA.Example.COM/appdb?tls=true&retryWrites=false#frag  ",
			wantScheme: "mongodb",
			wantHosts:  []string{"hosta.example.com:27017"},
		},
		{
			name:       "strips_userinfo_with_at_and_colon_in_password",
			rawURI:     "mongodb://alice:p@ss:w0rd@node2.example.com:27018,node1.example.com/db?authMechanism=SCRAM-SHA-256",
			wantScheme: "mongodb",
			wantHosts:  []string{"node1.example.com:27017", "node2.example.com:27018"},
		},
		{
			name:       "deduplicates_and_sorts_hosts",
			rawURI:     "mongodb://HOSTB.example.com:27017,hosta.example.com,hostb.example.com",
			wantScheme: "mongodb",
			wantHosts:  []string{"hosta.example.com:27017", "hostb.example.com:27017"},
		},
		{
			name:       "canonicalizes_ipv6_shorthand_and_ports",
			rawURI:     "mongodb://[0:0::1],[2001:0db8::0001]:27019/test",
			wantScheme: "mongodb",
			wantHosts:  []string{"[2001:db8::1]:27019", "[::1]:27017"},
		},
		{
			name:       "ipv4_with_explicit_port",
			rawURI:     "mongodb://127.0.0.1:27020",
			wantScheme: "mongodb",
			wantHosts:  []string{"127.0.0.1:27020"},
		},
		{
			name:       "mongodb_srv_offline_lowercased",
			rawURI:     "MongoDB+SRV://user:secret@Cluster.Internal.Example/mydb?tls=true&authSource=admin",
			wantScheme: "mongodb+srv",
			wantHosts:  []string{"cluster.internal.example"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotScheme, gotHosts, err := ParseEndpointURI(tc.rawURI)
			if err != nil {
				t.Fatalf("ParseEndpointURI() error = %v, want nil", err)
			}
			if gotScheme != tc.wantScheme {
				t.Errorf("scheme = %q, want %q", gotScheme, tc.wantScheme)
			}
			if !slices.Equal(gotHosts, tc.wantHosts) {
				t.Errorf("hosts = %v, want %v", gotHosts, tc.wantHosts)
			}
		})
	}
}

func TestParseEndpointURI_RejectsInvalidURIsWithoutLeakingSecrets(t *testing.T) {
	const (
		secretUser  = "secret_user_sentinel"
		secretPass  = "s3cr3t@p@ss_sentinel"
		secretToken = "oauth2_token_sentinel"
	)

	cases := []struct {
		name   string
		rawURI string
	}{
		{name: "empty", rawURI: "   "},
		{name: "missing_scheme_separator", rawURI: secretUser + ":" + secretPass + "@host.example.com"},
		{name: "unsupported_scheme", rawURI: "https://" + secretUser + ":" + secretPass + "@host.example.com?token=" + secretToken},
		{name: "missing_host", rawURI: "mongodb://" + secretUser + ":" + secretPass + "@/db?token=" + secretToken},
		{name: "empty_host_segment", rawURI: "mongodb://" + secretUser + ":" + secretPass + "@host1.example.com,,host2.example.com"},
		{name: "embedded_whitespace", rawURI: "mongodb://" + secretUser + ":" + secretPass + "@host1.example.com, host2.example.com"},
		{name: "empty_port", rawURI: "mongodb://" + secretUser + ":" + secretPass + "@host.example.com:/db?token=" + secretToken},
		{name: "leading_zero_port", rawURI: "mongodb://" + secretUser + ":" + secretPass + "@host.example.com:027017"},
		{name: "zero_port", rawURI: "mongodb://" + secretUser + ":" + secretPass + "@host.example.com:0"},
		{name: "plus_signed_port", rawURI: "mongodb://" + secretUser + ":" + secretPass + "@host.example.com:+27017"},
		{name: "minus_signed_port", rawURI: "mongodb://" + secretUser + ":" + secretPass + "@host.example.com:-27017"},
		{name: "non_digit_port", rawURI: "mongodb://" + secretUser + ":" + secretPass + "@host.example.com:2701a"},
		{name: "port_above_65535", rawURI: "mongodb://" + secretUser + ":" + secretPass + "@host.example.com:65536"},
		{name: "unbracketed_ipv6", rawURI: "mongodb://" + secretUser + ":" + secretPass + "@2001:db8::1"},
		{name: "unclosed_ipv6_bracket", rawURI: "mongodb://" + secretUser + ":" + secretPass + "@[::1:27017"},
		{name: "non_ipv6_in_brackets", rawURI: "mongodb://" + secretUser + ":" + secretPass + "@[127.0.0.1]:27017"},
		{name: "srv_multi_host", rawURI: "mongodb+srv://" + secretUser + ":" + secretPass + "@h1.example.com,h2.example.com"},
		{name: "srv_with_port", rawURI: "mongodb+srv://" + secretUser + ":" + secretPass + "@cluster.example.com:27017"},
		{name: "srv_with_brackets", rawURI: "mongodb+srv://" + secretUser + ":" + secretPass + "@[cluster.example.com]"},
		{name: "srv_leading_dot", rawURI: "mongodb+srv://" + secretUser + ":" + secretPass + "@.cluster.example.com"},
		{name: "srv_trailing_dot", rawURI: "mongodb+srv://" + secretUser + ":" + secretPass + "@cluster.example.com."},
		{name: "srv_consecutive_dots", rawURI: "mongodb+srv://" + secretUser + ":" + secretPass + "@cluster..example.com"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := ParseEndpointURI(tc.rawURI)
			assertNoSentinels(t, err, secretUser, secretPass, secretToken)
		})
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
			t.Errorf("config.json leaked forbidden string %q", forbidden)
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

	// Tampered config.json (scope mutated while scopeHash left stale) fails closed on both LoadEpochConfig and VerifyJobScope.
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

	// Symlinked config.json fails closed on both LoadEpochConfig and VerifyJobScope.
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
