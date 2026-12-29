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

package config

import (
	"encoding/json"
	"math"
	"strings"
	"testing"
)

func TestSanitizeConnectionString(t *testing.T) {
	tests := []struct {
		name string
		uri  string
		want string
	}{
		{
			name: "standard_mongodb_with_path_and_query",
			uri:  "mongodb://alice:s3cr3t@db.example.com:27017/appdb?authSource=admin&tls=true",
			want: "mongodb://alice:*****@db.example.com:27017/appdb?authSource=admin&tls=true",
		},
		{
			name: "mongodb_srv_with_query",
			uri:  "mongodb+srv://appuser:top-secret@cluster0.example.net/orders?retryWrites=true&w=majority",
			want: "mongodb+srv://appuser:*****@cluster0.example.net/orders?retryWrites=true&w=majority",
		},
		{
			name: "firestore_iam_oauth_token",
			uri:  "mongodb://access_token:fake-oauth-access-token@12345678-abcd.firestore.goog:443/prod?loadBalanced=true&tls=true&authMechanism=PLAIN&retryWrites=false",
			want: "mongodb://access_token:*****@12345678-abcd.firestore.goog:443/prod?loadBalanced=true&tls=true&authMechanism=PLAIN&retryWrites=false",
		},
		{
			name: "password_with_at_and_colon",
			uri:  "mongodb://alice:p@ss:w0rd@db.example.com:27017/appdb",
			want: "mongodb://alice:*****@db.example.com:27017/appdb",
		},
		{
			name: "percent_encoded_password",
			uri:  "mongodb://alice:p%40ss%3Aw0rd%2F123@db.example.com:27017/appdb",
			want: "mongodb://alice:*****@db.example.com:27017/appdb",
		},
		{
			name: "empty_username",
			uri:  "mongodb://:secret@db.example.com:27017/appdb",
			want: "mongodb://:*****@db.example.com:27017/appdb",
		},
		{
			name: "empty_password",
			uri:  "mongodb://alice:@db.example.com:27017/appdb",
			want: "mongodb://alice:*****@db.example.com:27017/appdb",
		},
		{
			name: "username_only_no_colon",
			uri:  "mongodb://alice@db.example.com:27017/appdb?authMechanism=MONGODB-X509",
			want: "mongodb://alice@db.example.com:27017/appdb?authMechanism=MONGODB-X509",
		},
		{
			name: "credential_free_with_at_in_path",
			uri:  "mongodb://host:27017/tenant:1@db",
			want: "mongodb://host:27017/tenant:1@db",
		},
		{
			name: "credential_free_with_at_in_query_after_slash",
			uri:  "mongodb://host:27017/db?appName=user@example.com",
			want: "mongodb://host:27017/db?appName=user@example.com",
		},
		{
			name: "credential_free_with_at_in_query_without_slash",
			uri:  "mongodb://host:27017?appName=user@example.com",
			want: "mongodb://host:27017?appName=user@example.com",
		},
		{
			name: "credential_free_with_at_in_bare_fragment",
			uri:  "mongodb://host:27017#section:1@v2",
			want: "mongodb://host:27017#section:1@v2",
		},
		{
			name: "credential_bearing_and_at_in_query",
			uri:  "mongodb://alice:s3cr3t@host:27017/db?appName=ops@example.com",
			want: "mongodb://alice:*****@host:27017/db?appName=ops@example.com",
		},
		{
			name: "multihost_and_ipv6",
			uri:  "mongodb://u:p@h1:27017,[::1]:27017/db?replicaSet=rs0",
			want: "mongodb://u:*****@h1:27017,[::1]:27017/db?replicaSet=rs0",
		},
		{
			name: "uppercase_mongodb_scheme",
			uri:  "MONGODB://user:pass@host:27017/db",
			want: "MONGODB://user:*****@host:27017/db",
		},
		{
			name: "mixed_case_mongodb_srv_scheme",
			uri:  "MongoDB+SRV://user:pass@cluster.example.net/db",
			want: "MongoDB+SRV://user:*****@cluster.example.net/db",
		},
		{
			name: "empty_string",
			uri:  "",
			want: "",
		},
		{
			name: "bare_mongodb_scheme",
			uri:  "mongodb://",
			want: "mongodb://",
		},
		{
			name: "bare_mongodb_srv_scheme",
			uri:  "mongodb+srv://",
			want: "mongodb+srv://",
		},
		{
			name: "non_mongodb_string",
			uri:  "not-a-mongodb-uri",
			want: "not-a-mongodb-uri",
		},
		{
			name: "https_uri_redacted",
			uri:  "https://user:pass@example.com/path",
			want: "https://user:*****@example.com/path",
		},
		{
			name: "mistyped_scheme_redacted",
			uri:  "mongod://alice:s3cr3t@host:27017/db",
			want: "mongod://alice:*****@host:27017/db",
		},
		{
			name: "leading_whitespace_redacted",
			uri:  "  mongodb://alice:s3cr3t@host:27017/db",
			want: "  mongodb://alice:*****@host:27017/db",
		},
		{
			name: "missing_scheme_before_separator_redacted",
			uri:  "://alice:s3cr3t@host:27017/db",
			want: "://alice:*****@host:27017/db",
		},
		{
			name: "sensitive_query_params_with_amp_semicolon_and_hash_in_value",
			uri:  "mongodb://alice:s3cr3t@host:27017/db?tls=true&tlsCertificateKeyFilePassword=key-pass-99;sslClientCertificateKeyPassword=ssl-pass-88&authMechanismProperties=AWS_SESSION_TOKEN:aws-tok-77#tok-suffix",
			want: "mongodb://alice:*****@host:27017/db?tls=true&tlsCertificateKeyFilePassword=*****;sslClientCertificateKeyPassword=*****&authMechanismProperties=*****",
		},
		{
			name: "hash_inside_keyfile_password_before_next_param",
			uri:  "mongodb://alice:s3cr3t@host:27017/db?tls=false&tlsCertificateKeyFilePassword=part1#part2-secret&replicaSet=rs0",
			want: "mongodb://alice:*****@host:27017/db?tls=false&tlsCertificateKeyFilePassword=*****&replicaSet=rs0",
		},
		{
			name: "sensitive_query_params_without_userinfo",
			uri:  "mongodb://host:27017/db?tls=true&TLSCERTIFICATEKEYFILEPASSWORD=key-pass-99",
			want: "mongodb://host:27017/db?tls=true&TLSCERTIFICATEKEYFILEPASSWORD=*****",
		},
		{
			name: "percent_encoded_sensitive_query_key",
			uri:  "mongodb://host:27017/db?tls=true&tls%43ertificateKeyFilePassword=key-pass-99",
			want: "mongodb://host:27017/db?tls=true&tls%43ertificateKeyFilePassword=*****",
		},
		{
			name: "malformed_query_key_escape_masks_value",
			uri:  "mongodb://alice:s3cr3t@host:27017/db?tls=true&%ZZ=opaque-secret",
			want: "mongodb://alice:*****@host:27017/db?tls=true&%ZZ=*****",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := SanitizeConnectionString(tc.uri); got != tc.want {
				t.Errorf("SanitizeConnectionString(%q) = %q, want %q", tc.uri, got, tc.want)
			}
		})
	}
}

func TestRedactMongoConnectionString(t *testing.T) {
	tests := []struct {
		name string
		uri  string
		want string
	}{
		{
			name: "empty_string",
			uri:  "",
			want: "",
		},
		{
			name: "valid_mongodb_masks_password_and_sensitive_query_with_hash",
			uri:  "mongodb://alice:p@ss-123@host:27017/db?tls=true&tlsCertificateKeyFilePassword=key-pass-99#part2-secret",
			want: "mongodb://alice:*****@host:27017/db?tls=true&tlsCertificateKeyFilePassword=*****",
		},
		{
			name: "valid_mongodb_srv_masks_password_and_auth_props_with_hash",
			uri:  "mongodb+srv://bob:srv-secret@cluster.example.net/db?authMechanismProperties=AWS_SESSION_TOKEN:tok-77#tok-secret",
			want: "mongodb+srv://bob:*****@cluster.example.net/db?authMechanismProperties=*****",
		},
		{
			name: "raw_non_uri_token_redacted",
			uri:  "oauth2.fake-secret-token",
			want: "[REDACTED]",
		},
		{
			name: "bearer_scheme_redacted",
			uri:  "bearer://secret-bearer-token",
			want: "[REDACTED]",
		},
		{
			name: "https_scheme_redacted",
			uri:  "https://api-token@example.com/path",
			want: "[REDACTED]",
		},
		{
			name: "missing_at_authority_redacted",
			uri:  "mongodb://alice:missing-at-secret",
			want: "[REDACTED]",
		},
		{
			name: "unescaped_slash_in_password_redacted",
			uri:  "mongodb://alice:pa/ss@host:27017/db",
			want: "[REDACTED]",
		},
		{
			name: "numeric_password_prefix_before_slash_redacted",
			uri:  "mongodb://alice:1234/secret-pw@host:27017/orders?tls=false",
			want: "[REDACTED]",
		},
		{
			name: "numeric_password_prefix_before_question_mark_redacted",
			uri:  "mongodb://alice:1234?secret-pw@host:27017/orders",
			want: "[REDACTED]",
		},
		{
			name: "numeric_password_prefix_before_hash_redacted",
			uri:  "mongodb://alice:1234#secret-pw@host:27017/orders",
			want: "[REDACTED]",
		},
		{
			name: "hostless_srv_redacted",
			uri:  "mongodb+srv://alice:secret@",
			want: "[REDACTED]",
		},
		{
			name: "srv_with_port_redacted",
			uri:  "mongodb+srv://alice:secret@cluster.example.net:27017/db",
			want: "[REDACTED]",
		},
		{
			name: "srv_with_multiple_hosts_redacted",
			uri:  "mongodb+srv://alice:secret@h1.example.net,h2.example.net/db",
			want: "[REDACTED]",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := RedactMongoConnectionString(tc.uri); got != tc.want {
				t.Errorf("RedactMongoConnectionString(%q) = %q, want %q", tc.uri, got, tc.want)
			}
		})
	}
}

func TestConfigSanitized(t *testing.T) {
	t.Run("nil_receiver", func(t *testing.T) {
		var cfg *Config
		if got := cfg.Sanitized(); got != nil {
			t.Fatalf("(*Config)(nil).Sanitized() = %#v, want nil", got)
		}
	})

	t.Run("nil_vs_empty_database_pairs", func(t *testing.T) {
		nilPairsCfg := &Config{SaveThreshold: 42}
		gotNil := nilPairsCfg.Sanitized()
		if gotNil.DatabasePairs != nil {
			t.Errorf("Sanitized().DatabasePairs = %#v, want nil", gotNil.DatabasePairs)
		}
		if gotNil.SaveThreshold != 42 {
			t.Errorf("Sanitized().SaveThreshold = %d, want 42", gotNil.SaveThreshold)
		}

		emptyPairsCfg := &Config{
			SaveThreshold: 42,
			DatabasePairs: []DatabasePair{},
		}
		gotEmpty := emptyPairsCfg.Sanitized()
		if gotEmpty.DatabasePairs == nil || len(gotEmpty.DatabasePairs) != 0 {
			t.Errorf("Sanitized().DatabasePairs = %#v, want non-nil empty slice", gotEmpty.DatabasePairs)
		}
	})

	t.Run("masks_multiple_pairs_without_mutating_original", func(t *testing.T) {
		origSrc1 := "mongodb://alice:secret1@src1.example.com:27017/db1?replicaSet=rs0"
		origDst1 := "mongodb://access_token:token1@uid1.firestore.goog:443/db1?tls=true"
		origSrc2 := "mongodb+srv://bob:secret2@src2.example.net/db2"
		origDst2 := "mongodb://host2:27017/db2?appName=ops@example.com"

		origTelemetry := TelemetryConfig{
			HTTPAddr:         "127.0.0.1:9090",
			AllowNonLoopback: true,
			MetricsFile:      "/var/run/firesync/status.json",
		}

		cfg := &Config{
			SaveThreshold:    100,
			FullDocumentMode: FullDocumentModeUpdateLookup,
			Telemetry:        origTelemetry,
			DatabasePairs: []DatabasePair{
				{
					Source: SourceConfig{ConnectionString: origSrc1, Database: "db1"},
					Target: TargetConfig{ConnectionString: origDst1, Database: "dst1"},
				},
				{
					Source: SourceConfig{ConnectionString: origSrc2, Database: "db2"},
					Target: TargetConfig{ConnectionString: origDst2, Database: "dst2"},
				},
			},
		}

		got := cfg.Sanitized()
		if got == cfg {
			t.Fatal("Sanitized() returned same Config pointer, want a copy")
		}
		if got.SaveThreshold != 100 || got.FullDocumentMode != FullDocumentModeUpdateLookup || got.Telemetry != origTelemetry {
			t.Errorf("Sanitized() altered non-URI fields: SaveThreshold=%d FullDocumentMode=%q Telemetry=%+v", got.SaveThreshold, got.FullDocumentMode, got.Telemetry)
		}

		wantPairs := []struct{ src, dst, srcDB, dstDB string }{
			{
				src:   "mongodb://alice:*****@src1.example.com:27017/db1?replicaSet=rs0",
				dst:   "mongodb://access_token:*****@uid1.firestore.goog:443/db1?tls=true",
				srcDB: "db1",
				dstDB: "dst1",
			},
			{
				src:   "mongodb+srv://bob:*****@src2.example.net/db2",
				dst:   origDst2,
				srcDB: "db2",
				dstDB: "dst2",
			},
		}
		if len(got.DatabasePairs) != len(wantPairs) {
			t.Fatalf("len(Sanitized().DatabasePairs) = %d, want %d", len(got.DatabasePairs), len(wantPairs))
		}
		for i, want := range wantPairs {
			pair := got.DatabasePairs[i]
			if pair.Source.ConnectionString != want.src {
				t.Errorf("pair[%d].Source.ConnectionString = %q, want %q", i, pair.Source.ConnectionString, want.src)
			}
			if pair.Target.ConnectionString != want.dst {
				t.Errorf("pair[%d].Target.ConnectionString = %q, want %q", i, pair.Target.ConnectionString, want.dst)
			}
			if pair.Source.Database != want.srcDB || pair.Target.Database != want.dstDB {
				t.Errorf("pair[%d] databases = (%q, %q), want (%q, %q)", i, pair.Source.Database, pair.Target.Database, want.srcDB, want.dstDB)
			}
		}

		// Verify original Config and slice remain unmutated.
		if cfg.Telemetry != origTelemetry {
			t.Errorf("Sanitized() mutated original Telemetry: %+v, want %+v", cfg.Telemetry, origTelemetry)
		}
		if cfg.DatabasePairs[0].Source.ConnectionString != origSrc1 ||
			cfg.DatabasePairs[0].Target.ConnectionString != origDst1 ||
			cfg.DatabasePairs[1].Source.ConnectionString != origSrc2 ||
			cfg.DatabasePairs[1].Target.ConnectionString != origDst2 {
			t.Errorf("Sanitized() mutated original DatabasePairs: %+v", cfg.DatabasePairs)
		}
	})
}

func TestConfigSanitizedJSON(t *testing.T) {
	t.Run("nil_receiver", func(t *testing.T) {
		var cfg *Config
		got, err := cfg.SanitizedJSON()
		if err != nil {
			t.Fatalf("(*Config)(nil).SanitizedJSON() error = %v, want nil", err)
		}
		if got != "{}" {
			t.Errorf("(*Config)(nil).SanitizedJSON() = %q, want %q", got, "{}")
		}
	})

	t.Run("valid_config_round_trip_and_non_mutation", func(t *testing.T) {
		origSrc1 := "mongodb://alice:s3cr3t-pass-1@src1.example.com:27017/db1?replicaSet=rs0&tls=true&tlsCertificateKeyFilePassword=key-pass-json-1"
		origDst1 := "mongodb://access_token:fake-oauth-token-1@uid1.firestore.goog:443/db1?loadBalanced=true&retryWrites=false"
		origSrc2 := "mongodb+srv://bob:s3cr3t-pass-2@src2.example.net/db2?appName=ops@example.com&w=majority"
		origDst2 := "mongodb://access_token:fake-oauth-token-2@uid2.firestore.goog:443/db2?tls=true&authMechanism=PLAIN"

		origTelemetry := TelemetryConfig{
			HTTPAddr:         "127.0.0.1:9090",
			AllowNonLoopback: true,
			MetricsFile:      "/var/run/firesync/status.json",
		}

		cfg := &Config{
			SaveThreshold:    150,
			FullDocumentMode: FullDocumentModeRequired,
			Telemetry:        origTelemetry,
			DatabasePairs: []DatabasePair{
				{
					Source: SourceConfig{ConnectionString: origSrc1, Database: "db1"},
					Target: TargetConfig{ConnectionString: origDst1, Database: "dst1"},
				},
				{
					Source: SourceConfig{ConnectionString: origSrc2, Database: "db2"},
					Target: TargetConfig{ConnectionString: origDst2, Database: "dst2"},
				},
			},
		}

		got, err := cfg.SanitizedJSON()
		if err != nil {
			t.Fatalf("SanitizedJSON() error = %v, want nil", err)
		}
		if !json.Valid([]byte(got)) {
			t.Fatalf("SanitizedJSON() did not return valid JSON:\n%s", got)
		}
		if !strings.Contains(got, "\n  \"databasePairs\": [\n") {
			t.Errorf("SanitizedJSON() output is not 2-space indented:\n%s", got)
		}

		for _, secret := range []string{"s3cr3t-pass-1", "key-pass-json-1", "fake-oauth-token-1", "s3cr3t-pass-2", "fake-oauth-token-2"} {
			if strings.Contains(got, secret) {
				t.Errorf("SanitizedJSON() leaked secret %q in output:\n%s", secret, got)
			}
		}

		var decoded Config
		if err := json.Unmarshal([]byte(got), &decoded); err != nil {
			t.Fatalf("json.Unmarshal(SanitizedJSON()) error = %v", err)
		}

		if decoded.SaveThreshold != 150 || decoded.FullDocumentMode != FullDocumentModeRequired || decoded.Telemetry != origTelemetry {
			t.Errorf("decoded fields = (SaveThreshold=%d, FullDocumentMode=%q, Telemetry=%+v), want (150, %q, %+v)", decoded.SaveThreshold, decoded.FullDocumentMode, decoded.Telemetry, FullDocumentModeRequired, origTelemetry)
		}
		if len(decoded.DatabasePairs) != 2 {
			t.Fatalf("len(decoded.DatabasePairs) = %d, want 2", len(decoded.DatabasePairs))
		}
		if decoded.DatabasePairs[0].Source.ConnectionString != "mongodb://alice:*****@src1.example.com:27017/db1?replicaSet=rs0&tls=true&tlsCertificateKeyFilePassword=*****" {
			t.Errorf("decoded pair[0].Source = %q", decoded.DatabasePairs[0].Source.ConnectionString)
		}
		if decoded.DatabasePairs[0].Target.ConnectionString != "mongodb://access_token:*****@uid1.firestore.goog:443/db1?loadBalanced=true&retryWrites=false" {
			t.Errorf("decoded pair[0].Target = %q", decoded.DatabasePairs[0].Target.ConnectionString)
		}
		if decoded.DatabasePairs[1].Source.ConnectionString != "mongodb+srv://bob:*****@src2.example.net/db2?appName=ops@example.com&w=majority" {
			t.Errorf("decoded pair[1].Source = %q", decoded.DatabasePairs[1].Source.ConnectionString)
		}
		if decoded.DatabasePairs[1].Target.ConnectionString != "mongodb://access_token:*****@uid2.firestore.goog:443/db2?tls=true&authMechanism=PLAIN" {
			t.Errorf("decoded pair[1].Target = %q", decoded.DatabasePairs[1].Target.ConnectionString)
		}

		// Verify original config remains unmutated.
		if cfg.Telemetry != origTelemetry {
			t.Errorf("SanitizedJSON() mutated original Telemetry: %+v, want %+v", cfg.Telemetry, origTelemetry)
		}
		if cfg.DatabasePairs[0].Source.ConnectionString != origSrc1 ||
			cfg.DatabasePairs[0].Target.ConnectionString != origDst1 ||
			cfg.DatabasePairs[1].Source.ConnectionString != origSrc2 ||
			cfg.DatabasePairs[1].Target.ConnectionString != origDst2 {
			t.Errorf("SanitizedJSON() mutated original config: %+v", cfg.DatabasePairs)
		}
	})

	t.Run("marshal_error_on_nan", func(t *testing.T) {
		cfg := &Config{
			BackfillRampUp: BackfillRampUpConfig{
				StartQps: math.NaN(),
			},
		}

		got, err := cfg.SanitizedJSON()
		if err == nil {
			t.Fatalf("SanitizedJSON() error = nil, want non-nil error for NaN")
		}
		if got != "" {
			t.Errorf("SanitizedJSON() = %q on error, want empty string", got)
		}
	})
}
