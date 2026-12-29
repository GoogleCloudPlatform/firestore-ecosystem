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
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestInspectConnectionTransport(t *testing.T) {
	tests := []struct {
		name           string
		uri            string
		wantIssues     []string
		wantErr        bool
		wantMaskedCred bool
	}{
		{
			name:       "mongodb_plaintext_no_tls",
			uri:        "mongodb://alice:s3cr3t@db.example.com:27017/appdb?replicaSet=rs0",
			wantIssues: []string{"TLS is disabled (plaintext transport)"},
		},
		{
			name:       "mongodb_tls_false",
			uri:        "mongodb://db.example.com:27017/appdb?tls=false",
			wantIssues: []string{"TLS is disabled (plaintext transport)"},
		},
		{
			name: "mongodb_tls_true",
			uri:  "mongodb://alice:s3cr3t@db.example.com:27017/appdb?tls=true",
		},
		{
			name: "mongodb_ssl_true",
			uri:  "mongodb://db.example.com:27017/appdb?ssl=true",
		},
		{
			name: "mongodb_srv_defaults_tls_enabled",
			uri:  "mongodb+srv://alice:s3cr3t@cluster.example.net/appdb?retryWrites=true",
		},
		{
			name:       "mongodb_srv_tls_false_disables_tls",
			uri:        "mongodb+srv://cluster.example.net/appdb?tls=false",
			wantIssues: []string{"TLS is disabled (plaintext transport)"},
		},
		{
			name: "mongodb_implicit_tlscafile_enables_tls",
			uri:  "mongodb://db.example.com:27017/appdb?tlsCAFile=/etc/ssl/ca.pem",
		},
		{
			name: "semicolon_query_separator_tls_true",
			uri:  "mongodb://db.example.com:27017/appdb?replicaSet=rs0;tls=true",
		},
		{
			name:       "tls_insecure_true",
			uri:        "mongodb://db.example.com:27017/appdb?tls=true&tlsInsecure=true",
			wantIssues: []string{"tlsInsecure=true disables TLS certificate and hostname verification"},
		},
		{
			name:       "ssl_insecure_true",
			uri:        "mongodb://db.example.com:27017/appdb?ssl=true&sslInsecure=true",
			wantIssues: []string{"tlsInsecure=true disables TLS certificate and hostname verification"},
		},
		{
			name:       "tls_allow_invalid_certificates",
			uri:        "mongodb://db.example.com:27017/appdb?tls=true&tlsAllowInvalidCertificates=true",
			wantIssues: []string{"tlsAllowInvalidCertificates=true disables TLS certificate verification"},
		},
		{
			name:       "tls_allow_invalid_hostnames",
			uri:        "mongodb://db.example.com:27017/appdb?tls=true&tlsAllowInvalidHostnames=true",
			wantIssues: []string{"tlsAllowInvalidHostnames=true disables TLS hostname verification"},
		},
		{
			name:       "mongodb_srv_hash_does_not_hide_tls_false",
			uri:        "mongodb+srv://cluster.example.net/appdb?appName=a#b&tls=false",
			wantIssues: []string{"TLS is disabled (plaintext transport)"},
		},
		{
			name:       "hash_does_not_hide_tls_insecure",
			uri:        "mongodb://db.example.com:27017/appdb?tls=true&appName=a#b&tlsInsecure=true",
			wantIssues: []string{"tlsInsecure=true disables TLS certificate and hostname verification"},
		},
		{
			name: "duplicate_equivalent_tls_and_ssl_allowed",
			uri:  "mongodb://db.example.com:27017/appdb?tls=true&tls=true&ssl=true&ssl=true",
		},
		{
			name:           "conflicting_tls_and_ssl",
			uri:            "mongodb://alice:s3cr3t@db.example.com:27017/appdb?tls=true&ssl=false",
			wantErr:        true,
			wantMaskedCred: true,
		},
		{
			name:           "conflicting_duplicate_tls",
			uri:            "mongodb://alice:s3cr3t@db.example.com:27017/appdb?tls=false&tls=true",
			wantErr:        true,
			wantMaskedCred: true,
		},
		{
			name:           "conflicting_duplicate_ssl",
			uri:            "mongodb://alice:s3cr3t@db.example.com:27017/appdb?ssl=false&ssl=true",
			wantErr:        true,
			wantMaskedCred: true,
		},
		{
			name:    "invalid_scheme",
			uri:     "http://alice:s3cr3t@db.example.com:27017/appdb",
			wantErr: true,
		},
		{
			name:    "mistyped_scheme",
			uri:     "mongod://alice:s3cr3t@db.example.com:27017/appdb",
			wantErr: true,
		},
		{
			name:           "invalid_tls_bool",
			uri:            "mongodb://alice:s3cr3t@db.example.com:27017/appdb?tls=maybe",
			wantErr:        true,
			wantMaskedCred: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			issues, err := InspectConnectionTransport(tc.uri)
			if (err != nil) != tc.wantErr {
				t.Fatalf("InspectConnectionTransport() error = %v, wantErr %v", err, tc.wantErr)
			}
			if tc.wantErr {
				if strings.Contains(err.Error(), "s3cr3t") {
					t.Errorf("error leaked raw password: %v", err)
				}
				if tc.wantMaskedCred && !strings.Contains(err.Error(), redactedCredential) {
					t.Errorf("error = %q, want masked credential %q", err.Error(), redactedCredential)
				}
				return
			}
			if len(issues) != len(tc.wantIssues) {
				t.Fatalf("InspectConnectionTransport() issues = %v, want %v", issues, tc.wantIssues)
			}
			for i := range tc.wantIssues {
				if issues[i] != tc.wantIssues[i] {
					t.Errorf("issue[%d] = %q, want %q", i, issues[i], tc.wantIssues[i])
				}
			}
		})
	}
}

func TestConfigTransportSecurityAndLoadOptions(t *testing.T) {
	writeCfg := func(t *testing.T, body string) string {
		t.Helper()
		p := filepath.Join(t.TempDir(), "config.json")
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatalf("os.WriteFile: %v", err)
		}
		return p
	}

	const secretSrc = "mongodb://alice:super-secret-src-pw@source.example.com:27017/src"
	const secretDst = "mongodb://access_token:super-secret-dst-pw@target.example.com:443/dst?tls=true&tlsAllowInvalidCertificates=true"

	t.Run("rejects_plaintext_and_redacts_password", func(t *testing.T) {
		cfgPath := writeCfg(t, `{"databasePairs":[{"source":{"connectionString":"`+secretSrc+`","database":"src"},"target":{"connectionString":"mongodb://target.example.com:443/dst?tls=true","database":"dst"}}]}`)
		_, err := LoadConfig(cfgPath)
		if err == nil {
			t.Fatal("LoadConfig(plaintext) error = nil, want transport security error")
		}
		if strings.Contains(err.Error(), "super-secret-src-pw") {
			t.Fatalf("error leaked source password: %v", err)
		}
		if !strings.Contains(err.Error(), "*****") {
			t.Errorf("error = %q, want masked password *****", err.Error())
		}
	})

	t.Run("rejects_tlsAllowInvalidCertificates_without_opt_in", func(t *testing.T) {
		cfgPath := writeCfg(t, `{"databasePairs":[{"source":{"connectionString":"mongodb://source.example.com:27017/src?tls=true","database":"src"},"target":{"connectionString":"`+secretDst+`","database":"dst"}}]}`)
		_, err := LoadConfig(cfgPath)
		if err == nil {
			t.Fatal("LoadConfig(tlsAllowInvalidCertificates=true) error = nil, want error")
		}
		if strings.Contains(err.Error(), "super-secret-dst-pw") {
			t.Fatalf("error leaked target password: %v", err)
		}
	})

	t.Run("allowInsecureTransport_permits_and_emits_sanitized_warnings", func(t *testing.T) {
		cfgPath := writeCfg(t, `{"allowInsecureTransport":true,"databasePairs":[{"source":{"connectionString":"`+secretSrc+`","database":"src"},"target":{"connectionString":"`+secretDst+`","database":"dst"}}]}`)
		cfg, err := LoadConfig(cfgPath)
		if err != nil {
			t.Fatalf("LoadConfig() error = %v, want nil", err)
		}
		warnings := cfg.InsecureTransportWarnings()
		if len(warnings) != 2 {
			t.Fatalf("len(InsecureTransportWarnings()) = %d, want 2: %v", len(warnings), warnings)
		}
		joined := strings.Join(warnings, "\n")
		if strings.Contains(joined, "super-secret-src-pw") || strings.Contains(joined, "super-secret-dst-pw") {
			t.Fatalf("warnings leaked raw credentials: %s", joined)
		}
	})

	t.Run("cli_override_enables_and_disables_allowInsecureTransport", func(t *testing.T) {
		plainPath := writeCfg(t, `{"databasePairs":[{"source":{"connectionString":"`+secretSrc+`","database":"src"},"target":{"connectionString":"mongodb://target.example.com:443/dst?tls=true","database":"dst"}}]}`)
		allowTrue := true
		cfg, err := LoadConfigWithOptions(plainPath, LoadOptions{AllowInsecureTransport: &allowTrue})
		if err != nil {
			t.Fatalf("LoadConfigWithOptions(allow=true) error = %v, want nil", err)
		}
		if !cfg.AllowInsecureTransport {
			t.Error("cfg.AllowInsecureTransport = false, want true")
		}

		optInPath := writeCfg(t, `{"allowInsecureTransport":true,"databasePairs":[{"source":{"connectionString":"`+secretSrc+`","database":"src"},"target":{"connectionString":"mongodb://target.example.com:443/dst?tls=true","database":"dst"}}]}`)
		allowFalse := false
		if _, err := LoadConfigWithOptions(optInPath, LoadOptions{AllowInsecureTransport: &allowFalse}); err == nil {
			t.Fatal("LoadConfigWithOptions(allow=false) error = nil, want rejection")
		}
	})

	t.Run("conflicting_tls_ssl_rejected_even_with_allowInsecureTransport", func(t *testing.T) {
		cfgPath := writeCfg(t, `{"allowInsecureTransport":true,"databasePairs":[{"source":{"connectionString":"mongodb://source.example.com:27017/src?tls=true&ssl=false","database":"src"},"target":{"connectionString":"mongodb://target.example.com:443/dst?tls=true","database":"dst"}}]}`)
		if _, err := LoadConfig(cfgPath); err == nil {
			t.Fatal("LoadConfig(conflicting tls/ssl) error = nil, want error")
		}
	})
}

func TestIsValidMongoConnectionString(t *testing.T) {
	tests := []struct {
		name string
		uri  string
		want bool
	}{
		{name: "standard_host_port", uri: "mongodb://alice:pass@db.example.com:27017/orders?tls=true", want: true},
		{name: "mixed_case_multihost_ipv6_and_at_in_pw", uri: "MONGODB://alice:p@ss@h1.example.com:27017,[::1]:27017,[::1]/orders?tls=true", want: true},
		{name: "percent_encoded_unix_socket", uri: "mongodb://%2Ftmp%2Fmongodb-27017.sock/orders", want: true},
		{name: "standard_srv", uri: "mongodb+srv://alice:p@ss@cluster.example.net/orders", want: true},
		{name: "mixed_case_srv", uri: "MongoDB+SRV://cluster.example.net/orders", want: true},
		{name: "empty", uri: "", want: false},
		{name: "non_mongo_scheme", uri: "https://db.example.com/orders", want: false},
		{name: "leading_whitespace", uri: " mongodb://db.example.com:27017/orders", want: false},
		{name: "empty_mongodb_authority", uri: "mongodb://", want: false},
		{name: "empty_srv_authority", uri: "mongodb+srv://", want: false},
		{name: "hostless_srv_with_creds", uri: "mongodb+srv://alice:secret@", want: false},
		{name: "hostless_query_only", uri: "mongodb://?tls=true", want: false},
		{name: "missing_at_non_numeric_port", uri: "mongodb://alice:secret-pw", want: false},
		{name: "unescaped_slash_in_pw", uri: "mongodb://alice:pa/ss@host:27017/orders", want: false},
		{name: "numeric_pw_prefix_before_slash", uri: "mongodb://alice:1234/secret-pw@host:27017/orders?tls=false", want: false},
		{name: "unescaped_query_in_pw", uri: "mongodb://alice:pa?tls=secret@host:27017/orders", want: false},
		{name: "numeric_pw_prefix_before_query", uri: "mongodb://alice:1234?secret-pw@host:27017/orders", want: false},
		{name: "pw_with_at_and_numeric_suffix_before_query", uri: "mongodb://alice:p@ss:1234?secret-pw@host:27017/orders", want: false},
		{name: "unescaped_hash_in_pw", uri: "mongodb://alice:pa#ss@host:27017/orders", want: false},
		{name: "numeric_pw_prefix_before_hash", uri: "mongodb://alice:1234#secret-pw@host:27017/orders", want: false},
		{name: "at_in_path_segment", uri: "mongodb://alice:pass@host:27017/tenant@orders?tls=true", want: false},
		{name: "port_zero", uri: "mongodb://host:0/orders", want: false},
		{name: "port_leading_zero", uri: "mongodb://host:080/orders", want: false},
		{name: "port_over_65535", uri: "mongodb://host:65536/orders", want: false},
		{name: "signed_port", uri: "mongodb://host:+27017/orders", want: false},
		{name: "unclosed_ipv6", uri: "mongodb://[::1/orders", want: false},
		{name: "nested_ipv6_brackets", uri: "mongodb://[::[1]]/orders", want: false},
		{name: "ipv6_bad_suffix", uri: "mongodb://[::1]extra/orders", want: false},
		{name: "empty_ipv6_brackets", uri: "mongodb://[]/orders", want: false},
		{name: "stray_bracket_in_host", uri: "mongodb://host]:27017/orders", want: false},
		{name: "missing_host_before_port", uri: "mongodb://:27017/orders", want: false},
		{name: "empty_entry_in_host_list", uri: "mongodb://h1:27017,,h2:27017/orders", want: false},
		{name: "whitespace_in_host", uri: "mongodb://bad host:27017/orders", want: false},
		{name: "srv_explicit_port_rejected", uri: "mongodb+srv://alice:secret@cluster.example.net:27017/orders", want: false},
		{name: "srv_multiple_hosts_rejected", uri: "mongodb+srv://alice:secret@h1.example.net,h2.example.net/orders", want: false},
		{name: "srv_ipv6_rejected", uri: "mongodb+srv://alice:secret@[::1]/orders", want: false},
		{name: "control_char_newline_in_query", uri: "mongodb://alice:pass@db.example.com:27017/orders?appName=a\nb", want: false},
		{name: "control_char_del_in_path", uri: "mongodb://alice:pass@db.example.com:27017/orders\x7f", want: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsValidMongoConnectionString(tc.uri); got != tc.want {
				t.Errorf("IsValidMongoConnectionString(%q) = %v, want %v", tc.uri, got, tc.want)
			}
		})
	}
}

func TestInspectConnectionTransport_MalformedAndSensitiveQueryNonLeakage(t *testing.T) {
	tests := []struct {
		name      string
		uri       string
		wantErr   []string
		forbidErr []string
	}{
		{
			name:      "raw_non_uri_token_never_leaks",
			uri:       "oauth2.fake-secret-token",
			wantErr:   []string{"scheme must be mongodb:// or mongodb+srv://"},
			forbidErr: []string{"oauth2.fake-secret-token"},
		},
		{
			name:      "bearer_scheme_never_leaks",
			uri:       "bearer://secret-bearer-token",
			wantErr:   []string{"scheme must be mongodb:// or mongodb+srv://"},
			forbidErr: []string{"secret-bearer-token", "bearer://"},
		},
		{
			name:      "https_userinfo_token_never_leaks",
			uri:       "https://api-token-secret@example.com/path",
			wantErr:   []string{"scheme must be mongodb:// or mongodb+srv://"},
			forbidErr: []string{"api-token-secret", "https://"},
		},
		{
			name:      "empty_scheme_separator_never_leaks",
			uri:       "://raw-secret-value",
			wantErr:   []string{"scheme must be mongodb:// or mongodb+srv://"},
			forbidErr: []string{"raw-secret-value"},
		},
		{
			name:      "https_query_api_key_never_leaks",
			uri:       "https://example.com?api_key=super-secret",
			wantErr:   []string{"scheme must be mongodb:// or mongodb+srv://"},
			forbidErr: []string{"super-secret", "https://"},
		},
		{
			name:      "mongod_missing_at_never_leaks",
			uri:       "mongod://alice:missing-at-pw",
			wantErr:   []string{"scheme must be mongodb:// or mongodb+srv://"},
			forbidErr: []string{"missing-at-pw", "mongod://"},
		},
		{
			name:      "mongod_unescaped_slash_in_password_never_leaks",
			uri:       "mongod://alice:pa/slash-pw@host:27017/orders",
			wantErr:   []string{"scheme must be mongodb:// or mongodb+srv://"},
			forbidErr: []string{"slash-pw", "mongod://"},
		},
		{
			name:      "hostless_srv_credentials_never_leak",
			uri:       "mongodb+srv://alice:srv-secret-pw@",
			wantErr:   []string{"malformed host authority"},
			forbidErr: []string{"srv-secret-pw"},
		},
		{
			name:      "missing_at_password_never_leaks",
			uri:       "mongodb://alice:missing-at-pw",
			wantErr:   []string{"malformed host authority"},
			forbidErr: []string{"missing-at-pw"},
		},
		{
			name:      "unescaped_slash_in_password_never_leaks",
			uri:       "mongodb://alice:pa/slash-pw@host:27017/orders?tls=true",
			wantErr:   []string{"malformed host authority"},
			forbidErr: []string{"slash-pw"},
		},
		{
			name:      "numeric_password_prefix_before_slash_never_leaks",
			uri:       "mongodb://alice:1234/slash-pw@host:27017/orders?tls=false",
			wantErr:   []string{"malformed host authority"},
			forbidErr: []string{"slash-pw"},
		},
		{
			name:      "numeric_password_prefix_before_query_never_leaks",
			uri:       "mongodb://alice:1234?query-pw@host:27017/orders",
			wantErr:   []string{"malformed host authority"},
			forbidErr: []string{"query-pw"},
		},
		{
			name:      "numeric_password_prefix_before_hash_never_leaks",
			uri:       "mongodb://alice:1234#hash-pw@host:27017/orders",
			wantErr:   []string{"malformed host authority"},
			forbidErr: []string{"hash-pw"},
		},
		{
			name:      "hash_in_sensitive_query_value_never_leaks_on_error",
			uri:       "mongodb://alice:user-pw@host:27017/orders?tls=false&tls=true&tlsCertificateKeyFilePassword=part1#part2-secret&authMechanismProperties=AWS_SESSION_TOKEN:tok1#tok2-secret",
			wantErr:   []string{"conflicting tls and ssl options", "tlsCertificateKeyFilePassword=*****", "authMechanismProperties=*****"},
			forbidErr: []string{"user-pw", "part1", "part2-secret", "tok1", "tok2-secret"},
		},
		{
			name:      "unescaped_question_mark_in_password_never_leaks",
			uri:       "mongodb://alice:pa?tls=query-pw@host:27017/orders",
			wantErr:   []string{"malformed host authority"},
			forbidErr: []string{"query-pw"},
		},
		{
			name:      "srv_with_port_never_leaks",
			uri:       "mongodb+srv://alice:srv-port-pw@cluster.example.net:27017/orders",
			wantErr:   []string{"malformed host authority"},
			forbidErr: []string{"srv-port-pw"},
		},
		{
			name:      "sensitive_query_params_redacted_on_conflicting_tls_ssl",
			uri:       "mongodb://alice:user-pw@host:27017/orders?tls=true&ssl=false&tlsCertificateKeyFilePassword=key-pass-99;sslClientCertificateKeyPassword=ssl-pass-88&authMechanismProperties=AWS_SESSION_TOKEN:aws-tok-77",
			wantErr:   []string{"conflicting tls and ssl options", "alice:*****@", "tlsCertificateKeyFilePassword=*****", "sslClientCertificateKeyPassword=*****", "authMechanismProperties=*****"},
			forbidErr: []string{"user-pw", "key-pass-99", "ssl-pass-88", "aws-tok-77"},
		},
		{
			name:      "malformed_query_key_masks_value",
			uri:       "mongodb://alice:user-pw@host:27017/orders?tls=true&%ZZ=opaque-secret",
			wantErr:   []string{"invalid query option key", "%ZZ=*****"},
			forbidErr: []string{"user-pw", "opaque-secret"},
		},
		{
			name:      "invalid_percent_escape_in_tlsCertificateKeyFilePassword_never_leaks",
			uri:       "mongodb://alice:user-pw@host:27017/orders?tls=true&tlsCertificateKeyFilePassword=super%secret",
			wantErr:   []string{`invalid query option value for "tlsCertificateKeyFilePassword"`, "tlsCertificateKeyFilePassword=*****", "invalid URL escape"},
			forbidErr: []string{"user-pw", "super%secret", "%se"},
		},
		{
			name:      "invalid_percent_escape_in_sslClientCertificateKeyPassword_never_leaks",
			uri:       "mongodb://alice:user-pw@host:27017/orders?tls=true&sslClientCertificateKeyPassword=%ZZ",
			wantErr:   []string{`invalid query option value for "sslClientCertificateKeyPassword"`, "sslClientCertificateKeyPassword=*****", "invalid URL escape"},
			forbidErr: []string{"user-pw", "%ZZ"},
		},
		{
			name:      "invalid_percent_escape_in_authMechanismProperties_never_leaks",
			uri:       "mongodb://alice:user-pw@host:27017/orders?tls=true&authMechanismProperties=AWS_SESSION_TOKEN:tok%ZZ",
			wantErr:   []string{`invalid query option value for "authMechanismProperties"`, "authMechanismProperties=*****", "invalid URL escape"},
			forbidErr: []string{"user-pw", "AWS_SESSION_TOKEN", "tok%ZZ", "%ZZ"},
		},
		{
			name:      "invalid_percent_escape_in_tls_option_fails_without_leaking_password",
			uri:       "mongodb://alice:user-pw@host:27017/orders?tls=%ZZ",
			wantErr:   []string{`invalid query option value for "tls"`, "alice:*****@", "invalid URL escape"},
			forbidErr: []string{"user-pw"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := InspectConnectionTransport(tc.uri)
			if err == nil {
				t.Fatalf("InspectConnectionTransport(%s) error = nil, want non-nil error", tc.name)
			}
			for _, wantSub := range tc.wantErr {
				if !strings.Contains(err.Error(), wantSub) {
					t.Errorf("error = %q, want substring %q", err.Error(), wantSub)
				}
			}
			for _, secret := range tc.forbidErr {
				if strings.Contains(err.Error(), secret) {
					t.Errorf("error leaked %q: %q", secret, err.Error())
				}
			}
		})
	}
}
