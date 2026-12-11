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

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/mongouri"
)

func TestInspectConnectionTransport(t *testing.T) {
	tests := []struct {
		name       string
		uri        string
		wantIssues []string
		wantErr    bool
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
			name:    "conflicting_tls_and_ssl",
			uri:     "mongodb://alice:s3cr3t@db.example.com:27017/appdb?tls=true&ssl=false",
			wantErr: true,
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
			name:    "invalid_tls_bool",
			uri:     "mongodb://alice:s3cr3t@db.example.com:27017/appdb?tls=maybe",
			wantErr: true,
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
				if !strings.Contains(err.Error(), mongouri.RedactedCredential) {
					t.Errorf("error = %q, want masked credential %q", err.Error(), mongouri.RedactedCredential)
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
