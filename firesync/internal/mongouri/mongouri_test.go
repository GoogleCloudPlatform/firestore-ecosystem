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

package mongouri

import (
	"slices"
	"strings"
	"testing"
)

func assertErrorHidesSentinels(t *testing.T, err error, sentinels ...string) {
	t.Helper()
	if err == nil {
		t.Fatalf("got error = nil, want non-nil error")
	}
	msg := err.Error()
	for _, s := range sentinels {
		if strings.Contains(msg, s) {
			t.Errorf("error %q leaked forbidden sentinel %q", msg, s)
		}
	}
}

func TestSanitize_MasksCredentialBearingURIs(t *testing.T) {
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
			name: "credential_bearing_and_at_in_query",
			uri:  "mongodb://alice:s3cr3t@host:27017/db?appName=ops@example.com#frag",
			want: "mongodb://alice:*****@host:27017/db?appName=ops@example.com#frag",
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
			name: "mistyped_scheme_redacted",
			uri:  "mongod://alice:s3cr3t@host:27017/db",
			want: "mongod://alice:*****@host:27017/db",
		},
		{
			name: "https_uri_redacted",
			uri:  "https://user:pass@example.com/path",
			want: "https://user:*****@example.com/path",
		},
		{
			name: "missing_scheme_before_separator_redacted",
			uri:  "://alice:s3cr3t@host:27017/db",
			want: "://alice:*****@host:27017/db",
		},
		{
			name: "leading_whitespace_redacted",
			uri:  "  mongodb://alice:s3cr3t@host:27017/db",
			want: "  mongodb://alice:*****@host:27017/db",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := Sanitize(tc.uri); got != tc.want {
				t.Errorf("Sanitize(%q) = %q, want %q", tc.uri, got, tc.want)
			}
		})
	}
}

func TestSanitize_PreservesCredentialFreeAndUnstructuredStrings(t *testing.T) {
	tests := []struct {
		name string
		uri  string
	}{
		{name: "empty_string", uri: ""},
		{name: "bare_mongodb_scheme", uri: "mongodb://"},
		{name: "bare_mongodb_srv_scheme", uri: "mongodb+srv://"},
		{name: "missing_scheme_separator", uri: "not-a-mongodb-uri"},
		{name: "username_only_no_colon", uri: "mongodb://alice@db.example.com:27017/appdb?authMechanism=MONGODB-X509"},
		{name: "at_in_path", uri: "mongodb://host:27017/tenant:1@db"},
		{name: "at_in_query_after_slash", uri: "mongodb://host:27017/db?appName=user@example.com"},
		{name: "at_in_query_without_slash", uri: "mongodb://host:27017?appName=user@example.com"},
		{name: "at_in_bare_fragment", uri: "mongodb://host:27017#section:1@v2"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := Sanitize(tc.uri); got != tc.uri {
				t.Errorf("Sanitize(%q) = %q, want unchanged %q", tc.uri, got, tc.uri)
			}
		})
	}
}

func TestInspectTransport_EvaluatesTLSAndWeaknesses(t *testing.T) {
	tests := []struct {
		name       string
		uri        string
		wantIssues []string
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
			name: "mongodb_outer_whitespace_with_tls",
			uri:  "  mongodb://db.example.com:27017/appdb?tls=true  ",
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
			name: "implicit_tlsCAFile",
			uri:  "mongodb://db.example.com:27017/appdb?tlsCAFile=/etc/ssl/ca.pem",
		},
		{
			name: "implicit_sslCertificateAuthorityFile",
			uri:  "mongodb://db.example.com:27017/appdb?sslCertificateAuthorityFile=/etc/ssl/ca.pem",
		},
		{
			name: "implicit_tlsCertificateKeyFile",
			uri:  "mongodb://db.example.com:27017/appdb?tlsCertificateKeyFile=/etc/ssl/client.pem",
		},
		{
			name: "implicit_sslClientCertificateKeyFile",
			uri:  "mongodb://db.example.com:27017/appdb?sslClientCertificateKeyFile=/etc/ssl/client.pem",
		},
		{
			name: "implicit_tlsCertificateFile",
			uri:  "mongodb://db.example.com:27017/appdb?tlsCertificateFile=/etc/ssl/cert.pem",
		},
		{
			name: "implicit_tlsPrivateKeyFile",
			uri:  "mongodb://db.example.com:27017/appdb?tlsPrivateKeyFile=/etc/ssl/key.pem",
		},
		{
			name: "implicit_tlsDisableOCSPEndpointCheck",
			uri:  "mongodb://db.example.com:27017/appdb?tlsDisableOCSPEndpointCheck=true",
		},
		{
			name: "semicolon_query_separator_tls_true",
			uri:  "mongodb://db.example.com:27017/appdb?replicaSet=rs0;tls=true",
		},
		{
			name: "valueless_and_empty_key_query_segments",
			uri:  "mongodb://db.example.com:27017/appdb?tls=true&flagOnly&=val",
		},
		{
			name:       "fragment_preceding_question_mark_does_not_enable_tls",
			uri:        "mongodb://db.example.com:27017/db#frag?tls=true",
			wantIssues: []string{"TLS is disabled (plaintext transport)"},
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
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			issues, err := InspectTransport(tc.uri)
			if err != nil {
				t.Fatalf("InspectTransport(%q) error = %v, want nil", tc.uri, err)
			}
			if !slices.Equal(issues, tc.wantIssues) {
				t.Errorf("InspectTransport(%q) issues = %v, want %v", tc.uri, issues, tc.wantIssues)
			}
		})
	}
}

func TestInspectTransport_ReportsMultipleIssuesInCanonicalOrder(t *testing.T) {
	uri := "mongodb://db.example.com:27017/appdb?tls=false&tlsAllowInvalidHostnames=true&tlsAllowInvalidCertificates=true&tlsInsecure=true"
	want := []string{
		"TLS is disabled (plaintext transport)",
		"tlsInsecure=true disables TLS certificate and hostname verification",
		"tlsAllowInvalidCertificates=true disables TLS certificate verification",
		"tlsAllowInvalidHostnames=true disables TLS hostname verification",
	}

	issues, err := InspectTransport(uri)
	if err != nil {
		t.Fatalf("InspectTransport() error = %v, want nil", err)
	}
	if !slices.Equal(issues, want) {
		t.Errorf("InspectTransport() issues = %v, want %v", issues, want)
	}
}

func TestInspectTransport_RejectsInvalidInputsWithoutLeakingSecrets(t *testing.T) {
	const secretPass = "s3cr3t@transport_pw"

	tests := []struct {
		name          string
		uri           string
		wantErrSubstr string
		wantRedacted  bool
	}{
		{
			name:          "empty_string",
			uri:           "",
			wantErrSubstr: "scheme must be",
		},
		{
			name:          "missing_scheme_separator",
			uri:           "not-a-uri",
			wantErrSubstr: "scheme must be",
		},
		{
			name:          "invalid_scheme",
			uri:           "http://alice:" + secretPass + "@db.example.com:27017/appdb",
			wantErrSubstr: "scheme must be",
			wantRedacted:  true,
		},
		{
			name:          "mistyped_scheme",
			uri:           "mongod://alice:" + secretPass + "@db.example.com:27017/appdb",
			wantErrSubstr: "scheme must be",
			wantRedacted:  true,
		},
		{
			name:          "internal_scheme_whitespace",
			uri:           "mongodb ://alice:" + secretPass + "@db.example.com:27017/appdb",
			wantErrSubstr: "scheme must be",
			wantRedacted:  true,
		},
		{
			name:          "malformed_percent_encoded_query_key",
			uri:           "  mongodb://alice:" + secretPass + "@db.example.com:27017/appdb?tls%ZZ=true  ",
			wantErrSubstr: "invalid query option key",
			wantRedacted:  true,
		},
		{
			name:          "malformed_percent_encoded_query_value",
			uri:           "mongodb://alice:" + secretPass + "@db.example.com:27017/appdb?tls=%ZZ",
			wantErrSubstr: "invalid query option value",
			wantRedacted:  true,
		},
		{
			name:          "non_boolean_tls_flag",
			uri:           "  mongodb://alice:" + secretPass + "@db.example.com:27017/appdb?tls=maybe  ",
			wantErrSubstr: "invalid boolean value",
			wantRedacted:  true,
		},
		{
			name:          "conflicting_tls_and_ssl",
			uri:           "mongodb://alice:" + secretPass + "@db.example.com:27017/appdb?tls=true&ssl=false",
			wantErrSubstr: "conflicting tls and ssl",
			wantRedacted:  true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := InspectTransport(tc.uri)
			assertErrorHidesSentinels(t, err, secretPass)
			if !strings.Contains(err.Error(), tc.wantErrSubstr) {
				t.Errorf("error = %q, want substring %q", err.Error(), tc.wantErrSubstr)
			}
			wantSanitized := `"` + Sanitize(tc.uri) + `"`
			if !strings.Contains(err.Error(), wantSanitized) {
				t.Errorf("error = %q, want sanitized URI %s", err.Error(), wantSanitized)
			}
			if tc.wantRedacted && !strings.Contains(err.Error(), RedactedCredential) {
				t.Errorf("error = %q, want masked credential %q", err.Error(), RedactedCredential)
			}
		})
	}
}

func TestParseEndpoint_NormalizesValidOfflineURIs(t *testing.T) {
	cases := []struct {
		name       string
		rawURI     string
		wantScheme string
		wantHosts  []string
	}{
		{
			name:       "default_port_and_lowercasing",
			rawURI:     "  MONGODB://HostA.Example.COM/appdb?tls=true&retryWrites=false#frag  ",
			wantScheme: SchemeMongoDB,
			wantHosts:  []string{"hosta.example.com:27017"},
		},
		{
			name:       "strips_userinfo_with_at_and_colon_in_password",
			rawURI:     "mongodb://alice:p@ss:w0rd@node2.example.com:27018,node1.example.com/db?authMechanism=SCRAM-SHA-256",
			wantScheme: SchemeMongoDB,
			wantHosts:  []string{"node1.example.com:27017", "node2.example.com:27018"},
		},
		{
			name:       "deduplicates_and_sorts_hosts",
			rawURI:     "mongodb://HOSTB.example.com:27017,hosta.example.com,hostb.example.com",
			wantScheme: SchemeMongoDB,
			wantHosts:  []string{"hosta.example.com:27017", "hostb.example.com:27017"},
		},
		{
			name:       "canonicalizes_ipv6_shorthand_and_ports",
			rawURI:     "mongodb://[0:0::1],[2001:0db8::0001]:27019/test",
			wantScheme: SchemeMongoDB,
			wantHosts:  []string{"[2001:db8::1]:27019", "[::1]:27017"},
		},
		{
			name:       "ipv4_with_explicit_port",
			rawURI:     "mongodb://127.0.0.1:27020",
			wantScheme: SchemeMongoDB,
			wantHosts:  []string{"127.0.0.1:27020"},
		},
		{
			name:       "mongodb_srv_offline_lowercased",
			rawURI:     "MongoDB+SRV://user:secret@Cluster.Internal.Example/mydb?tls=true&authSource=admin",
			wantScheme: SchemeMongoDBSRV,
			wantHosts:  []string{"cluster.internal.example"},
		},
		{
			name:       "credential_free_at_in_query",
			rawURI:     "mongodb://host:27017?appName=user@example.com",
			wantScheme: SchemeMongoDB,
			wantHosts:  []string{"host:27017"},
		},
		{
			name:       "credential_free_at_in_fragment",
			rawURI:     "mongodb://host:27017#section:1@v2",
			wantScheme: SchemeMongoDB,
			wantHosts:  []string{"host:27017"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotScheme, gotHosts, err := ParseEndpoint(tc.rawURI)
			if err != nil {
				t.Fatalf("ParseEndpoint() error = %v, want nil", err)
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

func TestParseEndpoint_RejectsInvalidURIsWithoutLeakingSecrets(t *testing.T) {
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
		{name: "internal_scheme_whitespace", rawURI: "mongodb ://" + secretUser + ":" + secretPass + "@host.example.com?token=" + secretToken},
		{name: "missing_host", rawURI: "mongodb://" + secretUser + ":" + secretPass + "@/db?token=" + secretToken},
		{name: "empty_host_with_port", rawURI: "mongodb://" + secretUser + ":" + secretPass + "@:27017"},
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
		{name: "empty_ipv6_bracket", rawURI: "mongodb://" + secretUser + ":" + secretPass + "@[]:27017"},
		{name: "nested_ipv6_brackets", rawURI: "mongodb://" + secretUser + ":" + secretPass + "@[[::1]]:27017"},
		{name: "trailing_garbage_after_ipv6_bracket", rawURI: "mongodb://" + secretUser + ":" + secretPass + "@[::1]foo"},
		{name: "ipv6_invalid_port", rawURI: "mongodb://" + secretUser + ":" + secretPass + "@[::1]:badport"},
		{name: "unexpected_closing_bracket", rawURI: "mongodb://" + secretUser + ":" + secretPass + "@host]:27017"},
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
			_, _, err := ParseEndpoint(tc.rawURI)
			assertErrorHidesSentinels(t, err, secretUser, secretPass, secretToken)
		})
	}
}

func TestNormalizeHosts_CanonicalizesAndIsolatesSlices(t *testing.T) {
	t.Run("mongodb_sorts_dedups_defaults_port_and_canonicalizes_ipv6", func(t *testing.T) {
		input := []string{"HOSTB.example.com:27017", "hosta.example.com", "hostb.example.com", "[0:0::1]"}
		origInput := slices.Clone(input)
		got, err := NormalizeHosts("MongoDB", input)
		if err != nil {
			t.Fatalf("NormalizeHosts() error = %v, want nil", err)
		}
		want := []string{"[::1]:27017", "hosta.example.com:27017", "hostb.example.com:27017"}
		if !slices.Equal(got, want) {
			t.Errorf("NormalizeHosts() = %v, want %v", got, want)
		}

		// Caller mutation of returned slice must not mutate or alias input slice.
		got[0] = "mutated.example.com:27017"
		if !slices.Equal(input, origInput) {
			t.Errorf("NormalizeHosts() mutated or aliased input slice: got %v, want %v", input, origInput)
		}
	})

	t.Run("mongodb_srv_lowercases_single_host_and_allocates_fresh_slice", func(t *testing.T) {
		input := []string{"Cluster.Example.NET"}
		origInput := slices.Clone(input)
		got, err := NormalizeHosts("MongoDB+SRV", input)
		if err != nil {
			t.Fatalf("NormalizeHosts() error = %v, want nil", err)
		}
		want := []string{"cluster.example.net"}
		if !slices.Equal(got, want) {
			t.Errorf("NormalizeHosts() = %v, want %v", got, want)
		}

		got[0] = "mutated.example.net"
		if !slices.Equal(input, origInput) {
			t.Errorf("NormalizeHosts(mongodb+srv) mutated or aliased input slice: got %v, want %v", input, origInput)
		}
	})

	t.Run("rejects_invalid_inputs_without_leaking_sentinels", func(t *testing.T) {
		const secretSentinel = "s3cr3t_host_sentinel"

		cases := []struct {
			name     string
			scheme   string
			rawHosts []string
		}{
			{name: "unsupported_scheme", scheme: "http", rawHosts: []string{secretSentinel + ".example.com"}},
			{name: "padded_scheme_both_sides", scheme: " mongodb ", rawHosts: []string{secretSentinel + ".example.com"}},
			{name: "trailing_space_scheme", scheme: "mongodb ", rawHosts: []string{secretSentinel + ".example.com"}},
			{name: "nil_hosts", scheme: SchemeMongoDB, rawHosts: nil},
			{name: "empty_hosts", scheme: SchemeMongoDB, rawHosts: []string{}},
			{name: "mongodb_empty_host_entry", scheme: SchemeMongoDB, rawHosts: []string{""}},
			{name: "mongodb_whitespace_host_entry", scheme: SchemeMongoDB, rawHosts: []string{"a b.example.com"}},
			{name: "mongodb_whitespace_sentinel_host", scheme: SchemeMongoDB, rawHosts: []string{secretSentinel + " b.example.com"}},
			{name: "mongodb_at_delimiter", scheme: SchemeMongoDB, rawHosts: []string{secretSentinel + "@host:27017"}},
			{name: "mongodb_question_delimiter", scheme: SchemeMongoDB, rawHosts: []string{secretSentinel + "?tls=true"}},
			{name: "mongodb_hash_delimiter", scheme: SchemeMongoDB, rawHosts: []string{secretSentinel + "#frag"}},
			{name: "mongodb_slash_delimiter", scheme: SchemeMongoDB, rawHosts: []string{secretSentinel + "/db"}},
			{name: "mongodb_comma_delimiter", scheme: SchemeMongoDB, rawHosts: []string{secretSentinel + ",other"}},
			{name: "srv_multiple_hosts", scheme: SchemeMongoDBSRV, rawHosts: []string{secretSentinel + ".a", "b.example.com"}},
			{name: "srv_empty_host_entry", scheme: SchemeMongoDBSRV, rawHosts: []string{""}},
			{name: "srv_whitespace_host_entry", scheme: SchemeMongoDBSRV, rawHosts: []string{"a b.example.com"}},
			{name: "srv_whitespace_sentinel_host", scheme: SchemeMongoDBSRV, rawHosts: []string{secretSentinel + " b.example.com"}},
			{name: "srv_at_delimiter", scheme: SchemeMongoDBSRV, rawHosts: []string{secretSentinel + "@cluster.example.com"}},
			{name: "srv_question_delimiter", scheme: SchemeMongoDBSRV, rawHosts: []string{secretSentinel + ".example.com?tls=true"}},
			{name: "srv_hash_delimiter", scheme: SchemeMongoDBSRV, rawHosts: []string{secretSentinel + ".example.com#frag"}},
			{name: "srv_slash_delimiter", scheme: SchemeMongoDBSRV, rawHosts: []string{secretSentinel + ".example.com/db"}},
			{name: "srv_comma_delimiter", scheme: SchemeMongoDBSRV, rawHosts: []string{secretSentinel + ".example.com,b.example.com"}},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := NormalizeHosts(tc.scheme, tc.rawHosts)
				assertErrorHidesSentinels(t, err, secretSentinel)
			})
		}
	})
}
