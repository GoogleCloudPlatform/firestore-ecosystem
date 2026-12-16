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

package anonymize

import (
	"strings"
	"testing"
)

func TestRedactorDeterminismAndSaltIsolation(t *testing.T) {
	r1 := New(true, "fixed-salt-alpha")
	r2 := New(true, "fixed-salt-alpha")
	r3 := New(true, "fixed-salt-beta")

	if !r1.Enabled() {
		t.Fatal("expected enabled redactor")
	}
	if r1.DB("commerce") != r2.DB("commerce") {
		t.Fatalf("same salt produced different DB hashes: %q vs %q", r1.DB("commerce"), r2.DB("commerce"))
	}
	if r1.DB("commerce") == r3.DB("commerce") {
		t.Fatalf("different salts collided on DB hash: %q", r1.DB("commerce"))
	}
	if !strings.HasPrefix(r1.DB("commerce"), "db_") ||
		!strings.HasPrefix(r1.Collection("orders"), "coll_") ||
		!strings.HasPrefix(r1.Index("status_1"), "idx_") ||
		!strings.HasPrefix(r1.Field("customer.email"), "field_") ||
		!strings.HasPrefix(r1.Node("mongo-0:27017"), "node_") {
		t.Fatalf("unexpected redaction prefixes: db=%q coll=%q idx=%q field=%q node=%q",
			r1.DB("commerce"), r1.Collection("orders"), r1.Index("status_1"), r1.Field("customer.email"), r1.Node("mongo-0:27017"))
	}
	if strings.Contains(r1.Field("secret_field"), "secret") {
		t.Fatalf("raw field name leaked into redacted value: %q", r1.Field("secret_field"))
	}

	// Random per-run salts when salt is empty should isolate separate runs.
	randA := New(true, "")
	randB := New(true, "")
	if randA.Collection("orders") == randB.Collection("orders") {
		t.Fatalf("expected distinct random salts to yield different hashes, both got %q", randA.Collection("orders"))
	}
}

func TestRedactorDisabledAndIDPreservation(t *testing.T) {
	var nilRed *Redactor
	if nilRed.Enabled() {
		t.Fatal("nil redactor must report Enabled() == false")
	}
	if got := nilRed.Namespace("app.orders"); got != "app.orders" {
		t.Fatalf("nil redactor Namespace = %q, want app.orders", got)
	}

	off := New(false, "ignored")
	if off.Enabled() {
		t.Fatal("disabled redactor must report Enabled() == false")
	}
	if got := off.Collection("orders"); got != "orders" {
		t.Fatalf("disabled redactor altered collection name: %q", got)
	}

	on := New(true, "salt-1")
	if on.Field("_id") != "_id" {
		t.Errorf("Field(_id) = %q, want _id", on.Field("_id"))
	}
	if on.Index("_id_") != "_id_" {
		t.Errorf("Index(_id_) = %q, want _id_", on.Index("_id_"))
	}
	if on.Field("") != "" {
		t.Errorf("Field('') = %q, want empty", on.Field(""))
	}
}

func TestRedactorNamespaceDottedCollectionNames(t *testing.T) {
	r := New(true, "ns-salt")
	got := r.Namespace("analytics.events.v2")
	want := r.DB("analytics") + "." + r.Collection("events.v2")
	if got != want {
		t.Fatalf("Namespace(analytics.events.v2) = %q, want %q", got, want)
	}
	if strings.Contains(got, "analytics") || strings.Contains(got, "events") || strings.Contains(got, "v2") {
		t.Fatalf("raw namespace segment leaked in %q", got)
	}

	noDot := r.Namespace("standalone_coll")
	if noDot != r.Collection("standalone_coll") {
		t.Fatalf("Namespace without dot = %q, want %q", noDot, r.Collection("standalone_coll"))
	}
}

func TestScrubURI(t *testing.T) {
	cases := []struct {
		name      string
		in        string
		forbidden []string
		mustHave  []string
	}{
		{
			name:      "standard_uri_with_creds",
			in:        "mongodb://admin:SuperSecret123@db0.example.com:27017/mydb?authSource=admin",
			forbidden: []string{"admin:", "SuperSecret123"},
			mustHave:  []string{"@db0.example.com:27017/mydb", "authSource=admin"},
		},
		{
			name:      "srv_uri_with_encoded_special_chars",
			in:        "mongodb+srv://ro_user:p%40ss%3Aw%2Ford@cluster0.abcde.mongodb.net/prod?retryWrites=true",
			forbidden: []string{"ro_user", "p%40ss", "word"},
			mustHave:  []string{"mongodb+srv://", "@cluster0.abcde.mongodb.net/prod", "retryWrites=true"},
		},
		{
			name:      "uri_with_unescaped_at_in_password",
			in:        "mongodb://user:p@ss:w@rd@host1.internal:27017/app?tls=true&tag=a@b",
			forbidden: []string{"user:", "p@ss", "w@rd"},
			mustHave:  []string{"@host1.internal:27017/app?tls=true&tag=a@b"},
		},
		{
			name:      "malformed_invalid_escape_fallback",
			in:        "mongodb://user:p@ss%ZZword@host2.internal:27017/app?tls=true&tag=a@b",
			forbidden: []string{"user:", "p@ss", "%ZZword"},
			mustHave:  []string{"mongodb://***:***@host2.internal:27017/app?tls=true&tag=a@b"},
		},
		{
			name:      "no_credentials",
			in:        "mongodb://localhost:27017/test",
			forbidden: []string{"***", "%2A"},
			mustHave:  []string{"mongodb://localhost:27017/test"},
		},
		{
			name:      "malformed_no_at_sign",
			in:        "://bad-uri-without-creds",
			forbidden: nil,
			mustHave:  []string{"://bad-uri-without-creds"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ScrubURI(tc.in)
			for _, f := range tc.forbidden {
				if strings.Contains(got, f) {
					t.Errorf("ScrubURI(%q) = %q still contains forbidden substring %q", tc.in, got, f)
				}
			}
			for _, m := range tc.mustHave {
				if !strings.Contains(got, m) {
					t.Errorf("ScrubURI(%q) = %q missing expected substring %q", tc.in, got, m)
				}
			}
		})
	}
}

func TestRedactorReplicaSetPathRandomSaltAndSanitizeWarning(t *testing.T) {
	fixed := New(true, "shared-salt")
	if fixed.UsingRandomSalt() {
		t.Error("New(true, non-empty).UsingRandomSalt() = true, want false")
	}
	randRed := New(true, "")
	if !randRed.UsingRandomSalt() {
		t.Error("New(true, empty).UsingRandomSalt() = false, want true")
	}
	if !strings.HasPrefix(fixed.ReplicaSet("rs-prod-payments"), "rs_") {
		t.Errorf("ReplicaSet prefix unexpected: %q", fixed.ReplicaSet("rs-prod-payments"))
	}
	if !strings.HasPrefix(fixed.Path("/srv/acme/checkout/orders.ts"), "path_") {
		t.Errorf("Path prefix unexpected: %q", fixed.Path("/srv/acme/checkout/orders.ts"))
	}

	repl := map[string]string{
		"payments.invoices": fixed.Namespace("payments.invoices"),
		"payments":          fixed.DB("payments"),
		"invoices":          fixed.Collection("invoices"),
		"rs-prod-payments":  fixed.ReplicaSet("rs-prod-payments"),
	}
	rawWarn := "failed on payments.invoices (rs-prod-payments) via db0.acme.internal:27017 and mongodb://admin:pw@db1.acme.internal:27017/payments"
	got := fixed.SanitizeWarning(rawWarn, repl)
	for _, secret := range []string{"payments", "invoices", "rs-prod-payments", "db0.acme.internal", "db1.acme.internal", "admin:pw"} {
		if strings.Contains(got, secret) {
			t.Errorf("SanitizeWarning leaked %q in %q", secret, got)
		}
	}
}

func TestSanitizeWarning_BoundarySafeIdempotentAndHostVariants(t *testing.T) {
	r := New(true, "boundary-salt")
	repl := map[string]string{
		"db":        r.DB("db"),
		"app":       r.DB("app"),
		"a":         r.Collection("a"),
		"db.orders": r.Namespace("db.orders"),
	}
	// Short names must not corrupt English words ("capped", "wrapped") or already-redacted hashes.
	msg := "capped collection wrapped on db.orders; dial tcp [::1]:27017 and mongo-0:27017 (errCode:11000)"
	once := r.SanitizeWarning(msg, repl)
	twice := r.SanitizeWarning(once, repl)
	if once != twice {
		t.Errorf("SanitizeWarning not idempotent:\n once = %q\ntwice = %q", once, twice)
	}
	for _, wantSub := range []string{"capped collection wrapped", "errCode:11000", r.Namespace("db.orders")} {
		if !strings.Contains(once, wantSub) {
			t.Errorf("SanitizeWarning(%q) = %q, want substring %q", msg, once, wantSub)
		}
	}
	for _, leaked := range []string{"db.orders", "[::1]:27017", "mongo-0:27017"} {
		if strings.Contains(once, leaked) {
			t.Errorf("SanitizeWarning(%q) = %q, leaked %q", msg, once, leaked)
		}
	}
}

func TestScrubURI_QuerySecretsAndMalformedPasswordWithSlashQuestion(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		in        string
		forbidden []string
		mustHave  []string
	}{
		{
			name:      "secret_query_params_redacted",
			in:        "mongodb://user:pass@host1.example.com:27017/app?tlsCertificateKeyFilePassword=MyKeySecret&proxyPassword=ProxySecret&authMechanismProperties=AWS_SESSION_TOKEN:Tok123&authSource=admin",
			forbidden: []string{"user:", "pass@", "MyKeySecret", "ProxySecret", "Tok123"},
			mustHave:  []string{"host1.example.com:27017/app", "authSource=admin", "tlsCertificateKeyFilePassword=***", "proxyPassword=***", "authMechanismProperties=***"},
		},
		{
			name:      "malformed_password_with_slash_and_question_mark",
			in:        "mongodb://admin:p/a?s@s@db1.internal:27017/orders?tls=true&token=TopSecret",
			forbidden: []string{"admin:", "p/a?s", "TopSecret"},
			mustHave:  []string{"mongodb://***:***@db1.internal:27017/orders", "tls=true", "token=***"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ScrubURI(tc.in)
			for _, f := range tc.forbidden {
				if strings.Contains(got, f) {
					t.Errorf("ScrubURI(%q) = %q leaked %q", tc.in, got, f)
				}
			}
			for _, m := range tc.mustHave {
				if !strings.Contains(got, m) {
					t.Errorf("ScrubURI(%q) = %q missing %q", tc.in, got, m)
				}
			}
		})
	}
}

func TestSanitizeWarning_DisabledScrubsURIsAndIgnoresPunctuationTokens(t *testing.T) {
	t.Parallel()

	disabled := New(false, "")
	raw := "connect failed for mongodb://admin:SuperSecret@db.example.com:27017/app?tlsCertificateKeyFilePassword=KeyPass"
	gotDisabled := disabled.SanitizeWarning(raw, nil)
	if strings.Contains(gotDisabled, "SuperSecret") || strings.Contains(gotDisabled, "KeyPass") {
		t.Errorf("disabled SanitizeWarning leaked URI secrets: %q", gotDisabled)
	}

	enabled := New(true, "punct-salt")
	repl := map[string]string{
		".":  "path_dot",
		"..": "path_dotdot",
		"/":  "path_slash",
	}
	msg := "Sampled 1.5 docs from db_1234.coll_5678 cleanly."
	gotEnabled := enabled.SanitizeWarning(msg, repl)
	if strings.Contains(gotEnabled, "path_dot") || strings.Contains(gotEnabled, "path_slash") {
		t.Errorf("SanitizeWarning corrupted punctuation with trivial token: %q", gotEnabled)
	}
	if !strings.Contains(gotEnabled, "1.5") || !strings.Contains(gotEnabled, "db_1234.coll_5678") {
		t.Errorf("SanitizeWarning altered decimals or dots: %q", gotEnabled)
	}
}

func TestScrubURIAndSanitizeWarning_UnencodedSpecialChars(t *testing.T) {
	t.Parallel()

	// Unencoded #, ?, /, comma, semicolon, and closing paren in passwords must all be scrubbed
	// without leaking any credential fragment in ScrubURI or SanitizeWarning.
	cases := []struct {
		name      string
		uri       string
		forbidden []string
		mustHave  []string
	}{
		{
			name:      "hash_and_question_in_password",
			uri:       "mongodb://ro_user:p#ss?word@db0.example.com:27017/app?tls=true",
			forbidden: []string{"ro_user", "p#ss", "word@"},
			mustHave:  []string{"mongodb://***:***@db0.example.com:27017/app?tls=true"},
		},
		{
			name:      "comma_and_semicolon_in_password",
			uri:       "mongodb+srv://svc_acct:sec,ret;val@cluster.example.net/orders?authSource=admin",
			forbidden: []string{"svc_acct", "sec,ret", ";val"},
			mustHave:  []string{"mongodb+srv://", "@cluster.example.net/orders?authSource=admin"},
		},
		{
			name:      "slash_and_paren_in_password",
			uri:       "mongodb://admin:a/b)c@host1.example.com:27017/mydb",
			forbidden: []string{"admin:", "a/b)c"},
			mustHave:  []string{"mongodb://***:***@host1.example.com:27017/mydb"},
		},
		{
			name:      "at_and_slash_in_password",
			uri:       "mongodb://user:p@ss/word@host.example.com:27017/app?tls=true&token=SecretTok",
			forbidden: []string{"user:", "p@ss", "ss/word", "SecretTok"},
			mustHave:  []string{"mongodb://***:***@host.example.com:27017/app?tls=true&token=***"},
		},
		{
			name:      "at_and_hash_in_password",
			uri:       "mongodb://user:p@ss#word@host.example.com:27017/app?tls=true",
			forbidden: []string{"user:", "p@ss", "ss#word"},
			mustHave:  []string{"mongodb://***:***@host.example.com:27017/app?tls=true"},
		},
		{
			name:      "at_and_question_in_password",
			uri:       "mongodb://user:p@ss?k=v@host.example.com:27017",
			forbidden: []string{"user:", "p@ss", "k=v"},
			mustHave:  []string{"mongodb://***:***@host.example.com:27017"},
		},
		{
			name:      "srv_slash_and_question_kv_in_password",
			uri:       "mongodb+srv://user:p/ss?k=v@cluster.example.net",
			forbidden: []string{"user:", "p/ss", "k=v"},
			mustHave:  []string{"mongodb+srv://***:***@cluster.example.net"},
		},
		{
			name:      "portless_slash_and_question_kv_in_password",
			uri:       "mongodb://user:p/ss?k=v@host.example.com",
			forbidden: []string{"user:", "p/ss", "k=v"},
			mustHave:  []string{"mongodb://***:***@host.example.com"},
		},
		{
			name:      "query_at_and_secret_colon_param",
			uri:       "mongodb://user:pass@host.example.com:27017/app?tag=a@b&authMechanismProperties=AWS_SESSION_TOKEN:Tok123",
			forbidden: []string{"user:", "pass@", "AWS_SESSION_TOKEN", "Tok123"},
			mustHave:  []string{"mongodb://***:***@host.example.com:27017/app?tag=a@b&authMechanismProperties=***"},
		},
		{
			name:      "secret_query_param_with_later_question_mark",
			uri:       "mongodb://user:pass@host.example.com:27017/app?tlsCertificateKeyFilePassword=SecretKey&note=why?",
			forbidden: []string{"user:", "pass@", "SecretKey"},
			mustHave:  []string{"@host.example.com:27017/app?tlsCertificateKeyFilePassword=***&note=why?"},
		},
	}

	r := New(false, "")
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if !HasUnscrubbedURICreds(tc.uri) {
				t.Errorf("HasUnscrubbedURICreds(%q) = false, want true", tc.uri)
			}
			scrubbed := ScrubURI(tc.uri)
			if HasUnscrubbedURICreds(scrubbed) {
				t.Errorf("HasUnscrubbedURICreds(ScrubURI(%q)=%q) = true, want false", tc.uri, scrubbed)
			}
			for _, f := range tc.forbidden {
				if strings.Contains(scrubbed, f) {
					t.Errorf("ScrubURI(%q) = %q leaked %q", tc.uri, scrubbed, f)
				}
			}
			for _, m := range tc.mustHave {
				if !strings.Contains(scrubbed, m) {
					t.Errorf("ScrubURI(%q) = %q missing %q", tc.uri, scrubbed, m)
				}
			}

			msg := "dial failed (" + tc.uri + "); retrying"
			sanitized := r.SanitizeWarning(msg, nil)
			if HasUnscrubbedURIsInText(sanitized) {
				t.Errorf("HasUnscrubbedURIsInText(SanitizeWarning(%q)=%q) = true, want false", msg, sanitized)
			}
			for _, f := range tc.forbidden {
				if strings.Contains(sanitized, f) {
					t.Errorf("SanitizeWarning(%q) = %q leaked %q", msg, sanitized, f)
				}
			}
			if !strings.HasSuffix(sanitized, "); retrying") {
				t.Errorf("SanitizeWarning(%q) = %q ate trailing punctuation", msg, sanitized)
			}
		})
	}

	// Clean URIs (including '@' in non-secret query params without path slash, fragments, or already-redacted credentials) must pass.
	for _, clean := range []string{
		"mongodb://localhost:27017/app",
		"mongodb://localhost:27017?tag=a@b",
		"mongodb://localhost:27017/app?tag=a@b",
		"mongodb://***:***@host:27017/app?tls=true&tag=a@b",
		"mongodb://***:***@host:27017/app?token=***#frag",
		"mongodb://%2A%2A%2A:%2A%2A%2A@host:27017/app?tlsCertificateKeyFilePassword=***",
	} {
		if HasUnscrubbedURICreds(clean) {
			t.Errorf("HasUnscrubbedURICreds(%q) = true, want false", clean)
		}
		if got := ScrubURI(clean); got != clean && !strings.Contains(got, "localhost:27017") && !strings.Contains(got, "host:27017") {
			t.Errorf("ScrubURI(%q) corrupted clean URI -> %q", clean, got)
		}
	}
	if got := ScrubURI("mongodb://localhost:27017?tag=a@b"); got != "mongodb://localhost:27017?tag=a@b" {
		t.Errorf("ScrubURI(credential-free no-slash query with @) = %q, want unchanged", got)
	}
	for _, dirty := range []string{
		"mongodb://localhost:27017/app?tlsCertificateKeyFilePassword=secret",
		"mongodb://***:***@host:27017/app?tlsCertificateKeyFilePassword=SecretKey&note=why?",
		"mongodb://***:***@host:27017/app?tag=a@b&authMechanismProperties=AWS_SESSION_TOKEN:Tok123",
	} {
		if !HasUnscrubbedURICreds(dirty) {
			t.Errorf("HasUnscrubbedURICreds(%q) = false, want true", dirty)
		}
	}
}
