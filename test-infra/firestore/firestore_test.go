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

package firestore

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/mongo/options"
)

func TestExpandConnectionURI(t *testing.T) {
	tests := []struct {
		name     string
		raw      string
		token    string
		wantPass string
		wantErr  bool
	}{
		{
			name:     "standard_gcloud_token",
			raw:      "\n  mongodb://access_token:$(gcloud auth print-access-token)@94f4c653-b166-40a8-b545-93db9b7cfe8e.us-central1.firestore.goog:443/e2e-db?loadBalanced=true&tls=true&retryWrites=false&authMechanism=PLAIN&authSource=$external\n",
			token:    "fake-oauth-access-token.123",
			wantPass: "fake-oauth-access-token.123",
		},
		{
			name:     "adc_command_substitution_with_reserved_chars",
			raw:      "mongodb://access_token:$(gcloud auth application-default print-access-token)@94f4c653-b166-40a8-b545-93db9b7cfe8e.us-central1.firestore.goog:443/e2e-db?loadBalanced=true&tls=true&retryWrites=false&authMechanism=PLAIN&authSource=$external",
			token:    "tok.plus+slash/eq=colon:at@pct%20space end",
			wantPass: "tok.plus+slash/eq=colon:at@pct%20space end",
		},
		{
			name:    "empty_token",
			raw:     "mongodb://access_token:$(gcloud auth print-access-token)@uid.us-central1.firestore.goog:443/db",
			token:   "   ",
			wantErr: true,
		},
		{
			name:    "unexpanded_substitution",
			raw:     "mongodb://access_token:$(other-command)@uid.us-central1.firestore.goog:443/db",
			token:   "tok",
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := expandConnectionURI(tc.raw, tc.token)
			if (err != nil) != tc.wantErr {
				t.Fatalf("expandConnectionURI(%q, %q) error = %v, wantErr %v", tc.raw, tc.token, err, tc.wantErr)
			}
			if tc.wantErr {
				return
			}
			if strings.Contains(got, "$(") {
				t.Errorf("expandConnectionURI(%q, %q) = %q, contains unexpanded command substitution", tc.raw, tc.token, RedactURI(got))
			}
			opts := options.Client().ApplyURI(got)
			if err := opts.Validate(); err != nil {
				t.Fatalf("options.Client().ApplyURI(%q).Validate() = %v, want nil", RedactURI(got), err)
			}
			if opts.Auth == nil || opts.Auth.Username != "access_token" || opts.Auth.Password != tc.wantPass {
				t.Errorf("expandConnectionURI(%q, %q) parsed Auth = %+v, want Username=%q Password=%q", tc.raw, tc.token, opts.Auth, "access_token", tc.wantPass)
			}
		})
	}
}

func TestBuildFallbackURI(t *testing.T) {
	const token = "tok.special:slash/at@pct%plus+end"
	uri, err := buildFallbackURI("e2e-db", "us-central1", "94f4c653-b166-40a8-b545-93db9b7cfe8e", token)
	if err != nil {
		t.Fatalf("buildFallbackURI() error = %v, want nil", err)
	}

	opts := options.Client().ApplyURI(uri)
	if err := opts.Validate(); err != nil {
		t.Fatalf("options.Client().ApplyURI(%q).Validate() = %v, want nil", RedactURI(uri), err)
	}
	if opts.Auth == nil || opts.Auth.Username != "access_token" || opts.Auth.Password != token {
		t.Errorf("buildFallbackURI() parsed Auth = %+v, want Username=%q Password=%q", opts.Auth, "access_token", token)
	}

	if got, err := buildFallbackURI("e2e-db", "us-central1", "", token); err == nil {
		t.Errorf("buildFallbackURI(empty uid) = %q, nil; want non-nil error", RedactURI(got))
	}
}

func TestRedactURI(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "standard_mongodb_uri",
			in:   "failed to connect to mongodb://access_token:secret-token-123@uid.us-central1.firestore.goog:443/db1?tls=true",
			want: "failed to connect to mongodb://<redacted>@uid.us-central1.firestore.goog:443/db1?tls=true",
		},
		{
			name: "srv_uri",
			in:   "mongodb+srv://admin:pa@ss/word@cluster.example.net/db",
			want: "mongodb+srv://<redacted>@cluster.example.net/db",
		},
		{
			name: "query_param_with_at_sign_no_credentials",
			in:   "mongodb://127.0.0.1:27017/db?appName=test@local",
			want: "mongodb://127.0.0.1:27017/db?appName=test@local",
		},
		{
			name: "adjacent_json_uris",
			in:   `{"source":"mongodb://127.0.0.1:27017/src","target":"mongodb://access_token:secret-123@uid.us-central1.firestore.goog:443/dst"}`,
			want: `{"source":"mongodb://127.0.0.1:27017/src","target":"mongodb://<redacted>@uid.us-central1.firestore.goog:443/dst"}`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := RedactURI(tc.in); got != tc.want {
				t.Errorf("RedactURI(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestResolveConnectionURIFallback(t *testing.T) {
	binDir := t.TempDir()
	fakeGcloud := filepath.Join(binDir, "gcloud")
	script := `#!/usr/bin/env bash
if [[ "$1 $2 $3" == "firestore databases connection-string" ]]; then
  echo "ERROR: unknown command connection-string" >&2
  exit 1
fi
if [[ "$1 $2 $3" == "firestore databases describe" ]]; then
  echo "94f4c653-b166-40a8-b545-93db9b7cfe8e"
  exit 0
fi
exit 1
`
	if err := os.WriteFile(fakeGcloud, []byte(script), 0o755); err != nil {
		t.Fatalf("os.WriteFile(%q) error = %v", fakeGcloud, err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	uri, err := resolveConnectionURI(t.Context(), "test-proj", "us-central1", "e2e-db", "tok:123")
	if err != nil {
		t.Fatalf("resolveConnectionURI() error = %v, want nil", err)
	}
	opts := options.Client().ApplyURI(uri)
	if err := opts.Validate(); err != nil {
		t.Fatalf("options.Client().ApplyURI(%q).Validate() = %v, want nil", RedactURI(uri), err)
	}
	if opts.Auth == nil || opts.Auth.Username != "access_token" || opts.Auth.Password != "tok:123" {
		t.Errorf("resolveConnectionURI() parsed Auth = %+v, want Username=%q Password=%q", opts.Auth, "access_token", "tok:123")
	}
}

func TestWaitForDatabaseReadyHonorsContextCancellation(t *testing.T) {
	opts := options.Client().ApplyURI("mongodb://127.0.0.1:1/e2e-db?connectTimeoutMS=100&serverSelectionTimeoutMS=100")
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()

	start := time.Now()
	err := waitForDatabaseReady(ctx, opts, "e2e-db")
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("waitForDatabaseReady() error = nil, want non-nil error against unreachable port")
	}
	if elapsed > 3*time.Second {
		t.Errorf("waitForDatabaseReady() elapsed = %v after context cancellation, want <= 3s", elapsed)
	}
}
