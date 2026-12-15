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

package mongoclient

import (
	"strings"
	"testing"
)

func TestInspectAndValidateTransportSecurity(t *testing.T) {
	t.Parallel()

	t.Run("accepts mongodb+srv by default", func(t *testing.T) {
		warn, err := ValidateTransportSecurity("mongodb+srv://ro:SuperSecret@cluster.example.mongodb.net/app", false)
		if err != nil || warn != "" {
			t.Fatalf("got warn=%q err=%v, want empty warn and nil err", warn, err)
		}
	})

	t.Run("accepts mongodb with tls=true", func(t *testing.T) {
		warn, err := ValidateTransportSecurity("mongodb://ro:SuperSecret@db.example.com:27017/app?tls=true", false)
		if err != nil || warn != "" {
			t.Fatalf("got warn=%q err=%v, want empty warn and nil err", warn, err)
		}
	})

	t.Run("rejects plaintext mongodb without leaking password", func(t *testing.T) {
		_, err := ValidateTransportSecurity("mongodb://ro:SuperSecret@db.example.com:27017/app?token=TopSecret", false)
		if err == nil {
			t.Fatal("expected transport policy error for plaintext URI")
		}
		msg := err.Error()
		if !strings.Contains(msg, "plaintext transport") || !strings.Contains(msg, "--allow-insecure-transport") {
			t.Errorf("error = %q, want plaintext policy message with --allow-insecure-transport hint", msg)
		}
		for _, secret := range []string{"SuperSecret", "TopSecret"} {
			if strings.Contains(msg, secret) {
				t.Errorf("error leaked secret %q: %q", secret, msg)
			}
		}
	})

	t.Run("rejects tlsInsecure and invalid cert or hostname flags", func(t *testing.T) {
		cases := []struct {
			uri  string
			want string
		}{
			{"mongodb+srv://u:p@cluster.example.net/?tlsInsecure=true", "tlsInsecure=true"},
			{"mongodb://u:p@db.example.com:27017/?tls=true&tlsAllowInvalidCertificates=true", "tlsAllowInvalidCertificates=true"},
			{"mongodb://u:p@db.example.com:27017/?tls=true&tlsAllowInvalidHostnames=true", "tlsAllowInvalidHostnames=true"},
		}
		for _, tc := range cases {
			if _, err := ValidateTransportSecurity(tc.uri, false); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("ValidateTransportSecurity(%q, false) err = %v, want %q", tc.uri, err, tc.want)
			}
		}
	})

	t.Run("rejects conflicting tls and ssl options", func(t *testing.T) {
		if _, err := ValidateTransportSecurity("mongodb://db.example.com:27017/?tls=true&ssl=false", true); err == nil {
			t.Fatal("expected error on conflicting tls/ssl options even with allowInsecure=true")
		}
	})

	t.Run("allows plaintext when allowInsecure is true with sanitized warning", func(t *testing.T) {
		warn, err := ValidateTransportSecurity("mongodb://ro:SuperSecret@127.0.0.1:27017/app", true)
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		if !strings.Contains(warn, "insecure transport") {
			t.Errorf("warn = %q, want insecure transport warning", warn)
		}
		if strings.Contains(warn, "SuperSecret") {
			t.Errorf("warn leaked secret: %q", warn)
		}
	})
}
