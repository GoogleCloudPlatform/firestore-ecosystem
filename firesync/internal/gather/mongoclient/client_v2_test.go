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

//go:build !legacy26

package mongoclient

import (
	"crypto/tls"
	"testing"
)

func TestBuildV2ClientOptions_EnforcesTLS12(t *testing.T) {
	t.Parallel()

	for _, uri := range []string{
		"mongodb://db.example.com:27017/?tls=true",
		"mongodb+srv://cluster.example.mongodb.net/app",
	} {
		cOpts, err := buildV2ClientOptions(ConnectOptions{URI: uri})
		if err != nil {
			t.Fatalf("buildV2ClientOptions(%q): %v", uri, err)
		}
		if cOpts.TLSConfig == nil {
			t.Fatalf("buildV2ClientOptions(%q): TLSConfig is nil, want MinVersion TLS 1.2+", uri)
		}
		if cOpts.TLSConfig.MinVersion != tls.VersionTLS12 {
			t.Errorf("buildV2ClientOptions(%q): TLSConfig.MinVersion = %#x, want %#x",
				uri, cOpts.TLSConfig.MinVersion, tls.VersionTLS12)
		}
	}

	if _, err := buildV2ClientOptions(ConnectOptions{URI: "mongodb://127.0.0.1:27017"}); err == nil {
		t.Fatal("buildV2ClientOptions accepted plaintext URI without AllowInsecureTransport")
	}

	plainOpts, err := buildV2ClientOptions(ConnectOptions{
		URI:                    "mongodb://127.0.0.1:27017",
		AllowInsecureTransport: true,
	})
	if err != nil {
		t.Fatalf("buildV2ClientOptions plaintext with AllowInsecureTransport: %v", err)
	}
	if plainOpts.TLSConfig != nil {
		t.Errorf("plaintext URI unexpectedly set TLSConfig: %+v", plainOpts.TLSConfig)
	}
}
