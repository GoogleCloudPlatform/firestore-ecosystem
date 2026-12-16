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

package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	assesscli "github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/cli"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/mongoclient"
)

func TestLegacy26DriverRegistered(t *testing.T) {
	info := mongoclient.CurrentDriverInfo()
	if info.Variant != "legacy26" {
		t.Fatalf("Variant = %q, want legacy26", info.Variant)
	}
	if info.MinMongoServer != "2.6" || info.MaxMongoServer != "6.0" {
		t.Fatalf("server range = %s-%s, want 2.6-6.0", info.MinMongoServer, info.MaxMongoServer)
	}
	if info.WireRange != "2..17" {
		t.Fatalf("WireRange = %q, want 2..17", info.WireRange)
	}
}

func TestLegacy26BuildV1ClientOptions_EnforcesTLS12(t *testing.T) {
	if _, err := buildV1ClientOptions(mongoclient.ConnectOptions{URI: "mongodb://127.0.0.1:27017"}); err == nil {
		t.Fatal("buildV1ClientOptions accepted plaintext URI without AllowInsecureTransport")
	}

	tlsOpts, err := buildV1ClientOptions(mongoclient.ConnectOptions{URI: "mongodb://db.example.com:27017/?tls=true"})
	if err != nil {
		t.Fatalf("buildV1ClientOptions tls=true: %v", err)
	}
	if tlsOpts.TLSConfig == nil || tlsOpts.TLSConfig.MinVersion != tls.VersionTLS12 {
		t.Fatalf("TLSConfig = %+v, want MinVersion TLS 1.2+", tlsOpts.TLSConfig)
	}

	plainOpts, err := buildV1ClientOptions(mongoclient.ConnectOptions{
		URI:                    "mongodb://127.0.0.1:27017",
		AllowInsecureTransport: true,
	})
	if err != nil {
		t.Fatalf("buildV1ClientOptions allowInsecure: %v", err)
	}
	if plainOpts.TLSConfig != nil {
		t.Errorf("plaintext URI unexpectedly set TLSConfig: %+v", plainOpts.TLSConfig)
	}
}

func TestLegacy26WatchTimeoutHelpersAndCLI(t *testing.T) {
	liveCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if !mongoclient.IsBurstTimeoutErr(liveCtx, errors.New("calculated server-side timeout (0 ms) is less than or equal to 0")) {
		t.Errorf("expected calculated server-side timeout to be recognized as clean burst timeout")
	}
	if !mongoclient.IsBurstTimeoutErr(liveCtx, errors.New("Timeout would be exceeded")) {
		t.Errorf("expected Timeout would be exceeded to be recognized as clean burst timeout")
	}
	if mongoclient.IsBurstTimeoutErr(liveCtx, errors.New("Unauthorized")) {
		t.Errorf("expected Unauthorized not to be treated as burst timeout")
	}

	shortCtx, cancelShort := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancelShort()
	if !mongoclient.IsBurstContextExpired(shortCtx, 500*time.Millisecond) {
		t.Errorf("expected 200ms remaining to satisfy < 500ms expiry check")
	}
	clamped := mongoclient.ClampMaxAwait(shortCtx, 1*time.Second)
	if clamped <= 0 || clamped >= 200*time.Millisecond {
		t.Errorf("ClampMaxAwait = %v, want in (0, 200ms)", clamped)
	}

	outPath := filepath.Join(t.TempDir(), "sample.json")
	var out, errBuf bytes.Buffer
	if err := assesscli.Run(context.Background(), []string{"version"}, &out, &errBuf, func(string) string { return "" }); err != nil {
		t.Fatalf("version: %v", err)
	}
	if !strings.Contains(out.String(), "MongoDB 2.6-6.0") {
		t.Errorf("version output = %q, want MongoDB 2.6-6.0", out.String())
	}
	if err := assesscli.Run(context.Background(), []string{"simulate", "--duration-hours", "12", "--out", outPath}, &out, &errBuf, func(string) string { return "" }); err != nil {
		t.Fatalf("simulate: %v", err)
	}
	if err := assesscli.Run(context.Background(), []string{"status", "--input", outPath, "--compatibility"}, &out, &errBuf, func(string) string { return "" }); err != nil {
		t.Fatalf("status: %v", err)
	}

	extracted, ok := assesscli.ExtractSubcommandArgs([]string{"--json", "assess", "version"}, "assess")
	if !ok {
		t.Fatal("ExtractSubcommandArgs failed for --json assess version")
	}
	out.Reset()
	if err := assesscli.Run(context.Background(), extracted, &out, &errBuf, func(string) string { return "" }); err != nil {
		t.Fatalf("--json assess version: %v", err)
	}
	if !strings.Contains(out.String(), `"schema_version": 1`) || !strings.Contains(out.String(), `"legacy26"`) {
		t.Errorf("unexpected --json assess version output: %q", out.String())
	}
}
