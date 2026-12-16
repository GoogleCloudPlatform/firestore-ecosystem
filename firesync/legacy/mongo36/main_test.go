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
	"path/filepath"
	"strings"
	"testing"

	assesscli "github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/cli"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/mongoclient"
)

func TestLegacy36DriverRegistered(t *testing.T) {
	info := mongoclient.CurrentDriverInfo()
	if info.Variant != "legacy36" {
		t.Fatalf("Variant = %q, want legacy36 (version=%q)", info.Variant, info.DriverVersion)
	}
	if info.MinMongoServer != "3.6" || info.MaxMongoServer != "8.0" {
		t.Fatalf("server range = %s-%s, want 3.6-8.0", info.MinMongoServer, info.MaxMongoServer)
	}
	if info.WireRange != "6..25" {
		t.Fatalf("WireRange = %q, want 6..25", info.WireRange)
	}
}

func TestLegacy36CLISimulateAndInspect(t *testing.T) {
	outPath := filepath.Join(t.TempDir(), "sample.json")
	var out, errBuf bytes.Buffer
	if err := assesscli.Run(context.Background(), []string{"version"}, &out, &errBuf, func(string) string { return "" }); err != nil {
		t.Fatalf("version: %v", err)
	}
	if !strings.Contains(out.String(), "MongoDB 3.6-8.0") {
		t.Errorf("version output = %q, want MongoDB 3.6-8.0", out.String())
	}

	out.Reset()
	if err := assesscli.Run(context.Background(), []string{"simulate", "--duration-hours", "12", "--out", outPath}, &out, &errBuf, func(string) string { return "" }); err != nil {
		t.Fatalf("simulate: %v", err)
	}
	out.Reset()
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
	if !strings.Contains(out.String(), `"schema_version": 1`) || !strings.Contains(out.String(), `"legacy36"`) {
		t.Errorf("unexpected --json assess version output: %q", out.String())
	}
}
