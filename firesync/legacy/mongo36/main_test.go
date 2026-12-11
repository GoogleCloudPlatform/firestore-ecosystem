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

	gathercli "github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/gather/cli"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/gather/mongoclient"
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
	if err := gathercli.Run(context.Background(), []string{"version"}, &out, &errBuf, func(string) string { return "" }); err != nil {
		t.Fatalf("version: %v", err)
	}
	if !strings.Contains(out.String(), "MongoDB 3.6-8.0") {
		t.Errorf("version output = %q, want MongoDB 3.6-8.0", out.String())
	}

	out.Reset()
	if err := gathercli.Run(context.Background(), []string{"simulate", "--duration-hours", "12", "--out", outPath}, &out, &errBuf, func(string) string { return "" }); err != nil {
		t.Fatalf("simulate: %v", err)
	}
	out.Reset()
	if err := gathercli.Run(context.Background(), []string{"inspect", "--input", outPath}, &out, &errBuf, func(string) string { return "" }); err != nil {
		t.Fatalf("inspect: %v", err)
	}
}
