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

package capturefile

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

func TestLoad_JSONAndMalformedJSONL(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()

	// Standard JSON file round-trip.
	jsonPath := filepath.Join(dir, "capture.json")
	orig := schema.WorkloadCapture{
		SchemaVersion: schema.CurrentSchemaVersion,
		Label:         "offpeak",
		Cluster:       schema.ClusterMetadata{TopologyType: "standalone", MongoDBVersion: "8.0.0"},
	}
	encoded, err := json.Marshal(orig)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	if err := os.WriteFile(jsonPath, encoded, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	got, err := Load(jsonPath, nil)
	if err != nil {
		t.Fatalf("Load(json): %v", err)
	}
	if got.Label != "offpeak" || got.Cluster.MongoDBVersion != "8.0.0" {
		t.Fatalf("Load(json) = %+v, want offpeak / 8.0.0", got)
	}

	// All-malformed JSONL must return an error.
	badPath := filepath.Join(dir, "corrupt.jsonl")
	if err := os.WriteFile(badPath, []byte("{not-json\n{\"foo\":\"bar\"}\n"), 0o600); err != nil {
		t.Fatalf("WriteFile(corrupt): %v", err)
	}
	var stderr bytes.Buffer
	if _, err := Load(badPath, &stderr); err == nil || !strings.Contains(err.Error(), "0 valid records") {
		t.Fatalf("Load(corrupt) err = %v, want 0 valid records error", err)
	}
}
