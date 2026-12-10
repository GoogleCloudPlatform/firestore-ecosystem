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

package simulate

import (
	"encoding/json"
	"testing"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/gather/schema"
)

func TestBuildSyntheticCapture_DeterministicAndWellFormed(t *testing.T) {
	t.Parallel()

	c1 := BuildSyntheticCapture("1.0.0", 24)
	c2 := BuildSyntheticCapture("1.0.0", 24)

	if c1.SchemaVersion != schema.CurrentSchemaVersion {
		t.Errorf("SchemaVersion = %q, want %q", c1.SchemaVersion, schema.CurrentSchemaVersion)
	}
	if c1.ToolVersion != "1.0.0" {
		t.Errorf("ToolVersion = %q, want 1.0.0", c1.ToolVersion)
	}
	if len(c1.Snapshots) < 2 {
		t.Fatalf("len(Snapshots) = %d, want >= 2", len(c1.Snapshots))
	}
	spanHours := c1.Snapshots[len(c1.Snapshots)-1].Timestamp.Sub(c1.Snapshots[0].Timestamp).Hours()
	if spanHours < 23.9 || spanHours > 24.1 {
		t.Errorf("snapshot span = %.2f hours, want ~24", spanHours)
	}
	if len(c1.Collections) < 2 {
		t.Fatalf("len(Collections) = %d, want >= 2", len(c1.Collections))
	}
	if c1.QueryProfile.TotalSampledOps <= 0 {
		t.Errorf("QueryProfile.TotalSampledOps = %d, want > 0", c1.QueryProfile.TotalSampledOps)
	}
	if c1.Cluster.OplogWindowSeconds != 86400 {
		t.Errorf("Cluster.OplogWindowSeconds = %d, want 86400", c1.Cluster.OplogWindowSeconds)
	}
	if !c1.Collections[0].HasPreAndPostImages {
		t.Errorf("Collections[0].HasPreAndPostImages = false, want true")
	}
	if c1.ChangeStreamUsage == nil || !c1.ChangeStreamUsage.Detected || !c1.ChangeStreamUsage.UsesHistoricalPrePostImages {
		t.Errorf("ChangeStreamUsage = %+v, want Detected=true UsesHistoricalPrePostImages=true consistent with HasPreAndPostImages", c1.ChangeStreamUsage)
	}
	for _, coll := range c1.Collections {
		if coll.Database == "" || coll.Collection == "" || coll.CollectionType == "" {
			t.Errorf("collection missing metadata: %+v", coll)
		}
		if len(coll.DocSamples) == 0 {
			t.Errorf("collection %s.%s missing DocSamples", coll.Database, coll.Collection)
		}
		if len(coll.Indexes) == 0 {
			t.Errorf("collection %s.%s missing Indexes", coll.Database, coll.Collection)
		}
	}

	// Deterministic across repeated invocations (modulo GeneratedAt / Snapshot timestamps).
	c1.GeneratedAt = c2.GeneratedAt
	for i := range c1.Snapshots {
		c1.Snapshots[i].Timestamp = c2.Snapshots[i].Timestamp
	}
	for i := range c1.ChangeStreamBursts {
		c1.ChangeStreamBursts[i].StartedAt = c2.ChangeStreamBursts[i].StartedAt
	}
	b1, err := json.Marshal(c1)
	if err != nil {
		t.Fatalf("json.Marshal(c1): %v", err)
	}
	b2, err := json.Marshal(c2)
	if err != nil {
		t.Fatalf("json.Marshal(c2): %v", err)
	}
	if string(b1) != string(b2) {
		t.Error("BuildSyntheticCapture produced non-deterministic JSON across two calls")
	}

	// Non-positive durationHours defaults cleanly to a 24-hour snapshot span.
	def := BuildSyntheticCapture("1.0.0", 0)
	if len(def.Snapshots) < 2 {
		t.Fatalf("BuildSyntheticCapture(..., 0) returned %d snapshots", len(def.Snapshots))
	}
	defSpan := def.Snapshots[len(def.Snapshots)-1].Timestamp.Sub(def.Snapshots[0].Timestamp).Hours()
	if defSpan < 23.9 || defSpan > 24.1 {
		t.Errorf("BuildSyntheticCapture(..., 0) snapshot span = %.2f hours, want ~24", defSpan)
	}
}
