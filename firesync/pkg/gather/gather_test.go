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

package gather_test

import (
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/gather"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/gather/schema"
)

func TestPublicFacade_RedactorScrubURIAndInspection(t *testing.T) {
	t.Parallel()

	red := gather.NewRedactor(true, "unit-salt")
	if !red.Enabled() {
		t.Fatal("NewRedactor(true).Enabled() = false, want true")
	}
	if got := red.DB("orders_db"); got == "orders_db" || !strings.HasPrefix(got, "db_") {
		t.Errorf("red.DB() = %q, want db_* hash", got)
	}
	if got := red.Collection("invoices"); got == "invoices" || !strings.HasPrefix(got, "coll_") {
		t.Errorf("red.Collection() = %q, want coll_* hash", got)
	}
	if got := red.Index("_id_"); got != "_id_" {
		t.Errorf("red.Index(_id_) = %q, want _id_", got)
	}
	if got := red.Field("_id"); got != "_id" {
		t.Errorf("red.Field(_id) = %q, want _id", got)
	}
	if got := red.Node("mongo-0:27017"); got == "mongo-0:27017" || !strings.HasPrefix(got, "node_") {
		t.Errorf("red.Node() = %q, want node_* hash", got)
	}
	if got := red.Namespace("orders_db.invoices"); strings.Contains(got, "orders_db") || strings.Contains(got, "invoices") {
		t.Errorf("red.Namespace() = %q, leaked raw names", got)
	}

	var nilRed *gather.Redactor
	if nilRed.Enabled() || nilRed.DB("raw") != "raw" {
		t.Errorf("nil Redactor should be disabled passthrough")
	}

	scrubbed := gather.ScrubURI("mongodb://admin:SecretPass@db0.example.com:27017/app?tlsCertificateKeyFilePassword=KeyPass&authSource=admin")
	for _, secret := range []string{"admin:", "SecretPass", "KeyPass"} {
		if strings.Contains(scrubbed, secret) {
			t.Errorf("ScrubURI leaked %q in %q", secret, scrubbed)
		}
	}
	if !strings.Contains(scrubbed, "authSource=admin") {
		t.Errorf("ScrubURI dropped non-secret query param: %q", scrubbed)
	}

	rawDoc, err := bson.Marshal(bson.D{
		{Key: "_id", Value: "doc-1"},
		{Key: "status", Value: "open"},
	})
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}
	rep := gather.InspectRawDocument(rawDoc)
	if rep.Sample.IDType != "String" || rep.Sample.BodyShape.StringCount != 1 {
		t.Errorf("InspectRawDocument = %+v, want String _id and 1 body string", rep)
	}
	idxSample := gather.InspectIndexOnDocument(rawDoc, "status_1", []string{"status"}, []string{"asc"}, false)
	if idxSample.EntryCount != 1 || len(idxSample.EntryShapes) != 1 || idxSample.EntryShapes[0].StringUTF8Bytes != 4 {
		t.Errorf("InspectIndexOnDocument = %+v, want 1 entry with 4-byte string", idxSample)
	}
}

func TestPublicFacade_SyntheticCapture(t *testing.T) {
	t.Parallel()

	sim := gather.BuildSyntheticCapture("1.0.0", 24)
	if sim.SchemaVersion != schema.CurrentSchemaVersion || len(sim.Collections) == 0 || len(sim.Snapshots) < 2 {
		t.Errorf("BuildSyntheticCapture returned incomplete capture: version=%q colls=%d snaps=%d",
			sim.SchemaVersion, len(sim.Collections), len(sim.Snapshots))
	}
}
