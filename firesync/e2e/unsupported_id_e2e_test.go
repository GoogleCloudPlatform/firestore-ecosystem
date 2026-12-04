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

package e2e_test

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/test-infra/firestore"
	"github.com/google/go-cmp/cmp"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
)

func TestFireSyncLiveUnsupportedIDsE2E(t *testing.T) {
	cfg := loadE2EConfig(t)

	ctx, cancel := newE2EContext(t, e2eTestTimeout)
	defer cancel()

	firesyncBin := resolveFireSyncBinary(ctx, t)

	srcClient := connectMongo(ctx, t, cfg.sourceURI)
	srcDBName := fmt.Sprintf("srcdb_ids_%s", randomSuffix(t))
	const collName = "unsupported_ids"
	t.Cleanup(func() {
		dropCtx, dropCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer dropCancel()
		_ = srcClient.Database(srcDBName).Drop(dropCtx)
	})

	if cfg.sharded {
		configureHashedShardedCollection(ctx, t, srcClient, srcDBName, collName)
	}
	wantDocs := seedUnsupportedIDCollection(ctx, t, srcClient.Database(srcDBName).Collection(collName))

	targetDB := firestore.ProvisionMongoCompatDB(ctx, t, cfg.projectID, cfg.location)
	dstClient := connectMongo(ctx, t, targetDB.URI)
	dstColl := dstClient.Database(targetDB.ID).Collection(collName)

	workDir := t.TempDir()
	cfgPayload := newSinglePairConfig(cfg.sourceURI, srcDBName, targetDB.URI, targetDB.ID, false, collName)
	cfgPath := writeFireSyncConfigPayload(t, workDir, "config.json", cfgPayload)
	redactedOut := runFireSyncLive(ctx, t, firesyncBin, workDir, cfgPath, nil)

	gotDocs := readDocsByIndex(ctx, t, dstColl)

	if diff := cmp.Diff(wantDocs, gotDocs); diff != "" {
		t.Fatalf("firesync -mode=backfill-and-cdc(%q) documents mismatch (-want +got):\n%s\nfiresync output:\n%s",
			collName, diff, redactedOut)
	}
	t.Logf("Verified %d/%d mixed native and converted-_id documents in Firestore database %s (sharded=%v)",
		len(gotDocs), len(wantDocs), targetDB.ID, cfg.sharded)
}

// seedUnsupportedIDCollection seeds a single batch mixing native supported _id
// types (strings including "", booleans, zero int64, and valid embedded
// documents including nested arrays) with unsupported DateTime, Timestamp,
// Decimal128, and invalid composite _ids so -mode=backfill-and-cdc exercises proactive
// invalid-_id conversion across backfill. (Top-level Array and Regex _ids are
// rejected by source MongoDB itself and are covered by hermetic unit tests in
// retry_test.go and transform_test.go.)
func seedUnsupportedIDCollection(ctx context.Context, t *testing.T, coll *mongo.Collection) []bson.M {
	t.Helper()
	dec128, err := primitive.ParseDecimal128("123.45")
	if err != nil {
		t.Fatalf("ParseDecimal128: %v", err)
	}
	records := []struct {
		srcID  any
		wantID any
		kind   string
	}{
		{
			srcID:  "native-00",
			wantID: "native-00",
			kind:   "string",
		},
		{
			srcID:  "",
			wantID: "",
			kind:   "empty_string",
		},
		{
			srcID:  int64(0),
			wantID: int64(0),
			kind:   "zero_int64",
		},
		{
			srcID:  true,
			wantID: true,
			kind:   "bool",
		},
		{
			srcID:  bson.D{{Key: "tenant", Value: "acme"}, {Key: "seq", Value: int32(1)}},
			wantID: bson.M{"tenant": "acme", "seq": int32(1)},
			kind:   "embedded_doc",
		},
		{
			srcID:  bson.D{{Key: "tenant", Value: "acme"}, {Key: "tags", Value: bson.A{"a", int32(2)}}},
			wantID: bson.M{"tenant": "acme", "tags": bson.A{"a", int32(2)}},
			kind:   "embedded_doc_nested_array",
		},
		{
			srcID:  bson.D{{Key: "__reserved__", Value: int32(1)}},
			wantID: bson.M{"__reserved__": int32(1)},
			kind:   "embedded_doc_double_underscore_key",
		},
		{
			srcID:  primitive.DateTime(1700000000000),
			wantID: "_converted:datetime:1700000000000",
			kind:   "converted_date",
		},
		{
			srcID:  primitive.DateTime(1700000060000),
			wantID: "_converted:datetime:1700000060000",
			kind:   "converted_date",
		},
		{
			srcID:  primitive.Timestamp{T: 1700000000, I: 1},
			wantID: "_converted:timestamp:1700000000_1",
			kind:   "converted_ts",
		},
		{
			srcID:  primitive.Timestamp{T: 1700000001, I: 2},
			wantID: "_converted:timestamp:1700000001_2",
			kind:   "converted_ts",
		},
		{
			srcID:  dec128,
			wantID: "_converted:decimal128:123.45",
			kind:   "converted_decimal128",
		},
		{
			srcID:  bson.D{{Key: "_id", Value: int32(1)}},
			wantID: `_converted:document:{"_id":1}`,
			kind:   "converted_nested_id_key_doc",
		},
		{
			srcID:  bson.D{{Key: "k", Value: "__reserved__"}},
			wantID: `_converted:document:{"k":"__reserved__"}`,
			kind:   "converted_reserved_val_doc",
		},
		{
			srcID:  bson.D{{Key: "tenant", Value: "acme"}, {Key: "ts", Value: primitive.Timestamp{T: 1700000000, I: 9}}},
			wantID: `_converted:document:{"tenant":"acme","ts":{"T":1700000000,"I":9}}`,
			kind:   "converted_nested_ts_doc",
		},
	}

	srcDocs := make([]any, len(records))
	wantDocs := make([]bson.M, len(records))
	for i, rec := range records {
		idx := int64(i)
		srcDocs[i] = bson.D{
			{Key: "_id", Value: rec.srcID},
			{Key: "index", Value: idx},
			{Key: "kind", Value: rec.kind},
		}
		wantDocs[i] = bson.M{
			"_id":   rec.wantID,
			"index": idx,
			"kind":  rec.kind,
		}
	}

	if _, err := coll.InsertMany(ctx, srcDocs); err != nil {
		t.Fatalf("InsertMany(%q): %v", coll.Name(), firestore.RedactURI(err.Error()))
	}
	return wantDocs
}

func readDocsByIndex(ctx context.Context, t *testing.T, coll *mongo.Collection) []bson.M {
	t.Helper()
	cur, err := coll.Find(ctx, bson.D{})
	if err != nil {
		t.Fatalf("Find(%q): %v", coll.Name(), firestore.RedactURI(err.Error()))
	}
	defer cur.Close(ctx)

	var docs []bson.M
	if err := cur.All(ctx, &docs); err != nil {
		t.Fatalf("cursor.All(%q): %v", coll.Name(), firestore.RedactURI(err.Error()))
	}
	slices.SortFunc(docs, func(a, b bson.M) int {
		ai, _ := a["index"].(int64)
		bi, _ := b["index"].(int64)
		if ai < bi {
			return -1
		}
		if ai > bi {
			return 1
		}
		return 0
	})
	return docs
}
