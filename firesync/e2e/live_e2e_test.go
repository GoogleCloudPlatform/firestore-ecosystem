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
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/test-infra/firestore"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
)

const (
	seedDocCount    = 20
	liveCDCDocCount = 2
)

func TestFireSyncLiveE2E(t *testing.T) {
	cfg := loadE2EConfig(t)

	ctx, cancel := newE2EContext(t, e2eTestTimeout)
	defer cancel()

	firesyncBin := resolveFireSyncBinary(ctx, t)

	// Verify and seed the local source MongoDB before provisioning Cloud Firestore
	// so local setup errors fail fast without creating GCP resources.
	srcClient := connectMongo(ctx, t, cfg.sourceURI)
	srcDBName := fmt.Sprintf("srcdb_%s", randomSuffix(t))
	const collName = "items"
	t.Cleanup(func() {
		dropCtx, dropCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer dropCancel()
		_ = srcClient.Database(srcDBName).Drop(dropCtx)
	})

	if cfg.sharded {
		configureHashedShardedCollection(ctx, t, srcClient, srcDBName, collName)
	}
	srcColl := srcClient.Database(srcDBName).Collection(collName)
	seedExtraSourceDocs(ctx, t, srcColl, 0, seedDocCount, cfg.sharded)

	targetDB := firestore.ProvisionMongoCompatDB(ctx, t, cfg.projectID, cfg.location)
	dstClient := connectMongo(ctx, t, targetDB.URI)
	dstColl := dstClient.Database(targetDB.ID).Collection(collName)

	workDir := t.TempDir()
	cfgPayload := newSinglePairConfig(cfg.sourceURI, srcDBName, targetDB.URI, targetDB.ID, false, collName)
	cfgPath := writeFireSyncConfigPayload(t, workDir, "config.json", cfgPayload)

	totalExpected := seedDocCount + liveCDCDocCount
	redactedOut := runFireSyncLive(ctx, t, firesyncBin, workDir, cfgPath, func(runCtx context.Context) {
		seedExtraSourceDocs(runCtx, t, srcColl, seedDocCount, liveCDCDocCount, cfg.sharded)
		waitForDocCount(runCtx, t, dstColl, int64(totalExpected))
	})

	wantDocs := readAllDocsCanonical(ctx, t, srcColl)
	diff, err := diffCollectionParity(ctx, dstColl, wantDocs)
	if err != nil {
		t.Fatalf("diffCollectionParity(%q) failed: %v\nfiresync output:\n%s", collName, err, redactedOut)
	}
	if diff != "" {
		t.Fatalf("%s\nfiresync output:\n%s", diff, redactedOut)
	}
	t.Logf("Verified %d/%d backfill + live CDC documents match 1:1 in Firestore database %s (sharded=%v)", totalExpected, totalExpected, targetDB.ID, cfg.sharded)
}

func seedSmokeSourceCollection(ctx context.Context, t *testing.T, coll *mongo.Collection, sharded bool) []bson.M {
	t.Helper()
	seedExtraSourceDocs(ctx, t, coll, 0, seedDocCount, sharded)
	return readAllDocsCanonical(ctx, t, coll)
}

func seedExtraSourceDocs(ctx context.Context, t *testing.T, coll *mongo.Collection, startIdx, count int, sharded bool) {
	t.Helper()
	seedDocs := make([]any, 0, count)
	baseTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for offset := 0; offset < count; offset++ {
		i := startIdx + offset
		seedDocs = append(seedDocs, bson.M{
			"_id":       fmt.Sprintf("doc-%02d", i),
			"index":     int64(i),
			"name":      fmt.Sprintf("item-%02d", i),
			"active":    i%2 == 0,
			"score":     float64(i) * 1.5,
			"tags":      bson.A{"e2e", fmt.Sprintf("bucket-%d", i%3)},
			"meta":      bson.M{"tier": int64(i % 4), "sharded": sharded},
			"createdAt": primitive.NewDateTimeFromTime(baseTime.Add(time.Duration(i) * time.Minute)),
		})
	}
	if _, err := coll.InsertMany(ctx, seedDocs); err != nil {
		t.Fatalf("InsertMany(%q): %v", coll.Name(), firestore.RedactURI(err.Error()))
	}
}

func waitForDocCount(ctx context.Context, t *testing.T, coll *mongo.Collection, wantCount int64) {
	t.Helper()
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for {
		countCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		gotCount, err := coll.CountDocuments(countCtx, bson.D{})
		cancel()
		if err == nil && gotCount >= wantCount {
			return
		}

		select {
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s document count >= %d (last count=%d, err=%v)", coll.Name(), wantCount, gotCount, err)
		case <-ticker.C:
		}
	}
}
