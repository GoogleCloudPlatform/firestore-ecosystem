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
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/migration"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/test-infra/firestore"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
)

// sourceWriteInserts is the number of documents each applySourceWrites call inserts.
const sourceWriteInserts = 5

// TestFireSyncCaptureTokenBackfillThenCDCE2E runs the three commands of a manual
// migration in order, in one working directory, with source writes between them:
//
//	capture-resume-token -> backfill-only -> cdc-only
//
// The writes made after the backfill and before cdc-only starts can only reach
// the target if cdc-only resumes from the token that capture-resume-token saved.
func TestFireSyncCaptureTokenBackfillThenCDCE2E(t *testing.T) {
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

	// All three commands share one working directory: cdc-only resumes from the
	// token that capture-resume-token saves there.
	workDir := t.TempDir()
	cfgPayload := newSinglePairConfig(cfg.sourceURI, srcDBName, targetDB.URI, targetDB.ID, false, collName)
	cfgPath := writeFireSyncConfigPayload(t, workDir, "config.json", cfgPayload)

	// Step 1: save the CDC starting point.
	runFireSyncCaptureResumeToken(ctx, t, firesyncBin, workDir, cfgPath)
	stateDir := defaultStateDir(workDir)
	tokenFiles, err := filepath.Glob(filepath.Join(stateDir, "resumeToken*.json"))
	if err != nil {
		t.Fatalf("filepath.Glob(resumeToken*.json): %v", err)
	}
	if len(tokenFiles) == 0 {
		t.Fatalf("firesync -mode=capture-resume-token saved no resumeToken*.json file in %q", stateDir)
	}

	// Writes after the token is saved and before the backfill. The backfill copies
	// their result, and cdc-only later replays them on top of it.
	nextIdx := seedDocCount
	applySourceWrites(ctx, t, srcColl, nextIdx, "doc-00", "doc-01", cfg.sharded)
	nextIdx += sourceWriteInserts

	// Step 2: copy existing data.
	backfillOut := runFireSyncBackfillOnly(ctx, t, firesyncBin, workDir, cfgPath)
	if !strings.Contains(backfillOut, "Backfill completed successfully") {
		t.Fatalf("firesync -mode=backfill-only did not log \"Backfill completed successfully\"\nfiresync output:\n%s", backfillOut)
	}
	diff, err := diffCollectionParity(ctx, dstColl, readAllDocsCanonical(ctx, t, srcColl))
	if err != nil {
		t.Fatalf("diffCollectionParity(%q) after backfill-only failed: %v\nfiresync output:\n%s", collName, err, backfillOut)
	}
	if diff != "" {
		t.Fatalf("target does not match the source after backfill-only:\n%s\nfiresync output:\n%s", diff, backfillOut)
	}

	// Writes after the backfill and before cdc-only starts. No FireSync process is
	// running, so only cdc-only resuming from the saved token can deliver them.
	applySourceWrites(ctx, t, srcColl, nextIdx, "doc-02", "doc-03", cfg.sharded)
	nextIdx += sourceWriteInserts
	diff, err = diffCollectionParity(ctx, dstColl, readAllDocsCanonical(ctx, t, srcColl))
	if err != nil {
		t.Fatalf("diffCollectionParity(%q) before cdc-only failed: %v", collName, err)
	}
	if diff == "" {
		t.Fatal("target already matches the source before cdc-only started, so this test cannot show the handoff")
	}

	// Step 3: replicate changes from the saved token.
	cdcOut := runFireSyncCDCOnly(ctx, t, firesyncBin, workDir, cfgPath, func(runCtx context.Context) {
		waitForCollectionParity(runCtx, t, srcColl, dstColl)

		// Writes while cdc-only is running.
		applySourceWrites(runCtx, t, srcColl, nextIdx, "doc-04", "doc-05", cfg.sharded)
		waitForCollectionParity(runCtx, t, srcColl, dstColl)
	})
	if strings.Contains(cdcOut, "No global resume token found") {
		t.Errorf("firesync -mode=cdc-only did not find the saved resume token and started from the current time\nfiresync output:\n%s", cdcOut)
	}

	wantDocs := readAllDocsCanonical(ctx, t, srcColl)
	diff, err = diffCollectionParity(ctx, dstColl, wantDocs)
	if err != nil {
		t.Fatalf("diffCollectionParity(%q) failed: %v\nfiresync output:\n%s", collName, err, cdcOut)
	}
	if diff != "" {
		t.Fatalf("%s\nfiresync output:\n%s", diff, cdcOut)
	}

	dlqPath := filepath.Join(stateDir, "dlq-global.jsonl")
	if _, err := os.Stat(dlqPath); err != nil {
		t.Fatalf("expected dead letter queue %q inside state directory: %v\nfiresync output:\n%s", dlqPath, err, cdcOut)
	}
	hasFailed, err := migration.HasActiveFailedRecords(dlqPath)
	if err != nil {
		t.Fatalf("HasActiveFailedRecords(%q): %v", dlqPath, err)
	}
	if hasFailed {
		t.Errorf("dead letter queue %s has failed records after cdc-only\nfiresync output:\n%s", filepath.Base(dlqPath), cdcOut)
	}

	// Verify no FireSync runtime state files leaked into root workDir.
	entries, err := os.ReadDir(workDir)
	if err != nil {
		t.Fatalf("os.ReadDir(%q): %v", workDir, err)
	}
	for _, entry := range entries {
		name := entry.Name()
		if name != "config.json" && name != migration.DefaultStateDir {
			t.Errorf("unexpected file or directory %q leaked into root working directory %q", name, workDir)
		}
	}
	t.Logf("Verified %d/%d documents match 1:1 in Firestore database %s after capture-resume-token, backfill-only and cdc-only (sharded=%v)",
		len(wantDocs), len(wantDocs), targetDB.ID, cfg.sharded)
}

// applySourceWrites makes one round of source changes: sourceWriteInserts new
// documents starting at index startIdx, one update and one delete.
func applySourceWrites(ctx context.Context, t *testing.T, coll *mongo.Collection, startIdx int, updateID, deleteID string, sharded bool) {
	t.Helper()
	seedExtraSourceDocs(ctx, t, coll, startIdx, sourceWriteInserts, sharded)

	update := bson.M{"$set": bson.M{"name": fmt.Sprintf("updated-with-%02d", startIdx), "score": float64(-1)}}
	updateRes, err := coll.UpdateOne(ctx, bson.M{"_id": updateID}, update)
	if err != nil {
		t.Fatalf("UpdateOne(%q, _id=%q): %v", coll.Name(), updateID, firestore.RedactURI(err.Error()))
	}
	if updateRes.ModifiedCount != 1 {
		t.Fatalf("UpdateOne(%q, _id=%q) modified %d documents, want 1", coll.Name(), updateID, updateRes.ModifiedCount)
	}

	deleteRes, err := coll.DeleteOne(ctx, bson.M{"_id": deleteID})
	if err != nil {
		t.Fatalf("DeleteOne(%q, _id=%q): %v", coll.Name(), deleteID, firestore.RedactURI(err.Error()))
	}
	if deleteRes.DeletedCount != 1 {
		t.Fatalf("DeleteOne(%q, _id=%q) deleted %d documents, want 1", coll.Name(), deleteID, deleteRes.DeletedCount)
	}
}
