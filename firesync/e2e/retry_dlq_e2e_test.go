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
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/test-infra/firestore"
	"github.com/google/go-cmp/cmp"
	"go.mongodb.org/mongo-driver/bson"
)

const (
	// retryDLQNestingLevels is deeper than the 20 levels of nesting that Firestore accepts, so
	// Firestore rejects a document with a field nested this deep.
	retryDLQNestingLevels = 24
	// retryDLQLongFieldNameLength is over the 1,000 characters above which FireSync, with
	// convertLongFieldNamesInNestedDocs switched on, stores the enclosing nested document as a
	// JSON string. Firestore accepts that string.
	retryDLQLongFieldNameLength = 1001
	// retryDLQRejectedDocCount is the number of source documents Firestore rejects at first.
	retryDLQRejectedDocCount = 2
)

// TestFireSyncRetryDLQE2E covers -mode=retry-dlq, with a source collection that is mapped to a
// target collection of a different name:
//   - backfill-only copies the documents Firestore accepts and puts the rejected ones in the dead
//     letter queue;
//   - retry-dlq with the same configuration fails for them again and keeps them in the queue;
//   - retry-dlq with a configuration that makes them acceptable writes them to the mapped target
//     collection and empties the queue.
func TestFireSyncRetryDLQE2E(t *testing.T) {
	cfg := loadE2EConfig(t)

	ctx, cancel := newE2EContext(t, e2eTestTimeout)
	defer cancel()

	firesyncBin := resolveFireSyncBinary(ctx, t)

	// Verify and seed the local source MongoDB before provisioning Cloud Firestore
	// so local setup errors fail fast without creating GCP resources.
	srcClient := connectMongo(ctx, t, cfg.sourceURI)
	srcDBName := fmt.Sprintf("srcdb_retry_%s", randomSuffix(t))
	const (
		srcCollName = "retry_source"
		dstCollName = "retry_target"
	)
	t.Cleanup(func() {
		dropCtx, dropCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer dropCancel()
		_ = srcClient.Database(srcDBName).Drop(dropCtx)
	})

	if cfg.sharded {
		configureHashedShardedCollection(ctx, t, srcClient, srcDBName, srcCollName)
	}
	srcColl := srcClient.Database(srcDBName).Collection(srcCollName)
	acceptedDocs := seedSmokeSourceCollection(ctx, t, srcColl, cfg.sharded)
	rejectedDocs := make([]any, 0, retryDLQRejectedDocCount)
	for i := range retryDLQRejectedDocCount {
		rejectedDocs = append(rejectedDocs, bson.M{
			"_id":  rejectedDocID(i),
			"name": rejectedDocName(i),
			"deep": tooDeepSubdocument(int32(i)),
		})
	}
	if _, err := srcColl.InsertMany(ctx, rejectedDocs); err != nil {
		t.Fatalf("InsertMany(%q, rejected documents): %v", srcCollName, firestore.RedactURI(err.Error()))
	}

	targetDB := firestore.ProvisionMongoCompatDB(ctx, t, cfg.projectID, cfg.location)
	dstDB := connectMongo(ctx, t, targetDB.URI).Database(targetDB.ID)
	dstColl := dstDB.Collection(dstCollName)

	workDir := t.TempDir()
	cfgPayload := newSinglePairConfig(cfg.sourceURI, srcDBName, targetDB.URI, targetDB.ID, false, srcCollName)
	cfgPayload.DatabasePairs[0].Target.Collections[0].TargetCollection = dstCollName
	cfgPath := writeFireSyncConfigPayload(t, workDir, "config.json", cfgPayload)

	// Step 1: the backfill copies the accepted documents and puts the rejected ones in the queue.
	backfillOut := runFireSyncBackfillOnly(ctx, t, firesyncBin, workDir, cfgPath)
	diff, err := diffCollectionParity(ctx, dstColl, acceptedDocs)
	if err != nil {
		t.Fatalf("diffCollectionParity(%q) after backfill-only failed: %v\nfiresync output:\n%s", dstCollName, err, backfillOut)
	}
	if diff != "" {
		t.Fatalf("%q does not hold exactly the accepted documents after backfill-only:\n%s\nfiresync output:\n%s", dstCollName, diff, backfillOut)
	}
	if got := queuedBackfillFailures(t, workDir); got != retryDLQRejectedDocCount {
		t.Fatalf("dead letter queue has %d backfill failure(s) after backfill-only, want %d\nfiresync output:\n%s", got, retryDLQRejectedDocCount, backfillOut)
	}

	// Step 2: with the same configuration, retry-dlq fails for them again and keeps them queued.
	retryOut := runFireSyncRetryDLQ(ctx, t, firesyncBin, workDir, cfgPath)
	if want := fmt.Sprintf("processed %d, succeeded 0, failed %d", retryDLQRejectedDocCount, retryDLQRejectedDocCount); !strings.Contains(retryOut, want) {
		t.Fatalf("firesync -mode=retry-dlq with the configuration unchanged did not log %q\nfiresync output:\n%s", want, retryOut)
	}
	if got := queuedBackfillFailures(t, workDir); got != retryDLQRejectedDocCount {
		t.Fatalf("dead letter queue has %d backfill failure(s) after a retry that failed, want %d\nfiresync output:\n%s", got, retryDLQRejectedDocCount, retryOut)
	}

	// Step 3: with convertLongFieldNamesInNestedDocs switched on, retry-dlq writes them.
	cfgPayload.ConvertLongFieldNamesInNestedDocs = true
	cfgPath = writeFireSyncConfigPayload(t, workDir, "config.json", cfgPayload)
	retryOut = runFireSyncRetryDLQ(ctx, t, firesyncBin, workDir, cfgPath)
	if want := fmt.Sprintf("processed %d, succeeded %d, failed 0", retryDLQRejectedDocCount, retryDLQRejectedDocCount); !strings.Contains(retryOut, want) {
		t.Fatalf("firesync -mode=retry-dlq did not log %q\nfiresync output:\n%s", want, retryOut)
	}
	if got := queuedBackfillFailures(t, workDir); got != 0 {
		t.Errorf("dead letter queue has %d backfill failure(s) after a retry that succeeded, want 0\nfiresync output:\n%s", got, retryOut)
	}

	// The retried documents are in the mapped target collection, next to the accepted ones.
	wantCount := int64(len(acceptedDocs) + retryDLQRejectedDocCount)
	gotCount, err := dstColl.CountDocuments(ctx, bson.D{})
	if err != nil {
		t.Fatalf("CountDocuments(%q): %v", dstCollName, firestore.RedactURI(err.Error()))
	}
	if gotCount != wantCount {
		t.Errorf("target collection %q has %d documents after retry-dlq, want %d\nfiresync output:\n%s", dstCollName, gotCount, wantCount, retryOut)
	}
	for i := range retryDLQRejectedDocCount {
		id := rejectedDocID(i)
		var got bson.M
		if err := dstColl.FindOne(ctx, bson.M{"_id": id}).Decode(&got); err != nil {
			t.Errorf("FindOne(%q, _id=%q) after retry-dlq: %v", dstCollName, id, firestore.RedactURI(err.Error()))
			continue
		}
		if wantName := rejectedDocName(i); got["name"] != wantName {
			t.Errorf("document %q on the target has name %v, want %q", id, got["name"], wantName)
		}
		deepJSON, ok := got["deep"].(string)
		if !ok {
			t.Errorf("document %q on the target has a deep field of type %T, want the nested document as a JSON string", id, got["deep"])
			continue
		}
		var gotDeep any
		if err := json.Unmarshal([]byte(deepJSON), &gotDeep); err != nil {
			t.Errorf("document %q on the target: deep is not valid JSON: %v", id, err)
			continue
		}
		if diff := cmp.Diff(jsonValue(t, tooDeepSubdocument(int32(i))), gotDeep); diff != "" {
			t.Errorf("document %q: nested document mismatch (-source +target):\n%s", id, diff)
		}
	}

	// Nothing was written to a target collection named after the source collection.
	strayCount, err := dstDB.Collection(srcCollName).CountDocuments(ctx, bson.D{})
	if err != nil {
		t.Fatalf("CountDocuments(%q): %v", srcCollName, firestore.RedactURI(err.Error()))
	}
	if strayCount != 0 {
		t.Errorf("target collection %q, named after the source collection, has %d documents, want 0: retry-dlq must write to %q\nfiresync output:\n%s", srcCollName, strayCount, dstCollName, retryOut)
	}
	if t.Failed() {
		return
	}
	t.Logf("Verified %d accepted and %d retried documents in target collection %s of Firestore database %s (sharded=%v)",
		len(acceptedDocs), retryDLQRejectedDocCount, dstCollName, targetDB.ID, cfg.sharded)
}

// rejectedDocID returns the _id of the i-th source document that Firestore rejects at first.
func rejectedDocID(i int) string {
	return fmt.Sprintf("rejected-%02d", i)
}

// rejectedDocName returns the name field of the i-th source document that Firestore rejects at
// first.
func rejectedDocName(i int) string {
	return fmt.Sprintf("rejected-item-%02d", i)
}

// tooDeepSubdocument returns a document nested retryDLQNestingLevels deep, whose outermost level
// also has a field name of retryDLQLongFieldNameLength characters.
func tooDeepSubdocument(leaf int32) bson.M {
	doc := bson.M{"v": leaf}
	for level := 1; level < retryDLQNestingLevels; level++ {
		doc = bson.M{"n": doc}
	}
	doc[strings.Repeat("k", retryDLQLongFieldNameLength)] = int32(1)
	return doc
}

// jsonValue returns v after a round trip through JSON, so that it compares equal to the same
// content parsed from a JSON string.
func jsonValue(t *testing.T, v any) any {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("json.Marshal(%T): %v", v, err)
	}
	var out any
	if err := json.Unmarshal(data, &out); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	return out
}
