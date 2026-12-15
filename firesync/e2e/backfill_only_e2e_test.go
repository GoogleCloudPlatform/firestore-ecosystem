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
	"io"
	"path/filepath"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/migration"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/test-infra/firestore"
	"github.com/google/go-cmp/cmp"
)

func TestFireSyncBackfillOnlyE2E(t *testing.T) {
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
	wantDocs := seedSmokeSourceCollection(ctx, t, srcClient.Database(srcDBName).Collection(collName), cfg.sharded)

	targetDB := firestore.ProvisionMongoCompatDB(ctx, t, cfg.projectID, cfg.location)

	workDir := t.TempDir()
	cfgPayload := newSinglePairConfig(cfg.sourceURI, srcDBName, targetDB.URI, targetDB.ID, false, collName)
	cfgPath := writeFireSyncConfigPayload(t, workDir, "config.json", cfgPayload)
	redactedOut := runFireSyncBackfillOnly(ctx, t, firesyncBin, workDir, cfgPath)

	dstClient := connectMongo(ctx, t, targetDB.URI)
	diff, err := diffCollectionParity(ctx, dstClient.Database(targetDB.ID).Collection(collName), wantDocs)
	if err != nil {
		t.Fatalf("diffCollectionParity(%q) failed: %v\nfiresync output:\n%s", collName, err, redactedOut)
	}
	if diff != "" {
		t.Fatalf("%s\nfiresync output:\n%s", diff, redactedOut)
	}

	// backfill-only must not leave CDC state behind: no resume token and no
	// initial migration state file in either workDir or defaultStateDir(workDir).
	for _, dir := range []string{workDir, defaultStateDir(workDir)} {
		for _, pattern := range []string{"resumeToken*", "initialMigrationState*"} {
			matches, err := filepath.Glob(filepath.Join(dir, pattern))
			if err != nil {
				t.Fatalf("filepath.Glob(%q): %v", pattern, err)
			}
			if len(matches) > 0 {
				t.Errorf("firesync -mode=backfill-only wrote CDC state files matching %q in %q: %v\nfiresync output:\n%s", pattern, dir, matches, redactedOut)
			}
		}
	}
	// A backfill in which every write succeeds puts nothing in the dead letter queue.
	if got := queuedBackfillFailures(t, workDir); got != 0 {
		t.Errorf("dead letter queue has %d backfill failure(s) after a clean backfill-only run, want 0\nfiresync output:\n%s", got, redactedOut)
	}
	t.Logf("Verified %d/%d backfill-only documents match 1:1 in Firestore database %s (sharded=%v)", seedDocCount, seedDocCount, targetDB.ID, cfg.sharded)

	// The subtest runs backfill-only again on another source collection. It reuses the
	// Firestore database above instead of provisioning one.

	// backfill-only converts unsupported _id values the same way backfill-and-cdc does.
	t.Run("UnsupportedIDs", func(t *testing.T) {
		const idsCollName = "unsupported_ids"
		if cfg.sharded {
			configureHashedShardedCollection(ctx, t, srcClient, srcDBName, idsCollName)
		}
		wantDocs := seedUnsupportedIDCollection(ctx, t, srcClient.Database(srcDBName).Collection(idsCollName))

		workDir := t.TempDir()
		cfgPayload := newSinglePairConfig(cfg.sourceURI, srcDBName, targetDB.URI, targetDB.ID, false, idsCollName)
		cfgPath := writeFireSyncConfigPayload(t, workDir, "config.json", cfgPayload)
		redactedOut := runFireSyncBackfillOnly(ctx, t, firesyncBin, workDir, cfgPath)

		gotDocs := readDocsByIndex(ctx, t, dstClient.Database(targetDB.ID).Collection(idsCollName))
		if diff := cmp.Diff(wantDocs, gotDocs); diff != "" {
			t.Fatalf("firesync -mode=backfill-only(%q) documents mismatch (-want +got):\n%s\nfiresync output:\n%s", idsCollName, diff, redactedOut)
		}
		if got := queuedBackfillFailures(t, workDir); got != 0 {
			t.Errorf("dead letter queue has %d backfill failure(s) for %q, want 0\nfiresync output:\n%s", got, idsCollName, redactedOut)
		}
	})
}

// queuedBackfillFailures returns the number of documents in workDir's default state
// directory dead letter queue that failed during the backfill and have not been retried
// successfully since.
func queuedBackfillFailures(t *testing.T, workDir string) int {
	t.Helper()
	log := logger.New()
	log.SetOutput(io.Discard)
	dlqPath := filepath.Join(defaultStateDir(workDir), "dlq-global.jsonl")
	count, err := migration.CountQueuedBackfillFailures(dlqPath, log)
	if err != nil {
		t.Fatalf("CountQueuedBackfillFailures(%q): %v", dlqPath, err)
	}
	return count
}
