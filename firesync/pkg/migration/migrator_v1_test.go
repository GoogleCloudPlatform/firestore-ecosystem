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

package migration

import (
	"context"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/db"
	"go.mongodb.org/mongo-driver/bson"
)

func TestGetTargetCollectionName_RespectsRenameCollectionsAndDLQReplay(t *testing.T) {
	t.Parallel()

	log := newDiscardLogger()
	m := NewMigrator(&config.Config{}, log)
	pair := config.DatabasePair{
		Source: config.SourceConfig{Database: "orders"},
		Target: config.TargetConfig{
			Database:          "orders-db",
			RenameCollections: map[string]string{"customers": "app_customers"},
		},
	}

	if got := m.getTargetCollectionName("customers", pair); got != "app_customers" {
		t.Errorf("getTargetCollectionName(customers) = %q, want app_customers", got)
	}
	if got := m.getTargetCollectionName("invoices", pair); got != "invoices" {
		t.Errorf("getTargetCollectionName(invoices) = %q, want invoices", got)
	}

	// Verify DLQ replay routes records through RenameCollections when Target.Collections is empty.
	tmpDir := t.TempDir()
	dlqFile := filepath.Join(tmpDir, "dlq.jsonl")
	newDLQFile := filepath.Join(tmpDir, "dlq_new.jsonl")
	mustWriteFile(t, dlqFile, []byte(
		`{"sourceDB":"orders","sourceCollection":"customers","documentID":"c1","error":"err","phase":"initial","opType":"insert","timestamp":"2026-12-16T00:00:00Z","document":{"_id":"c1","name":"alice"}}`+"\n",
	))
	newDLQ := mustNewDLQWriter(t, newDLQFile, log)

	var seenTargetColls []string
	mockColl := &mockTargetCollection{}
	_, failed, err := m.reprocessDLQLoop(context.Background(), dlqFile, newDLQ, pair, func(collName string) TargetCollection {
		seenTargetColls = append(seenTargetColls, collName)
		return mockColl
	})
	if err != nil || failed != 0 {
		t.Fatalf("reprocessDLQLoop() failed=%d err=%v", failed, err)
	}
	if !slices.Equal(seenTargetColls, []string{"app_customers"}) {
		t.Errorf("DLQ replay targeted collections %v, want [app_customers]", seenTargetColls)
	}
}

func TestGetTargetCollectionsToProcess_ExcludeRenameAndCollisionDetection(t *testing.T) {
	t.Parallel()

	log := newDiscardLogger()
	m := NewMigrator(&config.Config{}, log)

	makeSourceDB := func(collNames []string) *db.MongoDB {
		batch := make([]bson.D, 0, len(collNames))
		for _, name := range collNames {
			batch = append(batch, bson.D{{Key: "name", Value: name}, {Key: "type", Value: "collection"}})
		}
		client := connectMockClient(t, func(_ context.Context, cmdName string, _ bson.Raw, _ int) bson.D {
			if cmdName == "listCollections" {
				return mockFirstBatchCursor("orders.$cmd.listCollections", batch)
			}
			return bson.D{{Key: "ok", Value: 1}}
		}, nil, nil)
		mdb, err := db.NewMongoDBFromClient(client, "orders", log)
		if err != nil {
			t.Fatalf("NewMongoDBFromClient: %v", err)
		}
		return mdb
	}

	// Exclude + Rename without collision.
	got, err := m.getTargetCollectionsToProcess(t.Context(), makeSourceDB([]string{"customers", "orders", "tmp_exports"}), config.TargetConfig{
		ExcludeCollections: []string{"tmp_exports"},
		RenameCollections:  map[string]string{"customers": "app_customers"},
	})
	if err != nil {
		t.Fatalf("getTargetCollectionsToProcess() unexpected error: %v", err)
	}
	if len(got) != 2 || got[0].SourceCollection != "customers" || got[0].TargetCollection != "app_customers" || got[1].SourceCollection != "orders" || got[1].TargetCollection != "orders" {
		t.Errorf("unexpected collections: %+v", got)
	}

	// Rename colliding with another existing unrenamed collection must fail closed.
	_, err = m.getTargetCollectionsToProcess(t.Context(), makeSourceDB([]string{"customers", "app_customers"}), config.TargetConfig{
		RenameCollections: map[string]string{"customers": "app_customers"},
	})
	if err == nil || !strings.Contains(err.Error(), "collision") {
		t.Errorf("expected rename collision error, got %v", err)
	}
}

func TestIndexBuildTiming_BeforeAndAfterBackfillOrdering(t *testing.T) {
	t.Parallel()

	runMode := func(t *testing.T, useInitialMigration bool) []string {
		t.Helper()
		log := newDiscardLogger()
		cfg := &config.Config{
			IndexConcurrency:        1,
			InitialReadBatchSize:    10,
			InitialWriteBatchSize:   10,
			InitialMigrationWorkers: 1,
			ConcurrentCollections:   1,
			ParallelReadsEnabled:    false,
		}
		m := NewMigrator(cfg, log)
		m.CheckpointDir = t.TempDir()

		var (
			mu     sync.Mutex
			events []string
		)
		record := func(ev string) {
			mu.Lock()
			defer mu.Unlock()
			events = append(events, ev)
		}

		m.createIndexAsyncFn = func(_ *db.MongoDB, _, targetCollName string, indexDef bson.M) {
			name, _ := indexDef["name"].(string)
			record("index:" + targetCollName + ":" + name)
		}

		srcClient := connectMockClient(t, func(_ context.Context, cmdName string, cmd bson.Raw, _ int) bson.D {
			switch cmdName {
			case "listIndexes":
				return mockFirstBatchCursor("orders.customers", []bson.D{
					{{Key: "name", Value: "_id_"}, {Key: "key", Value: bson.D{{Key: "_id", Value: 1}}}},
					{{Key: "name", Value: "email_before_1"}, {Key: "key", Value: bson.D{{Key: "email", Value: 1}}}},
					{{Key: "name", Value: "created_after_-1"}, {Key: "key", Value: bson.D{{Key: "created_at", Value: -1}}}},
					{{Key: "name", Value: "manual_idx"}, {Key: "key", Value: bson.D{{Key: "sku", Value: 1}}}},
				})
			case "count":
				return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int32(1)}}
			case "find":
				return mockFirstBatchCursor("orders.customers", []bson.D{
					{{Key: "_id", Value: "doc-1"}, {Key: "email", Value: "a@example.com"}},
				})
			default:
				return bson.D{{Key: "ok", Value: 1}}
			}
		}, nil, nil)

		dstClient := connectMockClient(t, func(_ context.Context, cmdName string, cmd bson.Raw, _ int) bson.D {
			switch cmdName {
			case "listIndexes":
				return mockFirstBatchCursor("orders-db.app_customers", nil)
			case "insert":
				collName, _ := cmd.Lookup("insert").StringValueOK()
				record("write:" + collName)
				return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int32(1)}}
			case "update":
				collName, _ := cmd.Lookup("update").StringValueOK()
				record("write:" + collName)
				return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int32(1)}, {Key: "nModified", Value: int32(1)}}
			default:
				return bson.D{{Key: "ok", Value: 1}}
			}
		}, nil, nil)

		sourceDB, err := db.NewMongoDBFromClient(srcClient, "orders", log)
		if err != nil {
			t.Fatalf("NewMongoDBFromClient(src): %v", err)
		}
		targetDB, err := db.NewMongoDBFromClient(dstClient, "orders-db", log)
		if err != nil {
			t.Fatalf("NewMongoDBFromClient(dst): %v", err)
		}

		pair := config.DatabasePair{
			Source: config.SourceConfig{Database: "orders"},
			Target: config.TargetConfig{
				Database:          "orders-db",
				UpsertMode:        true,
				RenameCollections: map[string]string{"customers": "app_customers"},
				Indexes: []config.IndexSyncConfig{
					{SourceCollection: "customers", IndexNames: []string{"email_before_1"}},
				},
				AfterBackfillIndexes: []config.IndexSyncConfig{
					{SourceCollection: "customers", IndexNames: []string{"created_after_-1"}},
				},
			},
		}
		colls := []config.CollectionConfig{
			{SourceCollection: "customers", TargetCollection: "app_customers", UpsertMode: true},
		}

		if useInitialMigration {
			r := NewClientLevelReplicator(sourceDB, targetDB, cfg, log)
			r.AddCollection("orders", "orders-db", colls[0])
			statePath := filepath.Join(m.CheckpointDir, "initial_state.json")
			if finished, err := r.runInitialMigration(t.Context(), statePath, pair, m); err != nil || finished {
				t.Fatalf("runInitialMigration() = (%v, %v), want (false, nil)", finished, err)
			}
		} else {
			if err := m.backfillDatabasePair(t.Context(), sourceDB, targetDB, pair, 0, colls, nil); err != nil {
				t.Fatalf("backfillDatabasePair() error = %v", err)
			}
		}

		return events
	}

	want := []string{
		"index:app_customers:email_before_1",
		"write:app_customers",
		"index:app_customers:created_after_-1",
	}

	t.Run("backfillDatabasePair", func(t *testing.T) {
		got := runMode(t, false)
		if !slices.Equal(got, want) {
			t.Errorf("backfillDatabasePair event order = %v, want %v", got, want)
		}
	})

	t.Run("runInitialMigration", func(t *testing.T) {
		got := runMode(t, true)
		if !slices.Equal(got, want) {
			t.Errorf("runInitialMigration event order = %v, want %v", got, want)
		}
	})
}

func TestMigratorStatePaths_RespectCheckpointDirAndLegacyDefault(t *testing.T) {
	t.Parallel()

	cfg := &config.Config{
		DatabasePairs: []config.DatabasePair{{}},
	}
	// Legacy (empty CheckpointDir) stays in current directory for backward compatibility.
	legacy := NewMigrator(cfg, newDiscardLogger())
	if got := legacy.getCheckpointPath("resumeToken", 0); got != "resumeToken-global.json" {
		t.Errorf("legacy getCheckpointPath = %q, want resumeToken-global.json", got)
	}
	if got := legacy.getDLQPath(0); got != "dlq-global.jsonl" {
		t.Errorf("legacy getDLQPath = %q, want dlq-global.jsonl", got)
	}
	if got := legacy.getInitialMigrationStatePath(0); got != "initialMigrationState-global.json" {
		t.Errorf("legacy getInitialMigrationStatePath = %q, want initialMigrationState-global.json", got)
	}

	// Custom stateDir (from schemaVersion: 1 schema.stateDir) routes all state files under CheckpointDir.
	customDir := filepath.Join(t.TempDir(), "custom-state")
	v1 := NewMigrator(cfg, newDiscardLogger())
	v1.CheckpointDir = customDir
	if got := v1.getCheckpointPath("resumeToken", 0); got != filepath.Join(customDir, "resumeToken-global.json") {
		t.Errorf("v1 getCheckpointPath = %q, want %q", got, filepath.Join(customDir, "resumeToken-global.json"))
	}
	if got := v1.getDLQPath(0); got != filepath.Join(customDir, "dlq-global.jsonl") {
		t.Errorf("v1 getDLQPath = %q, want %q", got, filepath.Join(customDir, "dlq-global.jsonl"))
	}
	if got := v1.getInitialMigrationStatePath(0); got != filepath.Join(customDir, "initialMigrationState-global.json") {
		t.Errorf("v1 getInitialMigrationStatePath = %q, want %q", got, filepath.Join(customDir, "initialMigrationState-global.json"))
	}
}

func TestResolveStartupCheckpoints_MissingStateDirDryRunSucceeds(t *testing.T) {
	t.Parallel()

	log := newDiscardLogger()
	r := NewClientLevelReplicator(nil, nil, &config.Config{IncrementalStreamPartitions: 1}, log)
	r.DryRun = true

	nonExistentDir := filepath.Join(t.TempDir(), ".firesync-does-not-exist")
	globalResumePath := filepath.Join(nonExistentDir, "resumeToken-global.json")
	tok, err := r.resolveStartupCheckpoints(nil, globalResumePath, 1)
	if err != nil {
		t.Fatalf("resolveStartupCheckpoints(missing stateDir in dry-run) error = %v, want nil", err)
	}
	if tok != nil {
		t.Errorf("resolveStartupCheckpoints() token = %v, want nil", tok)
	}
}

func TestWorkerGetTargetCollectionName_RespectsRenameCollectionsForDynamicCDC(t *testing.T) {
	t.Parallel()

	d := NewEventDistributor(t.Context(), nil, nil, map[string]map[string]config.CollectionConfig{}, nil, newDiscardLogger(), "", 0, 0, 1, 10, false, 0, &config.Config{}, nil, nil, true)
	d.SetRenameCollections("orders", map[string]string{
		"__audit__": "fs_audit",
		"customers": "app_customers",
	})

	w := &Worker{
		collectionConfigs: map[string]map[string]config.CollectionConfig{
			"orders": {
				"existing": {SourceCollection: "existing", TargetCollection: "existing_explicit"},
			},
		},
		renameCollections: d.renameCollections,
	}

	if got := w.getTargetCollectionName("orders", "existing"); got != "existing_explicit" {
		t.Errorf("explicit collectionConfig = %q, want existing_explicit", got)
	}
	if got := w.getTargetCollectionName("orders", "__audit__"); got != "fs_audit" {
		t.Errorf("dynamic CDC renamed collection __audit__ = %q, want fs_audit", got)
	}
	if got := w.getTargetCollectionName("orders", "customers"); got != "app_customers" {
		t.Errorf("dynamic CDC renamed collection customers = %q, want app_customers", got)
	}
	if got := w.getTargetCollectionName("other_db", "customers"); got != "customers" {
		t.Errorf("other_db must not inherit orders renames: got %q, want customers", got)
	}
	if got := w.getTargetCollectionName("orders", "unrenamed"); got != "unrenamed" {
		t.Errorf("unrenamed collection = %q, want unrenamed", got)
	}
}
