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
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/migration"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/test-infra/firestore"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

type backfillE2EEnv struct {
	cfg           e2eEnvConfig
	firesyncBin   string
	srcClient     *mongo.Client
	dstClient     *mongo.Client
	srcDBName     string
	targetDB      *firestore.Database
	suiteDeadline time.Time
}

// TestFireSyncBackfillE2E validates FireSync's parallel backfill partitioning,
// counter-weighted / gap-probed ObjectID splitting, type-isolated proportional splits,
// work-stealing reader pool, shared writer pool, and checkpoint resumption across
// diverse collection schemas on both replica-set and sharded MongoDB clusters.
func TestFireSyncBackfillE2E(t *testing.T) {
	cfg := loadE2EConfig(t)

	suiteCtx, cancelSuite := newE2EContext(t, e2eTestTimeout)
	defer cancelSuite()
	suiteDeadline, _ := suiteCtx.Deadline()

	firesyncBin := resolveFireSyncBinary(suiteCtx, t)
	srcClient := connectMongo(suiteCtx, t, cfg.sourceURI)
	srcDBName := fmt.Sprintf("bf_src_%s", randomSuffix(t))
	t.Cleanup(func() {
		dropCtx, dropCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer dropCancel()
		_ = srcClient.Database(srcDBName).Drop(dropCtx)
	})

	// Provision one ephemeral Firestore database shared across all Backfill subtests.
	targetDB := firestore.ProvisionMongoCompatDB(suiteCtx, t, cfg.projectID, cfg.location)
	dstClient := connectMongo(suiteCtx, t, targetDB.URI)

	env := &backfillE2EEnv{
		cfg:           cfg,
		firesyncBin:   firesyncBin,
		srcClient:     srcClient,
		dstClient:     dstClient,
		srcDBName:     srcDBName,
		targetDB:      targetDB,
		suiteDeadline: suiteDeadline,
	}

	t.Run("ParallelPartitioningMatrix", func(t *testing.T) {
		runParallelPartitioningMatrixSubtest(t, env)
	})

	t.Run("PartialSamplingObjectIDGapProbe", func(t *testing.T) {
		runPartialSamplingSubtest(t, env)
	})

	t.Run("SingleDocAndSameSecondObjectIDCluster", func(t *testing.T) {
		runSingleAndSameSecondOIDSubtest(t, env)
	})

	t.Run("CheckpointResumptionDirectAndRepartition", func(t *testing.T) {
		runCheckpointResumptionSubtests(t, env)
	})
}

func runParallelPartitioningMatrixSubtest(t *testing.T, env *backfillE2EEnv) {
	ctx, cancel := newBudgetedContext(t, env.suiteDeadline, 5*time.Minute)
	defer cancel()

	srcDB := env.srcClient.Database(env.srcDBName)
	dstDB := env.dstClient.Database(env.targetDB.ID)

	const (
		collOIDBurst   = "coll_oid_burst_skew"
		collNumeric    = "coll_numeric_skew"
		collStringUUID = "coll_string_uuid_prefix"
		collMixed      = "coll_mixed_bson_ids"
		collSeq        = "coll_subthreshold_seq"
		collEmpty      = "coll_empty"
	)

	burstSplitOID := mustOID(t, 1710000000, "aabbccdde1", 1)
	if env.cfg.sharded {
		configureRangedShardedCollection(ctx, t, env.srcClient, env.srcDBName, collOIDBurst, burstSplitOID)
		configureHashedShardedCollection(ctx, t, env.srcClient, env.srcDBName, collNumeric)
		configureRangedShardedCollection(ctx, t, env.srcClient, env.srcDBName, collStringUUID, "tenant_hot_0110")
		configureHashedShardedCollection(ctx, t, env.srcClient, env.srcDBName, collMixed)
		configureHashedShardedCollection(ctx, t, env.srcClient, env.srcDBName, collSeq)
	}

	wantOID := seedSkewedObjectIDCollection(ctx, t, srcDB.Collection(collOIDBurst))
	wantNum := seedSkewedNumericCollection(ctx, t, srcDB.Collection(collNumeric))
	wantStr := seedSkewedStringUUIDCollection(ctx, t, srcDB.Collection(collStringUUID))
	wantMixed := seedMixedBSONIDCollection(ctx, t, srcDB.Collection(collMixed))
	wantSeq := seedSmokeSourceCollection(ctx, t, srcDB.Collection(collSeq), env.cfg.sharded)
	if err := srcDB.CreateCollection(ctx, collEmpty); err != nil {
		t.Fatalf("CreateCollection(%q): %v", collEmpty, firestore.RedactURI(err.Error()))
	}

	workDir := t.TempDir()
	matrixCfg := newSinglePairConfig(
		env.cfg.sourceURI, env.srcDBName, env.targetDB.URI, env.targetDB.ID, false,
		collOIDBurst, collNumeric, collStringUUID, collMixed, collSeq, collEmpty,
	)
	matrixCfg.SaveThreshold = 20
	matrixCfg.InitialReadBatchSize = 25
	matrixCfg.InitialWriteBatchSize = 15
	matrixCfg.ConcurrentCollections = 4
	matrixCfg.ParallelReadsEnabled = true
	matrixCfg.MinDocsForParallelReads = 50
	matrixCfg.MinDocsPerPartition = 25
	matrixCfg.MaxReadPartitions = 4
	matrixCfg.MaxBackfillSplits = 32
	matrixCfg.WorkersPerPartition = 3
	matrixCfg.SampleSize = 60
	cfgPath := writeFireSyncConfigPayload(t, workDir, "matrix_config.json", matrixCfg)

	redactedOut := runFireSyncLive(ctx, t, env.firesyncBin, workDir, cfgPath, nil)
	if !strings.Contains(redactedOut, "Starting work-stealing backfill:") {
		t.Fatalf("expected work-stealing backfill log marker in output:\n%s", redactedOut)
	}

	parityCases := []struct {
		name string
		coll string
		want []bson.M
	}{
		{name: "ObjectIDBurstSkew", coll: collOIDBurst, want: wantOID},
		{name: "NumericMultiWidthSkew", coll: collNumeric, want: wantNum},
		{name: "StringPrefixAndUUID", coll: collStringUUID, want: wantStr},
		{name: "MixedBSONTypesAndInvalidIDs", coll: collMixed, want: wantMixed},
		{name: "SubthresholdSequential", coll: collSeq, want: wantSeq},
	}
	for _, tc := range parityCases {
		t.Run(tc.name, func(t *testing.T) {
			subCtx, subCancel := newBudgetedContext(t, env.suiteDeadline, 2*time.Minute)
			defer subCancel()

			diff, err := diffCollectionParity(subCtx, dstDB.Collection(tc.coll), tc.want)
			if err != nil {
				t.Fatalf("diffCollectionParity(%q) failed: %v\nfiresync output:\n%s", tc.coll, err, redactedOut)
			}
			if diff != "" {
				t.Fatalf("%s\nfiresync output:\n%s", diff, redactedOut)
			}
		})
	}

	t.Run("CheckpointSplitsAndTypes", func(t *testing.T) {
		stateDir := defaultStateDir(workDir)
		assertParallelSingleTypeCheckpoints(t, stateDir, env.srcDBName, collOIDBurst, migration.BSONTypeObjectID)
		assertParallelSingleTypeCheckpoints(t, stateDir, env.srcDBName, collNumeric, migration.BSONTypeNumber)
		assertParallelSingleTypeCheckpoints(t, stateDir, env.srcDBName, collStringUUID, migration.BSONTypeString)

		seqCPs := loadCollectionCheckpointsFromDir(t, stateDir, env.srcDBName, collSeq)
		if len(seqCPs) != 1 || seqCPs[0].TotalSplits != 1 || !seqCPs[0].Completed {
			t.Fatalf("subthreshold %q checkpoints = %d (first=%+v), want 1 completed split with TotalSplits=1",
				collSeq, len(seqCPs), firstCheckpointOrNil(seqCPs))
		}

		mixedCPs := loadCollectionCheckpointsFromDir(t, stateDir, env.srcDBName, collMixed)
		if len(mixedCPs) < len(migration.CandidateBSONTypes) {
			t.Fatalf("loadCollectionCheckpointsFromDir(%q) len = %d, want >= %d", collMixed, len(mixedCPs), len(migration.CandidateBSONTypes))
		}
		seenTypes := make(map[migration.BSONType]bool, len(migration.CandidateBSONTypes))
		for _, cp := range mixedCPs {
			if !cp.Completed {
				t.Errorf("mixed split %d/%d Completed = false, want true", cp.PartitionIndex, cp.TotalSplits)
			}
			if cp.TotalSplits != len(mixedCPs) {
				t.Errorf("mixed split %d TotalSplits = %d, want %d", cp.PartitionIndex, cp.TotalSplits, len(mixedCPs))
			}
			if len(cp.TypeProgress) != 1 {
				t.Errorf("mixed split %d TypeProgress len = %d (%v), want 1 isolated type", cp.PartitionIndex, len(cp.TypeProgress), cp.TypeProgress)
				continue
			}
			for bType := range cp.TypeProgress {
				seenTypes[bType] = true
			}
		}
		for _, wantType := range migration.CandidateBSONTypes {
			if !seenTypes[wantType] {
				t.Errorf("mixed checkpoints for %q missing BSON type %q (seen=%v)", collMixed, wantType, seenTypes)
			}
		}
	})

	t.Run("EmptyCollection", func(t *testing.T) {
		subCtx, subCancel := newBudgetedContext(t, env.suiteDeadline, 2*time.Minute)
		defer subCancel()

		diff, err := diffCollectionParity(subCtx, dstDB.Collection(collEmpty), []bson.M{})
		if err != nil {
			t.Fatalf("diffCollectionParity(%q) failed: %v\nfiresync output:\n%s", collEmpty, err, redactedOut)
		}
		if diff != "" {
			t.Fatalf("%s\nfiresync output:\n%s", diff, redactedOut)
		}
	})
}

func runPartialSamplingSubtest(t *testing.T, env *backfillE2EEnv) {
	ctx, cancel := newBudgetedContext(t, env.suiteDeadline, 5*time.Minute)
	defer cancel()

	srcDB := env.srcClient.Database(env.srcDBName)
	dstDB := env.dstClient.Database(env.targetDB.ID)

	const (
		collPartialOID = "coll_oid_partial_sample"
		burstSec       = uint32(1728300000)
	)

	if env.cfg.sharded {
		burstSplitOID := mustOID(t, burstSec, "0000000000", 0)
		configureRangedShardedCollection(ctx, t, env.srcClient, env.srcDBName, collPartialOID, burstSplitOID)
	}

	wantDocs := seedPartialSamplingObjectIDCollection(ctx, t, srcDB.Collection(collPartialOID), burstSec)

	workDir := t.TempDir()
	cfg := newSinglePairConfig(env.cfg.sourceURI, env.srcDBName, env.targetDB.URI, env.targetDB.ID, false, collPartialOID)
	cfg.SaveThreshold = 50
	cfg.InitialReadBatchSize = 100
	cfg.InitialWriteBatchSize = 100
	cfg.ParallelReadsEnabled = true
	cfg.MinDocsForParallelReads = 50
	// With 1,650 docs and MaxBackfillSplits=8, partitionCount=8 so 64*8=512 < 1,650
	// and the 4% fast-sample cap reduces $sample to 66 docs, exercising true partial
	// sampling and Stage 4 midpoint gap-probing across the 100-day sparse gap + tail burst.
	cfg.MinDocsPerPartition = 150
	cfg.MaxReadPartitions = 4
	cfg.MaxBackfillSplits = 8
	cfg.WorkersPerPartition = 3
	cfg.SampleSize = 40
	cfgPath := writeFireSyncConfigPayload(t, workDir, "partial_sample_config.json", cfg)

	redactedOut := runFireSyncLive(ctx, t, env.firesyncBin, workDir, cfgPath, nil)
	diff, err := diffCollectionParity(ctx, dstDB.Collection(collPartialOID), wantDocs)
	if err != nil {
		t.Fatalf("diffCollectionParity(%q) failed: %v\nfiresync output:\n%s", collPartialOID, err, redactedOut)
	}
	if diff != "" {
		t.Fatalf("%s\nfiresync output:\n%s", diff, redactedOut)
	}

	cps := assertParallelSingleTypeCheckpoints(t, defaultStateDir(workDir), env.srcDBName, collPartialOID, migration.BSONTypeObjectID)
	if len(cps) != 8 {
		t.Fatalf("partial sampling checkpoints for %q len = %d, want 8", collPartialOID, len(cps))
	}
	activeSplits := mustExtractActiveBackfillSplits(t, redactedOut, env.srcDBName, collPartialOID)
	if activeSplits != len(cps) {
		t.Fatalf("active splits logged for %q = %d, want %d", collPartialOID, activeSplits, len(cps))
	}
}

func runSingleAndSameSecondOIDSubtest(t *testing.T, env *backfillE2EEnv) {
	ctx, cancel := newBudgetedContext(t, env.suiteDeadline, 3*time.Minute)
	defer cancel()

	srcDB := env.srcClient.Database(env.srcDBName)
	dstDB := env.dstClient.Database(env.targetDB.ID)

	const (
		collSingle  = "coll_single_doc"
		collSameSec = "coll_same_sec_oid"
	)

	if env.cfg.sharded {
		configureHashedShardedCollection(ctx, t, env.srcClient, env.srcDBName, collSingle)
		configureHashedShardedCollection(ctx, t, env.srcClient, env.srcDBName, collSameSec)
	}

	singleOID := mustOID(t, 1715000000, "1122334455", 42)
	if _, err := srcDB.Collection(collSingle).InsertOne(ctx, bson.M{"_id": singleOID, "only": true}); err != nil {
		t.Fatalf("InsertOne(%q): %v", collSingle, firestore.RedactURI(err.Error()))
	}
	wantSingle := readAllDocsCanonical(ctx, t, srcDB.Collection(collSingle))

	sameSecDocs := make([]any, 0, 30)
	for i := 0; i < 30; i++ {
		sameSecDocs = append(sameSecDocs, bson.M{
			"_id": mustOID(t, 1715000000, "9988776655", uint32(1000+i*500)),
			"seq": int64(i),
		})
	}
	if _, err := srcDB.Collection(collSameSec).InsertMany(ctx, sameSecDocs); err != nil {
		t.Fatalf("InsertMany(%q): %v", collSameSec, firestore.RedactURI(err.Error()))
	}
	wantSameSec := readAllDocsCanonical(ctx, t, srcDB.Collection(collSameSec))

	workDir := t.TempDir()
	edgeCfg := newSinglePairConfig(env.cfg.sourceURI, env.srcDBName, env.targetDB.URI, env.targetDB.ID, false, collSingle, collSameSec)
	edgeCfg.InitialReadBatchSize = 10
	edgeCfg.InitialWriteBatchSize = 5
	edgeCfg.ParallelReadsEnabled = true
	edgeCfg.MinDocsForParallelReads = 1
	edgeCfg.MinDocsPerPartition = 5
	edgeCfg.MaxReadPartitions = 3
	edgeCfg.MaxBackfillSplits = 12
	edgeCfg.WorkersPerPartition = 2
	edgeCfg.SampleSize = 40
	cfgPath := writeFireSyncConfigPayload(t, workDir, "edge_config.json", edgeCfg)

	redactedOut := runFireSyncLive(ctx, t, env.firesyncBin, workDir, cfgPath, nil)
	for _, tc := range []struct {
		coll string
		want []bson.M
	}{
		{coll: collSingle, want: wantSingle},
		{coll: collSameSec, want: wantSameSec},
	} {
		diff, err := diffCollectionParity(ctx, dstDB.Collection(tc.coll), tc.want)
		if err != nil {
			t.Fatalf("diffCollectionParity(%q) failed: %v\nfiresync output:\n%s", tc.coll, err, redactedOut)
		}
		if diff != "" {
			t.Fatalf("%s\nfiresync output:\n%s", diff, redactedOut)
		}
	}

	sameSecCPs := loadCollectionCheckpointsFromDir(t, defaultStateDir(workDir), env.srcDBName, collSameSec)
	if len(sameSecCPs) < 4 {
		t.Fatalf("loadCollectionCheckpointsFromDir(%q) len = %d, want >= 4", collSameSec, len(sameSecCPs))
	}
}

func runCheckpointResumptionSubtests(t *testing.T, env *backfillE2EEnv) {
	insertResumeRange := func(opCtx context.Context, subT *testing.T, coll *mongo.Collection, start, end int) {
		subT.Helper()
		docs := make([]any, 0, end-start)
		for i := start; i < end; i++ {
			docs = append(docs, bson.M{
				"_id":     fmt.Sprintf("resume_doc_%04d", i),
				"ordinal": int64(i),
				"wave":    fmt.Sprintf("wave_%d", start),
			})
		}
		if _, err := coll.InsertMany(opCtx, docs); err != nil {
			subT.Fatalf("InsertMany(%q [%d..%d)): %v", coll.Name(), start, end, firestore.RedactURI(err.Error()))
		}
	}

	buildResumeConfig := func(collName string, maxSplits, minDocsPerPart int) fireSyncConfig {
		cfg := newSinglePairConfig(env.cfg.sourceURI, env.srcDBName, env.targetDB.URI, env.targetDB.ID, true, collName)
		cfg.SaveThreshold = 5
		cfg.InitialReadBatchSize = 15
		cfg.InitialWriteBatchSize = 10
		cfg.ParallelReadsEnabled = true
		cfg.MinDocsForParallelReads = 40
		cfg.MinDocsPerPartition = minDocsPerPart
		cfg.MaxReadPartitions = 3
		cfg.MaxBackfillSplits = maxSplits
		cfg.WorkersPerPartition = 2
		cfg.SampleSize = 120
		return cfg
	}

	stampPreservedSentinel := func(opCtx context.Context, subT *testing.T, dstColl *mongo.Collection, ids ...string) map[string]bool {
		subT.Helper()
		marked := make(map[string]bool, len(ids))
		for _, id := range ids {
			res, err := dstColl.UpdateOne(opCtx, bson.M{"_id": id}, bson.M{"$set": bson.M{"preserved": true}})
			if err != nil {
				subT.Fatalf("UpdateOne(%q, _id=%q) failed: %v", dstColl.Name(), id, firestore.RedactURI(err.Error()))
			}
			if res.MatchedCount != 1 {
				subT.Fatalf("UpdateOne(%q, _id=%q) matched %d docs, want 1", dstColl.Name(), id, res.MatchedCount)
			}
			marked[id] = true
		}
		return marked
	}

	withPreservedSentinels := func(docs []bson.M, preserved map[string]bool) []bson.M {
		for _, doc := range docs {
			if id, ok := doc["_id"].(string); ok && preserved[id] {
				doc["preserved"] = true
			}
		}
		return docs
	}

	t.Run("DirectResume", func(t *testing.T) {
		subCtx, subCancel := newBudgetedContext(t, env.suiteDeadline, 5*time.Minute)
		defer subCancel()

		const collDirect = "coll_resume_direct"
		srcColl := env.srcClient.Database(env.srcDBName).Collection(collDirect)
		dstColl := env.dstClient.Database(env.targetDB.ID).Collection(collDirect)
		if env.cfg.sharded {
			configureHashedShardedCollection(subCtx, t, env.srcClient, env.srcDBName, collDirect)
		}

		insertResumeRange(subCtx, t, srcColl, 0, 180)
		workDir := t.TempDir()
		cfgPath := writeFireSyncConfigPayload(t, workDir, "direct_resume.json", buildResumeConfig(collDirect, 12, 15))
		out1 := runFireSyncLive(subCtx, t, env.firesyncBin, workDir, cfgPath, nil)
		if diff, err := diffCollectionParity(subCtx, dstColl, readAllDocsCanonical(subCtx, t, srcColl)); err != nil || diff != "" {
			t.Fatalf("DirectResume Phase 1 parity check failed (err=%v):\n%s\nfiresync output:\n%s", err, diff, out1)
		}

		stateDir := defaultStateDir(workDir)
		cps := loadCollectionCheckpointsFromDir(t, stateDir, env.srcDBName, collDirect)
		if len(cps) < 4 {
			t.Fatalf("loadCollectionCheckpointsFromDir(%q) len = %d, want >= 4", collDirect, len(cps))
		}

		midIdx := len(cps) - 2
		lastIdx := len(cps) - 1
		midBoundary := cps[midIdx].TypeProgress[migration.BSONTypeString]
		if midBoundary == nil {
			t.Fatalf("expected string TypeProgress on split %d: %+v", midIdx, cps[midIdx])
		}
		midStart, ok := midBoundary.RangeStartID.(string)
		if !ok || midStart == "" {
			t.Fatalf("unexpected RangeStartID on split %d: %v (%T)", midIdx, midBoundary.RangeStartID, midBoundary.RangeStartID)
		}
		midEnd, ok := midBoundary.RangeEndID.(string)
		if !ok || midEnd == "" {
			t.Fatalf("unexpected RangeEndID on split %d: %v (%T)", midIdx, midBoundary.RangeEndID, midBoundary.RangeEndID)
		}
		watermarkID := pickStrictInteriorStringID(subCtx, t, srcColl, midStart, midEnd)

		cps[midIdx].Completed = false
		midBoundary.SavedLastID = watermarkID
		cps[lastIdx].Completed = false
		if lastB := cps[lastIdx].TypeProgress[migration.BSONTypeString]; lastB != nil {
			lastB.SavedLastID = nil
		}
		saveCollectionCheckpointsToDir(t, stateDir, cps)

		if _, err := dstColl.DeleteMany(subCtx, bson.M{"_id": bson.M{"$gte": watermarkID}}); err != nil {
			t.Fatalf("DeleteMany(target >= %q): %v", watermarkID, firestore.RedactURI(err.Error()))
		}
		// Mark a doc in completed split 0 and the RangeStartID doc (< SavedLastID) in split midIdx;
		// both must keep "preserved": true after resume (proving split 0 was skipped and split midIdx
		// resumed at SavedLastID rather than falling back to RangeStartID).
		preserved := stampPreservedSentinel(subCtx, t, dstColl, "resume_doc_0000", midStart)
		insertResumeRange(subCtx, t, srcColl, 180, 220)

		resetLivePhaseCheckpoints(t, workDir)
		out2 := runFireSyncLive(subCtx, t, env.firesyncBin, workDir, cfgPath, nil)
		if !strings.Contains(out2, "Resuming parallel initial backfill directly") {
			t.Fatalf("expected ResumptionModeDirect log marker in output:\n%s", out2)
		}
		if gotActive := mustExtractActiveBackfillSplits(t, out2, env.srcDBName, collDirect); gotActive != 2 {
			t.Fatalf("DirectResume active splits = %d, want 2\nfiresync output:\n%s", gotActive, out2)
		}

		wantDocs := withPreservedSentinels(readAllDocsCanonical(subCtx, t, srcColl), preserved)
		if diff, err := diffCollectionParity(subCtx, dstColl, wantDocs); err != nil || diff != "" {
			t.Fatalf("DirectResume parity check failed (err=%v):\n%s\nfiresync output:\n%s", err, diff, out2)
		}

		cpsAfter := loadCollectionCheckpointsFromDir(t, stateDir, env.srcDBName, collDirect)
		if len(cpsAfter) != len(cps) {
			t.Fatalf("DirectResume post-run checkpoints len = %d, want %d", len(cpsAfter), len(cps))
		}
		for _, cp := range cpsAfter {
			if !cp.Completed {
				t.Errorf("DirectResume split %d/%d Completed = false, want true", cp.PartitionIndex, cp.TotalSplits)
			}
		}
	})

	t.Run("RepartitionGlobalMinResume", func(t *testing.T) {
		subCtx, subCancel := newBudgetedContext(t, env.suiteDeadline, 5*time.Minute)
		defer subCancel()

		const collRepart = "coll_resume_repartition"
		srcColl := env.srcClient.Database(env.srcDBName).Collection(collRepart)
		dstColl := env.dstClient.Database(env.targetDB.ID).Collection(collRepart)
		if env.cfg.sharded {
			configureHashedShardedCollection(subCtx, t, env.srcClient, env.srcDBName, collRepart)
		}

		insertResumeRange(subCtx, t, srcColl, 0, 180)
		workDir := t.TempDir()
		cfgPath1 := writeFireSyncConfigPayload(t, workDir, "repart_phase1.json", buildResumeConfig(collRepart, 12, 15))
		out1 := runFireSyncLive(subCtx, t, env.firesyncBin, workDir, cfgPath1, nil)
		if diff, err := diffCollectionParity(subCtx, dstColl, readAllDocsCanonical(subCtx, t, srcColl)); err != nil || diff != "" {
			t.Fatalf("RepartitionGlobalMinResume Phase 1 parity check failed (err=%v):\n%s\nfiresync output:\n%s", err, diff, out1)
		}

		stateDir := defaultStateDir(workDir)
		cpsPhase1 := loadCollectionCheckpointsFromDir(t, stateDir, env.srcDBName, collRepart)
		if len(cpsPhase1) < 4 {
			t.Fatalf("loadCollectionCheckpointsFromDir(%q) len = %d, want >= 4", collRepart, len(cpsPhase1))
		}
		lastIdx := len(cpsPhase1) - 1
		lastBoundary := cpsPhase1[lastIdx].TypeProgress[migration.BSONTypeString]
		if lastBoundary == nil {
			t.Fatalf("expected string TypeProgress on last split %d: %+v", lastIdx, cpsPhase1[lastIdx])
		}
		lastStart, ok := lastBoundary.RangeStartID.(string)
		if !ok || lastStart == "" {
			t.Fatalf("unexpected RangeStartID on last split %d: %v (%T)", lastIdx, lastBoundary.RangeStartID, lastBoundary.RangeStartID)
		}
		watermarkID := pickStrictInteriorStringID(subCtx, t, srcColl, lastStart, "")

		cpsPhase1[lastIdx].Completed = false
		lastBoundary.SavedLastID = watermarkID
		saveCollectionCheckpointsToDir(t, stateDir, cpsPhase1)

		if _, err := dstColl.DeleteMany(subCtx, bson.M{"_id": bson.M{"$gte": watermarkID}}); err != nil {
			t.Fatalf("DeleteMany(target >= %q): %v", watermarkID, firestore.RedactURI(err.Error()))
		}
		preserved := stampPreservedSentinel(subCtx, t, dstColl, "resume_doc_0000", lastStart)
		insertResumeRange(subCtx, t, srcColl, 180, 260)

		cfgPath2 := writeFireSyncConfigPayload(t, workDir, "repart_phase2.json", buildResumeConfig(collRepart, 20, 13))
		resetLivePhaseCheckpoints(t, workDir)
		out2 := runFireSyncLive(subCtx, t, env.firesyncBin, workDir, cfgPath2, nil)
		if !strings.Contains(out2, "Resuming parallel initial backfill with fresh sampling") {
			t.Fatalf("expected ResumptionModeResampleWithGlobalMin log marker in output:\n%s", out2)
		}
		gotActive := mustExtractActiveBackfillSplits(t, out2, env.srcDBName, collRepart)

		wantDocs := withPreservedSentinels(readAllDocsCanonical(subCtx, t, srcColl), preserved)
		if diff, err := diffCollectionParity(subCtx, dstColl, wantDocs); err != nil || diff != "" {
			t.Fatalf("RepartitionGlobalMinResume parity check failed (err=%v):\n%s\nfiresync output:\n%s", err, diff, out2)
		}

		cpsAfter := loadCollectionCheckpointsFromDir(t, stateDir, env.srcDBName, collRepart)
		if len(cpsAfter) <= len(cpsPhase1) {
			t.Fatalf("repartitioned checkpoint count = %d, want > %d", len(cpsAfter), len(cpsPhase1))
		}
		if gotActive <= 0 || gotActive >= len(cpsAfter) {
			t.Fatalf("RepartitionGlobalMinResume active splits = %d, want 0 < active < %d\nfiresync output:\n%s",
				gotActive, len(cpsAfter), out2)
		}

		skippedSplits := 0
		activeOrUpperSplits := 0
		sawClampedStart := false
		for _, cp := range cpsAfter {
			if !cp.Completed {
				t.Errorf("repartitioned split %d/%d Completed = false, want true", cp.PartitionIndex, cp.TotalSplits)
			}
			b := cp.TypeProgress[migration.BSONTypeString]
			if b == nil {
				t.Errorf("repartitioned split %d missing string TypeProgress", cp.PartitionIndex)
				continue
			}
			if b.RangeEndID != nil {
				endStr, ok := b.RangeEndID.(string)
				if !ok {
					t.Errorf("repartitioned split %d unexpected RangeEndID type %T", cp.PartitionIndex, b.RangeEndID)
					continue
				}
				if endStr <= watermarkID {
					skippedSplits++
					continue
				}
			}
			startStr, ok := b.RangeStartID.(string)
			if !ok || startStr < watermarkID {
				t.Errorf("repartitioned active split %d RangeStartID = %v (%T), want >= %q",
					cp.PartitionIndex, b.RangeStartID, b.RangeStartID, watermarkID)
				continue
			}
			activeOrUpperSplits++
			if startStr == watermarkID {
				sawClampedStart = true
			}
		}
		if skippedSplits == 0 {
			t.Errorf("expected >= 1 skipped lower split below watermark %q, got 0", watermarkID)
		}
		if activeOrUpperSplits != gotActive {
			t.Errorf("active clamped/upper checkpoints = %d, want == logged active splits %d", activeOrUpperSplits, gotActive)
		}
		if !sawClampedStart {
			t.Errorf("expected at least one repartitioned split clamped to RangeStartID == %q", watermarkID)
		}
	})
}

func seedPartialSamplingObjectIDCollection(ctx context.Context, t *testing.T, coll *mongo.Collection, burstSec uint32) []bson.M {
	t.Helper()
	const (
		sparseHistorical = 50
		wrapBurst        = 32
		singleProcBurst  = 768
		multiProcTail    = 800
	)
	docs := make([]any, 0, sparseHistorical+wrapBurst+singleProcBurst+multiProcTail)

	// 50 sparse historical docs spanning ~350 days, followed by a ~100-day empty gap before burstSec.
	baseSec := burstSec - uint32(450*86400)
	for i := 0; i < sparseHistorical; i++ {
		docs = append(docs, bson.M{
			"_id":     mustOID(t, baseSec+uint32(i*7*86400), "aabbccdde1", uint32(i+1)),
			"segment": "historical_sparse",
			"seq":     int64(i),
		})
	}

	// Dense 1,600-doc tail burst starting at burstSec (wraparound + single-proc + multi-proc).
	for i := 0; i < wrapBurst; i++ {
		ctr := (uint32(0xfffff0) + uint32(i)) & 0xFFFFFF
		docs = append(docs, bson.M{
			"_id":     mustOID(t, burstSec, "aabbccdde1", ctr),
			"segment": "wraparound_burst",
			"seq":     int64(sparseHistorical + i),
		})
	}
	for i := 0; i < singleProcBurst; i++ {
		docs = append(docs, bson.M{
			"_id":     mustOID(t, burstSec+1+uint32(i/64), "aabbccdde1", uint32(1000+i*200)),
			"segment": "single_proc_burst",
			"seq":     int64(sparseHistorical + wrapBurst + i),
		})
	}

	procs := []string{
		"1020304050", "2030405060", "3040506070", "4050607080",
		"5060708090", "60708090a0", "708090a0b0", "8090a0b0c0",
	}
	for i := 0; i < multiProcTail; i++ {
		docs = append(docs, bson.M{
			"_id":     mustOID(t, burstSec+20+uint32(i/20), procs[i%len(procs)], uint32(500+i)),
			"segment": "multi_proc_tail",
			"seq":     int64(sparseHistorical + wrapBurst + singleProcBurst + i),
		})
	}

	if _, err := coll.InsertMany(ctx, docs); err != nil {
		t.Fatalf("InsertMany(%q): %v", coll.Name(), firestore.RedactURI(err.Error()))
	}
	return readAllDocsCanonical(ctx, t, coll)
}

func seedSkewedObjectIDCollection(ctx context.Context, t *testing.T, coll *mongo.Collection) []bson.M {
	t.Helper()
	const totalDocs = 480
	docs := make([]any, 0, totalDocs)

	baseSec := uint32(1707000000)
	for i := 0; i < 80; i++ {
		docs = append(docs, bson.M{
			"_id":     mustOID(t, baseSec+uint32(i*32400), "aabbccdde1", uint32(i+1)),
			"segment": "historical",
			"seq":     int64(i),
		})
	}

	burstSec := uint32(1710000000)
	for i := 0; i < 32; i++ {
		ctr := (uint32(0xfffff0) + uint32(i)) & 0xFFFFFF
		docs = append(docs, bson.M{
			"_id":     mustOID(t, burstSec, "aabbccdde1", ctr),
			"segment": "wraparound_burst",
			"seq":     int64(80 + i),
		})
	}
	for i := 32; i < 200; i++ {
		docs = append(docs, bson.M{
			"_id":     mustOID(t, burstSec+1+uint32(i/25), "aabbccdde1", uint32(1000+i*250)),
			"segment": "single_proc_burst",
			"seq":     int64(80 + i),
		})
	}

	procs := []string{
		"1020304050", "2030405060", "3040506070", "4050607080",
		"5060708090", "60708090a0", "708090a0b0", "8090a0b0c0",
	}
	for i := 0; i < 200; i++ {
		docs = append(docs, bson.M{
			"_id":     mustOID(t, burstSec+30+uint32(i/10), procs[i%len(procs)], uint32(500+i)),
			"segment": "multi_proc_tail",
			"seq":     int64(280 + i),
		})
	}

	if _, err := coll.InsertMany(ctx, docs); err != nil {
		t.Fatalf("InsertMany(%q): %v", coll.Name(), firestore.RedactURI(err.Error()))
	}
	return readAllDocsCanonical(ctx, t, coll)
}

func seedSkewedNumericCollection(ctx context.Context, t *testing.T, coll *mongo.Collection) []bson.M {
	t.Helper()
	var docs []any

	docs = append(docs,
		bson.M{"_id": int64(-1_000_000), "bucket": "neg_outlier"},
		bson.M{"_id": int32(-42), "bucket": "neg_int32"},
		bson.M{"_id": int32(0), "bucket": "zero"},
	)

	for i := 1; i <= 250; i++ {
		if i%2 == 0 {
			docs = append(docs, bson.M{"_id": int32(i), "bucket": "dense_int32"})
		} else {
			docs = append(docs, bson.M{"_id": int64(i), "bucket": "dense_int64"})
		}
	}

	const aboveFloat53 = int64(1<<53) + 1
	for i := int64(0); i < 40; i++ {
		docs = append(docs, bson.M{"_id": aboveFloat53 + i, "bucket": "above_float53"})
	}
	docs = append(docs, bson.M{"_id": int64(1) << 60, "bucket": "pos_outlier"})

	floats := []float64{-273.15, -0.5, 0.25, 3.141592653589793}
	for i := 0; i < 22; i++ {
		floats = append(floats, float64(1000+i)+0.5)
	}
	for _, f := range floats {
		docs = append(docs, bson.M{"_id": f, "bucket": "double"})
	}

	if _, err := coll.InsertMany(ctx, docs); err != nil {
		t.Fatalf("InsertMany(%q): %v", coll.Name(), firestore.RedactURI(err.Error()))
	}
	return readAllDocsCanonical(ctx, t, coll)
}

func seedSkewedStringUUIDCollection(ctx context.Context, t *testing.T, coll *mongo.Collection) []bson.M {
	t.Helper()
	docs := make([]any, 0, 300)

	for i := 0; i < 220; i++ {
		docs = append(docs, bson.M{
			"_id":  fmt.Sprintf("tenant_hot_%04d", i),
			"kind": "hot_prefix",
		})
	}
	for i := 0; i < 60; i++ {
		docs = append(docs, bson.M{
			"_id":  fmt.Sprintf("%08x-1234-4567-89ab-%012x", i+1, (i+1)*7919),
			"kind": "uuid_str",
		})
	}
	for _, k := range []string{"!", "0", "~"} {
		docs = append(docs, bson.M{"_id": k, "kind": "ascii_edge"})
	}
	for i := 0; i < 17; i++ {
		docs = append(docs, bson.M{
			"_id":  fmt.Sprintf("user_🚀_%02d", i),
			"kind": "utf8_emoji",
		})
	}

	if _, err := coll.InsertMany(ctx, docs); err != nil {
		t.Fatalf("InsertMany(%q): %v", coll.Name(), firestore.RedactURI(err.Error()))
	}
	return readAllDocsCanonical(ctx, t, coll)
}

func seedMixedBSONIDCollection(ctx context.Context, t *testing.T, coll *mongo.Collection) []bson.M {
	t.Helper()
	srcDocs := make([]any, 0, 350)
	wantDocs := make([]bson.M, 0, 350)

	addNative := func(id any, kind string, idx int) {
		doc := bson.M{"_id": id, "kind": kind, "idx": int64(idx)}
		srcDocs = append(srcDocs, doc)
		wantDocs = append(wantDocs, bson.M{"_id": id, "kind": kind, "idx": int64(idx)})
	}

	for i := 0; i < 200; i++ {
		addNative(mustOID(t, 1712000000+uint32(i*10), "abcdef0123", uint32(i+1)), "oid", i)
	}
	for i := 0; i < 70; i++ {
		addNative(fmt.Sprintf("mixed_str_%03d", i), "string", i)
	}
	for i := 0; i < 15; i++ {
		addNative(int32(i+1), "int32", i)
	}
	for i := 0; i < 15; i++ {
		addNative(int64(10_000+i), "int64", i)
	}
	for i := 0; i < 10; i++ {
		addNative(float64(i)+0.75, "double", i)
	}
	// Decimal128 _ids share the "number" BSON type split with valid int32/int64/double _ids,
	// exercising mixed valid + invalid _id batch filtering during parallel backfill.
	for i, rawDec := range []string{"12.34", "14.56"} {
		dec128 := mustDecimal128(t, rawDec)
		srcDocs = append(srcDocs, bson.D{
			{Key: "_id", Value: dec128},
			{Key: "kind", Value: "converted_decimal128"},
			{Key: "idx", Value: int64(i)},
		})
		wantDocs = append(wantDocs, bson.M{
			"_id":  "_converted:decimal128:" + rawDec,
			"kind": "converted_decimal128",
			"idx":  int64(i),
		})
	}
	for i := 0; i < 9; i++ {
		addNative(primitive.Binary{Subtype: 0x00, Data: []byte{0xAA, 0xBB, byte(i)}}, "bin_generic", i)
	}
	for i := 0; i < 9; i++ {
		uuidBytes := []byte{1, 2, 3, 4, 5, 6, 0x40, 8, 0x80, 10, 11, 12, 13, 14, 15, byte(i)}
		addNative(primitive.Binary{Subtype: 0x04, Data: uuidBytes}, "bin_uuid", i)
	}
	addNative(false, "bool", 0)
	addNative(true, "bool", 1)

	for i := 0; i < 4; i++ {
		dt := primitive.DateTime(1700000000000 + int64(i)*60000)
		srcDocs = append(srcDocs, bson.D{
			{Key: "_id", Value: dt},
			{Key: "kind", Value: "converted_date"},
			{Key: "idx", Value: int64(i)},
		})
		wantDocs = append(wantDocs, bson.M{
			"_id":  fmt.Sprintf("_converted:datetime:%d", dt),
			"kind": "converted_date",
			"idx":  int64(i),
		})
	}
	for i := 0; i < 4; i++ {
		ts := primitive.Timestamp{T: uint32(1700000000 + i), I: uint32(i + 1)}
		srcDocs = append(srcDocs, bson.D{
			{Key: "_id", Value: ts},
			{Key: "kind", Value: "converted_ts"},
			{Key: "idx", Value: int64(i)},
		})
		wantDocs = append(wantDocs, bson.M{
			"_id":  fmt.Sprintf("_converted:timestamp:%d_%d", ts.T, ts.I),
			"kind": "converted_ts",
			"idx":  int64(i),
		})
	}
	for i := 0; i < 4; i++ {
		compID := bson.D{{Key: "tenant", Value: "acme"}, {Key: "seq", Value: int32(i + 1)}}
		srcDocs = append(srcDocs, bson.D{
			{Key: "_id", Value: compID},
			{Key: "kind", Value: "embedded_doc"},
			{Key: "idx", Value: int64(i)},
		})
		wantDocs = append(wantDocs, bson.M{
			"_id":  bson.M{"tenant": "acme", "seq": int32(i + 1)},
			"kind": "embedded_doc",
			"idx":  int64(i),
		})
	}
	// Invalid composite _ids share the "object" split with the valid embedded_doc _ids above,
	// exercising reactive filterBatchByIndices conversion in a single parallel write batch.
	invalidCompositeIDs := []struct {
		srcID  bson.D
		wantID string
		kind   string
	}{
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
	}
	for i, rec := range invalidCompositeIDs {
		srcDocs = append(srcDocs, bson.D{
			{Key: "_id", Value: rec.srcID},
			{Key: "kind", Value: rec.kind},
			{Key: "idx", Value: int64(i)},
		})
		wantDocs = append(wantDocs, bson.M{
			"_id":  rec.wantID,
			"kind": rec.kind,
			"idx":  int64(i),
		})
	}

	if _, err := coll.InsertMany(ctx, srcDocs); err != nil {
		t.Fatalf("InsertMany(%q): %v", coll.Name(), firestore.RedactURI(err.Error()))
	}
	return wantDocs
}

func mustOID(t *testing.T, sec uint32, procHex string, ctr uint32) primitive.ObjectID {
	t.Helper()
	oid, err := primitive.ObjectIDFromHex(fmt.Sprintf("%08x%s%06x", sec, procHex, ctr&0xFFFFFF))
	if err != nil {
		t.Fatalf("ObjectIDFromHex failed: %v", err)
	}
	return oid
}

func loadCollectionCheckpointsFromDir(t *testing.T, dir, dbName, collName string) []*migration.PartitionCheckpoint {
	t.Helper()
	cps, err := migration.ListPartitionCheckpoints(dir, dbName, collName)
	if err != nil {
		t.Fatalf("migration.ListPartitionCheckpoints(%q, %q, %q): %v", dir, dbName, collName, err)
	}
	return cps
}

func saveCollectionCheckpointsToDir(t *testing.T, dir string, cps []*migration.PartitionCheckpoint) {
	t.Helper()
	for _, cp := range cps {
		cp.UpdatedAt = time.Now().UTC()
		cpPath := migration.GetPartitionCheckpointPath(dir, cp.Database, cp.Collection, cp.PartitionIndex, cp.TotalSplits)
		if err := migration.SavePartitionCheckpoint(cpPath, cp); err != nil {
			t.Fatalf("migration.SavePartitionCheckpoint(%q): %v", cpPath, err)
		}
	}
}

func assertParallelSingleTypeCheckpoints(t *testing.T, dir, dbName, collName string, wantType migration.BSONType) []*migration.PartitionCheckpoint {
	t.Helper()
	cps := loadCollectionCheckpointsFromDir(t, dir, dbName, collName)
	if len(cps) <= 1 {
		t.Fatalf("collection %q checkpoint splits = %d, want > 1", collName, len(cps))
	}
	for _, cp := range cps {
		if !cp.Completed {
			t.Errorf("collection %q split %d/%d Completed = false, want true", collName, cp.PartitionIndex, cp.TotalSplits)
		}
		if cp.TotalSplits != len(cps) {
			t.Errorf("collection %q split %d TotalSplits = %d, want %d", collName, cp.PartitionIndex, cp.TotalSplits, len(cps))
		}
		if len(cp.TypeProgress) != 1 || cp.TypeProgress[wantType] == nil {
			t.Errorf("collection %q split %d TypeProgress = %v, want single isolated type %q", collName, cp.PartitionIndex, cp.TypeProgress, wantType)
		}
	}
	return cps
}

func firstCheckpointOrNil(cps []*migration.PartitionCheckpoint) *migration.PartitionCheckpoint {
	if len(cps) == 0 {
		return nil
	}
	return cps[0]
}

// pickStrictInteriorStringID returns a document _id strictly between startID and
// endID (or strictly greater than startID and less than the collection maximum when
// endID is empty), so resumption tests verify SavedLastID != RangeStartID.
func pickStrictInteriorStringID(ctx context.Context, t *testing.T, coll *mongo.Collection, startID, endID string) string {
	t.Helper()
	idCond := bson.D{{Key: "$gt", Value: startID}}
	if endID != "" {
		idCond = append(idCond, bson.E{Key: "$lt", Value: endID})
	}
	cur, err := coll.Find(ctx, bson.D{{Key: "_id", Value: idCond}},
		options.Find().SetProjection(bson.D{{Key: "_id", Value: 1}}).SetSort(bson.D{{Key: "_id", Value: 1}}))
	if err != nil {
		t.Fatalf("Find interior IDs in %q (%q, %q): %v", coll.Name(), startID, endID, firestore.RedactURI(err.Error()))
	}
	defer cur.Close(ctx)

	var docs []struct {
		ID string `bson:"_id"`
	}
	if err := cur.All(ctx, &docs); err != nil {
		t.Fatalf("cursor.All interior IDs in %q: %v", coll.Name(), firestore.RedactURI(err.Error()))
	}
	if endID == "" {
		// Drop the collection maximum so watermarkID stays strictly below the tail doc.
		if len(docs) < 2 {
			t.Fatalf("expected >= 2 docs strictly > %q in %q, got %d", startID, coll.Name(), len(docs))
		}
		docs = docs[:len(docs)-1]
	}
	if len(docs) == 0 {
		t.Fatalf("no interior document found in %q strictly between %q and %q", coll.Name(), startID, endID)
	}
	return docs[len(docs)/2].ID
}

func extractActiveBackfillSplits(output, dbName, collName string) (int, bool) {
	prefix := regexp.QuoteMeta(fmt.Sprintf("[%s.%s] Starting work-stealing backfill: ", dbName, collName))
	re := regexp.MustCompile(prefix + `(\d+) splits,`)
	matches := re.FindStringSubmatch(output)
	if len(matches) != 2 {
		return 0, false
	}
	n, err := strconv.Atoi(matches[1])
	if err != nil {
		return 0, false
	}
	return n, true
}

func mustExtractActiveBackfillSplits(t *testing.T, output, dbName, collName string) int {
	t.Helper()
	n, ok := extractActiveBackfillSplits(output, dbName, collName)
	if !ok {
		t.Fatalf("expected work-stealing backfill split count log for %s.%s in output:\n%s", dbName, collName, output)
	}
	return n
}
