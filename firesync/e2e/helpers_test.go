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
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/migration"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/test-infra/firestore"
	"github.com/google/go-cmp/cmp"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

const (
	defaultFirestoreLocation  = "us-central1"
	defaultReplicaSetMongoURI = "mongodb://127.0.0.1:27017/?replicaSet=rs0"
	defaultShardedMongoURI    = "mongodb://127.0.0.1:27018/"
	e2eTestTimeout            = 11 * time.Minute
	e2eCleanupMargin          = 2 * time.Minute
	liveReadyLogSubstring     = "Starting event distributor with"
	liveShutdownTimeout       = 30 * time.Second
	parityWaitTimeout         = 2 * time.Minute
)

// computeE2EDeadline caps maxDuration against testDeadline minus e2eCleanupMargin
// so tests cancel cleanly and run t.Cleanup (deleting ephemeral Cloud Firestore
// databases) before go test -timeout panics.
func computeE2EDeadline(now time.Time, maxDuration time.Duration, testDeadline time.Time, hasTestDeadline bool) time.Time {
	if maxDuration <= 0 {
		maxDuration = e2eTestTimeout
	}
	deadline := now.Add(maxDuration)
	if hasTestDeadline {
		safeDeadline := testDeadline.Add(-e2eCleanupMargin)
		if safeDeadline.Before(deadline) {
			deadline = safeDeadline
		}
	}
	return deadline
}

// newE2EContext derives a context bounded by t.Deadline() minus e2eCleanupMargin
// (when go test -timeout is active) and capped at maxDuration.
func newE2EContext(t *testing.T, maxDuration time.Duration) (context.Context, context.CancelFunc) {
	t.Helper()
	testDeadline, hasDeadline := t.Deadline()
	deadline := computeE2EDeadline(time.Now(), maxDuration, testDeadline, hasDeadline)
	return context.WithDeadline(t.Context(), deadline)
}

// newBudgetedContext derives a subtest context that cannot outlive suiteDeadline
// while optionally imposing a tighter per-subtest maxDuration cap.
func newBudgetedContext(t *testing.T, suiteDeadline time.Time, maxDuration time.Duration) (context.Context, context.CancelFunc) {
	t.Helper()
	deadline := time.Now().Add(maxDuration)
	if maxDuration <= 0 || (!suiteDeadline.IsZero() && suiteDeadline.Before(deadline)) {
		deadline = suiteDeadline
	}
	if deadline.IsZero() {
		return newE2EContext(t, maxDuration)
	}
	return context.WithDeadline(t.Context(), deadline)
}

type e2eEnvConfig struct {
	projectID string
	location  string
	sourceURI string
	sharded   bool
}

type fireSyncConfig struct {
	DatabasePairs           []fireSyncDatabasePair `json:"databasePairs"`
	SaveThreshold           int                    `json:"saveThreshold,omitempty"`
	InitialReadBatchSize    int                    `json:"initialReadBatchSize,omitempty"`
	InitialWriteBatchSize   int                    `json:"initialWriteBatchSize,omitempty"`
	ConcurrentCollections   int                    `json:"concurrentCollections,omitempty"`
	ParallelReadsEnabled    bool                   `json:"parallelReadsEnabled,omitempty"`
	MaxReadPartitions       int                    `json:"maxReadPartitions,omitempty"`
	MaxBackfillSplits       int                    `json:"maxBackfillSplits,omitempty"`
	MinDocsPerPartition     int                    `json:"minDocsPerPartition,omitempty"`
	MinDocsForParallelReads int                    `json:"minDocsForParallelReads,omitempty"`
	SampleSize              int                    `json:"sampleSize,omitempty"`
	WorkersPerPartition     int                    `json:"workersPerPartition,omitempty"`
	IDTypeForPartition      string                 `json:"idTypeForPartition,omitempty"`

	// Stores a nested document that has a field name over 1,000 characters as a JSON string.
	ConvertLongFieldNamesInNestedDocs bool `json:"convertLongFieldNamesInNestedDocs,omitempty"`
}

type fireSyncDatabasePair struct {
	Source fireSyncSourceConfig `json:"source"`
	Target fireSyncTargetConfig `json:"target"`
}

type fireSyncSourceConfig struct {
	ConnectionString string `json:"connectionString"`
	Database         string `json:"database"`
}

type fireSyncTargetConfig struct {
	ConnectionString string                     `json:"connectionString"`
	Database         string                     `json:"database"`
	UpsertMode       bool                       `json:"upsertMode,omitempty"`
	Collections      []fireSyncCollectionConfig `json:"collections"`
}

type fireSyncCollectionConfig struct {
	SourceCollection string `json:"sourceCollection"`
	TargetCollection string `json:"targetCollection"`
	UpsertMode       bool   `json:"upsertMode,omitempty"`
}

func loadE2EConfig(t *testing.T) e2eEnvConfig {
	t.Helper()
	projectID := strings.TrimSpace(os.Getenv("E2E_GCP_PROJECT"))
	if projectID == "" {
		t.Skip("E2E_GCP_PROJECT not set; skipping E2E test")
	}

	location := strings.TrimSpace(os.Getenv("E2E_FIRESTORE_LOCATION"))
	if location == "" {
		location = defaultFirestoreLocation
	}

	var sharded bool
	if rawSharded := strings.TrimSpace(os.Getenv("E2E_SHARDED")); rawSharded != "" {
		parsed, err := strconv.ParseBool(rawSharded)
		if err != nil {
			t.Fatalf("strconv.ParseBool(E2E_SHARDED=%q) error = %v", rawSharded, err)
		}
		sharded = parsed
	}

	sourceURI := strings.TrimSpace(os.Getenv("E2E_SOURCE_MONGO_URI"))
	if sourceURI == "" {
		if sharded {
			sourceURI = defaultShardedMongoURI
		} else {
			sourceURI = defaultReplicaSetMongoURI
		}
	}

	return e2eEnvConfig{
		projectID: projectID,
		location:  location,
		sourceURI: sourceURI,
		sharded:   sharded,
	}
}

func resolveFireSyncBinary(ctx context.Context, t *testing.T) string {
	t.Helper()
	if bin := strings.TrimSpace(os.Getenv("E2E_FIRESYNC_BIN")); bin != "" {
		absBin, err := filepath.Abs(bin)
		if err != nil {
			t.Fatalf("filepath.Abs(E2E_FIRESYNC_BIN=%q) error = %v", bin, err)
		}
		info, err := os.Stat(absBin)
		if err != nil {
			t.Fatalf("os.Stat(E2E_FIRESYNC_BIN=%q) error = %v", absBin, err)
		}
		if info.IsDir() {
			t.Fatalf("E2E_FIRESYNC_BIN %q points to a directory, want executable file", absBin)
		}
		return absBin
	}

	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller(0) failed")
	}
	firesyncDir := filepath.Clean(filepath.Join(filepath.Dir(file), ".."))
	outBin := filepath.Join(t.TempDir(), "firesync")

	cmd := exec.CommandContext(ctx, "go", "build", "-o", outBin, "./cmd/firesync")
	cmd.Dir = firesyncDir
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("building firesync binary: %v\n%s", err, string(out))
	}
	return outBin
}

func connectMongo(ctx context.Context, t *testing.T, uri string) *mongo.Client {
	t.Helper()
	client, err := mongo.Connect(ctx, options.Client().ApplyURI(uri))
	if err != nil {
		t.Fatalf("mongo.Connect(%q): %v", firestore.RedactURI(uri), firestore.RedactURI(err.Error()))
	}
	t.Cleanup(func() {
		disconnectCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = client.Disconnect(disconnectCtx)
	})
	if err := client.Ping(ctx, nil); err != nil {
		t.Fatalf("client.Ping(%q): %v", firestore.RedactURI(uri), firestore.RedactURI(err.Error()))
	}
	return client
}

func configureHashedShardedCollection(ctx context.Context, t *testing.T, client *mongo.Client, dbName, collName string) {
	t.Helper()
	t.Logf("Configuring hashed sharded collection %s.%s...", dbName, collName)
	adminDB := client.Database("admin")
	if err := adminDB.RunCommand(ctx, bson.D{{Key: "enableSharding", Value: dbName}}).Err(); err != nil {
		t.Fatalf("enableSharding(%q): %v", dbName, firestore.RedactURI(err.Error()))
	}
	shardCmd := bson.D{
		{Key: "shardCollection", Value: dbName + "." + collName},
		{Key: "key", Value: bson.D{{Key: "_id", Value: "hashed"}}},
	}
	if err := adminDB.RunCommand(ctx, shardCmd).Err(); err != nil {
		t.Fatalf("shardCollection(%q): %v", dbName+"."+collName, firestore.RedactURI(err.Error()))
	}
}

func configureRangedShardedCollection(ctx context.Context, t *testing.T, client *mongo.Client, dbName, collName string, splitAtID any) {
	t.Helper()
	ns := dbName + "." + collName
	t.Logf("Configuring ranged sharded collection %s (split at _id=%v)...", ns, splitAtID)
	adminDB := client.Database("admin")
	if err := adminDB.RunCommand(ctx, bson.D{{Key: "enableSharding", Value: dbName}}).Err(); err != nil {
		t.Fatalf("enableSharding(%q): %v", dbName, firestore.RedactURI(err.Error()))
	}
	shardCmd := bson.D{
		{Key: "shardCollection", Value: ns},
		{Key: "key", Value: bson.D{{Key: "_id", Value: 1}}},
	}
	if err := adminDB.RunCommand(ctx, shardCmd).Err(); err != nil {
		t.Fatalf("shardCollection(%q): %v", ns, firestore.RedactURI(err.Error()))
	}
	if splitAtID == nil {
		return
	}
	splitCmd := bson.D{
		{Key: "split", Value: ns},
		{Key: "middle", Value: bson.D{{Key: "_id", Value: splitAtID}}},
	}
	if err := adminDB.RunCommand(ctx, splitCmd).Err(); err != nil {
		t.Fatalf("split(%q): %v", ns, firestore.RedactURI(err.Error()))
	}

	// Move the upper chunk off the database's primary shard so ranged scans span multiple shards.
	var dbMeta struct {
		Primary string `bson:"primary"`
	}
	if err := client.Database("config").Collection("databases").FindOne(ctx, bson.D{{Key: "_id", Value: dbName}}).Decode(&dbMeta); err != nil {
		t.Fatalf("looking up primary shard for %q in config.databases: %v", dbName, firestore.RedactURI(err.Error()))
	}
	if dbMeta.Primary == "" {
		t.Fatalf("config.databases entry for %q has empty primary shard", dbName)
	}

	var listRes struct {
		Shards []struct {
			ID string `bson:"_id"`
		} `bson:"shards"`
	}
	if err := adminDB.RunCommand(ctx, bson.D{{Key: "listShards", Value: 1}}).Decode(&listRes); err != nil {
		t.Fatalf("listShards for %q: %v", ns, firestore.RedactURI(err.Error()))
	}
	if len(listRes.Shards) < 2 {
		t.Fatalf("listShards for %q returned %d shard(s), want >= 2", ns, len(listRes.Shards))
	}

	targetShard := ""
	for _, shard := range listRes.Shards {
		if shard.ID != "" && shard.ID != dbMeta.Primary {
			targetShard = shard.ID
			break
		}
	}
	if targetShard == "" {
		t.Fatalf("no secondary shard distinct from primary %q found for %q (shards=%+v)", dbMeta.Primary, ns, listRes.Shards)
	}

	moveCmd := bson.D{
		{Key: "moveChunk", Value: ns},
		{Key: "find", Value: bson.D{{Key: "_id", Value: splitAtID}}},
		{Key: "to", Value: targetShard},
	}
	if err := adminDB.RunCommand(ctx, moveCmd).Err(); err != nil {
		t.Fatalf("moveChunk(%q, to=%q): %v", ns, targetShard, firestore.RedactURI(err.Error()))
	}
	t.Logf("Moved upper chunk of %s (split _id=%v) from %s to %s", ns, splitAtID, dbMeta.Primary, targetShard)
}

func newSinglePairConfig(srcURI, srcDB, dstURI, dstDB string, upsertMode bool, collNames ...string) fireSyncConfig {
	mappings := make([]fireSyncCollectionConfig, len(collNames))
	for i, name := range collNames {
		mappings[i] = fireSyncCollectionConfig{
			SourceCollection: name,
			TargetCollection: name,
			UpsertMode:       upsertMode,
		}
	}
	return fireSyncConfig{
		DatabasePairs: []fireSyncDatabasePair{
			{
				Source: fireSyncSourceConfig{ConnectionString: srcURI, Database: srcDB},
				Target: fireSyncTargetConfig{
					ConnectionString: dstURI,
					Database:         dstDB,
					UpsertMode:       upsertMode,
					Collections:      mappings,
				},
			},
		},
	}
}

func writeFireSyncConfigPayload(t *testing.T, workDir, filename string, payload fireSyncConfig) string {
	t.Helper()
	cfgPath := filepath.Join(workDir, filename)
	cfgBytes, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		t.Fatalf("json.MarshalIndent(fireSyncConfig): %v", err)
	}
	if err := os.WriteFile(cfgPath, cfgBytes, 0o600); err != nil {
		t.Fatalf("os.WriteFile(%q): %v", cfgPath, err)
	}
	return cfgPath
}

// runFireSyncToCompletion runs firesync in a mode that exits on its own
// (backfill-only, capture-resume-token or retry-dlq) and returns its redacted
// output. The process must exit with status 0.
func runFireSyncToCompletion(ctx context.Context, t *testing.T, firesyncBin, workDir, cfgPath, mode string) string {
	t.Helper()
	t.Logf("Running firesync -mode=%s (config=%s)...", mode, filepath.Base(cfgPath))
	cmd := exec.CommandContext(ctx, firesyncBin, "-config="+cfgPath, "-mode="+mode, "-allow-insecure-transport")
	cmd.Dir = workDir
	out, err := cmd.CombinedOutput()
	redactedOut := firestore.RedactURI(string(out))
	if err != nil {
		t.Fatalf("firesync -mode=%s failed: %v\noutput:\n%s", mode, err, redactedOut)
	}
	return redactedOut
}

// runFireSyncBackfillOnly runs firesync -mode=backfill-only to completion and
// returns its redacted output. The process must exit on its own with status 0
// once the copy finishes.
func runFireSyncBackfillOnly(ctx context.Context, t *testing.T, firesyncBin, workDir, cfgPath string) string {
	t.Helper()
	return runFireSyncToCompletion(ctx, t, firesyncBin, workDir, cfgPath, "backfill-only")
}

// runFireSyncCaptureResumeToken runs firesync -mode=capture-resume-token to
// completion and returns its redacted output. The process must exit on its own
// with status 0 once the resume token is saved.
func runFireSyncCaptureResumeToken(ctx context.Context, t *testing.T, firesyncBin, workDir, cfgPath string) string {
	t.Helper()
	return runFireSyncToCompletion(ctx, t, firesyncBin, workDir, cfgPath, "capture-resume-token")
}

// runFireSyncRetryDLQ runs firesync -mode=retry-dlq to completion and returns its
// redacted output. The process must exit on its own with status 0 once it has
// retried every record in the dead letter queue.
func runFireSyncRetryDLQ(ctx context.Context, t *testing.T, firesyncBin, workDir, cfgPath string) string {
	t.Helper()
	return runFireSyncToCompletion(ctx, t, firesyncBin, workDir, cfgPath, "retry-dlq")
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// runFireSyncLive launches firesync -mode=backfill-and-cdc, waits for initial backfill to
// transition into live CDC (liveReadyLogSubstring), optionally executes
// onCDCRunning while CDC is active, and shuts down cleanly via SIGTERM.
func runFireSyncLive(ctx context.Context, t *testing.T, firesyncBin, workDir, cfgPath string, onCDCRunning func(context.Context)) string {
	t.Helper()
	// backfill-and-cdc is disabled by default; this variable switches it on.
	env := []string{"FIRESYNC_ENABLE_BACKFILL_AND_CDC=1"}
	return runFireSyncUntilStopped(ctx, t, firesyncBin, workDir, cfgPath, "backfill-and-cdc", env, onCDCRunning)
}

// runFireSyncCDCOnly launches firesync -mode=cdc-only, waits for CDC to start
// (liveReadyLogSubstring), optionally executes onCDCRunning while CDC is active,
// and shuts down cleanly via SIGTERM.
func runFireSyncCDCOnly(ctx context.Context, t *testing.T, firesyncBin, workDir, cfgPath string, onCDCRunning func(context.Context)) string {
	t.Helper()
	return runFireSyncUntilStopped(ctx, t, firesyncBin, workDir, cfgPath, "cdc-only", nil, onCDCRunning)
}

// runFireSyncUntilStopped launches firesync in a mode that keeps running
// (backfill-and-cdc or cdc-only) with extraEnv added to its environment, waits
// for CDC to start (liveReadyLogSubstring), optionally executes onCDCRunning
// while CDC is active, and shuts down cleanly via SIGTERM. It returns the
// redacted output.
func runFireSyncUntilStopped(ctx context.Context, t *testing.T, firesyncBin, workDir, cfgPath, mode string, extraEnv []string, onCDCRunning func(context.Context)) string {
	t.Helper()
	t.Logf("Running firesync -mode=%s (config=%s)...", mode, filepath.Base(cfgPath))

	var outBuf syncBuffer
	cmd := exec.Command(firesyncBin, "-config="+cfgPath, "-mode="+mode, "-allow-insecure-transport")
	cmd.Dir = workDir
	cmd.Env = append(os.Environ(), extraEnv...)
	cmd.Stdout = &outBuf
	cmd.Stderr = &outBuf
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting firesync -mode=%s: %v", mode, err)
	}

	waitCh := make(chan error, 1)
	go func() {
		waitCh <- cmd.Wait()
	}()

	processExited := false
	inCallback := false
	t.Cleanup(func() {
		if !processExited && cmd.Process != nil {
			_ = cmd.Process.Kill()
			<-waitCh
		}
		// A failure inside onCDCRunning ends the test without showing what firesync logged.
		if inCallback && t.Failed() {
			t.Logf("firesync -mode=%s output up to the failure in onCDCRunning:\n%s", mode, firestore.RedactURI(outBuf.String()))
		}
	})

	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for !strings.Contains(outBuf.String(), liveReadyLogSubstring) {
		select {
		case err := <-waitCh:
			processExited = true
			t.Fatalf("firesync -mode=%s exited before CDC started: %v\noutput:\n%s", mode, err, firestore.RedactURI(outBuf.String()))
		case <-ctx.Done():
			t.Fatalf("timed out waiting for firesync -mode=%s to start CDC: %v\noutput:\n%s", mode, ctx.Err(), firestore.RedactURI(outBuf.String()))
		case <-ticker.C:
		}
	}

	if onCDCRunning != nil {
		inCallback = true
		onCDCRunning(ctx)
		inCallback = false
	}

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("signaling firesync -mode=%s with SIGTERM: %v\noutput:\n%s", mode, err, firestore.RedactURI(outBuf.String()))
	}

	select {
	case err := <-waitCh:
		processExited = true
		redactedOut := firestore.RedactURI(outBuf.String())
		if err != nil {
			t.Fatalf("firesync -mode=%s exited with error after SIGTERM: %v\noutput:\n%s", mode, err, redactedOut)
		}
		return redactedOut
	case <-time.After(liveShutdownTimeout):
		_ = cmd.Process.Kill()
		<-waitCh
		processExited = true
		t.Fatalf("firesync -mode=%s did not exit within %v after SIGTERM\noutput:\n%s", mode, liveShutdownTimeout, firestore.RedactURI(outBuf.String()))
		return ""
	case <-ctx.Done():
		_ = cmd.Process.Kill()
		<-waitCh
		processExited = true
		t.Fatalf("context canceled waiting for firesync -mode=%s shutdown: %v\noutput:\n%s", mode, ctx.Err(), firestore.RedactURI(outBuf.String()))
		return ""
	}
}

// defaultStateDir returns the default FireSync runtime state directory inside workDir.
func defaultStateDir(workDir string) string {
	return filepath.Join(workDir, migration.DefaultStateDir)
}

// resetLivePhaseCheckpoints removes initialMigrationState and resumeToken files in
// defaultStateDir(workDir) so a subsequent -mode=backfill-and-cdc run re-enters initial
// backfill (while preserving per-partition backfill checkpoints for resumption tests).
func resetLivePhaseCheckpoints(t *testing.T, workDir string) {
	t.Helper()
	stateDir := defaultStateDir(workDir)
	if _, err := os.Stat(stateDir); os.IsNotExist(err) {
		return
	}
	for _, pattern := range []string{"initialMigrationState-*.json", "resumeToken*.json"} {
		matches, err := filepath.Glob(filepath.Join(stateDir, pattern))
		if err != nil {
			t.Fatalf("filepath.Glob(%q): %v", pattern, err)
		}
		for _, p := range matches {
			if err := os.Remove(p); err != nil {
				t.Fatalf("os.Remove(%q): %v", p, err)
			}
		}
	}
}

func readAllDocsCanonical(ctx context.Context, t *testing.T, coll *mongo.Collection) []bson.M {
	t.Helper()
	cur, err := coll.Find(ctx, bson.D{})
	if err != nil {
		t.Fatalf("Find(%q): %v", coll.Name(), firestore.RedactURI(err.Error()))
	}
	defer cur.Close(ctx)

	docs := make([]bson.M, 0)
	if err := cur.All(ctx, &docs); err != nil {
		t.Fatalf("cursor.All(%q): %v", coll.Name(), firestore.RedactURI(err.Error()))
	}
	sortDocsByCanonicalID(docs)
	return docs
}

func sortDocsByCanonicalID(docs []bson.M) {
	sort.Slice(docs, func(i, j int) bool {
		return bytes.Compare(canonicalIDBytes(docs[i]["_id"]), canonicalIDBytes(docs[j]["_id"])) < 0
	})
}

// canonicalIDBytes produces a deterministic, type-tagged byte key across heterogeneous BSON _id types
// so source and target slices sort identically before cmp.Diff parity checks (distinct from MongoDB B-tree order).
func canonicalIDBytes(id any) []byte {
	normalized := normalizeCanonicalValue(id)
	tByte, valBytes, err := bson.MarshalValue(normalized)
	if err != nil {
		return []byte(fmt.Sprintf("%T:%v", normalized, normalized))
	}
	out := make([]byte, 1+len(valBytes))
	out[0] = byte(tByte)
	copy(out[1:], valBytes)
	return out
}

func normalizeCanonicalValue(v any) any {
	switch val := v.(type) {
	case bson.M:
		keys := make([]string, 0, len(val))
		for k := range val {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		d := make(bson.D, 0, len(keys))
		for _, k := range keys {
			d = append(d, bson.E{Key: k, Value: normalizeCanonicalValue(val[k])})
		}
		return d
	case map[string]any:
		keys := make([]string, 0, len(val))
		for k := range val {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		d := make(bson.D, 0, len(keys))
		for _, k := range keys {
			d = append(d, bson.E{Key: k, Value: normalizeCanonicalValue(val[k])})
		}
		return d
	case bson.D:
		d := make(bson.D, len(val))
		for i, elem := range val {
			d[i] = bson.E{Key: elem.Key, Value: normalizeCanonicalValue(elem.Value)}
		}
		return d
	case bson.A:
		a := make(bson.A, len(val))
		for i, elem := range val {
			a[i] = normalizeCanonicalValue(elem)
		}
		return a
	case []any:
		a := make([]any, len(val))
		for i, elem := range val {
			a[i] = normalizeCanonicalValue(elem)
		}
		return a
	default:
		return v
	}
}

// diffCollectionParity reads all documents from dstColl and returns a human-readable diff if they do not match wantDocs 1:1.
func diffCollectionParity(ctx context.Context, dstColl *mongo.Collection, wantDocs []bson.M) (string, error) {
	cur, err := dstColl.Find(ctx, bson.D{})
	if err != nil {
		return "", fmt.Errorf("Find(%q): %s", dstColl.Name(), firestore.RedactURI(err.Error()))
	}
	defer cur.Close(ctx)

	gotDocs := make([]bson.M, 0)
	if err := cur.All(ctx, &gotDocs); err != nil {
		return "", fmt.Errorf("cursor.All(%q): %s", dstColl.Name(), firestore.RedactURI(err.Error()))
	}

	return diffDocsParity(dstColl.Name(), wantDocs, gotDocs), nil
}

func diffDocsParity(collName string, wantDocs, gotDocs []bson.M) string {
	wantSorted := make([]bson.M, len(wantDocs))
	copy(wantSorted, wantDocs)
	gotSorted := make([]bson.M, len(gotDocs))
	copy(gotSorted, gotDocs)
	sortDocsByCanonicalID(wantSorted)
	sortDocsByCanonicalID(gotSorted)

	var problems []string
	if len(gotSorted) != len(wantSorted) {
		problems = append(problems, fmt.Sprintf("collection %q migrated document count = %d, want %d", collName, len(gotSorted), len(wantSorted)))
	}
	if diff := cmp.Diff(wantSorted, gotSorted); diff != "" {
		problems = append(problems, fmt.Sprintf("collection %q documents mismatch (-want +got):\n%s", collName, diff))
	}
	return strings.Join(problems, "\n")
}

// waitForCollectionParity polls until dstColl holds exactly the documents in
// srcColl, and fails the test if they still differ after parityWaitTimeout.
func waitForCollectionParity(ctx context.Context, t *testing.T, srcColl, dstColl *mongo.Collection) {
	t.Helper()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	deadline := time.Now().Add(parityWaitTimeout)

	for {
		wantDocs := readAllDocsCanonical(ctx, t, srcColl)
		diff, err := diffCollectionParity(ctx, dstColl, wantDocs)
		if err == nil && diff == "" {
			return
		}
		if err != nil {
			diff = err.Error()
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s did not match the source within %v:\n%s", dstColl.Name(), parityWaitTimeout, diff)
		}

		select {
		case <-ctx.Done():
			t.Fatalf("context done while waiting for %s to match the source: %v\n%s", dstColl.Name(), ctx.Err(), diff)
		case <-ticker.C:
		}
	}
}

func randomSuffix(t *testing.T) string {
	t.Helper()
	var b [2]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatalf("generating random suffix: %v", err)
	}
	return hex.EncodeToString(b[:])
}
