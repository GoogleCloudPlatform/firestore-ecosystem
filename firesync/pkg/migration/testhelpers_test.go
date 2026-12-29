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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/mongotest"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/db"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/telemetry"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/event"
	"go.mongodb.org/mongo-driver/mongo"
)

type syncLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (b *syncLogBuffer) Len() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Len()
}

func (b *syncLogBuffer) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf.Reset()
}

func newBufferedLogger() (*logger.Logger, *syncLogBuffer) {
	log := logger.New()
	buf := &syncLogBuffer{}
	log.Logger.SetOutput(buf)
	return log, buf
}

func missingSubstrings(out string, wants ...string) []string {
	var missing []string
	for _, want := range wants {
		if !strings.Contains(out, want) {
			missing = append(missing, want)
		}
	}
	return missing
}

func pollCondition(timeout time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(time.Millisecond)
	}
	return false
}

type mockDLQ struct {
	count            int64
	filePath         string
	writeFailedErr   error
	writeResolvedErr error
	failedCalls      atomic.Int64
	resolvedCalls    atomic.Int64
}

func (m *mockDLQ) WriteFailed(sourceDB, sourceCollection string, documentID interface{}, err error, phase, opType string, document interface{}, eventTime time.Time) error {
	m.failedCalls.Add(1)
	if m.writeFailedErr != nil {
		return m.writeFailedErr
	}
	atomic.AddInt64(&m.count, 1)
	return nil
}

func (m *mockDLQ) WriteResolved(sourceDB, sourceCollection string, documentID interface{}, phase string, eventTime time.Time) error {
	m.resolvedCalls.Add(1)
	return m.writeResolvedErr
}

func (m *mockDLQ) Count() int64     { return atomic.LoadInt64(&m.count) }
func (m *mockDLQ) FilePath() string { return m.filePath }
func (m *mockDLQ) Close()           {}

// Bridges to firesync/internal/mongotest so existing pkg/migration/*_test.go
// files continue compiling without churn while the package is migrated.
type opMsgHandler = mongotest.Handler
type mockCollectionOption = mongotest.CollectionOption

type inMemoryMongoDeployment struct {
	*mongotest.QueueDeployment
}

func newInMemoryMongoDeployment() *inMemoryMongoDeployment {
	return &inMemoryMongoDeployment{QueueDeployment: mongotest.NewQueueDeployment()}
}

func (d *inMemoryMongoDeployment) enqueueResponse(resp bson.D) {
	d.EnqueueResponse(resp)
}

type mockBTreeCollection struct {
	inner      *mongotest.BTreeCollection
	ids        []any
	failStage2 bool
}

func newMockBTreeCollection(rawIDs []any, failSample, failMidpointProbes bool) *mockBTreeCollection {
	inner := mongotest.NewBTreeCollection(rawIDs, failSample, failMidpointProbes)
	return &mockBTreeCollection{
		inner: inner,
		ids:   inner.IDs,
	}
}

func (m *mockBTreeCollection) respond(dbName, cmdName string, cmd bson.Raw) bson.D {
	inner := *m.inner
	inner.FailStage2 = m.failStage2
	return inner.Respond(dbName, cmdName, cmd)
}

func withOnSucceeded(fn func(context.Context, *event.CommandSucceededEvent)) mockCollectionOption {
	return mongotest.WithOnSucceeded(fn)
}

func withScanCursor(ids []any, failGetMore bool, onGetMore func()) mockCollectionOption {
	return mongotest.WithScanCursor(ids, failGetMore, onGetMore)
}

func newScanCursorHandler(dbName, collName string, ids []any, failGetMore bool, onGetMore func()) opMsgHandler {
	return mongotest.NewScanCursorHandler(dbName, collName, ids, failGetMore, onGetMore)
}

func mockFirstBatchCursor(ns string, batch []bson.D) bson.D {
	return mongotest.FirstBatchCursor(ns, batch)
}

func mockCommandError(code int32, name, msg string) bson.D {
	return mongotest.CommandError(code, name, msg)
}

func isMidpointProbeFilter(filter bson.D) bool {
	return mongotest.IsMidpointProbeFilter(filter)
}

func parseMockPipeline(cmd bson.Raw) []bson.D {
	return mongotest.ParsePipeline(cmd)
}

func matchesIDFilter(id any, filter bson.D) bool {
	return mongotest.MatchesIDFilter(id, filter)
}

func mustMakeOID(t *testing.T, sec uint32, procHex10 string, ctr uint32) primitive.ObjectID {
	t.Helper()
	return mongotest.MustMakeOID(t, sec, procHex10, ctr)
}

func getBSONValue(filter bson.D, key, op string) (any, error) {
	return mongotest.GetBSONValue(filter, key, op)
}

func closeWithTimeout(fn func(context.Context) error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = fn(ctx)
}

func connectMockClient(t *testing.T, handler opMsgHandler, onStarted func(context.Context, *event.CommandStartedEvent), onSucceeded func(context.Context, *event.CommandSucceededEvent)) *mongo.Client {
	t.Helper()
	return mongotest.ConnectClient(t, handler, onStarted, onSucceeded)
}

func newMockCollection(t *testing.T, dbName, collName string, handler opMsgHandler, opts ...mockCollectionOption) *mongo.Collection {
	t.Helper()
	return mongotest.NewCollection(t, dbName, collName, handler, opts...)
}

func newMonitoredMockDB(t *testing.T, dbName string, handler opMsgHandler, onStarted func(context.Context, *event.CommandStartedEvent)) *db.MongoDB {
	t.Helper()
	client := connectMockClient(t, handler, onStarted, nil)
	mdb, err := db.NewMongoDBFromClient(client, dbName, newDiscardLogger())
	if err != nil {
		closeWithTimeout(client.Disconnect)
		t.Fatalf("db.NewMongoDBFromClient(%s) failed: %v", dbName, err)
	}
	t.Cleanup(func() { closeWithTimeout(mdb.Close) })
	return mdb
}

func newMockDBPair(t *testing.T, srcHandler, dstHandler opMsgHandler) (*db.MongoDB, *db.MongoDB) {
	t.Helper()
	return newMockDBPairNamed(t, "src", "dst", srcHandler, dstHandler)
}

func newMockDBPairNamed(t *testing.T, srcName, dstName string, srcHandler, dstHandler opMsgHandler) (*db.MongoDB, *db.MongoDB) {
	t.Helper()
	return newMonitoredMockDB(t, srcName, srcHandler, nil), newMonitoredMockDB(t, dstName, dstHandler, nil)
}

func newBaseTestConfig(pairs int) *config.Config {
	cfg := &config.Config{
		IncrementalStreamPartitions:    1,
		IncrementalReadBatchSize:       10,
		IncrementalWriteBatchSize:      10,
		IncrementalWorkerCount:         1,
		IncrementalIncomingQueueSize:   16,
		IncrementalProcessingQueueSize: 16,
		FlushIntervalMs:                50,
		CheckpointIntervalMinutes:      5,
		SaveThreshold:                  10,
		InitialReadBatchSize:           2,
		InitialWriteBatchSize:          2,
		InitialChannelBufferSize:       2,
		InitialMigrationWorkers:        1,
		ConcurrentCollections:          1,
		MaxReadPartitions:              1,
		MaxBackfillSplits:              1,
		MinDocsPerPartition:            100,
		MinDocsForParallelReads:        1000,
		SampleSize:                     64,
		WorkersPerPartition:            1,
		IDTypeForPartition:             "auto",
		RetryConfig:                    config.RetryConfig{MaxRetries: 1, BaseDelayMs: 1, MaxDelayMs: 5},
	}
	for i := 0; i < pairs; i++ {
		cfg.DatabasePairs = append(cfg.DatabasePairs, config.DatabasePair{
			Source: config.SourceConfig{Database: fmt.Sprintf("src%d", i)},
			Target: config.TargetConfig{Database: fmt.Sprintf("dst%d", i)},
		})
	}
	return cfg
}

func makeBatch(ids ...string) []interface{} {
	batch := make([]interface{}, len(ids))
	for i, id := range ids {
		batch[i] = bson.D{{Key: "_id", Value: id}}
	}
	return batch
}

func newDrainedThrottler(t *testing.T, burst int) *WriteThrottler {
	t.Helper()
	wt := NewWriteThrottler(config.BackfillRampUpConfig{Enabled: true, StartQps: 0.001}, burst)
	if err := wt.Wait(t.Context(), burst); err != nil {
		t.Fatalf("draining throttler burst failed: %v", err)
	}
	return wt
}

func dupKeyWriteError(idx int32) bson.D {
	return bson.D{{Key: "index", Value: idx}, {Key: "code", Value: int32(11000)}, {Key: "errmsg", Value: "E11000 duplicate key"}}
}

func writeErrorsReply(n int32, errs ...bson.D) bson.D {
	arr := make(bson.A, len(errs))
	for i, e := range errs {
		arr[i] = e
	}
	return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: n}, {Key: "writeErrors", Value: arr}}
}

// rejectedWriteReply is the reply of a write command that wrote `written` documents and rejected
// the document at index with msg.
func rejectedWriteReply(written, index int32, msg string) bson.D {
	return bson.D{
		{Key: "ok", Value: 1},
		{Key: "n", Value: written},
		{Key: "writeErrors", Value: bson.A{bson.D{
			{Key: "index", Value: index},
			{Key: "code", Value: int32(2)},
			{Key: "errmsg", Value: msg},
		}}},
	}
}

func changeStreamOpenResp(dbName string) bson.D {
	return bson.D{{Key: "ok", Value: 1}, {Key: "cursor", Value: bson.D{
		{Key: "id", Value: int64(1)},
		{Key: "ns", Value: dbName + ".$cmd"},
		{Key: "firstBatch", Value: bson.A{}},
		{Key: "postBatchResumeToken", Value: bson.D{{Key: "_data", Value: "826500000000000000000001"}}},
	}}}
}

type poolCounts struct {
	SrcOpened, SrcSucceeded, DstOpened, DstSucceeded int64
}

func seedPoolStats(incStats *IncrementalStatsManager, p poolCounts) {
	incStats.sourcePool.opened.Store(p.SrcOpened)
	incStats.sourcePool.succeeded.Store(p.SrcSucceeded)
	incStats.targetPool.opened.Store(p.DstOpened)
	incStats.targetPool.succeeded.Store(p.DstSucceeded)
}

func poolStatsSnapshot(incStats *IncrementalStatsManager) poolCounts {
	return poolCounts{
		SrcOpened:    incStats.sourcePool.opened.Load(),
		SrcSucceeded: incStats.sourcePool.succeeded.Load(),
		DstOpened:    incStats.targetPool.opened.Load(),
		DstSucceeded: incStats.targetPool.succeeded.Load(),
	}
}

func inFlightBackfillDocs(c telemetry.BackfillCounters) int64 {
	return c.DocsRead - (c.DocsApplied + c.DocsFailed + c.DuplicatesSkipped + c.DocsDiscarded)
}

type testReplicatorHarness struct {
	workDir    string
	resumePath string
	initPath   string
	logBuf     *syncLogBuffer
	incStats   *IncrementalStatsManager
	bfStats    *BackfillStatsManager
	migrator   *Migrator
	repl       *ClientLevelReplicator
	srcDB      *db.MongoDB
	dstDB      *db.MongoDB
	pair       config.DatabasePair
	cdcReady   chan struct{}
	readyOnce  sync.Once
}

type replHarnessOpts struct {
	indexOnly      bool
	syncAllIndexes bool
	dryRun         bool
	partitions     int // <= 0 defaults to 1
	seedPool       poolCounts
	srcHandler     func(*testReplicatorHarness) opMsgHandler
	dstHandler     opMsgHandler
}

func newTestReplicatorHarness(t *testing.T, opts replHarnessOpts) *testReplicatorHarness {
	t.Helper()
	tmpDir := t.TempDir()
	log, logBuf := newBufferedLogger()
	incStats := NewIncrementalStatsManager(log, time.Hour, false)
	if opts.seedPool != (poolCounts{}) {
		seedPoolStats(incStats, opts.seedPool)
	}
	bfStats := NewBackfillStatsManager(log, 5*time.Millisecond, incStats)

	h := &testReplicatorHarness{
		workDir:    tmpDir,
		resumePath: filepath.Join(tmpDir, "resumeToken-global.json"),
		initPath:   filepath.Join(tmpDir, "initialMigrationState-global.json"),
		logBuf:     logBuf,
		incStats:   incStats,
		bfStats:    bfStats,
		pair: config.DatabasePair{
			Source: config.SourceConfig{Database: "src"},
			Target: config.TargetConfig{
				Database:       "dst",
				IndexOnly:      opts.indexOnly,
				SyncAllIndexes: opts.syncAllIndexes,
			},
		},
		cdcReady: make(chan struct{}),
	}

	srcHandler := func(ctx context.Context, cmdName string, _ bson.Raw, _ int) bson.D {
		switch cmdName {
		case "aggregate":
			return changeStreamOpenResp("src")
		case "getMore":
			h.signalCDCReady()
			<-ctx.Done()
			return nil
		default:
			return bson.D{{Key: "ok", Value: 1}}
		}
	}
	if opts.srcHandler != nil {
		srcHandler = opts.srcHandler(h)
	}

	srcDB, dstDB := newMockDBPair(t, srcHandler, opts.dstHandler)
	h.srcDB = srcDB
	h.dstDB = dstDB
	cfg := newBaseTestConfig(0)
	cfg.DatabasePairs = []config.DatabasePair{h.pair}
	cfg.IncrementalStreamPartitions = max(1, opts.partitions)
	h.migrator = NewMigrator(cfg, log)
	h.migrator.CheckpointDir = tmpDir
	h.migrator.DryRun = opts.dryRun

	h.repl = NewClientLevelReplicator(srcDB, dstDB, cfg, log)
	h.repl.DryRun = opts.dryRun
	h.repl.SetIncrementalStatsManager(incStats)
	h.repl.SetBackfillStatsManager(bfStats)
	h.repl.AddCollection("src", "dst", config.CollectionConfig{SourceCollection: "items", TargetCollection: "items"})
	return h
}

func (h *testReplicatorHarness) signalCDCReady() { h.readyOnce.Do(func() { close(h.cdcReady) }) }

func (h *testReplicatorHarness) resumeTok(withTok bool) any {
	if withTok {
		return bson.M{"_data": "tok"}
	}
	return nil
}

func (h *testReplicatorHarness) waitCDCReady(t *testing.T, errCh <-chan error) {
	t.Helper()
	select {
	case <-h.cdcReady:
	case err := <-errCh:
		t.Fatalf("StartReplication exited before CDC started: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for CDC stream")
	}
}

func newTestEventDistributor(t *testing.T, ctx context.Context, log *logger.Logger, targetDB *db.MongoDB, cfg *config.Config, sm *IncrementalStatsManager, sources ...changeStreamSource) *EventDistributor {
	t.Helper()
	if log == nil {
		log = newDiscardLogger()
	}
	if cfg == nil {
		cfg = newBaseTestConfig(0)
	}
	workerCount := max(1, cfg.IncrementalWorkerCount)
	batchSize := max(1, cfg.IncrementalWriteBatchSize)
	saveThreshold := max(1, cfg.SaveThreshold)
	d := NewEventDistributor(
		ctx, nil, targetDB, nil, make([]*mongo.ChangeStream, len(sources)), log,
		filepath.Join(t.TempDir(), "resumeToken.json"),
		5*time.Minute, saveThreshold, workerCount, batchSize, false, 5*time.Minute,
		cfg, nil, sm, false,
	)
	d.streamSources = sources
	return d
}

func newTestSplitReader(
	t *testing.T,
	collName string,
	writeBatchSize, batchChanBuf int,
	stats *BackfillStatsManager,
	openCursor func(context.Context, bson.D) (splitCursor, error),
) (*BackfillSplitReader, string) {
	t.Helper()
	tmpDir := t.TempDir()
	cp := buildFreshPartitionCheckpoint("test_db", collName, 0, 1, 1, bson.D{}, []BSONType{BSONTypeString})
	reader := NewBackfillSplitReader(BackfillSplitReaderConfig{
		DBName: "test_db", CollectionName: collName, CheckpointDir: tmpDir,
		Partitions: []bson.D{{}}, Checkpoints: []*PartitionCheckpoint{cp},
		WriteBatchSize: writeBatchSize, BatchChan: make(chan BackfillBatchItem, batchChanBuf),
		Stats: stats, Log: newDiscardLogger(),
	})
	reader.openCursor = openCursor
	return reader, tmpDir
}

func mustReadResumeTokenFile(t *testing.T, filePath string) ResumeToken {
	t.Helper()
	data, err := os.ReadFile(filePath)
	if err != nil {
		t.Fatalf("failed to read resume token file %s: %v", filePath, err)
	}
	var rt ResumeToken
	if err := json.Unmarshal(data, &rt); err != nil {
		t.Fatalf("failed to unmarshal resume token file %s: %v", filePath, err)
	}
	return rt
}

func mustWriteResumeTokenFile(t *testing.T, filePath string, rt ResumeToken) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(filePath), 0755); err != nil {
		t.Fatalf("failed to create resume token dir for %s: %v", filePath, err)
	}
	data, err := json.MarshalIndent(rt, "", "  ")
	if err != nil {
		t.Fatalf("failed to marshal resume token for %s: %v", filePath, err)
	}
	if err := os.WriteFile(filePath, data, 0644); err != nil {
		t.Fatalf("failed to write resume token file %s: %v", filePath, err)
	}
}

func snapshotDirBytes(t *testing.T, dir string) map[string][]byte {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("os.ReadDir(%q) failed: %v", dir, err)
	}
	files := make(map[string][]byte, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			t.Fatalf("unexpected subdirectory %q in %q", entry.Name(), dir)
		}
		data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			t.Fatalf("os.ReadFile(%q) failed: %v", filepath.Join(dir, entry.Name()), err)
		}
		files[entry.Name()] = data
	}
	return files
}

func assertDirUnchanged(t *testing.T, dir string, want map[string][]byte) {
	t.Helper()
	got := snapshotDirBytes(t, dir)
	gotNames := slices.Sorted(maps.Keys(got))
	wantNames := slices.Sorted(maps.Keys(want))
	if !slices.Equal(gotNames, wantNames) {
		t.Fatalf("directory %q files changed: got %v, want %v", dir, gotNames, wantNames)
	}
	for _, name := range wantNames {
		if !bytes.Equal(got[name], want[name]) {
			t.Fatalf("file %q in %q was modified:\n got: %s\nwant: %s", name, dir, got[name], want[name])
		}
	}
}

func waitSignal(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case <-ch:
	case <-timer.C:
		t.Fatalf("timed out waiting for %s", what)
	}
}

func waitErr(t *testing.T, ch <-chan error, what string) error {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case err := <-ch:
		return err
	case <-timer.C:
		t.Fatalf("timed out waiting for %s", what)
		return nil
	}
}

type testGate struct {
	entered     chan struct{}
	releaseCh   chan struct{}
	enterOnce   sync.Once
	releaseOnce sync.Once
}

func newTestGate(t *testing.T) *testGate {
	t.Helper()
	g := &testGate{
		entered:   make(chan struct{}),
		releaseCh: make(chan struct{}),
	}
	t.Cleanup(g.release)
	return g
}

func (g *testGate) enter() {
	g.enterOnce.Do(func() { close(g.entered) })
	<-g.releaseCh
}

func (g *testGate) waitEntered(t *testing.T) {
	t.Helper()
	waitSignal(t, g.entered, "gate entry")
}

func (g *testGate) release() {
	g.releaseOnce.Do(func() { close(g.releaseCh) })
}

func mustWriteFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("os.WriteFile(%q) failed: %v", path, err)
	}
}

func mustSavePartitionCheckpoint(t *testing.T, path string, cp *PartitionCheckpoint) {
	t.Helper()
	if err := SavePartitionCheckpoint(path, cp); err != nil {
		t.Fatalf("SavePartitionCheckpoint(%q) failed: %v", path, err)
	}
}

func mustWriteDLQRecords(t *testing.T, path string, withHeader bool, records ...DLQRecord) {
	t.Helper()
	var buf bytes.Buffer
	if withHeader {
		fmt.Fprintf(&buf, "{\"dlqVersion\":%q}\n", DLQVersion)
	}
	for i, rec := range records {
		line, err := bson.MarshalExtJSON(rec, false, false)
		if err != nil {
			t.Fatalf("bson.MarshalExtJSON(record[%d]) failed: %v", i, err)
		}
		buf.Write(line)
		buf.WriteByte('\n')
	}
	mustWriteFile(t, path, buf.Bytes())
}

func mustNewDLQWriter(t *testing.T, path string, log *logger.Logger) *DLQWriter {
	t.Helper()
	w, err := NewDLQWriter(path, log)
	if err != nil {
		t.Fatalf("NewDLQWriter(%q) failed: %v", path, err)
	}
	t.Cleanup(w.Close)
	return w
}

func mustSeedDLQFailed(t *testing.T, path, db, coll, phase, opType string, ids ...any) {
	t.Helper()
	w := mustNewDLQWriter(t, path, newDiscardLogger())
	seedErr := errors.New("seed failure")
	for _, id := range ids {
		if err := w.WriteFailed(db, coll, id, seedErr, phase, opType, bson.M{"_id": id}, time.Time{}); err != nil {
			t.Fatalf("WriteFailed(%v) failed: %v", id, err)
		}
	}
	w.Close()
}
