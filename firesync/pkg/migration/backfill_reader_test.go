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
	"errors"
	"fmt"
	"io"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"go.mongodb.org/mongo-driver/bson"
)

type fakeSplitCursor struct {
	docs        []bson.D
	idx         int
	decodeErrAt int
	decodeErr   error
	cursorErr   error
	nextDelay   time.Duration
	onNext      func(idx int)
	onExhausted func()

	mu            sync.Mutex
	closed        bool
	closeCtxErr   error
	closeDeadline bool
}

func (f *fakeSplitCursor) Next(ctx context.Context) bool {
	if f.nextDelay > 0 {
		select {
		case <-time.After(f.nextDelay):
		case <-ctx.Done():
			f.cursorErr = ctx.Err()
			return false
		}
	}
	if ctx.Err() != nil {
		f.cursorErr = ctx.Err()
		return false
	}
	if f.idx >= len(f.docs) {
		if f.onExhausted != nil {
			f.onExhausted()
		}
		return false
	}
	if f.onNext != nil {
		f.onNext(f.idx)
	}
	f.idx++
	return true
}

func (f *fakeSplitCursor) Decode(val any) error {
	cur := f.idx - 1
	if f.decodeErr != nil && cur == f.decodeErrAt {
		return f.decodeErr
	}
	dst, ok := val.(*bson.D)
	if !ok {
		return fmt.Errorf("unexpected decode destination %T", val)
	}
	*dst = f.docs[cur]
	return nil
}

func (f *fakeSplitCursor) Err() error { return f.cursorErr }

func (f *fakeSplitCursor) Close(ctx context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	f.closeCtxErr = ctx.Err()
	_, f.closeDeadline = ctx.Deadline()
	return nil
}

func (f *fakeSplitCursor) RawLen() int { return 64 }

func TestBackfillSplitReader_ReadSplit_BatchesAndFetchLatency(t *testing.T) {
	tmpDir := t.TempDir()
	silentLog := logger.New()
	silentLog.SetOutput(io.Discard)

	docs := []bson.D{
		{{Key: "_id", Value: "doc_0"}},
		{{Key: "_id", Value: "doc_1"}},
		{{Key: "_id", Value: "doc_2"}},
		{{Key: "_id", Value: "doc_3"}},
		{{Key: "_id", Value: "doc_4"}},
	}
	cur := &fakeSplitCursor{docs: docs, nextDelay: 5 * time.Millisecond}
	stats := NewBackfillStatsManager(silentLog, time.Hour, nil)
	cp := buildFreshPartitionCheckpoint("test_db", "items", 0, 1, 1, bson.D{}, []BSONType{BSONTypeString})
	batchChan := make(chan BackfillBatchItem, 8)

	reader := NewBackfillSplitReader(BackfillSplitReaderConfig{
		DBName:             "test_db",
		CollectionName:     "items",
		CheckpointDir:      tmpDir,
		Partitions:         []bson.D{{}},
		Checkpoints:        []*PartitionCheckpoint{cp},
		WriteBatchSize:     2,
		CheckpointInterval: time.Minute,
		SaveThreshold:      10,
		BatchChan:          batchChan,
		Stats:              stats,
		Log:                silentLog,
	})
	reader.openCursor = func(_ context.Context, _ bson.D) (splitCursor, error) {
		return cur, nil
	}

	if err := reader.ReadSplit(t.Context(), 0); err != nil {
		t.Fatalf("ReadSplit() error = %v, want nil", err)
	}
	close(batchChan)

	var sizes []int
	for item := range batchChan {
		sizes = append(sizes, len(item.batch))
		item.splitState.tracker.AckBatch(item.seq, int64(len(item.batch)))
		item.splitState.release(nil, false)
	}
	wantSizes := []int{2, 2, 1}
	if len(sizes) != len(wantSizes) {
		t.Fatalf("batch count = %d (%v), want %v", len(sizes), sizes, wantSizes)
	}
	for i := range wantSizes {
		if sizes[i] != wantSizes[i] {
			t.Errorf("batch[%d] size = %d, want %d", i, sizes[i], wantSizes[i])
		}
	}

	// Read latency must include the 5ms Next() fetch delay, not just Decode().
	readCount := stats.readCount.Load()
	totalLatency := time.Duration(stats.totalReadLatencyNs.Load())
	if readCount != int64(len(docs)) {
		t.Errorf("recorded read count = %d, want %d", readCount, len(docs))
	}
	if avgLatency := totalLatency / time.Duration(max(int64(1), readCount)); avgLatency < 4*time.Millisecond {
		t.Errorf("avg read latency = %v, want >= 4ms (must measure cursor.Next fetch latency)", avgLatency)
	}

	if !cur.closed || cur.closeCtxErr != nil || !cur.closeDeadline {
		t.Errorf("cursor close state = (closed=%v, ctxErr=%v, hasDeadline=%v), want (true, nil, true)", cur.closed, cur.closeCtxErr, cur.closeDeadline)
	}

	loaded, err := LoadPartitionCheckpoint(GetPartitionCheckpointPath(tmpDir, "test_db", "items", 0, 1))
	if err != nil || loaded == nil {
		t.Fatalf("LoadPartitionCheckpoint() = (%v, %v), want checkpoint", loaded, err)
	}
	if !loaded.IsCompleted() || loaded.TypeProgress[BSONTypeString].SavedLastID != "doc_4" {
		t.Errorf("checkpoint = (completed=%v, lastID=%v), want (true, doc_4)", loaded.IsCompleted(), loaded.TypeProgress[BSONTypeString].SavedLastID)
	}
}

func TestBackfillSplitReader_ReadSplit_SkippedFilterMarksCompleted(t *testing.T) {
	tmpDir := t.TempDir()
	silentLog := logger.New()
	silentLog.SetOutput(io.Discard)

	skippedFilter := bson.D{{Key: "_id", Value: bson.D{{Key: "$exists", Value: false}}}}
	cp0 := buildFreshPartitionCheckpoint("test_db", "skipped", 0, 2, 2, bson.D{}, []BSONType{BSONTypeString})
	cp1 := buildFreshPartitionCheckpoint("test_db", "skipped", 1, 2, 2, bson.D{}, []BSONType{BSONTypeString})

	opened := false
	reader := NewBackfillSplitReader(BackfillSplitReaderConfig{
		DBName:         "test_db",
		CollectionName: "skipped",
		CheckpointDir:  tmpDir,
		Partitions:     []bson.D{skippedFilter, {}},
		Checkpoints:    []*PartitionCheckpoint{cp0, cp1},
		WriteBatchSize: 2,
		BatchChan:      make(chan BackfillBatchItem, 1),
		Log:            silentLog,
	})
	reader.openCursor = func(_ context.Context, _ bson.D) (splitCursor, error) {
		opened = true
		return nil, errors.New("should not open cursor for skipped filter")
	}

	if err := reader.ReadSplit(t.Context(), 0); err != nil {
		t.Fatalf("ReadSplit(skipped) error = %v, want nil", err)
	}
	if opened {
		t.Error("openCursor was called for a skipped split filter")
	}
	loaded, err := LoadPartitionCheckpoint(GetPartitionCheckpointPath(tmpDir, "test_db", "skipped", 0, 2))
	if err != nil || loaded == nil || !loaded.IsCompleted() {
		t.Fatalf("skipped split checkpoint = (%+v, err=%v), want Completed=true", loaded, err)
	}
}

func TestBackfillSplitReader_ReadSplit_ClosesCursorWithUncanceledContextOnCancel(t *testing.T) {
	tmpDir := t.TempDir()
	silentLog := logger.New()
	silentLog.SetOutput(io.Discard)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	docs := []bson.D{
		{{Key: "_id", Value: "doc_0"}},
		{{Key: "_id", Value: "doc_1"}},
	}
	cur := &fakeSplitCursor{docs: docs}
	stats := NewBackfillStatsManager(silentLog, time.Hour, nil)
	cp := buildFreshPartitionCheckpoint("test_db", "cancel_close", 0, 1, 1, bson.D{}, []BSONType{BSONTypeString})
	// Unbuffered batchChan with no receiver: enqueueBatch blocks until ctx cancels.
	batchChan := make(chan BackfillBatchItem)

	reader := NewBackfillSplitReader(BackfillSplitReaderConfig{
		DBName:         "test_db",
		CollectionName: "cancel_close",
		CheckpointDir:  tmpDir,
		Partitions:     []bson.D{{}},
		Checkpoints:    []*PartitionCheckpoint{cp},
		WriteBatchSize: 2,
		BatchChan:      batchChan,
		Stats:          stats,
		Log:            silentLog,
	})
	reader.openCursor = func(_ context.Context, _ bson.D) (splitCursor, error) {
		return cur, nil
	}

	go func() {
		deadline := time.Now().Add(5 * time.Second)
		for stats.TelemetryCounters().DocsRead < int64(len(docs)) && ctx.Err() == nil && time.Now().Before(deadline) {
			runtime.Gosched()
		}
		cancel()
	}()

	if err := reader.ReadSplit(ctx, 0); err != nil {
		t.Fatalf("ReadSplit(blocked enqueue canceled) error = %v, want nil", err)
	}

	c := stats.TelemetryCounters()
	if c.DocsRead <= 0 {
		t.Fatalf("DocsRead = %d, want > 0", c.DocsRead)
	}
	if c.DocsDiscarded != c.DocsRead {
		t.Errorf("DocsDiscarded = %d, want %d (== DocsRead)", c.DocsDiscarded, c.DocsRead)
	}
	if inFlight := inFlightBackfillDocs(c); inFlight != 0 {
		t.Errorf("in_flight_docs = %d, want 0 (counters=%+v)", inFlight, c)
	}

	// Cursor must still be closed with an uncanceled bounded context so killCursors succeeds.
	if !cur.closed {
		t.Fatal("expected cursor.Close to be called on cancellation")
	}
	if cur.closeCtxErr != nil {
		t.Errorf("cursor.Close received canceled context (%v), want fresh background context", cur.closeCtxErr)
	}
	if !cur.closeDeadline {
		t.Error("cursor.Close context missing timeout deadline")
	}

	loaded, err := LoadPartitionCheckpoint(GetPartitionCheckpointPath(tmpDir, "test_db", "cancel_close", 0, 1))
	if err != nil || loaded == nil {
		t.Fatalf("LoadPartitionCheckpoint() = (%v, %v), want checkpoint", loaded, err)
	}
	if loaded.IsCompleted() {
		t.Error("canceled split must not be marked Completed")
	}
}

func TestBackfillSplitReader_ReadSplit_DiscardsBlockedFinalPartialBatchOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	docs := []bson.D{
		{{Key: "_id", Value: "doc_0"}},
		{{Key: "_id", Value: "doc_1"}},
	}
	var exhausted atomic.Bool
	cur := &fakeSplitCursor{
		docs:        docs,
		onExhausted: func() { exhausted.Store(true) },
	}
	stats := NewBackfillStatsManager(newDiscardLogger(), time.Hour, nil)
	// WriteBatchSize > len(docs) leaves a final partial batch after cursor exhaustion;
	// batchChanBuf=0 with no receiver blocks final enqueueBatch until ctx cancels.
	reader, tmpDir := newTestSplitReader(t, "final_partial_cancel", 3, 0, stats, func(context.Context, bson.D) (splitCursor, error) {
		return cur, nil
	})

	go func() {
		pollCondition(5*time.Second, func() bool {
			return ctx.Err() != nil || (exhausted.Load() && stats.TelemetryCounters().DocsRead == int64(len(docs)))
		})
		cancel()
	}()

	if err := reader.ReadSplit(ctx, 0); err != nil {
		t.Fatalf("ReadSplit(blocked final partial batch cancel) error = %v, want nil", err)
	}
	c := stats.TelemetryCounters()
	if c.DocsRead != int64(len(docs)) || c.DocsDiscarded != c.DocsRead || inFlightBackfillDocs(c) != 0 {
		t.Errorf("counters = %+v, want DocsRead=%d DocsDiscarded=%d inFlight=0", c, len(docs), len(docs))
	}
	if !cur.closed {
		t.Error("expected cursor.Close to be called")
	}
	loaded, err := LoadPartitionCheckpoint(GetPartitionCheckpointPath(tmpDir, "test_db", "final_partial_cancel", 0, 1))
	if err != nil || loaded == nil {
		t.Fatalf("LoadPartitionCheckpoint() = (%v, %v), want checkpoint", loaded, err)
	}
	if loaded.IsCompleted() {
		t.Error("canceled split must not be marked Completed")
	}
}

func TestBackfillSplitReader_ReadSplit_ErrorPaths(t *testing.T) {
	silentLog := logger.New()
	silentLog.SetOutput(io.Discard)

	t.Run("OpenError", func(t *testing.T) {
		tmpDir := t.TempDir()
		wantErr := errors.New("connection refused")
		cp := buildFreshPartitionCheckpoint("test_db", "open_err", 0, 1, 1, bson.D{}, []BSONType{BSONTypeString})
		reader := NewBackfillSplitReader(BackfillSplitReaderConfig{
			DBName:         "test_db",
			CollectionName: "open_err",
			CheckpointDir:  tmpDir,
			Partitions:     []bson.D{{}},
			Checkpoints:    []*PartitionCheckpoint{cp},
			WriteBatchSize: 2,
			BatchChan:      make(chan BackfillBatchItem, 1),
			Log:            silentLog,
		})
		reader.openCursor = func(_ context.Context, _ bson.D) (splitCursor, error) {
			return nil, wantErr
		}

		err := reader.ReadSplit(t.Context(), 0)
		if !errors.Is(err, wantErr) {
			t.Fatalf("ReadSplit(openErr) = %v, want %v", err, wantErr)
		}
		loaded, _ := LoadPartitionCheckpoint(GetPartitionCheckpointPath(tmpDir, "test_db", "open_err", 0, 1))
		if loaded != nil && loaded.IsCompleted() {
			t.Error("open-error split must not be marked Completed")
		}
	})

	t.Run("DecodeError", func(t *testing.T) {
		tmpDir := t.TempDir()
		wantErr := errors.New("corrupt bson")
		cur := &fakeSplitCursor{
			docs:        []bson.D{{{Key: "_id", Value: "a"}}, {{Key: "_id", Value: "b"}}},
			decodeErrAt: 1,
			decodeErr:   wantErr,
		}
		stats := NewBackfillStatsManager(newDiscardLogger(), time.Hour, nil)
		cp := buildFreshPartitionCheckpoint("test_db", "decode_err", 0, 1, 1, bson.D{}, []BSONType{BSONTypeString})
		reader := NewBackfillSplitReader(BackfillSplitReaderConfig{
			DBName:         "test_db",
			CollectionName: "decode_err",
			CheckpointDir:  tmpDir,
			Partitions:     []bson.D{{}},
			Checkpoints:    []*PartitionCheckpoint{cp},
			WriteBatchSize: 3,
			BatchChan:      make(chan BackfillBatchItem, 1),
			Stats:          stats,
			Log:            silentLog,
		})
		reader.openCursor = func(_ context.Context, _ bson.D) (splitCursor, error) {
			return cur, nil
		}

		err := reader.ReadSplit(t.Context(), 0)
		if !errors.Is(err, wantErr) {
			t.Fatalf("ReadSplit(decodeErr) = %v, want %v", err, wantErr)
		}
		c := stats.TelemetryCounters()
		if c.DocsRead != 1 || c.DocsDiscarded != 1 || inFlightBackfillDocs(c) != 0 {
			t.Errorf("counters = %+v, want DocsRead=1 DocsDiscarded=1 inFlight=0", c)
		}
		if !cur.closed {
			t.Error("expected cursor.Close on decode error")
		}
		loaded, _ := LoadPartitionCheckpoint(GetPartitionCheckpointPath(tmpDir, "test_db", "decode_err", 0, 1))
		if loaded != nil && loaded.IsCompleted() {
			t.Error("decode-error split must not be marked Completed")
		}
	})

	t.Run("CursorError", func(t *testing.T) {
		tmpDir := t.TempDir()
		wantErr := errors.New("cursor not found")
		cur := &fakeSplitCursor{
			docs:      []bson.D{{{Key: "_id", Value: "a"}}},
			cursorErr: wantErr,
		}
		stats := NewBackfillStatsManager(newDiscardLogger(), time.Hour, nil)
		cp := buildFreshPartitionCheckpoint("test_db", "cursor_err", 0, 1, 1, bson.D{}, []BSONType{BSONTypeString})
		reader := NewBackfillSplitReader(BackfillSplitReaderConfig{
			DBName:         "test_db",
			CollectionName: "cursor_err",
			CheckpointDir:  tmpDir,
			Partitions:     []bson.D{{}},
			Checkpoints:    []*PartitionCheckpoint{cp},
			WriteBatchSize: 2,
			BatchChan:      make(chan BackfillBatchItem, 1),
			Stats:          stats,
			Log:            silentLog,
		})
		reader.openCursor = func(_ context.Context, _ bson.D) (splitCursor, error) {
			return cur, nil
		}

		err := reader.ReadSplit(t.Context(), 0)
		if !errors.Is(err, wantErr) {
			t.Fatalf("ReadSplit(cursorErr) = %v, want %v", err, wantErr)
		}
		c := stats.TelemetryCounters()
		if c.DocsRead != 1 || c.DocsDiscarded != 1 || inFlightBackfillDocs(c) != 0 {
			t.Errorf("counters = %+v, want DocsRead=1 DocsDiscarded=1 inFlight=0", c)
		}
		if !cur.closed {
			t.Error("expected cursor.Close on cursor error")
		}
	})
}

func TestBackfillSplitReader_Run_WorkStealingAcrossReaders(t *testing.T) {
	tmpDir := t.TempDir()
	silentLog := logger.New()
	silentLog.SetOutput(io.Discard)

	const totalSplits = 6
	partitions := make([]bson.D, totalSplits)
	checkpoints := make([]*PartitionCheckpoint, totalSplits)
	splitQueue := make(chan int, totalSplits)
	for i := 0; i < totalSplits; i++ {
		partitions[i] = bson.D{{Key: "_id", Value: bson.D{{Key: "$type", Value: "string"}, {Key: "$gte", Value: fmt.Sprintf("s%d_", i)}}}}
		checkpoints[i] = buildFreshPartitionCheckpoint("test_db", "steal", i, totalSplits, totalSplits, partitions[i], nil)
		splitQueue <- i
	}
	close(splitQueue)

	batchChan := make(chan BackfillBatchItem, 16)
	var writerWg sync.WaitGroup
	var totalDocs atomic.Int64
	writerWg.Add(1)
	go func() {
		defer writerWg.Done()
		for item := range batchChan {
			totalDocs.Add(int64(len(item.batch)))
			item.splitState.tracker.AckBatch(item.seq, int64(len(item.batch)))
			item.splitState.release(nil, false)
		}
	}()

	var opened atomic.Int64
	var gotErr error
	reader := NewBackfillSplitReader(BackfillSplitReaderConfig{
		DBName:         "test_db",
		CollectionName: "steal",
		CheckpointDir:  tmpDir,
		Partitions:     partitions,
		Checkpoints:    checkpoints,
		SplitQueue:     splitQueue,
		NumReaders:     3,
		WriteBatchSize: 2,
		BatchChan:      batchChan,
		OnError: func(err error) {
			gotErr = err
		},
		Log: silentLog,
	})
	reader.openCursor = func(_ context.Context, _ bson.D) (splitCursor, error) {
		n := opened.Add(1)
		return &fakeSplitCursor{
			docs: []bson.D{
				{{Key: "_id", Value: fmt.Sprintf("doc_%d_a", n)}},
				{{Key: "_id", Value: fmt.Sprintf("doc_%d_b", n)}},
			},
		}, nil
	}

	reader.Run(t.Context())
	close(batchChan)
	writerWg.Wait()

	if gotErr != nil {
		t.Fatalf("Run() unexpected error: %v", gotErr)
	}
	if opened.Load() != totalSplits {
		t.Errorf("opened cursors = %d, want %d", opened.Load(), totalSplits)
	}
	if totalDocs.Load() != totalSplits*2 {
		t.Errorf("totalDocs = %d, want %d", totalDocs.Load(), totalSplits*2)
	}
	for i := 0; i < totalSplits; i++ {
		cp, err := LoadPartitionCheckpoint(GetPartitionCheckpointPath(tmpDir, "test_db", "steal", i, totalSplits))
		if err != nil || cp == nil || !cp.IsCompleted() {
			t.Errorf("split %d checkpoint = (%+v, err=%v), want Completed=true", i, cp, err)
		}
	}
}
