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
	"fmt"
	"sync"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

const backfillCursorCloseTimeout = 5 * time.Second

type splitCursor interface {
	Next(ctx context.Context) bool
	Decode(val any) error
	Err() error
	Close(ctx context.Context) error
	RawLen() int
}

type mongoSplitCursor struct {
	cursor *mongo.Cursor
}

func (c *mongoSplitCursor) Next(ctx context.Context) bool   { return c.cursor.Next(ctx) }
func (c *mongoSplitCursor) Decode(val any) error            { return c.cursor.Decode(val) }
func (c *mongoSplitCursor) Err() error                      { return c.cursor.Err() }
func (c *mongoSplitCursor) Close(ctx context.Context) error { return c.cursor.Close(ctx) }
func (c *mongoSplitCursor) RawLen() int                     { return len(c.cursor.Current) }

// BackfillSplitReaderConfig holds the collection-scoped inputs and channels shared across
// all work-stealing reader goroutines for a single parallel backfill.
type BackfillSplitReaderConfig struct {
	SourceCollection   *mongo.Collection
	DBName             string
	CollectionName     string
	CheckpointDir      string
	Partitions         []bson.D
	Checkpoints        []*PartitionCheckpoint
	SplitQueue         <-chan int
	NumReaders         int
	ReadBatchSize      int
	WriteBatchSize     int
	CheckpointInterval time.Duration
	SaveThreshold      int
	BatchChan          chan<- BackfillBatchItem
	OnError            func(error)
	Stats              *BackfillStatsManager
	Log                *logger.Logger
}

// BackfillSplitReader drains a work-stealing split queue across concurrent MongoDB
// cursors, batching documents and coordinating per-split checkpoint state with shared writers.
type BackfillSplitReader struct {
	cfg        BackfillSplitReaderConfig
	openCursor func(ctx context.Context, filter bson.D) (splitCursor, error)
}

// NewBackfillSplitReader creates a BackfillSplitReader backed by cfg.SourceCollection.
func NewBackfillSplitReader(cfg BackfillSplitReaderConfig) *BackfillSplitReader {
	if cfg.NumReaders < 1 {
		cfg.NumReaders = 1
	}
	if cfg.WriteBatchSize <= 0 {
		cfg.WriteBatchSize = 1
	}
	r := &BackfillSplitReader{cfg: cfg}
	r.openCursor = func(ctx context.Context, filter bson.D) (splitCursor, error) {
		findOpts := options.Find().
			SetSort(bson.D{{Key: "_id", Value: 1}}).
			SetCollation(simpleIDCollation()).
			SetBatchSize(int32(cfg.ReadBatchSize)).
			SetNoCursorTimeout(true)
		cursor, err := cfg.SourceCollection.Find(ctx, filter, findOpts)
		if err != nil {
			return nil, err
		}
		return &mongoSplitCursor{cursor: cursor}, nil
	}
	return r
}

// Run spawns cfg.NumReaders concurrent work-stealing goroutines that drain cfg.SplitQueue
// and stream batches into cfg.BatchChan until the queue is exhausted, ctx is cancelled,
// or a reader encounters an error (reported via cfg.OnError).
func (r *BackfillSplitReader) Run(ctx context.Context) {
	if r.cfg.SplitQueue == nil {
		return
	}
	var wg sync.WaitGroup
	for i := 0; i < r.cfg.NumReaders; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for partitionIndex := range r.cfg.SplitQueue {
				if ctx.Err() != nil {
					return
				}
				if err := r.ReadSplit(ctx, partitionIndex); err != nil {
					if r.cfg.OnError != nil {
						r.cfg.OnError(err)
					}
					return
				}
			}
		}()
	}
	wg.Wait()
}

// ReadSplit streams documents matching cfg.Partitions[partitionIndex] into cfg.BatchChan
// and releases the reader reference on its splitExecutionState upon exit.
func (r *BackfillSplitReader) ReadSplit(ctx context.Context, partitionIndex int) error {
	totalSplits := len(r.cfg.Partitions)
	if partitionIndex < 0 || partitionIndex >= totalSplits || partitionIndex >= len(r.cfg.Checkpoints) {
		return fmt.Errorf("partition index %d out of range (partitions=%d, checkpoints=%d)", partitionIndex, totalSplits, len(r.cfg.Checkpoints))
	}
	filter := r.cfg.Partitions[partitionIndex]
	checkpoint := r.cfg.Checkpoints[partitionIndex]
	checkpointPath := GetPartitionCheckpointPath(r.cfg.CheckpointDir, r.cfg.DBName, r.cfg.CollectionName, partitionIndex, totalSplits)

	splitCtx, cancelSplit := context.WithCancel(ctx)
	tracker := NewBackfillPartitionTracker(r.cfg.Log, checkpoint, checkpointPath, r.cfg.CheckpointInterval, r.cfg.SaveThreshold)

	if IsFilterSkipped(filter) {
		tracker.MarkCompleted()
		tracker.Close()
		cancelSplit()
		return nil
	}

	tracker.Start(splitCtx)
	state := newSplitExecutionState(partitionIndex, tracker, cancelSplit, r.cfg.Log)
	if r.cfg.Log != nil {
		r.cfg.Log.Debugf("Starting split %d/%d with filter: %v", partitionIndex+1, totalSplits, filter)
	}

	cursor, err := r.openCursor(ctx, filter)
	if err != nil {
		state.release(err, true)
		return fmt.Errorf("failed to create cursor for split %d: %w", partitionIndex, err)
	}
	// Always close noCursorTimeout cursors using a bounded background context so
	// killCursors still reaches MongoDB even when ctx is cancelled (for example, Ctrl+C).
	defer func() {
		closeCtx, cancelClose := context.WithTimeout(context.Background(), backfillCursorCloseTimeout)
		defer cancelClose()
		_ = cursor.Close(closeCtx)
	}()

	var batch []any
	for {
		readStart := time.Now()
		if !cursor.Next(ctx) {
			break
		}
		var doc bson.D
		if err := cursor.Decode(&doc); err != nil {
			if len(batch) > 0 && r.cfg.Stats != nil {
				r.cfg.Stats.RecordDiscarded(int64(len(batch)))
			}
			state.release(err, true)
			return fmt.Errorf("failed to decode document in split %d: %w", partitionIndex, err)
		}
		if r.cfg.Stats != nil {
			r.cfg.Stats.RecordRead(time.Since(readStart), cursor.RawLen())
		}

		batch = append(batch, doc)
		if len(batch) >= r.cfg.WriteBatchSize {
			if !r.enqueueBatch(ctx, batch, state) {
				state.release(ctx.Err(), true) // reader ref
				return nil
			}
			batch = nil
		}
	}

	if cursorErr := cursor.Err(); cursorErr != nil {
		if len(batch) > 0 && r.cfg.Stats != nil {
			r.cfg.Stats.RecordDiscarded(int64(len(batch)))
		}
		state.release(cursorErr, true)
		return fmt.Errorf("cursor error in split %d: %w", partitionIndex, cursorErr)
	}

	if len(batch) > 0 {
		if !r.enqueueBatch(ctx, batch, state) {
			state.release(ctx.Err(), true) // reader ref
			return nil
		}
	}

	state.release(ctx.Err(), false)
	return nil
}

func (r *BackfillSplitReader) enqueueBatch(ctx context.Context, batch []any, state *splitExecutionState) bool {
	seq := state.tracker.RegisterBatch(batch)
	state.retainBatch()
	item := BackfillBatchItem{batch: batch, seq: seq, splitState: state}
	sendStart := time.Now()
	select {
	case r.cfg.BatchChan <- item:
		if r.cfg.Stats != nil {
			r.cfg.Stats.RecordIngestQueueStall(time.Since(sendStart))
		}
		return true
	case <-ctx.Done():
		if r.cfg.Stats != nil {
			r.cfg.Stats.RecordDiscarded(int64(len(batch)))
		}
		state.release(ctx.Err(), true) // unsent batch ref
		return false
	}
}
