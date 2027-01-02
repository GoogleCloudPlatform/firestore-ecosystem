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

package verify

import (
	"context"
	"fmt"
	"hash/fnv"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// BatchInIDComparator verifies Source documents against Target without requiring
// a custom `_id ASC` index on Target Firestore Enterprise: it streams full Source
// documents in batches for a slice and fetches matching Target documents via
// `{_id: {$in: [...]}}` lookups, comparing `_id` presence in this first phase.
type BatchInIDComparator struct {
	BatchSize     int
	SamplePercent int
	MaxMismatches int // Maximum mismatches before stopping early (0 means no limit)

	onMismatch func(int64) bool // optional shared tracker callback set by Verifier
}

// NewBatchInIDComparator creates a BatchInIDComparator with the given cursor/$in batch size
// and document sampling percentage (0..100; 100 = full compare, 0 = count-only).
func NewBatchInIDComparator(batchSize, samplePercent int) *BatchInIDComparator {
	if batchSize <= 0 {
		batchSize = 1000
	}
	if samplePercent < 0 || samplePercent > 100 {
		samplePercent = 100
	}
	return &BatchInIDComparator{
		BatchSize:     batchSize,
		SamplePercent: samplePercent,
	}
}

type idBatchLookupFn func(ctx context.Context, ids []any) (map[string]struct{}, error)

// CompareSlice streams full source documents matching filter, fetches matching full
// target documents via $in, and compares _id presence.
func (c *BatchInIDComparator) CompareSlice(
	ctx context.Context,
	srcColl *mongo.Collection,
	tgtColl *mongo.Collection,
	filter bson.D,
) SliceResult {
	batchSize := c.BatchSize
	if batchSize <= 0 {
		batchSize = 1000
	}

	srcFindOpts := options.Find().
		SetCollation(&options.Collation{Locale: "simple"}).
		SetBatchSize(int32(batchSize))

	srcCur, err := srcColl.Find(ctx, filter, srcFindOpts)
	if err != nil {
		return SliceResult{Err: fmt.Errorf("source query failed: %w", err)}
	}
	defer srcCur.Close(ctx)

	srcStream := &mongoIDStream{ctx: ctx, cur: srcCur, side: "source"}
	onMismatch := c.onMismatch
	if onMismatch == nil && c.MaxMismatches > 0 {
		var seen int64
		limit := int64(c.MaxMismatches)
		onMismatch = func(n int64) bool {
			seen += n
			return seen >= limit
		}
	}
	return compareBatchInIDStream(ctx, srcStream, batchSize, c.SamplePercent, onMismatch, func(ctx context.Context, ids []any) (map[string]struct{}, error) {
		return lookupTargetIDs(ctx, tgtColl, ids)
	})
}

func lookupTargetIDs(ctx context.Context, tgtColl *mongo.Collection, ids []any) (map[string]struct{}, error) {
	inFilter := bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: ids}}}}
	tgtOpts := options.Find().
		SetBatchSize(int32(len(ids)))
	tgtCur, err := tgtColl.Find(ctx, inFilter, tgtOpts)
	if err != nil {
		return nil, fmt.Errorf("target $in query failed: %w", err)
	}
	defer tgtCur.Close(ctx)

	found := make(map[string]struct{}, len(ids))
	for tgtCur.Next(ctx) {
		rawID, err := tgtCur.Current.LookupErr("_id")
		if err != nil {
			return nil, fmt.Errorf("target document missing _id field")
		}
		found[bsonIDKey(rawID)] = struct{}{}
	}
	if err := tgtCur.Err(); err != nil {
		return nil, fmt.Errorf("target cursor error: %w", err)
	}
	return found, nil
}

func shouldSampleID(idKey string, samplePercent int) bool {
	if samplePercent >= 100 {
		return true
	}
	if samplePercent <= 0 {
		return false
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(idKey))
	return h.Sum64()%100 < uint64(samplePercent)
}

func compareBatchInIDStream(
	ctx context.Context,
	src idStream,
	batchSize int,
	samplePercent int,
	onMismatch func(int64) bool,
	lookupTarget idBatchLookupFn,
) SliceResult {
	var out SliceResult
	batch := make([]idRecord, 0, batchSize)
	ids := make([]any, 0, batchSize)
	stopEarly := false

	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		found, err := lookupTarget(ctx, ids)
		if err != nil {
			return err
		}

		var matched, missing int64
		for _, rec := range batch {
			if _, ok := found[rec.IDKey]; ok {
				matched++
			} else {
				missing++
			}
		}
		out.TargetCount += matched
		out.Matched += matched
		out.Missing += missing

		batch = batch[:0]
		ids = ids[:0]

		if missing > 0 && onMismatch != nil && onMismatch(missing) {
			stopEarly = true
		}
		return nil
	}

	for {
		if stopEarly {
			break
		}
		if ctx.Err() != nil {
			out.Err = ctx.Err()
			return out
		}
		rec, ok, err := src.Next()
		if err != nil {
			out.Err = err
			return out
		}
		if !ok {
			break
		}
		out.SourceCount++
		if !shouldSampleID(rec.IDKey, samplePercent) {
			continue
		}
		batch = append(batch, rec)
		ids = append(ids, rec.ID)

		if len(batch) >= batchSize {
			if err := flush(); err != nil {
				out.Err = err
				return out
			}
		}
	}

	if !stopEarly {
		if err := flush(); err != nil {
			out.Err = err
		}
	}
	return out
}
