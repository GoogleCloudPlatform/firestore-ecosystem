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

// Package partition splits MongoDB collections into contiguous, type-isolated
// BSON _id range filters for parallel backfill reads.
package partition

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// Logger is the minimal formatted-logging contract accepted by CollectionPartitioner.
// Passing nil uses a silent no-op logger.
type Logger interface {
	Debugf(format string, args ...any)
	Infof(format string, args ...any)
	Warnf(format string, args ...any)
}

type noopLogger struct{}

func (noopLogger) Debugf(string, ...any) {}
func (noopLogger) Infof(string, ...any)  {}
func (noopLogger) Warnf(string, ...any)  {}

// CollectionPartitioner handles partitioning a collection into balanced range splits for parallel reads.
type CollectionPartitioner struct {
	sourceCollection    *mongo.Collection
	log                 Logger
	maxPartitions       int
	minDocsPerPartition int
	sampleSize          int
	idTypeForPartition  string
}

// NewCollectionPartitioner creates a new collection partitioner.
// A nil log defaults to a silent no-op logger. idTypeForPartition is retained
// only for debug logging and legacy config compatibility; partitioning always
// discovers active _id BSON types automatically.
func NewCollectionPartitioner(sourceCollection *mongo.Collection, log Logger, maxPartitions, minDocsPerPartition, sampleSize int, idTypeForPartition string) *CollectionPartitioner {
	if log == nil {
		log = noopLogger{}
	}
	return &CollectionPartitioner{
		sourceCollection:    sourceCollection,
		log:                 log,
		maxPartitions:       maxPartitions,
		minDocsPerPartition: minDocsPerPartition,
		sampleSize:          sampleSize,
		idTypeForPartition:  idTypeForPartition,
	}
}

// CalculatePartitionCount returns floor(totalCount / max(1, minDocsPerPartition))
// clamped to [1, max(1, maxPartitions)], returning 1 when totalCount < minDocsPerPartition.
func CalculatePartitionCount(totalCount int64, minDocsPerPartition, maxPartitions int) int {
	if minDocsPerPartition <= 0 {
		minDocsPerPartition = 1
	}
	if maxPartitions <= 0 {
		maxPartitions = 1
	}
	if totalCount < int64(minDocsPerPartition) {
		return 1
	}
	splits := totalCount / int64(minDocsPerPartition)
	if splits > int64(maxPartitions) {
		return maxPartitions
	}
	if splits < 1 {
		return 1
	}
	return int(splits)
}

func (p *CollectionPartitioner) logger() Logger {
	if p == nil || p.log == nil {
		return noopLogger{}
	}
	return p.log
}

// CalculatePartitionCount returns floor(count / max(1, p.minDocsPerPartition))
// clamped to [1, max(1, p.maxPartitions)], or 1 when p is nil.
func (p *CollectionPartitioner) CalculatePartitionCount(count int64) int {
	if p == nil {
		return 1
	}
	return CalculatePartitionCount(count, p.minDocsPerPartition, p.maxPartitions)
}

// SimpleIDCollation enforces MongoDB's simple binary comparator so _id probes,
// sorts, and range scans always use the _id_ index and match bsonutil.Compare
// byte order even on collections configured with a custom default collation.
func SimpleIDCollation() *options.Collation {
	return &options.Collation{Locale: "simple"}
}

// Partition splits a MongoDB collection into contiguous, skew-resistant BSON _id
// range filters across 5 stages:
//
//   - Stage 1. - Collection sizing & split budget: Estimate document count from
//     collection metadata and compute the target split count.
//   - Stage 2. - Endpoint & _id type discovery: Seek the _id_ index for exact
//     [minKey, maxKey] bounds per active BSON type, falling back to a single
//     unpartitioned scan if unlisted or NaN _id values exist.
//   - Stage 3. - Random _id sampling & per-type split allocation: Run one
//     collection-level $sample and divide the split budget proportionally by
//     each type's sampled document volume.
//   - Stage 4. - ObjectId gap probing: Bisect wide ObjectId sample gaps using up
//     to 64 O(1) midpoint index seeks so dense append bursts are not stranded in
//     one tail split.
//   - Stage 5. - Canonical BSON sorting & $type-scoped filter emission: Sort and
//     deduplicate cut-points in MongoDB B-tree order and emit half-open
//     [$gte, $lt) $type range filters (with contiguous interpolation fallbacks).
func (p *CollectionPartitioner) Partition(ctx context.Context) ([]bson.D, error) {
	if p == nil || p.sourceCollection == nil {
		return nil, errors.New("source collection cannot be nil")
	}

	// Stage 1. - Estimate collection size from metadata and calculate target split budget.
	estimatedCount, partitionCount, err := p.estimateSplitBudget(ctx)
	if err != nil {
		return nil, err
	}
	if partitionCount <= 1 {
		return []bson.D{{}}, nil
	}

	// Stage 2. - Discover active BSON _id types and exact [minKey, maxKey] index bounds.
	activeTypes, fallbackSingleScan, err := p.discoverActiveTypeBounds(ctx, estimatedCount)
	if err != nil {
		return nil, err
	}
	if fallbackSingleScan {
		return []bson.D{{}}, nil
	}

	// Stage 3. - Sample _id values and allocate the split budget proportionally across active types.
	sampledByType, splitAlloc, fallbackSingleScan, err := p.sampleAndAllocateTypeSplits(ctx, activeTypes, partitionCount, estimatedCount)
	if err != nil {
		return nil, err
	}
	if fallbackSingleScan {
		return []bson.D{{}}, nil
	}

	// Stage 4. - Bisect wide ObjectId sample gaps using bounded O(1) midpoint index seeks.
	if err := p.refineSampledObjectIDGaps(ctx, activeTypes, sampledByType, splitAlloc); err != nil {
		return nil, err
	}

	// Stage 5. - Sort cut-points in canonical BSON order and emit $type-scoped range filters.
	return emitTypeScopedRangeFilters(activeTypes, sampledByType, splitAlloc), nil
}

// estimateSplitBudget executes Stage 1: estimates collection document count from metadata
// and calculates the target number of backfill splits.
func (p *CollectionPartitioner) estimateSplitBudget(ctx context.Context) (int64, int, error) {
	countCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()

	count, err := p.sourceCollection.EstimatedDocumentCount(countCtx)
	if err != nil {
		return 0, 0, fmt.Errorf("failed to count documents: %w", err)
	}

	partitionCount := p.CalculatePartitionCount(count)
	p.logger().Infof("Partitioning collection %s (~%d documents) into up to %d splits", p.sourceCollection.Name(), count, partitionCount)
	if p.idTypeForPartition != "" && p.idTypeForPartition != "auto" {
		p.logger().Debugf("Collection %s configured with idTypeForPartition=%q; using unified type-isolated partitioning across discovered _id types", p.sourceCollection.Name(), p.idTypeForPartition)
	}
	return count, partitionCount, nil
}
