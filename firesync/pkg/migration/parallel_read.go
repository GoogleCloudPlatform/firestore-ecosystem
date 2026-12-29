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
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/tools/sync/partition"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// CollectionPartitioner delegates 5-stage collection partitioning to
// internal/tools/sync/partition while retaining legacy dry-run ID strategy
// recommendations for pkg/migration callers.
//
// TODO: Remove this legacy facade once pkg/migration is retired.
type CollectionPartitioner struct {
	inner            *partition.CollectionPartitioner
	sourceCollection *mongo.Collection
	log              *logger.Logger
	sampleSize       int
}

// NewCollectionPartitioner creates a new collection partitioner.
//
// Thin wrapper over internal/tools/sync/partition.NewCollectionPartitioner to
// preserve compatibility for legacy pkg/migration callers and tests.
//
// TODO: Remove this legacy wrapper once pkg/migration is retired.
func NewCollectionPartitioner(sourceCollection *mongo.Collection, log *logger.Logger, maxPartitions, minDocsPerPartition, sampleSize int, idTypeForPartition string) *CollectionPartitioner {
	// Avoid passing a typed-nil *logger.Logger as a non-nil partition.Logger interface.
	var partLog partition.Logger
	if log != nil {
		partLog = log
	}
	return &CollectionPartitioner{
		inner:            partition.NewCollectionPartitioner(sourceCollection, partLog, maxPartitions, minDocsPerPartition, sampleSize, idTypeForPartition),
		sourceCollection: sourceCollection,
		log:              log,
		sampleSize:       sampleSize,
	}
}

// CalculatePartitionCount returns floor(totalCount / max(1, minDocsPerPartition))
// clamped to [1, max(1, maxPartitions)], returning 1 when totalCount < minDocsPerPartition.
//
// Re-exported from internal/tools/sync/partition for legacy pkg/migration callers.
//
// TODO: Remove this re-export once pkg/migration is retired.
func CalculatePartitionCount(totalCount int64, minDocsPerPartition, maxPartitions int) int {
	return partition.CalculatePartitionCount(totalCount, minDocsPerPartition, maxPartitions)
}

// CalculatePartitionCount returns floor(count / max(1, minDocsPerPartition))
// clamped to [1, max(1, maxPartitions)], or 1 when p or its inner partitioner is nil.
func (p *CollectionPartitioner) CalculatePartitionCount(count int64) int {
	if p == nil || p.inner == nil {
		return 1
	}
	return p.inner.CalculatePartitionCount(count)
}

// simpleIDCollation enforces MongoDB's simple binary comparator so _id probes,
// sorts, and range scans always use the _id_ index and match CompareBSONValues
// byte order even on collections configured with a custom default collation.
func simpleIDCollation() *options.Collation {
	return partition.SimpleIDCollation()
}

// Partition splits a MongoDB collection into contiguous, skew-resistant BSON _id range filters.
func (p *CollectionPartitioner) Partition(ctx context.Context) ([]bson.D, error) {
	if p == nil || p.inner == nil {
		return nil, errors.New("source collection cannot be nil")
	}
	return p.inner.Partition(ctx)
}

// RecommendIDPartitioning samples the collection and recommends the dominant ID partitioning strategy
// for legacy dry-run reports.
func (p *CollectionPartitioner) RecommendIDPartitioning(ctx context.Context) (string, error) {
	if p == nil || p.sourceCollection == nil {
		return "", errors.New("source collection cannot be nil")
	}

	pipeline := mongo.Pipeline{
		bson.D{{Key: "$sample", Value: bson.D{{Key: "size", Value: max(1, p.sampleSize)}}}},
		bson.D{{Key: "$project", Value: bson.D{{Key: "_id", Value: 1}}}},
	}

	sampleCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()

	cursor, err := p.sourceCollection.Aggregate(sampleCtx, pipeline)
	if err != nil {
		return "", fmt.Errorf("failed to sample for recommendation: %w", err)
	}
	defer cursor.Close(sampleCtx)

	var objectIDCount, numericCount, otherCount, totalSampled int
	for cursor.Next(sampleCtx) {
		var doc bson.M
		if err := cursor.Decode(&doc); err != nil {
			return "", fmt.Errorf("failed to decode sample doc: %w", err)
		}
		totalSampled++
		idVal, ok := doc["_id"]
		if !ok {
			otherCount++
			continue
		}

		switch idVal.(type) {
		case primitive.ObjectID:
			objectIDCount++
		case int, int32, int64, float64, primitive.Decimal128:
			numericCount++
		default:
			otherCount++
		}
	}

	if err := cursor.Err(); err != nil {
		return "", fmt.Errorf("cursor error during sampling for recommendation: %w", err)
	}

	if totalSampled == 0 {
		return "mixed", nil
	}

	if p.log != nil {
		p.log.Infof("ID partitioning analysis for %s: sampled %d docs. ObjectIDs: %d, Numerics: %d, Others: %d", p.sourceCollection.Name(), totalSampled, objectIDCount, numericCount, otherCount)
	}

	if objectIDCount == totalSampled {
		return "objectid", nil
	}
	if numericCount == totalSampled {
		return "numeric", nil
	}
	return "mixed", nil
}
