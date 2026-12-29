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

package partition

import (
	"context"
	"math"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/bsonutil"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

const (
	maxBackfillSampleSize = 50000
	samplesPerSplit       = 64
)

// sampleAndAllocateTypeSplits executes Stage 3: runs one collection-level $sample and divides
// the split budget proportionally across active BSON _id types.
func (p *CollectionPartitioner) sampleAndAllocateTypeSplits(ctx context.Context, activeTypes []typeBounds, partitionCount int, estimatedCount int64) (map[bsonutil.Type][]any, map[bsonutil.Type]int, bool, error) {
	sampleSize := min(maxBackfillSampleSize, max(p.sampleSize, samplesPerSplit*partitionCount))
	// Stay strictly below MongoDB's 5% $sample random-cursor threshold (using 4% for count-drift headroom)
	// whenever the collection is large enough to still yield ample quantiles per split.
	if maxFastSample := estimatedCount / 25; maxFastSample >= int64(max(partitionCount*2, 64)) && maxFastSample < int64(sampleSize) {
		sampleSize = int(maxFastSample)
	}
	sampledByType, sawUnlistedSample, err := p.sampleIDsGroupedByType(ctx, sampleSize)
	if err != nil {
		if ctx.Err() != nil {
			return nil, nil, false, ctx.Err()
		}
		p.logger().Warnf("Collection-level $sample failed for %s (%v); using index-probed fallback splits", p.sourceCollection.Name(), err)
		sampledByType = make(map[bsonutil.Type][]any)
	} else if sawUnlistedSample {
		p.logger().Infof("Sampled unlisted or NaN BSON _id value in %s; falling back to single unpartitioned scan for full coverage", p.sourceCollection.Name())
		return nil, nil, true, nil
	}

	if len(activeTypes) == 1 {
		activeTypes[0].weight = max(int64(1), estimatedCount)
	} else {
		for i := range activeTypes {
			if n := len(sampledByType[activeTypes[i].bsonType]); n > 0 {
				activeTypes[i].weight = int64(n)
			} else {
				activeTypes[i].weight = 1
			}
		}
	}

	return sampledByType, allocateSplitsAcrossTypes(activeTypes, partitionCount), false, nil
}

func (p *CollectionPartitioner) sampleIDsGroupedByType(ctx context.Context, sampleSize int) (map[bsonutil.Type][]any, bool, error) {
	pipeline := mongo.Pipeline{
		bson.D{{Key: "$sample", Value: bson.D{{Key: "size", Value: sampleSize}}}},
		bson.D{{Key: "$project", Value: bson.D{{Key: "_id", Value: 1}}}},
	}

	sampleCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()

	cursor, err := p.sourceCollection.Aggregate(sampleCtx, pipeline, options.Aggregate().SetCollation(SimpleIDCollation()))
	if err != nil {
		return nil, false, err
	}
	defer cursor.Close(sampleCtx)

	type idDoc struct {
		ID any `bson:"_id"`
	}
	grouped := make(map[bsonutil.Type][]any)
	for cursor.Next(sampleCtx) {
		var doc idDoc
		if err := cursor.Decode(&doc); err != nil {
			return nil, false, err
		}
		if doc.ID == nil || bsonutil.IsNaN(doc.ID) {
			return nil, true, nil
		}
		bType := bsonutil.TypeOf(doc.ID)
		if !bsonutil.IsPartitionable(bType) {
			return nil, true, nil
		}
		grouped[bType] = append(grouped[bType], doc.ID)
	}
	if err := cursor.Err(); err != nil {
		return nil, false, err
	}
	return grouped, false, nil
}

// allocateSplitsAcrossTypes distributes targetSplits proportionally across active BSON types.
// Single-split types (bool or minKey == maxKey) receive 1 split; remaining budget is weighted by volume
// and reconciled against rounding drift so sum(alloc) == targetSplits whenever targetSplits >= len(activeTypes).
func allocateSplitsAcrossTypes(activeTypes []typeBounds, targetSplits int) map[bsonutil.Type]int {
	alloc := make(map[bsonutil.Type]int, len(activeTypes))
	if len(activeTypes) == 0 {
		return alloc
	}
	if targetSplits <= len(activeTypes) {
		for _, tb := range activeTypes {
			alloc[tb.bsonType] = 1
		}
		return alloc
	}

	var splittable []typeBounds
	fixedSplits := 0
	var totalWeight int64
	for _, tb := range activeTypes {
		if tb.bsonType == bsonutil.TypeBool || bsonutil.KeysEqual(tb.minKey, tb.maxKey) {
			alloc[tb.bsonType] = 1
			fixedSplits++
		} else {
			w := max(int64(1), tb.weight)
			tb.weight = w
			splittable = append(splittable, tb)
			totalWeight += w
		}
	}

	if len(splittable) == 0 {
		return alloc
	}

	remaining := max(len(splittable), targetSplits-fixedSplits)
	assigned := 0
	heaviestType := splittable[0].bsonType
	heaviestWeight := splittable[0].weight

	for _, tb := range splittable {
		share := max(1, int(math.Round(float64(remaining)*float64(tb.weight)/float64(totalWeight))))
		alloc[tb.bsonType] = share
		assigned += share
		if tb.weight > heaviestWeight {
			heaviestWeight = tb.weight
			heaviestType = tb.bsonType
		}
	}

	diff := remaining - assigned
	if diff > 0 {
		alloc[heaviestType] += diff
		return alloc
	}

	// Reconcile negative rounding drift by decrementing splittable types with alloc > 1 (largest allocation first, breaking ties by lowest weight).
	for diff < 0 {
		victimIdx := -1
		for i, tb := range splittable {
			if alloc[tb.bsonType] <= 1 {
				continue
			}
			if victimIdx < 0 || alloc[tb.bsonType] > alloc[splittable[victimIdx].bsonType] || (alloc[tb.bsonType] == alloc[splittable[victimIdx].bsonType] && tb.weight < splittable[victimIdx].weight) {
				victimIdx = i
			}
		}
		if victimIdx < 0 {
			break
		}
		alloc[splittable[victimIdx].bsonType]--
		diff++
	}
	return alloc
}
