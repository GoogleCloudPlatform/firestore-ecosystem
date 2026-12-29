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
	"errors"
	"fmt"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/bsonutil"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

type sortDirection int

const (
	sortAscending  sortDirection = 1
	sortDescending sortDirection = -1
)

// typeBounds holds the discovered index endpoints and relative volume weight for an active BSON _id type.
type typeBounds struct {
	// bsonType is the canonical MongoDB $type alias (for example, "objectId", "string", or "number").
	bsonType bsonutil.Type
	// minKey is the smallest _id of this BSON type found in the collection's _id_ index.
	minKey any
	// maxKey is the largest _id of this BSON type found in the collection's _id_ index.
	maxKey any
	// weight is this type's relative document volume (sampled count in mixed-type collections,
	// or estimated total count in single-type collections), used by allocateSplitsAcrossTypes
	// to divide the total split budget proportionally across active BSON types.
	weight int64
}

// discoverActiveTypeBounds executes Stage 2: probes active BSON _id types via O(1) index endpoint seeks.
// Returns fallbackSingleScan=true if only a single _id key exists, the collection is empty, or unlisted/NaN
// BSON _id values (such as Null, Regex, MinKey, MaxKey, or NaN) are present so MongoDB BSON type bracketing
// never silently excludes documents. Probe errors and context cancellation are returned to the caller so
// interrupted runs do not overwrite historical checkpoints with a 1-split fallback plan.
func (p *CollectionPartitioner) discoverActiveTypeBounds(ctx context.Context, estimatedCount int64) ([]typeBounds, bool, error) {
	activeTypes, hasUnlistedType, err := p.probeActiveTypeBounds(ctx, estimatedCount)
	if err != nil {
		if ctx.Err() != nil {
			return nil, false, ctx.Err()
		}
		return nil, false, fmt.Errorf("failed to probe BSON type bounds for %s: %w", p.sourceCollection.Name(), err)
	}
	if hasUnlistedType || len(activeTypes) == 0 {
		if hasUnlistedType {
			p.logger().Infof("Detected unlisted or NaN BSON _id value in %s; falling back to single unpartitioned scan for full coverage", p.sourceCollection.Name())
		}
		return nil, true, nil
	}
	if len(activeTypes) == 1 && bsonutil.KeysEqual(activeTypes[0].minKey, activeTypes[0].maxKey) {
		return nil, true, nil
	}
	return activeTypes, false, nil
}

// probeActiveTypeBounds discovers all present BSON _id types and their exact [minKey, maxKey] via O(1) covered index seeks.
func (p *CollectionPartitioner) probeActiveTypeBounds(ctx context.Context, estimatedCount int64) ([]typeBounds, bool, error) {
	probeCtx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()

	minGlobal, okMin, err := findExtremeID(probeCtx, p.sourceCollection, bson.D{}, sortAscending)
	if err != nil {
		return nil, false, err
	}
	// Empty collection: no documents to partition.
	if !okMin {
		return nil, false, nil
	}
	maxGlobal, okMax, err := findExtremeID(probeCtx, p.sourceCollection, bson.D{}, sortDescending)
	if err != nil {
		return nil, false, err
	}
	// Collection became empty concurrently between the min and max seeks.
	if !okMax {
		return nil, false, nil
	}

	minType := bsonutil.TypeOf(minGlobal)
	maxType := bsonutil.TypeOf(maxGlobal)
	// Bail out to an unpartitioned scan if endpoints use a non-partitionable $type (e.g., Regex, MinKey, MaxKey, Null)
	// or NaN (which cannot bound $gt/$lt ranges in MongoDB).
	if !bsonutil.IsPartitionable(minType) || !bsonutil.IsPartitionable(maxType) || bsonutil.IsNaN(minGlobal) || bsonutil.IsNaN(maxGlobal) {
		return nil, true, nil
	}

	// Fast path: global min and max share the same BSON type, so MongoDB's _id_ B-tree order
	// guarantees no other BSON types exist in between.
	if minType == maxType {
		return []typeBounds{{
			bsonType: minType,
			minKey:   minGlobal,
			maxKey:   maxGlobal,
			weight:   max(int64(1), estimatedCount),
		}}, false, nil
	}

	candidateTypes := bsonutil.CandidateTypes()
	minIdx, maxIdx := -1, -1
	for i, cand := range candidateTypes {
		if cand == minType {
			minIdx = i
		}
		if cand == maxType {
			maxIdx = i
		}
	}
	// Defensive guard: candidateTypes is ordered by MongoDB BSON type rank, so minIdx must precede maxIdx.
	if minIdx == -1 || maxIdx == -1 || minIdx > maxIdx {
		return nil, true, nil
	}

	// Mixed-type collection: probe only candidate types ranked between minType and maxType.
	var active []typeBounds
	for i := minIdx; i <= maxIdx; i++ {
		cand := candidateTypes[i]
		typeFilter := bson.D{{Key: "_id", Value: bson.D{{Key: "$type", Value: string(cand)}}}}

		var minKey, maxKey any
		var exists bool
		// Reuse minGlobal for the lowest-ranked type instead of issuing a redundant index seek.
		if cand == minType {
			minKey = minGlobal
			exists = true
		} else {
			minKey, exists, err = findExtremeID(probeCtx, p.sourceCollection, typeFilter, sortAscending)
			if err != nil {
				return nil, false, err
			}
		}
		// Skip candidate types that have no documents in this collection.
		if !exists {
			continue
		}

		// Reuse maxGlobal for the highest-ranked type instead of issuing a redundant index seek.
		if cand == maxType {
			maxKey = maxGlobal
		} else {
			maxKey, exists, err = findExtremeID(probeCtx, p.sourceCollection, typeFilter, sortDescending)
			if err != nil {
				return nil, false, err
			}
			// If the sole document of this type was deleted concurrently, fall back to minKey.
			if !exists {
				maxKey = minKey
			}
		}
		// NaN sorts first within the "number" bucket; if present, range filters cannot bracket it safely.
		if bsonutil.IsNaN(minKey) || bsonutil.IsNaN(maxKey) {
			return nil, true, nil
		}

		active = append(active, typeBounds{
			bsonType: cand,
			minKey:   minKey,
			maxKey:   maxKey,
			weight:   1,
		})
	}

	return active, false, nil
}

func findExtremeID(ctx context.Context, coll *mongo.Collection, filter bson.D, sortDir sortDirection) (any, bool, error) {
	type idDoc struct {
		ID any `bson:"_id"`
	}
	opts := options.FindOne().
		SetProjection(bson.D{{Key: "_id", Value: 1}}).
		SetSort(bson.D{{Key: "_id", Value: int(sortDir)}}).
		SetCollation(SimpleIDCollation())

	var doc idDoc
	err := coll.FindOne(ctx, filter, opts).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return doc.ID, true, nil
}

// DiscoverPresentBSONTypeCounts probes discoverable BSON _id types using index-covered
// endpoint seeks and targeted CountDocuments queries (capped at limit, defaulting to 2000
// when limit <= 0). Returns an error if collection is nil. When limit == 1, boundary types
// confirmed by the endpoint seeks skip CountDocuments. FindOne probes intentionally omit a
// custom collation to preserve legacy query behavior.
func DiscoverPresentBSONTypeCounts(ctx context.Context, collection *mongo.Collection, limit int64) (map[bsonutil.Type]int64, error) {
	if collection == nil {
		return nil, fmt.Errorf("collection cannot be nil")
	}
	if limit <= 0 {
		limit = 2000
	}

	discoverCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	// Step 1: Fast O(1) index endpoint seeks (Global Min & Max _id)
	var minDoc, maxDoc bson.M
	errMin := collection.FindOne(discoverCtx, bson.D{}, options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}}).SetSort(bson.D{{Key: "_id", Value: 1}})).Decode(&minDoc)
	errMax := collection.FindOne(discoverCtx, bson.D{}, options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}}).SetSort(bson.D{{Key: "_id", Value: -1}})).Decode(&maxDoc)

	// If collection is empty, return empty map immediately (0 count queries)
	if errors.Is(errMin, mongo.ErrNoDocuments) || errors.Is(errMax, mongo.ErrNoDocuments) {
		return make(map[bsonutil.Type]int64), nil
	}

	discoverableTypes := bsonutil.DiscoverableTypes()

	if errMin == nil && errMax == nil && len(minDoc) > 0 && len(maxDoc) > 0 {
		minType := bsonutil.TypeOf(minDoc["_id"])
		maxType := bsonutil.TypeOf(maxDoc["_id"])

		// Homogeneous collection: min and max BSON types are identical
		if minType != "" && minType == maxType {
			typeCounts := make(map[bsonutil.Type]int64, 1)
			if limit == 1 {
				// Caller only checks for type presence; minDoc already confirms existence
				typeCounts[minType] = 1
				return typeCounts, nil
			}
			filter := bson.D{{Key: "_id", Value: bson.D{{Key: "$type", Value: string(minType)}}}}
			cnt, err := collection.CountDocuments(discoverCtx, filter, options.Count().SetLimit(limit))
			if err != nil {
				return nil, fmt.Errorf("failed to probe BSON type '%s': %w", minType, err)
			}
			if cnt > 0 {
				typeCounts[minType] = cnt
			}
			return typeCounts, nil
		}

		// Mixed collection: only probe types between minType and maxType in canonical BSON order
		minIdx, maxIdx := -1, -1
		for i, t := range discoverableTypes {
			if t == minType {
				minIdx = i
			}
			if t == maxType {
				maxIdx = i
			}
			if minIdx != -1 && maxIdx != -1 {
				break
			}
		}
		if minIdx != -1 && maxIdx != -1 && minIdx < maxIdx {
			typeCounts := make(map[bsonutil.Type]int64)
			for i := minIdx; i <= maxIdx; i++ {
				candType := discoverableTypes[i]
				if limit == 1 && (candType == minType || candType == maxType) {
					// minDoc/maxDoc already confirm presence for the boundary types
					typeCounts[candType] = 1
					continue
				}
				filter := bson.D{{Key: "_id", Value: bson.D{{Key: "$type", Value: string(candType)}}}}
				cnt, err := collection.CountDocuments(discoverCtx, filter, options.Count().SetLimit(limit))
				if err != nil {
					return nil, fmt.Errorf("failed to probe BSON type '%s': %w", candType, err)
				}
				if cnt > 0 {
					typeCounts[candType] = cnt
				}
			}
			return typeCounts, nil
		}
	}

	// Fallback to legacy probe across all discoverable types if index seek fails
	typeCounts := make(map[bsonutil.Type]int64)
	countOpts := options.Count().SetLimit(limit)
	for _, bType := range discoverableTypes {
		filter := bson.D{{Key: "_id", Value: bson.D{{Key: "$type", Value: string(bType)}}}}
		cnt, err := collection.CountDocuments(discoverCtx, filter, countOpts)
		if err != nil {
			return nil, fmt.Errorf("failed to probe BSON type '%s': %w", bType, err)
		}
		if cnt > 0 {
			typeCounts[bType] = cnt
		}
	}

	return typeCounts, nil
}

// DiscoverPresentBSONTypes returns the unique canonical BSON types of the _id field present in the collection.
func DiscoverPresentBSONTypes(ctx context.Context, collection *mongo.Collection) ([]bsonutil.Type, error) {
	counts, err := DiscoverPresentBSONTypeCounts(ctx, collection, 1)
	if err != nil {
		return nil, err
	}

	var types []bsonutil.Type
	for _, bType := range bsonutil.DiscoverableTypes() {
		if counts[bType] > 0 {
			types = append(types, bType)
		}
	}
	return types, nil
}
