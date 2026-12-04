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
	"errors"
	"fmt"
	"math"
	"math/big"
	"sort"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

const (
	maxBackfillSampleSize = 50000
	samplesPerSplit       = 64
	maxObjectIDGapProbes  = 64
)

type sortDirection int

const (
	sortAscending  sortDirection = 1
	sortDescending sortDirection = -1
)

// typeBounds holds the discovered index endpoints and relative volume weight for an active BSON _id type.
type typeBounds struct {
	// bsonType is the canonical MongoDB $type alias (for example, "objectId", "string", or "number").
	bsonType BSONType
	// minKey is the smallest _id of this BSON type found in the collection's _id_ index.
	minKey any
	// maxKey is the largest _id of this BSON type found in the collection's _id_ index.
	maxKey any
	// weight is this type's relative document volume (sampled count in mixed-type collections,
	// or estimated total count in single-type collections), used by allocateSplitsAcrossTypes
	// to divide the total split budget proportionally across active BSON types.
	weight int64
}

// CollectionPartitioner handles partitioning a collection into balanced range splits for parallel reads.
type CollectionPartitioner struct {
	sourceCollection    *mongo.Collection
	log                 *logger.Logger
	maxPartitions       int
	minDocsPerPartition int
	sampleSize          int
	idTypeForPartition  string
}

// NewCollectionPartitioner creates a new collection partitioner.
func NewCollectionPartitioner(sourceCollection *mongo.Collection, log *logger.Logger, maxPartitions, minDocsPerPartition, sampleSize int, idTypeForPartition string) *CollectionPartitioner {
	return &CollectionPartitioner{
		sourceCollection:    sourceCollection,
		log:                 log,
		maxPartitions:       maxPartitions,
		minDocsPerPartition: minDocsPerPartition,
		sampleSize:          sampleSize,
		idTypeForPartition:  idTypeForPartition,
	}
}

// CalculatePartitionCount calculates the optimal split count based on document count, min docs per partition, and max partitions.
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

// CalculatePartitionCount calculates the optimal split count for the partitioner's configured settings.
func (p *CollectionPartitioner) CalculatePartitionCount(count int64) int {
	return CalculatePartitionCount(count, p.minDocsPerPartition, p.maxPartitions)
}

// simpleIDCollation enforces MongoDB's simple binary comparator so _id probes,
// sorts, and range scans always use the _id_ index and match CompareBSONValues
// byte order even on collections configured with a custom default collation.
func simpleIDCollation() *options.Collation {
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
	p.log.Infof("Partitioning collection %s (~%d documents) into up to %d splits", p.sourceCollection.Name(), count, partitionCount)
	if p.idTypeForPartition != "" && p.idTypeForPartition != "auto" {
		p.log.Debugf("Collection %s configured with idTypeForPartition=%q; using unified type-isolated partitioning across discovered _id types", p.sourceCollection.Name(), p.idTypeForPartition)
	}
	return count, partitionCount, nil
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
			p.log.Infof("Detected unlisted or NaN BSON _id value in %s; falling back to single unpartitioned scan for full coverage", p.sourceCollection.Name())
		}
		return nil, true, nil
	}
	if len(activeTypes) == 1 && bsonKeysEqual(activeTypes[0].minKey, activeTypes[0].maxKey) {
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

	minType := GetBSONType(minGlobal)
	maxType := GetBSONType(maxGlobal)
	// Bail out to an unpartitioned scan if endpoints use a non-partitionable $type (e.g., Regex, MinKey, MaxKey, Null)
	// or NaN (which cannot bound $gt/$lt ranges in MongoDB).
	if !isPartitionableBSONType(minType) || !isPartitionableBSONType(maxType) || isNaNValue(minGlobal) || isNaNValue(maxGlobal) {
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

	minIdx, maxIdx := -1, -1
	for i, cand := range CandidateBSONTypes {
		if cand == minType {
			minIdx = i
		}
		if cand == maxType {
			maxIdx = i
		}
	}
	// Defensive guard: CandidateBSONTypes is ordered by MongoDB BSON type rank, so minIdx must precede maxIdx.
	if minIdx == -1 || maxIdx == -1 || minIdx > maxIdx {
		return nil, true, nil
	}

	// Mixed-type collection: probe only candidate types ranked between minType and maxType.
	var active []typeBounds
	for i := minIdx; i <= maxIdx; i++ {
		cand := CandidateBSONTypes[i]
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
		if isNaNValue(minKey) || isNaNValue(maxKey) {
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
		SetCollation(simpleIDCollation())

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

// sampleAndAllocateTypeSplits executes Stage 3: runs one collection-level $sample and divides
// the split budget proportionally across active BSON _id types.
func (p *CollectionPartitioner) sampleAndAllocateTypeSplits(ctx context.Context, activeTypes []typeBounds, partitionCount int, estimatedCount int64) (map[BSONType][]any, map[BSONType]int, bool, error) {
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
		p.log.Warnf("Collection-level $sample failed for %s (%v); using index-probed fallback splits", p.sourceCollection.Name(), err)
		sampledByType = make(map[BSONType][]any)
	} else if sawUnlistedSample {
		p.log.Infof("Sampled unlisted or NaN BSON _id value in %s; falling back to single unpartitioned scan for full coverage", p.sourceCollection.Name())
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

func (p *CollectionPartitioner) sampleIDsGroupedByType(ctx context.Context, sampleSize int) (map[BSONType][]any, bool, error) {
	pipeline := mongo.Pipeline{
		bson.D{{Key: "$sample", Value: bson.D{{Key: "size", Value: sampleSize}}}},
		bson.D{{Key: "$project", Value: bson.D{{Key: "_id", Value: 1}}}},
	}

	sampleCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()

	cursor, err := p.sourceCollection.Aggregate(sampleCtx, pipeline, options.Aggregate().SetCollation(simpleIDCollation()))
	if err != nil {
		return nil, false, err
	}
	defer cursor.Close(sampleCtx)

	type idDoc struct {
		ID any `bson:"_id"`
	}
	grouped := make(map[BSONType][]any)
	for cursor.Next(sampleCtx) {
		var doc idDoc
		if err := cursor.Decode(&doc); err != nil {
			return nil, false, err
		}
		if doc.ID == nil || isNaNValue(doc.ID) {
			return nil, true, nil
		}
		bType := GetBSONType(doc.ID)
		if !isPartitionableBSONType(bType) {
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
func allocateSplitsAcrossTypes(activeTypes []typeBounds, targetSplits int) map[BSONType]int {
	alloc := make(map[BSONType]int, len(activeTypes))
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
		if tb.bsonType == BSONTypeBool || bsonKeysEqual(tb.minKey, tb.maxKey) {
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

	// Reconcile negative rounding drift by decrementing splittable types with alloc > 1 (lowest weight first).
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

// refineSampledObjectIDGaps executes Stage 4: bisects wide ObjectId sample gaps using bounded
// O(1) midpoint index seeks so dense append bursts are not stranded inside a single tail split.
func (p *CollectionPartitioner) refineSampledObjectIDGaps(ctx context.Context, activeTypes []typeBounds, sampledByType map[BSONType][]any, splitAlloc map[BSONType]int) error {
	if p == nil || p.sourceCollection == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	numSplits := splitAlloc[BSONTypeObjectID]
	if numSplits <= 1 {
		return nil
	}
	for _, tb := range activeTypes {
		if tb.bsonType != BSONTypeObjectID {
			continue
		}
		minOID, ok1 := tb.minKey.(primitive.ObjectID)
		maxOID, ok2 := tb.maxKey.(primitive.ObjectID)
		if !ok1 || !ok2 || minOID == maxOID {
			return nil
		}

		rawSamples := sampledByType[BSONTypeObjectID]
		points := make([]primitive.ObjectID, 0, len(rawSamples)+2)
		points = append(points, minOID)
		for _, s := range rawSamples {
			if oid, ok := s.(primitive.ObjectID); ok {
				points = append(points, oid)
			}
		}
		points = append(points, maxOID)
		points = sortAndDedupObjectIDs(points)
		if len(points) < 2 {
			return nil
		}

		refinedPoints, err := refineObjectIDGapsWithMidpointProbes(ctx, points, numSplits, p.probeObjectIDMidpoint)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			p.log.Warnf("ObjectId midpoint gap probing stopped early for %s (%v); proceeding with %d cut-points", p.sourceCollection.Name(), err, len(refinedPoints))
		}
		refined := make([]any, len(refinedPoints))
		for i, oid := range refinedPoints {
			refined[i] = oid
		}
		sampledByType[BSONTypeObjectID] = refined
		return nil
	}
	return nil
}

func (p *CollectionPartitioner) probeObjectIDMidpoint(ctx context.Context, lo, hi, midProbe primitive.ObjectID) (primitive.ObjectID, bool, error) {
	probeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	upperFilter := bson.D{{Key: "_id", Value: bson.D{
		{Key: "$type", Value: "objectId"},
		{Key: "$gte", Value: midProbe},
		{Key: "$lt", Value: hi},
	}}}
	val, ok, err := findExtremeID(probeCtx, p.sourceCollection, upperFilter, sortAscending)
	if err != nil {
		return primitive.NilObjectID, false, err
	}
	if ok {
		oid, isOID := val.(primitive.ObjectID)
		if isOID && bytes.Compare(oid[:], lo[:]) > 0 && bytes.Compare(oid[:], hi[:]) < 0 {
			return oid, true, nil
		}
	}

	lowerFilter := bson.D{{Key: "_id", Value: bson.D{
		{Key: "$type", Value: "objectId"},
		{Key: "$gt", Value: lo},
		{Key: "$lt", Value: midProbe},
	}}}
	val, ok, err = findExtremeID(probeCtx, p.sourceCollection, lowerFilter, sortDescending)
	if err != nil {
		return primitive.NilObjectID, false, err
	}
	if ok {
		oid, isOID := val.(primitive.ObjectID)
		if isOID && bytes.Compare(oid[:], lo[:]) > 0 && bytes.Compare(oid[:], hi[:]) < 0 {
			return oid, true, nil
		}
	}
	return primitive.NilObjectID, false, nil
}

// refineObjectIDGapsWithMidpointProbes iteratively bisects the widest 96-bit span between
// adjacent sorted ObjectId cut-points using up to maxObjectIDGapProbes (64) midpoint index
// seeks. Empty spans are memoized so sparse historical gaps are skipped quickly while dense
// unsampled append bursts are subdivided until enough cut-points exist and no unprobed gap
// exceeds an average split span (or the probe cap / DB error / cancellation is hit).
func refineObjectIDGapsWithMidpointProbes(ctx context.Context, points []primitive.ObjectID, numSplits int, probeMidpoint func(ctx context.Context, lo, hi, midProbe primitive.ObjectID) (primitive.ObjectID, bool, error)) ([]primitive.ObjectID, error) {
	if probeMidpoint == nil || len(points) < 2 {
		return points, ctx.Err()
	}
	type emptyPair struct {
		lo, hi primitive.ObjectID
	}
	emptyGaps := make(map[emptyPair]bool)
	one := big.NewInt(1)
	minTargetPoints := numSplits * 8

	firstBig := new(big.Int).SetBytes(points[0][:])
	lastBig := new(big.Int).SetBytes(points[len(points)-1][:])
	totalSpan := new(big.Int).Sub(lastBig, firstBig)
	targetMaxSpan := new(big.Int).Div(totalSpan, big.NewInt(int64(max(1, numSplits))))

	for probe := 0; probe < maxObjectIDGapProbes; probe++ {
		if err := ctx.Err(); err != nil {
			return points, err
		}
		bestIdx := -1
		var bestSpan *big.Int

		for i := 0; i < len(points)-1; i++ {
			lo, hi := points[i], points[i+1]
			if emptyGaps[emptyPair{lo: lo, hi: hi}] {
				continue
			}
			span := new(big.Int).Sub(new(big.Int).SetBytes(hi[:]), new(big.Int).SetBytes(lo[:]))
			if span.Cmp(one) <= 0 {
				continue
			}
			if bestSpan == nil || span.Cmp(bestSpan) > 0 {
				bestSpan = span
				bestIdx = i
			}
		}

		if bestIdx < 0 {
			break
		}
		// Once we have enough quantile sample points, stop as soon as no unprobed gap exceeds an average split span.
		if len(points) >= minTargetPoints && bestSpan.Cmp(targetMaxSpan) <= 0 {
			break
		}

		lo := points[bestIdx]
		hi := points[bestIdx+1]
		midOID := interpolateObjectID(lo, hi, 1, 2)
		if bytes.Compare(midOID[:], lo[:]) <= 0 || bytes.Compare(midOID[:], hi[:]) >= 0 {
			emptyGaps[emptyPair{lo: lo, hi: hi}] = true
			continue
		}

		found, ok, err := probeMidpoint(ctx, lo, hi, midOID)
		if err != nil {
			return points, err
		}
		if !ok || bytes.Compare(found[:], lo[:]) <= 0 || bytes.Compare(found[:], hi[:]) >= 0 {
			emptyGaps[emptyPair{lo: lo, hi: hi}] = true
			continue
		}

		points = append(points, found)
		points = sortAndDedupObjectIDs(points)
	}
	return points, ctx.Err()
}

// interpolateObjectID linearly interpolates `lo + (hi - lo) * num / den` in exact 96-bit unsigned integer space.
func interpolateObjectID(lo, hi primitive.ObjectID, num, den int) primitive.ObjectID {
	if den <= 0 || num <= 0 {
		return lo
	}
	if num >= den {
		return hi
	}
	loBig := new(big.Int).SetBytes(lo[:])
	hiBig := new(big.Int).SetBytes(hi[:])
	diff := new(big.Int).Sub(hiBig, loBig)
	if diff.Sign() <= 0 {
		return lo
	}

	step := new(big.Int).Mul(diff, big.NewInt(int64(num)))
	step.Div(step, big.NewInt(int64(den)))
	resBig := new(big.Int).Add(loBig, step)

	var out primitive.ObjectID
	b := resBig.Bytes()
	if len(b) > 12 {
		copy(out[:], b[len(b)-12:])
	} else {
		copy(out[12-len(b):], b)
	}
	return out
}

func sortAndDedupObjectIDs(ids []primitive.ObjectID) []primitive.ObjectID {
	if len(ids) <= 1 {
		return ids
	}
	sort.Slice(ids, func(i, j int) bool {
		return bytes.Compare(ids[i][:], ids[j][:]) < 0
	})
	unique := ids[:1]
	for _, id := range ids[1:] {
		if id != unique[len(unique)-1] {
			unique = append(unique, id)
		}
	}
	return unique
}

// emitTypeScopedRangeFilters executes Stage 5: sorts cut-points in canonical MongoDB B-tree order
// and emits half-open [$gte, $lt) $type range filters across all active BSON _id types.
func emitTypeScopedRangeFilters(activeTypes []typeBounds, sampledByType map[BSONType][]any, splitAlloc map[BSONType]int) []bson.D {
	var totalTarget int
	for _, n := range splitAlloc {
		if n > 0 {
			totalTarget += n
		}
	}
	allPartitions := make([]bson.D, 0, totalTarget)
	for _, tb := range activeTypes {
		typeSplits := splitAlloc[tb.bsonType]
		if typeSplits <= 0 {
			continue
		}
		slices := buildSplitsForTypeBucket(tb, sampledByType[tb.bsonType], typeSplits)
		allPartitions = append(allPartitions, slices...)
	}
	if len(allPartitions) == 0 {
		return []bson.D{{}}
	}
	return allPartitions
}

func buildSplitsForTypeBucket(tb typeBounds, rawSamples []any, numSplits int) []bson.D {
	if numSplits <= 1 || tb.bsonType == BSONTypeBool || bsonKeysEqual(tb.minKey, tb.maxKey) {
		return buildSingleTypeFallbackSlices(tb.bsonType, tb.minKey, tb.maxKey, nil, 1)
	}

	merged := mergeAndDeduplicateSamples(tb.minKey, rawSamples, tb.maxKey)
	if len(merged) >= numSplits+1 {
		return buildTypeScopedPartitionFilters(merged, numSplits, string(tb.bsonType), tb.minKey)
	}
	return buildSingleTypeFallbackSlices(tb.bsonType, tb.minKey, tb.maxKey, merged, numSplits)
}

func mergeAndDeduplicateSamples(minKey any, sortedSamples []any, maxKey any) []any {
	combined := make([]any, 0, len(sortedSamples)+2)
	if minKey != nil {
		combined = append(combined, minKey)
	}
	combined = append(combined, sortedSamples...)
	if maxKey != nil {
		combined = append(combined, maxKey)
	}
	if len(combined) <= 1 {
		return combined
	}

	sort.SliceStable(combined, func(i, j int) bool {
		cmpVal, err := CompareBSONValues(combined[i], combined[j])
		if err != nil {
			return false
		}
		return cmpVal < 0
	})

	unique := combined[:1]
	for _, item := range combined[1:] {
		if !bsonKeysEqual(item, unique[len(unique)-1]) {
			unique = append(unique, item)
		}
	}
	return unique
}

// buildQuantileBoundaries selects up to numSplits-1 rounded quantile boundary keys from sorted unique sampledIDs,
// deduplicating any adjacent identical keys so empty [$gte: X, $lt: X) slices are never emitted.
func buildQuantileBoundaries(sampledIDs []any, numSplits int) []any {
	if numSplits <= 1 || len(sampledIDs) < 2 {
		return nil
	}
	n := len(sampledIDs)
	boundaries := make([]any, 0, min(numSplits-1, n-1))
	for k := 1; k < numSplits; k++ {
		idx := int(math.Round(float64(k) * float64(n) / float64(numSplits)))
		if idx < 1 {
			idx = 1
		}
		if idx >= n {
			idx = n - 1
		}
		cand := sampledIDs[idx]
		if len(boundaries) == 0 || !bsonKeysEqual(cand, boundaries[len(boundaries)-1]) {
			boundaries = append(boundaries, cand)
		}
	}
	return boundaries
}

// buildTypeScopedPartitionFilters builds contiguous range queries guarded by $type: typeName.
func buildTypeScopedPartitionFilters(sampledIDs []any, numSplits int, typeName string, minKey any) []bson.D {
	if numSplits <= 0 {
		return nil
	}
	var unique []any
	if len(sampledIDs) > 0 {
		unique = append(unique, sampledIDs[0])
		for _, id := range sampledIDs[1:] {
			if !bsonKeysEqual(id, unique[len(unique)-1]) {
				unique = append(unique, id)
			}
		}
	}
	boundaries := buildQuantileBoundaries(unique, numSplits)
	return buildFiltersFromBoundaries(boundaries, typeName, minKey)
}

func buildFiltersFromBoundaries(boundaries []any, typeName string, minKey any) []bson.D {
	if len(boundaries) == 0 {
		if typeName == "" {
			return []bson.D{{}}
		}
		cond := bson.D{{Key: "$type", Value: typeName}}
		if minKey != nil {
			cond = append(cond, bson.E{Key: "$gte", Value: minKey})
		}
		return []bson.D{{{Key: "_id", Value: cond}}}
	}

	numSlices := len(boundaries) + 1
	partitions := make([]bson.D, 0, numSlices)
	for i := 0; i < numSlices; i++ {
		var cond bson.D
		if typeName != "" {
			cond = append(cond, bson.E{Key: "$type", Value: typeName})
		}
		if i == 0 {
			cond = append(cond, bson.E{Key: "$lt", Value: boundaries[0]})
		} else if i == numSlices-1 {
			cond = append(cond, bson.E{Key: "$gte", Value: boundaries[len(boundaries)-1]})
		} else {
			cond = append(cond,
				bson.E{Key: "$gte", Value: boundaries[i-1]},
				bson.E{Key: "$lt", Value: boundaries[i]},
			)
		}
		partitions = append(partitions, bson.D{{Key: "_id", Value: cond}})
	}
	return partitions
}

// buildSingleTypeFallbackSlices builds contiguous range slices when sample count is smaller than numSplits.
// For interpolatable types (ObjectId, Number, Date, Timestamp), it preserves any interior anchor points
// in mergedSamples first and subdivides those intervals before linearly interpolating across [minVal, maxVal].
func buildSingleTypeFallbackSlices(bType BSONType, minVal, maxVal any, mergedSamples []any, numSplits int) []bson.D {
	typeName := string(bType)
	if numSplits <= 1 || bType == BSONTypeBool || minVal == nil || maxVal == nil || isNaNValue(minVal) || isNaNValue(maxVal) || bsonKeysEqual(minVal, maxVal) {
		return buildFiltersFromBoundaries(nil, typeName, minVal)
	}

	switch bType {
	case BSONTypeObjectID, BSONTypeNumber, BSONTypeDate, BSONTypeTimestamp:
		anchors := mergedSamples
		if len(anchors) < 2 {
			anchors = []any{minVal, maxVal}
		}
		boundaries := subdivideFallbackIntervals(bType, anchors, numSplits)
		return buildFiltersFromBoundaries(boundaries, typeName, minVal)
	}

	if len(mergedSamples) >= 2 {
		return buildTypeScopedPartitionFilters(mergedSamples, min(numSplits, len(mergedSamples)), typeName, minVal)
	}
	return buildFiltersFromBoundaries(nil, typeName, minVal)
}

func subdivideFallbackIntervals(bType BSONType, anchors []any, numSplits int) []any {
	numIntervals := len(anchors) - 1
	if numIntervals <= 0 || numSplits <= 1 {
		return nil
	}
	if numIntervals > numSplits {
		return buildQuantileBoundaries(anchors, numSplits)
	}

	base := numSplits / numIntervals
	rem := numSplits % numIntervals
	boundaries := make([]any, 0, numSplits-1)
	appendUnique := func(cand any) {
		if len(boundaries) == 0 || !bsonKeysEqual(cand, boundaries[len(boundaries)-1]) {
			boundaries = append(boundaries, cand)
		}
	}

	for i := 0; i < numIntervals; i++ {
		if i > 0 {
			appendUnique(anchors[i])
		}
		subSplits := base
		if i < rem {
			subSplits++
		}
		if subSplits > 1 {
			for _, cand := range interpolateTypeBoundaries(bType, anchors[i], anchors[i+1], subSplits) {
				appendUnique(cand)
			}
		}
	}
	return boundaries
}

func interpolateTypeBoundaries(bType BSONType, lo, hi any, subSplits int) []any {
	if subSplits <= 1 || lo == nil || hi == nil || isNaNValue(lo) || isNaNValue(hi) || bsonKeysEqual(lo, hi) {
		return nil
	}
	switch bType {
	case BSONTypeObjectID:
		minOID, ok1 := lo.(primitive.ObjectID)
		maxOID, ok2 := hi.(primitive.ObjectID)
		if !ok1 || !ok2 || bytes.Compare(maxOID[:], minOID[:]) <= 0 {
			return nil
		}
		boundaries := make([]any, 0, subSplits-1)
		for i := 1; i < subSplits; i++ {
			cand := interpolateObjectID(minOID, maxOID, i, subSplits)
			if bytes.Compare(cand[:], minOID[:]) <= 0 || bytes.Compare(cand[:], maxOID[:]) >= 0 {
				continue
			}
			if len(boundaries) == 0 || cand != boundaries[len(boundaries)-1].(primitive.ObjectID) {
				boundaries = append(boundaries, cand)
			}
		}
		return boundaries
	case BSONTypeNumber:
		return createProbedNumberBoundaries(lo, hi, subSplits)
	case BSONTypeDate:
		minDT, ok1 := lo.(primitive.DateTime)
		maxDT, ok2 := hi.(primitive.DateTime)
		if !ok1 || !ok2 || maxDT <= minDT {
			return nil
		}
		intBounds := interpolateInt64Boundaries(int64(minDT), int64(maxDT), subSplits)
		dtBounds := make([]any, len(intBounds))
		for i, v := range intBounds {
			dtBounds[i] = primitive.DateTime(v)
		}
		return dtBounds
	case BSONTypeTimestamp:
		minTS, ok1 := lo.(primitive.Timestamp)
		maxTS, ok2 := hi.(primitive.Timestamp)
		if !ok1 || !ok2 || maxTS.T <= minTS.T {
			return nil
		}
		intBounds := interpolateInt64Boundaries(int64(minTS.T), int64(maxTS.T), subSplits)
		tsBounds := make([]any, len(intBounds))
		for i, v := range intBounds {
			tsBounds[i] = primitive.Timestamp{T: uint32(v), I: 0}
		}
		return tsBounds
	default:
		return nil
	}
}

// createProbedNumberSlices linearly interpolates [minVal, maxVal] into contiguous $gte/$lt range filters,
// preserving exact >53-bit int64 precision and full [MinInt64, MaxInt64] span without signed overflow.
func createProbedNumberSlices(minVal, maxVal any, numSplits int) []bson.D {
	boundaries := createProbedNumberBoundaries(minVal, maxVal, numSplits)
	return buildFiltersFromBoundaries(boundaries, "number", minVal)
}

func createProbedNumberBoundaries(minVal, maxVal any, numSplits int) []any {
	if numSplits <= 1 || minVal == nil || maxVal == nil || isNaNValue(minVal) || isNaNValue(maxVal) || bsonKeysEqual(minVal, maxVal) {
		return nil
	}

	minInt, okMinInt := toInt64(minVal)
	maxInt, okMaxInt := toInt64(maxVal)
	if okMinInt && okMaxInt {
		if maxInt <= minInt {
			return nil
		}
		intBounds := interpolateInt64Boundaries(minInt, maxInt, numSplits)
		anyBounds := make([]any, len(intBounds))
		for i, v := range intBounds {
			anyBounds[i] = v
		}
		return anyBounds
	}

	minF, okMinF := toFloat64(minVal)
	maxF, okMaxF := toFloat64(maxVal)
	invalidFloatBounds := !okMinF || !okMaxF || math.IsNaN(minF) || math.IsNaN(maxF) || math.IsInf(minF, 0) || math.IsInf(maxF, 0) || maxF <= minF || math.IsInf(maxF-minF, 0)
	if invalidFloatBounds {
		return nil
	}

	span := maxF - minF
	var boundaries []any
	for i := 1; i < numSplits; i++ {
		cand := minF + span*(float64(i)/float64(numSplits))
		if cand <= minF || cand >= maxF || math.IsNaN(cand) || math.IsInf(cand, 0) {
			continue
		}
		if len(boundaries) == 0 || cand > boundaries[len(boundaries)-1].(float64) {
			boundaries = append(boundaries, cand)
		}
	}
	return boundaries
}

func interpolateInt64Boundaries(minInt, maxInt int64, numSplits int) []int64 {
	if numSplits <= 1 || maxInt <= minInt {
		return nil
	}
	minBig := big.NewInt(minInt)
	maxBig := big.NewInt(maxInt)
	spanBig := new(big.Int).Sub(maxBig, minBig)
	denBig := big.NewInt(int64(numSplits))

	var boundaries []int64
	for i := 1; i < numSplits; i++ {
		offset := new(big.Int).Mul(spanBig, big.NewInt(int64(i)))
		offset.Div(offset, denBig)
		candBig := new(big.Int).Add(minBig, offset)
		if !candBig.IsInt64() {
			continue
		}
		cand := candBig.Int64()
		if cand <= minInt || cand >= maxInt {
			continue
		}
		if len(boundaries) == 0 || cand > boundaries[len(boundaries)-1] {
			boundaries = append(boundaries, cand)
		}
	}
	return boundaries
}

// RecommendIDPartitioning samples the collection and recommends the dominant ID partitioning strategy.
func (p *CollectionPartitioner) RecommendIDPartitioning(ctx context.Context) (string, error) {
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

	p.log.Infof("ID partitioning analysis for %s: sampled %d docs. ObjectIDs: %d, Numerics: %d, Others: %d", p.sourceCollection.Name(), totalSampled, objectIDCount, numericCount, otherCount)

	if objectIDCount == totalSampled {
		return "objectid", nil
	}
	if numericCount == totalSampled {
		return "numeric", nil
	}
	return "mixed", nil
}
