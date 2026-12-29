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
	"bytes"
	"math"
	"math/big"
	"sort"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/bsonutil"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

// emitTypeScopedRangeFilters executes Stage 5: sorts cut-points in canonical MongoDB B-tree order
// and emits half-open [$gte, $lt) $type range filters across all active BSON _id types.
func emitTypeScopedRangeFilters(activeTypes []typeBounds, sampledByType map[bsonutil.Type][]any, splitAlloc map[bsonutil.Type]int) []bson.D {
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
	if numSplits <= 1 || tb.bsonType == bsonutil.TypeBool || bsonutil.KeysEqual(tb.minKey, tb.maxKey) {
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
		cmpVal, err := bsonutil.Compare(combined[i], combined[j])
		if err != nil {
			return false
		}
		return cmpVal < 0
	})

	unique := combined[:1]
	for _, item := range combined[1:] {
		if !bsonutil.KeysEqual(item, unique[len(unique)-1]) {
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
		if len(boundaries) == 0 || !bsonutil.KeysEqual(cand, boundaries[len(boundaries)-1]) {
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
			if !bsonutil.KeysEqual(id, unique[len(unique)-1]) {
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
func buildSingleTypeFallbackSlices(bType bsonutil.Type, minVal, maxVal any, mergedSamples []any, numSplits int) []bson.D {
	typeName := string(bType)
	if numSplits <= 1 || bType == bsonutil.TypeBool || minVal == nil || maxVal == nil || bsonutil.IsNaN(minVal) || bsonutil.IsNaN(maxVal) || bsonutil.KeysEqual(minVal, maxVal) {
		return buildFiltersFromBoundaries(nil, typeName, minVal)
	}

	switch bType {
	case bsonutil.TypeObjectID, bsonutil.TypeNumber, bsonutil.TypeDate, bsonutil.TypeTimestamp:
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

func subdivideFallbackIntervals(bType bsonutil.Type, anchors []any, numSplits int) []any {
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
		if len(boundaries) == 0 || !bsonutil.KeysEqual(cand, boundaries[len(boundaries)-1]) {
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

func interpolateTypeBoundaries(bType bsonutil.Type, lo, hi any, subSplits int) []any {
	if subSplits <= 1 || lo == nil || hi == nil || bsonutil.IsNaN(lo) || bsonutil.IsNaN(hi) || bsonutil.KeysEqual(lo, hi) {
		return nil
	}
	switch bType {
	case bsonutil.TypeObjectID:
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
	case bsonutil.TypeNumber:
		return createProbedNumberBoundaries(lo, hi, subSplits)
	case bsonutil.TypeDate:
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
	case bsonutil.TypeTimestamp:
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
	if numSplits <= 1 || minVal == nil || maxVal == nil || bsonutil.IsNaN(minVal) || bsonutil.IsNaN(maxVal) || bsonutil.KeysEqual(minVal, maxVal) {
		return nil
	}

	minInt, okMinInt := bsonutil.ToInt64(minVal)
	maxInt, okMaxInt := bsonutil.ToInt64(maxVal)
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

	minF, okMinF := bsonutil.ToFloat64(minVal)
	maxF, okMaxF := bsonutil.ToFloat64(maxVal)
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
