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
	"context"
	"math/big"
	"sort"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/bsonutil"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

const maxObjectIDGapProbes = 64

// refineSampledObjectIDGaps executes Stage 4: bisects wide ObjectId sample gaps using bounded
// O(1) midpoint index seeks so dense append bursts are not stranded inside a single tail split.
func (p *CollectionPartitioner) refineSampledObjectIDGaps(ctx context.Context, activeTypes []typeBounds, sampledByType map[bsonutil.Type][]any, splitAlloc map[bsonutil.Type]int) error {
	if p == nil || p.sourceCollection == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	numSplits := splitAlloc[bsonutil.TypeObjectID]
	if numSplits <= 1 {
		return nil
	}
	for _, tb := range activeTypes {
		if tb.bsonType != bsonutil.TypeObjectID {
			continue
		}
		minOID, ok1 := tb.minKey.(primitive.ObjectID)
		maxOID, ok2 := tb.maxKey.(primitive.ObjectID)
		if !ok1 || !ok2 || minOID == maxOID {
			return nil
		}

		rawSamples := sampledByType[bsonutil.TypeObjectID]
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
			p.logger().Warnf("ObjectId midpoint gap probing stopped early for %s (%v); proceeding with %d cut-points", p.sourceCollection.Name(), err, len(refinedPoints))
		}
		refined := make([]any, len(refinedPoints))
		for i, oid := range refinedPoints {
			refined[i] = oid
		}
		sampledByType[bsonutil.TypeObjectID] = refined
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
