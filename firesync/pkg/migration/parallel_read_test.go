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
	"testing"

	"github.com/google/go-cmp/cmp"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

func getBSONValue(filter bson.D, key, op string) (any, error) {
	for _, elem := range filter {
		if elem.Key == key {
			subD, ok := elem.Value.(bson.D)
			if !ok {
				return nil, fmt.Errorf("value for key %q is not bson.D", key)
			}
			for _, subElem := range subD {
				if subElem.Key == op {
					return subElem.Value, nil
				}
			}
			return nil, fmt.Errorf("operator %q not found inside key %q", op, key)
		}
	}
	return nil, fmt.Errorf("key %q not found in filter", key)
}

func TestCollectionPartitioner_FallbackForRegexAndMaxKey(t *testing.T) {
	oid1, err := primitive.ObjectIDFromHex("60a000000000000000000001")
	if err != nil {
		t.Fatalf("ObjectIDFromHex(oid1) error = %v", err)
	}
	oid2, err := primitive.ObjectIDFromHex("60a000000000000000000099")
	if err != nil {
		t.Fatalf("ObjectIDFromHex(oid2) error = %v", err)
	}

	tests := []struct {
		name      string
		minID     any
		maxID     any
		sampleIDs []any
	}{
		{
			name:  "homogeneous_regex_endpoints",
			minID: primitive.Regex{Pattern: "^a", Options: ""},
			maxID: primitive.Regex{Pattern: "^z", Options: ""},
		},
		{
			name:  "mixed_objectId_and_maxKey_endpoints",
			minID: oid1,
			maxID: primitive.MaxKey{},
		},
		{
			name:      "stage3_sample_discovers_regex",
			minID:     oid1,
			maxID:     oid2,
			sampleIDs: []any{oid1, primitive.Regex{Pattern: "^mid", Options: "i"}, oid2},
		},
		{
			name:      "stage3_sample_discovers_maxKey",
			minID:     oid1,
			maxID:     oid2,
			sampleIDs: []any{oid1, primitive.MaxKey{}},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			coll := newMockCollection(t, "src", "items", func(_ context.Context, cmdName string, cmd bson.Raw, _ int) bson.D {
				switch cmdName {
				case "count":
					return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int64(200)}}
				case "find":
					sortDir := 1
					if sVal, err := cmd.LookupErr("sort", "_id"); err == nil {
						if d, ok := sVal.AsInt64OK(); ok && d < 0 {
							sortDir = -1
						}
					}
					id := tc.minID
					if sortDir < 0 {
						id = tc.maxID
					}
					return mockFirstBatchCursor("src.items", []bson.D{{{Key: "_id", Value: id}}})
				case "aggregate":
					batch := make([]bson.D, len(tc.sampleIDs))
					for i, id := range tc.sampleIDs {
						batch[i] = bson.D{{Key: "_id", Value: id}}
					}
					return mockFirstBatchCursor("src.items", batch)
				default:
					return bson.D{{Key: "ok", Value: 1}}
				}
			})

			p := NewCollectionPartitioner(coll, newDiscardLogger(), 4, 10, 64, "auto")
			got, err := p.Partition(t.Context())
			if err != nil {
				t.Fatalf("Partition() error = %v", err)
			}
			want := []bson.D{{}}
			if diff := cmp.Diff(want, got); diff != "" {
				t.Errorf("Partition() fallback mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestCollectionPartitioner_FacadeGuardsAndNilLogger(t *testing.T) {
	t.Run("nil_and_zero_receivers_fail_safely", func(t *testing.T) {
		var nilPart *CollectionPartitioner
		if got := nilPart.CalculatePartitionCount(1000); got != 1 {
			t.Errorf("(*CollectionPartitioner)(nil).CalculatePartitionCount(1000) = %d, want 1", got)
		}
		if _, err := nilPart.Partition(t.Context()); err == nil {
			t.Error("(*CollectionPartitioner)(nil).Partition() error = nil, want error")
		}
		if _, err := nilPart.RecommendIDPartitioning(t.Context()); err == nil {
			t.Error("(*CollectionPartitioner)(nil).RecommendIDPartitioning() error = nil, want error")
		}

		zeroPart := &CollectionPartitioner{}
		if got := zeroPart.CalculatePartitionCount(1000); got != 1 {
			t.Errorf("(&CollectionPartitioner{}).CalculatePartitionCount(1000) = %d, want 1", got)
		}
		if _, err := zeroPart.Partition(t.Context()); err == nil {
			t.Error("(&CollectionPartitioner{}).Partition() error = nil, want error")
		}
		if _, err := zeroPart.RecommendIDPartitioning(t.Context()); err == nil {
			t.Error("(&CollectionPartitioner{}).RecommendIDPartitioning() error = nil, want error")
		}
	})

	t.Run("typed_nil_logger_does_not_panic_during_partition_or_recommend", func(t *testing.T) {
		sampleOID, err := primitive.ObjectIDFromHex("60a000000000000000000001")
		if err != nil {
			t.Fatalf("ObjectIDFromHex error = %v", err)
		}
		coll := newMockCollection(t, "src", "small", func(_ context.Context, cmdName string, _ bson.Raw, _ int) bson.D {
			switch cmdName {
			case "count":
				return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int64(5)}}
			case "aggregate":
				return mockFirstBatchCursor("src.small", []bson.D{{{Key: "_id", Value: sampleOID}}})
			default:
				return bson.D{{Key: "ok", Value: 1}}
			}
		})

		// Pass explicit nil *logger.Logger to verify NewCollectionPartitioner does not wrap a typed nil.
		p := NewCollectionPartitioner(coll, nil, 4, 100, 64, "objectid")
		if got := CalculatePartitionCount(500, 100, 4); got != 4 {
			t.Errorf("CalculatePartitionCount(500, 100, 4) = %d, want 4", got)
		}
		if got := p.CalculatePartitionCount(500); got != 4 {
			t.Errorf("p.CalculatePartitionCount(500) = %d, want 4", got)
		}

		splits, err := p.Partition(t.Context())
		if err != nil {
			t.Fatalf("Partition() with nil logger error = %v", err)
		}
		if diff := cmp.Diff([]bson.D{{}}, splits); diff != "" {
			t.Errorf("Partition() mismatch (-want +got):\n%s", diff)
		}

		rec, err := p.RecommendIDPartitioning(t.Context())
		if err != nil {
			t.Fatalf("RecommendIDPartitioning() with nil logger error = %v", err)
		}
		if rec != "objectid" {
			t.Errorf("RecommendIDPartitioning() = %q, want %q", rec, "objectid")
		}
	})
}

func TestCollectionPartitioner_CheckpointRoundTripCompatibility(t *testing.T) {
	t.Run("unsampled_int64_above_2_to_53_round_trips_through_checkpoints", func(t *testing.T) {
		minLarge := int64(1<<53) + 1
		maxLarge := int64(1<<53) + 101
		coll := newMockCollection(t, "src", "bigints", func(_ context.Context, cmdName string, cmd bson.Raw, _ int) bson.D {
			switch cmdName {
			case "count":
				return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int64(400)}}
			case "find":
				sortDir := 1
				if sVal, err := cmd.LookupErr("sort", "_id"); err == nil {
					if d, ok := sVal.AsInt64OK(); ok && d < 0 {
						sortDir = -1
					}
				}
				id := minLarge
				if sortDir < 0 {
					id = maxLarge
				}
				return mockFirstBatchCursor("src.bigints", []bson.D{{{Key: "_id", Value: id}}})
			case "aggregate":
				return mockCommandError(28799, "SampleFailed", "simulated $sample failure")
			default:
				return bson.D{{Key: "ok", Value: 1}}
			}
		})

		p := NewCollectionPartitioner(coll, newDiscardLogger(), 4, 50, 64, "auto")
		splits, err := p.Partition(t.Context())
		if err != nil {
			t.Fatalf("Partition() error = %v", err)
		}
		if len(splits) != 4 {
			t.Fatalf("Partition() len = %d, want 4", len(splits))
		}
		for i, s := range splits {
			if _, modErr := getBSONValue(s, "_id", "$mod"); modErr == nil {
				t.Fatalf("split %d unexpectedly used $mod: %v", i, s)
			}
			cp := &PartitionCheckpoint{
				PartitionIndex: i,
				TotalSplits:    len(splits),
				TypeProgress:   ExtractTypeRangeBoundariesFromFilter(s),
			}
			rebuilt, err := BuildPartitionFilterFromCheckpoint(cp)
			if err != nil {
				t.Fatalf("split %d failed BuildPartitionFilterFromCheckpoint: %v (filter=%v)", i, err, s)
			}
			if len(rebuilt) == 0 {
				t.Fatalf("split %d rebuilt empty filter", i)
			}
		}
		if end0, err := getBSONValue(splits[0], "_id", "$lt"); err != nil || end0 != minLarge+25 {
			t.Errorf("splits[0] $lt = %v (err=%v), want exact int64 %d", end0, err, minLarge+25)
		}
	})

	t.Run("mixed_bool_string_objectId_splits_round_trip_through_checkpoints", func(t *testing.T) {
		oidMin, _ := primitive.ObjectIDFromHex("600000000000000000000001")
		oidMid, _ := primitive.ObjectIDFromHex("620000000000000000000050")
		oidMax, _ := primitive.ObjectIDFromHex("650000000000000000000099")

		ids := []any{"a", "m", "z", oidMin, oidMid, oidMax, false, true}
		store := newMockBTreeCollection(ids, false, false)
		coll := newMockCollection(t, "src", "mixed", func(_ context.Context, cmdName string, cmd bson.Raw, _ int) bson.D {
			if cmdName == "count" {
				return bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: int64(500)}}
			}
			return store.respond("src", cmdName, cmd)
		})

		p := NewCollectionPartitioner(coll, newDiscardLogger(), 6, 50, 64, "auto")
		splits, err := p.Partition(t.Context())
		if err != nil {
			t.Fatalf("Partition() error = %v", err)
		}
		if len(splits) < 3 {
			t.Fatalf("Partition() len = %d, want >= 3 across string, objectId, and bool", len(splits))
		}
		seenTypes := make(map[string]bool)
		for i, s := range splits {
			if typeVal, err := getBSONValue(s, "_id", "$type"); err == nil {
				if ts, ok := typeVal.(string); ok {
					seenTypes[ts] = true
				}
			}
			cp := &PartitionCheckpoint{
				PartitionIndex: i,
				TotalSplits:    len(splits),
				TypeProgress:   ExtractTypeRangeBoundariesFromFilter(s),
			}
			rebuilt, err := BuildPartitionFilterFromCheckpoint(cp)
			if err != nil {
				t.Fatalf("split %d failed BuildPartitionFilterFromCheckpoint: %v (filter=%v)", i, err, s)
			}
			if len(rebuilt) == 0 {
				t.Fatalf("split %d rebuilt empty filter", i)
			}
		}
		for _, wantType := range []string{"string", "objectId", "bool"} {
			if !seenTypes[wantType] {
				t.Errorf("missing expected $type %q in emitted splits (seen=%v)", wantType, seenTypes)
			}
		}
	})
}
