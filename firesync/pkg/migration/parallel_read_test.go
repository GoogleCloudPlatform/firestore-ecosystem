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
