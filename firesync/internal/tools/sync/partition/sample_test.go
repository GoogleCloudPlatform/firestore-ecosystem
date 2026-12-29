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
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/bsonutil"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

func TestAllocateTypeIsolatedSplits_ProportionalAndRoundingReconciliation(t *testing.T) {
	now := primitive.NewDateTimeFromTime(time.Unix(1700000000, 0))
	oidMin, _ := primitive.ObjectIDFromHex("600000000000000000000001")
	oidMax, _ := primitive.ObjectIDFromHex("650000000000000000000099")

	active := []typeBounds{
		{bsonType: bsonutil.TypeString, minKey: "a", maxKey: "z", weight: 900},
		{bsonType: bsonutil.TypeObjectID, minKey: oidMin, maxKey: oidMax, weight: 8100},
		{bsonType: bsonutil.TypeBool, minKey: false, maxKey: true, weight: 2},
		{bsonType: bsonutil.TypeDate, minKey: now, maxKey: now, weight: 1},
	}

	alloc := allocateSplitsAcrossTypes(active, 20)
	if alloc[bsonutil.TypeBool] != 1 {
		t.Errorf("bool splits = %d, want 1", alloc[bsonutil.TypeBool])
	}
	if alloc[bsonutil.TypeDate] != 1 {
		t.Errorf("single-key date splits = %d, want 1", alloc[bsonutil.TypeDate])
	}
	if alloc[bsonutil.TypeString] < 1 || alloc[bsonutil.TypeString] > 3 {
		t.Errorf("string splits = %d, want ~2", alloc[bsonutil.TypeString])
	}
	if alloc[bsonutil.TypeObjectID] < 15 || alloc[bsonutil.TypeObjectID] > 17 {
		t.Errorf("objectId splits = %d, want ~16", alloc[bsonutil.TypeObjectID])
	}
	total := alloc[bsonutil.TypeBool] + alloc[bsonutil.TypeDate] + alloc[bsonutil.TypeString] + alloc[bsonutil.TypeObjectID]
	if total != 20 {
		t.Errorf("total allocated splits = %d, want 20", total)
	}

	fiveTypes := []typeBounds{
		{bsonType: bsonutil.TypeNumber, minKey: int64(1), maxKey: int64(100), weight: 10},
		{bsonType: bsonutil.TypeString, minKey: "a", maxKey: "z", weight: 9},
		{bsonType: bsonutil.TypeBinary, minKey: primitive.Binary{Data: []byte{1}}, maxKey: primitive.Binary{Data: []byte{1, 2}}, weight: 9},
		{bsonType: bsonutil.TypeObjectID, minKey: oidMin, maxKey: oidMax, weight: 9},
		{bsonType: bsonutil.TypeDate, minKey: primitive.DateTime(1), maxKey: primitive.DateTime(100), weight: 9},
	}
	fiveAlloc := allocateSplitsAcrossTypes(fiveTypes, 8)
	sumFive := 0
	for bType, n := range fiveAlloc {
		if n < 1 {
			t.Errorf("type %s got %d splits, want >= 1", bType, n)
		}
		sumFive += n
	}
	if sumFive != 8 {
		t.Errorf("allocateSplitsAcrossTypes(5 types, 8) sum = %d, want 8 (map=%v)", sumFive, fiveAlloc)
	}

	t.Run("empty_active_types", func(t *testing.T) {
		alloc := allocateSplitsAcrossTypes(nil, 10)
		if len(alloc) != 0 {
			t.Errorf("allocateSplitsAcrossTypes(nil, 10) = %v, want empty map", alloc)
		}
	})

	t.Run("target_splits_at_or_below_active_type_count", func(t *testing.T) {
		alloc := allocateSplitsAcrossTypes(fiveTypes, 3)
		for _, tb := range fiveTypes {
			if alloc[tb.bsonType] != 1 {
				t.Errorf("alloc[%s] = %d, want 1", tb.bsonType, alloc[tb.bsonType])
			}
		}
	})

	t.Run("all_fixed_types_keep_one_split_each", func(t *testing.T) {
		fixedOnly := []typeBounds{
			{bsonType: bsonutil.TypeBool, minKey: false, maxKey: true, weight: 500},
			{bsonType: bsonutil.TypeString, minKey: "only", maxKey: "only", weight: 500},
		}
		alloc := allocateSplitsAcrossTypes(fixedOnly, 16)
		if alloc[bsonutil.TypeBool] != 1 || alloc[bsonutil.TypeString] != 1 {
			t.Errorf("alloc = %v, want 1 split for each fixed type", alloc)
		}
	})

	t.Run("positive_rounding_drift_awarded_to_heaviest_type", func(t *testing.T) {
		// With target=10 and weights 34, 33, 33: rounded shares are 3, 3, 3 (sum=9);
		// remaining +1 must go to the heaviest type (objectId).
		threeTypes := []typeBounds{
			{bsonType: bsonutil.TypeObjectID, minKey: oidMin, maxKey: oidMax, weight: 34},
			{bsonType: bsonutil.TypeString, minKey: "a", maxKey: "z", weight: 33},
			{bsonType: bsonutil.TypeNumber, minKey: int64(1), maxKey: int64(100), weight: 33},
		}
		alloc := allocateSplitsAcrossTypes(threeTypes, 10)
		if alloc[bsonutil.TypeObjectID] != 4 || alloc[bsonutil.TypeString] != 3 || alloc[bsonutil.TypeNumber] != 3 {
			t.Errorf("alloc = %v, want objectId=4 string=3 number=3", alloc)
		}
	})

	t.Run("non_positive_weights_clamped_to_1", func(t *testing.T) {
		zeroWeights := []typeBounds{
			{bsonType: bsonutil.TypeString, minKey: "a", maxKey: "z", weight: 0},
			{bsonType: bsonutil.TypeNumber, minKey: int64(1), maxKey: int64(100), weight: -5},
		}
		alloc := allocateSplitsAcrossTypes(zeroWeights, 6)
		if alloc[bsonutil.TypeString] != 3 || alloc[bsonutil.TypeNumber] != 3 {
			t.Errorf("alloc = %v, want equal clamping string=3 number=3", alloc)
		}
	})
}
