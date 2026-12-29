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
}
