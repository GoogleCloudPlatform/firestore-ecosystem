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

package inspector

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestInspectRawDocumentWithOptions_FlagOffInvarianceAndFlagOnHits(t *testing.T) {
	t.Parallel()

	longNestedKey := strings.Repeat("k", 1050)
	doc := bson.D{
		{Key: "_id", Value: bson.D{
			{Key: "tenant", Value: "acme"},
			{Key: "badDate", Value: bson.NewDateTimeFromTime(time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC))},
		}},
		{Key: "parentRef", Value: bson.D{
			{Key: "$ref", Value: "users"},
			{Key: "$id", Value: bson.NewObjectID()},
			{Key: "$db", Value: "auth"},
		}},
		{Key: "mapOrderRef", Value: bson.D{
			{Key: "$id", Value: "u-2"},
			{Key: "$ref", Value: "users"},
		}},
		{Key: "__fs_internal__", Value: 1},
		{Key: "__ab:reserved__", Value: 2},
		{Key: "__esc_key__", Value: 3},
		{Key: "__custom__", Value: 4}, // generic dunder, NOT reserved pattern
		{Key: "nested", Value: bson.D{
			{Key: longNestedKey, Value: "v"},
		}},
		{Key: "bceDate", Value: bson.NewDateTimeFromTime(time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC))},
		{Key: "farFutureDate", Value: bson.DateTime(253402300800000)}, // 10000-01-01T00:00:00Z
		{Key: "validDate", Value: bson.NewDateTimeFromTime(time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC))},
		{Key: "badRegexDup", Value: bson.Regex{Pattern: "^foo", Options: "ii"}},
		{Key: "badRegexFlag", Value: bson.Regex{Pattern: "^foo", Options: "il"}},
		{Key: "goodRegex", Value: bson.Regex{Pattern: "^foo", Options: "ims"}},
	}
	raw, err := bson.Marshal(doc)
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}
	// mongo-driver/v2 sorts regex options on marshal, so also test unsorted options directly.
	if isValidFirestoreRegexOptions("mi") {
		t.Fatalf("isValidFirestoreRegexOptions(\"mi\") = true, want false")
	}
	if !isValidFirestoreRegexOptions("imsux") {
		t.Fatalf("isValidFirestoreRegexOptions(\"imsux\") = false, want true")
	}

	// Flag-off: InspectRawDocument and InspectRawDocumentWithOptions(false) must be identical
	// and populate ZERO compatibility-only counters.
	offA := InspectRawDocument(raw)
	offB := InspectRawDocumentWithOptions(raw, InspectOptions{CheckCompatibility: false})
	if !reflect.DeepEqual(offA, offB) {
		t.Fatalf("flag-off reports differ:\nA=%+v\nB=%+v", offA, offB)
	}
	if offA.DBRefHits != 0 || offA.NestedLongFieldNameHits != 0 || offA.ReservedFieldNameHits != 0 ||
		offA.InvalidCompositeIDHits != 0 || offA.OutOfRangeDateHits != 0 || offA.InvalidRegexOptionHits != 0 {
		t.Fatalf("flag-off must keep all compatibility hit counters at 0, got %+v", offA)
	}

	// Flag-on: base shape metrics must match flag-off exactly, and all 6 compatibility counters fire.
	on := InspectRawDocumentWithOptions(raw, InspectOptions{CheckCompatibility: true})
	if !reflect.DeepEqual(on.Sample, offA.Sample) {
		t.Errorf("flag-on altered base DocShapeSample:\non =%+v\noff=%+v", on.Sample, offA.Sample)
	}
	if on.DBRefHits != 2 {
		t.Errorf("DBRefHits = %d, want 2", on.DBRefHits)
	}
	if on.NestedLongFieldNameHits != 1 {
		t.Errorf("NestedLongFieldNameHits = %d, want 1", on.NestedLongFieldNameHits)
	}
	if on.ReservedFieldNameHits != 3 {
		t.Errorf("ReservedFieldNameHits = %d, want 3 (__fs_*, __ab:*, __esc*)", on.ReservedFieldNameHits)
	}
	if on.DunderFieldNameHits != 4 {
		t.Errorf("DunderFieldNameHits = %d, want 4", on.DunderFieldNameHits)
	}
	if on.InvalidCompositeIDHits != 1 {
		t.Errorf("InvalidCompositeIDHits = %d, want 1 (Date inside composite _id)", on.InvalidCompositeIDHits)
	}
	if on.OutOfRangeDateHits != 2 {
		t.Errorf("OutOfRangeDateHits = %d, want 2 (BCE + year 10000)", on.OutOfRangeDateHits)
	}
	if on.InvalidRegexOptionHits != 2 {
		t.Errorf("InvalidRegexOptionHits = %d, want 2 (dup + unsupported flag)", on.InvalidRegexOptionHits)
	}
}

func TestInspectRawDocumentWithOptions_ValidCompositeIDAndBoolID(t *testing.T) {
	t.Parallel()

	doc := bson.D{
		{Key: "_id", Value: bson.D{
			{Key: "org", Value: "acme"},
			{Key: "seq", Value: int64(42)},
			{Key: "active", Value: true},
			{Key: "tags", Value: bson.A{"a", int32(1)}},
		}},
		{Key: "v", Value: 1},
	}
	raw, err := bson.Marshal(doc)
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}
	on := InspectRawDocumentWithOptions(raw, InspectOptions{CheckCompatibility: true})
	if on.InvalidCompositeIDHits != 0 {
		t.Errorf("valid composite _id triggered InvalidCompositeIDHits=%d", on.InvalidCompositeIDHits)
	}

	// Composite _id with reserved inner key or $ key must be flagged.
	badKeyDoc := bson.D{
		{Key: "_id", Value: bson.D{{Key: "$bad", Value: "x"}}},
	}
	rawBad, _ := bson.Marshal(badKeyDoc)
	if rep := InspectRawDocumentWithOptions(rawBad, InspectOptions{CheckCompatibility: true}); rep.InvalidCompositeIDHits != 1 {
		t.Errorf("$ key in composite _id: InvalidCompositeIDHits=%d, want 1", rep.InvalidCompositeIDHits)
	}

	// Native composite _id keys ("", "__esc__", nested >1000-byte key) are preserved untouched by
	// FieldTransformer and must NOT flag InvalidCompositeIDHits or leak into body-only transform counters.
	longIDKey := strings.Repeat("k", 1050)
	nativeIDDoc := bson.D{
		{Key: "_id", Value: bson.D{
			{Key: "", Value: int32(1)},
			{Key: "__esc__", Value: int32(2)},
			{Key: "sub", Value: bson.D{
				{Key: longIDKey, Value: "kept"},
			}},
		}},
		{Key: "ok", Value: "v"},
	}
	rawNative, err := bson.Marshal(nativeIDDoc)
	if err != nil {
		t.Fatalf("bson.Marshal(nativeIDDoc): %v", err)
	}
	repNative := InspectRawDocumentWithOptions(rawNative, InspectOptions{CheckCompatibility: true})
	if repNative.InvalidCompositeIDHits != 0 ||
		repNative.EmptyFieldNameHits != 0 ||
		repNative.NestedLongFieldNameHits != 0 ||
		repNative.ReservedFieldNameHits != 0 ||
		repNative.DBRefHits != 0 {
		t.Errorf("valid native composite _id leaked into compatibility/body counters: %+v", repNative)
	}

	// Reserved __fs_*__ key inside composite _id must still fail composite _id validation.
	reservedIDDoc := bson.D{
		{Key: "_id", Value: bson.D{{Key: "__fs_meta__", Value: "x"}}},
	}
	rawReserved, _ := bson.Marshal(reservedIDDoc)
	if rep := InspectRawDocumentWithOptions(rawReserved, InspectOptions{CheckCompatibility: true}); rep.InvalidCompositeIDHits != 1 || rep.ReservedFieldNameHits != 0 {
		t.Errorf("__fs_meta__ in composite _id: got invalidID=%d reservedBody=%d, want 1 and 0",
			rep.InvalidCompositeIDHits, rep.ReservedFieldNameHits)
	}

	// Out-of-range Date (scalar or composite) and invalid-option Regex inside _id must NOT leak
	// into body-only OutOfRangeDateHits / InvalidRegexOptionHits counters.
	scalarDateIDDoc := bson.D{
		{Key: "_id", Value: bson.NewDateTimeFromTime(time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC))},
		{Key: "ok", Value: 1},
	}
	rawScalarDate, err := bson.Marshal(scalarDateIDDoc)
	if err != nil {
		t.Fatalf("bson.Marshal(scalarDateIDDoc): %v", err)
	}
	repScalarDate := InspectRawDocumentWithOptions(rawScalarDate, InspectOptions{CheckCompatibility: true})
	if repScalarDate.Sample.IDType != "Date" || repScalarDate.OutOfRangeDateHits != 0 {
		t.Errorf("scalar out-of-range Date _id: got IDType=%q OutOfRangeDateHits=%d, want Date and 0",
			repScalarDate.Sample.IDType, repScalarDate.OutOfRangeDateHits)
	}

	compositeDateRegexIDDoc := bson.D{
		{Key: "_id", Value: bson.D{
			{Key: "d", Value: bson.NewDateTimeFromTime(time.Date(0, 1, 1, 0, 0, 0, 0, time.UTC))},
			{Key: "re", Value: bson.Regex{Pattern: "^foo", Options: "il"}},
		}},
		{Key: "ok", Value: 1},
	}
	rawCompDateRegex, err := bson.Marshal(compositeDateRegexIDDoc)
	if err != nil {
		t.Fatalf("bson.Marshal(compositeDateRegexIDDoc): %v", err)
	}
	repCompDateRegex := InspectRawDocumentWithOptions(rawCompDateRegex, InspectOptions{CheckCompatibility: true})
	if repCompDateRegex.InvalidCompositeIDHits != 1 ||
		repCompDateRegex.OutOfRangeDateHits != 0 ||
		repCompDateRegex.InvalidRegexOptionHits != 0 {
		t.Errorf("composite Date/Regex _id: got invalidID=%d outOfRangeDate=%d invalidRegex=%d, want 1/0/0",
			repCompDateRegex.InvalidCompositeIDHits, repCompDateRegex.OutOfRangeDateHits, repCompDateRegex.InvalidRegexOptionHits)
	}
}
