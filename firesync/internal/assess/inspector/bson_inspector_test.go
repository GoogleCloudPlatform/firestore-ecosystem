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
	"bytes"
	"fmt"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestInspectRawDocumentNestedAndEmptyContainers(t *testing.T) {
	doc := bson.D{
		{Key: "_id", Value: bson.NewObjectID()},
		{Key: "name", Value: "alice"},
		{Key: "count", Value: int32(42)},
		{Key: "total", Value: int64(9000)},
		{Key: "active", Value: true},
		{Key: "empty_arr", Value: bson.A{}},
		{Key: "empty_obj", Value: bson.D{}},
		{Key: "nested", Value: bson.D{
			{Key: "inner", Value: bson.D{
				{Key: "flag", Value: false},
			}},
		}},
		{Key: "tags", Value: bson.A{"alpha", "beta", "gamma"}},
	}
	raw, err := bson.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	rep := InspectRawDocument(raw)
	if rep.Sample.IDType != "ObjectID" {
		t.Fatalf("expected ObjectID, got %s", rep.Sample.IDType)
	}
	if rep.Sample.IDShape.ObjectIDCount != 1 {
		t.Fatalf("expected IDShape.ObjectIDCount=1, got %d", rep.Sample.IDShape.ObjectIDCount)
	}
	body := rep.Sample.BodyShape
	// Nested objects: empty_obj, nested, nested.inner => 3
	if body.NestedObjectCount != 3 {
		t.Fatalf("expected 3 nested objects, got %d", body.NestedObjectCount)
	}
	if body.EmptyObjectCount != 1 {
		t.Fatalf("expected 1 empty object, got %d", body.EmptyObjectCount)
	}
	if body.EmptyArrayCount != 1 {
		t.Fatalf("expected 1 empty array, got %d", body.EmptyArrayCount)
	}
	if body.Int32Count != 1 {
		t.Fatalf("expected 1 int32, got %d", body.Int32Count)
	}
	if body.Int64DoubleTimeCount != 1 {
		t.Fatalf("expected 1 int64/double/time, got %d", body.Int64DoubleTimeCount)
	}
	// Strings: "alice"(5) + "alpha"(5) + "beta"(4) + "gamma"(5) = 19 bytes across 4 strings
	if body.StringCount != 4 || body.StringUTF8Bytes != 19 {
		t.Fatalf("expected 4 strings / 19 bytes, got %d / %d", body.StringCount, body.StringUTF8Bytes)
	}
	if rep.Sample.MaxNestingDepth != 2 {
		t.Fatalf("MaxNestingDepth = %d, want 2 (nested -> inner -> scalar flag)", rep.Sample.MaxNestingDepth)
	}
}

func TestInspectRawDocumentNestingDepthBoundaryAndNestedMaxFieldValueBytes(t *testing.T) {
	buildNested := func(levels int) bson.Raw {
		var cur any = "leaf"
		for i := levels; i >= 1; i-- {
			cur = bson.D{{Key: fmt.Sprintf("l%d", i), Value: cur}}
		}
		raw, err := bson.Marshal(bson.D{
			{Key: "_id", Value: "doc_depth"},
			{Key: "root", Value: cur},
		})
		if err != nil {
			t.Fatalf("bson.Marshal(levels=%d): %v", levels, err)
		}
		return raw
	}

	// Flat document (no nested containers) -> depth 0.
	flatRaw, err := bson.Marshal(bson.D{{Key: "_id", Value: "flat"}, {Key: "a", Value: int32(1)}})
	if err != nil {
		t.Fatalf("bson.Marshal(flat): %v", err)
	}
	if got := InspectRawDocument(flatRaw).Sample.MaxNestingDepth; got != 0 {
		t.Errorf("InspectRawDocument(flat).MaxNestingDepth = %d, want 0", got)
	}

	// 20 nested embedded documents (root + l1..l19 -> l20:"leaf") must report depth 20.
	if got := InspectRawDocument(buildNested(20)).Sample.MaxNestingDepth; got != 20 {
		t.Errorf("InspectRawDocument(20 container levels).MaxNestingDepth = %d, want 20", got)
	}
	// 21 nested embedded documents must report depth 21.
	if got := InspectRawDocument(buildNested(21)).Sample.MaxNestingDepth; got != 21 {
		t.Errorf("InspectRawDocument(21 container levels).MaxNestingDepth = %d, want 21", got)
	}

	// Deeply nested large binary/string field value must update MaxFieldValueBytes recursively.
	bigStr := string(bytes.Repeat([]byte("x"), 4096))
	nestedBigRaw, err := bson.Marshal(bson.D{
		{Key: "_id", Value: "nested_big"},
		{Key: "short", Value: "hi"},
		{Key: "outer", Value: bson.D{
			{Key: "items", Value: bson.A{
				bson.D{{Key: "payload", Value: bigStr}},
			}},
		}},
	})
	if err != nil {
		t.Fatalf("bson.Marshal(nestedBig): %v", err)
	}
	if got := InspectRawDocument(nestedBigRaw).MaxFieldValueBytes; got != 4096 {
		t.Errorf("InspectRawDocument(nestedBig).MaxFieldValueBytes = %d, want 4096", got)
	}
}

func TestInspectIndexOnDocumentCompoundSameArraySubdocs(t *testing.T) {
	items := make(bson.A, 25)
	for i := 0; i < 25; i++ {
		elem := bson.D{{Key: "sku", Value: fmt.Sprintf("SKU-%03d", i)}}
		if i != 10 { // Omit qty on element 10 to verify null alignment.
			elem = append(elem, bson.E{Key: "qty", Value: int32(i + 1)})
		}
		if i < 2 {
			elem = append(elem, bson.E{Key: "tags", Value: bson.A{"t1", "t2"}})
		} else {
			elem = append(elem, bson.E{Key: "tags", Value: bson.A{"t1"}})
		}
		items[i] = elem
	}
	raw, err := bson.Marshal(bson.D{
		{Key: "_id", Value: "order_compound"},
		{Key: "region", Value: "us-central1"},
		{Key: "items", Value: items},
	})
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}

	// Compound index over same array of subdocs: 25 aligned entries, NOT 25*25=625!
	got := InspectIndexOnDocument(raw, "region_sku_qty", []string{"region", "items.sku", "items.qty"}, []string{"asc", "asc", "asc"}, false)
	if got.EntryCount != 25 || len(got.EntryShapes) != 25 {
		t.Fatalf("compound same-array EntryCount=%d len(EntryShapes)=%d, want 25 / 25", got.EntryCount, len(got.EntryShapes))
	}
	// Element 0 has region(str) + sku(str) + qty(int32).
	if got.EntryShapes[0].StringCount != 2 || got.EntryShapes[0].Int32Count != 1 {
		t.Errorf("EntryShapes[0] = %+v, want 2 strings and 1 int32", got.EntryShapes[0])
	}
	// Element 10 omitted qty -> region(str) + sku(str) + null(1).
	if got.EntryShapes[10].StringCount != 2 || got.EntryShapes[10].NullOrBoolCount != 1 || got.EntryShapes[10].Int32Count != 0 {
		t.Errorf("EntryShapes[10] = %+v, want 2 strings, 1 null, 0 int32", got.EntryShapes[10])
	}

	// Nested array inside subdocument: first 2 items have 2 tags, remaining 23 have 1 tag -> 2*2 + 23*1 = 27 entries!
	nestedArr := InspectIndexOnDocument(raw, "sku_tags", []string{"items.sku", "items.tags"}, []string{"asc", "asc"}, false)
	if nestedArr.EntryCount != 27 {
		t.Errorf("nested sub-array EntryCount = %d, want 27", nestedArr.EntryCount)
	}

	// Large array (> 4096) of subdocuments keeps true EntryCount without Cartesian overflow.
	bigItems := make(bson.A, 6000)
	for i := 0; i < 6000; i++ {
		bigItems[i] = bson.D{{Key: "sku", Value: "S"}, {Key: "qty", Value: int32(i)}}
	}
	bigRaw, err := bson.Marshal(bson.D{{Key: "_id", Value: "big_ord"}, {Key: "items", Value: bigItems}})
	if err != nil {
		t.Fatalf("bson.Marshal(big): %v", err)
	}
	bigSample := InspectIndexOnDocument(bigRaw, "big_sku_qty", []string{"items.sku", "items.qty"}, []string{"asc", "asc"}, false)
	if bigSample.EntryCount != 6000 {
		t.Errorf("big compound same-array EntryCount = %d, want 6000", bigSample.EntryCount)
	}
}

func TestInspectRawDocumentAllBSONTypesAndVectors(t *testing.T) {
	dec, err := bson.ParseDecimal128("12345.6789")
	if err != nil {
		t.Fatalf("ParseDecimal128: %v", err)
	}

	// BSON Binary Subtype 9 vectors:
	// 1. float32 (dtype=0x27, padding=0x00, 1536 * 4 = 6144 payload bytes -> 1536 dims)
	vecFloat32 := make([]byte, 2+1536*4)
	vecFloat32[0] = 0x27
	vecFloat32[1] = 0x00

	// 2. int8 (dtype=0x03, padding=0x00, 768 bytes -> 768 dims)
	vecInt8 := make([]byte, 2+768)
	vecInt8[0] = 0x03
	vecInt8[1] = 0x00

	// 3. packed_bit (dtype=0x10, padding=3, 16 bytes -> 16*8 - 3 = 125 dims)
	vecPacked := make([]byte, 2+16)
	vecPacked[0] = 0x10
	vecPacked[1] = 3

	// 4. empty vector (header only: 2 bytes -> 0 dims, EmptyVectorCount++)
	vecEmpty := []byte{0x27, 0x00}

	doc := bson.D{
		{Key: "_id", Value: bson.NewObjectID()},
		{Key: "null_f", Value: nil},
		{Key: "bool_f", Value: true},
		{Key: "min_f", Value: bson.MinKey{}},
		{Key: "max_f", Value: bson.MaxKey{}},
		{Key: "undef_f", Value: bson.Undefined{}},
		{Key: "i32_f", Value: int32(7)},
		{Key: "i64_f", Value: int64(8)},
		{Key: "dbl_f", Value: float64(3.14)},
		{Key: "dt_f", Value: bson.NewDateTimeFromTime(time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC))},
		{Key: "ts_f", Value: bson.Timestamp{T: 1700000000, I: 1}},
		{Key: "oid_f", Value: bson.NewObjectID()},
		{Key: "dec_f", Value: dec},
		{Key: "str_f", Value: "hello"},
		{Key: "bin0_f", Value: bson.Binary{Subtype: 0, Data: []byte("abcd")}},
		{Key: "bin4_f", Value: bson.Binary{Subtype: 4, Data: make([]byte, 16)}},
		{Key: "re_f", Value: bson.Regex{Pattern: "^abc.*$", Options: "im"}},
		{Key: "js_f", Value: bson.JavaScript("return 1;")},
		{Key: "sym_f", Value: bson.Symbol("sym1")},
		{Key: "cws_f", Value: bson.CodeWithScope{Code: "return x;", Scope: bson.D{{Key: "x", Value: int32(1)}}}},
		{Key: "dbp_f", Value: bson.DBPointer{DB: "app.ref", Pointer: bson.NewObjectID()}},
		{Key: "vec_f32", Value: bson.Binary{Subtype: 9, Data: vecFloat32}},
		{Key: "vec_i8", Value: bson.Binary{Subtype: 9, Data: vecInt8}},
		{Key: "vec_bit", Value: bson.Binary{Subtype: 9, Data: vecPacked}},
		{Key: "vec_empty", Value: bson.Binary{Subtype: 9, Data: vecEmpty}},
	}
	raw, err := bson.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal all-types doc: %v", err)
	}

	rep := InspectRawDocument(raw)
	b := rep.Sample.BodyShape

	if b.NullOrBoolCount != 5 {
		t.Errorf("NullOrBoolCount = %d, want 5 (null, bool, minkey, maxkey, undefined)", b.NullOrBoolCount)
	}
	if b.Int32Count != 1 {
		t.Errorf("Int32Count = %d, want 1", b.Int32Count)
	}
	if b.Int64DoubleTimeCount != 4 {
		t.Errorf("Int64DoubleTimeCount = %d, want 4 (int64, double, datetime, timestamp)", b.Int64DoubleTimeCount)
	}
	if b.ObjectIDCount != 1 {
		t.Errorf("ObjectIDCount = %d, want 1", b.ObjectIDCount)
	}
	if b.Decimal128Count != 1 {
		t.Errorf("Decimal128Count = %d, want 1", b.Decimal128Count)
	}
	// Strings: "hello"(5) + js "return 1;"(9) + sym "sym1"(4) = 18
	if b.StringCount != 3 || b.StringUTF8Bytes != 18 {
		t.Errorf("StringCount=%d StringUTF8Bytes=%d, want 3 / 18", b.StringCount, b.StringUTF8Bytes)
	}
	if b.BinaryBytes != 20 || b.BinaryNonZeroSubtypeCount != 1 {
		t.Errorf("BinaryBytes=%d BinaryNonZeroSubtypeCount=%d, want 20 / 1", b.BinaryBytes, b.BinaryNonZeroSubtypeCount)
	}
	if b.RegexCount != 1 || b.RegexUTF8Bytes != int64(len("^abc.*$")+len("im")) {
		t.Errorf("RegexCount=%d RegexUTF8Bytes=%d, want 1 / 9", b.RegexCount, b.RegexUTF8Bytes)
	}
	if b.VectorCount != 4 || b.EmptyVectorCount != 1 {
		t.Errorf("VectorCount=%d EmptyVectorCount=%d, want 4 / 1", b.VectorCount, b.EmptyVectorCount)
	}
	wantDims := 1536 + 768 + 125
	if b.VectorTotalDims != wantDims {
		t.Errorf("VectorTotalDims = %d, want %d", b.VectorTotalDims, wantDims)
	}
	if b.OtherBSONBytes <= 0 {
		t.Errorf("expected OtherBSONBytes > 0 for CodeWithScope + DBPointer, got %d", b.OtherBSONBytes)
	}
	for _, wantType := range []string{"Null", "Boolean", "MinKey", "MaxKey", "Undefined", "Int32", "Int64", "Double", "Date", "Timestamp", "ObjectID", "Decimal128", "String", "Binary", "Regex", "JavaScript", "Symbol", "JavaScriptWithScope", "DBPointer"} {
		if rep.BSONTypeCounts[wantType] < 1 {
			t.Errorf("BSONTypeCounts missing %q: %+v", wantType, rep.BSONTypeCounts)
		}
	}
}

func TestInspectRawDocumentFieldNameAndIDEdgeCases(t *testing.T) {
	// Test empty key, dunder key, dunder string _id, and invalid UTF-8 key + string _id.
	doc := bson.D{
		{Key: "_id", Value: "__reserved_id__"},
		{Key: "", Value: "empty_key_val"},
		{Key: "__dunder__", Value: int32(1)},
		{Key: "BADUTF8KEY", Value: "ok"},
	}
	raw, err := bson.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	// Replace ASCII placeholder "BADUTF8KEY" with invalid UTF-8 bytes of identical length (10 bytes).
	badKey := []byte{0xff, 0xfe, 'U', 'T', 'F', '8', '_', 'K', 'E', 'Y'}
	raw = bytes.Replace(raw, []byte("BADUTF8KEY"), badKey, 1)

	rep := InspectRawDocument(raw)
	if rep.EmptyFieldNameHits != 1 {
		t.Errorf("EmptyFieldNameHits = %d, want 1", rep.EmptyFieldNameHits)
	}
	if rep.DunderFieldNameHits != 1 {
		t.Errorf("DunderFieldNameHits = %d, want 1", rep.DunderFieldNameHits)
	}
	if rep.InvalidUTF8FieldHits != 1 {
		t.Errorf("InvalidUTF8FieldHits = %d, want 1", rep.InvalidUTF8FieldHits)
	}
	if !rep.IDDunder || rep.IDRawBytes != int64(len("__reserved_id__")) {
		t.Errorf("expected IDDunder=true and IDRawBytes=%d, got dunder=%v bytes=%d", len("__reserved_id__"), rep.IDDunder, rep.IDRawBytes)
	}

	// Invalid UTF-8 string _id
	docBadID, err := bson.Marshal(bson.D{{Key: "_id", Value: "BADID1"}})
	if err != nil {
		t.Fatal(err)
	}
	docBadID = bytes.Replace(docBadID, []byte("BADID1"), []byte{0xff, 0xfe, 'I', 'D', '0', '1'}, 1)
	repBadID := InspectRawDocument(docBadID)
	if !repBadID.IDInvalidUTF8 {
		t.Errorf("expected IDInvalidUTF8=true for non-UTF8 string _id")
	}

	// All _id types table
	dec, _ := bson.ParseDecimal128("42.5")
	idCases := []struct {
		name     string
		idVal    any
		wantType string
	}{
		{"ObjectID", bson.NewObjectID(), "ObjectID"},
		{"String", "order_123", "String"},
		{"Int32", int32(42), "Int32"},
		{"Int64", int64(9999999999), "Int64"},
		{"Double", float64(12.5), "Double"},
		{"Binary0", bson.Binary{Subtype: 0, Data: []byte("raw-id")}, "Binary"},
		{"BinaryUUID", bson.Binary{Subtype: 4, Data: make([]byte, 16)}, "Binary"},
		{"Document", bson.D{{Key: "tenant", Value: "t1"}, {Key: "seq", Value: int32(1)}}, "Document"},
		{"Date", bson.NewDateTimeFromTime(time.Unix(1700000000, 0)), "Date"},
		{"Null", nil, "Null"},
		{"Regex", bson.Regex{Pattern: "^x", Options: ""}, "Regex"},
		{"Array", bson.A{1, 2}, "Array"},
		{"Decimal128", dec, "Decimal128"},
	}
	for _, tc := range idCases {
		t.Run("ID_"+tc.name, func(t *testing.T) {
			b, err := bson.Marshal(bson.D{{Key: "_id", Value: tc.idVal}})
			if err != nil {
				t.Fatalf("marshal %s: %v", tc.name, err)
			}
			r := InspectRawDocument(b)
			if r.Sample.IDType != tc.wantType {
				t.Errorf("IDType = %q, want %q", r.Sample.IDType, tc.wantType)
			}
			if tc.name == "BinaryUUID" && (r.IDRawBytes != 16 || r.Sample.IDShape.BinaryNonZeroSubtypeCount != 1) {
				t.Errorf("UUID _id mismatch: bytes=%d nonzeroSub=%d", r.IDRawBytes, r.Sample.IDShape.BinaryNonZeroSubtypeCount)
			}
		})
	}
}

func TestInspectIndexOnDocumentStandardMultikeyTextGeo(t *testing.T) {
	doc := bson.D{
		{Key: "_id", Value: "doc_1"},
		{Key: "status", Value: "open"},
		{Key: "tags", Value: bson.A{"red", "blue", "green"}},
		{Key: "title", Value: "Hello World"},
		{Key: "loc", Value: bson.D{
			{Key: "type", Value: "Point"},
			{Key: "coordinates", Value: bson.A{-122.3, 47.6}},
		}},
	}
	raw, err := bson.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	// Multikey index
	mk := InspectIndexOnDocument(raw, "tags_1", []string{"tags"}, []string{"asc"}, false)
	if mk.EntryCount != 3 || len(mk.EntryShapes) != 3 {
		t.Fatalf("expected 3 multikey entries, got count=%d shapes=%d", mk.EntryCount, len(mk.EntryShapes))
	}
	if mk.EntryShapes[0].StringUTF8Bytes != 3 || mk.EntryShapes[2].StringUTF8Bytes != 5 {
		t.Fatalf("unexpected multikey string byte lengths: %+v", mk.EntryShapes)
	}

	// Text search index
	txt := InspectIndexOnDocument(raw, "title_text", []string{"title"}, []string{"text"}, false)
	if txt.EntryCount != 1 || txt.TextStringCount != 1 || txt.TextStringUTF8Bytes != 11 {
		t.Fatalf("unexpected text index sample: %+v", txt)
	}
	if txt.PresentFieldPathUTF8Bytes != 5 {
		t.Fatalf("expected field path bytes 5 (len(\"title\")), got %d", txt.PresentFieldPathUTF8Bytes)
	}

	// 2dsphere geo index
	geo := InspectIndexOnDocument(raw, "loc_2dsphere", []string{"loc"}, []string{"2dsphere"}, false)
	if geo.EntryCount != 1 || geo.GeoPointCount != 1 || geo.PresentFieldPathUTF8Bytes != 3 {
		t.Fatalf("unexpected geo index sample: %+v", geo)
	}

	// Sparse omitted index
	sp := InspectIndexOnDocument(raw, "missing_1", []string{"does_not_exist"}, []string{"asc"}, true)
	if sp.EntryCount != 0 {
		t.Fatalf("expected 0 entries for omitted sparse index, got %d", sp.EntryCount)
	}
}

func TestInspectIndexOnDocumentArrayOfObjectsMultikey(t *testing.T) {
	items := make(bson.A, 25)
	for i := 0; i < 25; i++ {
		items[i] = bson.D{
			{Key: "sku", Value: fmt.Sprintf("SKU-%03d", i)},
			{Key: "qty", Value: int32(i + 1)},
		}
	}
	doc := bson.D{
		{Key: "_id", Value: "order_1"},
		{Key: "items", Value: items},
	}
	raw, err := bson.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	vals := LookupPathAll(raw, []string{"items", "sku"})
	if len(vals) != 25 {
		t.Fatalf("LookupPathAll(items.sku) returned %d values, want 25", len(vals))
	}

	sample := InspectIndexOnDocument(raw, "items.sku_1", []string{"items.sku"}, []string{"asc"}, false)
	if sample.EntryCount != 25 {
		t.Fatalf("EntryCount = %d, want 25 (must not collapse array-of-objects fanout to 1)", sample.EntryCount)
	}
	if len(sample.EntryShapes) != 25 {
		t.Fatalf("len(EntryShapes) = %d, want 25", len(sample.EntryShapes))
	}
	for i, es := range sample.EntryShapes {
		if es.StringCount != 1 || es.StringUTF8Bytes != 7 {
			t.Fatalf("EntryShapes[%d] = %+v, want 1 string of 7 bytes", i, es)
		}
	}
}

func TestInspectIndexOnDocumentOverflowSumShapeNoTruncation(t *testing.T) {
	// 60-element mixed array: first 32 entries alternate strings (20B) and int32s (16 each),
	// remaining 28 overflow entries have 14 strings (20B each) and 14 int32s.
	arr := make(bson.A, 60)
	str20 := "01234567890123456789"
	for i := 0; i < 60; i++ {
		if i%2 == 0 {
			arr[i] = str20
		} else {
			arr[i] = int32(i)
		}
	}
	raw, err := bson.Marshal(bson.D{{Key: "_id", Value: "d1"}, {Key: "mixed", Value: arr}})
	if err != nil {
		t.Fatal(err)
	}

	sample := InspectIndexOnDocument(raw, "mixed_1", []string{"mixed"}, []string{"asc"}, false)
	if sample.EntryCount != 60 {
		t.Fatalf("EntryCount = %d, want 60", sample.EntryCount)
	}
	if len(sample.EntryShapes) != 32 {
		t.Fatalf("len(EntryShapes) = %d, want 32", len(sample.EntryShapes))
	}
	if sample.AvgEntryShape != nil {
		t.Errorf("AvgEntryShape should be nil when OverflowSumShape is populated, got %+v", sample.AvgEntryShape)
	}
	if sample.OverflowSumShape == nil || sample.OverflowEntryCount != 28 {
		t.Fatalf("OverflowSumShape=%+v OverflowEntryCount=%d, want non-nil / 28", sample.OverflowSumShape, sample.OverflowEntryCount)
	}
	// Exact un-divided sums across entries 32..59 (14 strings of 20 B + 14 int32s) — ZERO integer truncation!
	if sample.OverflowSumShape.StringCount != 14 || sample.OverflowSumShape.StringUTF8Bytes != 280 {
		t.Errorf("OverflowSumShape strings = %d / %d B, want 14 / 280 B",
			sample.OverflowSumShape.StringCount, sample.OverflowSumShape.StringUTF8Bytes)
	}
	if sample.OverflowSumShape.Int32Count != 14 {
		t.Errorf("OverflowSumShape Int32Count = %d, want 14", sample.OverflowSumShape.Int32Count)
	}
}

func TestInspectIndexOnDocumentPreservesEntryCountAbove4096(t *testing.T) {
	const totalElems = 50000
	arr := make(bson.A, totalElems)
	for i := 0; i < totalElems; i++ {
		arr[i] = int32(i)
	}
	raw, err := bson.Marshal(bson.D{{Key: "_id", Value: "big"}, {Key: "ids", Value: arr}})
	if err != nil {
		t.Fatal(err)
	}

	sample := InspectIndexOnDocument(raw, "ids_1", []string{"ids"}, []string{"asc"}, false)
	if sample.EntryCount != totalElems {
		t.Fatalf("EntryCount = %d, want true count %d (must not truncate at 4096)", sample.EntryCount, totalElems)
	}
	if len(sample.EntryShapes) != maxExactIndexEntriesPerSample {
		t.Fatalf("len(EntryShapes) = %d, want %d", len(sample.EntryShapes), maxExactIndexEntriesPerSample)
	}
	wantOverflowSampled := maxDetailedIndexEntries - maxExactIndexEntriesPerSample
	if sample.OverflowEntryCount != wantOverflowSampled || sample.OverflowSumShape == nil {
		t.Fatalf("OverflowEntryCount = %d, OverflowSumShape = %+v, want %d", sample.OverflowEntryCount, sample.OverflowSumShape, wantOverflowSampled)
	}
	if sample.OverflowSumShape.Int32Count != wantOverflowSampled {
		t.Errorf("OverflowSumShape.Int32Count = %d, want %d", sample.OverflowSumShape.Int32Count, wantOverflowSampled)
	}
}

func TestInspectIndexOnDocumentWildcardFullAndSubpath(t *testing.T) {
	doc := bson.D{
		{Key: "_id", Value: "doc_wc"},
		{Key: "a", Value: "alpha"},
		{Key: "b", Value: int32(10)},
		{Key: "metadata", Value: bson.D{
			{Key: "env", Value: "prod"},
			{Key: "region", Value: "us-west"},
			{Key: "labels", Value: bson.A{"blue", "green"}},
			{Key: "nested", Value: bson.D{{Key: "tier", Value: int32(1)}}},
		}},
		{Key: "empty_obj", Value: bson.D{}},
	}
	raw, err := bson.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}

	// Full wildcard "$**": a(1) + b(1) + metadata.{env,region,labels[0],labels[1],nested.tier}(5) + empty_obj(1) = 8 leaf entries (_id excluded).
	fullWC := InspectIndexOnDocument(raw, "$**_1", []string{"$**"}, []string{"wildcard"}, false)
	if fullWC.EntryCount != 8 {
		t.Fatalf("full wildcard EntryCount = %d, want 8", fullWC.EntryCount)
	}
	if len(fullWC.EntryShapes) != 8 {
		t.Fatalf("full wildcard len(EntryShapes) = %d, want 8", len(fullWC.EntryShapes))
	}

	// Subpath wildcard "metadata.$**": 5 leaf entries inside metadata.
	subWC := InspectIndexOnDocument(raw, "metadata.$**_1", []string{"metadata.$**"}, []string{"wildcard"}, false)
	if subWC.EntryCount != 5 {
		t.Fatalf("subpath wildcard EntryCount = %d, want 5", subWC.EntryCount)
	}

	// Wildcard text index "$**": "text" should sum all strings excluding _id ("alpha"=5, "prod"=4, "us-west"=7, "blue"=4, "green"=5 -> 5 strings, 25 B)
	// and PresentFieldPathUTF8Bytes MUST include ONLY string leaf paths ("a"=1, "metadata.env"=12, "metadata.region"=15, "metadata.labels"=15 x2 => 58 B),
	// excluding non-string paths ("b", "metadata.nested.tier", "empty_obj").
	txtWC := InspectIndexOnDocument(raw, "$**_text", []string{"$**"}, []string{"text"}, false)
	if txtWC.EntryCount != 1 || txtWC.TextStringCount != 5 || txtWC.TextStringUTF8Bytes != 25 {
		t.Fatalf("wildcard text index sample = %+v, want 5 strings / 25 B", txtWC)
	}
	wantStringPaths := int64(len("a") + len("metadata.env") + len("metadata.region") + 2*len("metadata.labels"))
	if txtWC.PresentFieldPathUTF8Bytes != wantStringPaths || txtWC.PresentFieldCount != 5 {
		t.Fatalf("wildcard text PresentFieldCount=%d PresentFieldPathUTF8Bytes=%d, want 5 / %d (must exclude non-string paths)",
			txtWC.PresentFieldCount, txtWC.PresentFieldPathUTF8Bytes, wantStringPaths)
	}
}

func TestInspectIndexOnDocumentGeoJSONShapesAndLegacyCoords(t *testing.T) {
	doc := bson.D{
		{Key: "_id", Value: "geo1"},
		{Key: "status", Value: "active"},
		{Key: "poly", Value: bson.D{
			{Key: "type", Value: "Polygon"},
			{Key: "coordinates", Value: bson.A{
				bson.A{bson.A{0.0, 0.0}, bson.A{0.0, 1.0}, bson.A{1.0, 1.0}, bson.A{1.0, 0.0}, bson.A{0.0, 0.0}},
			}},
		}},
		{Key: "multi_pt", Value: bson.D{
			{Key: "type", Value: "MultiPoint"},
			{Key: "coordinates", Value: bson.A{bson.A{-122.0, 47.0}, bson.A{-121.0, 46.0}, bson.A{-120.0, 45.0}}},
		}},
		{Key: "line", Value: bson.D{
			{Key: "type", Value: "LineString"},
			{Key: "coordinates", Value: bson.A{bson.A{0, 0}, bson.A{1, 1}}},
		}},
		{Key: "geom_coll", Value: bson.D{
			{Key: "type", Value: "GeometryCollection"},
			{Key: "geometries", Value: bson.A{
				bson.D{{Key: "type", Value: "Point"}, {Key: "coordinates", Value: bson.A{1.0, 2.0}}},
				bson.D{{Key: "type", Value: "LineString"}, {Key: "coordinates", Value: bson.A{bson.A{3.0, 4.0}, bson.A{5.0, 6.0}}}},
			}},
		}},
		{Key: "legacy_arr", Value: bson.A{-122.33, 47.61}},
		{Key: "legacy_obj", Value: bson.D{{Key: "lng", Value: -122.33}, {Key: "lat", Value: 47.61}}},
		{Key: "pt_array", Value: bson.A{
			bson.D{{Key: "type", Value: "Point"}, {Key: "coordinates", Value: bson.A{1.0, 1.0}}},
			bson.D{{Key: "type", Value: "Point"}, {Key: "coordinates", Value: bson.A{2.0, 2.0}}},
		}},
	}
	raw, err := bson.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		field    string
		keyType  string
		wantPts  int
		compound bool
	}{
		{"poly", "2dsphere", 5, false},
		{"multi_pt", "2dsphere", 3, false},
		{"line", "2dsphere", 2, false},
		{"geom_coll", "2dsphere", 3, false},
		{"legacy_arr", "2d", 1, false},
		{"legacy_obj", "2d", 1, false},
		{"pt_array", "2dsphere", 2, true},
	}
	for _, tc := range cases {
		t.Run(tc.field, func(t *testing.T) {
			fields := []string{tc.field}
			types := []string{tc.keyType}
			if tc.compound {
				fields = append(fields, "status")
				types = append(types, "asc")
			}
			got := InspectIndexOnDocument(raw, tc.field+"_idx", fields, types, false)
			if got.GeoPointCount != tc.wantPts {
				t.Errorf("field %s GeoPointCount = %d, want %d", tc.field, got.GeoPointCount, tc.wantPts)
			}
			if got.EntryCount < 1 {
				t.Errorf("field %s EntryCount = %d, want >= 1", tc.field, got.EntryCount)
			}
			if tc.compound && (got.NonTextValueShape == nil || got.NonTextValueShape.StringCount != 1) {
				t.Errorf("expected NonTextValueShape for compound geo index, got %+v", got.NonTextValueShape)
			}
		})
	}
}

func TestInspectIndexOnDocument_VectorIndexSingleEntry(t *testing.T) {
	emb := make(bson.A, 1536)
	for i := range emb {
		emb[i] = float64(i) * 0.001
	}
	// BSON Binary Subtype 9 float32 vector with 4 dims: 2 header bytes (0x27, 0x00) + 16 payload bytes.
	binVec := make([]byte, 2+4*4)
	binVec[0] = 0x27
	doc := bson.D{
		{Key: "_id", Value: "v1"},
		{Key: "embedding", Value: emb},
		{Key: "bin_embedding", Value: bson.Binary{Subtype: 9, Data: binVec}},
		{Key: "tenant", Value: "acme"},
	}
	raw, err := bson.Marshal(doc)
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}

	gotArr := InspectIndexOnDocument(raw, "vec_arr_idx", []string{"embedding", "tenant"}, []string{"vector", "asc"}, false)
	if gotArr.EntryCount != 1 || len(gotArr.EntryShapes) != 1 {
		t.Fatalf("InspectIndexOnDocument(float array vector) EntryCount=%d len(EntryShapes)=%d, want 1 / 1", gotArr.EntryCount, len(gotArr.EntryShapes))
	}
	if gotArr.EntryShapes[0].VectorCount != 1 || gotArr.EntryShapes[0].VectorTotalDims != 1536 {
		t.Errorf("InspectIndexOnDocument(float array vector) shape=%+v, want VectorCount=1 VectorTotalDims=1536", gotArr.EntryShapes[0])
	}
	if gotArr.EntryShapes[0].StringCount != 1 {
		t.Errorf("InspectIndexOnDocument(float array vector) filter StringCount=%d, want 1", gotArr.EntryShapes[0].StringCount)
	}

	gotBin := InspectIndexOnDocument(raw, "vec_bin_idx", []string{"bin_embedding"}, []string{"vector"}, false)
	if gotBin.EntryCount != 1 || len(gotBin.EntryShapes) != 1 || gotBin.EntryShapes[0].VectorCount != 1 || gotBin.EntryShapes[0].VectorTotalDims != 4 {
		t.Errorf("InspectIndexOnDocument(binary subtype 9 vector) = %+v, want EntryCount=1 VectorCount=1 VectorTotalDims=4", gotBin)
	}
}

func TestInspectIndexOnDocument_HashedEmptyKeyFieldsMultiVectorAndDecimal128(t *testing.T) {
	t.Parallel()

	// 1. Hashed secondary index stores an 8-byte int64 hash, not the full 4 KiB string.
	longStr := strings.Repeat("a", 4096)
	dec1, err := bson.ParseDecimal128("1.25")
	if err != nil {
		t.Fatalf("ParseDecimal128: %v", err)
	}
	dec2, err := bson.ParseDecimal128("2.50")
	if err != nil {
		t.Fatalf("ParseDecimal128: %v", err)
	}
	doc := bson.D{
		{Key: "_id", Value: "h1"},
		{Key: "tenant_payload", Value: longStr},
		{Key: "chunks", Value: bson.A{
			bson.D{{Key: "embedding", Value: bson.A{0.1, 0.2, 0.3}}},
			bson.D{{Key: "embedding", Value: bson.A{0.4, 0.5, 0.6}}},
		}},
		{Key: "dec_vec", Value: bson.A{dec1, dec2}},
	}
	raw, err := bson.Marshal(doc)
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}

	hashed := InspectIndexOnDocument(raw, "tenant_payload_hashed", []string{"tenant_payload"}, []string{"hashed"}, false)
	if hashed.EntryCount != 1 || len(hashed.EntryShapes) != 1 {
		t.Fatalf("hashed index = %+v, want EntryCount=1", hashed)
	}
	if hashed.EntryShapes[0].Int64DoubleTimeCount != 1 || hashed.EntryShapes[0].StringCount != 0 || hashed.MaxSingleEntryRawBytes != 8 {
		t.Errorf("hashed index shape = %+v MaxSingleEntryRawBytes=%d, want 1 int64 hash of 8 bytes",
			hashed.EntryShapes[0], hashed.MaxSingleEntryRawBytes)
	}

	// 2. Empty rawKeyFields returns EntryCount=0 rather than a synthetic 1-entry placeholder.
	empty := InspectIndexOnDocument(raw, "search_unknown", nil, []string{"search"}, false)
	if empty.EntryCount != 0 || len(empty.EntryShapes) != 0 {
		t.Errorf("empty keyFields sample = %+v, want EntryCount=0", empty)
	}

	// 3. Vector index on array of subdocuments inspects all embeddings, not just found[0].
	multiVec := InspectIndexOnDocument(raw, "chunks_vec_idx", []string{"chunks.embedding"}, []string{"vector"}, false)
	if multiVec.EntryCount != 1 || len(multiVec.EntryShapes) != 1 {
		t.Fatalf("multiVec = %+v, want EntryCount=1", multiVec)
	}
	if multiVec.EntryShapes[0].VectorCount != 2 || multiVec.EntryShapes[0].VectorTotalDims != 6 {
		t.Errorf("multiVec shape = %+v, want VectorCount=2 VectorTotalDims=6", multiVec.EntryShapes[0])
	}

	// 4. Decimal128 arrays count as numeric vectors via isNumericBSON.
	decVec := InspectIndexOnDocument(raw, "dec_vec_idx", []string{"dec_vec"}, []string{"vector"}, false)
	if decVec.EntryCount != 1 || len(decVec.EntryShapes) != 1 || decVec.EntryShapes[0].VectorCount != 1 || decVec.EntryShapes[0].VectorTotalDims != 2 {
		t.Errorf("decVec = %+v, want VectorCount=1 VectorTotalDims=2", decVec)
	}
}
