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

package bsonutil_test

import (
	"bytes"
	"math"
	"testing"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/bsonutil"
	"github.com/google/go-cmp/cmp"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

func mustMarshalRaw(t *testing.T, doc bson.D) bson.Raw {
	t.Helper()
	raw, err := bson.Marshal(doc)
	if err != nil {
		t.Fatalf("bson.Marshal(%v) failed: %v", doc, err)
	}
	return bson.Raw(raw)
}

func TestLookupID_And_ExtractID(t *testing.T) {
	oid := mustObjectID(t, "65f000010000000000000001")
	orderedComposite := bson.D{{Key: "z", Value: int32(2)}, {Key: "a", Value: int32(1)}}
	rawScalar := mustMarshalRaw(t, bson.D{{Key: "_id", Value: oid}, {Key: "v", Value: 1}})
	rawComposite := mustMarshalRaw(t, bson.D{{Key: "_id", Value: orderedComposite}})
	rawArray := mustMarshalRaw(t, bson.D{{Key: "_id", Value: bson.A{"x", int32(2)}}})
	rawNull := mustMarshalRaw(t, bson.D{{Key: "_id", Value: primitive.Null{}}})
	rawUndefined := mustMarshalRaw(t, bson.D{{Key: "_id", Value: primitive.Undefined{}}})
	rawMissing := mustMarshalRaw(t, bson.D{{Key: "name", Value: "no-id"}})

	tests := []struct {
		name   string
		doc    any
		wantID any
		wantOK bool
	}{
		{name: "bson_d_present", doc: bson.D{{Key: "a", Value: 1}, {Key: "_id", Value: "d1"}}, wantID: "d1", wantOK: true},
		{name: "bson_d_explicit_nil", doc: bson.D{{Key: "_id", Value: nil}}, wantID: nil, wantOK: true},
		{name: "bson_d_missing", doc: bson.D{{Key: "a", Value: 1}}, wantID: nil, wantOK: false},
		{name: "bson_m_present", doc: bson.M{"_id": int32(7), "a": 1}, wantID: int32(7), wantOK: true},
		{name: "bson_m_explicit_nil", doc: bson.M{"_id": nil}, wantID: nil, wantOK: true},
		{name: "bson_m_missing", doc: bson.M{"a": 1}, wantID: nil, wantOK: false},
		{name: "go_map_present", doc: map[string]any{"_id": "m1"}, wantID: "m1", wantOK: true},
		{name: "go_map_missing", doc: map[string]any{"a": 1}, wantID: nil, wantOK: false},
		{name: "raw_scalar", doc: rawScalar, wantID: oid, wantOK: true},
		{name: "bytes_scalar", doc: []byte(rawScalar), wantID: oid, wantOK: true},
		{name: "raw_embedded_doc_preserves_order", doc: rawComposite, wantID: orderedComposite, wantOK: true},
		{name: "raw_array", doc: rawArray, wantID: bson.A{"x", int32(2)}, wantOK: true},
		{name: "raw_explicit_null", doc: rawNull, wantID: nil, wantOK: true},
		{name: "raw_explicit_undefined", doc: rawUndefined, wantID: nil, wantOK: true},
		{name: "raw_missing", doc: rawMissing, wantID: nil, wantOK: false},
		{name: "nil_doc", doc: nil, wantID: nil, wantOK: false},
		{name: "unsupported_doc", doc: "not-a-doc", wantID: nil, wantOK: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotID, gotOK := bsonutil.LookupID(tc.doc)
			if gotOK != tc.wantOK {
				t.Fatalf("LookupID(%T) ok = %v, want %v (id=%#v)", tc.doc, gotOK, tc.wantOK, gotID)
			}
			if diff := cmp.Diff(tc.wantID, gotID); diff != "" {
				t.Errorf("LookupID(%T) id mismatch (-want +got):\n%s", tc.doc, diff)
			}
			if diff := cmp.Diff(tc.wantID, bsonutil.ExtractID(tc.doc)); diff != "" {
				t.Errorf("ExtractID(%T) mismatch (-want +got):\n%s", tc.doc, diff)
			}
		})
	}
}

func TestComparableIDKey_BinarySafetyAndNoCrossTypeCollisions(t *testing.T) {
	if got := bsonutil.ComparableIDKey(nil); got != "<nil>" {
		t.Errorf("ComparableIDKey(nil) = %q, want %q", got, "<nil>")
	}

	uuidBin := primitive.Binary{Subtype: 0x04, Data: []byte("12345678-1234-1234-1234-123456789abc")}
	genericBin := primitive.Binary{Subtype: 0x00, Data: []byte("12345678-1234-1234-1234-123456789abc")}
	rawBytes := []byte("12345678-1234-1234-1234-123456789abc")

	// Equivalent subtype-0 Binary and []byte share the same BSON representation.
	if bsonutil.ComparableIDKey(genericBin) != bsonutil.ComparableIDKey(rawBytes) {
		t.Errorf("ComparableIDKey(Binary{0x00}) != ComparableIDKey([]byte) for identical payload")
	}

	// Distinct BSON types or subtypes must map to distinct, map-safe keys.
	distinct := map[string]any{
		"nil":        nil,
		"null":       primitive.Null{},
		"string":     "100",
		"int32":      int32(100),
		"int64":      int64(100),
		"float64":    float64(100.0),
		"objectId":   mustObjectID(t, "65f000010000000000000001"),
		"uuidBin":    uuidBin,
		"genericBin": genericBin,
		"doc":        bson.D{{Key: "a", Value: int32(1)}},
		"array":      bson.A{int32(1)},
	}

	seen := make(map[string]string, len(distinct))
	for label, val := range distinct {
		key := bsonutil.ComparableIDKey(val)
		if key == "" {
			t.Fatalf("ComparableIDKey(%s) returned empty string", label)
		}
		if prev, dup := seen[key]; dup {
			t.Errorf("ComparableIDKey collision between %s and %s (key=%q)", label, prev, key)
		}
		seen[key] = label
	}

	// Unmarshalable values fall back without panicking.
	if fallback := bsonutil.ComparableIDKey(func() {}); fallback == "" {
		t.Errorf("ComparableIDKey(func) returned empty string, want non-empty fallback")
	}
}

func TestIsValidFirestoreID(t *testing.T) {
	dec := mustDecimal128(t, "12.34")

	tests := []struct {
		name string
		id   any
		want bool
	}{
		// Top-level scalar types.
		{name: "objectId", id: mustObjectID(t, "65f000010000000000000001"), want: true},
		{name: "string", id: "user-1", want: true},
		{name: "top_level_reserved_looking_string", id: "__fs_top__", want: true},
		{name: "int", id: 1, want: true},
		{name: "int32", id: int32(1), want: true},
		{name: "int64", id: int64(1), want: true},
		{name: "float32", id: float32(1.5), want: true},
		{name: "float64", id: float64(1.5), want: true},
		{name: "bool", id: true, want: true},
		{name: "binary", id: primitive.Binary{Subtype: 0x04, Data: []byte{1}}, want: true},
		{name: "bytes", id: []byte{1, 2}, want: true},

		// Top-level unsupported types.
		{name: "nil", id: nil, want: false},
		{name: "null", id: primitive.Null{}, want: false},
		{name: "datetime", id: primitive.DateTime(1700000000000), want: false},
		{name: "timestamp", id: primitive.Timestamp{T: 1, I: 1}, want: false},
		{name: "decimal128", id: dec, want: false},
		{name: "regex", id: primitive.Regex{Pattern: "^a"}, want: false},
		{name: "minKey", id: primitive.MinKey{}, want: false},
		{name: "maxKey", id: primitive.MaxKey{}, want: false},
		{name: "top_level_array_bson_a", id: bson.A{1, 2}, want: false},
		{name: "top_level_array_slice", id: []any{1, 2}, want: false},

		// Valid composite IDs across bson.D, bson.M, map[string]any, and nested arrays.
		{
			name: "valid_composite_bson_d",
			id: bson.D{
				{Key: "tenant", Value: "acme"},
				{Key: "seq", Value: int64(42)},
				{Key: "tags", Value: bson.A{"__empty__", "____", "__r:ok__", "__r::x__", "__r:abcd:e__"}},
				{Key: "__ok__", Value: true},
				{Key: "__a__", Value: []byte{1}},
				{Key: "__:x__", Value: float64(1.25)},
				{Key: "__abcd:e__", Value: mustObjectID(t, "65f000010000000000000001")},
			},
			want: true,
		},
		{
			name: "valid_composite_bson_m",
			id:   bson.M{"k": "v", "nested": map[string]any{"arr": []any{int32(1), "ok"}}},
			want: true,
		},
		{
			name: "valid_composite_go_map",
			id:   map[string]any{"a": bson.M{"b": bson.D{{Key: "c", Value: false}}}},
			want: true,
		},

		// Reserved composite keys.
		{name: "key_dollar_prefix", id: bson.D{{Key: "$a", Value: 1}}, want: false},
		{name: "key_id_reserved", id: bson.D{{Key: "_id", Value: 1}}, want: false},
		{name: "key_dunder_fs_prefix", id: bson.D{{Key: "__fs_meta__", Value: 1}}, want: false},
		{name: "key_dunder_colon_idx1", id: bson.D{{Key: "__a:b__", Value: 1}}, want: false},
		{name: "key_dunder_colon_idx2", id: bson.D{{Key: "__ab:c__", Value: 1}}, want: false},
		{name: "key_dunder_colon_idx3", id: bson.D{{Key: "__abc:d__", Value: 1}}, want: false},
		{name: "map_key_reserved", id: bson.M{"$bad": 1}, want: false},

		// Reserved composite string values.
		{name: "val_dunder_single_char", id: bson.D{{Key: "k", Value: "__x__"}}, want: false},
		{name: "val_dunder_word", id: bson.D{{Key: "k", Value: "__reserved__"}}, want: false},
		{name: "val_dunder_r_fs", id: bson.D{{Key: "k", Value: "__r:fs_x__"}}, want: false},
		{name: "val_dunder_r_colon_idx1", id: bson.D{{Key: "k", Value: "__r:a:b__"}}, want: false},
		{name: "val_dunder_r_colon_idx2", id: bson.D{{Key: "k", Value: "__r:ab:c__"}}, want: false},
		{name: "val_dunder_r_colon_idx3", id: bson.D{{Key: "k", Value: "__r:abc:d__"}}, want: false},
		{name: "val_dunder_in_nested_array", id: bson.D{{Key: "arr", Value: bson.A{"ok", "__bad__"}}}, want: false},

		// Unsupported nested value types inside composite IDs.
		{name: "nested_nil", id: bson.D{{Key: "k", Value: nil}}, want: false},
		{name: "nested_null", id: bson.D{{Key: "k", Value: primitive.Null{}}}, want: false},
		{name: "nested_datetime", id: bson.D{{Key: "k", Value: primitive.DateTime(1)}}, want: false},
		{name: "nested_timestamp", id: bson.D{{Key: "k", Value: primitive.Timestamp{T: 1, I: 1}}}, want: false},
		{name: "nested_decimal128", id: bson.D{{Key: "k", Value: dec}}, want: false},
		{name: "nested_regex", id: bson.D{{Key: "k", Value: primitive.Regex{Pattern: "^a"}}}, want: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := bsonutil.IsValidFirestoreID(tc.id); got != tc.want {
				t.Errorf("IsValidFirestoreID(%#v) = %v, want %v", tc.id, got, tc.want)
			}
		})
	}
}

func TestIsValidFirestoreID_NestingDepthBoundary(t *testing.T) {
	buildNestedD := func(levels int, leaf any) bson.D {
		cur := leaf
		for i := 1; i < levels; i++ {
			cur = bson.D{{Key: "n", Value: cur}}
		}
		return cur.(bson.D)
	}
	buildNestedM := func(levels int, leaf any) bson.M {
		cur := leaf
		for i := 1; i < levels; i++ {
			cur = bson.M{"n": cur}
		}
		return cur.(bson.M)
	}

	if !bsonutil.IsValidFirestoreID(buildNestedD(bsonutil.MaxCompositeIDDepth, bson.A{})) {
		t.Errorf("IsValidFirestoreID(bson.D->bson.A depth=%d) = false, want true", bsonutil.MaxCompositeIDDepth)
	}
	if bsonutil.IsValidFirestoreID(buildNestedD(bsonutil.MaxCompositeIDDepth+1, bson.A{})) {
		t.Errorf("IsValidFirestoreID(bson.D->bson.A depth=%d) = true, want false", bsonutil.MaxCompositeIDDepth+1)
	}
	if bsonutil.IsValidFirestoreID(buildNestedD(bsonutil.MaxCompositeIDDepth+1, bson.D{})) {
		t.Errorf("IsValidFirestoreID(bson.D->bson.D depth=%d) = true, want false", bsonutil.MaxCompositeIDDepth+1)
	}
	if !bsonutil.IsValidFirestoreID(buildNestedM(bsonutil.MaxCompositeIDDepth, []any{})) {
		t.Errorf("IsValidFirestoreID(bson.M->slice depth=%d) = false, want true", bsonutil.MaxCompositeIDDepth)
	}
	if bsonutil.IsValidFirestoreID(buildNestedM(bsonutil.MaxCompositeIDDepth+1, []any{})) {
		t.Errorf("IsValidFirestoreID(bson.M->slice depth=%d) = true, want false", bsonutil.MaxCompositeIDDepth+1)
	}
	if bsonutil.IsValidFirestoreID(buildNestedM(bsonutil.MaxCompositeIDDepth+1, bson.M{})) {
		t.Errorf("IsValidFirestoreID(bson.M->bson.M depth=%d) = true, want false", bsonutil.MaxCompositeIDDepth+1)
	}
}

func TestSerializeIDDeterministically(t *testing.T) {
	tests := []struct {
		name string
		id   any
		want string
	}{
		{name: "nil", id: nil, want: "_converted:null"},
		{name: "primitive_null", id: primitive.Null{}, want: "_converted:null"},
		{name: "datetime", id: primitive.DateTime(1700000000000), want: "_converted:datetime:1700000000000"},
		{name: "timestamp", id: primitive.Timestamp{T: 100, I: 2}, want: "_converted:timestamp:100_2"},
		{name: "decimal128", id: mustDecimal128(t, "123.45"), want: "_converted:decimal128:123.45"},
		{
			name: "bson_d_preserves_insertion_order",
			id:   bson.D{{Key: "z", Value: 1}, {Key: "a", Value: 2}},
			want: `_converted:document:{"z":1,"a":2}`,
		},
		{
			name: "bson_m_sorts_keys",
			id:   bson.M{"z": 1, "a": 2},
			want: `_converted:document:{"a":2,"z":1}`,
		},
		{
			name: "go_map_sorts_keys",
			id:   map[string]any{"z": 1, "a": 2},
			want: `_converted:document:{"a":2,"z":1}`,
		},
		{
			name: "non_finite_floats_and_null_in_doc",
			id: bson.D{
				{Key: "nan64", Value: math.NaN()},
				{Key: "pinf64", Value: math.Inf(1)},
				{Key: "ninf64", Value: math.Inf(-1)},
				{Key: "nan32", Value: float32(math.NaN())},
				{Key: "pinf32", Value: float32(math.Inf(1))},
				{Key: "ninf32", Value: float32(math.Inf(-1))},
				{Key: "finite32", Value: float32(1.5)},
				{Key: "nul", Value: primitive.Null{}},
				{Key: "nilv", Value: nil},
			},
			want: `_converted:document:{"nan64":"NaN","pinf64":"Infinity","ninf64":"-Infinity","nan32":"NaN","pinf32":"Infinity","ninf32":"-Infinity","finite32":1.5,"nul":null,"nilv":null}`,
		},
		{
			name: "bson_a_nested_containers",
			id: bson.A{
				bson.D{{Key: "b", Value: 1}, {Key: "a", Value: 2}},
				bson.M{"b": 1, "a": 2},
				[]any{math.NaN(), primitive.Null{}},
			},
			want: `_converted:array:[{"b":1,"a":2},{"a":2,"b":1},["NaN",null]]`,
		},
		{
			name: "any_slice_array",
			id:   []any{"x", 1, true},
			want: `_converted:array:["x",1,true]`,
		},
		{
			name: "fallback_regex",
			id:   primitive.Regex{Pattern: "^a", Options: "i"},
			want: `_converted:primitive.Regex:{"pattern": "^a", "options": "i"}`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := bsonutil.SerializeIDDeterministically(tc.id); got != tc.want {
				t.Errorf("SerializeIDDeterministically(%#v) = %q, want %q", tc.id, got, tc.want)
			}
		})
	}
}

func TestCloneWithConvertedID_NilCallbackDoesNotPanic(t *testing.T) {
	raw := mustMarshalRaw(t, bson.D{{Key: "_id", Value: primitive.DateTime(1000)}})
	docs := []any{
		bson.D{{Key: "_id", Value: primitive.DateTime(1000)}},
		bson.M{"_id": primitive.DateTime(1000)},
		map[string]any{"_id": primitive.DateTime(1000)},
		raw,
		[]byte(raw),
		nil,
	}

	for _, doc := range docs {
		conv := bsonutil.CloneWithConvertedID(doc, nil)
		if conv.Converted {
			t.Errorf("CloneWithConvertedID(%T, nil).Converted = true, want false", doc)
		}
		if diff := cmp.Diff(doc, conv.Doc); diff != "" {
			t.Errorf("CloneWithConvertedID(%T, nil).Doc mismatch (-want +got):\n%s", doc, diff)
		}
	}
}

func TestCloneWithConvertedID_NoInputMutation(t *testing.T) {
	always := func(any) bool { return true }
	invalidOnly := func(id any) bool { return !bsonutil.IsValidFirestoreID(id) }
	dt := primitive.DateTime(1700000000000)
	wantNewID := "_converted:datetime:1700000000000"

	t.Run("bson_d_shallow_clone", func(t *testing.T) {
		orig := bson.D{{Key: "_id", Value: dt}, {Key: "name", Value: "alice"}}
		conv := bsonutil.CloneWithConvertedID(orig, invalidOnly)
		if !conv.Converted || conv.OrigID != dt || conv.NewID != wantNewID {
			t.Fatalf("CloneWithConvertedID(bson.D) = %+v, want converted=%v orig=%v new=%q", conv, true, dt, wantNewID)
		}
		if orig[0].Value != dt {
			t.Errorf("input bson.D was mutated: orig[0].Value = %#v, want %#v", orig[0].Value, dt)
		}
		wantDoc := bson.D{{Key: "_id", Value: wantNewID}, {Key: "name", Value: "alice"}}
		if diff := cmp.Diff(wantDoc, conv.Doc); diff != "" {
			t.Errorf("converted bson.D mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("bson_m_shallow_clone", func(t *testing.T) {
		orig := bson.M{"_id": dt, "name": "alice"}
		conv := bsonutil.CloneWithConvertedID(orig, invalidOnly)
		if !conv.Converted || conv.OrigID != dt || conv.NewID != wantNewID {
			t.Fatalf("CloneWithConvertedID(bson.M) = %+v, want converted", conv)
		}
		if orig["_id"] != dt {
			t.Errorf("input bson.M was mutated: orig[_id] = %#v, want %#v", orig["_id"], dt)
		}
		wantDoc := bson.M{"_id": wantNewID, "name": "alice"}
		if diff := cmp.Diff(wantDoc, conv.Doc); diff != "" {
			t.Errorf("converted bson.M mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("go_map_shallow_clone", func(t *testing.T) {
		orig := map[string]any{"_id": dt, "name": "alice"}
		conv := bsonutil.CloneWithConvertedID(orig, invalidOnly)
		if !conv.Converted || conv.OrigID != dt || conv.NewID != wantNewID {
			t.Fatalf("CloneWithConvertedID(map) = %+v, want converted", conv)
		}
		if orig["_id"] != dt {
			t.Errorf("input map was mutated: orig[_id] = %#v, want %#v", orig["_id"], dt)
		}
		wantDoc := map[string]any{"_id": wantNewID, "name": "alice"}
		if diff := cmp.Diff(wantDoc, conv.Doc); diff != "" {
			t.Errorf("converted map mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("raw_and_bytes_conversion_and_passthrough", func(t *testing.T) {
		validBytes := []byte(mustMarshalRaw(t, bson.D{{Key: "_id", Value: int32(5)}, {Key: "v", Value: "ok"}}))
		convValid := bsonutil.CloneWithConvertedID(validBytes, invalidOnly)
		if convValid.Converted {
			t.Fatalf("CloneWithConvertedID(valid []byte).Converted = true, want false")
		}
		gotBytes, ok := convValid.Doc.([]byte)
		if !ok || !bytes.Equal(gotBytes, validBytes) {
			t.Errorf("unconverted []byte should keep concrete []byte type and content, got %T", convValid.Doc)
		}

		invalidRaw := mustMarshalRaw(t, bson.D{{Key: "_id", Value: dt}, {Key: "v", Value: "ok"}})
		snapshot := bytes.Clone(invalidRaw)
		convInvalid := bsonutil.CloneWithConvertedID(invalidRaw, invalidOnly)
		if !convInvalid.Converted || convInvalid.NewID != wantNewID {
			t.Fatalf("CloneWithConvertedID(bson.Raw) = %+v, want converted with %q", convInvalid, wantNewID)
		}
		if !bytes.Equal(invalidRaw, snapshot) {
			t.Errorf("input bson.Raw bytes were mutated")
		}
		wantDoc := bson.D{{Key: "_id", Value: wantNewID}, {Key: "v", Value: "ok"}}
		if diff := cmp.Diff(wantDoc, convInvalid.Doc); diff != "" {
			t.Errorf("converted bson.Raw doc mismatch (-want +got):\n%s", diff)
		}

		convInvalidBytes := bsonutil.CloneWithConvertedID([]byte(invalidRaw), invalidOnly)
		if !convInvalidBytes.Converted || convInvalidBytes.NewID != wantNewID {
			t.Fatalf("CloneWithConvertedID([]byte) = %+v, want converted with %q", convInvalidBytes, wantNewID)
		}
		if diff := cmp.Diff(wantDoc, convInvalidBytes.Doc); diff != "" {
			t.Errorf("converted []byte doc mismatch (-want +got):\n%s", diff)
		}
	})

	t.Run("string_id_always_skipped", func(t *testing.T) {
		called := false
		shouldConvert := func(any) bool {
			called = true
			return true
		}
		docs := []any{
			bson.D{{Key: "_id", Value: "already-string"}},
			bson.M{"_id": "already-string"},
			map[string]any{"_id": "already-string"},
			mustMarshalRaw(t, bson.D{{Key: "_id", Value: "already-string"}}),
		}
		for _, doc := range docs {
			conv := bsonutil.CloneWithConvertedID(doc, shouldConvert)
			if conv.Converted {
				t.Errorf("CloneWithConvertedID(%T with string _id).Converted = true, want false", doc)
			}
		}
		if called {
			t.Errorf("shouldConvert callback was invoked for string _id, want skipped")
		}
	})

	t.Run("missing_id_and_malformed_raw_unconverted", func(t *testing.T) {
		docs := []any{
			bson.D{{Key: "name", Value: "no-id"}},
			bson.M{"name": "no-id"},
			map[string]any{"name": "no-id"},
			mustMarshalRaw(t, bson.D{{Key: "name", Value: "no-id"}}),
			bson.Raw{0x01, 0x02},
			"unsupported",
		}
		for _, doc := range docs {
			conv := bsonutil.CloneWithConvertedID(doc, always)
			if conv.Converted {
				t.Errorf("CloneWithConvertedID(%T without valid _id).Converted = true, want false", doc)
			}
		}
	})
}
