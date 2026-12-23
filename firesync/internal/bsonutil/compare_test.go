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
	stdcmp "cmp"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/bsonutil"
	"github.com/google/go-cmp/cmp"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

func mustObjectID(t *testing.T, hex string) primitive.ObjectID {
	t.Helper()
	oid, err := primitive.ObjectIDFromHex(hex)
	if err != nil {
		t.Fatalf("ObjectIDFromHex(%q) failed: %v", hex, err)
	}
	return oid
}

func mustDecimal128(t *testing.T, s string) primitive.Decimal128 {
	t.Helper()
	d, err := primitive.ParseDecimal128(s)
	if err != nil {
		t.Fatalf("ParseDecimal128(%q) failed: %v", s, err)
	}
	return d
}

func TestCompare_StrictCanonicalOrderByFamily(t *testing.T) {
	oidLow := mustObjectID(t, "65f0000100000000007fffff")
	oidMid := mustObjectID(t, "65f000010000000000800000")
	oidHigh := mustObjectID(t, "65f000018000000000000001")
	oidNextSec := mustObjectID(t, "65f000020000000000000001")

	jan := primitive.NewDateTimeFromTime(time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC))
	febTime := time.Date(2026, time.February, 1, 0, 0, 0, 0, time.UTC)
	mar := primitive.NewDateTimeFromTime(time.Date(2026, time.March, 1, 0, 0, 0, 0, time.UTC))

	// Each case lists strictly ascending values; we test full pairwise
	// reflexivity, antisymmetry, and transitivity across every pair (i, j).
	tests := []struct {
		name      string
		ascending []any
	}{
		{
			name: "numbers_above_53_bit_and_specials",
			ascending: []any{
				math.NaN(),
				math.Inf(-1),
				int64(math.MinInt64),
				mustDecimal128(t, "-9007199254740993"),
				float64(-9007199254740992),
				int32(-1),
				float64(-0.5),
				int(0),
				float32(0.25),
				float64(9007199254740992),
				int64(9007199254740993),
				mustDecimal128(t, "9007199254740993.5"),
				float64(9007199254740994),
				int64(math.MaxInt64),
				math.Inf(1),
			},
		},
		{
			name: "decimal128_specials",
			ascending: []any{
				mustDecimal128(t, "NaN"),
				mustDecimal128(t, "-Inf"),
				mustDecimal128(t, "-1.5"),
				mustDecimal128(t, "0"),
				mustDecimal128(t, "1.5"),
				mustDecimal128(t, "Inf"),
			},
		},
		{
			name: "float32_specials",
			ascending: []any{
				float32(math.NaN()),
				float32(math.Inf(-1)),
				float32(-1.25),
				float32(1.25),
				float32(math.Inf(1)),
			},
		},
		{
			name: "strings_and_symbols_utf8_order",
			ascending: []any{
				"",
				"!",
				"0",
				"Z",
				"a",
				primitive.Symbol("b"),
				"prefix",
				"prefix_a",
				"~",
				"é",
				"🚀",
			},
		},
		{
			name: "binary_length_subtype_bytes",
			ascending: []any{
				primitive.Binary{Subtype: 0x00, Data: []byte{}},
				primitive.Binary{Subtype: 0x80, Data: []byte{0xFF}},
				[]byte{0x00, 0x01},
				primitive.Binary{Subtype: 0x00, Data: []byte{0xFF, 0xFF}},
				primitive.Binary{Subtype: 0x04, Data: []byte{0x00, 0x01}},
				primitive.Binary{Subtype: 0x00, Data: []byte{0x00, 0x00, 0x00}},
			},
		},
		{
			name:      "object_ids_unsigned_bytes",
			ascending: []any{oidLow, oidMid, oidHigh, oidNextSec},
		},
		{
			name:      "booleans",
			ascending: []any{false, true},
		},
		{
			name: "dates_signed_epoch_and_time",
			ascending: []any{
				primitive.DateTime(-86400000),
				primitive.DateTime(0),
				jan,
				febTime,
				mar,
			},
		},
		{
			name: "timestamps_unsigned",
			ascending: []any{
				primitive.Timestamp{T: 1, I: 1},
				primitive.Timestamp{T: 1, I: 2},
				primitive.Timestamp{T: 0x7fffffff, I: 9},
				primitive.Timestamp{T: 0x80000000, I: 1},
			},
		},
		{
			name: "regex_pattern_then_options",
			ascending: []any{
				primitive.Regex{Pattern: "^a", Options: ""},
				primitive.Regex{Pattern: "^a", Options: "i"},
				primitive.Regex{Pattern: "^a", Options: "im"},
				primitive.Regex{Pattern: "^b", Options: ""},
			},
		},
		{
			name: "embedded_documents_type_rank_key_value_length",
			ascending: []any{
				bson.D{},
				bson.D{{Key: "z", Value: primitive.MinKey{}}},
				bson.D{{Key: "z", Value: primitive.Null{}}},
				bson.D{{Key: "a", Value: int32(1)}},
				bson.D{{Key: "a", Value: int64(2)}},
				bson.D{{Key: "a", Value: int32(2)}, {Key: "b", Value: int32(0)}},
				bson.D{{Key: "b", Value: int32(1)}},
				bson.D{{Key: "z", Value: int32(100)}},
				bson.D{{Key: "a", Value: "1"}},
				bson.D{{Key: "a", Value: bson.D{{Key: "x", Value: int32(1)}}}},
				bson.D{{Key: "a", Value: bson.A{int32(1)}}},
				bson.D{{Key: "a", Value: []byte{0x01}}},
				bson.D{{Key: "a", Value: oidLow}},
				bson.D{{Key: "a", Value: false}},
				bson.D{{Key: "a", Value: jan}},
				bson.D{{Key: "a", Value: primitive.Timestamp{T: 1, I: 1}}},
				bson.D{{Key: "a", Value: primitive.Regex{Pattern: "^a"}}},
				bson.D{{Key: "a", Value: primitive.MaxKey{}}},
			},
		},
		{
			name: "arrays_type_rank_value_length",
			ascending: []any{
				bson.A{},
				[]any{nil},
				bson.A{int32(1)},
				[]any{int64(2)},
				bson.A{int64(2), "x"},
				bson.A{"a"},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			for i, left := range tc.ascending {
				for j, right := range tc.ascending {
					want := stdcmp.Compare(i, j)
					got, err := bsonutil.Compare(left, right)
					if err != nil {
						t.Fatalf("Compare(idx %d=%#v, idx %d=%#v) unexpected error: %v", i, left, j, right, err)
					}
					if got != want {
						t.Errorf("Compare(idx %d=%#v, idx %d=%#v) = %d, want %d", i, left, j, right, got, want)
					}
				}
			}

			// Verify sorting a reversed copy recovers the exact canonical order.
			reversed := slices.Clone(tc.ascending)
			slices.Reverse(reversed)
			var sortErr error
			slices.SortFunc(reversed, func(a, b any) int {
				c, err := bsonutil.Compare(a, b)
				if err != nil && sortErr == nil {
					sortErr = err
				}
				return c
			})
			if sortErr != nil {
				t.Fatalf("sorting reversed slice failed: %v", sortErr)
			}
			for i := range tc.ascending {
				c, err := bsonutil.Compare(reversed[i], tc.ascending[i])
				if err != nil || c != 0 {
					t.Errorf("sorted[%d] = %#v, want equivalent to %#v (cmp=%d, err=%v)", i, reversed[i], tc.ascending[i], c, err)
				}
			}
		})
	}
}

func TestCompare_CrossRepresentationEqualityAndNil(t *testing.T) {
	tsMillis := int64(1700000000000)
	dt := primitive.DateTime(tsMillis)
	tm := time.UnixMilli(tsMillis).UTC()

	tests := []struct {
		name string
		a, b any
		want int
	}{
		{name: "int32_eq_int64", a: int32(42), b: int64(42), want: 0},
		{name: "int64_eq_float64", a: int64(42), b: float64(42.0), want: 0},
		{name: "float32_eq_decimal128", a: float32(42.0), b: mustDecimal128(t, "42.00"), want: 0},
		{name: "float64_nan_eq_decimal128_nan", a: math.NaN(), b: mustDecimal128(t, "NaN"), want: 0},
		{name: "float32_nan_eq_float64_nan", a: float32(math.NaN()), b: math.NaN(), want: 0},
		{name: "neg_inf_eq_decimal128_neg_inf", a: math.Inf(-1), b: mustDecimal128(t, "-Inf"), want: 0},
		{name: "pos_inf_eq_decimal128_pos_inf", a: math.Inf(1), b: mustDecimal128(t, "Inf"), want: 0},
		{name: "string_eq_symbol", a: "abc", b: primitive.Symbol("abc"), want: 0},
		{name: "datetime_eq_time", a: dt, b: tm, want: 0},
		{name: "time_eq_datetime", a: tm, b: dt, want: 0},
		{name: "time_lt_time", a: tm, b: tm.Add(time.Millisecond), want: -1},
		{name: "binary_sub0_eq_bytes", a: primitive.Binary{Subtype: 0x00, Data: []byte{1, 2}}, b: []byte{1, 2}, want: 0},
		{name: "bytes_eq_binary_sub0", a: []byte{1, 2}, b: primitive.Binary{Subtype: 0x00, Data: []byte{1, 2}}, want: 0},
		{name: "bson_a_eq_any_slice", a: bson.A{int32(1), "a"}, b: []any{int64(1), "a"}, want: 0},
		{name: "minKey_eq_minKey", a: primitive.MinKey{}, b: primitive.MinKey{}, want: 0},
		{name: "maxKey_eq_maxKey", a: primitive.MaxKey{}, b: primitive.MaxKey{}, want: 0},
		{name: "null_eq_null", a: primitive.Null{}, b: primitive.Null{}, want: 0},
		{name: "nil_eq_nil", a: nil, b: nil, want: 0},
		{name: "nil_lt_value", a: nil, b: "a", want: -1},
		{name: "value_gt_nil", a: "a", b: nil, want: 1},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := bsonutil.Compare(tc.a, tc.b)
			if err != nil {
				t.Fatalf("Compare(%#v, %#v) unexpected error: %v", tc.a, tc.b, err)
			}
			if got != tc.want {
				t.Errorf("Compare(%#v, %#v) = %d, want %d", tc.a, tc.b, got, tc.want)
			}
		})
	}
}

func TestCompare_IncompatibleTypesReturnError(t *testing.T) {
	tests := []struct {
		name string
		a, b any
	}{
		{name: "string_vs_int", a: "1", b: int32(1)},
		{name: "bool_vs_int", a: true, b: int32(1)},
		{name: "objectId_vs_string", a: primitive.NewObjectID(), b: "65f000010000000000000001"},
		{name: "timestamp_vs_datetime", a: primitive.Timestamp{T: 1, I: 1}, b: primitive.DateTime(1000)},
		{name: "regex_vs_string", a: primitive.Regex{Pattern: "^a"}, b: "^a"},
		{name: "regex_vs_maxKey", a: primitive.Regex{Pattern: "^a"}, b: primitive.MaxKey{}},
		{name: "maxKey_vs_string", a: primitive.MaxKey{}, b: "z"},
		{name: "minKey_vs_maxKey", a: primitive.MinKey{}, b: primitive.MaxKey{}},
		{name: "null_vs_int", a: primitive.Null{}, b: int32(0)},
		{name: "nested_doc_unknown_type", a: bson.D{{Key: "k", Value: struct{}{}}}, b: bson.D{{Key: "k", Value: struct{}{}}}},
		{name: "nested_array_unknown_type", a: bson.A{struct{}{}}, b: bson.A{struct{}{}}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got, err := bsonutil.Compare(tc.a, tc.b); err == nil {
				t.Errorf("Compare(%T, %T) = (%d, nil), want error", tc.a, tc.b, got)
			}
		})
	}
}

func TestKeysEqual(t *testing.T) {
	tsMillis := int64(1700000000000)

	tests := []struct {
		name string
		a, b any
		want bool
	}{
		{name: "same_int_different_width", a: int32(5), b: int64(5), want: true},
		{name: "int64_above_53_bit_distinct", a: int64(9007199254740992), b: int64(9007199254740993), want: false},
		{name: "nan_eq_decimal128_nan", a: math.NaN(), b: mustDecimal128(t, "NaN"), want: true},
		{name: "binary_sub0_eq_bytes", a: primitive.Binary{Subtype: 0x00, Data: []byte("ab")}, b: []byte("ab"), want: true},
		{name: "binary_different_subtype", a: primitive.Binary{Subtype: 0x00, Data: []byte("ab")}, b: primitive.Binary{Subtype: 0x04, Data: []byte("ab")}, want: false},
		{name: "datetime_eq_time", a: primitive.DateTime(tsMillis), b: time.UnixMilli(tsMillis).UTC(), want: true},
		{name: "equal_documents", a: bson.D{{Key: "a", Value: int32(1)}}, b: bson.D{{Key: "a", Value: int64(1)}}, want: true},
		{name: "different_types", a: "1", b: int32(1), want: false},
		{name: "nil_eq_nil", a: nil, b: nil, want: true},
		{name: "null_ne_nil", a: primitive.Null{}, b: nil, want: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := bsonutil.KeysEqual(tc.a, tc.b); got != tc.want {
				t.Errorf("KeysEqual(%#v, %#v) = %v, want %v", tc.a, tc.b, got, tc.want)
			}
		})
	}
}

func TestIsNaN(t *testing.T) {
	tests := []struct {
		name  string
		input any
		want  bool
	}{
		{name: "float64_nan", input: math.NaN(), want: true},
		{name: "float32_nan", input: float32(math.NaN()), want: true},
		{name: "decimal128_nan", input: mustDecimal128(t, "NaN"), want: true},
		{name: "float64_zero", input: 0.0, want: false},
		{name: "float64_pos_inf", input: math.Inf(1), want: false},
		{name: "float64_neg_inf", input: math.Inf(-1), want: false},
		{name: "decimal128_finite", input: mustDecimal128(t, "12.5"), want: false},
		{name: "decimal128_inf", input: mustDecimal128(t, "Inf"), want: false},
		{name: "int64", input: int64(0), want: false},
		{name: "string_nan", input: "NaN", want: false},
		{name: "nil", input: nil, want: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := bsonutil.IsNaN(tc.input); got != tc.want {
				t.Errorf("IsNaN(%#v) = %v, want %v", tc.input, got, tc.want)
			}
		})
	}
}

func TestToInt64(t *testing.T) {
	tests := []struct {
		name   string
		input  any
		want   int64
		wantOK bool
	}{
		{name: "int", input: 7, want: 7, wantOK: true},
		{name: "int32", input: int32(-42), want: -42, wantOK: true},
		{name: "int64", input: int64(math.MaxInt64), want: math.MaxInt64, wantOK: true},
		{name: "float64", input: float64(7), want: 0, wantOK: false},
		{name: "decimal128", input: mustDecimal128(t, "7"), want: 0, wantOK: false},
		{name: "string", input: "7", want: 0, wantOK: false},
		{name: "nil", input: nil, want: 0, wantOK: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := bsonutil.ToInt64(tc.input)
			if got != tc.want || ok != tc.wantOK {
				t.Errorf("ToInt64(%#v) = (%d, %v), want (%d, %v)", tc.input, got, ok, tc.want, tc.wantOK)
			}
		})
	}
}

func TestToFloat64(t *testing.T) {
	tests := []struct {
		name    string
		input   any
		want    float64
		wantNaN bool
		wantOK  bool
	}{
		{name: "int", input: 7, want: 7, wantOK: true},
		{name: "int32", input: int32(-42), want: -42, wantOK: true},
		{name: "int64", input: int64(1024), want: 1024, wantOK: true},
		{name: "float32", input: float32(1.5), want: 1.5, wantOK: true},
		{name: "float64", input: float64(2.25), want: 2.25, wantOK: true},
		{name: "decimal128_finite", input: mustDecimal128(t, "12.5"), want: 12.5, wantOK: true},
		{name: "decimal128_nan", input: mustDecimal128(t, "NaN"), wantNaN: true, wantOK: true},
		{name: "string", input: "12.5", wantOK: false},
		{name: "bool", input: true, wantOK: false},
		{name: "nil", input: nil, wantOK: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := bsonutil.ToFloat64(tc.input)
			if ok != tc.wantOK {
				t.Fatalf("ToFloat64(%#v) ok = %v, want %v (got=%v)", tc.input, ok, tc.wantOK, got)
			}
			if tc.wantNaN {
				if !math.IsNaN(got) {
					t.Errorf("ToFloat64(%#v) = %v, want NaN", tc.input, got)
				}
				return
			}
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("ToFloat64(%#v) mismatch (-want +got):\n%s", tc.input, diff)
			}
		})
	}
}
