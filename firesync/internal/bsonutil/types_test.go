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
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/bsonutil"
	"github.com/google/go-cmp/cmp"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

func TestCandidateTypes_CanonicalOrderAndImmutability(t *testing.T) {
	want := []bsonutil.Type{
		bsonutil.TypeNumber,
		bsonutil.TypeString,
		bsonutil.TypeObject,
		bsonutil.TypeBinary,
		bsonutil.TypeObjectID,
		bsonutil.TypeBool,
		bsonutil.TypeDate,
		bsonutil.TypeTimestamp,
	}

	got := bsonutil.CandidateTypes()
	if diff := cmp.Diff(want, got); diff != "" {
		t.Fatalf("CandidateTypes() mismatch (-want +got):\n%s", diff)
	}

	// Mutating the returned slice must not affect subsequent calls.
	got[0] = bsonutil.TypeMaxKey
	gotAgain := bsonutil.CandidateTypes()
	if diff := cmp.Diff(want, gotAgain); diff != "" {
		t.Errorf("CandidateTypes() after caller mutation (-want +got):\n%s", diff)
	}
}

func TestDiscoverableTypes_CanonicalOrderAndImmutability(t *testing.T) {
	want := []bsonutil.Type{
		bsonutil.TypeNumber,
		bsonutil.TypeString,
		bsonutil.TypeObject,
		bsonutil.TypeBinary,
		bsonutil.TypeObjectID,
		bsonutil.TypeBool,
		bsonutil.TypeDate,
		bsonutil.TypeTimestamp,
		bsonutil.TypeRegex,
		bsonutil.TypeMaxKey,
	}

	got := bsonutil.DiscoverableTypes()
	if diff := cmp.Diff(want, got); diff != "" {
		t.Fatalf("DiscoverableTypes() mismatch (-want +got):\n%s", diff)
	}

	// Mutating the returned slice must not affect subsequent calls.
	got[len(got)-1] = bsonutil.TypeNumber
	gotAgain := bsonutil.DiscoverableTypes()
	if diff := cmp.Diff(want, gotAgain); diff != "" {
		t.Errorf("DiscoverableTypes() after caller mutation (-want +got):\n%s", diff)
	}
}

func TestParseType(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  bsonutil.Type
	}{
		{name: "int_alias", input: "int", want: bsonutil.TypeNumber},
		{name: "long_alias", input: "long", want: bsonutil.TypeNumber},
		{name: "double_alias", input: "double", want: bsonutil.TypeNumber},
		{name: "decimal_alias", input: "decimal", want: bsonutil.TypeNumber},
		{name: "number_canonical", input: "number", want: bsonutil.TypeNumber},
		{name: "objectId", input: "objectId", want: bsonutil.TypeObjectID},
		{name: "string", input: "string", want: bsonutil.TypeString},
		{name: "object", input: "object", want: bsonutil.TypeObject},
		{name: "binData", input: "binData", want: bsonutil.TypeBinary},
		{name: "date", input: "date", want: bsonutil.TypeDate},
		{name: "timestamp", input: "timestamp", want: bsonutil.TypeTimestamp},
		{name: "bool", input: "bool", want: bsonutil.TypeBool},
		{name: "regex", input: "regex", want: bsonutil.TypeRegex},
		{name: "maxKey", input: "maxKey", want: bsonutil.TypeMaxKey},
		{name: "unknown_passthrough", input: "minKey", want: bsonutil.Type("minKey")},
		{name: "empty_passthrough", input: "", want: bsonutil.Type("")},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := bsonutil.ParseType(tc.input); got != tc.want {
				t.Errorf("ParseType(%q) = %q, want %q", tc.input, got, tc.want)
			}
		})
	}
}

func TestTypeOf(t *testing.T) {
	dec, err := primitive.ParseDecimal128("123.45")
	if err != nil {
		t.Fatalf("ParseDecimal128 failed: %v", err)
	}

	tests := []struct {
		name  string
		input any
		want  bsonutil.Type
	}{
		{name: "int", input: 42, want: bsonutil.TypeNumber},
		{name: "int32", input: int32(42), want: bsonutil.TypeNumber},
		{name: "int64", input: int64(42), want: bsonutil.TypeNumber},
		{name: "float32", input: float32(3.5), want: bsonutil.TypeNumber},
		{name: "float64", input: float64(3.5), want: bsonutil.TypeNumber},
		{name: "decimal128", input: dec, want: bsonutil.TypeNumber},
		{name: "objectId", input: primitive.NewObjectID(), want: bsonutil.TypeObjectID},
		{name: "string", input: "hello", want: bsonutil.TypeString},
		{name: "bson_d", input: bson.D{{Key: "k", Value: 1}}, want: bsonutil.TypeObject},
		{name: "bson_m", input: bson.M{"k": 1}, want: bsonutil.TypeObject},
		{name: "go_map", input: map[string]any{"k": 1}, want: bsonutil.TypeObject},
		{name: "binary", input: primitive.Binary{Subtype: 0x04, Data: []byte{1, 2}}, want: bsonutil.TypeBinary},
		{name: "byte_slice", input: []byte{1, 2}, want: bsonutil.TypeBinary},
		{name: "datetime", input: primitive.DateTime(1700000000000), want: bsonutil.TypeDate},
		{name: "time_time", input: time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC), want: bsonutil.TypeDate},
		{name: "timestamp", input: primitive.Timestamp{T: 100, I: 1}, want: bsonutil.TypeTimestamp},
		{name: "bool", input: true, want: bsonutil.TypeBool},
		{name: "regex", input: primitive.Regex{Pattern: "^a", Options: "i"}, want: bsonutil.TypeRegex},
		{name: "maxKey", input: primitive.MaxKey{}, want: bsonutil.TypeMaxKey},
		{name: "nil", input: nil, want: ""},
		{name: "null", input: primitive.Null{}, want: ""},
		{name: "minKey", input: primitive.MinKey{}, want: ""},
		{name: "array", input: bson.A{1, 2}, want: ""},
		{name: "symbol", input: primitive.Symbol("sym"), want: ""},
		{name: "unmarshalable_func", input: func() {}, want: ""},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := bsonutil.TypeOf(tc.input); got != tc.want {
				t.Errorf("TypeOf(%T) = %q, want %q", tc.input, got, tc.want)
			}
		})
	}
}

func TestIsPartitionable(t *testing.T) {
	tests := []struct {
		name  string
		input bsonutil.Type
		want  bool
	}{
		{name: "number", input: bsonutil.TypeNumber, want: true},
		{name: "string", input: bsonutil.TypeString, want: true},
		{name: "object", input: bsonutil.TypeObject, want: true},
		{name: "binData", input: bsonutil.TypeBinary, want: true},
		{name: "objectId", input: bsonutil.TypeObjectID, want: true},
		{name: "bool", input: bsonutil.TypeBool, want: true},
		{name: "date", input: bsonutil.TypeDate, want: true},
		{name: "timestamp", input: bsonutil.TypeTimestamp, want: true},
		{name: "regex_not_partitionable", input: bsonutil.TypeRegex, want: false},
		{name: "maxKey_not_partitionable", input: bsonutil.TypeMaxKey, want: false},
		{name: "empty_not_partitionable", input: "", want: false},
		{name: "unknown_not_partitionable", input: bsonutil.Type("null"), want: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := bsonutil.IsPartitionable(tc.input); got != tc.want {
				t.Errorf("IsPartitionable(%q) = %v, want %v", tc.input, got, tc.want)
			}
		})
	}
}
