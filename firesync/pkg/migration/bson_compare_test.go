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
	"slices"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

func TestCompareBSONValues_SimpleOrdering(t *testing.T) {
	oid1, err := primitive.ObjectIDFromHex("65f000010000000000000001")
	if err != nil {
		t.Fatalf("ObjectIDFromHex(oid1) failed: %v", err)
	}
	oid2, err := primitive.ObjectIDFromHex("65f000010000000000000002")
	if err != nil {
		t.Fatalf("ObjectIDFromHex(oid2) failed: %v", err)
	}
	oid3, err := primitive.ObjectIDFromHex("65f000010000000000000003")
	if err != nil {
		t.Fatalf("ObjectIDFromHex(oid3) failed: %v", err)
	}

	jan := primitive.NewDateTimeFromTime(time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC))
	feb := primitive.NewDateTimeFromTime(time.Date(2026, time.February, 1, 0, 0, 0, 0, time.UTC))
	mar := primitive.NewDateTimeFromTime(time.Date(2026, time.March, 1, 0, 0, 0, 0, time.UTC))

	tests := []struct {
		name string
		in   []any
		want []any
	}{
		{
			name: "integers",
			in:   []any{int64(100), int32(-10), int64(2), int32(0), int32(1)},
			want: []any{int32(-10), int32(0), int32(1), int64(2), int64(100)},
		},
		{
			name: "floats",
			in:   []any{10.5, -1.5, 1.25, 0.0},
			want: []any{-1.5, 0.0, 1.25, 10.5},
		},
		{
			name: "strings",
			in:   []any{"gamma", "alpha", "delta", "beta"},
			want: []any{"alpha", "beta", "delta", "gamma"},
		},
		{
			name: "object_ids",
			in:   []any{oid3, oid1, oid2},
			want: []any{oid1, oid2, oid3},
		},
		{
			name: "booleans",
			in:   []any{true, false},
			want: []any{false, true},
		},
		{
			name: "dates",
			in:   []any{mar, jan, feb},
			want: []any{jan, feb, mar},
		},
		{
			name: "timestamps",
			in:   []any{primitive.Timestamp{T: 20, I: 1}, primitive.Timestamp{T: 10, I: 2}, primitive.Timestamp{T: 10, I: 1}},
			want: []any{primitive.Timestamp{T: 10, I: 1}, primitive.Timestamp{T: 10, I: 2}, primitive.Timestamp{T: 20, I: 1}},
		},
		{
			name: "embedded_documents",
			in: []any{
				bson.D{{Key: "tenant", Value: "b"}, {Key: "seq", Value: int32(1)}},
				bson.D{{Key: "tenant", Value: "a"}, {Key: "seq", Value: int32(2)}},
				bson.D{{Key: "tenant", Value: "a"}, {Key: "seq", Value: int32(1)}},
			},
			want: []any{
				bson.D{{Key: "tenant", Value: "a"}, {Key: "seq", Value: int32(1)}},
				bson.D{{Key: "tenant", Value: "a"}, {Key: "seq", Value: int32(2)}},
				bson.D{{Key: "tenant", Value: "b"}, {Key: "seq", Value: int32(1)}},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := slices.Clone(tc.in)
			var sortErr error
			slices.SortFunc(got, func(a, b any) int {
				c, err := CompareBSONValues(a, b)
				if err != nil && sortErr == nil {
					sortErr = err
				}
				return c
			})
			if sortErr != nil {
				t.Fatalf("CompareBSONValues(%v) unexpected error = %v", tc.in, sortErr)
			}
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Errorf("CompareBSONValues(%v) sorted diff (-want +got):\n%s", tc.in, diff)
			}
		})
	}
}

func TestCompareBSONValues_RegexAndMaxKey(t *testing.T) {
	t.Run("regex_ordering", func(t *testing.T) {
		in := []any{
			primitive.Regex{Pattern: "^b", Options: ""},
			primitive.Regex{Pattern: "^a", Options: "im"},
			primitive.Regex{Pattern: "^a", Options: ""},
			primitive.Regex{Pattern: "^a", Options: "i"},
		}
		want := []any{
			primitive.Regex{Pattern: "^a", Options: ""},
			primitive.Regex{Pattern: "^a", Options: "i"},
			primitive.Regex{Pattern: "^a", Options: "im"},
			primitive.Regex{Pattern: "^b", Options: ""},
		}
		got := slices.Clone(in)
		var sortErr error
		slices.SortFunc(got, func(a, b any) int {
			c, err := CompareBSONValues(a, b)
			if err != nil && sortErr == nil {
				sortErr = err
			}
			return c
		})
		if sortErr != nil {
			t.Fatalf("CompareBSONValues(regex) unexpected error = %v", sortErr)
		}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("CompareBSONValues(regex) sorted diff (-want +got):\n%s", diff)
		}

		eq, err := CompareBSONValues(
			primitive.Regex{Pattern: "^a", Options: "i"},
			primitive.Regex{Pattern: "^a", Options: "i"},
		)
		if err != nil || eq != 0 {
			t.Errorf("CompareBSONValues(equal regex) = (%d, %v), want (0, nil)", eq, err)
		}
	})

	t.Run("maxKey_equality", func(t *testing.T) {
		got, err := CompareBSONValues(primitive.MaxKey{}, primitive.MaxKey{})
		if err != nil || got != 0 {
			t.Errorf("CompareBSONValues(MaxKey, MaxKey) = (%d, %v), want (0, nil)", got, err)
		}
	})

	t.Run("mismatched_types_error", func(t *testing.T) {
		pairs := []struct {
			name string
			a, b any
		}{
			{"regex_vs_string", primitive.Regex{Pattern: "^a"}, "^a"},
			{"regex_vs_maxKey", primitive.Regex{Pattern: "^a"}, primitive.MaxKey{}},
			{"maxKey_vs_string", primitive.MaxKey{}, "z"},
		}
		for _, tc := range pairs {
			t.Run(tc.name, func(t *testing.T) {
				if got, err := CompareBSONValues(tc.a, tc.b); err == nil {
					t.Errorf("CompareBSONValues(%T, %T) = (%d, nil), want error", tc.a, tc.b, got)
				}
			})
		}
	})
}
