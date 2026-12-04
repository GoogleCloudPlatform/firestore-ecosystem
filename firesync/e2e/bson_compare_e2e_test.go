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

package e2e_test

import (
	stdcmp "cmp"
	"context"
	"fmt"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/migration"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/test-infra/firestore"
	"github.com/google/go-cmp/cmp"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

type labeledBSONID struct {
	label string
	id    any
}

// TestCompareBSONValuesSimpleMongoDBOrderE2E verifies everyday baseline BSON _id
// ordering against both an explicit expected sequence and live MongoDB's _id
// B-tree sort order without provisioning Cloud Firestore.
func TestCompareBSONValuesSimpleMongoDBOrderE2E(t *testing.T) {
	mongoURI := loadMongoOnlyURI(t)

	setupCtx, cancelSetup := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancelSetup()

	client := connectMongo(setupCtx, t, mongoURI)
	dbName := fmt.Sprintf("bson_simple_%s", randomSuffix(t))
	db := client.Database(dbName)
	t.Cleanup(func() {
		dropCtx, dropCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer dropCancel()
		_ = db.Drop(dropCtx)
	})

	jan := primitive.NewDateTimeFromTime(time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC))
	feb := primitive.NewDateTimeFromTime(time.Date(2026, time.February, 1, 0, 0, 0, 0, time.UTC))
	mar := primitive.NewDateTimeFromTime(time.Date(2026, time.March, 1, 0, 0, 0, 0, time.UTC))

	tests := []struct {
		name      string
		items     []labeledBSONID
		wantOrder []string
	}{
		{
			name: "integers",
			items: []labeledBSONID{
				{label: "100", id: int64(100)},
				{label: "-10", id: int32(-10)},
				{label: "2", id: int64(2)},
				{label: "0", id: int32(0)},
				{label: "1", id: int32(1)},
			},
			wantOrder: []string{"-10", "0", "1", "2", "100"},
		},
		{
			name: "floats",
			items: []labeledBSONID{
				{label: "10.5", id: float64(10.5)},
				{label: "-1.5", id: float64(-1.5)},
				{label: "1.25", id: float64(1.25)},
				{label: "0.0", id: float64(0.0)},
			},
			wantOrder: []string{"-1.5", "0.0", "1.25", "10.5"},
		},
		{
			name: "strings",
			items: []labeledBSONID{
				{label: "gamma", id: "gamma"},
				{label: "alpha", id: "alpha"},
				{label: "delta", id: "delta"},
				{label: "beta", id: "beta"},
			},
			wantOrder: []string{"alpha", "beta", "delta", "gamma"},
		},
		{
			name: "binary",
			items: []labeledBSONID{
				{label: "03", id: primitive.Binary{Subtype: 0x00, Data: []byte{0x03}}},
				{label: "01", id: primitive.Binary{Subtype: 0x00, Data: []byte{0x01}}},
				{label: "02", id: primitive.Binary{Subtype: 0x00, Data: []byte{0x02}}},
			},
			wantOrder: []string{"01", "02", "03"},
		},
		{
			name: "object_ids",
			items: []labeledBSONID{
				{label: "oid_3", id: mustObjectID(t, "65f000010000000000000003")},
				{label: "oid_1", id: mustObjectID(t, "65f000010000000000000001")},
				{label: "oid_4", id: mustObjectID(t, "65f000010000000000000004")},
				{label: "oid_2", id: mustObjectID(t, "65f000010000000000000002")},
			},
			wantOrder: []string{"oid_1", "oid_2", "oid_3", "oid_4"},
		},
		{
			name: "booleans",
			items: []labeledBSONID{
				{label: "true", id: true},
				{label: "false", id: false},
			},
			wantOrder: []string{"false", "true"},
		},
		{
			name: "dates",
			items: []labeledBSONID{
				{label: "2026-03-01", id: mar},
				{label: "2026-01-01", id: jan},
				{label: "2026-02-01", id: feb},
			},
			wantOrder: []string{"2026-01-01", "2026-02-01", "2026-03-01"},
		},
		{
			name: "timestamps",
			items: []labeledBSONID{
				{label: "t20_i1", id: primitive.Timestamp{T: 20, I: 1}},
				{label: "t10_i2", id: primitive.Timestamp{T: 10, I: 2}},
				{label: "t10_i1", id: primitive.Timestamp{T: 10, I: 1}},
			},
			wantOrder: []string{"t10_i1", "t10_i2", "t20_i1"},
		},
		{
			name: "embedded_documents",
			items: []labeledBSONID{
				{label: "tenant_b_seq_1", id: bson.D{{Key: "tenant", Value: "b"}, {Key: "seq", Value: int32(1)}}},
				{label: "tenant_a_seq_2", id: bson.D{{Key: "tenant", Value: "a"}, {Key: "seq", Value: int32(2)}}},
				{label: "tenant_a_seq_1", id: bson.D{{Key: "tenant", Value: "a"}, {Key: "seq", Value: int32(1)}}},
			},
			wantOrder: []string{"tenant_a_seq_1", "tenant_a_seq_2", "tenant_b_seq_1"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()

			coll := db.Collection("simple_" + tc.name)
			mongoLabels, goLabels, _ := fetchMongoAndGoSortOrder(ctx, t, coll, tc.items)

			if diff := cmp.Diff(tc.wantOrder, mongoLabels); diff != "" {
				t.Errorf("MongoDB Find().SetSort({_id: 1}) order mismatch (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(tc.wantOrder, goLabels); diff != "" {
				t.Errorf("CompareBSONValues sort order mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// TestCompareBSONValuesMongoDBOrderE2E verifies that CompareBSONValues matches
// a live MongoDB server's canonical _id B-tree sort order across boundary and
// edge cases (>53-bit integers, floats, Decimal128, NaN, +/-Inf, UTF-8 strings,
// BinData length/subtype/bytes, unsigned ObjectIds/timestamps, and heterogeneous
// embedded documents) without provisioning Cloud Firestore.
func TestCompareBSONValuesMongoDBOrderE2E(t *testing.T) {
	mongoURI := loadMongoOnlyURI(t)

	setupCtx, cancelSetup := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancelSetup()

	client := connectMongo(setupCtx, t, mongoURI)
	dbName := fmt.Sprintf("bson_sort_%s", randomSuffix(t))
	db := client.Database(dbName)
	t.Cleanup(func() {
		dropCtx, dropCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer dropCancel()
		_ = db.Drop(dropCtx)
	})

	tests := []struct {
		name  string
		items []labeledBSONID
	}{
		{
			name: "numbers_cross_width_and_53bit",
			items: []labeledBSONID{
				{label: "pos_inf", id: math.Inf(1)},
				{label: "int64_2^53+1", id: int64(9007199254740993)},
				{label: "flt64_2^53", id: float64(9007199254740992)},
				{label: "nan", id: math.NaN()},
				{label: "int32_zero", id: int32(0)},
				{label: "dec128_2^53+1.5", id: mustDecimal128(t, "9007199254740993.5")},
				{label: "neg_inf", id: math.Inf(-1)},
				{label: "int64_min", id: int64(math.MinInt64)},
				{label: "int64_max", id: int64(math.MaxInt64)},
				{label: "flt64_neg_half", id: float64(-0.5)},
				{label: "int32_neg_one", id: int32(-1)},
				{label: "flt64_2^53+2", id: float64(9007199254740994)},
				{label: "dec128_neg_2^53-1", id: mustDecimal128(t, "-9007199254740993")},
				{label: "flt64_neg_2^53", id: float64(-9007199254740992)},
			},
		},
		{
			name: "strings_utf8_byte_order",
			items: []labeledBSONID{
				{label: "emoji_rocket", id: "🚀"},
				{label: "lower_a", id: "a"},
				{label: "empty", id: ""},
				{label: "tilde", id: "~"},
				{label: "upper_Z", id: "Z"},
				{label: "prefix_ext", id: "prefix_a"},
				{label: "prefix_base", id: "prefix"},
				{label: "digit_0", id: "0"},
				{label: "bang", id: "!"},
				{label: "latin_e_acute", id: "é"},
			},
		},
		{
			name: "binary_length_subtype_bytes",
			items: []labeledBSONID{
				{label: "len3_sub00_000000", id: primitive.Binary{Subtype: 0x00, Data: []byte{0x00, 0x00, 0x00}}},
				{label: "len1_sub80_ff", id: primitive.Binary{Subtype: 0x80, Data: []byte{0xFF}}},
				{label: "len0_sub00", id: primitive.Binary{Subtype: 0x00, Data: []byte{}}},
				{label: "len2_sub04_0001", id: primitive.Binary{Subtype: 0x04, Data: []byte{0x00, 0x01}}},
				{label: "len2_sub00_ffff", id: primitive.Binary{Subtype: 0x00, Data: []byte{0xFF, 0xFF}}},
				{label: "len2_sub00_0001", id: primitive.Binary{Subtype: 0x00, Data: []byte{0x00, 0x01}}},
			},
		},
		{
			name: "object_ids_unsigned_bytes",
			items: []labeledBSONID{
				{label: "sec2_ctr1", id: mustObjectID(t, "65f000020000000000000001")},
				{label: "sec1_ctr_max", id: mustObjectID(t, "65f000010000000000ffffff")},
				{label: "sec1_ctr_highbit", id: mustObjectID(t, "65f000010000000000800000")},
				{label: "sec1_ctr_lowbit", id: mustObjectID(t, "65f0000100000000007fffff")},
				{label: "sec1_proc_high", id: mustObjectID(t, "65f000018000000000000001")},
			},
		},
		{
			name: "booleans",
			items: []labeledBSONID{
				{label: "true", id: true},
				{label: "false", id: false},
			},
		},
		{
			name: "dates_signed_epoch",
			items: []labeledBSONID{
				{label: "post_epoch_2", id: primitive.DateTime(1700000000001)},
				{label: "pre_epoch", id: primitive.DateTime(-86400000)},
				{label: "post_epoch_1", id: primitive.DateTime(1700000000000)},
				{label: "epoch_zero", id: primitive.DateTime(0)},
			},
		},
		{
			name: "timestamps_unsigned_sec_inc",
			items: []labeledBSONID{
				{label: "t_highbit_i1", id: primitive.Timestamp{T: 0x80000000, I: 1}},
				{label: "t1_i2", id: primitive.Timestamp{T: 1, I: 2}},
				{label: "t_lowbit_i9", id: primitive.Timestamp{T: 0x7fffffff, I: 9}},
				{label: "t1_i1", id: primitive.Timestamp{T: 1, I: 1}},
			},
		},
		{
			name: "embedded_documents_type_key_value",
			items: []labeledBSONID{
				{label: "nested_doc_val", id: bson.D{{Key: "a", Value: bson.D{{Key: "x", Value: int32(1)}}}}},
				{label: "key_a_str_1", id: bson.D{{Key: "a", Value: "1"}}},
				{label: "key_b_num_1", id: bson.D{{Key: "b", Value: int32(1)}}},
				{label: "key_a_num_2_extra_field", id: bson.D{{Key: "a", Value: int32(2)}, {Key: "b", Value: int32(0)}}},
				{label: "key_z_num_100", id: bson.D{{Key: "z", Value: int32(100)}}},
				{label: "empty_doc", id: bson.D{}},
				{label: "key_a_num_2", id: bson.D{{Key: "a", Value: int64(2)}}},
				{label: "key_a_num_1", id: bson.D{{Key: "a", Value: int32(1)}}},
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()

			coll := db.Collection("sort_" + tc.name)
			mongoLabels, goLabels, mongoSorted := fetchMongoAndGoSortOrder(ctx, t, coll, tc.items)

			if diff := cmp.Diff(mongoLabels, goLabels); diff != "" {
				t.Errorf("CompareBSONValues sort order mismatch vs MongoDB (-want +got):\n%s", diff)
			}

			// Verify full pairwise consistency (sign, reflexivity, and antisymmetry) against MongoDB order.
			for i, left := range mongoSorted {
				for j, right := range mongoSorted {
					wantCmp := stdcmp.Compare(i, j)
					gotCmp, err := migration.CompareBSONValues(left.id, right.id)
					if err != nil {
						t.Errorf("CompareBSONValues(%s, %s) unexpected error = %v", left.label, right.label, err)
						continue
					}
					if gotCmp != wantCmp {
						t.Errorf("CompareBSONValues(%s, %s) = %d, want %d", left.label, right.label, gotCmp, wantCmp)
					}
				}
			}
		})
	}
}

func fetchMongoAndGoSortOrder(ctx context.Context, t *testing.T, coll *mongo.Collection, items []labeledBSONID) (mongoLabels, goLabels []string, mongoSorted []labeledBSONID) {
	t.Helper()
	docs := make([]any, len(items))
	byLabel := make(map[string]labeledBSONID, len(items))
	for i, item := range items {
		docs[i] = bson.D{
			{Key: "_id", Value: item.id},
			{Key: "label", Value: item.label},
		}
		byLabel[item.label] = item
	}
	if _, err := coll.InsertMany(ctx, docs); err != nil {
		t.Fatalf("InsertMany(%q): %v", coll.Name(), firestore.RedactURI(err.Error()))
	}

	cur, err := coll.Find(ctx, bson.D{}, options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}))
	if err != nil {
		t.Fatalf("Find(%q): %v", coll.Name(), firestore.RedactURI(err.Error()))
	}
	defer cur.Close(ctx)

	var rawResults []bson.M
	if err := cur.All(ctx, &rawResults); err != nil {
		t.Fatalf("cursor.All(%q): %v", coll.Name(), firestore.RedactURI(err.Error()))
	}

	mongoLabels = make([]string, len(rawResults))
	mongoSorted = make([]labeledBSONID, len(rawResults))
	for i, doc := range rawResults {
		lbl, _ := doc["label"].(string)
		mongoLabels[i] = lbl
		mongoSorted[i] = byLabel[lbl]
	}

	goSorted := slices.Clone(items)
	var sortErr error
	slices.SortFunc(goSorted, func(a, b labeledBSONID) int {
		c, err := migration.CompareBSONValues(a.id, b.id)
		if err != nil && sortErr == nil {
			sortErr = fmt.Errorf("CompareBSONValues(%s, %s): %w", a.label, b.label, err)
		}
		return c
	})
	if sortErr != nil {
		t.Fatalf("sorting with CompareBSONValues failed: %v", sortErr)
	}

	goLabels = make([]string, len(goSorted))
	for i, item := range goSorted {
		goLabels[i] = item.label
	}
	return mongoLabels, goLabels, mongoSorted
}

func loadMongoOnlyURI(t *testing.T) string {
	t.Helper()
	sourceURI := strings.TrimSpace(os.Getenv("E2E_SOURCE_MONGO_URI"))
	if sourceURI != "" {
		return sourceURI
	}
	if strings.TrimSpace(os.Getenv("E2E_GCP_PROJECT")) == "" {
		t.Skip("neither E2E_SOURCE_MONGO_URI nor E2E_GCP_PROJECT set; skipping MongoDB sort order E2E test")
	}

	var sharded bool
	if rawSharded := strings.TrimSpace(os.Getenv("E2E_SHARDED")); rawSharded != "" {
		parsed, err := strconv.ParseBool(rawSharded)
		if err != nil {
			t.Fatalf("strconv.ParseBool(E2E_SHARDED=%q) error = %v", rawSharded, err)
		}
		sharded = parsed
	}
	if sharded {
		return defaultShardedMongoURI
	}
	return defaultReplicaSetMongoURI
}

func mustDecimal128(t *testing.T, raw string) primitive.Decimal128 {
	t.Helper()
	d, err := primitive.ParseDecimal128(raw)
	if err != nil {
		t.Fatalf("ParseDecimal128(%q) failed: %v", raw, err)
	}
	return d
}

func mustObjectID(t *testing.T, hexStr string) primitive.ObjectID {
	t.Helper()
	oid, err := primitive.ObjectIDFromHex(hexStr)
	if err != nil {
		t.Fatalf("ObjectIDFromHex(%q) failed: %v", hexStr, err)
	}
	return oid
}
