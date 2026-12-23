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
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

func TestCharacterization_InspectRawDocumentAndIndexes(t *testing.T) {
	t.Parallel()

	fixedOID := bson.ObjectID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}
	fixedTime := bson.NewDateTimeFromTime(time.Date(2026, 6, 15, 0, 0, 0, 0, time.UTC))
	dec, err := bson.ParseDecimal128("123.45")
	if err != nil {
		t.Fatalf("ParseDecimal128: %v", err)
	}

	doc := bson.D{
		{Key: "_id", Value: fixedOID},
		{Key: "tenant", Value: "acme"},
		{Key: "status", Value: "open"},
		{Key: "count", Value: int32(7)},
		{Key: "amount", Value: dec},
		{Key: "created_at", Value: fixedTime},
		{Key: "active", Value: true},
		{Key: "nothing", Value: nil},
		{Key: "empty_map", Value: bson.D{}},
		{Key: "empty_list", Value: bson.A{}},
		{Key: "__reserved__", Value: "dunder"},
		{Key: "tags", Value: bson.A{"red", "blue", "green"}},
		{Key: "items", Value: bson.A{
			bson.D{{Key: "sku", Value: "A1"}, {Key: "qty", Value: int32(2)}},
			bson.D{{Key: "sku", Value: "B2"}, {Key: "qty", Value: int32(5)}},
		}},
		{Key: "title", Value: "Quick brown fox"},
		{Key: "summary", Value: "Jumps over lazy dog"},
		{Key: "loc", Value: bson.D{
			{Key: "type", Value: "Point"},
			{Key: "coordinates", Value: bson.A{-122.4194, 37.7749}},
		}},
		{Key: "area", Value: bson.D{
			{Key: "type", Value: "Polygon"},
			{Key: "coordinates", Value: bson.A{
				bson.A{
					bson.A{-122.42, 37.78},
					bson.A{-122.41, 37.78},
					bson.A{-122.41, 37.79},
					bson.A{-122.42, 37.78},
				},
			}},
		}},
		{Key: "vec", Value: bson.A{0.1, 0.2, 0.3, 0.4}},
		{Key: "bin_vec", Value: bson.Binary{Subtype: 0x09, Data: []byte{0x03, 0x00, 1, 2, 3, 4}}},
		{Key: "meta", Value: bson.D{
			{Key: "nested", Value: bson.D{{Key: "blob", Value: bson.Binary{Subtype: 0x00, Data: []byte("hello")}}}},
		}},
	}
	raw, err := bson.Marshal(doc)
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}

	rep := InspectRawDocument(raw)

	// Print/assert exact golden JSON for full DocInspectionReport and all index samples.
	cases := []struct {
		name      string
		idxName   string
		keyFields []string
		keyTypes  []string
		sparse    bool
	}{
		{"compound_scalar", "tenant_1_status_1_created_at_-1", []string{"tenant", "status", "created_at"}, []string{"1", "1", "-1"}, false},
		{"compound_with_missing_field", "tenant_1_absent_1", []string{"tenant", "absent"}, []string{"1", "1"}, false},
		{"sparse_all_missing", "absent_1", []string{"absent"}, []string{"1"}, true},
		{"multikey_tags", "tags_1", []string{"tags"}, []string{"1"}, false},
		{"aligned_subdoc_array", "items.sku_1_items.qty_1", []string{"items.sku", "items.qty"}, []string{"1", "1"}, false},
		{"compound_text", "tenant_1_title_text_summary_text", []string{"tenant", "title", "summary"}, []string{"1", "text", "text"}, false},
		{"2dsphere_point", "loc_2dsphere", []string{"loc"}, []string{"2dsphere"}, false},
		{"2dsphere_polygon", "area_2dsphere", []string{"area"}, []string{"2dsphere"}, false},
		{"vector_float_array", "vec_vector", []string{"vec"}, []string{"vector"}, false},
		{"vector_binary", "bin_vec_vector", []string{"bin_vec"}, []string{"vector"}, false},
		{"wildcard_subpath", "meta.$**_1", []string{"meta.$**"}, []string{"1"}, false},
	}

	type goldenBundle struct {
		Report  DocInspectionReport                `json:"report"`
		Indexes map[string]schema.IndexEntrySample `json:"indexes"`
	}
	got := goldenBundle{
		Report:  rep,
		Indexes: make(map[string]schema.IndexEntrySample, len(cases)),
	}
	for _, tc := range cases {
		got.Indexes[tc.name] = InspectIndexOnDocument(raw, tc.idxName, tc.keyFields, tc.keyTypes, tc.sparse)
	}

	// Lock exact golden JSON captured from the unmodified baseline implementation.
	const wantJSON = `{
  "report": {
    "Sample": {
      "raw_bson_bytes": 719,
      "max_nesting_depth": 4,
      "id_type": "ObjectID",
      "id_shape": {
        "field_count": 0,
        "field_name_utf8_bytes": 0,
        "null_or_bool_count": 0,
        "int32_count": 0,
        "int64_double_time_count": 0,
        "objectid_count": 1,
        "decimal128_count": 0,
        "string_count": 0,
        "string_utf8_bytes": 0,
        "binary_bytes": 0,
        "nested_object_count": 0
      },
      "body_shape": {
        "field_count": 29,
        "field_name_utf8_bytes": 171,
        "null_or_bool_count": 2,
        "int32_count": 3,
        "int64_double_time_count": 15,
        "objectid_count": 0,
        "decimal128_count": 1,
        "string_count": 12,
        "string_utf8_bytes": 76,
        "binary_bytes": 5,
        "nested_object_count": 7,
        "empty_object_count": 1,
        "array_count": 11,
        "empty_array_count": 1,
        "vector_count": 1,
        "vector_total_dims": 4
      }
    },
    "MaxFieldNameBytes": 12,
    "MaxFieldPathBytes": 16,
    "MaxFieldValueBytes": 19,
    "EmptyFieldNameHits": 0,
    "InvalidUTF8FieldHits": 0,
    "DunderFieldNameHits": 1,
    "BSONTypeCounts": {
      "Array": 11,
      "Binary": 2,
      "Boolean": 1,
      "Date": 1,
      "Decimal128": 1,
      "Document": 7,
      "Double": 14,
      "Int32": 3,
      "Null": 1,
      "ObjectID": 1,
      "String": 12
    },
    "IDRawBytes": 12,
    "IDInvalidUTF8": false,
    "IDDunder": false
  },
  "indexes": {
    "2dsphere_point": {
      "index_name": "loc_2dsphere",
      "entry_count": 1,
      "present_field_count": 1,
      "present_field_path_utf8_bytes": 3,
      "geo_point_count": 1
    },
    "2dsphere_polygon": {
      "index_name": "area_2dsphere",
      "entry_count": 4,
      "present_field_count": 4,
      "present_field_path_utf8_bytes": 16,
      "geo_point_count": 4
    },
    "aligned_subdoc_array": {
      "index_name": "items.sku_1_items.qty_1",
      "entry_count": 2,
      "present_field_count": 2,
      "present_field_path_utf8_bytes": 18,
      "entry_shapes": [
        {
          "field_count": 0,
          "field_name_utf8_bytes": 0,
          "null_or_bool_count": 0,
          "int32_count": 1,
          "int64_double_time_count": 0,
          "objectid_count": 0,
          "decimal128_count": 0,
          "string_count": 1,
          "string_utf8_bytes": 2,
          "binary_bytes": 0,
          "nested_object_count": 0
        },
        {
          "field_count": 0,
          "field_name_utf8_bytes": 0,
          "null_or_bool_count": 0,
          "int32_count": 1,
          "int64_double_time_count": 0,
          "objectid_count": 0,
          "decimal128_count": 0,
          "string_count": 1,
          "string_utf8_bytes": 2,
          "binary_bytes": 0,
          "nested_object_count": 0
        }
      ],
      "max_single_entry_raw_bytes": 11
    },
    "compound_scalar": {
      "index_name": "tenant_1_status_1_created_at_-1",
      "entry_count": 1,
      "present_field_count": 3,
      "present_field_path_utf8_bytes": 22,
      "entry_shapes": [
        {
          "field_count": 0,
          "field_name_utf8_bytes": 0,
          "null_or_bool_count": 0,
          "int32_count": 0,
          "int64_double_time_count": 1,
          "objectid_count": 0,
          "decimal128_count": 0,
          "string_count": 2,
          "string_utf8_bytes": 8,
          "binary_bytes": 0,
          "nested_object_count": 0
        }
      ],
      "max_single_entry_raw_bytes": 26
    },
    "compound_text": {
      "index_name": "tenant_1_title_text_summary_text",
      "entry_count": 1,
      "present_field_count": 3,
      "present_field_path_utf8_bytes": 18,
      "text_string_count": 2,
      "text_string_utf8_bytes": 34,
      "non_text_value_shape": {
        "field_count": 0,
        "field_name_utf8_bytes": 0,
        "null_or_bool_count": 0,
        "int32_count": 0,
        "int64_double_time_count": 0,
        "objectid_count": 0,
        "decimal128_count": 0,
        "string_count": 1,
        "string_utf8_bytes": 4,
        "binary_bytes": 0,
        "nested_object_count": 0
      }
    },
    "compound_with_missing_field": {
      "index_name": "tenant_1_absent_1",
      "entry_count": 1,
      "present_field_count": 1,
      "present_field_path_utf8_bytes": 6,
      "absent_field_count": 1,
      "entry_shapes": [
        {
          "field_count": 0,
          "field_name_utf8_bytes": 0,
          "null_or_bool_count": 1,
          "int32_count": 0,
          "int64_double_time_count": 0,
          "objectid_count": 0,
          "decimal128_count": 0,
          "string_count": 1,
          "string_utf8_bytes": 4,
          "binary_bytes": 0,
          "nested_object_count": 0
        }
      ],
      "max_single_entry_raw_bytes": 10
    },
    "multikey_tags": {
      "index_name": "tags_1",
      "entry_count": 3,
      "present_field_count": 1,
      "present_field_path_utf8_bytes": 4,
      "entry_shapes": [
        {
          "field_count": 0,
          "field_name_utf8_bytes": 0,
          "null_or_bool_count": 0,
          "int32_count": 0,
          "int64_double_time_count": 0,
          "objectid_count": 0,
          "decimal128_count": 0,
          "string_count": 1,
          "string_utf8_bytes": 3,
          "binary_bytes": 0,
          "nested_object_count": 0
        },
        {
          "field_count": 0,
          "field_name_utf8_bytes": 0,
          "null_or_bool_count": 0,
          "int32_count": 0,
          "int64_double_time_count": 0,
          "objectid_count": 0,
          "decimal128_count": 0,
          "string_count": 1,
          "string_utf8_bytes": 4,
          "binary_bytes": 0,
          "nested_object_count": 0
        },
        {
          "field_count": 0,
          "field_name_utf8_bytes": 0,
          "null_or_bool_count": 0,
          "int32_count": 0,
          "int64_double_time_count": 0,
          "objectid_count": 0,
          "decimal128_count": 0,
          "string_count": 1,
          "string_utf8_bytes": 5,
          "binary_bytes": 0,
          "nested_object_count": 0
        }
      ],
      "max_single_entry_raw_bytes": 10
    },
    "sparse_all_missing": {
      "index_name": "absent_1",
      "entry_count": 0,
      "present_field_count": 0,
      "present_field_path_utf8_bytes": 0,
      "absent_field_count": 1
    },
    "vector_binary": {
      "index_name": "bin_vec_vector",
      "entry_count": 1,
      "present_field_count": 1,
      "present_field_path_utf8_bytes": 7,
      "entry_shapes": [
        {
          "field_count": 0,
          "field_name_utf8_bytes": 0,
          "null_or_bool_count": 0,
          "int32_count": 0,
          "int64_double_time_count": 0,
          "objectid_count": 0,
          "decimal128_count": 0,
          "string_count": 0,
          "string_utf8_bytes": 0,
          "binary_bytes": 0,
          "nested_object_count": 0,
          "vector_count": 1,
          "vector_total_dims": 4
        }
      ],
      "max_single_entry_raw_bytes": 6
    },
    "vector_float_array": {
      "index_name": "vec_vector",
      "entry_count": 1,
      "present_field_count": 1,
      "present_field_path_utf8_bytes": 3,
      "entry_shapes": [
        {
          "field_count": 0,
          "field_name_utf8_bytes": 0,
          "null_or_bool_count": 0,
          "int32_count": 0,
          "int64_double_time_count": 0,
          "objectid_count": 0,
          "decimal128_count": 0,
          "string_count": 0,
          "string_utf8_bytes": 0,
          "binary_bytes": 0,
          "nested_object_count": 0,
          "vector_count": 1,
          "vector_total_dims": 4
        }
      ],
      "max_single_entry_raw_bytes": 49
    },
    "wildcard_subpath": {
      "index_name": "meta.$**_1",
      "entry_count": 1,
      "present_field_count": 1,
      "present_field_path_utf8_bytes": 16,
      "entry_shapes": [
        {
          "field_count": 0,
          "field_name_utf8_bytes": 0,
          "null_or_bool_count": 0,
          "int32_count": 0,
          "int64_double_time_count": 0,
          "objectid_count": 0,
          "decimal128_count": 0,
          "string_count": 0,
          "string_utf8_bytes": 0,
          "binary_bytes": 5,
          "nested_object_count": 0
        }
      ],
      "max_single_entry_raw_bytes": 10
    }
  }
}`
	var want goldenBundle
	if err := json.Unmarshal([]byte(wantJSON), &want); err != nil {
		t.Fatalf("unmarshal golden: %v", err)
	}
	gotBytes, _ := json.MarshalIndent(got, "", "  ")
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("golden mismatch; got:\n%s", gotBytes)
	}
}

func TestAddShapeMetricsCoversAllNumericFields(t *testing.T) {
	t.Parallel()

	var src schema.BSONShapeMetrics
	vSrc := reflect.ValueOf(&src).Elem()
	for i := 0; i < vSrc.NumField(); i++ {
		f := vSrc.Field(i)
		switch f.Kind() {
		case reflect.Int, reflect.Int64:
			f.SetInt(int64(i + 1))
		default:
			t.Fatalf("unexpected non-integer field %s of kind %s in BSONShapeMetrics", vSrc.Type().Field(i).Name, f.Kind())
		}
	}

	var dst schema.BSONShapeMetrics
	addShapeMetrics(&dst, src)
	addShapeMetrics(&dst, src)

	vDst := reflect.ValueOf(dst)
	for i := 0; i < vDst.NumField(); i++ {
		want := int64(2 * (i + 1))
		if got := vDst.Field(i).Int(); got != want {
			t.Errorf("field %s after 2x addShapeMetrics = %d, want %d (missing from addShapeMetrics)", vDst.Type().Field(i).Name, got, want)
		}
	}
}
