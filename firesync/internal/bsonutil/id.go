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

package bsonutil

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/bsontype"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

// MaxCompositeIDDepth is the maximum container nesting depth supported in
// composite document _id values (counting the outer _id document as depth 1,
// plus up to 19 nested document or array levels).
const MaxCompositeIDDepth = 20

// IDConversion records the outcome of CloneWithConvertedID.
type IDConversion struct {
	Doc       any
	OrigID    any
	NewID     string
	Converted bool
}

// ExtractID returns the _id field value from a BSON document representation,
// or nil if the document has no _id field or is an unsupported type.
func ExtractID(doc any) any {
	id, _ := LookupID(doc)
	return id
}

// LookupID returns the _id value from doc and reports whether the _id field is
// present, distinguishing a missing _id field (nil, false) from an explicit BSON
// Null or Undefined _id (nil, true).
func LookupID(doc any) (any, bool) {
	switch d := doc.(type) {
	case bson.D:
		for _, elem := range d {
			if elem.Key == "_id" {
				return elem.Value, true
			}
		}
	case bson.M:
		id, ok := d["_id"]
		return id, ok
	case map[string]any:
		id, ok := d["_id"]
		return id, ok
	case []byte:
		return LookupID(bson.Raw(d))
	case bson.Raw:
		if val, err := d.LookupErr("_id"); err == nil {
			switch val.Type {
			case bsontype.EmbeddedDocument:
				var idDoc bson.D
				if err := val.Unmarshal(&idDoc); err == nil {
					return idDoc, true
				}
			case bsontype.Array:
				var idArr bson.A
				if err := val.Unmarshal(&idArr); err == nil {
					return idArr, true
				}
			case bsontype.Null, bsontype.Undefined:
				return nil, true
			}
			var idVal any
			if err := val.Unmarshal(&idVal); err == nil {
				return idVal, true
			}
		}
	}
	return nil, false
}

// ComparableIDKey converts any BSON _id (including non-comparable Go types such
// as primitive.Binary, []byte, bson.D, or slices) into a BSON-type-prefixed
// string suitable for use as a Go map key without cross-type collisions.
func ComparableIDKey(id any) string {
	if id == nil {
		return "<nil>"
	}
	t, data, err := bson.MarshalValue(id)
	if err != nil {
		return fmt.Sprintf("%T:%v", id, id)
	}
	return fmt.Sprintf("%d:%s", t, string(data))
}

// IsValidFirestoreID reports whether id is natively accepted as a document _id
// by Firestore with MongoDB compatibility, including composite document _id
// validation against reserved keys, reserved sentinel strings, unsupported
// nested value types, and MaxCompositeIDDepth.
func IsValidFirestoreID(id any) bool {
	switch val := id.(type) {
	case primitive.ObjectID,
		string,
		int64, int32, int,
		float64, float32,
		bool,
		primitive.Binary, []byte:
		return true
	case bson.D:
		return isValidCompositeIDDoc(val, 1)
	case bson.M:
		return isValidCompositeIDMap(val, 1)
	case map[string]any:
		return isValidCompositeIDMap(val, 1)
	default:
		return false
	}
}

// SerializeIDDeterministically encodes an unsupported BSON _id into a stable
// string representation. Ordered bson.D documents preserve key order, while
// Go maps sort keys lexicographically so repeated conversions produce the same
// target document ID.
func SerializeIDDeterministically(id any) string {
	switch val := id.(type) {
	case nil, primitive.Null:
		return "_converted:null"
	case primitive.DateTime:
		return fmt.Sprintf("_converted:datetime:%d", val)
	case primitive.Timestamp:
		return fmt.Sprintf("_converted:timestamp:%d_%d", val.T, val.I)
	case primitive.Decimal128:
		return fmt.Sprintf("_converted:decimal128:%s", val.String())
	case []any, bson.A:
		data, err := marshalValueOrderedJSON(val)
		if err == nil {
			return fmt.Sprintf("_converted:array:%s", string(data))
		}
		return fmt.Sprintf("_converted:array:%v", val)
	case bson.D:
		data, err := marshalBsonDOrderedJSON(val)
		if err == nil {
			return fmt.Sprintf("_converted:document:%s", string(data))
		}
		return fmt.Sprintf("_converted:document:%v", val)
	case bson.M:
		data, err := marshalMapOrderedJSON(val)
		if err == nil {
			return fmt.Sprintf("_converted:document:%s", string(data))
		}
		return fmt.Sprintf("_converted:document:%v", val)
	case map[string]any:
		data, err := marshalMapOrderedJSON(val)
		if err == nil {
			return fmt.Sprintf("_converted:document:%s", string(data))
		}
		return fmt.Sprintf("_converted:document:%v", val)
	default:
		return fmt.Sprintf("_converted:%T:%v", val, val)
	}
}

// CloneWithConvertedID returns a shallow copy of doc with its _id replaced by
// SerializeIDDeterministically(id) when shouldConvert is non-nil,
// shouldConvert(id) returns true, and _id is not already a string. Input
// containers are never mutated; when no conversion occurs, Doc is returned
// unchanged with its original concrete type.
func CloneWithConvertedID(doc any, shouldConvert func(id any) bool) IDConversion {
	if shouldConvert == nil {
		return IDConversion{Doc: doc}
	}
	switch d := doc.(type) {
	case []byte:
		conv := cloneRawWithConvertedID(bson.Raw(d), shouldConvert)
		if !conv.Converted {
			return IDConversion{Doc: doc}
		}
		return conv
	case bson.Raw:
		return cloneRawWithConvertedID(d, shouldConvert)
	case bson.D:
		for i, elem := range d {
			if elem.Key != "_id" {
				continue
			}
			if _, isStr := elem.Value.(string); isStr || !shouldConvert(elem.Value) {
				return IDConversion{Doc: doc}
			}
			newID := SerializeIDDeterministically(elem.Value)
			newDoc := make(bson.D, len(d))
			copy(newDoc, d)
			newDoc[i].Value = newID
			return IDConversion{Doc: newDoc, OrigID: elem.Value, NewID: newID, Converted: true}
		}
	case bson.M:
		id, ok := d["_id"]
		if !ok {
			return IDConversion{Doc: doc}
		}
		if _, isStr := id.(string); isStr || !shouldConvert(id) {
			return IDConversion{Doc: doc}
		}
		newID := SerializeIDDeterministically(id)
		newDoc := make(bson.M, len(d))
		for k, v := range d {
			newDoc[k] = v
		}
		newDoc["_id"] = newID
		return IDConversion{Doc: newDoc, OrigID: id, NewID: newID, Converted: true}
	case map[string]any:
		id, ok := d["_id"]
		if !ok {
			return IDConversion{Doc: doc}
		}
		if _, isStr := id.(string); isStr || !shouldConvert(id) {
			return IDConversion{Doc: doc}
		}
		newID := SerializeIDDeterministically(id)
		newDoc := make(map[string]any, len(d))
		for k, v := range d {
			newDoc[k] = v
		}
		newDoc["_id"] = newID
		return IDConversion{Doc: newDoc, OrigID: id, NewID: newID, Converted: true}
	}
	return IDConversion{Doc: doc}
}

func cloneRawWithConvertedID(raw bson.Raw, shouldConvert func(id any) bool) IDConversion {
	id, ok := LookupID(raw)
	if !ok {
		return IDConversion{Doc: raw}
	}
	if _, isStr := id.(string); isStr || !shouldConvert(id) {
		return IDConversion{Doc: raw}
	}
	var decoded bson.D
	if err := bson.Unmarshal(raw, &decoded); err != nil {
		return IDConversion{Doc: raw}
	}
	return CloneWithConvertedID(decoded, shouldConvert)
}

// hasReservedInnerPrefix reports whether the inner portion of a "__<inner>__"
// name uses Firestore's reserved "fs_" prefix or a 1-3 character namespace
// tag followed by ':' (positions 3..5 in "__<inner>__").
func hasReservedInnerPrefix(inner string) bool {
	if strings.HasPrefix(inner, "fs_") {
		return true
	}
	for i := 1; i <= 3 && i < len(inner); i++ {
		if inner[i] == ':' {
			return true
		}
	}
	return false
}

func isReservedCompositeStringValue(s string) bool {
	if len(s) < 5 || !strings.HasPrefix(s, "__") || !strings.HasSuffix(s, "__") || s == "__empty__" {
		return false
	}
	inner := s[2 : len(s)-2]
	if rest, ok := strings.CutPrefix(inner, "r:"); ok {
		return hasReservedInnerPrefix(rest)
	}
	return true
}

func isValidCompositeIDKey(k string) bool {
	if strings.HasPrefix(k, "$") || k == "_id" {
		return false
	}
	if len(k) >= 6 && strings.HasPrefix(k, "__") && strings.HasSuffix(k, "__") {
		return !hasReservedInnerPrefix(k[2 : len(k)-2])
	}
	return true
}

func isValidCompositeIDDoc(d bson.D, depth int) bool {
	if depth > MaxCompositeIDDepth {
		return false
	}
	for _, elem := range d {
		if !isValidCompositeIDKey(elem.Key) || !isValidCompositeIDValue(elem.Value, depth) {
			return false
		}
	}
	return true
}

func isValidCompositeIDMap[M ~map[string]any](m M, depth int) bool {
	if depth > MaxCompositeIDDepth {
		return false
	}
	for k, v := range m {
		if !isValidCompositeIDKey(k) || !isValidCompositeIDValue(v, depth) {
			return false
		}
	}
	return true
}

func isValidCompositeIDSlice[S ~[]any](items S, depth int) bool {
	if depth > MaxCompositeIDDepth {
		return false
	}
	for _, item := range items {
		if !isValidCompositeIDValue(item, depth) {
			return false
		}
	}
	return true
}

func isValidCompositeIDValue(v any, depth int) bool {
	switch val := v.(type) {
	case primitive.ObjectID,
		int64, int32, int,
		float64, float32,
		bool,
		primitive.Binary, []byte:
		return true
	case string:
		return !isReservedCompositeStringValue(val)
	case bson.D:
		return isValidCompositeIDDoc(val, depth+1)
	case bson.M:
		return isValidCompositeIDMap(val, depth+1)
	case map[string]any:
		return isValidCompositeIDMap(val, depth+1)
	case bson.A:
		return isValidCompositeIDSlice(val, depth+1)
	case []any:
		return isValidCompositeIDSlice(val, depth+1)
	default:
		return false
	}
}

// marshalBsonDOrderedJSON encodes a bson.D to JSON while preserving its slice
// key order (unlike converting to a Go map, which reorders keys).
func marshalBsonDOrderedJSON(d bson.D) ([]byte, error) {
	var buf bytes.Buffer
	buf.WriteByte('{')
	for i, elem := range d {
		if i > 0 {
			buf.WriteByte(',')
		}
		keyBytes, err := json.Marshal(elem.Key)
		if err != nil {
			return nil, err
		}
		buf.Write(keyBytes)
		buf.WriteByte(':')

		valBytes, err := marshalValueOrderedJSON(elem.Value)
		if err != nil {
			return nil, err
		}
		buf.Write(valBytes)
	}
	buf.WriteByte('}')
	return buf.Bytes(), nil
}

// marshalMapOrderedJSON encodes a map to JSON with lexicographically sorted keys
// so map iteration randomness cannot affect deterministic ID serialization.
func marshalMapOrderedJSON[M ~map[string]any](m M) ([]byte, error) {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	var buf bytes.Buffer
	buf.WriteByte('{')
	for i, k := range keys {
		if i > 0 {
			buf.WriteByte(',')
		}
		keyBytes, err := json.Marshal(k)
		if err != nil {
			return nil, err
		}
		buf.Write(keyBytes)
		buf.WriteByte(':')

		valBytes, err := marshalValueOrderedJSON(m[k])
		if err != nil {
			return nil, err
		}
		buf.Write(valBytes)
	}
	buf.WriteByte('}')
	return buf.Bytes(), nil
}

func marshalSliceOrderedJSON[S ~[]any](items S) ([]byte, error) {
	var buf bytes.Buffer
	buf.WriteByte('[')
	for i, item := range items {
		if i > 0 {
			buf.WriteByte(',')
		}
		itemBytes, err := marshalValueOrderedJSON(item)
		if err != nil {
			return nil, err
		}
		buf.Write(itemBytes)
	}
	buf.WriteByte(']')
	return buf.Bytes(), nil
}

func marshalNonFiniteFloatJSON(f float64) ([]byte, bool) {
	switch {
	case math.IsNaN(f):
		return []byte(`"NaN"`), true
	case math.IsInf(f, 1):
		return []byte(`"Infinity"`), true
	case math.IsInf(f, -1):
		return []byte(`"-Infinity"`), true
	default:
		return nil, false
	}
}

func marshalValueOrderedJSON(v any) ([]byte, error) {
	switch val := v.(type) {
	case nil, primitive.Null:
		return []byte("null"), nil
	case float64:
		if b, ok := marshalNonFiniteFloatJSON(val); ok {
			return b, nil
		}
		return json.Marshal(val)
	case float32:
		if b, ok := marshalNonFiniteFloatJSON(float64(val)); ok {
			return b, nil
		}
		return json.Marshal(val)
	case bson.D:
		return marshalBsonDOrderedJSON(val)
	case bson.M:
		return marshalMapOrderedJSON(val)
	case map[string]any:
		return marshalMapOrderedJSON(val)
	case bson.A:
		return marshalSliceOrderedJSON(val)
	case []any:
		return marshalSliceOrderedJSON(val)
	default:
		return json.Marshal(val)
	}
}
