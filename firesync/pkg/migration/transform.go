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
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/bsontype"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

// maxFieldNameLength is the maximum allowed field name length.
// Firestore has a 1,500-byte limit on field names. We use 1,000 as a safety threshold.
// Objects containing field names exceeding this limit are stringified to JSON.
const maxFieldNameLength = 1000

// maxCompositeIDDepth is the maximum container nesting depth supported in composite document IDs
// (counting the outer composite _id document as level 1, plus up to 19 nested map/array levels).
const maxCompositeIDDepth = 20

// FieldTransformer handles Firestore compatibility transformations
type FieldTransformer struct {
	dropEmptyFieldNames               bool
	convertLongFieldNamesInNestedDocs bool
	convertInvalidIds                 bool
	log                               *logger.Logger
}

// NewFieldTransformer creates a new FieldTransformer
func NewFieldTransformer(dropEmptyFieldNames, convertLongFieldNamesInNestedDocs, convertInvalidIds bool, log *logger.Logger) *FieldTransformer {
	return &FieldTransformer{
		dropEmptyFieldNames:               dropEmptyFieldNames,
		convertLongFieldNamesInNestedDocs: convertLongFieldNamesInNestedDocs,
		convertInvalidIds:                 convertInvalidIds,
		log:                               log,
	}
}

// extractDocID extracts the _id field from a document for logging purposes.
func extractDocID(doc interface{}) interface{} {
	id, _ := lookupDocID(doc)
	return id
}

// lookupDocID extracts the _id value and reports whether the _id field is present,
// distinguishing a missing _id field from an explicit BSON Null _id (id == nil, ok == true).
func lookupDocID(doc interface{}) (interface{}, bool) {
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
	case map[string]interface{}:
		id, ok := d["_id"]
		return id, ok
	case []byte:
		return lookupDocID(bson.Raw(d))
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
			var idVal interface{}
			if err := val.Unmarshal(&idVal); err == nil {
				return idVal, true
			}
		}
	}
	return nil, false
}

// toComparableIDKey converts any MongoDB _id (including primitive.Binary, primitive.ObjectID, etc.)
// into a type-prefixed comparable string suitable for use as a Go map key without type collisions.
func toComparableIDKey(id interface{}) string {
	if id == nil {
		return "<nil>"
	}
	t, data, err := bson.MarshalValue(id)
	if err != nil {
		return fmt.Sprintf("%T:%v", id, id)
	}
	return fmt.Sprintf("%d:%s", t, string(data))
}

// Transform recursively walks a document and applies Firestore-compatible transformations:
//   - Removes empty field names
//   - Stringifies nested objects that contain field names exceeding maxFieldNameLength
//
// Returns the transformed document and an error if a field name collision is detected.
// Supports bson.D, bson.M, map[string]interface{}, bson.Raw, and arrays.
// Logs transformations at Info/Warn level with db, collection, and document ID context.
func (t *FieldTransformer) Transform(doc interface{}, dbName, collName string, docID interface{}) (interface{}, error) {
	if !t.dropEmptyFieldNames && !t.convertLongFieldNamesInNestedDocs && !t.convertInvalidIds {
		return doc, nil
	}
	if rawBytes, ok := doc.([]byte); ok {
		doc = bson.Raw(rawBytes)
	}
	if rawDoc, ok := doc.(bson.Raw); ok {
		// Fast-path: if no field sanitization is needed and _id is valid, preserve raw BSON directly
		if !t.dropEmptyFieldNames && !t.convertLongFieldNamesInNestedDocs {
			if t.convertInvalidIds {
				rawID := extractDocID(rawDoc)
				if t.isValidIDType(rawID) {
					return rawDoc, nil
				}
			} else {
				return rawDoc, nil
			}
		}
		// If transformations are required, decode into bson.D to preserve slice ordering
		var d bson.D
		if err := bson.Unmarshal(rawDoc, &d); err != nil {
			return nil, fmt.Errorf("failed to unmarshal raw BSON for transformation: %w", err)
		}
		doc = d
	}
	// Root-level documents cannot be stringified (must remain documents for MongoDB insert).
	// Warn about long keys at root level but don't stringify.
	if doc != nil && t.convertLongFieldNamesInNestedDocs {
		t.warnRootLongKeys(doc, dbName, collName, docID)
	}
	if doc != nil && t.convertInvalidIds {
		doc = t.proactivelyConvertID(doc, dbName, collName)
	}
	if !t.dropEmptyFieldNames && !t.convertLongFieldNamesInNestedDocs {
		return doc, nil
	}
	return t.transformFieldNamesRecursive(doc, dbName, collName, docID, true)
}

type idConversion struct {
	doc       any
	origID    any
	newID     string
	converted bool
}

func (t *FieldTransformer) proactivelyConvertID(doc interface{}, dbName, collName string) interface{} {
	conv := cloneDocWithConvertedID(doc, func(id any) bool {
		return !t.isValidIDType(id)
	})
	if conv.converted && t.log != nil {
		t.log.Debugf("[%s.%s] Proactively converting invalid _id %v (type: %T) to string: %s (Solution 1, 2 & 4)",
			dbName, collName, conv.origID, conv.origID, conv.newID)
	}
	return conv.doc
}

// cloneDocWithConvertedID returns a shallow copy of doc with its _id serialized via
// serializeIDDeterministically when shouldConvert(id) returns true and _id is not already a string.
func cloneDocWithConvertedID(doc any, shouldConvert func(id any) bool) idConversion {
	switch d := doc.(type) {
	case []byte:
		conv := cloneRawDocWithConvertedID(bson.Raw(d), shouldConvert)
		if !conv.converted {
			return idConversion{doc: doc}
		}
		return conv
	case bson.Raw:
		return cloneRawDocWithConvertedID(d, shouldConvert)
	case bson.D:
		for i, elem := range d {
			if elem.Key != "_id" {
				continue
			}
			if _, isStr := elem.Value.(string); isStr || !shouldConvert(elem.Value) {
				return idConversion{doc: doc}
			}
			newID := serializeIDDeterministically(elem.Value)
			newDoc := make(bson.D, len(d))
			copy(newDoc, d)
			newDoc[i].Value = newID
			return idConversion{doc: newDoc, origID: elem.Value, newID: newID, converted: true}
		}
	case bson.M:
		id, ok := d["_id"]
		if !ok {
			return idConversion{doc: doc}
		}
		if _, isStr := id.(string); isStr || !shouldConvert(id) {
			return idConversion{doc: doc}
		}
		newID := serializeIDDeterministically(id)
		newDoc := make(bson.M, len(d))
		for k, v := range d {
			newDoc[k] = v
		}
		newDoc["_id"] = newID
		return idConversion{doc: newDoc, origID: id, newID: newID, converted: true}
	case map[string]interface{}:
		id, ok := d["_id"]
		if !ok {
			return idConversion{doc: doc}
		}
		if _, isStr := id.(string); isStr || !shouldConvert(id) {
			return idConversion{doc: doc}
		}
		newID := serializeIDDeterministically(id)
		newDoc := make(map[string]interface{}, len(d))
		for k, v := range d {
			newDoc[k] = v
		}
		newDoc["_id"] = newID
		return idConversion{doc: newDoc, origID: id, newID: newID, converted: true}
	}
	return idConversion{doc: doc}
}

func cloneRawDocWithConvertedID(raw bson.Raw, shouldConvert func(id any) bool) idConversion {
	id, ok := lookupDocID(raw)
	if !ok {
		return idConversion{doc: raw}
	}
	if _, isStr := id.(string); isStr || !shouldConvert(id) {
		return idConversion{doc: raw}
	}
	var decoded bson.D
	if err := bson.Unmarshal(raw, &decoded); err != nil {
		return idConversion{doc: raw}
	}
	return cloneDocWithConvertedID(decoded, shouldConvert)
}

func (t *FieldTransformer) isValidIDType(id interface{}) bool {
	return isValidIDType(id)
}

// hasReservedInnerPrefix reports whether the inner portion of a "__<inner>__" name
// starts with "fs_" or contains ':' at index 1, 2, or 3 (positions 3..5 in "__<inner>__").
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
	if depth > maxCompositeIDDepth {
		return false
	}
	for _, elem := range d {
		if !isValidCompositeIDKey(elem.Key) || !isValidCompositeIDValue(elem.Value, depth) {
			return false
		}
	}
	return true
}

func isValidCompositeIDMap[M ~map[string]interface{}](m M, depth int) bool {
	if depth > maxCompositeIDDepth {
		return false
	}
	for k, v := range m {
		if !isValidCompositeIDKey(k) || !isValidCompositeIDValue(v, depth) {
			return false
		}
	}
	return true
}

func isValidCompositeIDSlice[S ~[]interface{}](items S, depth int) bool {
	if depth > maxCompositeIDDepth {
		return false
	}
	for _, item := range items {
		if !isValidCompositeIDValue(item, depth) {
			return false
		}
	}
	return true
}

func isValidCompositeIDValue(v interface{}, depth int) bool {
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
	case map[string]interface{}:
		return isValidCompositeIDMap(val, depth+1)
	case bson.A:
		return isValidCompositeIDSlice(val, depth+1)
	case []interface{}:
		return isValidCompositeIDSlice(val, depth+1)
	default:
		return false
	}
}

// TargetDocumentID returns the _id value written to target Firestore for a
// source document _id when invalid _id conversion is enabled. Valid _id types
// are returned unchanged (converted=false); unsupported _id types are
// deterministically serialized to their "_converted:..." string (converted=true).
func TargetDocumentID(id any) (any, bool) {
	if isValidIDType(id) {
		return id, false
	}
	return serializeIDDeterministically(id), true
}

func isValidIDType(id interface{}) bool {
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
	case map[string]interface{}:
		return isValidCompositeIDMap(val, 1)
	default:
		return false
	}
}

func serializeIDDeterministically(id any) string {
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
		data, err := marshalBSONValueOrderedJSON(val)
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
	case map[string]interface{}:
		data, err := marshalMapOrderedJSON(val)
		if err == nil {
			return fmt.Sprintf("_converted:document:%s", string(data))
		}
		return fmt.Sprintf("_converted:document:%v", val)
	default:
		return fmt.Sprintf("_converted:%T:%v", val, val)
	}
}

// warnRootLongKeys logs warnings for any root-level field names exceeding maxFieldNameLength.
// Root documents cannot be stringified, so we can only warn about them.
func (t *FieldTransformer) warnRootLongKeys(doc interface{}, dbName, collName string, docID interface{}) {
	if t.log == nil {
		return
	}
	switch d := doc.(type) {
	case bson.D:
		for _, elem := range d {
			if len(elem.Key) > maxFieldNameLength {
				t.log.Warnf("Root-level field name exceeds %d chars (len=%d): \"%s...\" [db=%s, collection=%s, _id=%v]. Cannot stringify root document.",
					maxFieldNameLength, len(elem.Key), elem.Key[:80], dbName, collName, docID)
			}
		}
	case bson.M:
		for k := range d {
			if len(k) > maxFieldNameLength {
				t.log.Warnf("Root-level field name exceeds %d chars (len=%d): \"%s...\" [db=%s, collection=%s, _id=%v]. Cannot stringify root document.",
					maxFieldNameLength, len(k), k[:80], dbName, collName, docID)
			}
		}
	case map[string]interface{}:
		for k := range d {
			if len(k) > maxFieldNameLength {
				t.log.Warnf("Root-level field name exceeds %d chars (len=%d): \"%s...\" [db=%s, collection=%s, _id=%v]. Cannot stringify root document.",
					maxFieldNameLength, len(k), k[:80], dbName, collName, docID)
			}
		}
	}
}

// transformFieldNamesRecursive is the internal recursive implementation.
// isRoot=true for the top-level document (skip long key stringification),
// isRoot=false for nested objects (enable long key stringification).
func (t *FieldTransformer) transformFieldNamesRecursive(doc interface{}, dbName, collName string, docID interface{}, isRoot bool) (interface{}, error) {
	if doc == nil {
		return nil, nil
	}

	switch d := doc.(type) {
	case bson.D:
		// For nested objects: if any immediate key exceeds maxFieldNameLength,
		// stringify the entire object to avoid Firestore field name errors.
		if !isRoot && t.convertLongFieldNamesInNestedDocs {
			for _, elem := range d {
				if len(elem.Key) > maxFieldNameLength {
					if t.log != nil {
						t.log.Warnf("Field name exceeds %d chars (len=%d) in nested object. Stringifying parent object [db=%s, collection=%s, _id=%v]",
							maxFieldNameLength, len(elem.Key), dbName, collName, docID)
					}
					jsonBytes, err := json.Marshal(bsonDToMap(d))
					if err != nil {
						if t.log != nil {
							t.log.Errorf("Failed to stringify object with long field name [db=%s, collection=%s, _id=%v]: %v",
								dbName, collName, docID, err)
						}
						return nil, fmt.Errorf("failed to stringify object with long field name: %w", err)
					}
					return string(jsonBytes), nil
				}
			}
		}

		result := make(bson.D, 0, len(d))

		for _, elem := range d {
			if isRoot && elem.Key == "_id" {
				result = append(result, elem)
				continue
			}
			// Remove empty field names (Firestore does not support them)
			if elem.Key == "" {
				if t.dropEmptyFieldNames {
					if t.log != nil {
						t.log.Warnf("Removed empty field name from document [db=%s, collection=%s, _id=%v]",
							dbName, collName, docID)
					}
					continue
				}
			}

			transformedValue, err := t.transformFieldNamesRecursive(elem.Value, dbName, collName, docID, false)
			if err != nil {
				return nil, err
			}

			result = append(result, bson.E{
				Key:   elem.Key,
				Value: transformedValue,
			})
		}
		return result, nil

	case bson.M:
		// For nested objects: if any immediate key exceeds maxFieldNameLength,
		// stringify the entire object.
		if !isRoot && t.convertLongFieldNamesInNestedDocs {
			for k := range d {
				if len(k) > maxFieldNameLength {
					if t.log != nil {
						t.log.Warnf("Field name exceeds %d chars (len=%d) in nested object. Stringifying parent object [db=%s, collection=%s, _id=%v]",
							maxFieldNameLength, len(k), dbName, collName, docID)
					}
					jsonBytes, err := json.Marshal(d)
					if err != nil {
						if t.log != nil {
							t.log.Errorf("Failed to stringify object with long field name [db=%s, collection=%s, _id=%v]: %v",
								dbName, collName, docID, err)
						}
						return nil, fmt.Errorf("failed to stringify object with long field name: %w", err)
					}
					return string(jsonBytes), nil
				}
			}
		}

		result := make(bson.M, len(d))

		for k, v := range d {
			if isRoot && k == "_id" {
				result[k] = v
				continue
			}
			// Remove empty field names (Firestore does not support them)
			if k == "" {
				if t.dropEmptyFieldNames {
					if t.log != nil {
						t.log.Warnf("Removed empty field name from document [db=%s, collection=%s, _id=%v]",
							dbName, collName, docID)
					}
					continue
				}
			}

			transformedValue, err := t.transformFieldNamesRecursive(v, dbName, collName, docID, false)
			if err != nil {
				return nil, err
			}
			result[k] = transformedValue
		}
		return result, nil

	case map[string]interface{}:
		// For nested objects: if any immediate key exceeds maxFieldNameLength,
		// stringify the entire object.
		if !isRoot && t.convertLongFieldNamesInNestedDocs {
			for k := range d {
				if len(k) > maxFieldNameLength {
					if t.log != nil {
						t.log.Warnf("Field name exceeds %d chars (len=%d) in nested object. Stringifying parent object [db=%s, collection=%s, _id=%v]",
							maxFieldNameLength, len(k), dbName, collName, docID)
					}
					jsonBytes, err := json.Marshal(d)
					if err != nil {
						if t.log != nil {
							t.log.Errorf("Failed to stringify object with long field name [db=%s, collection=%s, _id=%v]: %v",
								dbName, collName, docID, err)
						}
						return nil, fmt.Errorf("failed to stringify object with long field name: %w", err)
					}
					return string(jsonBytes), nil
				}
			}
		}

		result := make(map[string]interface{}, len(d))

		for k, v := range d {
			if isRoot && k == "_id" {
				result[k] = v
				continue
			}
			// Remove empty field names (Firestore does not support them)
			if k == "" {
				if t.dropEmptyFieldNames {
					if t.log != nil {
						t.log.Warnf("Removed empty field name from document [db=%s, collection=%s, _id=%v]",
							dbName, collName, docID)
					}
					continue
				}
			}

			transformedValue, err := t.transformFieldNamesRecursive(v, dbName, collName, docID, false)
			if err != nil {
				return nil, err
			}
			result[k] = transformedValue
		}
		return result, nil

	case []interface{}:
		result := make([]interface{}, len(d))
		for i, item := range d {
			transformedValue, err := t.transformFieldNamesRecursive(item, dbName, collName, docID, false)
			if err != nil {
				return nil, err
			}
			result[i] = transformedValue
		}
		return result, nil

	case bson.A:
		result := make(bson.A, len(d))
		for i, item := range d {
			transformedValue, err := t.transformFieldNamesRecursive(item, dbName, collName, docID, false)
			if err != nil {
				return nil, err
			}
			result[i] = transformedValue
		}
		return result, nil

	default:
		// Primitive types (string, int, float, bool, ObjectID, etc.) - return as-is
		return doc, nil
	}
}

// bsonDToMap converts a bson.D to a map for JSON marshaling.
// bson.D is an ordered slice of key-value pairs which json.Marshal handles differently.
func bsonDToMap(d bson.D) map[string]interface{} {
	result := make(map[string]interface{}, len(d))
	for _, elem := range d {
		result[elem.Key] = bsonValueToInterface(elem.Value)
	}
	return result
}

// marshalBsonDOrderedJSON marshals a bson.D directly to a JSON object byte slice,
// strictly preserving the exact slice ordering of the keys (no map conversion or key sorting).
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

		valBytes, err := marshalBSONValueOrderedJSON(elem.Value)
		if err != nil {
			return nil, err
		}
		buf.Write(valBytes)
	}
	buf.WriteByte('}')
	return buf.Bytes(), nil
}

// marshalMapOrderedJSON marshals a map with sorted keys to a deterministic JSON object byte slice.
func marshalMapOrderedJSON[M ~map[string]interface{}](m M) ([]byte, error) {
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

		valBytes, err := marshalBSONValueOrderedJSON(m[k])
		if err != nil {
			return nil, err
		}
		buf.Write(valBytes)
	}
	buf.WriteByte('}')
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

// marshalBSONValueOrderedJSON recursively marshals BSON values to JSON while preserving
// bson.D key ordering, sorting map keys deterministically, and preserving bson.A array ordering.
func marshalBSONValueOrderedJSON(v any) ([]byte, error) {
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
	case map[string]interface{}:
		return marshalMapOrderedJSON(val)
	case bson.A:
		var buf bytes.Buffer
		buf.WriteByte('[')
		for i, item := range val {
			if i > 0 {
				buf.WriteByte(',')
			}
			itemBytes, err := marshalBSONValueOrderedJSON(item)
			if err != nil {
				return nil, err
			}
			buf.Write(itemBytes)
		}
		buf.WriteByte(']')
		return buf.Bytes(), nil
	case []any:
		var buf bytes.Buffer
		buf.WriteByte('[')
		for i, item := range val {
			if i > 0 {
				buf.WriteByte(',')
			}
			itemBytes, err := marshalBSONValueOrderedJSON(item)
			if err != nil {
				return nil, err
			}
			buf.Write(itemBytes)
		}
		buf.WriteByte(']')
		return buf.Bytes(), nil
	default:
		return json.Marshal(val)
	}
}

// bsonValueToInterface recursively converts bson types to standard Go types for JSON marshaling.
func bsonValueToInterface(v interface{}) interface{} {
	switch val := v.(type) {
	case bson.D:
		return bsonDToMap(val)
	case bson.M:
		result := make(map[string]interface{}, len(val))
		for k, v := range val {
			result[k] = bsonValueToInterface(v)
		}
		return result
	case bson.A:
		result := make([]interface{}, len(val))
		for i, item := range val {
			result[i] = bsonValueToInterface(item)
		}
		return result
	case []interface{}:
		result := make([]interface{}, len(val))
		for i, item := range val {
			result[i] = bsonValueToInterface(item)
		}
		return result
	default:
		return v
	}
}

// TransformBatch applies Transform to each document in a batch.
// Extracts _id from each document for logging context.
func (t *FieldTransformer) TransformBatch(batch []interface{}, dbName, collName string) ([]interface{}, error) {
	if !t.dropEmptyFieldNames && !t.convertLongFieldNamesInNestedDocs && !t.convertInvalidIds {
		return batch, nil
	}
	result := make([]interface{}, len(batch))
	for i, doc := range batch {
		docID := extractDocID(doc)
		transformed, err := t.Transform(doc, dbName, collName, docID)
		if err != nil {
			return nil, err
		}
		result[i] = transformed
	}
	return result, nil
}
