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

// Package inspector extracts neutral, value-free BSON structural measurements from raw MongoDB
// documents and index key paths. It retains zero document values and records only neutral
// BSON structural statistics.
package inspector

import (
	"fmt"
	"regexp"
	"unicode/utf8"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/firesyncrules"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

const (
	maxExactIndexEntriesPerSample = 32
	maxDetailedIndexEntries       = 4096
	maxBSONWalkDepth              = 128

	// Compatibility-mode thresholds grounded in public Firestore Enterprise MongoDB
	// compatibility docs and FireSync transform rules.
	maxNestedFieldNameBytes = firesyncrules.MaxNestedFieldNameBytes
	maxCompositeIDDepth     = firesyncrules.MaxCompositeIDDepth
	minFirestoreDateMillis  = -62135596800000 // 0001-01-01T00:00:00.000Z
	maxFirestoreDateMillis  = 253402300799999 // 9999-12-31T23:59:59.999Z
)

// InspectOptions controls optional BSON compatibility inspections during document sampling.
// When CheckCompatibility is false (default), zero extra compatibility checks execute.
type InspectOptions struct {
	CheckCompatibility bool
}

var dunderNameRe = regexp.MustCompile(`^__.*__$`)

// DocInspectionReport holds both the per-document neutral shape sample and document-level
// structural summary metrics aggregated onto CollectionCapture.
type DocInspectionReport struct {
	Sample                  schema.DocShapeSample
	MaxFieldNameBytes       int
	MaxFieldPathBytes       int
	MaxFieldValueBytes      int64
	EmptyFieldNameHits      int
	InvalidUTF8FieldHits    int
	DunderFieldNameHits     int
	DBRefHits               int
	NestedLongFieldNameHits int
	ReservedFieldNameHits   int
	InvalidCompositeIDHits  int
	OutOfRangeDateHits      int
	InvalidRegexOptionHits  int
	BSONTypeCounts          map[string]int
	IDRawBytes              int64
	IDInvalidUTF8           bool
	IDDunder                bool
}

// InspectRawDocument walks a raw BSON document in memory and returns purely numeric, PII-free
// BSON structural metrics. No field names or values are retained.
func InspectRawDocument(raw bson.Raw) DocInspectionReport {
	return InspectRawDocumentWithOptions(raw, InspectOptions{})
}

// InspectRawDocumentWithOptions walks a raw BSON document in memory and optionally collects
// additional Firestore compatibility hit counters when opts.CheckCompatibility is true.
func InspectRawDocumentWithOptions(raw bson.Raw, opts InspectOptions) DocInspectionReport {
	rep := DocInspectionReport{
		Sample: schema.DocShapeSample{
			RawBSONBytes: int64(len(raw)),
		},
		BSONTypeCounts: make(map[string]int),
	}

	elements, err := raw.Elements()
	if err != nil {
		rep.Sample.BodyShape.OtherBSONBytes = int64(len(raw))
		return rep
	}

	for _, elem := range elements {
		key := elem.Key()
		val := elem.Value()

		if key == "_id" {
			rep.Sample.IDType = BSONTypeName(val.Type)
			rep.IDRawBytes = int64(len(val.Value))
			switch val.Type {
			case bson.TypeString:
				s := val.StringValue()
				rep.IDRawBytes = int64(len(s))
				if !utf8.ValidString(s) {
					rep.IDInvalidUTF8 = true
				}
				if dunderNameRe.MatchString(s) {
					rep.IDDunder = true
				}
			case bson.TypeBinary:
				_, data := val.Binary()
				rep.IDRawBytes = int64(len(data))
			case bson.TypeEmbeddedDocument:
				if opts.CheckCompatibility && !isValidCompositeIDRawDoc(val.Document(), 1) {
					rep.InvalidCompositeIDHits++
				}
			}
			d := measureValue(val, 0, "_id", true, true, opts.CheckCompatibility, &rep.Sample.IDShape, &rep)
			if d > rep.Sample.MaxNestingDepth {
				rep.Sample.MaxNestingDepth = d
			}
			continue
		}

		recordFieldNameMetrics(key, key, false, opts.CheckCompatibility, &rep)
		rep.Sample.BodyShape.FieldCount++
		rep.Sample.BodyShape.FieldNameUTF8Bytes += int64(len(key))

		d := measureValue(val, 0, key, false, false, opts.CheckCompatibility, &rep.Sample.BodyShape, &rep)
		if d > rep.Sample.MaxNestingDepth {
			rep.Sample.MaxNestingDepth = d
		}
	}

	return rep
}

func recordFieldNameMetrics(fieldName, fieldPath string, isNested, checkCompat bool, rep *DocInspectionReport) {
	if rep == nil {
		return
	}
	if fieldName == "" {
		rep.EmptyFieldNameHits++
		return
	}
	if !utf8.ValidString(fieldName) {
		rep.InvalidUTF8FieldHits++
	}
	if len(fieldName) > rep.MaxFieldNameBytes {
		rep.MaxFieldNameBytes = len(fieldName)
	}
	if len(fieldPath) > rep.MaxFieldPathBytes {
		rep.MaxFieldPathBytes = len(fieldPath)
	}
	if dunderNameRe.MatchString(fieldName) {
		rep.DunderFieldNameHits++
		if checkCompat && firesyncrules.IsReservedFirestoreFieldName(fieldName) {
			rep.ReservedFieldNameHits++
		}
	}
	if checkCompat && isNested && len(fieldName) > maxNestedFieldNameBytes {
		rep.NestedLongFieldNameHits++
	}
}

func recordFieldValueBytes(rep *DocInspectionReport, n int64) {
	if rep != nil && n > rep.MaxFieldValueBytes {
		rep.MaxFieldValueBytes = n
	}
}

func recordBinaryMetric(m *schema.BSONShapeMetrics, sub byte, data []byte) {
	// BSON Binary subtype 9 is the MongoDB BSON Vector binary format.
	if sub == 9 && len(data) >= 2 {
		m.VectorCount++
		dims := estimateBSONVectorDims(data)
		if dims == 0 {
			m.EmptyVectorCount++
		} else {
			m.VectorTotalDims += dims
		}
		return
	}
	m.BinaryBytes += int64(len(data))
	if sub != 0 {
		m.BinaryNonZeroSubtypeCount++
	}
}

func measureValue(val bson.RawValue, currentDepth int, path string, isIDRoot, inID, checkCompat bool, m *schema.BSONShapeMetrics, rep *DocInspectionReport) int {
	maxDepth := currentDepth
	if currentDepth > maxBSONWalkDepth {
		m.OtherBSONBytes += int64(len(val.Value))
		return maxDepth
	}
	if rep != nil {
		rep.BSONTypeCounts[BSONTypeName(val.Type)]++
	}

	switch val.Type {
	case bson.TypeNull, bson.TypeBoolean, bson.TypeMinKey, bson.TypeMaxKey, bson.TypeUndefined:
		m.NullOrBoolCount++
		recordFieldValueBytes(rep, int64(len(val.Value)))
	case bson.TypeInt32:
		m.Int32Count++
		recordFieldValueBytes(rep, int64(len(val.Value)))
	case bson.TypeInt64, bson.TypeDouble, bson.TypeDateTime, bson.TypeTimestamp:
		m.Int64DoubleTimeCount++
		recordFieldValueBytes(rep, int64(len(val.Value)))
		if checkCompat && !inID && val.Type == bson.TypeDateTime && rep != nil {
			ms := int64(val.DateTime())
			if ms < minFirestoreDateMillis || ms > maxFirestoreDateMillis {
				rep.OutOfRangeDateHits++
			}
		}
	case bson.TypeObjectID:
		m.ObjectIDCount++
		recordFieldValueBytes(rep, int64(len(val.Value)))
	case bson.TypeDecimal128:
		m.Decimal128Count++
		recordFieldValueBytes(rep, int64(len(val.Value)))
	case bson.TypeString:
		s := val.StringValue()
		m.StringCount++
		m.StringUTF8Bytes += int64(len(s))
		recordFieldValueBytes(rep, int64(len(s)))
	case bson.TypeBinary:
		sub, data := val.Binary()
		recordFieldValueBytes(rep, int64(len(data)))
		recordBinaryMetric(m, sub, data)
	case bson.TypeRegex:
		pattern, opts := val.Regex()
		m.RegexCount++
		reLen := int64(len(pattern) + len(opts))
		m.RegexUTF8Bytes += reLen
		recordFieldValueBytes(rep, reLen)
		if checkCompat && !inID && rep != nil && !isValidFirestoreRegexOptions(opts) {
			rep.InvalidRegexOptionHits++
		}
	case bson.TypeEmbeddedDocument:
		// Count container nesting depth (a top-level document field is level 1; scalars inside
		// it remain at level 1).
		nextDepth := currentDepth + 1
		if nextDepth > maxDepth {
			maxDepth = nextDepth
		}
		if !isIDRoot {
			m.NestedObjectCount++
		}
		doc := val.Document()
		elems, err := doc.Elements()
		if err != nil {
			m.OtherBSONBytes += int64(len(doc))
			return maxDepth
		}
		if len(elems) == 0 {
			if !isIDRoot {
				m.EmptyObjectCount++
			}
			return maxDepth
		}
		if checkCompat && !inID && rep != nil && isDBRefDoc(elems) {
			rep.DBRefHits++
		}
		for _, e := range elems {
			subKey := e.Key()
			subPath := path + "." + subKey
			if !inID {
				recordFieldNameMetrics(subKey, subPath, true, checkCompat, rep)
			}
			m.FieldCount++
			m.FieldNameUTF8Bytes += int64(len(subKey))
			d := measureValue(e.Value(), nextDepth, subPath, false, inID, checkCompat, m, rep)
			if d > maxDepth {
				maxDepth = d
			}
		}
	case bson.TypeArray:
		nextDepth := currentDepth + 1
		if nextDepth > maxDepth {
			maxDepth = nextDepth
		}
		m.ArrayCount++
		arr := val.Array()
		vals, err := arr.Values()
		if err != nil {
			m.OtherBSONBytes += int64(len(arr))
			return maxDepth
		}
		if len(vals) == 0 {
			m.EmptyArrayCount++
			return maxDepth
		}
		for _, item := range vals {
			d := measureValue(item, nextDepth, path+"[]", false, inID, checkCompat, m, rep)
			if d > maxDepth {
				maxDepth = d
			}
		}
	case bson.TypeJavaScript:
		js := val.JavaScript()
		m.StringCount++
		m.StringUTF8Bytes += int64(len(js))
		recordFieldValueBytes(rep, int64(len(js)))
	case bson.TypeSymbol:
		sym := val.Symbol()
		m.StringCount++
		m.StringUTF8Bytes += int64(len(sym))
		recordFieldValueBytes(rep, int64(len(sym)))
	default:
		m.OtherBSONBytes += int64(len(val.Value))
		recordFieldValueBytes(rep, int64(len(val.Value)))
	}
	return maxDepth
}

func isValidCompositeIDRawDoc(doc bson.Raw, depth int) bool {
	if depth > maxCompositeIDDepth {
		return false
	}
	elems, err := doc.Elements()
	if err != nil {
		return false
	}
	for _, e := range elems {
		if !firesyncrules.IsValidCompositeIDKey(e.Key()) || !utf8.ValidString(e.Key()) || !isValidCompositeIDRawValue(e.Value(), depth) {
			return false
		}
	}
	return true
}

func isValidCompositeIDRawValue(v bson.RawValue, depth int) bool {
	switch v.Type {
	case bson.TypeObjectID, bson.TypeInt32, bson.TypeInt64, bson.TypeDouble, bson.TypeBoolean, bson.TypeBinary:
		return true
	case bson.TypeString:
		s := v.StringValue()
		return utf8.ValidString(s) && !firesyncrules.IsReservedCompositeStringValue(s)
	case bson.TypeEmbeddedDocument:
		return isValidCompositeIDRawDoc(v.Document(), depth+1)
	case bson.TypeArray:
		if depth+1 > maxCompositeIDDepth {
			return false
		}
		vals, err := v.Array().Values()
		if err != nil {
			return false
		}
		for _, item := range vals {
			if !isValidCompositeIDRawValue(item, depth+1) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// isDBRefDoc detects MongoDB DBRef subdocuments ({$ref: <string>, $id: <any>[, $db: <string>]}).
func isDBRefDoc(elems []bson.RawElement) bool {
	if len(elems) < 2 {
		return false
	}
	if elems[0].Key() == "$ref" && elems[0].Value().Type == bson.TypeString && elems[1].Key() == "$id" {
		return true
	}
	if len(elems) <= 3 {
		hasRef, hasID := false, false
		for _, e := range elems {
			switch e.Key() {
			case "$ref":
				if e.Value().Type != bson.TypeString {
					return false
				}
				hasRef = true
			case "$id":
				hasID = true
			case "$db":
				if e.Value().Type != bson.TypeString {
					return false
				}
			default:
				return false
			}
		}
		return hasRef && hasID
	}
	return false
}

// isValidFirestoreRegexOptions validates BSON regex options against Firestore Enterprise rules:
// allowed flags are "i", "m", "s", "u", "x" in strictly ascending alphabetical order without repeats.
func isValidFirestoreRegexOptions(opts string) bool {
	for i := 0; i < len(opts); i++ {
		switch opts[i] {
		case 'i', 'm', 's', 'u', 'x':
		default:
			return false
		}
		if i > 0 && opts[i] <= opts[i-1] {
			return false
		}
	}
	return true
}

// estimateBSONVectorDims parses the standard BSON Binary Subtype 9 header (dtype byte + padding byte).
func estimateBSONVectorDims(data []byte) int {
	if len(data) <= 2 {
		return 0
	}
	dtype := data[0]
	payloadBytes := len(data) - 2
	switch dtype {
	case 0x03: // int8
		return payloadBytes
	case 0x27: // float32
		return payloadBytes / 4
	case 0x10: // packed_bit
		pad := int(data[1])
		dims := payloadBytes*8 - pad
		if dims < 0 {
			return 0
		}
		return dims
	default:
		return payloadBytes / 4
	}
}

// addShapeMetrics adds every field of src into dst. Kept in sync with schema.BSONShapeMetrics
// by TestAddShapeMetricsCoversAllNumericFields.
func addShapeMetrics(dst *schema.BSONShapeMetrics, src schema.BSONShapeMetrics) {
	dst.FieldCount += src.FieldCount
	dst.FieldNameUTF8Bytes += src.FieldNameUTF8Bytes
	dst.NullOrBoolCount += src.NullOrBoolCount
	dst.Int32Count += src.Int32Count
	dst.Int64DoubleTimeCount += src.Int64DoubleTimeCount
	dst.ObjectIDCount += src.ObjectIDCount
	dst.Decimal128Count += src.Decimal128Count
	dst.StringCount += src.StringCount
	dst.StringUTF8Bytes += src.StringUTF8Bytes
	dst.BinaryBytes += src.BinaryBytes
	dst.BinaryNonZeroSubtypeCount += src.BinaryNonZeroSubtypeCount
	dst.RegexCount += src.RegexCount
	dst.RegexUTF8Bytes += src.RegexUTF8Bytes
	dst.NestedObjectCount += src.NestedObjectCount
	dst.EmptyObjectCount += src.EmptyObjectCount
	dst.ArrayCount += src.ArrayCount
	dst.EmptyArrayCount += src.EmptyArrayCount
	dst.VectorCount += src.VectorCount
	dst.VectorTotalDims += src.VectorTotalDims
	dst.EmptyVectorCount += src.EmptyVectorCount
	dst.OtherBSONBytes += src.OtherBSONBytes
}

func sumShapes(entries []indexEntryBuild) schema.BSONShapeMetrics {
	var sum schema.BSONShapeMetrics
	for _, e := range entries {
		addShapeMetrics(&sum, e.shape)
	}
	return sum
}

func isNumericBSON(t bson.Type) bool {
	return t == bson.TypeDouble || t == bson.TypeInt32 || t == bson.TypeInt64 || t == bson.TypeDecimal128
}

// BSONTypeName returns the canonical BSON type name.
func BSONTypeName(t bson.Type) string {
	switch t {
	case bson.TypeDouble:
		return "Double"
	case bson.TypeString:
		return "String"
	case bson.TypeEmbeddedDocument:
		return "Document"
	case bson.TypeArray:
		return "Array"
	case bson.TypeBinary:
		return "Binary"
	case bson.TypeUndefined:
		return "Undefined"
	case bson.TypeObjectID:
		return "ObjectID"
	case bson.TypeBoolean:
		return "Boolean"
	case bson.TypeDateTime:
		return "Date"
	case bson.TypeNull:
		return "Null"
	case bson.TypeRegex:
		return "Regex"
	case bson.TypeDBPointer:
		return "DBPointer"
	case bson.TypeJavaScript:
		return "JavaScript"
	case bson.TypeSymbol:
		return "Symbol"
	case bson.TypeCodeWithScope:
		return "JavaScriptWithScope"
	case bson.TypeInt32:
		return "Int32"
	case bson.TypeTimestamp:
		return "Timestamp"
	case bson.TypeInt64:
		return "Int64"
	case bson.TypeDecimal128:
		return "Decimal128"
	case bson.TypeMinKey:
		return "MinKey"
	case bson.TypeMaxKey:
		return "MaxKey"
	default:
		return fmt.Sprintf("BSONType(0x%02x)", byte(t))
	}
}
