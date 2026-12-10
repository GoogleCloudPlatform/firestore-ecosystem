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
	"math"
	"regexp"
	"strings"
	"unicode/utf8"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/gather/schema"
)

const (
	maxExactIndexEntriesPerSample = 32
	maxDetailedIndexEntries       = 4096
	maxBSONWalkDepth              = 128
)

var dunderNameRe = regexp.MustCompile(`^__.*__$`)

// DocInspectionReport holds both the per-document neutral shape sample and document-level
// structural summary metrics aggregated onto CollectionCapture.
type DocInspectionReport struct {
	Sample               schema.DocShapeSample
	MaxFieldNameBytes    int
	MaxFieldPathBytes    int
	MaxFieldValueBytes   int64
	EmptyFieldNameHits   int
	InvalidUTF8FieldHits int
	DunderFieldNameHits  int
	BSONTypeCounts       map[string]int
	IDRawBytes           int64
	IDInvalidUTF8        bool
	IDDunder             bool
}

// InspectRawDocument walks a raw BSON document in memory and returns purely numeric, PII-free
// BSON structural metrics. No field names or values are retained.
func InspectRawDocument(raw bson.Raw) DocInspectionReport {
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
			}
			d := measureValue(val, 0, "_id", true, &rep.Sample.IDShape, &rep)
			if d > rep.Sample.MaxNestingDepth {
				rep.Sample.MaxNestingDepth = d
			}
			continue
		}

		recordFieldNameMetrics(key, key, &rep)
		rep.Sample.BodyShape.FieldCount++
		rep.Sample.BodyShape.FieldNameUTF8Bytes += int64(len(key))

		d := measureValue(val, 0, key, false, &rep.Sample.BodyShape, &rep)
		if d > rep.Sample.MaxNestingDepth {
			rep.Sample.MaxNestingDepth = d
		}
	}

	return rep
}

func recordFieldNameMetrics(fieldName, fieldPath string, rep *DocInspectionReport) {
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
	}
}

func recordFieldValueBytes(rep *DocInspectionReport, n int64) {
	if rep != nil && n > rep.MaxFieldValueBytes {
		rep.MaxFieldValueBytes = n
	}
}

func measureValue(val bson.RawValue, currentDepth int, path string, isIDRoot bool, m *schema.BSONShapeMetrics, rep *DocInspectionReport) int {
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
		// BSON Binary subtype 9 is the MongoDB BSON Vector binary format.
		if sub == 9 && len(data) >= 2 {
			m.VectorCount++
			dims := estimateBSONVectorDims(data)
			if dims == 0 {
				m.EmptyVectorCount++
			} else {
				m.VectorTotalDims += dims
			}
		} else {
			m.BinaryBytes += int64(len(data))
			if sub != 0 {
				m.BinaryNonZeroSubtypeCount++
			}
		}
	case bson.TypeRegex:
		pattern, opts := val.Regex()
		m.RegexCount++
		reLen := int64(len(pattern) + len(opts))
		m.RegexUTF8Bytes += reLen
		recordFieldValueBytes(rep, reLen)
	case bson.TypeEmbeddedDocument:
		// Count container nesting depth (a top-level document field is level 1; scalars inside
		// it remain at level 1).
		nextDepth := currentDepth + 1
		if nextDepth > maxDepth {
			maxDepth = nextDepth
		}
		// Count embedded object containers (excluding the document's top-level _id container only if caller decides;
		// for nested objects inside fields or inside an object _id, record every embedded object cleanly).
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
		for _, e := range elems {
			subKey := e.Key()
			subPath := path + "." + subKey
			recordFieldNameMetrics(subKey, subPath, rep)
			m.FieldCount++
			m.FieldNameUTF8Bytes += int64(len(subKey))
			d := measureValue(e.Value(), nextDepth, subPath, false, m, rep)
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
			d := measureValue(item, nextDepth, path+"[]", false, m, rep)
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

// InspectIndexOnDocument extracts neutral value-shape and fanout measurements for a single
// secondary index on one sampled document, retaining zero values or field names.
func InspectIndexOnDocument(raw bson.Raw, redactedIndexName string, rawKeyFields, keyTypes []string, sparse bool) schema.IndexEntrySample {
	sample := schema.IndexEntrySample{
		IndexName: redactedIndexName,
	}
	if len(rawKeyFields) == 0 || (len(rawKeyFields) == 1 && rawKeyFields[0] == "_id") {
		return sample
	}

	hasText := false
	hasGeo := false
	hasVector := false
	for _, kt := range keyTypes {
		switch strings.ToLower(kt) {
		case "text":
			hasText = true
		case "2dsphere", "2d":
			hasGeo = true
		case "vector":
			hasVector = true
		}
	}

	if hasText || hasGeo {
		return inspectSearchOrGeoIndex(raw, redactedIndexName, rawKeyFields, keyTypes)
	}
	if hasVector {
		return inspectVectorIndex(raw, redactedIndexName, rawKeyFields, keyTypes)
	}

	// Standard, multikey, or wildcard secondary index: compute exact entry shapes across array/wildcard fanout.
	// Compound indexes whose fields traverse the same array of subdocuments (e.g. items.sku + items.qty)
	// align by shared array element index (N entries) rather than computing an N^k Cartesian product.
	entries := []indexEntryBuild{{}}
	totalEntries := int64(1)
	anyPresent := false
	isWildcardOnly := len(rawKeyFields) > 0
	var maxObservedRaw int64
	boundArrays := make(map[string]bool)

	for fieldIdx, fieldPath := range rawKeyFields {
		isHashed := fieldIdx < len(keyTypes) && strings.EqualFold(keyTypes[fieldIdx], "hashed")
		if !strings.Contains(fieldPath, "$**") {
			isWildcardOnly = false
		}

		var leaves []indexedLeaf
		if strings.Contains(fieldPath, "$**") {
			wVals, wPathBytes, wCount := expandWildcardLeafValues(raw, fieldPath)
			if len(wVals) == 0 {
				sample.AbsentFieldCount++
				for i := range entries {
					if isHashed {
						entries[i].shape.Int64DoubleTimeCount++
						entries[i].rawBytes += 8
					} else {
						entries[i].shape.NullOrBoolCount++
						entries[i].rawBytes++
					}
				}
				continue
			}
			anyPresent = true
			sample.PresentFieldCount += wCount
			sample.PresentFieldPathUTF8Bytes += wPathBytes
			leaves = make([]indexedLeaf, len(wVals))
			for i, wv := range wVals {
				leaves[i] = indexedLeaf{val: wv}
			}
		} else {
			foundLeaves, fieldPresent := lookupIndexLeaves(raw, strings.Split(fieldPath, "."))
			if !fieldPresent {
				sample.AbsentFieldCount++
				for i := range entries {
					if isHashed {
						entries[i].shape.Int64DoubleTimeCount++
						entries[i].rawBytes += 8
					} else {
						entries[i].shape.NullOrBoolCount++
						entries[i].rawBytes++
					}
				}
				continue
			}
			anyPresent = true
			sample.PresentFieldCount++
			sample.PresentFieldPathUTF8Bytes += int64(len(fieldPath))
			leaves = foundLeaves
		}

		sharedPaths := findSharedBoundArrayPaths(leaves, boundArrays)
		if len(sharedPaths) > 0 {
			// Correlated expansion: group incoming leaves by their already-bound array coordinates.
			leavesByKey := make(map[string][]indexedLeaf)
			for _, lf := range leaves {
				k := stepsKeyForPaths(lf.steps, sharedPaths)
				leavesByKey[k] = append(leavesByKey[k], lf)
			}

			// Compute exact totalEntries without Cartesian inflation.
			if int64(len(entries)) == totalEntries {
				var exactTotal int64
				for _, prefix := range entries {
					k := bindingsKeyForPaths(prefix.bindings, sharedPaths)
					n := int64(len(leavesByKey[k]))
					if n < 1 {
						n = 1
					}
					exactTotal = saturatingAddInt64(exactTotal, n)
				}
				totalEntries = exactTotal
			} else if len(leavesByKey) > 0 {
				var bucketSum int64
				for _, b := range leavesByKey {
					if len(b) > 0 {
						bucketSum += int64(len(b))
					} else {
						bucketSum++
					}
				}
				// Scale totalEntries by the mean per-element fanout (exact 1.0 for aligned scalar subfields).
				scaled := int64(math.Round(float64(totalEntries) * float64(bucketSum) / float64(len(leavesByKey))))
				if scaled < totalEntries {
					scaled = totalEntries
				}
				totalEntries = scaled
			}

			next := make([]indexEntryBuild, 0, min(maxDetailedIndexEntries, len(entries)))
			for _, prefix := range entries {
				k := bindingsKeyForPaths(prefix.bindings, sharedPaths)
				matched := leavesByKey[k]
				if len(matched) == 0 {
					if len(next) < maxDetailedIndexEntries {
						eb := cloneIndexEntryBuild(prefix)
						if isHashed {
							eb.shape.Int64DoubleTimeCount++
							eb.rawBytes += 8
						} else {
							eb.shape.NullOrBoolCount++
							eb.rawBytes++
						}
						next = append(next, eb)
					}
					continue
				}
				for _, lf := range matched {
					if len(next) >= maxDetailedIndexEntries {
						break
					}
					eb := cloneIndexEntryBuild(prefix)
					applyIndexedLeaf(&eb, lf, fieldPath, isHashed)
					next = append(next, eb)
				}
				if len(next) >= maxDetailedIndexEntries {
					break
				}
			}
			entries = next
			recordBoundArrayPaths(leaves, boundArrays)
			continue
		}

		// Independent expansion (scalar field, first array traversal, or distinct array).
		totalEntries = saturatingMulInt64(totalEntries, int64(len(leaves)))

		if len(leaves) == 1 {
			lf := leaves[0]
			for i := range entries {
				applyIndexedLeaf(&entries[i], lf, fieldPath, isHashed)
			}
			recordBoundArrayPaths(leaves, boundArrays)
			continue
		}

		// Expand multikey / wildcard combinations while capping detailed entry slice at maxDetailedIndexEntries
		// to bound memory on pathological Cartesian arrays while preserving true EntryCount.
		nextCap := len(entries) * len(leaves)
		if nextCap > maxDetailedIndexEntries {
			nextCap = maxDetailedIndexEntries
		}
		next := make([]indexEntryBuild, 0, nextCap)
		for _, prefix := range entries {
			for _, lf := range leaves {
				if len(next) < maxDetailedIndexEntries {
					eb := cloneIndexEntryBuild(prefix)
					applyIndexedLeaf(&eb, lf, fieldPath, isHashed)
					next = append(next, eb)
				} else if len(entries) == 1 {
					if isHashed {
						if rawLen := prefix.rawBytes + 8; rawLen > maxObservedRaw {
							maxObservedRaw = rawLen
						}
					} else if !lf.missing {
						if rawLen := prefix.rawBytes + indexValueRawBytes(lf.val); rawLen > maxObservedRaw {
							maxObservedRaw = rawLen
						}
					}
				} else {
					break
				}
			}
			if len(next) >= maxDetailedIndexEntries && len(entries) > 1 {
				break
			}
		}
		entries = next
		recordBoundArrayPaths(leaves, boundArrays)
	}

	if (sparse || isWildcardOnly) && !anyPresent {
		return sample
	}

	// Cap EntryCount to math.MaxInt32 to keep JSON integer fields portable across 32-bit parsers.
	if totalEntries > math.MaxInt32 {
		sample.EntryCount = math.MaxInt32
	} else {
		sample.EntryCount = int(totalEntries)
	}
	maxRaw := maxObservedRaw
	for _, eb := range entries {
		if eb.rawBytes > maxRaw {
			maxRaw = eb.rawBytes
		}
	}
	sample.MaxSingleEntryRawBytes = maxRaw

	if len(entries) <= maxExactIndexEntriesPerSample && sample.EntryCount <= maxExactIndexEntriesPerSample {
		sample.EntryShapes = make([]schema.BSONShapeMetrics, len(entries))
		for i, eb := range entries {
			sample.EntryShapes[i] = eb.shape
		}
	} else {
		exactN := len(entries)
		if exactN > maxExactIndexEntriesPerSample {
			exactN = maxExactIndexEntriesPerSample
		}
		sample.EntryShapes = make([]schema.BSONShapeMetrics, exactN)
		for i := 0; i < exactN; i++ {
			sample.EntryShapes[i] = entries[i].shape
		}
		if len(entries) > exactN {
			overflowSum := sumShapes(entries[exactN:])
			sample.OverflowSumShape = &overflowSum
			sample.OverflowEntryCount = len(entries) - exactN
		}
		sample.AvgEntryShape = nil
	}
	return sample
}

type arrayStep struct {
	path string
	idx  int
}

type indexedLeaf struct {
	val     bson.RawValue
	steps   []arrayStep
	missing bool
}

type indexEntryBuild struct {
	shape    schema.BSONShapeMetrics
	rawBytes int64
	bindings map[string]int
}

func cloneIndexEntryBuild(in indexEntryBuild) indexEntryBuild {
	out := indexEntryBuild{
		shape:    in.shape,
		rawBytes: in.rawBytes,
	}
	if len(in.bindings) > 0 {
		out.bindings = make(map[string]int, len(in.bindings))
		for k, v := range in.bindings {
			out.bindings[k] = v
		}
	}
	return out
}

func applyIndexedLeaf(eb *indexEntryBuild, lf indexedLeaf, fieldPath string, isHashed bool) {
	if isHashed {
		// MongoDB hashed indexes store a 64-bit integer hash (8 bytes) regardless of field type/size.
		eb.shape.Int64DoubleTimeCount++
		eb.rawBytes += 8
	} else if lf.missing {
		eb.shape.NullOrBoolCount++
		eb.rawBytes++
	} else {
		addIndexValueToEntry(eb, lf.val, fieldPath)
	}
	if len(lf.steps) > 0 {
		if eb.bindings == nil {
			eb.bindings = make(map[string]int, len(lf.steps))
		}
		for _, st := range lf.steps {
			eb.bindings[st.path] = st.idx
		}
	}
}

func recordBoundArrayPaths(leaves []indexedLeaf, bound map[string]bool) {
	for _, lf := range leaves {
		for _, st := range lf.steps {
			bound[st.path] = true
		}
	}
}

func findSharedBoundArrayPaths(leaves []indexedLeaf, bound map[string]bool) []string {
	if len(bound) == 0 {
		return nil
	}
	seen := make(map[string]bool)
	var out []string
	for _, lf := range leaves {
		for _, st := range lf.steps {
			if bound[st.path] && !seen[st.path] {
				seen[st.path] = true
				out = append(out, st.path)
			}
		}
	}
	return out
}

func stepsKeyForPaths(steps []arrayStep, paths []string) string {
	var sb strings.Builder
	for i, p := range paths {
		if i > 0 {
			sb.WriteByte('|')
		}
		idx := -1
		for _, st := range steps {
			if st.path == p {
				idx = st.idx
				break
			}
		}
		fmt.Fprintf(&sb, "%s=%d", p, idx)
	}
	return sb.String()
}

func bindingsKeyForPaths(bindings map[string]int, paths []string) string {
	var sb strings.Builder
	for i, p := range paths {
		if i > 0 {
			sb.WriteByte('|')
		}
		idx, ok := bindings[p]
		if !ok {
			idx = -1
		}
		fmt.Fprintf(&sb, "%s=%d", p, idx)
	}
	return sb.String()
}

func saturatingAddInt64(a, b int64) int64 {
	if b > 0 && a > math.MaxInt64-b {
		return math.MaxInt64
	}
	return a + b
}

func lookupIndexLeaves(doc bson.Raw, parts []string) ([]indexedLeaf, bool) {
	if len(parts) == 0 {
		return nil, false
	}
	var out []indexedLeaf
	present := false
	lookupIndexLeavesInto(doc, parts, "", nil, 0, &out, &present)
	return out, present
}

func lookupIndexLeavesInto(doc bson.Raw, parts []string, prefix string, steps []arrayStep, depth int, out *[]indexedLeaf, present *bool) {
	if depth > maxBSONWalkDepth {
		return
	}
	seg := parts[0]
	nextPrefix := seg
	if prefix != "" {
		nextPrefix = prefix + "." + seg
	}
	v, err := doc.LookupErr(seg)
	if err != nil {
		if len(steps) > 0 {
			cp := append([]arrayStep(nil), steps...)
			*out = append(*out, indexedLeaf{steps: cp, missing: true})
		}
		return
	}
	if len(parts) == 1 {
		*present = true
		if v.Type == bson.TypeArray {
			arrVals, aerr := v.Array().Values()
			if aerr != nil || len(arrVals) == 0 {
				cp := append([]arrayStep(nil), steps...)
				*out = append(*out, indexedLeaf{val: v, steps: cp})
				return
			}
			for i, item := range arrVals {
				cp := make([]arrayStep, len(steps)+1)
				copy(cp, steps)
				cp[len(steps)] = arrayStep{path: nextPrefix, idx: i}
				*out = append(*out, indexedLeaf{val: item, steps: cp})
			}
			return
		}
		cp := append([]arrayStep(nil), steps...)
		*out = append(*out, indexedLeaf{val: v, steps: cp})
		return
	}
	descendIndexLeafValue(v, parts[1:], nextPrefix, steps, depth+1, out, present)
}

func descendIndexLeafValue(v bson.RawValue, rest []string, prefix string, steps []arrayStep, depth int, out *[]indexedLeaf, present *bool) {
	if depth > maxBSONWalkDepth {
		return
	}
	switch v.Type {
	case bson.TypeEmbeddedDocument:
		lookupIndexLeavesInto(v.Document(), rest, prefix, steps, depth+1, out, present)
	case bson.TypeArray:
		arrVals, err := v.Array().Values()
		if err != nil {
			return
		}
		for i, item := range arrVals {
			cp := make([]arrayStep, len(steps)+1)
			copy(cp, steps)
			cp[len(steps)] = arrayStep{path: prefix, idx: i}
			if item.Type == bson.TypeEmbeddedDocument {
				lookupIndexLeavesInto(item.Document(), rest, prefix, cp, depth+1, out, present)
			} else if item.Type == bson.TypeArray {
				descendIndexLeafValue(item, rest, prefix+"[]", cp, depth+1, out, present)
			} else {
				*out = append(*out, indexedLeaf{steps: cp, missing: true})
			}
		}
	default:
		if len(steps) > 0 {
			cp := append([]arrayStep(nil), steps...)
			*out = append(*out, indexedLeaf{steps: cp, missing: true})
		}
	}
}

func saturatingMulInt64(a, b int64) int64 {
	if a <= 0 || b <= 0 {
		return 0
	}
	if a > math.MaxInt64/b {
		return math.MaxInt64
	}
	return a * b
}

func isEmptyBSONArray(v bson.RawValue) bool {
	if v.Type != bson.TypeArray {
		return false
	}
	vals, err := v.Array().Values()
	return err != nil || len(vals) == 0
}

func indexValueRawBytes(v bson.RawValue) int64 {
	if isEmptyBSONArray(v) {
		return 0
	}
	return int64(len(v.Value))
}

func addIndexValueToEntry(eb *indexEntryBuild, v bson.RawValue, fieldPath string) {
	if isEmptyBSONArray(v) {
		eb.shape.ArrayCount++
		eb.shape.EmptyArrayCount++
		return
	}
	measureValue(v, 1, fieldPath, false, &eb.shape, nil)
	eb.rawBytes += int64(len(v.Value))
}

// expandWildcardLeafValues expands a MongoDB wildcard index key ("$**" or "prefix.$**")
// into all leaf values in the document (excluding top-level "_id" for "$**").
func expandWildcardLeafValues(raw bson.Raw, fieldPath string) ([]bson.RawValue, int64, int) {
	var vals []bson.RawValue
	var pathBytes int64
	var fieldCount int

	if fieldPath == "$**" {
		collectWildcardDoc(raw, true, "", 0, &vals, &pathBytes, &fieldCount)
		return vals, pathBytes, fieldCount
	}

	prefix := strings.TrimSuffix(fieldPath, ".$**")
	prefix = strings.TrimSuffix(prefix, "$**")
	prefix = strings.TrimSuffix(prefix, ".")
	if prefix == "" {
		collectWildcardDoc(raw, true, "", 0, &vals, &pathBytes, &fieldCount)
		return vals, pathBytes, fieldCount
	}
	roots := LookupPathAll(raw, strings.Split(prefix, "."))
	for _, r := range roots {
		collectWildcardVal(r, prefix, 0, &vals, &pathBytes, &fieldCount)
	}
	return vals, pathBytes, fieldCount
}

func collectWildcardDoc(doc bson.Raw, skipID bool, prefix string, depth int, vals *[]bson.RawValue, pathBytes *int64, fieldCount *int) {
	if depth > maxBSONWalkDepth {
		return
	}
	elems, err := doc.Elements()
	if err != nil {
		return
	}
	for _, e := range elems {
		k := e.Key()
		if skipID && k == "_id" {
			continue
		}
		p := k
		if prefix != "" {
			p = prefix + "." + k
		}
		collectWildcardVal(e.Value(), p, depth+1, vals, pathBytes, fieldCount)
	}
}

func collectWildcardVal(v bson.RawValue, path string, depth int, vals *[]bson.RawValue, pathBytes *int64, fieldCount *int) {
	if depth > maxBSONWalkDepth {
		return
	}
	switch v.Type {
	case bson.TypeEmbeddedDocument:
		elems, err := v.Document().Elements()
		if err != nil || len(elems) == 0 {
			*vals = append(*vals, v)
			*pathBytes += int64(len(path))
			*fieldCount++
			return
		}
		collectWildcardDoc(v.Document(), false, path, depth+1, vals, pathBytes, fieldCount)
	case bson.TypeArray:
		arrVals, err := v.Array().Values()
		if err != nil || len(arrVals) == 0 {
			*vals = append(*vals, v)
			*pathBytes += int64(len(path))
			*fieldCount++
			return
		}
		for _, item := range arrVals {
			collectWildcardVal(item, path, depth+1, vals, pathBytes, fieldCount)
		}
	default:
		*vals = append(*vals, v)
		*pathBytes += int64(len(path))
		*fieldCount++
	}
}

func expandWildcardStringLeaves(raw bson.Raw, fieldPath string) (count int, utf8Bytes int64, pathBytes int64) {
	prefix := strings.TrimSuffix(fieldPath, ".$**")
	prefix = strings.TrimSuffix(prefix, "$**")
	prefix = strings.TrimSuffix(prefix, ".")
	if prefix == "" {
		collectWildcardStringDoc(raw, true, "", 0, &count, &utf8Bytes, &pathBytes)
		return count, utf8Bytes, pathBytes
	}
	roots := LookupPathAll(raw, strings.Split(prefix, "."))
	for _, r := range roots {
		collectWildcardStringVal(r, prefix, 0, &count, &utf8Bytes, &pathBytes)
	}
	return count, utf8Bytes, pathBytes
}

func collectWildcardStringDoc(doc bson.Raw, skipID bool, prefix string, depth int, count *int, utf8Bytes *int64, pathBytes *int64) {
	if depth > maxBSONWalkDepth {
		return
	}
	elems, err := doc.Elements()
	if err != nil {
		return
	}
	for _, e := range elems {
		k := e.Key()
		if skipID && k == "_id" {
			continue
		}
		p := k
		if prefix != "" {
			p = prefix + "." + k
		}
		collectWildcardStringVal(e.Value(), p, depth+1, count, utf8Bytes, pathBytes)
	}
}

func collectWildcardStringVal(v bson.RawValue, path string, depth int, count *int, utf8Bytes *int64, pathBytes *int64) {
	if depth > maxBSONWalkDepth {
		return
	}
	switch v.Type {
	case bson.TypeString:
		*count++
		*utf8Bytes += int64(len(v.StringValue()))
		*pathBytes += int64(len(path))
	case bson.TypeEmbeddedDocument:
		collectWildcardStringDoc(v.Document(), false, path, depth+1, count, utf8Bytes, pathBytes)
	case bson.TypeArray:
		arrVals, err := v.Array().Values()
		if err != nil {
			return
		}
		for _, item := range arrVals {
			collectWildcardStringVal(item, path, depth+1, count, utf8Bytes, pathBytes)
		}
	}
}

func sumShapes(entries []indexEntryBuild) schema.BSONShapeMetrics {
	var sum schema.BSONShapeMetrics
	for _, e := range entries {
		s := e.shape
		sum.FieldCount += s.FieldCount
		sum.FieldNameUTF8Bytes += s.FieldNameUTF8Bytes
		sum.NullOrBoolCount += s.NullOrBoolCount
		sum.Int32Count += s.Int32Count
		sum.Int64DoubleTimeCount += s.Int64DoubleTimeCount
		sum.ObjectIDCount += s.ObjectIDCount
		sum.Decimal128Count += s.Decimal128Count
		sum.StringCount += s.StringCount
		sum.StringUTF8Bytes += s.StringUTF8Bytes
		sum.BinaryBytes += s.BinaryBytes
		sum.BinaryNonZeroSubtypeCount += s.BinaryNonZeroSubtypeCount
		sum.RegexCount += s.RegexCount
		sum.RegexUTF8Bytes += s.RegexUTF8Bytes
		sum.NestedObjectCount += s.NestedObjectCount
		sum.EmptyObjectCount += s.EmptyObjectCount
		sum.ArrayCount += s.ArrayCount
		sum.EmptyArrayCount += s.EmptyArrayCount
		sum.VectorCount += s.VectorCount
		sum.VectorTotalDims += s.VectorTotalDims
		sum.EmptyVectorCount += s.EmptyVectorCount
		sum.OtherBSONBytes += s.OtherBSONBytes
	}
	return sum
}

func inspectSearchOrGeoIndex(raw bson.Raw, redactedIndexName string, rawKeyFields, keyTypes []string) schema.IndexEntrySample {
	sample := schema.IndexEntrySample{
		IndexName: redactedIndexName,
	}
	var nonText schema.BSONShapeMetrics
	hasNonText := false

	for i, fieldPath := range rawKeyFields {
		kt := ""
		if i < len(keyTypes) {
			kt = strings.ToLower(keyTypes[i])
		}
		if strings.Contains(fieldPath, "$**") && kt == "text" {
			cnt, utf8Bytes, wPathBytes := expandWildcardStringLeaves(raw, fieldPath)
			if cnt > 0 {
				sample.PresentFieldCount += cnt
				sample.PresentFieldPathUTF8Bytes += wPathBytes
				sample.TextStringCount += cnt
				sample.TextStringUTF8Bytes += utf8Bytes
			}
			continue
		}

		found := LookupPathAll(raw, strings.Split(fieldPath, "."))
		if len(found) == 0 {
			continue
		}
		switch kt {
		case "text":
			var cnt int
			var utf8Bytes int64
			for _, v := range found {
				c, b := countAndSumStrings(v)
				cnt += c
				utf8Bytes += b
			}
			if cnt > 0 {
				sample.PresentFieldCount += cnt
				sample.PresentFieldPathUTF8Bytes += int64(cnt) * int64(len(fieldPath))
				sample.TextStringCount += cnt
				sample.TextStringUTF8Bytes += utf8Bytes
			}
		case "2dsphere", "2d":
			pts := 0
			for _, v := range found {
				pts += countGeoPoints(v)
			}
			if pts > 0 {
				sample.PresentFieldCount += pts
				sample.PresentFieldPathUTF8Bytes += int64(pts) * int64(len(fieldPath))
				sample.GeoPointCount += pts
			}
		default:
			sample.PresentFieldCount++
			sample.PresentFieldPathUTF8Bytes += int64(len(fieldPath))
			for _, v := range found {
				measureValue(v, 1, fieldPath, false, &nonText, nil)
			}
			hasNonText = true
		}
	}

	if sample.PresentFieldCount > 0 {
		sample.EntryCount = 1
		if sample.GeoPointCount > 1 && sample.TextStringCount == 0 {
			sample.EntryCount = sample.GeoPointCount
		}
		if hasNonText {
			sample.NonTextValueShape = &nonText
		}
	}
	return sample
}

// inspectVectorIndex measures a vectorSearch index (embedding vector plus optional companion
// scalar filter fields) as a single index entry rather than expanding a numeric embedding
// array into N scalar multikey entries.
func inspectVectorIndex(raw bson.Raw, redactedIndexName string, rawKeyFields, keyTypes []string) schema.IndexEntrySample {
	sample := schema.IndexEntrySample{
		IndexName: redactedIndexName,
	}
	var shape schema.BSONShapeMetrics
	var rawBytes int64
	anyPresent := false

	for i, fieldPath := range rawKeyFields {
		kt := ""
		if i < len(keyTypes) {
			kt = strings.ToLower(keyTypes[i])
		}
		found := LookupPathAll(raw, strings.Split(fieldPath, "."))
		if len(found) == 0 {
			sample.AbsentFieldCount++
			continue
		}
		anyPresent = true
		sample.PresentFieldCount++
		sample.PresentFieldPathUTF8Bytes += int64(len(fieldPath))

		if kt == "vector" {
			for _, v := range found {
				switch v.Type {
				case bson.TypeBinary:
					sub, data := v.Binary()
					rawBytes += int64(len(data))
					if sub == 9 && len(data) >= 2 {
						shape.VectorCount++
						dims := estimateBSONVectorDims(data)
						if dims == 0 {
							shape.EmptyVectorCount++
						} else {
							shape.VectorTotalDims += dims
						}
					} else {
						shape.BinaryBytes += int64(len(data))
						if sub != 0 {
							shape.BinaryNonZeroSubtypeCount++
						}
					}
				case bson.TypeArray:
					vals, err := v.Array().Values()
					rawBytes += int64(len(v.Value))
					if err == nil {
						dims := 0
						for _, item := range vals {
							if isNumericBSON(item.Type) {
								dims++
							}
						}
						shape.VectorCount++
						if dims == 0 {
							shape.EmptyVectorCount++
						} else {
							shape.VectorTotalDims += dims
						}
					}
				default:
					measureValue(v, 1, fieldPath, false, &shape, nil)
					rawBytes += int64(len(v.Value))
				}
			}
			continue
		}

		for _, v := range found {
			measureValue(v, 1, fieldPath, false, &shape, nil)
			rawBytes += int64(len(v.Value))
		}
	}

	if anyPresent {
		sample.EntryCount = 1
		sample.EntryShapes = []schema.BSONShapeMetrics{shape}
		sample.MaxSingleEntryRawBytes = rawBytes
	}
	return sample
}

func countAndSumStrings(val bson.RawValue) (int, int64) {
	return countAndSumStringsDepth(val, 0)
}

func countAndSumStringsDepth(val bson.RawValue, depth int) (int, int64) {
	if depth > maxBSONWalkDepth {
		return 0, 0
	}
	switch val.Type {
	case bson.TypeString:
		return 1, int64(len(val.StringValue()))
	case bson.TypeArray:
		vals, err := val.Array().Values()
		if err != nil {
			return 0, 0
		}
		var cnt int
		var sum int64
		for _, item := range vals {
			c, b := countAndSumStringsDepth(item, depth+1)
			cnt += c
			sum += b
		}
		return cnt, sum
	default:
		return 0, 0
	}
}

func countGeoPoints(val bson.RawValue) int {
	return countGeoPointsDepth(val, 0)
}

func countGeoPointsDepth(val bson.RawValue, depth int) int {
	if depth > maxBSONWalkDepth {
		return 0
	}
	switch val.Type {
	case bson.TypeEmbeddedDocument:
		doc := val.Document()
		tVal, err := doc.LookupErr("type")
		if err == nil && tVal.Type == bson.TypeString {
			switch tVal.StringValue() {
			case "Point", "MultiPoint", "LineString", "Polygon", "MultiLineString", "MultiPolygon":
				if coords, cerr := doc.LookupErr("coordinates"); cerr == nil {
					return countGeoCoordinatesDepth(coords, depth+1)
				}
				return 0
			case "GeometryCollection":
				if geoms, gerr := doc.LookupErr("geometries"); gerr == nil && geoms.Type == bson.TypeArray {
					vals, verr := geoms.Array().Values()
					if verr != nil {
						return 0
					}
					total := 0
					for _, g := range vals {
						total += countGeoPointsDepth(g, depth+1)
					}
					return total
				}
				return 0
			default:
				return 0
			}
		}
		// Legacy 2d coordinate document: e.g. {lng: -122.3, lat: 47.6} or {x: 1, y: 2}.
		elems, eerr := doc.Elements()
		if eerr == nil && len(elems) == 2 && isNumericBSON(elems[0].Value().Type) && isNumericBSON(elems[1].Value().Type) {
			return 1
		}
		return 0
	case bson.TypeArray:
		vals, err := val.Array().Values()
		if err != nil || len(vals) == 0 {
			return 0
		}
		if len(vals) == 2 && isNumericBSON(vals[0].Type) && isNumericBSON(vals[1].Type) {
			return 1
		}
		total := 0
		for _, item := range vals {
			total += countGeoPointsDepth(item, depth+1)
		}
		return total
	default:
		return 0
	}
}

func countGeoCoordinatesDepth(val bson.RawValue, depth int) int {
	if depth > maxBSONWalkDepth || val.Type != bson.TypeArray {
		return 0
	}
	vals, err := val.Array().Values()
	if err != nil || len(vals) == 0 {
		return 0
	}
	if len(vals) >= 2 && isNumericBSON(vals[0].Type) && isNumericBSON(vals[1].Type) {
		return 1
	}
	total := 0
	for _, item := range vals {
		total += countGeoCoordinatesDepth(item, depth+1)
	}
	return total
}

func isNumericBSON(t bson.Type) bool {
	return t == bson.TypeDouble || t == bson.TypeInt32 || t == bson.TypeInt64 || t == bson.TypeDecimal128
}

// LookupPath traverses dot-separated BSON field paths and returns the first matching value,
// including across intermediate arrays of subdocuments.
func LookupPath(doc bson.Raw, parts []string) (bson.RawValue, error) {
	vals := LookupPathAll(doc, parts)
	if len(vals) == 0 {
		return bson.RawValue{}, fmt.Errorf("path %q not found", strings.Join(parts, "."))
	}
	return vals[0], nil
}

// LookupPathAll traverses dot-separated BSON field paths and returns ALL matching values,
// expanding across intermediate arrays of embedded documents (e.g., "items.sku").
func LookupPathAll(doc bson.Raw, parts []string) []bson.RawValue {
	if len(parts) == 0 {
		return nil
	}
	var out []bson.RawValue
	lookupPathAllInto(doc, parts, 0, &out)
	return out
}

func lookupPathAllInto(doc bson.Raw, parts []string, depth int, out *[]bson.RawValue) {
	if depth > maxBSONWalkDepth {
		return
	}
	v, err := doc.LookupErr(parts[0])
	if err != nil {
		return
	}
	if len(parts) == 1 {
		*out = append(*out, v)
		return
	}
	descendPathValue(v, parts[1:], depth+1, out)
}

func descendPathValue(v bson.RawValue, rest []string, depth int, out *[]bson.RawValue) {
	if depth > maxBSONWalkDepth {
		return
	}
	switch v.Type {
	case bson.TypeEmbeddedDocument:
		lookupPathAllInto(v.Document(), rest, depth+1, out)
	case bson.TypeArray:
		arrVals, err := v.Array().Values()
		if err != nil {
			return
		}
		for _, item := range arrVals {
			descendPathValue(item, rest, depth+1, out)
		}
	}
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
