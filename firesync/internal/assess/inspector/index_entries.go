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
	"fmt"
	"math"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

// InspectIndexOnDocument extracts neutral value-shape and fanout measurements for a single
// secondary index on one sampled document, retaining zero values or field names.
func InspectIndexOnDocument(raw bson.Raw, redactedIndexName string, rawKeyFields, keyTypes []string, sparse bool) schema.IndexEntrySample {
	sample := schema.IndexEntrySample{
		IndexName: redactedIndexName,
	}
	if len(rawKeyFields) == 0 || (len(rawKeyFields) == 1 && rawKeyFields[0] == "_id") {
		return sample
	}

	hasText, hasGeo, hasVector := classifySpecialIndexTypes(keyTypes)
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
	var boundArrays map[string]bool

	for fieldIdx, fieldPath := range rawKeyFields {
		isHashed := fieldIdx < len(keyTypes) && strings.EqualFold(keyTypes[fieldIdx], "hashed")
		if !strings.Contains(fieldPath, "$**") {
			isWildcardOnly = false
		}

		leaves, present := collectFieldIndexLeaves(raw, fieldPath, &sample)
		if !present {
			sample.AbsentFieldCount++
			for i := range entries {
				applyMissingOrHashed(&entries[i], isHashed)
			}
			continue
		}
		anyPresent = true

		if len(boundArrays) > 0 {
			if sharedPaths := findSharedBoundArrayPaths(leaves, boundArrays); len(sharedPaths) > 0 {
				entries, totalEntries = expandCorrelatedField(entries, totalEntries, leaves, sharedPaths, fieldPath, isHashed)
				boundArrays = recordBoundArrayPaths(leaves, boundArrays)
				continue
			}
		}

		entries, totalEntries, maxObservedRaw = expandIndependentField(entries, totalEntries, maxObservedRaw, leaves, fieldPath, isHashed)
		boundArrays = recordBoundArrayPaths(leaves, boundArrays)
	}

	if (sparse || isWildcardOnly) && !anyPresent {
		return sample
	}
	finalizeIndexEntrySample(&sample, entries, totalEntries, maxObservedRaw)
	return sample
}

func classifySpecialIndexTypes(keyTypes []string) (hasText, hasGeo, hasVector bool) {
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
	return hasText, hasGeo, hasVector
}

func collectFieldIndexLeaves(raw bson.Raw, fieldPath string, sample *schema.IndexEntrySample) ([]indexedLeaf, bool) {
	if strings.Contains(fieldPath, "$**") {
		wVals, wPathBytes, wCount := expandWildcardLeafValues(raw, fieldPath)
		if len(wVals) == 0 {
			return nil, false
		}
		sample.PresentFieldCount += wCount
		sample.PresentFieldPathUTF8Bytes += wPathBytes
		leaves := make([]indexedLeaf, len(wVals))
		for i, wv := range wVals {
			leaves[i] = indexedLeaf{val: wv}
		}
		return leaves, true
	}

	foundLeaves, fieldPresent := lookupIndexLeaves(raw, strings.Split(fieldPath, "."))
	if !fieldPresent {
		return nil, false
	}
	sample.PresentFieldCount++
	sample.PresentFieldPathUTF8Bytes += int64(len(fieldPath))
	return foundLeaves, true
}

func expandCorrelatedField(entries []indexEntryBuild, totalEntries int64, leaves []indexedLeaf, sharedPaths []string, fieldPath string, isHashed bool) ([]indexEntryBuild, int64) {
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
				applyMissingOrHashed(&eb, isHashed)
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
	return next, totalEntries
}

func expandIndependentField(entries []indexEntryBuild, totalEntries, maxObservedRaw int64, leaves []indexedLeaf, fieldPath string, isHashed bool) ([]indexEntryBuild, int64, int64) {
	totalEntries = saturatingMulInt64(totalEntries, int64(len(leaves)))

	if len(leaves) == 1 {
		lf := leaves[0]
		for i := range entries {
			applyIndexedLeaf(&entries[i], lf, fieldPath, isHashed)
		}
		return entries, totalEntries, maxObservedRaw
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
	return next, totalEntries, maxObservedRaw
}

func finalizeIndexEntrySample(sample *schema.IndexEntrySample, entries []indexEntryBuild, totalEntries, maxObservedRaw int64) {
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
		return
	}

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

func applyMissingOrHashed(eb *indexEntryBuild, isHashed bool) {
	if isHashed {
		// MongoDB hashed indexes store a 64-bit integer hash (8 bytes) regardless of field type/size.
		eb.shape.Int64DoubleTimeCount++
		eb.rawBytes += 8
		return
	}
	eb.shape.NullOrBoolCount++
	eb.rawBytes++
}

func applyIndexedLeaf(eb *indexEntryBuild, lf indexedLeaf, fieldPath string, isHashed bool) {
	if isHashed || lf.missing {
		applyMissingOrHashed(eb, isHashed)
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

func recordBoundArrayPaths(leaves []indexedLeaf, bound map[string]bool) map[string]bool {
	for _, lf := range leaves {
		for _, st := range lf.steps {
			if bound == nil {
				bound = make(map[string]bool)
			}
			bound[st.path] = true
		}
	}
	return bound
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
	measureValue(v, 1, fieldPath, false, false, false, &eb.shape, nil)
	eb.rawBytes += int64(len(v.Value))
}
