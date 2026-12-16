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
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// wildcardVisitor is a concrete struct passed by pointer to walkWildcardLeaves so
// wildcard leaf traversal avoids boxed interface allocations per BSON leaf.
type wildcardVisitor struct {
	stringsOnly bool
	vals        []bson.RawValue
	count       int
	utf8Bytes   int64
	pathBytes   int64
}

func wildcardPrefix(fieldPath string) string {
	if fieldPath == "$**" {
		return ""
	}
	prefix := strings.TrimSuffix(fieldPath, ".$**")
	prefix = strings.TrimSuffix(prefix, "$**")
	return strings.TrimSuffix(prefix, ".")
}

func walkWildcardLeaves(raw bson.Raw, fieldPath string, vis *wildcardVisitor) {
	prefix := wildcardPrefix(fieldPath)
	if prefix == "" {
		walkWildcardDoc(raw, true, "", 0, vis)
		return
	}
	roots := LookupPathAll(raw, strings.Split(prefix, "."))
	for _, r := range roots {
		walkWildcardVal(r, prefix, 0, vis)
	}
}

func walkWildcardDoc(doc bson.Raw, skipID bool, prefix string, depth int, vis *wildcardVisitor) {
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
		walkWildcardVal(e.Value(), p, depth+1, vis)
	}
}

func walkWildcardVal(v bson.RawValue, path string, depth int, vis *wildcardVisitor) {
	if depth > maxBSONWalkDepth {
		return
	}
	switch v.Type {
	case bson.TypeEmbeddedDocument:
		elems, err := v.Document().Elements()
		if err != nil || len(elems) == 0 {
			if !vis.stringsOnly {
				vis.vals = append(vis.vals, v)
				vis.pathBytes += int64(len(path))
				vis.count++
			}
			return
		}
		walkWildcardDoc(v.Document(), false, path, depth+1, vis)
	case bson.TypeArray:
		arrVals, err := v.Array().Values()
		if err != nil || len(arrVals) == 0 {
			if !vis.stringsOnly {
				vis.vals = append(vis.vals, v)
				vis.pathBytes += int64(len(path))
				vis.count++
			}
			return
		}
		for _, item := range arrVals {
			walkWildcardVal(item, path, depth+1, vis)
		}
	case bson.TypeString:
		if vis.stringsOnly {
			vis.count++
			vis.utf8Bytes += int64(len(v.StringValue()))
			vis.pathBytes += int64(len(path))
			return
		}
		vis.vals = append(vis.vals, v)
		vis.pathBytes += int64(len(path))
		vis.count++
	default:
		if vis.stringsOnly {
			return
		}
		vis.vals = append(vis.vals, v)
		vis.pathBytes += int64(len(path))
		vis.count++
	}
}

// expandWildcardLeafValues expands a MongoDB wildcard index key ("$**" or "prefix.$**")
// into all leaf values in the document (excluding top-level "_id" for "$**").
func expandWildcardLeafValues(raw bson.Raw, fieldPath string) ([]bson.RawValue, int64, int) {
	var vis wildcardVisitor
	walkWildcardLeaves(raw, fieldPath, &vis)
	return vis.vals, vis.pathBytes, vis.count
}

func expandWildcardStringLeaves(raw bson.Raw, fieldPath string) (count int, utf8Bytes int64, pathBytes int64) {
	vis := wildcardVisitor{stringsOnly: true}
	walkWildcardLeaves(raw, fieldPath, &vis)
	return vis.count, vis.utf8Bytes, vis.pathBytes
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
