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

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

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
				measureValue(v, 1, fieldPath, false, false, false, &nonText, nil)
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
					recordBinaryMetric(&shape, sub, data)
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
					measureValue(v, 1, fieldPath, false, false, false, &shape, nil)
					rawBytes += int64(len(v.Value))
				}
			}
			continue
		}

		for _, v := range found {
			measureValue(v, 1, fieldPath, false, false, false, &shape, nil)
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
