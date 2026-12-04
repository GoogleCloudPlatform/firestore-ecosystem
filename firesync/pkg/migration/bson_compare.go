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
	"cmp"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

// CompareBSONValues compares two BSON ID values of the same canonical BSON type family.
// Returns -1 if a < b, 0 if a == b, 1 if a > b, or error if types cannot be compared.
func CompareBSONValues(a, b any) (int, error) {
	if a == nil && b == nil {
		return 0, nil
	}
	if a == nil {
		return -1, nil
	}
	if b == nil {
		return 1, nil
	}

	if numCmp, ok := compareBSONNumbers(a, b); ok {
		return numCmp, nil
	}

	switch valA := a.(type) {
	case primitive.ObjectID:
		if valB, ok := b.(primitive.ObjectID); ok {
			return bytes.Compare(valA[:], valB[:]), nil
		}
	case string:
		if valB, ok := b.(string); ok {
			return cmp.Compare(valA, valB), nil
		}
		if symB, ok := b.(primitive.Symbol); ok {
			return cmp.Compare(valA, string(symB)), nil
		}
	case primitive.Symbol:
		if valB, ok := b.(primitive.Symbol); ok {
			return cmp.Compare(string(valA), string(valB)), nil
		}
		if valB, ok := b.(string); ok {
			return cmp.Compare(string(valA), valB), nil
		}
	case primitive.DateTime:
		if valB, ok := b.(primitive.DateTime); ok {
			return cmp.Compare(valA, valB), nil
		}
		if valB, ok := b.(time.Time); ok {
			return cmp.Compare(int64(valA), int64(primitive.NewDateTimeFromTime(valB))), nil
		}
	case time.Time:
		if valB, ok := b.(time.Time); ok {
			return valA.Compare(valB), nil
		}
		if valB, ok := b.(primitive.DateTime); ok {
			return cmp.Compare(int64(primitive.NewDateTimeFromTime(valA)), int64(valB)), nil
		}
	case primitive.Timestamp:
		if valB, ok := b.(primitive.Timestamp); ok {
			return primitive.CompareTimestamp(valA, valB), nil
		}
	case primitive.Binary:
		if valB, ok := b.(primitive.Binary); ok {
			return compareBSONBinary(valA.Subtype, valA.Data, valB.Subtype, valB.Data), nil
		}
		if valB, ok := b.([]byte); ok {
			return compareBSONBinary(valA.Subtype, valA.Data, 0x00, valB), nil
		}
	case []byte:
		if valB, ok := b.([]byte); ok {
			return compareBSONBinary(0x00, valA, 0x00, valB), nil
		}
		if valB, ok := b.(primitive.Binary); ok {
			return compareBSONBinary(0x00, valA, valB.Subtype, valB.Data), nil
		}
	case bool:
		if valB, ok := b.(bool); ok {
			if valA == valB {
				return 0, nil
			}
			if !valA && valB {
				return -1, nil
			}
			return 1, nil
		}
	case bson.D:
		if valB, ok := b.(bson.D); ok {
			minLen := min(len(valA), len(valB))
			for i := 0; i < minLen; i++ {
				rankA := bsonCanonicalTypeRank(valA[i].Value)
				rankB := bsonCanonicalTypeRank(valB[i].Value)
				if rankA >= 0 && rankB >= 0 && rankA != rankB {
					return cmp.Compare(rankA, rankB), nil
				}
				if keyCmp := cmp.Compare(valA[i].Key, valB[i].Key); keyCmp != 0 {
					return keyCmp, nil
				}
				valCmp, err := CompareBSONValues(valA[i].Value, valB[i].Value)
				if err != nil {
					return 0, err
				}
				if valCmp != 0 {
					return valCmp, nil
				}
			}
			return cmp.Compare(len(valA), len(valB)), nil
		}
	case bson.A:
		if valB, ok := b.(bson.A); ok {
			return compareBSONArrays([]any(valA), []any(valB))
		}
		if valB, ok := b.([]any); ok {
			return compareBSONArrays([]any(valA), valB)
		}
	case []any:
		if valB, ok := b.([]any); ok {
			return compareBSONArrays(valA, valB)
		}
		if valB, ok := b.(bson.A); ok {
			return compareBSONArrays(valA, []any(valB))
		}
	case primitive.MinKey:
		if _, ok := b.(primitive.MinKey); ok {
			return 0, nil
		}
	case primitive.MaxKey:
		if _, ok := b.(primitive.MaxKey); ok {
			return 0, nil
		}
	case primitive.Regex:
		if valB, ok := b.(primitive.Regex); ok {
			if patternCmp := cmp.Compare(valA.Pattern, valB.Pattern); patternCmp != 0 {
				return patternCmp, nil
			}
			return cmp.Compare(valA.Options, valB.Options), nil
		}
	case primitive.Null:
		if _, ok := b.(primitive.Null); ok {
			return 0, nil
		}
	}
	return 0, fmt.Errorf("incompatible types for BSON comparison: %T vs %T", a, b)
}

type parsedBSONNumber struct {
	isNaN   bool
	infSign int
	bf      *big.Float
}

func parseExactBSONNumber(v any) (parsedBSONNumber, bool) {
	switch n := v.(type) {
	case int:
		return parsedBSONNumber{bf: new(big.Float).SetPrec(128).SetInt64(int64(n))}, true
	case int32:
		return parsedBSONNumber{bf: new(big.Float).SetPrec(128).SetInt64(int64(n))}, true
	case int64:
		return parsedBSONNumber{bf: new(big.Float).SetPrec(128).SetInt64(n)}, true
	case float32:
		f := float64(n)
		if math.IsNaN(f) {
			return parsedBSONNumber{isNaN: true}, true
		}
		if math.IsInf(f, -1) {
			return parsedBSONNumber{infSign: -1}, true
		}
		if math.IsInf(f, 1) {
			return parsedBSONNumber{infSign: 1}, true
		}
		return parsedBSONNumber{bf: new(big.Float).SetPrec(128).SetFloat64(f)}, true
	case float64:
		if math.IsNaN(n) {
			return parsedBSONNumber{isNaN: true}, true
		}
		if math.IsInf(n, -1) {
			return parsedBSONNumber{infSign: -1}, true
		}
		if math.IsInf(n, 1) {
			return parsedBSONNumber{infSign: 1}, true
		}
		return parsedBSONNumber{bf: new(big.Float).SetPrec(128).SetFloat64(n)}, true
	case primitive.Decimal128:
		if n.IsNaN() {
			return parsedBSONNumber{isNaN: true}, true
		}
		if sign := n.IsInf(); sign != 0 {
			return parsedBSONNumber{infSign: sign}, true
		}
		bf, _, err := new(big.Float).SetPrec(128).Parse(n.String(), 10)
		if err != nil {
			return parsedBSONNumber{}, false
		}
		return parsedBSONNumber{bf: bf}, true
	default:
		return parsedBSONNumber{}, false
	}
}

func compareBSONNumbers(a, b any) (int, bool) {
	if intA, okA := toInt64(a); okA {
		if intB, okB := toInt64(b); okB {
			return cmp.Compare(intA, intB), true
		}
	}
	if fltA, okA := toDirectFloat64(a); okA {
		if fltB, okB := toDirectFloat64(b); okB {
			return cmp.Compare(fltA, fltB), true
		}
	}

	numA, okA := parseExactBSONNumber(a)
	if !okA {
		return 0, false
	}
	numB, okB := parseExactBSONNumber(b)
	if !okB {
		return 0, false
	}

	if numA.isNaN && numB.isNaN {
		return 0, true
	}
	if numA.isNaN {
		return -1, true
	}
	if numB.isNaN {
		return 1, true
	}
	if numA.infSign != 0 || numB.infSign != 0 {
		return cmp.Compare(numA.infSign, numB.infSign), true
	}
	return numA.bf.Cmp(numB.bf), true
}

func toDirectFloat64(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case float32:
		return float64(n), true
	default:
		return 0, false
	}
}

// compareBSONBinary implements MongoDB canonical BinData ordering: byte length, then subtype, then raw bytes.
func compareBSONBinary(subA byte, dataA []byte, subB byte, dataB []byte) int {
	if lenCmp := cmp.Compare(len(dataA), len(dataB)); lenCmp != 0 {
		return lenCmp
	}
	if subCmp := cmp.Compare(subA, subB); subCmp != 0 {
		return subCmp
	}
	return bytes.Compare(dataA, dataB)
}

func compareBSONArrays(a, b []any) (int, error) {
	minLen := min(len(a), len(b))
	for i := 0; i < minLen; i++ {
		rankA := bsonCanonicalTypeRank(a[i])
		rankB := bsonCanonicalTypeRank(b[i])
		if rankA >= 0 && rankB >= 0 && rankA != rankB {
			return cmp.Compare(rankA, rankB), nil
		}
		valCmp, err := CompareBSONValues(a[i], b[i])
		if err != nil {
			return 0, err
		}
		if valCmp != 0 {
			return valCmp, nil
		}
	}
	return cmp.Compare(len(a), len(b)), nil
}

// bsonCanonicalTypeRank returns MongoDB's canonical BSON type comparison rank.
func bsonCanonicalTypeRank(v any) int {
	if v == nil {
		return 2
	}
	switch v.(type) {
	case primitive.MinKey:
		return 1
	case primitive.Null:
		return 2
	case int, int32, int64, float32, float64, primitive.Decimal128:
		return 3
	case string, primitive.Symbol:
		return 4
	case bson.D:
		return 5
	case bson.A, []any:
		return 6
	case primitive.Binary, []byte:
		return 7
	case primitive.ObjectID:
		return 8
	case bool:
		return 9
	case primitive.DateTime, time.Time:
		return 10
	case primitive.Timestamp:
		return 11
	case primitive.Regex:
		return 12
	case primitive.MaxKey:
		return 13
	default:
		return -1
	}
}

func toInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case int:
		return int64(n), true
	case int32:
		return int64(n), true
	case int64:
		return n, true
	default:
		return 0, false
	}
}

func toFloat64(v any) (float64, bool) {
	switch n := v.(type) {
	case int:
		return float64(n), true
	case int32:
		return float64(n), true
	case int64:
		return float64(n), true
	case float64:
		return n, true
	case float32:
		return float64(n), true
	case primitive.Decimal128:
		f, err := strconv.ParseFloat(n.String(), 64)
		if err == nil {
			return f, true
		}
	}
	return 0, false
}

func isNaNValue(v any) bool {
	if d, ok := v.(primitive.Decimal128); ok {
		return d.IsNaN()
	}
	f, ok := toFloat64(v)
	return ok && math.IsNaN(f)
}

func bsonKeysEqual(a, b any) bool {
	if GetBSONType(a) != GetBSONType(b) {
		return false
	}
	cmpVal, err := CompareBSONValues(a, b)
	return err == nil && cmpVal == 0
}
