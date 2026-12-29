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
	"cmp"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

// Compare orders two BSON values belonging to the same canonical BSON type
// family according to MongoDB's B-tree comparison rules. It returns -1 if
// a < b, 0 if a == b, 1 if a > b, or an error if the values belong to
// incompatible or unsupported types.
//
// Cross-width numeric comparisons (int32, int64, float32, float64, Decimal128)
// preserve full precision above 2^53 and order NaN < -Inf < finite < +Inf with
// NaN == NaN.
func Compare(a, b any) (int, error) {
	if a == nil && b == nil {
		return 0, nil
	}
	if a == nil {
		return -1, nil
	}
	if b == nil {
		return 1, nil
	}

	if numCmp, ok := compareNumbers(a, b); ok {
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
			return compareBinary(valA.Subtype, valA.Data, valB.Subtype, valB.Data), nil
		}
		if valB, ok := b.([]byte); ok {
			return compareBinary(valA.Subtype, valA.Data, 0x00, valB), nil
		}
	case []byte:
		if valB, ok := b.([]byte); ok {
			return compareBinary(0x00, valA, 0x00, valB), nil
		}
		if valB, ok := b.(primitive.Binary); ok {
			return compareBinary(0x00, valA, valB.Subtype, valB.Data), nil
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
			return compareDocuments(valA, valB)
		}
	case bson.A:
		if valB, ok := b.(bson.A); ok {
			return compareArrays([]any(valA), []any(valB))
		}
		if valB, ok := b.([]any); ok {
			return compareArrays([]any(valA), valB)
		}
	case []any:
		if valB, ok := b.([]any); ok {
			return compareArrays(valA, valB)
		}
		if valB, ok := b.(bson.A); ok {
			return compareArrays(valA, []any(valB))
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

// KeysEqual reports whether a and b have the same canonical Type and compare
// equal under MongoDB's B-tree ordering.
func KeysEqual(a, b any) bool {
	if TypeOf(a) != TypeOf(b) {
		return false
	}
	cmpVal, err := Compare(a, b)
	return err == nil && cmpVal == 0
}

// IsNaN reports whether v is a BSON numeric NaN (float32, float64, or Decimal128).
func IsNaN(v any) bool {
	if d, ok := v.(primitive.Decimal128); ok {
		return d.IsNaN()
	}
	f, ok := ToFloat64(v)
	return ok && math.IsNaN(f)
}

// ToInt64 extracts an exact signed integer value from int, int32, or int64.
func ToInt64(v any) (int64, bool) {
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

// ToFloat64 converts a BSON numeric value (integer, float, or Decimal128) to float64.
func ToFloat64(v any) (float64, bool) {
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

type parsedNumber struct {
	isNaN   bool
	infSign int
	bf      *big.Float
}

// parseExactNumber converts a BSON number into a 128-bit big.Float so mixed
// int64, float64, and Decimal128 values compare without 53-bit truncation.
func parseExactNumber(v any) (parsedNumber, bool) {
	switch n := v.(type) {
	case int:
		return parsedNumber{bf: new(big.Float).SetPrec(128).SetInt64(int64(n))}, true
	case int32:
		return parsedNumber{bf: new(big.Float).SetPrec(128).SetInt64(int64(n))}, true
	case int64:
		return parsedNumber{bf: new(big.Float).SetPrec(128).SetInt64(n)}, true
	case float32:
		return parseFloatNumber(float64(n)), true
	case float64:
		return parseFloatNumber(n), true
	case primitive.Decimal128:
		if n.IsNaN() {
			return parsedNumber{isNaN: true}, true
		}
		if sign := n.IsInf(); sign != 0 {
			return parsedNumber{infSign: sign}, true
		}
		bf, _, err := new(big.Float).SetPrec(128).Parse(n.String(), 10)
		if err != nil {
			return parsedNumber{}, false
		}
		return parsedNumber{bf: bf}, true
	default:
		return parsedNumber{}, false
	}
}

func parseFloatNumber(f float64) parsedNumber {
	if math.IsNaN(f) {
		return parsedNumber{isNaN: true}
	}
	if math.IsInf(f, -1) {
		return parsedNumber{infSign: -1}
	}
	if math.IsInf(f, 1) {
		return parsedNumber{infSign: 1}
	}
	return parsedNumber{bf: new(big.Float).SetPrec(128).SetFloat64(f)}
}

func compareNumbers(a, b any) (int, bool) {
	if intA, okA := ToInt64(a); okA {
		if intB, okB := ToInt64(b); okB {
			return cmp.Compare(intA, intB), true
		}
	}
	if fltA, okA := toDirectFloat64(a); okA {
		if fltB, okB := toDirectFloat64(b); okB {
			return cmp.Compare(fltA, fltB), true
		}
	}

	numA, okA := parseExactNumber(a)
	if !okA {
		return 0, false
	}
	numB, okB := parseExactNumber(b)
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

// compareBinary implements MongoDB's canonical BinData order: byte length,
// then subtype, then raw byte sequence.
func compareBinary(subA byte, dataA []byte, subB byte, dataB []byte) int {
	if lenCmp := cmp.Compare(len(dataA), len(dataB)); lenCmp != 0 {
		return lenCmp
	}
	if subCmp := cmp.Compare(subA, subB); subCmp != 0 {
		return subCmp
	}
	return bytes.Compare(dataA, dataB)
}

// compareDocuments implements MongoDB's positional BSON document comparison:
// at each index, canonical value type rank precedes field key name, followed
// by recursive value comparison and finally document length.
func compareDocuments(a, b bson.D) (int, error) {
	minLen := min(len(a), len(b))
	for i := 0; i < minLen; i++ {
		rankA := canonicalTypeRank(a[i].Value)
		rankB := canonicalTypeRank(b[i].Value)
		if rankA >= 0 && rankB >= 0 && rankA != rankB {
			return cmp.Compare(rankA, rankB), nil
		}
		if keyCmp := cmp.Compare(a[i].Key, b[i].Key); keyCmp != 0 {
			return keyCmp, nil
		}
		valCmp, err := Compare(a[i].Value, b[i].Value)
		if err != nil {
			return 0, err
		}
		if valCmp != 0 {
			return valCmp, nil
		}
	}
	return cmp.Compare(len(a), len(b)), nil
}

func compareArrays(a, b []any) (int, error) {
	minLen := min(len(a), len(b))
	for i := 0; i < minLen; i++ {
		rankA := canonicalTypeRank(a[i])
		rankB := canonicalTypeRank(b[i])
		if rankA >= 0 && rankB >= 0 && rankA != rankB {
			return cmp.Compare(rankA, rankB), nil
		}
		valCmp, err := Compare(a[i], b[i])
		if err != nil {
			return 0, err
		}
		if valCmp != 0 {
			return valCmp, nil
		}
	}
	return cmp.Compare(len(a), len(b)), nil
}

// canonicalTypeRank returns MongoDB's canonical BSON type comparison rank,
// or -1 for unrecognized Go types.
func canonicalTypeRank(v any) int {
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
