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

package mongotest

import (
	"fmt"
	"testing"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/bsonutil"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

// FirstBatchCursor constructs an exhausted (cursor id 0) MongoDB wire cursor
// response for namespace ns containing batch.
func FirstBatchCursor(ns string, batch []bson.D) bson.D {
	return bson.D{
		{Key: "ok", Value: 1},
		{Key: "cursor", Value: bson.D{
			{Key: "id", Value: int64(0)},
			{Key: "ns", Value: ns},
			{Key: "firstBatch", Value: batch},
		}},
	}
}

// CommandError constructs a MongoDB wire command error reply document.
func CommandError(code int32, name, msg string) bson.D {
	return bson.D{
		{Key: "ok", Value: 0},
		{Key: "code", Value: code},
		{Key: "codeName", Value: name},
		{Key: "errmsg", Value: msg},
	}
}

// ParsePipeline extracts the aggregation pipeline stages from a raw aggregate command.
func ParsePipeline(cmd bson.Raw) []bson.D {
	var parsed struct {
		Pipeline []bson.D `bson:"pipeline"`
	}
	if err := bson.Unmarshal(cmd, &parsed); err != nil {
		return nil
	}
	return parsed.Pipeline
}

// IsMidpointProbeFilter reports whether filter constrains _id with a range
// operator ($gte, $gt, or $lt) characteristic of Stage 4 gap probes.
func IsMidpointProbeFilter(filter bson.D) bool {
	for _, elem := range filter {
		if elem.Key != "_id" {
			continue
		}
		sub, ok := elem.Value.(bson.D)
		if !ok {
			continue
		}
		for _, op := range sub {
			if op.Key == "$gte" || op.Key == "$gt" || op.Key == "$lt" {
				return true
			}
		}
	}
	return false
}

// MatchesIDFilter reports whether id satisfies filter, returning false on
// unsupported filter expressions.
func MatchesIDFilter(id any, filter bson.D) bool {
	matched, err := EvalIDFilter(id, filter)
	return err == nil && matched
}

// EvalIDFilter evaluates a MongoDB _id filter (supporting $or, $type, $exists,
// equality, and canonical $gte/$gt/$lt/$lte comparisons) against id. Returns an
// error on unsupported keys or operators so tests fail loudly on unexpected filters.
func EvalIDFilter(id any, filter bson.D) (bool, error) {
	if len(filter) == 0 {
		return true, nil
	}
	for _, elem := range filter {
		switch elem.Key {
		case "$or":
			var branches []bson.D
			switch v := elem.Value.(type) {
			case bson.A:
				branches = make([]bson.D, 0, len(v))
				for _, raw := range v {
					sub, ok := raw.(bson.D)
					if !ok {
						return false, fmt.Errorf("unsupported $or branch type %T", raw)
					}
					branches = append(branches, sub)
				}
			case []bson.D:
				branches = v
			default:
				return false, fmt.Errorf("unsupported $or value type %T", elem.Value)
			}
			branchMatched := false
			for _, branch := range branches {
				ok, err := EvalIDFilter(id, branch)
				if err != nil {
					return false, err
				}
				if ok {
					branchMatched = true
				}
			}
			if !branchMatched {
				return false, nil
			}
		case "_id":
			sub, ok := elem.Value.(bson.D)
			if !ok {
				if !bsonutil.KeysEqual(id, elem.Value) {
					return false, nil
				}
				continue
			}
			idType := bsonutil.TypeOf(id)
			for _, op := range sub {
				switch op.Key {
				case "$type":
					wantType, ok := op.Value.(string)
					if !ok {
						return false, fmt.Errorf("unsupported $type value type %T", op.Value)
					}
					if string(idType) != wantType {
						return false, nil
					}
				case "$exists":
					wantExists, ok := op.Value.(bool)
					if !ok {
						return false, fmt.Errorf("unsupported $exists value type %T", op.Value)
					}
					if !wantExists {
						return false, nil
					}
				case "$gte", "$gt", "$lt", "$lte":
					if bsonutil.IsNaN(id) || bsonutil.IsNaN(op.Value) {
						if bsonutil.IsNaN(id) && bsonutil.IsNaN(op.Value) && (op.Key == "$gte" || op.Key == "$lte") {
							continue
						}
						return false, nil
					}
					if idType != bsonutil.TypeOf(op.Value) {
						return false, nil
					}
					cmpVal, err := bsonutil.Compare(id, op.Value)
					if err != nil {
						return false, nil
					}
					switch op.Key {
					case "$gte":
						if cmpVal < 0 {
							return false, nil
						}
					case "$gt":
						if cmpVal <= 0 {
							return false, nil
						}
					case "$lt":
						if cmpVal >= 0 {
							return false, nil
						}
					case "$lte":
						if cmpVal > 0 {
							return false, nil
						}
					}
				default:
					return false, fmt.Errorf("unsupported _id operator %q in mock filter", op.Key)
				}
			}
		default:
			return false, fmt.Errorf("unsupported top-level key %q in mock filter", elem.Key)
		}
	}
	return true, nil
}

// SanitizeStartedCommand unmarshals a monitored wire command and strips
// driver-injected volatile envelope fields (lsid, $db, $clusterTime,
// $readPreference, txnNumber) for deterministic golden comparisons.
func SanitizeStartedCommand(raw bson.Raw) bson.D {
	var doc bson.D
	if err := bson.Unmarshal(raw, &doc); err != nil {
		return nil
	}
	stripped := map[string]bool{
		"lsid":            true,
		"$db":             true,
		"$clusterTime":    true,
		"$readPreference": true,
		"txnNumber":       true,
	}
	out := make(bson.D, 0, len(doc))
	for _, elem := range doc {
		if stripped[elem.Key] {
			continue
		}
		out = append(out, elem)
	}
	return out
}

// MustMakeOID builds a deterministic 12-byte ObjectID from a 4-byte timestamp
// (sec), 5-byte hex process tag (10 hex chars), and 3-byte counter (ctr).
func MustMakeOID(t testing.TB, sec uint32, procHex10 string, ctr uint32) primitive.ObjectID {
	t.Helper()
	oid, err := primitive.ObjectIDFromHex(fmt.Sprintf("%08x%s%06x", sec, procHex10, ctr&0xFFFFFF))
	if err != nil {
		t.Fatalf("ObjectIDFromHex failed: %v", err)
	}
	return oid
}

// GetBSONValue looks up nested operator op inside top-level document field key
// of filter (for example key="_id", op="$gte").
func GetBSONValue(filter bson.D, key, op string) (any, error) {
	for _, elem := range filter {
		if elem.Key == key {
			subD, ok := elem.Value.(bson.D)
			if !ok {
				return nil, fmt.Errorf("value for key %q is not bson.D", key)
			}
			for _, subElem := range subD {
				if subElem.Key == op {
					return subElem.Value, nil
				}
			}
			return nil, fmt.Errorf("operator %q not found inside key %q", op, key)
		}
	}
	return nil, fmt.Errorf("key %q not found in filter", key)
}
