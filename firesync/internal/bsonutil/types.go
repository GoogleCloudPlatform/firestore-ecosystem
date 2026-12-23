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

// Package bsonutil provides canonical MongoDB BSON type classification,
// B-tree value ordering, and Firestore-compatible _id inspection, validation,
// and deterministic serialization helpers.
package bsonutil

import (
	"slices"

	"go.mongodb.org/mongo-driver/bson"
)

// Type represents a canonical MongoDB BSON type family used for _id
// partitioning, filtering, and checkpoint progress tracking.
type Type string

const (
	TypeNumber    Type = "number"    // Encompasses int32, int64, double, and decimal128.
	TypeObjectID  Type = "objectId"  // 12-byte BSON ObjectId.
	TypeString    Type = "string"    // UTF-8 string.
	TypeObject    Type = "object"    // Embedded document / composite _id.
	TypeBinary    Type = "binData"   // Binary data / UUID.
	TypeDate      Type = "date"      // UTC DateTime.
	TypeTimestamp Type = "timestamp" // BSON Timestamp.
	TypeBool      Type = "bool"      // Boolean.
	TypeRegex     Type = "regex"     // Regular expression.
	TypeMaxKey    Type = "maxKey"    // BSON MaxKey.
)

// candidateTypes lists the range-partitionable _id types in MongoDB's canonical
// B-tree comparison order:
// number < string < object < binData < objectId < bool < date < timestamp.
// Reference: https://www.mongodb.com/docs/manual/reference/bson-type-comparison-order/
var candidateTypes = []Type{
	TypeNumber,
	TypeString,
	TypeObject,
	TypeBinary,
	TypeObjectID,
	TypeBool,
	TypeDate,
	TypeTimestamp,
}

// discoverableTypes extends candidateTypes with trailing types that sort after
// timestamp so unpartitioned fallback checkpointing and resumption do not drop them.
var discoverableTypes = slices.Concat(candidateTypes, []Type{
	TypeRegex,
	TypeMaxKey,
})

// CandidateTypes returns a fresh copy of the range-partitionable BSON _id types
// ordered by MongoDB's canonical B-tree comparison order.
func CandidateTypes() []Type {
	return slices.Clone(candidateTypes)
}

// DiscoverableTypes returns a fresh copy of all BSON _id types probed during
// discovery (CandidateTypes followed by TypeRegex and TypeMaxKey) in canonical
// B-tree comparison order.
func DiscoverableTypes() []Type {
	return slices.Clone(discoverableTypes)
}

// IsPartitionable reports whether t is a range-partitionable BSON _id type.
func IsPartitionable(t Type) bool {
	return slices.Contains(candidateTypes, t)
}

// ParseType maps a MongoDB $type name (for example "objectId", "int", "double",
// or "object") to its canonical Type. Unknown names are returned verbatim as Type.
func ParseType(typeName string) Type {
	switch typeName {
	case "int", "long", "double", "decimal":
		return TypeNumber
	case "objectId":
		return TypeObjectID
	case "string":
		return TypeString
	case "object":
		return TypeObject
	case "binData":
		return TypeBinary
	case "date":
		return TypeDate
	case "timestamp":
		return TypeTimestamp
	case "bool":
		return TypeBool
	case "regex":
		return TypeRegex
	case "maxKey":
		return TypeMaxKey
	default:
		return Type(typeName)
	}
}

// TypeOf classifies a runtime Go/BSON _id value into its canonical Type.
// Returns an empty Type if val is nil, cannot be marshaled to BSON, or belongs
// to an unrecognized BSON type.
func TypeOf(val any) Type {
	if val == nil {
		return ""
	}
	t, _, err := bson.MarshalValue(val)
	if err != nil {
		return ""
	}
	switch t {
	case bson.TypeObjectID:
		return TypeObjectID
	case bson.TypeString:
		return TypeString
	case bson.TypeEmbeddedDocument:
		return TypeObject
	case bson.TypeDouble, bson.TypeInt32, bson.TypeInt64, bson.TypeDecimal128:
		return TypeNumber
	case bson.TypeDateTime:
		return TypeDate
	case bson.TypeTimestamp:
		return TypeTimestamp
	case bson.TypeBinary:
		return TypeBinary
	case bson.TypeBoolean:
		return TypeBool
	case bson.TypeRegex:
		return TypeRegex
	case bson.TypeMaxKey:
		return TypeMaxKey
	default:
		return ""
	}
}
