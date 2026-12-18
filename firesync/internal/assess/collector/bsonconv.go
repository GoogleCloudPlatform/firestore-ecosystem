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

package collector

import (
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/mongoclient"
)

// bsonRawToMap recursively converts a raw BSON document into nested Go map[string]any / []any
// values so command subdocuments (e.g. system.profile command.filter, command.q, command.pipeline)
// are never lost as bson.D slices during type assertions.
func bsonRawToMap(raw bson.Raw) map[string]any {
	if len(raw) == 0 {
		return nil
	}
	elems, err := raw.Elements()
	if err != nil {
		return nil
	}
	out := make(map[string]any, len(elems))
	for _, e := range elems {
		out[e.Key()] = decodeBSONRawValue(e.Value(), false)
	}
	return out
}

// bsonRawToKV recursively converts a raw BSON document into driver-neutral ordered KV slices,
// preserving regex, ObjectID, binary, and timestamp types for command round-trips such as
// MongoDB 4.4.2+ profiler filter restoration.
func bsonRawToKV(raw bson.Raw) []mongoclient.KV {
	if len(raw) == 0 {
		return nil
	}
	elems, err := raw.Elements()
	if err != nil || len(elems) == 0 {
		return nil
	}
	out := make([]mongoclient.KV, 0, len(elems))
	for _, e := range elems {
		out = append(out, mongoclient.KV{Key: e.Key(), Value: decodeBSONRawValue(e.Value(), true)})
	}
	return out
}

func decodeBSONRawValue(val bson.RawValue, forKV bool) any {
	switch val.Type {
	case bson.TypeEmbeddedDocument:
		if forKV {
			return bsonRawToKV(val.Document())
		}
		return bsonRawToMap(val.Document())
	case bson.TypeArray:
		vals, err := val.Array().Values()
		if err != nil {
			return nil
		}
		arr := make([]any, 0, len(vals))
		for _, v := range vals {
			arr = append(arr, decodeBSONRawValue(v, forKV))
		}
		return arr
	case bson.TypeNull:
		return nil
	case bson.TypeDateTime:
		return val.Time()
	case bson.TypeString:
		return val.StringValue()
	case bson.TypeInt32:
		return val.Int32()
	case bson.TypeInt64:
		return val.Int64()
	case bson.TypeDouble:
		return val.Double()
	case bson.TypeBoolean:
		return val.Boolean()
	case bson.TypeObjectID:
		if forKV {
			return mongoclient.ObjectIDValue(val.ObjectID())
		}
		return val.ObjectID().Hex()
	case bson.TypeRegex:
		if forKV {
			pat, opt := val.Regex()
			return mongoclient.RegexValue{Pattern: pat, Options: opt}
		}
		return val.String()
	case bson.TypeBinary:
		if forKV {
			sub, data := val.Binary()
			return mongoclient.BinaryValue{Subtype: sub, Data: append([]byte(nil), data...)}
		}
		return val.String()
	case bson.TypeTimestamp:
		if forKV {
			t, i := val.Timestamp()
			return mongoclient.TimestampValue{T: t, I: i}
		}
		return val.String()
	default:
		return val.String()
	}
}
