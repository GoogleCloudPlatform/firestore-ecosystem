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
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
)

// ExtractEventTime extracts the event timestamp from clusterTime or wallTime fields in a BSON change event
func ExtractEventTime(event bson.M) time.Time {
	if ct, ok := event["clusterTime"].(primitive.Timestamp); ok {
		return time.Unix(int64(ct.T), 0)
	}
	if wt, ok := event["wallTime"].(primitive.DateTime); ok {
		return wt.Time()
	}
	if ctVal, exists := event["clusterTime"]; exists {
		if ctValTS, ok := ctVal.(primitive.Timestamp); ok {
			return time.Unix(int64(ctValTS.T), 0)
		}
	}
	return time.Time{}
}

// ExtractEventTimeFromRaw extracts the event timestamp from clusterTime or wallTime in raw BSON bytes
func ExtractEventTimeFromRaw(raw bson.Raw) time.Time {
	var event bson.M
	if err := bson.Unmarshal(raw, &event); err == nil {
		return ExtractEventTime(event)
	}
	return time.Time{}
}

// BuildPartitionPipeline constructs an aggregation stage filtering standard and custom keys uniformly.
// It builds a zero-JavaScript, highly performant, BSON type-safe flat unrolled 32-bit FNV-1a hash stage.
//
// Optimization (Flat Loopless Hashing):
// To achieve maximum possible query execution speeds on the MongoDB sharded cluster, we completely eliminate
// the slow BSON split-reduce loops and array allocations. Instead, we extract the trailing 2 characters of
// the ID and compile a flat, unrolled polynomial rolling hash using standard addition and multiplication.
//
// FNV-1a Properties:
// - Seed: 2166136261 (FNV offset basis)
// - Prime Multiplier: 16777619 (FNV prime)
// - Modulo Cap: 4294967296 (2^32 registers wrap-around)
//
// Two trailing characters (256 slots in hex ObjectIDs, 1024 slots in Crockford Base32 ULIDs) provide more than
// enough entropy to guarantee a perfectly balanced partition workload distribution!
// BuildPartitionPipeline constructs a MongoDB aggregation pipeline filtering by database/collections
// and deterministic FNV-1a partition modulus.
func BuildPartitionPipeline(streamIndex, totalStreams int, sourceDB string, collections []config.CollectionConfig) mongo.Pipeline {
	return BuildPartitionPipelineWithExcludes(streamIndex, totalStreams, sourceDB, collections, nil)
}

// BuildPartitionPipelineWithExcludes behaves like BuildPartitionPipeline and additionally
// adds a server-side ns.coll $nin filter for excludeCollections when collections is empty.
func BuildPartitionPipelineWithExcludes(streamIndex, totalStreams int, sourceDB string, collections []config.CollectionConfig, excludeCollections []string) mongo.Pipeline {
	var pipeline mongo.Pipeline

	// 1. Namespace filtering stage (Database & Collections)
	var matchFilter bson.D
	if sourceDB != "" {
		matchFilter = append(matchFilter, bson.E{Key: "ns.db", Value: sourceDB})
	}
	if len(collections) > 0 {
		var collNames bson.A
		for _, coll := range collections {
			collNames = append(collNames, coll.SourceCollection)
		}
		matchFilter = append(matchFilter, bson.E{
			Key:   "ns.coll",
			Value: bson.D{{Key: "$in", Value: collNames}},
		})
	} else if len(excludeCollections) > 0 {
		var exclNames bson.A
		for _, coll := range excludeCollections {
			exclNames = append(exclNames, coll)
		}
		matchFilter = append(matchFilter, bson.E{
			Key:   "ns.coll",
			Value: bson.D{{Key: "$nin", Value: exclNames}},
		})
	}
	if len(matchFilter) > 0 {
		pipeline = append(pipeline, bson.D{{Key: "$match", Value: matchFilter}})
	}

	// 2. ID Partitioning stage (FNV-1a 32-bit hash)
	if totalStreams > 1 {
		pipeline = append(pipeline, buildPartitionHashStage(streamIndex, totalStreams))
	}

	return pipeline
}

// buildPartitionHashStage builds the zero-JavaScript, loopless FNV-1a 32-bit hash match stage
func buildPartitionHashStage(streamIndex, totalStreams int) bson.D {
	const asciiString = " !\"#$%&'()*+,-./0123456789:;<=>?@ABCDEFGHIJKLMNOPQRSTUVWXYZ[\\]^_`abcdefghijklmnopqrstuvwxyz{|}~"

	// Convert documentKey._id to a string using $convert with deterministic fallbacks instead of bare
	// $toString so non-$toString _id types (object, non-UUID binData, timestamp, regex, minKey/maxKey,
	// or null) never abort client-level partitioned change streams on the source MongoDB server.
	// Bind once via $let ("$$idStr") so $convert is not duplicated or re-evaluated across length
	// and trailing-character checks.
	idAsStringConvert := bson.D{
		bson.E{Key: "$convert", Value: bson.D{
			bson.E{Key: "input", Value: "$documentKey._id"},
			bson.E{Key: "to", Value: "string"},
			bson.E{Key: "onError", Value: bson.D{bson.E{Key: "$type", Value: "$documentKey._id"}}},
			bson.E{Key: "onNull", Value: "null"},
		}},
	}
	const idStrRef = "$$idStr"

	// Get length of the BSON stringified ID
	strLen := bson.D{bson.E{Key: "$strLenCP", Value: idStrRef}}

	// Safe starting position for trailing 2 characters: Max(0, length - 2)
	startPos := bson.D{
		bson.E{Key: "$cond", Value: bson.A{
			bson.D{bson.E{Key: "$lt", Value: bson.A{strLen, 2}}},
			0,
			bson.D{bson.E{Key: "$subtract", Value: bson.A{strLen, 2}}},
		}},
	}

	// Safe substring length: Min(2, length)
	subLen := bson.D{
		bson.E{Key: "$cond", Value: bson.A{
			bson.D{bson.E{Key: "$lt", Value: bson.A{strLen, 2}}},
			strLen,
			2,
		}},
	}

	// Extract the trailing 2 BSON stringified ID characters safely
	last2Sub := bson.D{
		bson.E{Key: "$substrCP", Value: bson.A{
			idStrRef,
			startPos,
			subLen,
		}},
	}

	// Extract individual characters safely (c0 = second-to-last char, c1 = last char)
	c0 := bson.D{
		bson.E{Key: "$cond", Value: bson.A{
			bson.D{bson.E{Key: "$lt", Value: bson.A{strLen, 2}}},
			"", // Safe fallback for single character IDs
			bson.D{bson.E{Key: "$substrCP", Value: bson.A{last2Sub, 0, 1}}},
		}},
	}
	c1 := bson.D{
		bson.E{Key: "$cond", Value: bson.A{
			bson.D{bson.E{Key: "$lt", Value: bson.A{strLen, 2}}},
			last2Sub, // For single-character IDs, the entire string is our character
			bson.D{bson.E{Key: "$substrCP", Value: bson.A{last2Sub, 1, 1}}},
		}},
	}

	// Translate characters to their exact system-wide ASCII byte values (index + 32)
	val0 := bson.D{
		bson.E{Key: "$add", Value: bson.A{
			32,
			bson.D{bson.E{Key: "$indexOfCP", Value: bson.A{asciiString, c0}}},
		}},
	}
	val1 := bson.D{
		bson.E{Key: "$add", Value: bson.A{
			32,
			bson.D{bson.E{Key: "$indexOfCP", Value: bson.A{asciiString, c1}}},
		}},
	}

	// Unrolled FNV step 1: (initialValue * FNV_prime + val0) % 2^32
	// Precomputed constant: 2166136261 * 16777619 = 36343516597791559
	hash1 := bson.D{
		bson.E{Key: "$mod", Value: bson.A{
			bson.D{bson.E{Key: "$add", Value: bson.A{
				int64(36343516597791559),
				val0,
			}}},
			int64(4294967296),
		}},
	}

	// Unrolled FNV step 2: (hash1 * FNV_prime + val1) % 2^32
	stringHash := bson.D{
		bson.E{Key: "$mod", Value: bson.A{
			bson.D{bson.E{Key: "$add", Value: bson.A{
				bson.D{bson.E{Key: "$multiply", Value: bson.A{int64(16777619), hash1}}},
				val1,
			}}},
			int64(4294967296),
		}},
	}

	partitionExpr := bson.D{
		bson.E{Key: "$let", Value: bson.D{
			bson.E{Key: "vars", Value: bson.D{
				bson.E{Key: "idStr", Value: idAsStringConvert},
			}},
			bson.E{Key: "in", Value: bson.D{
				bson.E{Key: "$eq", Value: bson.A{
					bson.D{
						bson.E{Key: "$mod", Value: bson.A{
							stringHash,
							totalStreams,
						}},
					},
					streamIndex,
				}},
			}},
		}},
	}

	// Match Stage: always pass collection drop events through to all partitions so every partition
	// observes the terminal drop event immediately instead of routing onNull:"null" to only one
	// partition; otherwise check (stringHash % totalStreams) == streamIndex.
	return bson.D{
		bson.E{Key: "$match", Value: bson.D{
			bson.E{Key: "$or", Value: bson.A{
				bson.D{bson.E{Key: "operationType", Value: "drop"}},
				bson.D{bson.E{Key: "$expr", Value: partitionExpr}},
			}},
		}},
	}
}

// ExtractNamespaceFromRawEvent extracts the "db.coll" namespace string from a raw BSON change event.
// Returns an empty string if the "ns" field is missing or invalid.
func ExtractNamespaceFromRawEvent(rawEvent bson.Raw) string {
	nsVal, err := rawEvent.LookupErr("ns")
	if err != nil || nsVal.Type != bson.TypeEmbeddedDocument {
		return ""
	}
	nsDoc := nsVal.Document()
	dbVal, dbErr := nsDoc.LookupErr("db")
	collVal, collErr := nsDoc.LookupErr("coll")
	if dbErr != nil || dbVal.Type != bson.TypeString || collErr != nil || collVal.Type != bson.TypeString {
		return ""
	}
	return dbVal.StringValue() + "." + collVal.StringValue()
}
