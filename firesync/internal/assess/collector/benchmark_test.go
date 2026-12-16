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
	"context"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/mongoclient"
)

const benchLogCorpus = `{"t":{"$date":"2026-06-01T12:00:00.000+00:00"},"s":"I","c":"COMMAND","id":51803,"msg":"Slow query","attr":{"ns":"shop.orders","planSummary":"IDHACK","keysExamined":1,"docsExamined":1,"nreturned":1,"command":{"find":"orders","filter":{"_id":"o1"}}}}
{"t":{"$date":"2026-06-01T12:00:01.000+00:00"},"s":"I","c":"COMMAND","id":51803,"msg":"Slow query","attr":{"ns":"shop.orders","planSummary":"IXSCAN { status: 1, context: 1 }","keysExamined":45,"docsExamined":12,"nreturned":10,"command":{"find":"orders","filter":{"status":{"$in":["open","pending"]},"total":{"$gte":10}},"sort":{"created_at":-1}}}}
{"t":{"$date":"2026-06-01T12:00:02.000+00:00"},"s":"I","c":"COMMAND","id":51803,"msg":"Slow query","attr":{"ns":"shop.orders","planSummary":"COLLSCAN","keysExamined":0,"docsExamined":250,"nreturned":5,"command":{"find":"orders","filter":{"notes":{"$regex":"urgent"}}}}}
{"t":{"$date":"2026-06-01T12:00:03.000+00:00"},"s":"I","c":"COMMAND","id":51803,"msg":"Slow query","attr":{"ns":"shop.orders","planSummary":"TEXT_OR","keysExamined":30,"docsExamined":8,"nreturned":8,"command":{"find":"orders","filter":{"$text":{"$search":"wireless headphones pro"}},"projection":{"score":{"$meta":"textScore"}}}}}
{"t":{"$date":"2026-06-01T12:00:04.000+00:00"},"s":"I","c":"COMMAND","id":51803,"msg":"Slow query","attr":{"ns":"shop.orders","planSummary":"GEO_NEAR_2DSPHERE","keysExamined":18,"docsExamined":6,"nreturned":6,"command":{"find":"orders","filter":{"loc":{"$nearSphere":{"$geometry":{"type":"Point","coordinates":[-122.4,37.7]}}}}}}}
{"t":{"$date":"2026-06-01T12:00:05.000+00:00"},"s":"I","c":"COMMAND","id":51803,"msg":"Slow query","attr":{"ns":"shop.orders","planSummary":"IXSCAN { status: 1 }","keysExamined":50,"docsExamined":50,"nMatched":50,"nModified":48,"keysInserted":12,"keysDeleted":12,"command":{"update":"orders","q":{"status":"open","tags":{"$elemMatch":{"$eq":"rush"}}},"u":{"$set":{"status":"processing"},"$push":{"events":{"$each":["queued"]}},"$unset":{"temp_flag":""}},"multi":true}}}
{"t":{"$date":"2026-06-01T12:00:06.000+00:00"},"s":"I","c":"COMMAND","id":51803,"msg":"Slow query","attr":{"ns":"shop.orders","planSummary":"EXPRESS_UPDATE","keysExamined":1,"docsExamined":1,"nMatched":1,"nModified":1,"command":{"update":"orders","q":{"_id":"o2"},"u":{"$inc":{"retries":1},"$pull":{"tags":"stale"}}}}}
{"t":{"$date":"2026-06-01T12:00:07.000+00:00"},"s":"I","c":"COMMAND","id":51803,"msg":"Slow query","attr":{"ns":"shop.orders","planSummary":"IXSCAN { user_id: 1 }","keysExamined":120,"docsExamined":0,"nreturned":1,"command":{"aggregate":"orders","pipeline":[{"$match":{"user_id":"u1"}},{"$group":{"_id":null,"n":{"$sum":1}}}]}}}
{"t":{"$date":"2026-06-01T12:00:08.000+00:00"},"s":"I","c":"COMMAND","id":51803,"msg":"Slow query","attr":{"ns":"shop.orders","planSummary":"EXPRESS_DELETE","keysExamined":1,"docsExamined":1,"ndeleted":1,"command":{"delete":"orders","q":{"_id":"o3"}}}}
{"t":{"$date":"2026-06-01T12:00:09.000+00:00"},"s":"I","c":"COMMAND","id":51803,"msg":"Slow query","attr":{"ns":"shop.orders","planSummary":"IXSCAN { sku: 1 }","keysExamined":10,"docsExamined":10,"nreturned":1,"command":{"findAndModify":"orders","query":{"sku":"SKU-1"},"update":{"$set":{"stock":0},"$addToSet":{"flags":"oos"}}}}}
2026-06-01T12:00:10.000+0000 I COMMAND  [conn12] command shop.orders command: find { find: "orders", filter: { status: "open" } } planSummary: IXSCAN { status: 1 } keysExamined:20 docsExamined:10 cursorExhausted:1 numYields:0 nreturned:10 15ms
2026-06-01T12:00:11.000+0000 I WRITE    [conn12] update shop.orders query: { _id: "o4" } planSummary: IDHACK update: { $set: { status: "done" }, $unset: { scratch: "" } } keysExamined:1 docsExamined:1 nMatched:1 nModified:1 keysInserted:1 keysDeleted:1 4ms
`

func BenchmarkParseMongoDBLogReader(b *testing.B) {
	// Repeat corpus 50x (~600 lines) per iteration to amortize reader setup.
	payload := strings.Repeat(benchLogCorpus, 50)
	redactor := anonymize.New(false, "")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _, err := parseMongoDBLogReaderWithCSForDBs(strings.NewReader(payload), redactor, nil)
		if err != nil {
			b.Fatalf("parseMongoDBLogReaderWithCSForDBs: %v", err)
		}
	}
}

func BenchmarkProfileDrainIngest(b *testing.B) {
	baseTS := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	docs := make([][]byte, 0, 100)
	for i := 0; i < 100; i++ {
		ts := bson.NewDateTimeFromTime(baseTS.Add(time.Duration(i) * time.Millisecond))
		var doc bson.D
		switch i % 4 {
		case 0:
			doc = bson.D{
				{Key: "ts", Value: ts},
				{Key: "op", Value: "query"},
				{Key: "ns", Value: "shop.orders"},
				{Key: "planSummary", Value: "IXSCAN { status: 1 }"},
				{Key: "keysExamined", Value: int64(25)},
				{Key: "docsExamined", Value: int64(10)},
				{Key: "nreturned", Value: int64(10)},
				{Key: "command", Value: bson.D{
					{Key: "find", Value: "orders"},
					{Key: "filter", Value: bson.D{{Key: "status", Value: bson.D{{Key: "$in", Value: bson.A{"open", "pending"}}}}}},
				}},
			}
		case 1:
			doc = bson.D{
				{Key: "ts", Value: ts},
				{Key: "op", Value: "update"},
				{Key: "ns", Value: "shop.orders"},
				{Key: "planSummary", Value: "IXSCAN { status: 1 }"},
				{Key: "keysExamined", Value: int64(5)},
				{Key: "docsExamined", Value: int64(5)},
				{Key: "nMatched", Value: int64(5)},
				{Key: "nModified", Value: int64(4)},
				{Key: "keysInserted", Value: int64(2)},
				{Key: "keysDeleted", Value: int64(2)},
				{Key: "command", Value: bson.D{
					{Key: "q", Value: bson.D{{Key: "status", Value: "open"}}},
					{Key: "u", Value: bson.D{
						{Key: "$set", Value: bson.D{{Key: "status", Value: "done"}}},
						{Key: "$push", Value: bson.D{{Key: "history", Value: "closed"}}},
						{Key: "$unset", Value: bson.D{{Key: "tmp", Value: ""}}},
					}},
				}},
			}
		case 2:
			doc = bson.D{
				{Key: "ts", Value: ts},
				{Key: "op", Value: "command"},
				{Key: "ns", Value: "shop.orders"},
				{Key: "planSummary", Value: "IXSCAN { user_id: 1 }"},
				{Key: "keysExamined", Value: int64(80)},
				{Key: "docsExamined", Value: int64(0)},
				{Key: "nreturned", Value: int64(1)},
				{Key: "command", Value: bson.D{
					{Key: "aggregate", Value: "orders"},
					{Key: "pipeline", Value: bson.A{
						bson.D{{Key: "$match", Value: bson.D{{Key: "user_id", Value: "u1"}}}},
						bson.D{{Key: "$count", Value: "total"}},
					}},
				}},
			}
		default:
			doc = bson.D{
				{Key: "ts", Value: ts},
				{Key: "op", Value: "remove"},
				{Key: "ns", Value: "shop.orders"},
				{Key: "planSummary", Value: "IDHACK"},
				{Key: "keysExamined", Value: int64(1)},
				{Key: "docsExamined", Value: int64(1)},
				{Key: "ndeleted", Value: int64(1)},
				{Key: "command", Value: bson.D{
					{Key: "q", Value: bson.D{{Key: "_id", Value: "o1"}}},
				}},
			}
		}
		raw, err := bson.Marshal(doc)
		if err != nil {
			b.Fatalf("bson.Marshal: %v", err)
		}
		docs = append(docs, raw)
	}

	fake := &fakeMongoClient{
		findFn: func(db, coll, sortField string, sortDesc bool, limit int64) ([][]byte, error) {
			return docs, nil
		},
	}
	redactor := anonymize.New(false, "")
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		acc := newQueryProfileAccumulator("system.profile")
		readSystemProfileAcrossClients(ctx, profileDrainConfig{
			clients:      []mongoclient.Client{fake},
			nodeIDs:      []string{"node-1"},
			dbs:          []string{"shop"},
			limitPerDB:   500,
			captureStart: baseTS.Add(-time.Second),
			acc:          acc,
			redactor:     redactor,
		})
		_ = acc.finalize()
	}
}
