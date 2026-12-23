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
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/mongoclient"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

// TestCharacterization_LogParserMultiVersionCorpus locks golden QueryProfileCapture and
// ChangeStreamUsageCapture outputs across MongoDB 4.4/6.0/7.0/8.0 structured JSON logs and
// legacy 2.6-4.2 plain-text slow logs so structural refactors preserve exact behavior.
func TestCharacterization_LogParserMultiVersionCorpus(t *testing.T) {
	t.Parallel()

	corpus := strings.Join([]string{
		`{"t":{"$date":"2026-06-01T10:00:00.000Z"},"c":"COMMAND","id":51803,"attr":{"ns":"shop.orders","planSummary":"IDHACK","keysExamined":1,"docsExamined":1,"nreturned":1,"command":{"find":"orders","filter":{"_id":"ord-1"}}}}`,
		`{"t":{"$date":"2026-06-01T10:00:01.000Z"},"c":"COMMAND","id":51803,"attr":{"ns":"shop.orders","planSummary":"EXPRESS_IXSCAN { _id: 1 }","keysExamined":1,"docsExamined":1,"nreturned":1,"command":{"find":"orders","filter":{"_id":"ord-2"}}}}`,
		`{"t":{"$date":"2026-06-01T10:00:02.000Z"},"c":"COMMAND","id":51803,"attr":{"ns":"shop.orders","planSummary":"IXSCAN { context: 1, geo_nearby: 1 }","keysExamined":40,"docsExamined":15,"nreturned":10,"command":{"find":"orders","filter":{"context":"web","geo_nearby":{"$gte":1}}}}}`,
		`{"t":{"$date":"2026-06-01T10:00:03.000Z"},"c":"COMMAND","id":51803,"attr":{"ns":"shop.orders","planSummary":"COLLSCAN","keysExamined":0,"docsExamined":0,"nreturned":0,"command":{"find":"orders","filter":{"empty_flag":true}}}}`,
		`{"t":{"$date":"2026-06-01T10:00:04.000Z"},"c":"COMMAND","id":51803,"attr":{"ns":"shop.orders","planSummary":"COLLSCAN","keysExamined":0,"docsExamined":200,"nreturned":12,"command":{"find":"orders","filter":{"tag":{"$regex":"abc"}}}}}`,
		`{"t":{"$date":"2026-06-01T10:00:05.000Z"},"c":"COMMAND","id":51803,"attr":{"ns":"shop.catalog","planSummary":"TEXT_OR","keysExamined":35,"docsExamined":9,"nreturned":9,"command":{"find":"catalog","filter":{"$text":{"$search":"studio wireless mic"}},"projection":{"score":{"$meta":"textScore"}}}}}`,
		`{"t":{"$date":"2026-06-01T10:00:06.000Z"},"c":"COMMAND","id":51803,"attr":{"ns":"shop.stores","planSummary":"GEO_NEAR_2DSPHERE","keysExamined":22,"docsExamined":5,"nreturned":5,"command":{"find":"stores","filter":{"loc":{"$near":{"$geometry":{"type":"Point","coordinates":[-122.4,37.7]}}}}}}}`,
		`{"t":{"$date":"2026-06-01T10:00:07.000Z"},"c":"COMMAND","id":51803,"attr":{"ns":"shop.orders","planSummary":"IXSCAN { status: 1 }","keysExamined":300,"docsExamined":0,"nreturned":1,"command":{"aggregate":"orders","pipeline":[{"$match":{"status":"open"}},{"$group":{"_id":null,"c":{"$sum":1}}}]}}}`,
		`{"t":{"$date":"2026-06-01T10:00:08.000Z"},"c":"COMMAND","id":51803,"attr":{"ns":"shop.orders","planSummary":"DISTINCT_SCAN { country: 1 }","keysExamined":12,"docsExamined":0,"nreturned":6,"command":{"distinct":"orders","key":"country"}}}`,
		`{"t":{"$date":"2026-06-01T10:00:09.000Z"},"c":"COMMAND","id":51803,"attr":{"ns":"shop.orders","planSummary":"IXSCAN { status: 1 }","keysExamined":4,"docsExamined":4,"nMatched":4,"nModified":4,"keysInserted":2,"keysDeleted":2,"command":{"update":"orders","q":{"status":"open"},"u":{"$set":{"status":"shipped"},"$unset":{"draft":""},"$push":{"log":"shipped"}},"multi":true}}}`,
		`{"t":{"$date":"2026-06-01T10:00:10.000Z"},"c":"COMMAND","id":51803,"attr":{"ns":"shop.orders","planSummary":"EXPRESS_UPDATE","keysExamined":1,"docsExamined":1,"nMatched":1,"nModified":1,"command":{"update":"orders","q":{"_id":"ord-1"},"u":{"$inc":{"views":1}}}}}`,
		`{"t":{"$date":"2026-06-01T10:00:11.000Z"},"c":"COMMAND","id":51803,"attr":{"ns":"shop.orders","planSummary":"IDHACK","keysExamined":1,"docsExamined":1,"nMatched":1,"nModified":0,"command":{"update":"orders","q":{"_id":"ord-1"},"u":{"$set":{"status":"shipped"}}}}}`,
		`{"t":{"$date":"2026-06-01T10:00:12.000Z"},"c":"COMMAND","id":51803,"attr":{"ns":"shop.orders","planSummary":"EXPRESS_DELETE","keysExamined":0,"docsExamined":0,"ndeleted":0,"command":{"delete":"orders","q":{"_id":"missing"}}}}`,
		`{"t":{"$date":"2026-06-01T10:00:13.000Z"},"c":"COMMAND","id":51803,"attr":{"ns":"shop.orders","planSummary":"COLLSCAN","command":{"aggregate":"orders","pipeline":[{"$changeStream":{"fullDocument":"updateLookup"}}]}}}`,
		`{"t":{"$date":"2026-06-01T10:00:14.000Z"},"c":"COMMAND","id":51803,"attr":{"ns":"shop.orders","planSummary":"IDHACK","keysExamined":1,"docsExamined":1,"command":{"find":"orders","filter":{"_id":"m1"},"mirrored":true}}}`,
		`{"t":{"$date":"2026-06-01T10:00:15.000Z"},"c":"COMMAND","id":51803,"attr":{"appName":"firesync-gather/1.0","ns":"shop.orders","planSummary":"COLLSCAN","keysExamined":0,"docsExamined":999,"command":{"find":"orders"}}}`,
		`{"t":{"$date":"2026-06-01T10:00:16.000Z"},"c":"COMMAND","id":51803,"attr":{"ns":"other.audit","planSummary":"COLLSCAN","keysExamined":0,"docsExamined":500,"command":{"find":"audit"}}}`,
		`2026-06-01T10:00:17.000+0000 I COMMAND  [conn7] command shop.orders command: find { find: "orders", filter: { status: "open" } } planSummary: IXSCAN { status: 1 } keysExamined:20 docsExamined:10 cursorExhausted:1 numYields:0 nreturned:10 12ms`,
		`2026-06-01T10:00:18.000+0000 I WRITE    [conn7] update shop.orders query: { _id: "ord-3" } planSummary: IDHACK update: { $set: { status: "done" }, $unset: { scratch: "" } } keysExamined:1 docsExamined:1 nMatched:1 nModified:1 keysInserted:1 keysDeleted:1 5ms`,
	}, "\n")

	gotProf, gotCS, err := parseMongoDBLogReaderWithCSForDBs(strings.NewReader(corpus), anonymize.New(false, ""), []string{"shop"})
	if err != nil {
		t.Fatalf("parseMongoDBLogReaderWithCSForDBs: %v", err)
	}

	type goldenLog struct {
		Prof schema.QueryProfileCapture       `json:"prof"`
		CS   *schema.ChangeStreamUsageCapture `json:"cs"`
	}
	got := goldenLog{Prof: gotProf, CS: gotCS}
	const wantJSON = `{
  "prof": {
    "source": "mongodb_log",
    "total_sampled_ops": 15,
    "point_lookup_count": 2,
    "ixscan_count": 2,
    "collscan_count": 2,
    "count_only_count": 1,
    "distinct_scan_count": 1,
    "text_search_count": 1,
    "geo_search_count": 1,
    "avg_ixscan_keys_examined": 30,
    "avg_ixscan_docs_examined": 12.5,
    "avg_collscan_docs": 100,
    "avg_count_keys_examined": 300,
    "avg_distinct_scan_keys": 12,
    "avg_text_search_keys": 35,
    "avg_text_search_docs": 9,
    "avg_text_search_terms": 3,
    "text_scored_fraction": 1,
    "avg_geo_search_keys": 22,
    "avg_geo_search_docs": 5,
    "dml_total_sampled": 5,
    "dml_non_id_filter_count": 1,
    "avg_dml_non_id_keys": 4,
    "avg_dml_non_id_docs": 4,
    "dml_update_sampled": 4,
    "dml_update_matched_noop": 1,
    "dml_update_shrink_ops": 2,
    "dml_update_array_incr": 1,
    "avg_dml_keys_inserted": 0.5,
    "avg_dml_keys_deleted": 0.5,
    "dml_key_write_sampled": 2,
    "dml_delete_sampled": 1,
    "dml_delete_noop": 1,
    "slow_query_log_only": true,
    "query_samples": [
      {
        "namespace": "shop.orders",
        "plan_type": "point_lookup",
        "keys_examined": 1,
        "docs_examined": 1,
        "docs_returned": 1
      },
      {
        "namespace": "shop.orders",
        "plan_type": "point_lookup",
        "keys_examined": 1,
        "docs_examined": 1,
        "docs_returned": 1
      },
      {
        "namespace": "shop.orders",
        "plan_type": "ixscan",
        "keys_examined": 40,
        "docs_examined": 15,
        "docs_returned": 10
      },
      {
        "namespace": "shop.orders",
        "plan_type": "collscan",
        "keys_examined": 0,
        "docs_examined": 0,
        "docs_returned": 0
      },
      {
        "namespace": "shop.orders",
        "plan_type": "collscan",
        "keys_examined": 0,
        "docs_examined": 200,
        "docs_returned": 12
      },
      {
        "namespace": "shop.catalog",
        "plan_type": "text_search",
        "keys_examined": 35,
        "docs_examined": 9,
        "docs_returned": 9,
        "text_terms": 3,
        "text_scored": true
      },
      {
        "namespace": "shop.stores",
        "plan_type": "geo_search",
        "keys_examined": 22,
        "docs_examined": 5,
        "docs_returned": 5
      },
      {
        "namespace": "shop.orders",
        "plan_type": "count_only",
        "keys_examined": 300,
        "docs_examined": 0,
        "docs_returned": 1
      },
      {
        "namespace": "shop.orders",
        "plan_type": "distinct_scan",
        "keys_examined": 12,
        "docs_examined": 0,
        "docs_returned": 6
      },
      {
        "namespace": "shop.orders",
        "plan_type": "ixscan",
        "keys_examined": 20,
        "docs_examined": 10,
        "docs_returned": 10
      }
    ],
    "operators_seen": {
      "$geometry": 1,
      "$group": 1,
      "$gte": 1,
      "$inc": 1,
      "$match": 1,
      "$meta": 1,
      "$near": 1,
      "$push": 1,
      "$regex": 1,
      "$search": 1,
      "$set": 3,
      "$sum": 1,
      "$text": 1,
      "$unset": 2
    },
    "commands_seen": {
      "aggregate": 1,
      "delete": 1,
      "distinct": 1,
      "find": 8,
      "update": 4
    },
    "collscan_namespaces": [
      "shop.orders"
    ],
    "read_ops_by_coll": {
      "shop.catalog": 1,
      "shop.orders": 8,
      "shop.stores": 1
    },
    "write_ops_by_coll": {
      "shop.orders": 5
    },
    "dml_by_coll": {
      "shop.orders": {
        "dml_sampled": 5,
        "non_id_filter_count": 1,
        "update_sampled": 4,
        "update_noop_count": 1,
        "shrink_ops": 2,
        "keys_inserted_sum": 3,
        "keys_deleted_sum": 3
      }
    }
  },
  "cs": {
    "detected": true,
    "max_concurrent_consumers": 1,
    "uses_update_lookup": true,
    "namespaces_observed": 1,
    "detection_sources": [
      "mongodb_log"
    ]
  }
}`
	var want goldenLog
	if err := json.Unmarshal([]byte(wantJSON), &want); err != nil {
		t.Fatalf("unmarshal golden: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		gotBytes, _ := json.MarshalIndent(got, "", "  ")
		t.Fatalf("log parser golden mismatch; got:\n%s", gotBytes)
	}
}

func TestCharacterization_ProfileAndCurrentOpIngest(t *testing.T) {
	t.Parallel()

	baseTS := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	profDocs := [][]byte{
		mustBSON(t, bson.D{
			{Key: "ts", Value: bson.NewDateTimeFromTime(baseTS.Add(2 * time.Second))},
			{Key: "op", Value: "query"},
			{Key: "ns", Value: "shop.orders"},
			{Key: "planSummary", Value: "IXSCAN { status: 1 }"},
			{Key: "keysExamined", Value: int64(30)},
			{Key: "docsExamined", Value: int64(10)},
			{Key: "nreturned", Value: int64(10)},
			{Key: "command", Value: bson.D{
				{Key: "find", Value: "orders"},
				{Key: "filter", Value: bson.D{{Key: "status", Value: "open"}}},
			}},
		}),
		mustBSON(t, bson.D{
			{Key: "ts", Value: bson.NewDateTimeFromTime(baseTS.Add(1 * time.Second))},
			{Key: "op", Value: "update"},
			{Key: "ns", Value: "shop.orders"},
			{Key: "planSummary", Value: "IDHACK"},
			{Key: "keysExamined", Value: int64(1)},
			{Key: "docsExamined", Value: int64(1)},
			{Key: "nMatched", Value: int64(1)},
			{Key: "nModified", Value: int64(1)},
			{Key: "keysInserted", Value: int64(1)},
			{Key: "keysDeleted", Value: int64(1)},
			{Key: "command", Value: bson.D{
				{Key: "q", Value: bson.D{{Key: "_id", Value: "o1"}}},
				{Key: "u", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "status", Value: "done"}}}}},
			}},
		}),
	}
	currOpDocs := [][]byte{
		mustBSON(t, bson.D{
			{Key: "op", Value: "query"},
			{Key: "ns", Value: "shop.orders"},
			{Key: "planSummary", Value: "COLLSCAN"},
			{Key: "command", Value: bson.D{
				{Key: "find", Value: "orders"},
				{Key: "filter", Value: bson.D{{Key: "note", Value: bson.D{{Key: "$exists", Value: true}}}}},
			}},
		}),
		mustBSON(t, bson.D{
			{Key: "op", Value: "query"},
			{Key: "ns", Value: "excluded.items"},
			{Key: "planSummary", Value: "COLLSCAN"},
			{Key: "command", Value: bson.D{{Key: "find", Value: "items"}}},
		}),
	}

	fake := &fakeMongoClient{
		findFn: func(db, coll, sortField string, sortDesc bool, limit int64) ([][]byte, error) {
			return profDocs, nil
		},
		aggregateFn: func(db, coll string, pipeline [][]mongoclient.KV) ([][]byte, error) {
			return currOpDocs, nil
		},
	}

	redactor := anonymize.New(false, "")

	profAcc := newQueryProfileAccumulator("system.profile")
	readSystemProfileAcrossClients(context.Background(), profileDrainConfig{
		clients:      []mongoclient.Client{fake},
		nodeIDs:      []string{"rs0/n1:27017"},
		dbs:          []string{"shop"},
		limitPerDB:   100,
		captureStart: baseTS,
		acc:          profAcc,
		redactor:     redactor,
	})
	gotProf := profAcc.finalize()
	if gotProf.TotalSampledOps != 2 || gotProf.IXScanCount != 1 || gotProf.DMLUpdateSampled != 1 || gotProf.AvgDMLKeysInserted != 1.0 {
		t.Fatalf("unexpected system.profile characterization result: %+v", gotProf)
	}

	currAcc := newQueryProfileAccumulator("currentOp")
	sampleCurrentOpAcrossClientsForDBs(context.Background(), []mongoclient.Client{fake}, map[string]bool{"shop": true}, currAcc, redactor)
	gotCurr := currAcc.finalize()
	if gotCurr.TotalSampledOps != 1 || gotCurr.CollScanCount != 1 || gotCurr.AvgCollScanDocs != 100 || gotCurr.OperatorsSeen["$exists"] != 1 {
		t.Fatalf("unexpected currentOp characterization result: %+v", gotCurr)
	}
	if _, leaked := gotCurr.ReadOpsByColl["excluded.items"]; leaked {
		t.Fatalf("currentOp leaked excluded database namespace")
	}
}
