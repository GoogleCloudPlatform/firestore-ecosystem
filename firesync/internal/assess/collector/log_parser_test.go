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
	"fmt"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/inspector"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/mongoclient"
)

func TestParseMongoDBLogReaderSearchAndDMLSignals(t *testing.T) {
	lines := strings.Join([]string{
		`{"c":"COMMAND","attr":{"ns":"shop.items","planSummary":"IDHACK","keysExamined":1,"docsExamined":1,"nreturned":1,"command":{"find":"items","filter":{"_id":"item1"}}}}`,
		`{"c":"COMMAND","attr":{"ns":"shop.items","planSummary":"TEXT_OR","keysExamined":40,"docsExamined":12,"nreturned":10,"command":{"find":"items","filter":{"$text":{"$search":"wireless studio headphones"}},"projection":{"score":{"$meta":"textScore"}}}}}`,
		`{"c":"COMMAND","attr":{"ns":"shop.items","planSummary":"GEO_NEAR_2DSPHERE","keysExamined":25,"docsExamined":8,"nreturned":5,"command":{"find":"items","filter":{"loc":{"$near":{"$geometry":{"type":"Point","coordinates":[-122,47]}}}}}}}`,
		`{"c":"COMMAND","attr":{"ns":"shop.items","planSummary":"IXSCAN { status: 1 }","keysExamined":50,"docsExamined":20,"nreturned":20,"command":{"find":"items","filter":{"status":"open"}}}}`,
		`{"c":"COMMAND","attr":{"ns":"shop.items","planSummary":"IDHACK","keysExamined":1,"docsExamined":1,"nMatched":1,"nModified":0,"command":{"update":"items","q":{"_id":"item1"},"u":{"$set":{"status":"open"}}}}}`,
		`{"c":"COMMAND","attr":{"ns":"shop.items","planSummary":"IDHACK","keysExamined":1,"docsExamined":1,"nMatched":1,"nModified":1,"command":{"update":"items","q":{"_id":"item1"},"u":{"$unset":{"legacy_blob":""}}}}}`,
		`{"c":"COMMAND","attr":{"ns":"shop.items","planSummary":"IDHACK","keysExamined":0,"docsExamined":0,"nMatched":0,"nModified":0,"command":{"update":"items","q":{"_id":"missing"},"u":{"$set":{"status":"x"}}}}}`,
		`{"c":"COMMAND","attr":{"ns":"shop.items","planSummary":"IDHACK","keysExamined":0,"docsExamined":0,"ndeleted":0,"command":{"delete":"items","q":{"_id":"missing"}}}}`,
	}, "\n")

	got, err := ParseMongoDBLogReader(strings.NewReader(lines), anonymize.New(false, ""))
	if err != nil {
		t.Fatalf("ParseMongoDBLogReader: %v", err)
	}
	if got.PointLookupCount != 1 {
		t.Fatalf("expected 1 point lookup, got %d", got.PointLookupCount)
	}
	if got.TextSearchCount != 1 || got.AvgTextSearchTerms != 3 || got.TextScoredFraction != 1.0 {
		t.Fatalf("unexpected text search stats: count=%d terms=%.1f scored=%.2f", got.TextSearchCount, got.AvgTextSearchTerms, got.TextScoredFraction)
	}
	if got.GeoSearchCount != 1 || got.AvgGeoSearchKeys != 25 {
		t.Fatalf("unexpected geo search stats: count=%d keys=%.1f", got.GeoSearchCount, got.AvgGeoSearchKeys)
	}
	if got.IXScanCount != 1 || got.AvgIXScanKeysExamined != 50 {
		t.Fatalf("unexpected ixscan stats: count=%d keys=%.1f", got.IXScanCount, got.AvgIXScanKeysExamined)
	}
	if got.DMLUpdateSampled != 3 || got.DMLUpdateMatchedNoOp != 1 || got.DMLUpdateUnmatched != 1 || got.DMLUpdateShrinkOps != 1 {
		t.Fatalf("unexpected DML update stats: sampled=%d noop=%d unmatched=%d shrink=%d",
			got.DMLUpdateSampled, got.DMLUpdateMatchedNoOp, got.DMLUpdateUnmatched, got.DMLUpdateShrinkOps)
	}
	if got.DMLDeleteSampled != 1 || got.DMLDeleteNoOp != 1 {
		t.Fatalf("unexpected DML delete stats: sampled=%d noop=%d", got.DMLDeleteSampled, got.DMLDeleteNoOp)
	}
	if len(got.QuerySamples) != 4 {
		t.Fatalf("expected 4 per-query scan samples, got %d", len(got.QuerySamples))
	}
}

func TestMongo8ExpressPlansAndCountDocumentsAggregate(t *testing.T) {
	lines := strings.Join([]string{
		// MongoDB 8.0 Express _id lookup (replaced IDHACK)
		`{"c":"COMMAND","attr":{"ns":"app.sessions","planSummary":"EXPRESS_IXSCAN { _id: 1 }","keysExamined":1,"docsExamined":1,"nreturned":1,"command":{"find":"sessions","filter":{"_id":"s1"}}}}`,
		// MongoDB 8.0 Express _id update & delete
		`{"c":"COMMAND","attr":{"ns":"app.sessions","planSummary":"EXPRESS_UPDATE","keysExamined":1,"docsExamined":1,"nMatched":1,"nModified":1,"command":{"update":"sessions","q":{"_id":"s1"},"u":{"$set":{"seen":1}}}}}`,
		`{"c":"COMMAND","attr":{"ns":"app.sessions","planSummary":"EXPRESS_DELETE","keysExamined":0,"docsExamined":0,"ndeleted":0,"command":{"delete":"sessions","q":{"_id":"missing"}}}}`,
		// MongoDB Go/Node driver CountDocuments() aggregate pipeline
		`{"c":"COMMAND","attr":{"ns":"app.events","planSummary":"IXSCAN { bucket: 1, seq: 1 }","keysExamined":500,"docsExamined":0,"nreturned":1,"command":{"aggregate":"events","pipeline":[{"$match":{"bucket":"b_00"}},{"$group":{"_id":1,"n":{"$sum":1}}}]}}}`,
		// Non-_id UpdateMany MUST still be counted as non-_id DML
		`{"c":"COMMAND","attr":{"ns":"app.events","planSummary":"IXSCAN { narrow_key: 1 }","keysExamined":16,"docsExamined":16,"nMatched":16,"nModified":16,"command":{"update":"events","q":{"narrow_key":"nk_001"},"u":{"$set":{"tag":"x"}}}}}`,
	}, "\n")

	got, err := ParseMongoDBLogReader(strings.NewReader(lines), anonymize.New(false, ""))
	if err != nil {
		t.Fatalf("ParseMongoDBLogReader: %v", err)
	}
	if got.PointLookupCount != 1 {
		t.Errorf("PointLookupCount = %d, want 1 (EXPRESS_IXSCAN {_id: 1})", got.PointLookupCount)
	}
	if got.IXScanCount != 0 {
		t.Errorf("IXScanCount = %d, want 0", got.IXScanCount)
	}
	if got.CountOnlyCount != 1 || got.AvgCountKeysExamined != 500 {
		t.Errorf("CountOnlyCount=%d AvgCountKeys=%.1f, want 1 / 500", got.CountOnlyCount, got.AvgCountKeysExamined)
	}
	if got.DMLTotalSampled != 3 || got.DMLNonIDFilterCount != 1 {
		t.Errorf("DMLTotalSampled=%d DMLNonIDFilterCount=%d, want 3 / 1", got.DMLTotalSampled, got.DMLNonIDFilterCount)
	}
	if got.DMLDeleteNoOp != 1 {
		t.Errorf("DMLDeleteNoOp=%d, want 1", got.DMLDeleteNoOp)
	}
}

func TestIsCountAggregateAndDistinctNegativeCases(t *testing.T) {
	lines := strings.Join([]string{
		// 1. True count via $group {_id: null, c: {$sum: 1}} -> count_only
		`{"c":"COMMAND","attr":{"ns":"shop.orders","planSummary":"IXSCAN { status: 1 }","keysExamined":400,"docsExamined":0,"nreturned":1,"command":{"aggregate":"orders","pipeline":[{"$match":{"status":"open"}},{"$group":{"_id":null,"c":{"$sum":1}}}]}}}`,
		// 2. True count via $count stage -> count_only
		`{"c":"COMMAND","attr":{"ns":"shop.orders","planSummary":"IXSCAN { status: 1 }","keysExamined":200,"docsExamined":0,"nreturned":1,"command":{"aggregate":"orders","pipeline":[{"$match":{"status":"open"}},{"$count":"total"}]}}}`,
		// 3. Revenue rollup: $group {_id: "$region", total: {$sum: "$amount"}} -> NOT count_only (must be IXSCAN!)
		`{"c":"COMMAND","attr":{"ns":"shop.orders","planSummary":"IXSCAN { year: 1 }","keysExamined":5000,"docsExamined":5000,"nreturned":12,"command":{"aggregate":"orders","pipeline":[{"$match":{"year":2026}},{"$group":{"_id":"$region","total":{"$sum":"$amount"}}}]}}}`,
		// 4. Grouping by field with $sum: 1 (still scans docs for _id field) -> NOT count_only
		`{"c":"COMMAND","attr":{"ns":"shop.orders","planSummary":"IXSCAN { year: 1 }","keysExamined":3000,"docsExamined":3000,"nreturned":8,"command":{"aggregate":"orders","pipeline":[{"$group":{"_id":"$region","n":{"$sum":1}}}]}}}`,
		// 5. Constant _id: null with $avg / $push -> NOT count_only
		`{"c":"COMMAND","attr":{"ns":"shop.orders","planSummary":"COLLSCAN","keysExamined":0,"docsExamined":2500,"nreturned":1,"command":{"aggregate":"orders","pipeline":[{"$group":{"_id":null,"n":{"$sum":1},"avgAmt":{"$avg":"$amount"}}}]}}}`,
		// 6. Composite expression _id: {$year: "$ts"} with $sum: 1 -> NOT count_only
		`{"c":"COMMAND","attr":{"ns":"shop.orders","planSummary":"COLLSCAN","keysExamined":0,"docsExamined":1500,"nreturned":5,"command":{"aggregate":"orders","pipeline":[{"$group":{"_id":{"y":{"$year":"$ts"}},"n":{"$sum":1}}}]}}}`,
		// 7. Unindexed distinct with docsExamined > 0 -> must route to COLLSCAN, NOT count_only!
		`{"c":"COMMAND","attr":{"ns":"shop.orders","planSummary":"COLLSCAN","keysExamined":0,"docsExamined":10000,"nreturned":5,"command":{"distinct":"orders","key":"country"}}}`,
		// 8. Covered distinct with docsExamined == 0 -> count_only
		`{"c":"COMMAND","attr":{"ns":"shop.orders","planSummary":"DISTINCT_SCAN { country: 1 }","keysExamined":25,"docsExamined":0,"nreturned":5,"command":{"distinct":"orders","key":"country"}}}`,
	}, "\n")

	got, err := ParseMongoDBLogReader(strings.NewReader(lines), anonymize.New(false, ""))
	if err != nil {
		t.Fatalf("ParseMongoDBLogReader: %v", err)
	}
	if got.CountOnlyCount != 2 {
		t.Errorf("CountOnlyCount = %d, want 2 (2 true count aggregates)", got.CountOnlyCount)
	}
	if got.DistinctScanCount != 1 || got.AvgDistinctScanKeys != 25 {
		t.Errorf("DistinctScanCount=%d AvgDistinctScanKeys=%.1f, want 1 / 25", got.DistinctScanCount, got.AvgDistinctScanKeys)
	}
	if got.IXScanCount != 2 {
		t.Errorf("IXScanCount = %d, want 2 (revenue rollup + group-by-region)", got.IXScanCount)
	}
	if got.AvgIXScanDocsExamined != 4000 {
		t.Errorf("AvgIXScanDocsExamined = %.1f, want 4000", got.AvgIXScanDocsExamined)
	}
	if got.CollScanCount != 3 {
		t.Errorf("CollScanCount = %d, want 3 ($avg + $year + unindexed distinct)", got.CollScanCount)
	}
}

func TestDMLUpsertsFindAndModifyBatchesBulkWriteIDInAndArrayIncr(t *testing.T) {
	lines := strings.Join([]string{
		// 1. Upsert insert (nMatched=0, nUpserted=1) -> DMLUpdateUpserted=1, DMLUpdateUnmatched MUST stay 0!
		`{"c":"COMMAND","attr":{"ns":"app.users","planSummary":"IDHACK","keysExamined":0,"docsExamined":0,"nMatched":0,"nModified":0,"nUpserted":1,"command":{"update":"users","updates":[{"q":{"_id":"u1"},"u":{"$set":{"name":"alice"}},"upsert":true}]}}}`,
		// 2. findAndModify with remove: true -> DMLFindAndModifyCount++, DMLDeleteSampled++ (not update!)
		`{"c":"COMMAND","attr":{"ns":"app.jobs","planSummary":"IXSCAN { status: 1 }","keysExamined":5,"docsExamined":1,"ndeleted":1,"command":{"findAndModify":"jobs","query":{"status":"queued"},"remove":true}}}`,
		// 3. findAndModify update with $push -> DMLFindAndModifyCount++, DMLUpdateSampled++, DMLUpdateArrayIncr++
		`{"c":"COMMAND","attr":{"ns":"app.users","planSummary":"IDHACK","keysExamined":1,"docsExamined":1,"nMatched":1,"nModified":1,"command":{"findAndModify":"users","query":{"_id":{"$oid":"507f1f77bcf86cd799439011"}},"update":{"$push":{"tags":"vip"}}}}}`,
		// 4. Multi-element updates[] batch: updates[0] is _id-only, updates[1] is non-_id AND uses $pull -> non-_id + shrink + arrayIncr!
		`{"c":"COMMAND","attr":{"ns":"app.orders","planSummary":"IXSCAN { status: 1 }","keysExamined":10,"docsExamined":10,"nMatched":10,"nModified":10,"command":{"update":"orders","updates":[{"q":{"_id":"o1"},"u":{"$set":{"a":1}}},{"q":{"status":"stale"},"u":{"$pull":{"tags":"old"}}}]}}}`,
		// 5. _id with $in operator -> recorded under DMLIDInBulkCount.
		`{"c":"COMMAND","attr":{"ns":"app.orders","planSummary":"IXSCAN { _id: 1 }","keysExamined":3,"docsExamined":3,"nMatched":3,"nModified":3,"command":{"update":"orders","q":{"_id":{"$in":["a","b","c"]}},"u":{"$addToSet":{"flags":"reviewed"}}}}}`,
		// 6. MongoDB 8.0 bulkWrite logged under admin.$cmd with nsInfo and non-_id filter + $pop
		`{"c":"COMMAND","attr":{"ns":"admin.$cmd","planSummary":"IXSCAN { sku: 1 }","keysExamined":4,"docsExamined":4,"nMatched":4,"nModified":4,"command":{"bulkWrite":1,"nsInfo":[{"ns":"app.inventory"}],"ops":[{"insert":0,"document":{"sku":"s1"}},{"update":0,"filter":{"sku":"s2"},"updateMods":{"$pop":{"history":1}}}]}}}`,
	}, "\n")

	got, err := ParseMongoDBLogReader(strings.NewReader(lines), anonymize.New(false, ""))
	if err != nil {
		t.Fatalf("ParseMongoDBLogReader: %v", err)
	}
	if got.DMLTotalSampled != 6 {
		t.Errorf("DMLTotalSampled = %d, want 6", got.DMLTotalSampled)
	}
	if got.DMLUpdateSampled != 5 {
		t.Errorf("DMLUpdateSampled = %d, want 5", got.DMLUpdateSampled)
	}
	if got.DMLDeleteSampled != 1 {
		t.Errorf("DMLDeleteSampled = %d, want 1 (findAndModify remove:true)", got.DMLDeleteSampled)
	}
	if got.DMLFindAndModifyCount != 2 {
		t.Errorf("DMLFindAndModifyCount = %d, want 2", got.DMLFindAndModifyCount)
	}
	if got.DMLUpdateUpserted != 1 || got.DMLUpdateUnmatched != 0 {
		t.Errorf("DMLUpdateUpserted=%d DMLUpdateUnmatched=%d, want 1 / 0", got.DMLUpdateUpserted, got.DMLUpdateUnmatched)
	}
	// Non-_id DML: #2 (findAndModify status), #4 (updates[1] status), #6 (bulkWrite sku) => 3.
	// _id-filtered findAndModify (#3) is tracked separately in DMLFindAndModifyIDCount => 1.
	// _id $in bulk DML (#5) targets primary keys directly -> DMLIDInBulkCount = 1.
	// Single _id equality (#1) -> neither non-_id nor bulk.
	if got.DMLNonIDFilterCount != 3 {
		t.Errorf("DMLNonIDFilterCount = %d, want 3", got.DMLNonIDFilterCount)
	}
	if got.DMLFindAndModifyIDCount != 1 {
		t.Errorf("DMLFindAndModifyIDCount = %d, want 1", got.DMLFindAndModifyIDCount)
	}
	if got.DMLIDInBulkCount != 1 {
		t.Errorf("DMLIDInBulkCount = %d, want 1", got.DMLIDInBulkCount)
	}
	// Array incremental ops: #3 ($push), #4 ($pull), #5 ($addToSet), #6 ($pop) => 4.
	if got.DMLUpdateArrayIncr != 4 {
		t.Errorf("DMLUpdateArrayIncr = %d, want 4", got.DMLUpdateArrayIncr)
	}
	// Shrink ops: #4 ($pull), #6 ($pop) => 2.
	if got.DMLUpdateShrinkOps != 2 {
		t.Errorf("DMLUpdateShrinkOps = %d, want 2", got.DMLUpdateShrinkOps)
	}
	if got.CommandsSeen["bulkWrite"] != 1 {
		t.Errorf("CommandsSeen[bulkWrite] = %d, want 1", got.CommandsSeen["bulkWrite"])
	}
	if got.WriteOpsByColl["app.inventory"] != 1 {
		t.Errorf("WriteOpsByColl[app.inventory] = %d, want 1", got.WriteOpsByColl["app.inventory"])
	}
}

func TestQuerySamplesReservoirSamplingAcrossThreeDBs(t *testing.T) {
	var sb strings.Builder
	dbs := []string{"db_alpha", "db_beta", "db_gamma"}
	for _, db := range dbs {
		for i := 0; i < 1500; i++ {
			fmt.Fprintf(&sb,
				`{"c":"COMMAND","attr":{"ns":"%s.items","planSummary":"IXSCAN { k: 1 }","keysExamined":10,"docsExamined":5,"nreturned":5,"command":{"find":"items","filter":{"k":%d}}}}`+"\n",
				db, i)
		}
	}

	got1, err := ParseMongoDBLogReader(strings.NewReader(sb.String()), anonymize.New(false, ""))
	if err != nil {
		t.Fatalf("ParseMongoDBLogReader run 1: %v", err)
	}
	got2, err := ParseMongoDBLogReader(strings.NewReader(sb.String()), anonymize.New(false, ""))
	if err != nil {
		t.Fatalf("ParseMongoDBLogReader run 2: %v", err)
	}

	if len(got1.QuerySamples) != maxQuerySamplesRetained {
		t.Fatalf("len(QuerySamples) = %d, want %d", len(got1.QuerySamples), maxQuerySamplesRetained)
	}
	byNS := make(map[string]int)
	for i, s := range got1.QuerySamples {
		byNS[s.Namespace]++
		if got2.QuerySamples[i] != s {
			t.Fatalf("reservoir sampling is not deterministic at index %d", i)
		}
	}
	for _, db := range dbs {
		ns := db + ".items"
		// Expected ~667 samples per DB out of 2,000; assert every DB is well represented (no starvation).
		if byNS[ns] < 500 || byNS[ns] > 850 {
			t.Errorf("DB %s has %d samples in reservoir (want ~667, range 500..850); full distribution=%+v", ns, byNS[ns], byNS)
		}
	}
}

func TestPlanSummaryTokensMongo36Through90(t *testing.T) {
	lines := strings.Join([]string{
		// COUNT_SCAN (covered count) -> count_only
		`{"c":"COMMAND","attr":{"ns":"app.c","planSummary":"COUNT_SCAN { status: 1 }","keysExamined":300,"docsExamined":0,"nreturned":1,"command":{"find":"c","filter":{"status":"open"}}}}`,
		// DISTINCT_SCAN -> ixscan when invoked via aggregate/find
		`{"c":"COMMAND","attr":{"ns":"app.c","planSummary":"DISTINCT_SCAN { cat: 1 }","keysExamined":15,"docsExamined":0,"nreturned":15,"command":{"aggregate":"c","pipeline":[{"$group":{"_id":"$cat"}}]}}}`,
		// PROJECTION_COVERED -> ixscan with docsExamined=0
		`{"c":"COMMAND","attr":{"ns":"app.c","planSummary":"IXSCAN { email: 1 }, PROJECTION_COVERED","keysExamined":10,"docsExamined":0,"nreturned":10,"command":{"find":"c","filter":{"email":"a"}}}}`,
		// TEXT_MATCH -> text_search
		`{"c":"COMMAND","attr":{"ns":"app.c","planSummary":"TEXT_MATCH","keysExamined":20,"docsExamined":10,"nreturned":5,"command":{"find":"c","filter":{"$text":{"$search":"fast search"}}}}}`,
		// S2_NEAR -> geo_search
		`{"c":"COMMAND","attr":{"ns":"app.c","planSummary":"S2_NEAR","keysExamined":18,"docsExamined":6,"nreturned":6,"command":{"find":"c","filter":{"loc":{"$nearSphere":[0,0]}}}}}`,
		// EXPRESS_CLUSTERED_IXSCAN { _id: 1 } -> point_lookup
		`{"c":"COMMAND","attr":{"ns":"app.c","planSummary":"EXPRESS_CLUSTERED_IXSCAN { _id: 1 }","keysExamined":1,"docsExamined":1,"nreturned":1,"command":{"find":"c","filter":{"_id":"c1"}}}}`,
		// Future/unknown plan token (MongoDB 9.0+) -> falls back cleanly to ixscan
		`{"c":"COMMAND","attr":{"ns":"app.c","planSummary":"FUTURE_INDEX_STAGE_V9 { k: 1 }","keysExamined":12,"docsExamined":4,"nreturned":4,"command":{"find":"c","filter":{"k":"v"}}}}`,
	}, "\n")

	got, err := ParseMongoDBLogReader(strings.NewReader(lines), anonymize.New(false, ""))
	if err != nil {
		t.Fatalf("ParseMongoDBLogReader: %v", err)
	}
	if got.CountOnlyCount != 1 {
		t.Errorf("CountOnlyCount = %d, want 1 (COUNT_SCAN)", got.CountOnlyCount)
	}
	if got.DistinctScanCount != 1 || got.AvgDistinctScanKeys != 15 {
		t.Errorf("DistinctScanCount=%d AvgDistinctScanKeys=%.1f, want 1 / 15", got.DistinctScanCount, got.AvgDistinctScanKeys)
	}
	if got.IXScanCount != 2 {
		t.Errorf("IXScanCount = %d, want 2 (PROJECTION_COVERED + FUTURE_INDEX_STAGE_V9)", got.IXScanCount)
	}
	if got.TextSearchCount != 1 {
		t.Errorf("TextSearchCount = %d, want 1 (TEXT_MATCH)", got.TextSearchCount)
	}
	if got.GeoSearchCount != 1 {
		t.Errorf("GeoSearchCount = %d, want 1 (S2_NEAR)", got.GeoSearchCount)
	}
	if got.PointLookupCount != 1 {
		t.Errorf("PointLookupCount = %d, want 1 (EXPRESS_CLUSTERED_IXSCAN)", got.PointLookupCount)
	}
	if got.CollScanCount != 0 {
		t.Errorf("CollScanCount = %d, want 0", got.CollScanCount)
	}
}

func TestBsonRawToMapAndTextIndexWeights(t *testing.T) {
	// 1. Verify nested BSON system.profile command subdocuments decode to map[string]any / []any (not bson.D).
	profBSON, err := bson.Marshal(bson.D{
		{Key: "op", Value: "command"},
		{Key: "ns", Value: "e2e_s6.events"},
		{Key: "planSummary", Value: "IXSCAN { bucket: 1, seq: 1 }"},
		{Key: "keysExamined", Value: int32(500)},
		{Key: "command", Value: bson.D{
			{Key: "aggregate", Value: "events"},
			{Key: "pipeline", Value: bson.A{
				bson.D{{Key: "$match", Value: bson.D{{Key: "bucket", Value: "b_00"}}}},
				bson.D{{Key: "$group", Value: bson.D{{Key: "_id", Value: int32(1)}, {Key: "n", Value: bson.D{{Key: "$sum", Value: int32(1)}}}}}},
			}},
		}},
	})
	if err != nil {
		t.Fatalf("marshal profile bson: %v", err)
	}
	doc := bsonRawToMap(bson.Raw(profBSON))
	cmd, ok := doc["command"].(map[string]any)
	if !ok {
		t.Fatalf("expected command as map[string]any, got %T", doc["command"])
	}
	if !isCountAggregateCommand(cmd) {
		t.Fatalf("expected isCountAggregateCommand(cmd) == true for CountDocuments pipeline")
	}

	// 2. Verify MongoDB listIndexes $text spec extracts real field names from weights (not _fts/_ftsx).
	idxBSON, err := bson.Marshal(bson.D{
		{Key: "name", Value: "idx_text"},
		{Key: "key", Value: bson.D{{Key: "_fts", Value: "text"}, {Key: "_ftsx", Value: int32(1)}}},
		{Key: "weights", Value: bson.D{{Key: "summary", Value: int32(1)}, {Key: "title", Value: int32(5)}}},
	})
	if err != nil {
		t.Fatalf("marshal index spec: %v", err)
	}
	prof, rawFields := parseIndexSpec(bson.Raw(idxBSON), map[string]int64{}, map[string]int64{}, anonymize.New(false, ""))
	if len(rawFields) != 2 || rawFields[0] != "summary" || rawFields[1] != "title" {
		t.Fatalf("rawFields = %v, want [summary title]", rawFields)
	}
	if len(prof.KeyTypes) != 2 || prof.KeyTypes[0] != "text" || prof.KeyTypes[1] != "text" {
		t.Fatalf("KeyTypes = %v, want [text text]", prof.KeyTypes)
	}
	sampleDoc, err := bson.Marshal(bson.D{
		{Key: "_id", Value: "doc1"},
		{Key: "summary", Value: "document database search"},
		{Key: "title", Value: "demo"},
	})
	if err != nil {
		t.Fatalf("marshal sample doc: %v", err)
	}
	idxSample := inspector.InspectIndexOnDocument(bson.Raw(sampleDoc), prof.Name, rawFields, prof.KeyTypes, false)
	if idxSample.EntryCount != 1 || idxSample.TextStringCount != 2 || idxSample.TextStringUTF8Bytes != int64(len("document database search")+len("demo")) {
		t.Fatalf("unexpected text index sample: %+v", idxSample)
	}
}

func TestParseMongoDBLogReader_AuditFixes(t *testing.T) {
	lines := strings.Join([]string{
		// 1. $changeStream aggregate + getMore -> MUST be ignored completely.
		`{"c":"COMMAND","attr":{"ns":"shop.orders","planSummary":"COLLSCAN","docsExamined":9999,"command":{"aggregate":"orders","pipeline":[{"$changeStream":{}}]}}}`,
		`{"c":"COMMAND","attr":{"ns":"shop.orders","planSummary":"COLLSCAN","docsExamined":8888,"command":{"getMore":123,"collection":"orders"},"originatingCommand":{"aggregate":"orders","pipeline":[{"$changeStream":{}}]}}}`,
		// 2. Failed operation (errCode != 0) -> MUST be ignored.
		`{"c":"COMMAND","attr":{"ns":"shop.orders","errCode":11000,"planSummary":"IXSCAN { k: 1 }","keysExamined":50,"command":{"update":"orders","q":{"k":"v"},"u":{"$set":{"a":1}}}}}`,
		// 3. EOF planSummary -> point_lookup (must NOT dilute AvgIXScanKeysExamined).
		`{"c":"COMMAND","attr":{"ns":"shop.orders","planSummary":"EOF","keysExamined":0,"docsExamined":0,"nreturned":0,"command":{"find":"orders","filter":{"k":{"$in":[]}}}}}`,
		// 4. Filtered count executing COLLSCAN -> collscan (NOT count_only).
		`{"c":"COMMAND","attr":{"ns":"shop.orders","planSummary":"COLLSCAN","keysExamined":0,"docsExamined":500,"nreturned":1,"command":{"count":"orders","query":{"unindexed":"x"}}}}`,
		// 5. Filtered countDocuments aggregate executing COLLSCAN -> collscan (NOT count_only).
		`{"c":"COMMAND","attr":{"ns":"shop.orders","planSummary":"COLLSCAN","keysExamined":0,"docsExamined":300,"nreturned":1,"command":{"aggregate":"orders","pipeline":[{"$match":{"unindexed":"y"}},{"$group":{"_id":1,"n":{"$sum":1}}}]}}}`,
		// 6. Unfiltered count command -> count_only with IsUnfilteredCount=true.
		`{"c":"COMMAND","attr":{"ns":"shop.orders","planSummary":"RECORD_STORE_FAST_COUNT","keysExamined":0,"docsExamined":0,"nreturned":1,"command":{"count":"orders"}}}`,
		// 7. Aggregate with $merge -> credits WriteOpsByColl on target namespace.
		`{"c":"COMMAND","attr":{"ns":"shop.orders","planSummary":"IXSCAN { status: 1 }","keysExamined":40,"docsExamined":40,"nreturned":0,"command":{"aggregate":"orders","pipeline":[{"$match":{"status":"done"}},{"$merge":{"into":"archive_orders"}}]}}}`,
		// 8. Update with keysInserted/keysDeleted -> populates AvgDMLKeysInserted/AvgDMLKeysDeleted.
		`{"c":"COMMAND","attr":{"ns":"shop.orders","planSummary":"IDHACK","keysExamined":1,"docsExamined":1,"nMatched":1,"nModified":1,"keysInserted":2,"keysDeleted":1,"command":{"update":"orders","q":{"_id":"o1"},"u":{"$set":{"status":"shipped"}}}}}`,
		// 9. Legacy plain-text log with a secret "$MySecretApiKey" inside string literal -> must NOT leak into OperatorsSeen!
		`2020-05-12T10:11:13.000+0000 I WRITE [conn8] update shop.orders command: { q: { _id: "o2" }, u: { $set: { tok: "$MySecretApiKey" } } } planSummary: IDHACK keysExamined:1 docsExamined:1 nMatched:1 nModified:1 keysInserted:0 keysDeleted:0 2ms`,
	}, "\n")

	got, err := ParseMongoDBLogReader(strings.NewReader(lines), anonymize.New(false, ""))
	if err != nil {
		t.Fatalf("ParseMongoDBLogReader: %v", err)
	}
	if !got.SlowQueryLogOnly {
		t.Error("SlowQueryLogOnly = false, want true")
	}
	if got.PointLookupCount != 1 {
		t.Errorf("PointLookupCount = %d, want 1 (EOF)", got.PointLookupCount)
	}
	if got.CollScanCount != 2 || got.AvgCollScanDocs != 400 {
		t.Errorf("CollScanCount=%d AvgCollScanDocs=%.1f, want 2 / 400 (filtered counts only, excluding $changeStream)", got.CollScanCount, got.AvgCollScanDocs)
	}
	if got.CountOnlyCount != 1 {
		t.Errorf("CountOnlyCount = %d, want 1 (unfiltered count)", got.CountOnlyCount)
	}
	foundUnfiltered := false
	for _, qs := range got.QuerySamples {
		if qs.PlanType == "count_only" && qs.IsUnfilteredCount {
			foundUnfiltered = true
		}
	}
	if !foundUnfiltered {
		t.Errorf("expected IsUnfilteredCount=true on unfiltered count sample, samples=%+v", got.QuerySamples)
	}
	if got.IXScanCount != 1 || got.AvgIXScanKeysExamined != 40 {
		t.Errorf("IXScanCount=%d AvgIXScanKeys=%.1f, want 1 / 40", got.IXScanCount, got.AvgIXScanKeysExamined)
	}
	if got.WriteOpsByColl["shop.archive_orders"] != 1 {
		t.Errorf("WriteOpsByColl[shop.archive_orders] = %d, want 1 ($merge target)", got.WriteOpsByColl["shop.archive_orders"])
	}
	if got.AvgDMLKeysInserted != 1.0 || got.AvgDMLKeysDeleted != 0.5 {
		t.Errorf("AvgDMLKeysInserted=%.2f AvgDMLKeysDeleted=%.2f, want 1.00 / 0.50", got.AvgDMLKeysInserted, got.AvgDMLKeysDeleted)
	}
	if got.OperatorsSeen["$MySecretApiKey"] != 0 {
		t.Errorf("legacy plain-text log leaked non-MQL $token into OperatorsSeen: %+v", got.OperatorsSeen)
	}
	if got.OperatorsSeen["$set"] < 2 {
		t.Errorf("expected known MQL operator $set to be recorded, got %d", got.OperatorsSeen["$set"])
	}
}

func TestParseMongoDBLogReader_CountZeroKeysBoundedLimitEOFDistinctAndKeyWriteWeighting(t *testing.T) {
	lines := strings.Join([]string{
		// 1. Filtered 0-match indexed count -> KeysExamined MUST stay 0 (not clamped to 1) and IsUnfilteredCount=false.
		`{"c":"COMMAND","attr":{"ns":"app.users","planSummary":"COUNT_SCAN { email: 1 }","keysExamined":0,"docsExamined":0,"nreturned":1,"command":{"count":"users","query":{"email":"missing@example.com"}}}}`,
		// 2. Bounded count with limit/skip -> MUST NOT be flagged as unfiltered.
		`{"c":"COMMAND","attr":{"ns":"app.users","planSummary":"COUNT_SCAN { _id: 1 }","keysExamined":10,"docsExamined":0,"nreturned":1,"command":{"count":"users","limit":10}}}`,
		`{"c":"COMMAND","attr":{"ns":"app.users","planSummary":"IXSCAN { _id: 1 }","keysExamined":5,"docsExamined":0,"nreturned":1,"command":{"aggregate":"users","pipeline":[{"$skip":5},{"$limit":5},{"$count":"n"}]}}}`,
		// 3. Unfiltered count -> UnfilteredCountOnlyCount=1, IsUnfilteredCount=true.
		`{"c":"COMMAND","attr":{"ns":"app.users","planSummary":"RECORD_STORE_FAST_COUNT","keysExamined":0,"docsExamined":0,"nreturned":1,"command":{"count":"users","query":{}}}}`,
		// 4. EOF distinct -> routes to point_lookup (NOT distinct_scan).
		`{"c":"COMMAND","attr":{"ns":"app.users","planSummary":"EOF","keysExamined":0,"docsExamined":0,"nreturned":0,"command":{"distinct":"users","key":"tier","query":{"tier":{"$in":[]}}}}}`,
		// 5. Key-write weighting:
		//    - Upsert (keysInserted=6, nUpserted=1) -> excluded from AvgDMLKeysInserted.
		//    - Unmatched/noop update (nMatched=1, nModified=0, keysInserted=0) -> excluded.
		//    - Genuine 0-key-write update (nMatched=1, nModified=1, keysInserted=0, keysDeleted=0) -> included (weight 1).
		//    - updateMany modifying 9 docs with 18 keysInserted, 9 keysDeleted -> weight 9.
		//    Combined across weight 10: AvgDMLKeysInserted = 18/10 = 1.8, AvgDMLKeysDeleted = 9/10 = 0.9, DMLKeyWriteSampled = 2.
		`{"c":"COMMAND","attr":{"ns":"app.users","planSummary":"IDHACK","keysExamined":0,"docsExamined":0,"nMatched":0,"nModified":0,"nUpserted":1,"keysInserted":6,"keysDeleted":0,"command":{"update":"users","q":{"_id":"u1"},"u":{"$set":{"x":1}}}}}`,
		`{"c":"COMMAND","attr":{"ns":"app.users","planSummary":"IDHACK","keysExamined":1,"docsExamined":1,"nMatched":1,"nModified":0,"keysInserted":0,"keysDeleted":0,"command":{"update":"users","q":{"_id":"u2"},"u":{"$set":{"x":1}}}}}`,
		`{"c":"COMMAND","attr":{"ns":"app.users","planSummary":"IDHACK","keysExamined":1,"docsExamined":1,"nMatched":1,"nModified":1,"keysInserted":0,"keysDeleted":0,"command":{"update":"users","q":{"_id":"u3"},"u":{"$set":{"unindexed":1}}}}}`,
		`{"c":"COMMAND","attr":{"ns":"app.users","planSummary":"IXSCAN { status: 1 }","keysExamined":9,"docsExamined":9,"nMatched":9,"nModified":9,"keysInserted":18,"keysDeleted":9,"command":{"update":"users","q":{"status":"old"},"u":{"$set":{"status":"new"}}}}}`,
	}, "\n")

	got, err := ParseMongoDBLogReader(strings.NewReader(lines), anonymize.New(false, ""))
	if err != nil {
		t.Fatalf("ParseMongoDBLogReader: %v", err)
	}
	if got.CountOnlyCount != 4 || got.UnfilteredCountOnlyCount != 1 {
		t.Errorf("CountOnlyCount=%d UnfilteredCountOnlyCount=%d, want 4 / 1", got.CountOnlyCount, got.UnfilteredCountOnlyCount)
	}
	// Filtered counts had keysExamined = 0, 10, 5 -> avg = 5.0 (unfiltered count excluded from denominator).
	if got.AvgCountKeysExamined != 5.0 {
		t.Errorf("AvgCountKeysExamined = %.2f, want 5.00", got.AvgCountKeysExamined)
	}
	foundZeroFiltered := false
	for _, qs := range got.QuerySamples {
		if qs.PlanType == "count_only" && !qs.IsUnfilteredCount && qs.KeysExamined == 0 {
			foundZeroFiltered = true
		}
	}
	if !foundZeroFiltered {
		t.Errorf("expected filtered count_only sample with KeysExamined=0, samples=%+v", got.QuerySamples)
	}
	if got.DistinctScanCount != 0 || got.PointLookupCount != 1 {
		t.Errorf("EOF distinct got DistinctScanCount=%d PointLookupCount=%d, want 0 / 1", got.DistinctScanCount, got.PointLookupCount)
	}
	if got.DMLKeyWriteSampled != 2 || got.AvgDMLKeysInserted != 1.8 || got.AvgDMLKeysDeleted != 0.9 {
		t.Errorf("DML key writes = (sampled=%d ins=%.2f del=%.2f), want (2, 1.80, 0.90)", got.DMLKeyWriteSampled, got.AvgDMLKeysInserted, got.AvgDMLKeysDeleted)
	}
}

func TestParseMongoDBLogReader_ChangeStreamUsageAndLegacyPlainText(t *testing.T) {
	t.Parallel()

	lines := strings.Join([]string{
		// Collector's own cursor must be ignored completely.
		`{"c":"COMMAND","attr":{"ns":"admin.$cmd.aggregate","appName":"mongo-gather-readonly","command":{"aggregate":1,"pipeline":[{"$changeStream":{"fullDocument":"updateLookup"}}]},"originatingCommand":{"aggregate":1,"pipeline":[{"$changeStream":{"fullDocument":"updateLookup"}}]}}}`,
		// Cluster-wide customer updateLookup stream on admin namespace (from getMore originatingCommand).
		`{"c":"COMMAND","attr":{"ns":"admin.$cmd.aggregate","appName":"cdc-sync-worker","planSummary":"COLLSCAN","keysExamined":0,"docsExamined":0,"nreturned":5,"command":{"getMore":12345,"collection":"$cmd.aggregate"},"originatingCommand":{"aggregate":1,"pipeline":[{"$changeStream":{"allChangesForCluster":true,"fullDocument":"updateLookup"}}]}}}`,
		// Collection historical pre/post-image stream on shop.orders.
		`{"c":"COMMAND","attr":{"ns":"shop.orders","appName":"audit-tailer","command":{"aggregate":"orders","pipeline":[{"$changeStream":{"fullDocument":"required","fullDocumentBeforeChange":"whenAvailable"}}]}}}`,
		// Default stream on shop.sessions.
		`{"c":"COMMAND","attr":{"ns":"shop.sessions","command":{"aggregate":"sessions","pipeline":[{"$changeStream":{}}]}}}`,
	}, "\n")

	_, cs, err := parseMongoDBLogReaderWithCSForDBs(strings.NewReader(lines), anonymize.New(false, ""), []string{"shop"})
	if err != nil {
		t.Fatalf("parseMongoDBLogReaderWithCSForDBs: %v", err)
	}
	if cs == nil || !cs.Detected {
		t.Fatalf("expected ChangeStreamUsage detected, got %+v", cs)
	}
	if !cs.UsesUpdateLookup || !cs.UsesHistoricalPrePostImages || !cs.UsesDefaultMode {
		t.Errorf("unexpected mode flags: %+v", cs)
	}
	if cs.NamespacesObserved != 3 {
		t.Errorf("NamespacesObserved = %d, want 3 (admin, shop.orders, shop.sessions)", cs.NamespacesObserved)
	}
	if len(cs.DetectionSources) != 1 || cs.DetectionSources[0] != "mongodb_log" {
		t.Errorf("DetectionSources = %v, want [mongodb_log]", cs.DetectionSources)
	}

	// Legacy MongoDB 3.6-4.2 plain-text slow-query logs must detect customer $changeStream
	// ops while excluding mongo-gather's own probe appName and keeping TotalSampledOps clean.
	legacyLines := strings.Join([]string{
		`2026-11-26T12:00:00.000+0000 I COMMAND  [conn1] command app.orders appName: "mongo-gather-readonly" command: aggregate { aggregate: "orders", pipeline: [ { $changeStream: { fullDocument: "updateLookup" } } ] } 15ms`,
		`2026-11-26T12:00:01.000+0000 I COMMAND  [conn2] command app.orders appName: "legacy-cdc" command: aggregate { aggregate: "orders", pipeline: [ { $changeStream: { fullDocument: "updateLookup" } } ] } 120ms`,
		`2026-11-26T12:00:02.000+0000 I COMMAND  [conn3] command app.events appName: "legacy-tailer" command: aggregate { aggregate: "events", pipeline: [ { $changeStream: {} } ] } 110ms`,
	}, "\n")
	legacyQP, legacyCS, err := ParseMongoDBLogReaderWithCS(strings.NewReader(legacyLines), anonymize.New(false, ""))
	if err != nil {
		t.Fatalf("ParseMongoDBLogReaderWithCS(legacy): %v", err)
	}
	if legacyQP.TotalSampledOps != 0 {
		t.Errorf("legacy $changeStream polluted TotalSampledOps=%d, want 0", legacyQP.TotalSampledOps)
	}
	if legacyCS == nil || !legacyCS.Detected || !legacyCS.UsesUpdateLookup || !legacyCS.UsesDefaultMode || legacyCS.NamespacesObserved != 2 {
		t.Errorf("legacy plain-text ChangeStreamUsage = %+v, want Detected=true updateLookup+default across 2 namespaces", legacyCS)
	}

	// Collector-only legacy & JSON logs must NOT set Detected=true.
	selfOnly := strings.Join([]string{
		`{"c":"COMMAND","attr":{"ns":"shop.orders","appName":"mongo-gather-readonly","command":{"aggregate":"orders","pipeline":[{"$changeStream":{"fullDocument":"updateLookup"}}]}}}`,
		`2026-11-26T12:00:00.000+0000 I COMMAND  [conn1] command app.orders appName: "mongo-gather-readonly" command: aggregate { aggregate: "orders", pipeline: [ { $changeStream: { fullDocument: "updateLookup" } } ] } 15ms`,
	}, "\n")
	_, csSelf, err := ParseMongoDBLogReaderWithCS(strings.NewReader(selfOnly), anonymize.New(false, ""))
	if err != nil {
		t.Fatalf("ParseMongoDBLogReaderWithCS(selfOnly): %v", err)
	}
	if csSelf != nil {
		t.Errorf("expected nil ChangeStreamUsage for collector-only op, got %+v", csSelf)
	}

	// MongoDB 8.0 $currentOp idleCursor documents omit appName and clientMetadata; ensure
	// mongo-gather's embedded probe comment still self-excludes idle cursors.
	idleCursorDoc := map[string]any{
		"type": "idleCursor",
		"ns":   "admin.$cmd.aggregate",
		"cursor": map[string]any{
			"originatingCommand": map[string]any{
				"aggregate": 1,
				"comment":   mongoclient.ProbeBurstComment,
				"pipeline": []any{
					map[string]any{"$changeStream": map[string]any{"allChangesForCluster": true}},
				},
			},
		},
	}
	if !isCollectorClientOp(idleCursorDoc) {
		t.Errorf("expected isCollectorClientOp=true for idleCursor with mongo-gather comment")
	}
}

func TestParseMongoDBLogReader_LegacyPlainTextLogs(t *testing.T) {
	legacyLog := strings.Join([]string{
		`2020-05-12T10:11:12.345+0000 I COMMAND  [conn12] command shop.orders appName: "web" command: find { find: "orders", filter: { status: "open" } } planSummary: IXSCAN { status: 1 } keysExamined:50 docsExamined:50 cursorExhausted:1 numYields:0 nreturned:50 12ms`,
		`2018-01-01T00:00:00.000+0000 I QUERY    [conn5] query shop.users query: { _id: ObjectId('507f1f77bcf86cd799439011') } planSummary: IDHACK nscanned:1 nscannedObjects:1 nreturned:1 2ms`,
		`2020-05-12T10:11:13.000+0000 I WRITE    [conn8] update shop.orders command: { q: { status: "open" }, u: { $unset: { tmp: "" } }, multi: false } planSummary: IXSCAN { status: 1 } keysExamined:5 docsExamined:5 nMatched:5 nModified:4 3ms`,
		`2020-05-12T10:11:14.000+0000 I WRITE    [conn9] remove shop.sessions command: { q: { expired: true }, limit: 0 } planSummary: COLLSCAN keysExamined:0 docsExamined:100 ndeleted:10 4ms`,
	}, "\n")

	prof, err := ParseMongoDBLogReader(strings.NewReader(legacyLog), anonymize.New(false, ""))
	if err != nil {
		t.Fatalf("ParseMongoDBLogReader failed: %v", err)
	}
	if prof.TotalSampledOps != 4 {
		t.Errorf("TotalSampledOps = %d, want 4", prof.TotalSampledOps)
	}
	if prof.IXScanCount != 1 || prof.AvgIXScanKeysExamined != 50 {
		t.Errorf("IXScan = %d (avgKeys=%v), want 1 (50)", prof.IXScanCount, prof.AvgIXScanKeysExamined)
	}
	if prof.PointLookupCount != 1 {
		t.Errorf("PointLookupCount = %d, want 1", prof.PointLookupCount)
	}
	if prof.DMLNonIDFilterCount != 2 || prof.DMLUpdateSampled != 1 || prof.DMLDeleteSampled != 1 || prof.DMLUpdateShrinkOps != 1 {
		t.Errorf("legacy DML mismatch: %+v", prof)
	}
}
