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
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/mongoclient"
)

func TestCollector_CheckCompatibilityFlagOffInvarianceAndFlagOnSignals(t *testing.T) {
	t.Parallel()

	listCollsResp := mustBSON(t, bson.D{
		{Key: "cursor", Value: bson.D{
			{Key: "id", Value: int64(0)},
			{Key: "firstBatch", Value: bson.A{
				bson.D{
					{Key: "name", Value: "orders"},
					{Key: "type", Value: "collection"},
					{Key: "options", Value: bson.D{
						{Key: "validator", Value: bson.D{{Key: "$jsonSchema", Value: bson.D{{Key: "bsonType", Value: "object"}}}}},
						{Key: "collation", Value: bson.D{{Key: "locale", Value: "en"}, {Key: "strength", Value: 3}}},
						{Key: "clusteredIndex", Value: bson.D{{Key: "key", Value: bson.D{{Key: "_id", Value: 1}}}, {Key: "unique", Value: true}}},
					}},
				},
			}},
		}},
	})
	idxDoc := mustBSON(t, bson.D{
		{Key: "name", Value: "email_en"},
		{Key: "key", Value: bson.D{{Key: "email", Value: 1}}},
		{Key: "collation", Value: bson.D{{Key: "locale", Value: "en"}, {Key: "strength", Value: 3}}},
		{Key: "storageEngine", Value: bson.D{{Key: "wiredTiger", Value: bson.D{}}}},
		{Key: "dropDups", Value: true},
	})
	sampleDoc := mustBSON(t, bson.D{
		{Key: "_id", Value: bson.NewObjectID()},
		{Key: "ref", Value: bson.D{{Key: "$ref", Value: "users"}, {Key: "$id", Value: "u1"}}},
		{Key: "__fs_reserved__", Value: "x"},
		{Key: "re", Value: bson.Regex{Pattern: "abc", Options: "il"}},
	})

	newFake := func() *fakeMongoClient {
		return &fakeMongoClient{
			listDBsFn: func() ([]string, error) { return []string{"app"}, nil },
			runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
				if len(cmd) > 0 && cmd[0].Key == "listCollections" {
					return listCollsResp, nil
				}
				return nil, nil
			},
			listIndexesFn: func(db, coll string) ([][]byte, error) {
				return [][]byte{idxDoc}, nil
			},
			aggregateFn: func(db, coll string, pipe [][]mongoclient.KV) ([][]byte, error) {
				if len(pipe) > 0 && len(pipe[0]) > 0 {
					switch pipe[0][0].Key {
					case "$collStats":
						return [][]byte{mustBSON(t, bson.D{
							{Key: "storageStats", Value: bson.D{
								{Key: "count", Value: int64(1)},
								{Key: "size", Value: int64(256)},
								{Key: "storageSize", Value: int64(4096)},
								{Key: "avgObjSize", Value: float64(256)},
							}},
						})}, nil
					case "$sample":
						return [][]byte{sampleDoc}, nil
					case "$indexStats":
						return [][]byte{mustBSON(t, bson.D{
							{Key: "name", Value: "email_en"},
							{Key: "accesses", Value: bson.D{{Key: "ops", Value: int64(7)}}},
						})}, nil
					}
				}
				return nil, nil
			},
		}
	}

	offColls, _, _, _ := collectCollectionsWithNodes(
		context.Background(), newFake(), nil, true, "standalone", []string{"app"},
		Options{SampleDocsPerColl: 10, MaxSampleTime: 5_000_000_000, CheckCompatibility: false}, nil,
	)
	if len(offColls) != 1 {
		t.Fatalf("offColls len = %d, want 1", len(offColls))
	}
	offC := offColls[0]
	if offC.HasValidator || offC.HasCollation || offC.IsClustered ||
		offC.DBRefHits != 0 || offC.ReservedFieldNameHits != 0 || offC.InvalidRegexOptionHits != 0 {
		t.Errorf("flag-off populated compatibility collection fields: %+v", offC)
	}
	if len(offC.Indexes) != 1 || offC.Indexes[0].HasCollation || offC.Indexes[0].HasStorageEngine || offC.Indexes[0].HasDropDups {
		t.Errorf("flag-off populated compatibility index fields: %+v", offC.Indexes)
	}
	// Verify JSON serialization omits every compatibility-only key when flag is off.
	rawOff, _ := json.Marshal(offC)
	for _, forbidden := range []string{"has_validator", "has_collation", "is_clustered", "dbref_hits", "reserved_field_name_hits", "has_storage_engine", "has_drop_dups"} {
		if strings.Contains(string(rawOff), forbidden) {
			t.Errorf("flag-off JSON emitted %q: %s", forbidden, string(rawOff))
		}
	}

	onColls, _, _, _ := collectCollectionsWithNodes(
		context.Background(), newFake(), nil, true, "standalone", []string{"app"},
		Options{SampleDocsPerColl: 10, MaxSampleTime: 5_000_000_000, CheckCompatibility: true}, nil,
	)
	if len(onColls) != 1 {
		t.Fatalf("onColls len = %d, want 1", len(onColls))
	}
	onC := onColls[0]
	if !onC.HasValidator || !onC.HasCollation || !onC.IsClustered {
		t.Errorf("flag-on missed collection options: validator=%v collation=%v clustered=%v", onC.HasValidator, onC.HasCollation, onC.IsClustered)
	}
	if onC.DBRefHits != 1 || onC.ReservedFieldNameHits != 1 || onC.InvalidRegexOptionHits != 1 {
		t.Errorf("flag-on missed doc compat hits: dbref=%d reserved=%d regex=%d", onC.DBRefHits, onC.ReservedFieldNameHits, onC.InvalidRegexOptionHits)
	}
	if len(onC.Indexes) != 1 || !onC.Indexes[0].HasCollation || !onC.Indexes[0].HasStorageEngine || !onC.Indexes[0].HasDropDups {
		t.Errorf("flag-on missed index compat options: %+v", onC.Indexes)
	}
}

func TestLogParser_CheckCompatibilityCommandsAndOptionsGated(t *testing.T) {
	t.Parallel()

	logLines := strings.Join([]string{
		`{"t":{"$date":"2026-12-15T00:00:00Z"},"c":"COMMAND","msg":"Slow query","attr":{"ns":"app.orders","command":{"find":"orders","filter":{"status":"open"},"collation":{"locale":"en","strength":2},"let":{"x":1},"tailable":true,"allowDiskUsage":false},"planSummary":"IXSCAN { status: 1 }","keysExamined":2,"docsExamined":2,"nreturned":2}}`,
		`{"t":{"$date":"2026-12-15T00:00:01Z"},"c":"COMMAND","msg":"Slow query","attr":{"ns":"app.$cmd","command":{"convertToCapped":"orders","size":1048576},"planSummary":"COLLSCAN"}}`,
		`{"t":{"$date":"2026-12-15T00:00:02Z"},"c":"COMMAND","msg":"Slow query","attr":{"ns":"admin.$cmd","command":{"renameCollection":"app.old","to":"app.new"}}}`,
		`{"t":{"$date":"2026-12-15T00:00:03Z"},"c":"COMMAND","msg":"Slow query","attr":{"ns":"app.orders","command":{"update":"orders","updates":[{"q":{"_id":1},"u":{"$set":{"a":1}},"collation":{"locale":"fr"}}]},"planSummary":"IDHACK","nMatched":1,"nModified":1}}`,
	}, "\n") + "\n"

	offQP, _, err := ParseMongoDBLogReaderWithOptions(strings.NewReader(logLines), nil, false)
	if err != nil {
		t.Fatalf("flag-off parse error: %v", err)
	}
	if len(offQP.CommandOptionsSeen) != 0 {
		t.Errorf("flag-off populated CommandOptionsSeen: %v", offQP.CommandOptionsSeen)
	}
	if offQP.CommandsSeen["convertToCapped"] != 0 || offQP.CommandsSeen["renameCollection"] != 0 {
		t.Errorf("flag-off recorded compat-only commands: %v", offQP.CommandsSeen)
	}

	onQP, _, err := ParseMongoDBLogReaderWithOptions(strings.NewReader(logLines), nil, true)
	if err != nil {
		t.Fatalf("flag-on parse error: %v", err)
	}
	if onQP.CommandsSeen["convertToCapped"] != 1 || onQP.CommandsSeen["renameCollection"] != 1 {
		t.Errorf("flag-on missed compat commands: %v", onQP.CommandsSeen)
	}
	for _, wantOpt := range []string{"find.collation", "find.let", "find.tailable", "update.collation"} {
		if onQP.CommandOptionsSeen[wantOpt] != 1 {
			t.Errorf("CommandOptionsSeen[%q] = %d, want 1 (all=%v)", wantOpt, onQP.CommandOptionsSeen[wantOpt], onQP.CommandOptionsSeen)
		}
	}
	if onQP.CommandOptionsSeen["find.allowDiskUsage"] != 0 {
		t.Errorf("false boolean option allowDiskUsage should not be recorded, got %v", onQP.CommandOptionsSeen)
	}
}

func TestCollector_EmptyValidatorStorageEngineAtlasSearchAndAnonymizedFlags(t *testing.T) {
	t.Parallel()

	listCollsResp := mustBSON(t, bson.D{
		{Key: "cursor", Value: bson.D{
			{Key: "id", Value: int64(0)},
			{Key: "firstBatch", Value: bson.A{
				bson.D{
					{Key: "name", Value: "cleared_validator"},
					{Key: "type", Value: "collection"},
					{Key: "options", Value: bson.D{
						{Key: "validator", Value: bson.D{}},      // empty {} after collMod clear
						{Key: "clusteredIndex", Value: bson.D{}}, // empty {}
					}},
				},
				bson.D{
					{Key: "name", Value: "__reserved_coll__"},
					{Key: "type", Value: "collection"},
				},
				bson.D{
					{Key: "name", Value: "uploads.files"},
					{Key: "type", Value: "collection"},
				},
			}},
		}},
	})
	emptySEIdx := mustBSON(t, bson.D{
		{Key: "name", Value: "status_1"},
		{Key: "key", Value: bson.D{{Key: "status", Value: 1}}},
		{Key: "storageEngine", Value: bson.D{}}, // empty {}
	})
	atlasSearchIdx := mustBSON(t, bson.D{
		{Key: "name", Value: "default"},
		{Key: "type", Value: "search"},
		{Key: "latestDefinition", Value: bson.D{
			{Key: "mappings", Value: bson.D{{Key: "dynamic", Value: true}}},
		}},
	})

	newFake := func() *fakeMongoClient {
		return &fakeMongoClient{
			listDBsFn: func() ([]string, error) { return []string{"app"}, nil },
			runCommandFn: func(_ string, cmd []mongoclient.KV) ([]byte, error) {
				if len(cmd) > 0 && cmd[0].Key == "listCollections" {
					return listCollsResp, nil
				}
				return nil, nil
			},
			listIndexesFn: func(_, coll string) ([][]byte, error) {
				if coll == "cleared_validator" {
					return [][]byte{emptySEIdx}, nil
				}
				return nil, nil
			},
			aggregateFn: func(_, coll string, pipe [][]mongoclient.KV) ([][]byte, error) {
				if len(pipe) > 0 && len(pipe[0]) > 0 {
					switch pipe[0][0].Key {
					case "$collStats":
						return [][]byte{mustBSON(t, bson.D{
							{Key: "storageStats", Value: bson.D{{Key: "count", Value: int64(1)}, {Key: "size", Value: int64(64)}, {Key: "storageSize", Value: int64(4096)}, {Key: "avgObjSize", Value: float64(64)}}},
						})}, nil
					case "$listSearchIndexes":
						if coll == "cleared_validator" {
							return [][]byte{atlasSearchIdx}, nil
						}
						return nil, nil
					}
				}
				return nil, nil
			},
		}
	}

	red := anonymize.New(true, "unit-test-salt")
	offColls, _, _, _ := collectCollectionsWithNodes(
		context.Background(), newFake(), nil, true, "standalone", []string{"app"},
		Options{SampleDocsPerColl: 0, CheckCompatibility: false, AnonymizeNames: true}, red,
	)
	for _, c := range offColls {
		if c.HasValidator || c.IsClustered || c.HasReservedName || c.IsGridFS {
			t.Errorf("flag-off populated compat collection flags: %+v", c)
		}
		for _, idx := range c.Indexes {
			if idx.HasStorageEngine || idx.IsAtlasSearch {
				t.Errorf("flag-off populated compat index flags: %+v", idx)
			}
		}
	}

	onColls, _, _, _ := collectCollectionsWithNodes(
		context.Background(), newFake(), nil, true, "standalone", []string{"app"},
		Options{SampleDocsPerColl: 0, CheckCompatibility: true, AnonymizeNames: true}, red,
	)
	if len(onColls) != 3 {
		t.Fatalf("len(onColls) = %d, want 3", len(onColls))
	}
	byColl := make(map[string]int, len(onColls))
	for i, c := range onColls {
		byColl[c.Collection] = i
	}
	cleared := onColls[byColl[red.Collection("cleared_validator")]]
	if cleared.HasValidator || cleared.IsClustered {
		t.Errorf("empty {} validator/clusteredIndex false-positived: validator=%v clustered=%v", cleared.HasValidator, cleared.IsClustered)
	}
	if len(cleared.Indexes) != 2 {
		t.Fatalf("expected 2 indexes (1 btree + 1 atlas search), got %+v", cleared.Indexes)
	}
	if cleared.Indexes[0].HasStorageEngine {
		t.Errorf("empty {} storageEngine false-positived on %+v", cleared.Indexes[0])
	}
	if !cleared.Indexes[1].IsAtlasSearch {
		t.Errorf("expected IsAtlasSearch=true on Atlas Search index, got %+v", cleared.Indexes[1])
	}
	reserved := onColls[byColl[red.Collection("__reserved_coll__")]]
	if !reserved.HasReservedName {
		t.Errorf("expected HasReservedName=true on anonymized __reserved_coll__, got %+v", reserved)
	}
	gridfs := onColls[byColl[red.Collection("uploads.files")]]
	if !gridfs.IsGridFS {
		t.Errorf("expected IsGridFS=true on anonymized uploads.files, got %+v", gridfs)
	}
}

func TestLogParser_CompatAdminCommandsWithNonEmptyTargetDBs(t *testing.T) {
	t.Parallel()

	logLines := strings.Join([]string{
		`{"t":{"$date":"2026-12-15T00:00:01Z"},"c":"COMMAND","msg":"Slow query","attr":{"ns":"admin.$cmd","command":{"renameCollection":"app.old","to":"app.new"}}}`,
		`{"t":{"$date":"2026-12-15T00:00:02Z"},"c":"COMMAND","msg":"Slow query","attr":{"ns":"admin.$cmd","command":{"renameCollection":"otherdb.old","to":"otherdb.new"}}}`,
		`{"t":{"$date":"2026-12-15T00:00:03Z"},"c":"COMMAND","msg":"Slow query","attr":{"ns":"admin.$cmd","command":{"createUser":"alice"}}}`,
		`{"t":{"$date":"2026-12-15T00:00:04Z"},"c":"COMMAND","msg":"Slow query","attr":{"ns":"admin.$cmd","command":{"serverStatus":1}}}`,
		`{"t":{"$date":"2026-12-15T00:00:05Z"},"c":"COMMAND","msg":"Slow query","attr":{"ns":"admin.$cmd","appName":"firesync-assess","command":{"serverStatus":1}}}`,
		`2026-12-15T00:00:06.000+0000 I COMMAND  [conn7] command admin.$cmd command: killOp { killOp: 1, op: 42 } numYields:0 reslen:37 protocol:op_msg 5ms`,
	}, "\n") + "\n"

	targetDBs := []string{"app"}

	offQP, _, err := parseMongoDBLogReaderWithOptionsForDBs(strings.NewReader(logLines), nil, targetDBs, false)
	if err != nil {
		t.Fatalf("flag-off parse error: %v", err)
	}
	for _, verb := range []string{"renameCollection", "createUser", "serverStatus", "killOp"} {
		if offQP.CommandsSeen[verb] != 0 {
			t.Errorf("flag-off recorded admin compat verb %q: %v", verb, offQP.CommandsSeen)
		}
	}

	onQP, _, err := parseMongoDBLogReaderWithOptionsForDBs(strings.NewReader(logLines), nil, targetDBs, true)
	if err != nil {
		t.Fatalf("flag-on parse error: %v", err)
	}
	if onQP.CommandsSeen["renameCollection"] != 1 {
		t.Errorf("renameCollection count = %d, want 1 (app.old included, otherdb.old excluded); all=%v", onQP.CommandsSeen["renameCollection"], onQP.CommandsSeen)
	}
	if onQP.CommandsSeen["createUser"] != 1 {
		t.Errorf("createUser count = %d, want 1; all=%v", onQP.CommandsSeen["createUser"], onQP.CommandsSeen)
	}
	if onQP.CommandsSeen["serverStatus"] != 1 {
		t.Errorf("serverStatus count = %d, want 1 (firesync-assess self-op excluded); all=%v", onQP.CommandsSeen["serverStatus"], onQP.CommandsSeen)
	}
	if onQP.CommandsSeen["killOp"] != 1 {
		t.Errorf("killOp (legacy text log) count = %d, want 1; all=%v", onQP.CommandsSeen["killOp"], onQP.CommandsSeen)
	}
}
