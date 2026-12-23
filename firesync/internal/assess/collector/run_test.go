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
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/mongoclient"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

func TestAtlasSharedTierPermissionDeniedDegradation(t *testing.T) {
	permErr := errors.New("Unauthorized: not authorized on admin to execute command")
	fc := &fakeMongoClient{
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			switch cmd[0].Key {
			case "hello", "isMaster", "serverStatus", "top", "listCollections", "collStats":
				return nil, permErr
			default:
				return nil, permErr
			}
		},
		listCollsFn: func(db string) ([]string, error) {
			return []string{"products"}, nil
		},
		estCountFn: func(db, coll string) (int64, error) {
			return 250, nil
		},
		listIndexesFn: func(db, coll string) ([][]byte, error) {
			return [][]byte{
				mustBSON(t, bson.D{{Key: "name", Value: "_id_"}, {Key: "key", Value: bson.D{{Key: "_id", Value: 1}}}}),
				mustBSON(t, bson.D{{Key: "name", Value: "sku_1"}, {Key: "key", Value: bson.D{{Key: "sku", Value: 1}}}}),
			}, nil
		},
		aggregateFn: func(db, coll string, pipeline [][]mongoclient.KV) ([][]byte, error) {
			stage := pipeline[0][0].Key
			if stage == "$sample" {
				return [][]byte{mustBSON(t, bson.D{{Key: "_id", Value: "p1"}, {Key: "sku", Value: "A1"}})}, nil
			}
			return nil, permErr
		},
		findFn: func(db, coll, sortField string, sortDesc bool, limit int64) ([][]byte, error) {
			return nil, permErr
		},
		watchClusterFn:    func(func([]byte) bool) error { return permErr },
		watchCollectionFn: func(string, string, func([]byte) bool) error { return permErr },
	}

	red := anonymize.New(false, "")
	meta, nodes, topoWarns := DiscoverTopology(context.Background(), "mongodb+srv://ro@cluster0.mongodb.net/", fc)
	if !meta.IsAtlas || len(nodes) != 0 || len(topoWarns) == 0 {
		t.Fatalf("expected Atlas shared topology degradation warning, got meta=%+v nodes=%v warns=%v", meta, nodes, topoWarns)
	}

	colls, rawMap, rawKeys, collWarns := collectCollections(context.Background(), fc, []string{"app"}, Options{
		SampleDocsPerColl: 10,
		MaxSampleTime:     2 * time.Second,
	}, red)
	if len(colls) != 1 || colls[0].DocumentCount != 250 || colls[0].SampledDocs != 1 || len(colls[0].Indexes) != 2 {
		t.Fatalf("expected degraded storage + sample capture to succeed, got %+v", colls)
	}
	if len(collWarns) == 0 {
		t.Errorf("expected warning when $collStats/collStats is denied")
	}

	if _, serr := sampleServerStatus(context.Background(), fc, "n0", "uri-endpoint"); serr == nil {
		t.Errorf("expected serverStatus error on Atlas shared tier")
	}
	topStats := sampleTopStats(context.Background(), map[string]mongoclient.Client{"n0": fc}, red)
	if len(topStats) != 0 {
		t.Errorf("expected empty topStats when denied, got %+v", topStats)
	}
	prof := readSystemProfileAcrossDBs(context.Background(), fc, []string{"app"}, 100, time.Time{}, red)
	if prof.TotalSampledOps != 0 {
		t.Errorf("expected 0 profile ops when denied, got %d", prof.TotalSampledOps)
	}
	burst, bwarn := runChangeStreamBurst(context.Background(), fc, colls, rawMap, rawKeys, 2*time.Second, 10, false, red)
	if burst != nil || bwarn == "" {
		t.Errorf("expected Change Stream skip warning when denied, got burst=%+v warn=%q", burst, bwarn)
	}
}
func TestRun_EndToEndAnonymizedCheckpointAndWarnings(t *testing.T) {
	topCalls := 0
	fc := &fakeMongoClient{
		listDBsFn: func() ([]string, error) { return []string{"secret_payments"}, nil },
		runCommandFn: func(db string, cmd []mongoclient.KV) ([]byte, error) {
			switch cmd[0].Key {
			case "buildInfo":
				return mustBSON(t, bson.D{{Key: "version", Value: "8.0.4"}}), nil
			case "hello":
				return mustBSON(t, bson.D{
					{Key: "setName", Value: "rs-secret-prod"},
					{Key: "me", Value: "secret-host-0.internal:27017"},
					{Key: "isWritablePrimary", Value: true},
				}), nil
			case "listCollections":
				return mustBSON(t, bson.D{{Key: "cursor", Value: bson.D{
					{Key: "id", Value: int64(0)},
					{Key: "firstBatch", Value: bson.A{
						bson.D{{Key: "name", Value: "secret_invoices"}, {Key: "type", Value: "collection"}},
					}},
				}}}), nil
			case "serverStatus":
				return mustBSON(t, bson.D{
					{Key: "uptime", Value: int64(500)},
					{Key: "opcounters", Value: bson.D{{Key: "query", Value: int64(100)}, {Key: "insert", Value: int64(10)}}},
				}), nil
			case "top":
				topCalls++
				rd := int64(10)
				if topCalls > 1 {
					rd = 60
				}
				return mustBSON(t, bson.D{{Key: "totals", Value: bson.D{
					{Key: "note", Value: "all times in microseconds"},
					{Key: "secret_payments.secret_invoices", Value: bson.D{
						{Key: "readLock", Value: bson.D{{Key: "count", Value: rd}}},
						{Key: "insert", Value: bson.D{{Key: "count", Value: rd / 2}}},
					}},
				}}}), nil
			default:
				return nil, errors.New("denied on secret_payments.secret_invoices via secret-host-0.internal:27017")
			}
		},
		aggregateFn: func(db, coll string, pipeline [][]mongoclient.KV) ([][]byte, error) {
			switch pipeline[0][0].Key {
			case "$collStats":
				return [][]byte{mustBSON(t, bson.D{{Key: "storageStats", Value: bson.D{
					{Key: "count", Value: int64(100)},
					{Key: "size", Value: int64(20000)},
				}}})}, nil
			case "$sample":
				return [][]byte{mustBSON(t, bson.D{{Key: "_id", Value: "inv1"}, {Key: "amt", Value: int32(42)}})}, nil
			default:
				return nil, errors.New("denied on secret_payments.secret_invoices")
			}
		},
		listIndexesFn: func(db, coll string) ([][]byte, error) {
			return [][]byte{mustBSON(t, bson.D{{Key: "name", Value: "_id_"}, {Key: "key", Value: bson.D{{Key: "_id", Value: 1}}}})}, nil
		},
	}

	restoreDriver := mongoclient.SnapshotDriver()
	t.Cleanup(restoreDriver)
	origInfo := mongoclient.CurrentDriverInfo()
	mongoclient.RegisterDriver(
		func(ctx context.Context, opts mongoclient.ConnectOptions) (mongoclient.Client, error) {
			return fc, nil
		},
		func() mongoclient.DriverInfo { return origInfo },
	)

	dir := t.TempDir()
	cpPath := filepath.Join(dir, "capture.jsonl")
	outPath := filepath.Join(dir, "capture.json")

	cap, err := Run(t.Context(), Options{
		URI:                    "mongodb://user:pass@secret-host-0.internal:27017/secret_payments",
		AllowInsecureTransport: true,
		Duration:               0,
		EnableChangeStreams:    false,
		AnonymizeNames:         true,
		CheckpointPath:         cpPath,
		OutputPath:             outPath,
	})
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	rawJSON, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatalf("ReadFile(%q) error = %v", outPath, err)
	}
	s := string(rawJSON)
	for _, secret := range []string{"secret_payments", "secret_invoices", "rs-secret-prod", "secret-host-0.internal"} {
		if strings.Contains(s, secret) {
			t.Errorf("anonymized Run() output leaked %q:\n%s", secret, s)
		}
	}
	if !strings.HasPrefix(cap.Cluster.ReplicaSetName, "rs_") {
		t.Errorf("ReplicaSetName = %q, want redacted rs_*", cap.Cluster.ReplicaSetName)
	}
	foundSaltWarn := false
	for _, w := range cap.Warnings {
		if strings.Contains(w, "--anonymize-salt") {
			foundSaltWarn = true
		}
	}
	if !foundSaltWarn {
		t.Errorf("expected random-salt warning when --anonymize-salt is omitted, got: %v", cap.Warnings)
	}
	rawCP, err := os.ReadFile(cpPath)
	if err != nil {
		t.Fatalf("ReadFile(%q) error = %v", cpPath, err)
	}
	cpStr := string(rawCP)
	if !strings.Contains(cpStr, `"record_type":"collection"`) || !strings.Contains(cpStr, `"record_type":"warnings"`) {
		t.Errorf("checkpoint missing per-collection or warnings records:\n%s", cpStr)
	}
}

func TestWriteFileAtomic_PermissionsAndCleanup(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	target := filepath.Join(dir, "nested", "out.json")
	payload := []byte("{\"ok\":true}\n")
	if err := WriteFileAtomic(target, payload); err != nil {
		t.Fatalf("WriteFileAtomic: %v", err)
	}
	fi, err := os.Stat(target)
	if err != nil {
		t.Fatalf("os.Stat: %v", err)
	}
	if fi.Mode().Perm() != 0o600 {
		t.Errorf("mode = %o, want 0600", fi.Mode().Perm())
	}
	got, err := os.ReadFile(target)
	if err != nil {
		t.Fatalf("os.ReadFile: %v", err)
	}
	if string(got) != string(payload) {
		t.Errorf("content = %q, want %q", string(got), string(payload))
	}
	// Verify no leftover temp files remain in the target directory.
	entries, err := os.ReadDir(filepath.Dir(target))
	if err != nil {
		t.Fatalf("os.ReadDir: %v", err)
	}
	if len(entries) != 1 || entries[0].Name() != "out.json" {
		t.Errorf("unexpected leftover entries: %v", entries)
	}
}

func TestWarningSink_DedupAndSanitize(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	cap := &schema.WorkloadCapture{}
	red := anonymize.New(true, "warn-salt")
	tokens := map[string]string{"db-host.internal:27017": red.Node("db-host.internal:27017")}
	var checkpointed int
	sink := newWarningSink(&mu, cap, red, tokens, func(schema.CheckpointRecord) {
		checkpointed++
	})

	sink.add("serverStatus failed on db-host.internal:27017")
	sink.add("serverStatus failed on db-host.internal:27017")
	sink.add("serverStatus failed on db-host.internal:27017")
	sink.add("")

	if len(cap.Warnings) != 1 {
		t.Fatalf("len(Warnings) = %d, want 1 (%v)", len(cap.Warnings), cap.Warnings)
	}
	if checkpointed != 1 {
		t.Errorf("checkpointed = %d, want 1 (only first occurrence checkpointed)", checkpointed)
	}
	if strings.Contains(cap.Warnings[0], "db-host.internal") || !strings.Contains(cap.Warnings[0], "(repeated 3x)") {
		t.Errorf("warning = %q, want sanitized with (repeated 3x)", cap.Warnings[0])
	}
}
