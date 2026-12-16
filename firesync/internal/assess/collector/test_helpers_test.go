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
	"io"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/mongoclient"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

func parseIndexSpec(raw bson.Raw, idxOps, idxSizes map[string]int64, redactor *anonymize.Redactor) (schema.IndexCapture, []string) {
	prof, rawFields, _, _ := parseIndexSpecWithMeta(raw, idxOps, idxSizes, redactor)
	return prof, rawFields
}

func collectCollections(ctx context.Context, client mongoclient.Client, dbs []string, opts Options, redactor *anonymize.Redactor) ([]schema.CollectionCapture, map[string]string, map[string][]string, []string) {
	return collectCollectionsWithNodes(ctx, client, nil, true, "standalone", dbs, opts, redactor)
}

func enableSampledProfilerAcrossClients(ctx context.Context, clients []mongoclient.Client, dbs []string, sampleRate float64, redactor *anonymize.Redactor) ([]prevProfile, []string) {
	restoreList, warns, _ := enableSampledProfilers(ctx, clients, nil, dbs, sampleRate, "", redactor)
	return restoreList, warns
}

func detectPreExistingSlowProfiler(ctx context.Context, clients []mongoclient.Client, dbs []string) bool {
	slowOnly, _ := detectPreExistingProfilerState(ctx, clients, dbs)
	return slowOnly
}

func readSystemProfileAcrossClientsWithWatermark(ctx context.Context, clients []mongoclient.Client, dbs []string, limitPerDB int64, captureStart time.Time, captureStartByClient map[int]time.Time, watermarks map[string]*profileWatermark, acc *queryProfileAccumulator, redactor *anonymize.Redactor) {
	readSystemProfileAcrossClients(ctx, profileDrainConfig{
		clients:              clients,
		dbs:                  dbs,
		limitPerDB:           limitPerDB,
		captureStart:         captureStart,
		captureStartByClient: captureStartByClient,
		watermarks:           watermarks,
		acc:                  acc,
		redactor:             redactor,
	})
}

func readSystemProfileInto(ctx context.Context, clientIdx int, client mongoclient.Client, dbs []string, limitPerDB int64, captureStart time.Time, watermarks map[string]*profileWatermark, acc *queryProfileAccumulator, redactor *anonymize.Redactor) {
	readSystemProfileIntoClient(ctx, clientIdx, "", client, captureStart, profileDrainConfig{
		dbs:        dbs,
		limitPerDB: limitPerDB,
		watermarks: watermarks,
		acc:        acc,
		redactor:   redactor,
	})
}

func readSystemProfileAcrossDBs(ctx context.Context, client mongoclient.Client, dbs []string, limitPerDB int64, captureStart time.Time, redactor *anonymize.Redactor) schema.QueryProfileCapture {
	acc := newQueryProfileAccumulator("system.profile")
	readSystemProfileInto(ctx, 0, client, dbs, limitPerDB, captureStart, nil, acc, redactor)
	return acc.finalize()
}

func sampleCurrentOpAcrossClients(ctx context.Context, clients []mongoclient.Client, acc *queryProfileAccumulator, redactor *anonymize.Redactor) {
	sampleCurrentOpAcrossClientsForDBs(ctx, clients, nil, acc, redactor)
}

func sampleCurrentOpInto(ctx context.Context, client mongoclient.Client, acc *queryProfileAccumulator, redactor *anonymize.Redactor) {
	sampleCurrentOpIntoForDBs(ctx, client, nil, acc, redactor)
}

func applyPerCollectionActivity(colls []schema.CollectionCapture, topStart, topEnd map[topNodeKey]topCollCounts, nodeRoles map[string]string, latencyStart, latencyEnd map[topNodeKey]collLatencyCounts, qp schema.QueryProfileCapture, bursts []schema.ChangeStreamBurst) {
	applyPerCollectionActivityWithMode(colls, topStart, topEnd, nodeRoles, latencyStart, latencyEnd, qp, bursts, false)
}

func (a *queryProfileAccumulator) recordRead(redNS, planSummary string, cmd map[string]any, keysEx, docsEx, docsRet int64) {
	a.recordReadWithDocsKnown(redNS, planSummary, cmd, keysEx, docsEx, docsRet, docsEx > 0)
}

func parseMongoDBLogReaderForDBs(r io.Reader, redactor *anonymize.Redactor, targetDBs []string) (schema.QueryProfileCapture, error) {
	prof, _, err := parseMongoDBLogReaderWithCSForDBs(r, redactor, targetDBs)
	return prof, err
}

func selectProfileClients(nodeClients map[string]mongoclient.Client, nodeRoles map[string]string, fallback mongoclient.Client) []mongoclient.Client {
	clients, _ := selectProfileClientsWithIDs(nodeClients, nodeRoles, fallback)
	return clients
}

func ListCollectionsInfo(ctx context.Context, client mongoclient.Client, dbName string) ([]CollectionMeta, error) {
	metas, _, _, err := listCollectionsInfoWithFallback(ctx, client, dbName)
	return metas, err
}

func runChangeStreamBurst(ctx context.Context, client mongoclient.Client, profiles []schema.CollectionCapture, rawToRedactedNS map[string]string, rawKeyFieldsByNSIdx map[string][]string, burstDuration time.Duration, maxEvents int, watchFullDoc bool, redactor *anonymize.Redactor) (*schema.ChangeStreamBurst, string) {
	return runChangeStreamBurstFiltered(ctx, client, profiles, rawToRedactedNS, rawKeyFieldsByNSIdx, burstDuration, maxEvents, watchFullDoc, redactor, nil)
}

func runChangeStreamBurstFiltered(ctx context.Context, client mongoclient.Client, profiles []schema.CollectionCapture, rawToRedactedNS map[string]string, rawKeyFieldsByNSIdx map[string][]string, burstDuration time.Duration, maxEvents int, watchFullDoc bool, redactor *anonymize.Redactor, allowedDBs map[string]bool) (*schema.ChangeStreamBurst, string) {
	return runChangeStreamBurstWithConfig(ctx, burstProbeConfig{
		client:              client,
		profiles:            profiles,
		rawToRedactedNS:     rawToRedactedNS,
		rawKeyFieldsByNSIdx: rawKeyFieldsByNSIdx,
		burstDuration:       burstDuration,
		maxEvents:           maxEvents,
		watchFullDoc:        watchFullDoc,
		redactor:            redactor,
		allowedDBs:          allowedDBs,
	})
}

type fakeMongoClient struct {
	runCommandFn      func(db string, cmd []mongoclient.KV) ([]byte, error)
	listDBsFn         func() ([]string, error)
	listCollsFn       func(db string) ([]string, error)
	estCountFn        func(db, coll string) (int64, error)
	listIndexesFn     func(db, coll string) ([][]byte, error)
	aggregateFn       func(db, coll string, pipeline [][]mongoclient.KV) ([][]byte, error)
	findFn            func(db, coll, sortField string, sortDesc bool, limit int64) ([][]byte, error)
	findCtxFn         func(ctx context.Context, db, coll, sortField string, sortDesc bool, limit int64) ([][]byte, error)
	watchClusterFn    func(onEvent func(raw []byte) bool) error
	watchCollectionFn func(db, coll string, onEvent func(raw []byte) bool) error
}

func (f *fakeMongoClient) Ping(context.Context) error       { return nil }
func (f *fakeMongoClient) Disconnect(context.Context) error { return nil }
func (f *fakeMongoClient) ListDatabaseNames(context.Context) ([]string, error) {
	if f.listDBsFn != nil {
		return f.listDBsFn()
	}
	return nil, nil
}
func (f *fakeMongoClient) ListCollectionNames(_ context.Context, db string) ([]string, error) {
	if f.listCollsFn != nil {
		return f.listCollsFn(db)
	}
	return nil, nil
}
func (f *fakeMongoClient) EstimatedDocumentCount(_ context.Context, db, coll string) (int64, error) {
	if f.estCountFn != nil {
		return f.estCountFn(db, coll)
	}
	return 0, errors.New("not implemented")
}
func (f *fakeMongoClient) RunCommandRaw(_ context.Context, db string, cmd []mongoclient.KV) ([]byte, error) {
	if f.runCommandFn != nil {
		return f.runCommandFn(db, cmd)
	}
	return nil, errors.New("command not mocked")
}
func (f *fakeMongoClient) ListIndexesRaw(_ context.Context, db, coll string) ([][]byte, error) {
	if f.listIndexesFn != nil {
		return f.listIndexesFn(db, coll)
	}
	return nil, nil
}
func (f *fakeMongoClient) AggregateRaw(_ context.Context, db, coll string, pipeline [][]mongoclient.KV) ([][]byte, error) {
	if f.aggregateFn != nil {
		return f.aggregateFn(db, coll, pipeline)
	}
	return nil, errors.New("aggregate not mocked")
}
func (f *fakeMongoClient) FindRaw(ctx context.Context, db, coll, sortField string, sortDesc bool, limit int64) ([][]byte, error) {
	if f.findCtxFn != nil {
		return f.findCtxFn(ctx, db, coll, sortField, sortDesc, limit)
	}
	if f.findFn != nil {
		return f.findFn(db, coll, sortField, sortDesc, limit)
	}
	return nil, errors.New("find not mocked")
}
func (f *fakeMongoClient) WatchClusterRaw(_ context.Context, _ bool, _ time.Duration, _ int, onEvent func(raw []byte) bool) error {
	if f.watchClusterFn != nil {
		return f.watchClusterFn(onEvent)
	}
	return errors.New("cluster watch unsupported")
}
func (f *fakeMongoClient) WatchCollectionRaw(_ context.Context, db, coll string, _ bool, _ time.Duration, _ int, onEvent func(raw []byte) bool) error {
	if f.watchCollectionFn != nil {
		return f.watchCollectionFn(db, coll, onEvent)
	}
	return errors.New("collection watch unsupported")
}

func mustBSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := bson.Marshal(v)
	if err != nil {
		t.Fatalf("bson.Marshal: %v", err)
	}
	return b
}
