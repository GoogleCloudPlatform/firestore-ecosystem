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
	"io"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/gather/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/gather/mongoclient"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/gather/schema"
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
