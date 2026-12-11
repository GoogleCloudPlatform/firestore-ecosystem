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

// Package simulate generates realistic synthetic MongoDB WorkloadCapture JSON files
// for dry-run validation and demonstration without connecting to a live cluster.
package simulate

import (
	"fmt"
	"math/rand"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/gather/inspector"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/gather/schema"
)

// BuildSyntheticCapture creates a realistic multi-collection e-commerce + catalog + telemetry
// WorkloadCapture covering nested subdocuments, empty arrays, multikey indexes, text search,
// 2dsphere geo indexes, TTL, shrinking updates, no-op updates, and skewed hot/cold collections.
func BuildSyntheticCapture(toolVersion string, durationHours float64) *schema.WorkloadCapture {
	if durationHours <= 0 {
		durationHours = 24
	}
	rng := rand.New(rand.NewSource(20261119))
	now := time.Now().UTC().Truncate(time.Second)
	start := now.Add(-time.Duration(durationHours * float64(time.Hour)))

	type synthColl struct {
		db                  string
		name                string
		docCount            int64
		readOps             int64
		writeOps            int64
		hasPreAndPostImages bool
		indexes             []schema.IndexCapture
		rawFields           map[string][]string
		updFreq             map[string]float64
		buildDocFn          func(i int) bson.D
	}

	ttlSec := int64(30 * 86400)
	collsSpec := []synthColl{
		{
			db:                  "commerce",
			name:                "orders",
			docCount:            25_000_000,
			readOps:             620_000,
			writeOps:            185_000,
			hasPreAndPostImages: true,
			indexes: []schema.IndexCapture{
				{Name: "_id_", KeyFields: []string{"_id"}, KeyFieldUTF8Lens: []int{3}, KeyTypes: []string{"asc"}, AccessOps: 9_000_000, MongoStorageBytes: 650 * 1024 * 1024},
				{Name: "customer_created_idx", KeyFields: []string{"customer_id", "created_at"}, KeyFieldUTF8Lens: []int{11, 10}, KeyTypes: []string{"asc", "desc"}, AccessOps: 4_500_000, MongoStorageBytes: 1_400 * 1024 * 1024},
				{Name: "tags_multikey_idx", KeyFields: []string{"tags"}, KeyFieldUTF8Lens: []int{4}, KeyTypes: []string{"asc"}, AccessOps: 950_000, MongoStorageBytes: 2_800 * 1024 * 1024},
				{Name: "status_idx", KeyFields: []string{"status"}, KeyFieldUTF8Lens: []int{6}, KeyTypes: []string{"asc"}, AccessOps: 1_200_000, MongoStorageBytes: 750 * 1024 * 1024},
				{Name: "unused_legacy_idx", KeyFields: []string{"legacy_ref"}, KeyFieldUTF8Lens: []int{10}, KeyTypes: []string{"asc"}, AccessOps: 0, MongoStorageBytes: 512 * 1024 * 1024},
			},
			rawFields: map[string][]string{
				"_id_":                 {"_id"},
				"customer_created_idx": {"customer_id", "created_at"},
				"tags_multikey_idx":    {"tags"},
				"status_idx":           {"status"},
				"unused_legacy_idx":    {"legacy_ref"},
			},
			updFreq: map[string]float64{
				"customer_created_idx": 0.05,
				"tags_multikey_idx":    0.35,
				"status_idx":           0.85,
				"unused_legacy_idx":    0.10,
			},
			buildDocFn: func(i int) bson.D {
				tagCount := 3 + rng.Intn(5)
				tags := make(bson.A, tagCount)
				for t := 0; t < tagCount; t++ {
					tags[t] = fmt.Sprintf("tag_%02d_cat_%d", t, rng.Intn(50))
				}
				var notes bson.A // empty array on half of docs
				if i%2 == 1 {
					notes = bson.A{"priority-ship"}
				}
				return bson.D{
					{Key: "_id", Value: bson.NewObjectID()},
					{Key: "customer_id", Value: fmt.Sprintf("cust_%08d", i)},
					{Key: "status", Value: "processing"},
					{Key: "created_at", Value: bson.NewDateTimeFromTime(now)},
					{Key: "legacy_ref", Value: fmt.Sprintf("leg_%06d", i)},
					{Key: "total_cents", Value: int32(14999 + i%5000)},
					{Key: "tags", Value: tags},
					{Key: "notes", Value: notes},
					{Key: "shipping", Value: bson.D{
						{Key: "city", Value: "Seattle"},
						{Key: "postal", Value: "98109"},
						{Key: "meta", Value: bson.D{
							{Key: "carrier", Value: "express"},
							{Key: "tier", Value: "overnight"},
						}},
					}},
					{Key: "billing", Value: bson.D{
						{Key: "currency", Value: "USD"},
						{Key: "tax_region", Value: "US-WA"},
					}},
					{Key: "audit_flags", Value: bson.D{}}, // empty embedded object
				}
			},
		},
		{
			db:       "commerce",
			name:     "catalog_items",
			docCount: 3_500_000,
			readOps:  310_000,
			writeOps: 28_000,
			indexes: []schema.IndexCapture{
				{Name: "_id_", KeyFields: []string{"_id"}, KeyFieldUTF8Lens: []int{3}, KeyTypes: []string{"asc"}, AccessOps: 2_100_000, MongoStorageBytes: 120 * 1024 * 1024},
				{Name: "title_desc_text", KeyFields: []string{"title", "description"}, KeyFieldUTF8Lens: []int{5, 11}, KeyTypes: []string{"text", "text"}, AccessOps: 1_800_000, MongoStorageBytes: 1_900 * 1024 * 1024},
				{Name: "store_loc_2dsphere", KeyFields: []string{"location"}, KeyFieldUTF8Lens: []int{8}, KeyTypes: []string{"2dsphere"}, AccessOps: 640_000, MongoStorageBytes: 420 * 1024 * 1024},
			},
			rawFields: map[string][]string{
				"_id_":               {"_id"},
				"title_desc_text":    {"title", "description"},
				"store_loc_2dsphere": {"location"},
			},
			updFreq: map[string]float64{
				"title_desc_text":    0.20,
				"store_loc_2dsphere": 0.05,
			},
			buildDocFn: func(i int) bson.D {
				return bson.D{
					{Key: "_id", Value: fmt.Sprintf("sku_%010d", i)},
					{Key: "title", Value: fmt.Sprintf("Wireless Noise Cancelling Studio Headphones Model %d", i)},
					{Key: "description", Value: "High-fidelity acoustic drivers with adaptive noise cancellation, 40-hour battery life, multipoint Bluetooth connectivity, and breathable memory foam ear cushions."},
					{Key: "price_usd", Value: 299.99},
					{Key: "location", Value: bson.D{
						{Key: "type", Value: "Point"},
						{Key: "coordinates", Value: bson.A{-122.3321, 47.6062}},
					}},
					{Key: "specs", Value: bson.D{
						{Key: "weight_g", Value: int32(254)},
						{Key: "warranty_months", Value: int32(24)},
					}},
				}
			},
		},
		{
			db:       "telemetry",
			name:     "session_events",
			docCount: 80_000_000,
			readOps:  70_000,
			writeOps: 490_000,
			indexes: []schema.IndexCapture{
				{Name: "_id_", KeyFields: []string{"_id"}, KeyFieldUTF8Lens: []int{3}, KeyTypes: []string{"asc"}, AccessOps: 1_000_000, MongoStorageBytes: 1_900 * 1024 * 1024},
				{Name: "expires_ttl_idx", KeyFields: []string{"expires_at"}, KeyFieldUTF8Lens: []int{10}, KeyTypes: []string{"asc"}, IsTTL: true, ExpireAfterSeconds: &ttlSec, AccessOps: 2_400_000, MongoStorageBytes: 1_800 * 1024 * 1024},
			},
			rawFields: map[string][]string{
				"_id_":            {"_id"},
				"expires_ttl_idx": {"expires_at"},
			},
			updFreq: map[string]float64{
				"expires_ttl_idx": 0.15,
			},
			buildDocFn: func(i int) bson.D {
				pad := make([]byte, 3200+(i%5)*600)
				for k := range pad {
					pad[k] = 'x'
				}
				return bson.D{
					{Key: "_id", Value: bson.NewObjectID()},
					{Key: "session_id", Value: fmt.Sprintf("sess_%012d", i)},
					{Key: "expires_at", Value: bson.NewDateTimeFromTime(now.Add(30 * 24 * time.Hour))},
					{Key: "payload", Value: string(pad)},
				}
			},
		},
	}

	var collections []schema.CollectionCapture
	for _, spec := range collsSpec {
		cc := schema.CollectionCapture{
			Database:              spec.db,
			Collection:            spec.name,
			CollectionType:        "collection",
			CollectionNameUTF8Len: len(spec.name),
			DocumentCount:         spec.docCount,
			HasPreAndPostImages:   spec.hasPreAndPostImages,
			ObservedReadOps:       spec.readOps,
			ObservedWriteOps:      spec.writeOps,
			BSONTypeCounts:        make(map[string]int),
			IDTypeCounts:          make(map[string]int),
			Indexes:               spec.indexes,
			IndexUpdateFreq:       spec.updFreq,
		}
		var sumRaw int64
		const sampleN = 60
		for i := 0; i < sampleN; i++ {
			raw, err := bson.Marshal(spec.buildDocFn(i))
			if err != nil {
				continue
			}
			rep := inspector.InspectRawDocument(raw)
			for _, idx := range spec.indexes {
				if len(idx.KeyFields) == 1 && idx.KeyFields[0] == "_id" {
					continue
				}
				rep.Sample.IndexSamples = append(rep.Sample.IndexSamples,
					inspector.InspectIndexOnDocument(raw, idx.Name, spec.rawFields[idx.Name], idx.KeyTypes, idx.Sparse))
			}
			cc.DocSamples = append(cc.DocSamples, rep.Sample)
			cc.SampledDocs++
			sumRaw += rep.Sample.RawBSONBytes
			if rep.Sample.RawBSONBytes > cc.MaxSampledBSONBytes {
				cc.MaxSampledBSONBytes = rep.Sample.RawBSONBytes
			}
			if rep.Sample.MaxNestingDepth > cc.MaxNestingDepth {
				cc.MaxNestingDepth = rep.Sample.MaxNestingDepth
			}
			if rep.MaxFieldNameBytes > cc.MaxFieldNameBytes {
				cc.MaxFieldNameBytes = rep.MaxFieldNameBytes
			}
			if rep.MaxFieldPathBytes > cc.MaxFieldPathBytes {
				cc.MaxFieldPathBytes = rep.MaxFieldPathBytes
			}
			if rep.MaxFieldValueBytes > cc.MaxFieldValueBytes {
				cc.MaxFieldValueBytes = rep.MaxFieldValueBytes
			}
			if rep.IDRawBytes > cc.MaxIDBytes {
				cc.MaxIDBytes = rep.IDRawBytes
			}
			cc.IDTypeCounts[rep.Sample.IDType]++
			for k, v := range rep.BSONTypeCounts {
				cc.BSONTypeCounts[k] += v
			}
		}
		if cc.SampledDocs > 0 {
			cc.AvgBSONBytes = float64(sumRaw) / float64(cc.SampledDocs)
			cc.LogicalBSONBytes = int64(cc.AvgBSONBytes * float64(cc.DocumentCount))
			cc.CompressedStorageBytes = int64(float64(cc.LogicalBSONBytes) * 0.42)
		}
		collections = append(collections, cc)
	}

	// Build 2-node replica set serverStatus snapshots spanning durationHours.
	scale := durationHours / 24.0
	snapshots := []schema.NodeCounterSnapshot{
		{
			Timestamp: start, NodeID: "rs0-primary:27017", Role: "primary", UptimeSeconds: 864000,
			OpInsert: 100_000, OpQuery: 500_000, OpUpdate: 200_000, OpDelete: 40_000, OpGetMore: 60_000, OpCommand: 1_200_000,
			DocInserted: 100_000, DocUpdated: 180_000, DocDeleted: 38_000, DocReturned: 1_500_000,
			KeysExamined: 3_000_000, DocsExamined: 1_600_000, TTLDeletedDocuments: 50_000, NetworkBytesOut: 2_000_000_000,
		},
		{
			Timestamp: now, NodeID: "rs0-primary:27017", Role: "primary", UptimeSeconds: 864000 + int64(durationHours*3600),
			OpInsert:            100_000 + int64(1_800_000*scale),
			OpQuery:             500_000 + int64(6_000_000*scale),
			OpUpdate:            200_000 + int64(2_400_000*scale),
			OpDelete:            40_000 + int64(300_000*scale),
			OpGetMore:           60_000 + int64(350_000*scale),
			OpCommand:           1_200_000 + int64(9_000_000*scale),
			DocInserted:         100_000 + int64(1_800_000*scale),
			DocUpdated:          180_000 + int64(2_100_000*scale),
			DocDeleted:          38_000 + int64(280_000*scale),
			DocReturned:         1_500_000 + int64(16_000_000*scale),
			KeysExamined:        3_000_000 + int64(34_000_000*scale),
			DocsExamined:        1_600_000 + int64(17_500_000*scale),
			TTLDeletedDocuments: 50_000 + int64(1_100_000*scale),
			NetworkBytesOut:     2_000_000_000 + int64(18_000_000_000*scale),
		},
		{
			Timestamp: start, NodeID: "rs0-secondary:27017", Role: "secondary", UptimeSeconds: 864000,
			OpQuery: 200_000, DocReturned: 600_000, KeysExamined: 1_200_000, DocsExamined: 650_000, NetworkBytesOut: 900_000_000,
		},
		{
			Timestamp: now, NodeID: "rs0-secondary:27017", Role: "secondary", UptimeSeconds: 864000 + int64(durationHours*3600),
			OpQuery:         200_000 + int64(4_000_000*scale),
			DocReturned:     600_000 + int64(11_000_000*scale),
			KeysExamined:    1_200_000 + int64(24_000_000*scale),
			DocsExamined:    650_000 + int64(12_000_000*scale),
			NetworkBytesOut: 900_000_000 + int64(12_000_000_000*scale),
		},
	}

	var qSamples []schema.QueryScanSample
	for i := 0; i < 420; i++ {
		qSamples = append(qSamples, schema.QueryScanSample{Namespace: "commerce.orders", PlanType: "point_lookup", KeysExamined: 1, DocsExamined: 1, DocsReturned: 1})
	}
	for i := 0; i < 340; i++ {
		keys := int64(12 + (i%5)*18)
		docs := int64(4 + (i % 6))
		qSamples = append(qSamples, schema.QueryScanSample{Namespace: "commerce.orders", PlanType: "ixscan", KeysExamined: keys, DocsExamined: docs, DocsReturned: docs})
	}
	for i := 0; i < 120; i++ {
		qSamples = append(qSamples, schema.QueryScanSample{Namespace: "commerce.catalog_items", PlanType: "text_search", KeysExamined: 45, DocsExamined: 15, DocsReturned: 10, TextTerms: 3, TextScored: i%2 == 0})
	}
	for i := 0; i < 60; i++ {
		qSamples = append(qSamples, schema.QueryScanSample{Namespace: "commerce.catalog_items", PlanType: "geo_search", KeysExamined: 30, DocsExamined: 12, DocsReturned: 8})
	}
	for i := 0; i < 50; i++ {
		qSamples = append(qSamples, schema.QueryScanSample{Namespace: "commerce.orders", PlanType: "count_only", KeysExamined: 450, DocsExamined: 0, DocsReturned: 1})
	}
	for i := 0; i < 10; i++ {
		qSamples = append(qSamples, schema.QueryScanSample{Namespace: "telemetry.session_events", PlanType: "collscan", KeysExamined: 0, DocsExamined: 1200, DocsReturned: 25})
	}

	return &schema.WorkloadCapture{
		SchemaVersion: schema.CurrentSchemaVersion,
		ToolVersion:   toolVersion,
		GeneratedAt:   now,
		Label:         "synthetic_demo",
		Anonymized:    false,
		Cluster: schema.ClusterMetadata{
			TopologyType:       "replicaset",
			MongoDBVersion:     "8.0.4",
			IsAtlas:            true,
			ReplicaSetName:     "atlas-demo-shard-0",
			NodeCount:          2,
			NodesDiscovered:    []string{"rs0-primary:27017", "rs0-secondary:27017"},
			DatabasesScanned:   []string{"commerce", "telemetry"},
			OplogWindowSeconds: 86400,
		},
		Collections: collections,
		Snapshots:   snapshots,
		QueryProfile: schema.QueryProfileCapture{
			Source:                "system.profile",
			TotalSampledOps:       1400,
			PointLookupCount:      420,
			IXScanCount:           340,
			CollScanCount:         10,
			CountOnlyCount:        50,
			TextSearchCount:       120,
			GeoSearchCount:        60,
			AvgIXScanKeysExamined: 48,
			AvgIXScanDocsExamined: 6.5,
			AvgCollScanDocs:       1200,
			AvgCountKeysExamined:  450,
			AvgTextSearchKeys:     45,
			AvgTextSearchDocs:     15,
			AvgTextSearchTerms:    3.0,
			TextScoredFraction:    0.50,
			AvgGeoSearchKeys:      30,
			AvgGeoSearchDocs:      12,
			DMLTotalSampled:       400,
			DMLNonIDFilterCount:   90,
			AvgDMLNonIDKeys:       8,
			AvgDMLNonIDDocs:       2,
			DMLUpdateSampled:      320,
			DMLUpdateMatchedNoOp:  38,
			DMLUpdateUnmatched:    14,
			DMLUpdateShrinkOps:    48,
			DMLDeleteSampled:      80,
			DMLDeleteNoOp:         8,
			QuerySamples:          qSamples,
			OperatorsSeen: map[string]int{
				"$eq": 400, "$in": 210, "$text": 120, "$near": 60, "$set": 280, "$unset": 48, "$meta": 60,
			},
			CommandsSeen: map[string]int{
				"find": 850, "aggregate": 100, "count": 50, "update": 320, "delete": 80,
			},
			CollScanNamespaces: []string{"telemetry.session_events"},
			ReadOpsByColl: map[string]int{
				"commerce.orders": 810, "commerce.catalog_items": 180, "telemetry.session_events": 10,
			},
			WriteOpsByColl: map[string]int{
				"commerce.orders": 180, "commerce.catalog_items": 20, "telemetry.session_events": 200,
			},
		},
		ChangeStreamBursts: []schema.ChangeStreamBurst{
			{
				StartedAt:                 now.Add(-5 * time.Minute),
				DurationSeconds:           30,
				TotalEvents:               1500,
				InsertEvents:              600,
				UpdateEvents:              780,
				ReplaceEvents:             40,
				DeleteEvents:              80,
				AvgDiffBytes:              140,
				ShrinkUpdateEvents:        110,
				AvgRemovedFieldsPerShrink: 2.5,
				TransactionEvents:         210,
				IndexHitsByCollIdx: map[string]int{
					"commerce.orders|customer_created_idx": 16,
					"commerce.orders|tags_multikey_idx":    112,
					"commerce.orders|status_idx":           272,
					"commerce.orders|unused_legacy_idx":    32,
				},
				InsertsByColl: map[string]int{"commerce.orders": 140, "commerce.catalog_items": 10, "telemetry.session_events": 450},
				UpdatesByColl: map[string]int{"commerce.orders": 320, "commerce.catalog_items": 40, "telemetry.session_events": 420},
				DeletesByColl: map[string]int{"commerce.orders": 20, "telemetry.session_events": 60},
			},
		},
		ChangeStreamUsage: &schema.ChangeStreamUsageCapture{
			Detected:                    true,
			MaxConcurrentConsumers:      2,
			UsesDefaultMode:             true,
			UsesHistoricalPrePostImages: true,
			NamespacesObserved:          1,
			DetectionSources:            []string{"currentOp", "listCollections"},
		},
	}
}
