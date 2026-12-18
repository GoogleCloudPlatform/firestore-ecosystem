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

package recommend

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/hostenv"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
)

func assertValidFireSyncConfig(t *testing.T, cfg config.Config) {
	t.Helper()
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(&cfg); err != nil {
		t.Fatalf("marshal config: %v", err)
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "recommended.json")
	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	loaded, err := config.LoadConfig(path)
	if err != nil {
		t.Fatalf("config.LoadConfig rejected generated config: %v", err)
	}
	if len(loaded.DatabasePairs) == 0 {
		t.Fatal("loaded config has 0 databasePairs")
	}
}

func TestEvaluate_TinyDevVMAndSmallDB(t *testing.T) {
	t.Parallel()

	cap := &schema.WorkloadCapture{
		SchemaVersion: schema.CurrentSchemaVersion,
		Cluster: schema.ClusterMetadata{
			TopologyType:       "replicaset",
			MongoDBVersion:     "7.0.14",
			NodeCount:          3,
			DatabasesScanned:   []string{"shop"},
			OplogWindowSeconds: 48 * 3600,
		},
		Collections: []schema.CollectionCapture{
			{
				Database:            "shop",
				Collection:          "items",
				CollectionType:      "collection",
				DocumentCount:       5000,
				LogicalBSONBytes:    5 * 1024 * 1024,
				AvgBSONBytes:        1024,
				HasPreAndPostImages: true,
				Indexes: []schema.IndexCapture{
					{Name: "_id_", KeyFields: []string{"_id"}, KeyTypes: []string{"asc"}},
					{Name: "sku_1", KeyFields: []string{"sku"}, KeyTypes: []string{"asc"}},
				},
			},
		},
	}

	res := Evaluate(cap, Options{
		Host: hostenv.HostProfile{
			OS:          "linux",
			Arch:        "amd64",
			VCPUs:       2,
			MemoryBytes: 4 << 30,
			NOFILEHard:  65536,
			Source:      hostenv.SourceDetected,
		},
		SourceImpact: SourceImpactBalanced,
	})

	assertValidFireSyncConfig(t, res.Config)
	if res.Config.ParallelReadsEnabled {
		t.Error("expected parallelReadsEnabled=false for 5,000-doc collection")
	}
	if res.Config.FullDocumentMode != config.FullDocumentModeRequired {
		t.Errorf("fullDocumentMode = %q, want %q", res.Config.FullDocumentMode, config.FullDocumentModeRequired)
	}
	if res.Config.IndexConcurrency != 1 {
		t.Errorf("indexConcurrency = %d, want 1", res.Config.IndexConcurrency)
	}
	if !res.Config.DatabasePairs[0].Target.SyncAllIndexes {
		t.Error("expected syncAllIndexes=true for small DB with 100% supported non-unique index")
	}
	if res.ResourceBudget.EstimatedCDCStaticChanBytes > 50<<20 {
		t.Errorf("static CDC channels too large for 4 GiB VM: %d bytes", res.ResourceBudget.EstimatedCDCStaticChanBytes)
	}
}

func TestEvaluate_SmallVMWithHugeWorkload_PreventsOOMAndAdvisesLargerVM(t *testing.T) {
	t.Parallel()

	wps := 15000.0
	cap := &schema.WorkloadCapture{
		SchemaVersion: schema.CurrentSchemaVersion,
		Cluster: schema.ClusterMetadata{
			TopologyType:       "replicaset",
			MongoDBVersion:     "7.0.14",
			NodeCount:          3,
			DatabasesScanned:   []string{"prod"},
			OplogWindowSeconds: 72 * 3600,
		},
		Collections: []schema.CollectionCapture{
			{
				Database:         "prod",
				Collection:       "events",
				CollectionType:   "collection",
				DocumentCount:    200_000_000,
				LogicalBSONBytes: 400 << 30,
				AvgBSONBytes:     2048,
			},
		},
	}

	res := Evaluate(cap, Options{
		Host: hostenv.HostProfile{
			OS:          "linux",
			Arch:        "amd64",
			VCPUs:       4,
			MemoryBytes: 8 << 30,
			NOFILEHard:  65536,
			Source:      hostenv.SourceDetected,
		},
		ExpectedWriteQPS: &wps,
		SourceImpact:     SourceImpactBalanced,
	})

	assertValidFireSyncConfig(t, res.Config)
	if res.ResourceBudget.EstimatedCDCPeakBytes > res.ResourceBudget.UsableMemoryBytes {
		t.Errorf("CDC peak RAM (%d) exceeded usable VM budget (%d)", res.ResourceBudget.EstimatedCDCPeakBytes, res.ResourceBudget.UsableMemoryBytes)
	}
	if res.RecommendedVM.FitStatus != VMFitUndersized {
		t.Errorf("VM FitStatus = %q, want %q", res.RecommendedVM.FitStatus, VMFitUndersized)
	}
	if res.RecommendedVM.Tier != "xlarge" {
		t.Errorf("VM Tier = %q, want xlarge", res.RecommendedVM.Tier)
	}
	if res.Config.IncrementalWorkerCount >= 4096 {
		t.Errorf("incrementalWorkerCount=%d too large for 4-vCPU / 8 GiB VM", res.Config.IncrementalWorkerCount)
	}
}

func TestEvaluate_LargeGCEVMAndHighWPS_ConvergesToProductionProfile(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	t1 := t0.Add(60 * time.Second)
	cap := &schema.WorkloadCapture{
		SchemaVersion: schema.CurrentSchemaVersion,
		Cluster: schema.ClusterMetadata{
			TopologyType:       "replicaset",
			MongoDBVersion:     "7.0.14",
			NodeCount:          3,
			DatabasesScanned:   []string{"ordersdb"},
			OplogWindowSeconds: 72 * 3600,
		},
		Collections: []schema.CollectionCapture{
			{
				Database:            "ordersdb",
				Collection:          "orders",
				CollectionType:      "collection",
				DocumentCount:       500_000_000,
				LogicalBSONBytes:    1200 << 30,
				AvgBSONBytes:        2500,
				HasPreAndPostImages: true,
			},
		},
		Snapshots: []schema.NodeCounterSnapshot{
			{Timestamp: t0, NodeID: "n1", Role: "primary", UptimeSeconds: 1000, DocInserted: 0, DocUpdated: 0},
			{Timestamp: t1, NodeID: "n1", Role: "primary", UptimeSeconds: 1060, DocInserted: 600_000, DocUpdated: 300_000}, // 15,000 WPS
			{Timestamp: t0, NodeID: "n2", Role: "secondary", UptimeSeconds: 1000, DocInserted: 0, DocUpdated: 0},
			{Timestamp: t1, NodeID: "n2", Role: "secondary", UptimeSeconds: 1060, DocInserted: 600_000, DocUpdated: 300_000}, // must not double-count
		},
	}

	res := Evaluate(cap, Options{
		SourceCapacity: &SourceClusterCapacity{
			DataNodeCount:           3,
			SecondaryCount:          2,
			MinNodeCPUCores:         64,
			TotalDataNodeCPUCores:   192,
			MinNodeMemoryBytes:      256 << 30,
			MinWiredTigerCacheBytes: 120 << 30,
			MinConnectionsAvailable: 20000,
			MaxConnectionsCurrent:   500,
			HostInfoInspectedNodes:  3,
		},
		Host: hostenv.HostProfile{
			OS:          "linux",
			Arch:        "amd64",
			VCPUs:       64,
			MemoryBytes: 512 << 30,
			NOFILEHard:  65536,
			Source:      hostenv.SourceDetected,
		},
		SourceImpact:  SourceImpactBalanced,
		SourceURIHint: "mongodb://admin:supersecret@mongo-rs0.example.com:27017/?replicaSet=rs0&tls=true",
	})

	assertValidFireSyncConfig(t, res.Config)
	if res.WorkloadProfile.ObservedAvgWriteQPS != 15000 {
		t.Errorf("ObservedAvgWriteQPS = %.1f, want 15000 (secondary must not double-count)", res.WorkloadProfile.ObservedAvgWriteQPS)
	}
	if !res.Config.ParallelReadsEnabled || res.Config.MaxReadPartitions < 32 {
		t.Errorf("expected high parallel reads, got enabled=%v maxReadPartitions=%d", res.Config.ParallelReadsEnabled, res.Config.MaxReadPartitions)
	}
	if res.Config.ConcurrentCollections*res.Config.MaxReadPartitions > safeSourcePoolCapPerPair {
		t.Errorf("source readers (%d) exceed safeSourcePoolCapPerPair (%d)", res.Config.ConcurrentCollections*res.Config.MaxReadPartitions, safeSourcePoolCapPerPair)
	}
	if res.Config.TargetMaxPoolSize < res.Config.ConcurrentCollections*res.Config.MaxReadPartitions*res.Config.WorkersPerPartition {
		t.Errorf("targetMaxPoolSize=%d smaller than backfill writer concurrency=%d",
			res.Config.TargetMaxPoolSize, res.Config.ConcurrentCollections*res.Config.MaxReadPartitions*res.Config.WorkersPerPartition)
	}
	if res.Config.BackfillRampUp.Strategy != "adaptive" || !res.Config.BackfillRampUp.Enabled {
		t.Errorf("expected adaptive ramp-up, got %+v", res.Config.BackfillRampUp)
	}
	if res.Config.IncrementalStreamPartitions != 16 {
		t.Errorf("incrementalStreamPartitions = %d, want 16", res.Config.IncrementalStreamPartitions)
	}
	if res.Config.IncrementalWorkerCount != 512 {
		t.Errorf("incrementalWorkerCount = %d, want 512", res.Config.IncrementalWorkerCount)
	}
	if res.RecommendedVM.FitStatus != VMFitSufficient {
		t.Errorf("VM FitStatus = %q, want sufficient", res.RecommendedVM.FitStatus)
	}
	srcURI := res.Config.DatabasePairs[0].Source.ConnectionString
	if strings.Contains(srcURI, "supersecret") {
		t.Fatalf("raw password leaked into recommended source URI: %s", srcURI)
	}
	if !strings.Contains(srcURI, "readPreference=secondary") {
		t.Errorf("expected readPreference=secondary appended when secondaries exist, got %q", srcURI)
	}
}

func TestEvaluate_LargeDocsShrinkBatches(t *testing.T) {
	t.Parallel()

	cap := &schema.WorkloadCapture{
		SchemaVersion: schema.CurrentSchemaVersion,
		Cluster: schema.ClusterMetadata{
			TopologyType:     "replicaset",
			MongoDBVersion:   "7.0.14",
			NodeCount:        3,
			DatabasesScanned: []string{"media"},
		},
		Collections: []schema.CollectionCapture{
			{
				Database:         "media",
				Collection:       "blobs",
				CollectionType:   "collection",
				DocumentCount:    100_000,
				LogicalBSONBytes: 400 << 30, // ~4 MiB avg doc
				AvgBSONBytes:     4 << 20,
			},
		},
	}

	res := Evaluate(cap, Options{
		Host: hostenv.HostProfile{
			VCPUs:       16,
			MemoryBytes: 32 << 30,
			NOFILEHard:  65536,
		},
	})

	assertValidFireSyncConfig(t, res.Config)
	if res.Config.InitialWriteBatchSize != 1 {
		t.Errorf("InitialWriteBatchSize = %d, want 1 for 4 MiB docs", res.Config.InitialWriteBatchSize)
	}
	if res.Config.IncrementalWriteBatchSize != 1 {
		t.Errorf("IncrementalWriteBatchSize = %d, want 1 for 4 MiB docs", res.Config.IncrementalWriteBatchSize)
	}
	if res.Config.RetryConfig.MinBatchSize > res.Config.InitialWriteBatchSize {
		t.Errorf("MinBatchSize (%d) > InitialWriteBatchSize (%d)", res.Config.RetryConfig.MinBatchSize, res.Config.InitialWriteBatchSize)
	}
	if res.Config.InitialReadBatchSize > 64 {
		t.Errorf("InitialReadBatchSize = %d too large for 4 MiB docs", res.Config.InitialReadBatchSize)
	}
}

func TestEvaluate_ConstrainedAtlasSourceProtectsSmallCluster(t *testing.T) {
	t.Parallel()

	wps := 8000.0
	cap := &schema.WorkloadCapture{
		SchemaVersion: schema.CurrentSchemaVersion,
		Cluster: schema.ClusterMetadata{
			TopologyType:     "replicaset",
			MongoDBVersion:   "7.0.14",
			IsAtlas:          true,
			NodeCount:        3,
			DatabasesScanned: []string{"app"},
		},
		Collections: []schema.CollectionCapture{
			{
				Database:         "app",
				Collection:       "orders",
				CollectionType:   "collection",
				DocumentCount:    10_000_000,
				LogicalBSONBytes: 20 << 30,
				AvgBSONBytes:     2048,
			},
		},
	}

	res := Evaluate(cap, Options{
		SourceCapacity: &SourceClusterCapacity{
			DataNodeCount:           3,
			SecondaryCount:          2,
			MinNodeCPUCores:         2,
			TotalDataNodeCPUCores:   6,
			MinNodeMemoryBytes:      2 << 30,
			MinConnectionsAvailable: 20,
			MaxConnectionsCurrent:   1480,
			HostInfoInspectedNodes:  3,
		},
		Host: hostenv.HostProfile{
			VCPUs:       64,
			MemoryBytes: 512 << 30,
			NOFILEHard:  65536,
		},
		ExpectedWriteQPS: &wps,
		SourceImpact:     SourceImpactBalanced,
	})

	assertValidFireSyncConfig(t, res.Config)
	if !res.ResourceBudget.SourceConstrained {
		t.Error("expected SourceConstrained=true for 2-core / 20-conn-avail source")
	}
	if res.Config.MaxReadPartitions > 4 {
		t.Errorf("maxReadPartitions = %d, expected <= 4 to protect 2-core / 20-conn source", res.Config.MaxReadPartitions)
	}
	if res.Config.IncrementalStreamPartitions > 4 {
		t.Errorf("incrementalStreamPartitions = %d, expected <= 4 to protect 20-conn source", res.Config.IncrementalStreamPartitions)
	}
}

func TestEvaluate_LowNOFILEAndCompatibilityEdgeCases(t *testing.T) {
	t.Parallel()

	cap := &schema.WorkloadCapture{
		SchemaVersion: schema.CurrentSchemaVersion,
		Cluster: schema.ClusterMetadata{
			TopologyType:       "standalone",
			MongoDBVersion:     "5.0.24",
			NodeCount:          1,
			DatabasesScanned:   []string{"db1", "db2", "db3", "db4"},
			OplogWindowSeconds: 0,
		},
		Collections: []schema.CollectionCapture{
			{
				Database:                "db1",
				Collection:              "active_orders",
				CollectionType:          "collection",
				DocumentCount:           1_000_000,
				LogicalBSONBytes:        500 << 20,
				EmptyFieldNameHits:      3,
				NestedLongFieldNameHits: 2,
				IDTypeCounts:            map[string]int{"ObjectID": 90, "Date": 10},
				Indexes: []schema.IndexCapture{
					{Name: "_id_", KeyFields: []string{"_id"}, KeyTypes: []string{"asc"}},
					{Name: "wild_1", KeyFields: []string{"$**"}, KeyTypes: []string{"wildcard"}},
					{Name: "email_unique", KeyFields: []string{"email"}, KeyTypes: []string{"asc"}, Unique: true},
				},
			},
			{
				Database:       "db1",
				Collection:     "orders_view",
				CollectionType: "view",
			},
			{
				Database:       "db1",
				Collection:     "__reserved__",
				CollectionType: "collection",
				DocumentCount:  10,
			},
			{Database: "db2", Collection: "c2", CollectionType: "collection", DocumentCount: 1000, LogicalBSONBytes: 1 << 20},
			{Database: "db3", Collection: "c3", CollectionType: "collection", DocumentCount: 1000, LogicalBSONBytes: 1 << 20},
			{Database: "db4", Collection: "c4", CollectionType: "collection", DocumentCount: 1000, LogicalBSONBytes: 1 << 20},
		},
	}

	res := Evaluate(cap, Options{
		Host: hostenv.HostProfile{
			VCPUs:         16,
			MemoryBytes:   64 << 30,
			DiskFreeBytes: 2 << 30,
			NOFILESoft:    1024,
			NOFILEHard:    1024,
		},
	})

	assertValidFireSyncConfig(t, res.Config)
	if !res.Config.DropEmptyFieldNames {
		t.Error("expected dropEmptyFieldNames=true")
	}
	if !res.Config.ConvertLongFieldNamesInNestedDocs {
		t.Error("expected convertLongFieldNamesInNestedDocs=true")
	}
	if res.Config.FullDocumentMode != config.FullDocumentModeUpdateLookup {
		t.Errorf("expected updateLookup on MongoDB 5.0, got %q", res.Config.FullDocumentMode)
	}
	if res.Config.DatabasePairs[0].Target.SyncAllIndexes {
		t.Error("expected syncAllIndexes=false with wildcard + unique indexes")
	}
	// View must be excluded; reserved collection must have rename placeholder.
	colls := res.Config.DatabasePairs[0].Target.Collections
	if len(colls) != 2 {
		t.Fatalf("expected 2 migratable collections (excluding view), got %+v", colls)
	}
	foundRename := false
	for _, c := range colls {
		if c.SourceCollection == "orders_view" {
			t.Fatal("view collection should have been excluded")
		}
		if c.SourceCollection == "__reserved__" && strings.HasPrefix(c.TargetCollection, "<RENAME_REQUIRED_") {
			foundRename = true
		}
	}
	if !foundRename {
		t.Errorf("expected rename placeholder for __reserved__, got %+v", colls)
	}
	if !res.ResourceBudget.FDClamped {
		t.Errorf("expected FDClamped=true for NOFILEHard=1024 (targetMaxPoolSize=%d)", res.Config.TargetMaxPoolSize)
	}
	joinedAdv := strings.Join(res.Advisories, "\n")
	for _, wantSub := range []string{"standalone", "RLIMIT_NOFILE", "Free disk space"} {
		if !strings.Contains(joinedAdv, wantSub) {
			t.Errorf("expected advisory mentioning %q, got:\n%s", wantSub, joinedAdv)
		}
	}
}

func TestScrubURIToPlaceholder_MultiHostSecretsAndTLSFallback(t *testing.T) {
	t.Parallel()

	// 1. Multi-host replica set seed list with credentials & secret query param.
	got := scrubURIToPlaceholder(
		"mongodb://alice:s3cr3t!@mongo1.example.com:27017,mongo2.example.com:27017/?replicaSet=rs0&tls=true&authMechanismProperties=AWS_SESSION_TOKEN:topsecret",
		"<SOURCE_USER>", "<SOURCE_PASSWORD>", PlaceholderSourceURI, false,
	)
	if !strings.Contains(got, "mongo1.example.com:27017,mongo2.example.com:27017") {
		t.Errorf("expected multi-host seed list preserved, got %q", got)
	}
	if !strings.Contains(got, "<SOURCE_USER>:<SOURCE_PASSWORD>@") {
		t.Errorf("expected credential placeholder, got %q", got)
	}
	for _, secret := range []string{"alice", "s3cr3t!", "topsecret"} {
		if strings.Contains(got, secret) {
			t.Errorf("secret %q leaked into %q", secret, got)
		}
	}

	// 2. Weakened TLS option with allowInsecure=false falls back to TLS-safe placeholder.
	gotFallback := scrubURIToPlaceholder(
		"mongodb://alice:s3cr3t@mongo1.example.com:27017/?tls=true&tlsInsecure=true",
		"<FIRESTORE_USER>", "<FIRESTORE_PASSWORD>", PlaceholderTargetURI, false,
	)
	if gotFallback != PlaceholderTargetURI {
		t.Errorf("expected TLS-safe fallback %q, got %q", PlaceholderTargetURI, gotFallback)
	}
	if issues, err := config.InspectConnectionTransport(gotFallback); err != nil || len(issues) > 0 {
		t.Errorf("fallback URI failed transport security check: err=%v issues=%v", err, issues)
	}

	// 3. WritePlaceholderConfigFile must preserve readable '<', '>', and '&' in URIs (no HTML escaping).
	outPath := filepath.Join(t.TempDir(), "placeholder.json")
	if err := WritePlaceholderConfigFile(outPath, &Result{
		Config: config.Config{
			DatabasePairs: []config.DatabasePair{{
				Source: config.SourceConfig{ConnectionString: PlaceholderSourceURI, Database: "app"},
				Target: config.TargetConfig{ConnectionString: PlaceholderTargetURI, Database: PlaceholderTargetDatabase},
			}},
		},
	}, false); err != nil {
		t.Fatalf("WritePlaceholderConfigFile: %v", err)
	}
	raw, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	body := string(raw)
	if strings.Contains(body, `\u003c`) || strings.Contains(body, `\u003e`) || strings.Contains(body, `\u0026`) {
		t.Errorf("generated config JSON should not HTML-escape '<', '>', or '&':\n%s", body)
	}
	if !strings.Contains(body, PlaceholderTargetURI) {
		t.Errorf("expected readable placeholder target URI in JSON:\n%s", body)
	}

	// 4. Slashless mongodb+srv://, /db path, and #fragment URIs must preserve valid MongoDB syntax.
	srvURI := buildRecommendedSourceURI(
		"mongodb+srv://alice:s3cr3t@cluster0.example.mongodb.net",
		WorkloadSummary{IsAtlas: true, SecondaryCount: 2}, false, false,
	)
	wantSRV := "mongodb+srv://<SOURCE_USER>:<SOURCE_PASSWORD>@cluster0.example.mongodb.net/?readPreference=secondary"
	if srvURI != wantSRV {
		t.Errorf("slashless SRV URI = %q, want %q", srvURI, wantSRV)
	}

	dbPathURI := scrubURIToPlaceholder(
		"mongodb://alice:s3cr3t@host1.example.com:27017/mydb",
		"<SOURCE_USER>", "<SOURCE_PASSWORD>", PlaceholderSourceURI, false,
	)
	wantDBPath := "mongodb://<SOURCE_USER>:<SOURCE_PASSWORD>@host1.example.com:27017/mydb?tls=true"
	if dbPathURI != wantDBPath {
		t.Errorf("/mydb URI = %q, want %q", dbPathURI, wantDBPath)
	}

	fragURI := scrubURIToPlaceholder(
		"mongodb://alice:s3cr3t@host1.example.com:27017/mydb#frag",
		"<SOURCE_USER>", "<SOURCE_PASSWORD>", PlaceholderSourceURI, false,
	)
	wantFrag := "mongodb://<SOURCE_USER>:<SOURCE_PASSWORD>@host1.example.com:27017/mydb?tls=true#frag"
	if fragURI != wantFrag {
		t.Errorf("#frag URI = %q, want %q", fragURI, wantFrag)
	}
}

func TestEvaluate_RLIMInfinityDoesNotOverflowTargetPool(t *testing.T) {
	t.Parallel()

	cap := &schema.WorkloadCapture{
		SchemaVersion: schema.CurrentSchemaVersion,
		Cluster: schema.ClusterMetadata{
			TopologyType:     "replicaset",
			MongoDBVersion:   "7.0.14",
			NodeCount:        3,
			DatabasesScanned: []string{"app"},
		},
		Collections: []schema.CollectionCapture{
			{
				Database:         "app",
				Collection:       "orders",
				CollectionType:   "collection",
				DocumentCount:    10_000_000,
				LogicalBSONBytes: 20 << 30,
				AvgBSONBytes:     2048,
			},
		},
	}

	res := Evaluate(cap, Options{
		Host: hostenv.HostProfile{
			VCPUs:       16,
			MemoryBytes: 64 << 30,
			NOFILESoft:  ^uint64(0),
			NOFILEHard:  ^uint64(0),
		},
	})
	assertValidFireSyncConfig(t, res.Config)
	if res.ResourceBudget.FDClamped {
		t.Errorf("expected FDClamped=false for RLIM_INFINITY, got true")
	}
	if res.Config.TargetMaxPoolSize <= 32 {
		t.Errorf("TargetMaxPoolSize = %d, expected > 32 (RLIM_INFINITY overflowed)", res.Config.TargetMaxPoolSize)
	}
}

func TestEvaluate_ShardedWriteQPSDoesNotDoubleCountMongos(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	t1 := t0.Add(60 * time.Second)
	cap := &schema.WorkloadCapture{
		SchemaVersion: schema.CurrentSchemaVersion,
		Cluster: schema.ClusterMetadata{
			TopologyType:     "sharded",
			MongoDBVersion:   "7.0.14",
			ShardCount:       2,
			NodeCount:        7,
			DatabasesScanned: []string{"app"},
		},
		Collections: []schema.CollectionCapture{
			{Database: "app", Collection: "events", CollectionType: "collection", DocumentCount: 1_000_000, LogicalBSONBytes: 1 << 30},
		},
		Snapshots: []schema.NodeCounterSnapshot{
			// 2 shard primaries writing 300 QPS each = 600 QPS total.
			{Timestamp: t0, NodeID: "shard0-p", Role: "shard-primary", UptimeSeconds: 1000, DocInserted: 0},
			{Timestamp: t1, NodeID: "shard0-p", Role: "shard-primary", UptimeSeconds: 1060, DocInserted: 18_000},
			{Timestamp: t0, NodeID: "shard1-p", Role: "shard-primary", UptimeSeconds: 1000, DocInserted: 0},
			{Timestamp: t1, NodeID: "shard1-p", Role: "shard-primary", UptimeSeconds: 1060, DocInserted: 18_000},
			// mongos also observes the same 600 QPS — must NOT double-count!
			{Timestamp: t0, NodeID: "mongos-0", Role: "mongos", UptimeSeconds: 1000, OpInsert: 0},
			{Timestamp: t1, NodeID: "mongos-0", Role: "mongos", UptimeSeconds: 1060, OpInsert: 36_000},
			// shard secondaries replicate the same writes — must NOT double-count!
			{Timestamp: t0, NodeID: "shard0-s", Role: "shard-secondary", UptimeSeconds: 1000, DocInserted: 0},
			{Timestamp: t1, NodeID: "shard0-s", Role: "shard-secondary", UptimeSeconds: 1060, DocInserted: 18_000},
		},
	}

	res := Evaluate(cap, Options{
		Host: hostenv.HostProfile{VCPUs: 16, MemoryBytes: 64 << 30, NOFILEHard: 65536},
	})
	if res.WorkloadProfile.ObservedAvgWriteQPS != 600.0 {
		t.Errorf("ObservedAvgWriteQPS = %.1f, want 600.0 (mongos/secondary double-counted)", res.WorkloadProfile.ObservedAvgWriteQPS)
	}
}

func TestEvaluate_ExcludedOnlyDatabasesAndRootLongFieldNames(t *testing.T) {
	t.Parallel()

	// 1. Multi-DB where views_db has only excluded collections + root key > 1000B with CompatibilityCollected=true.
	cap1 := &schema.WorkloadCapture{
		SchemaVersion:          schema.CurrentSchemaVersion,
		CompatibilityCollected: true,
		Cluster: schema.ClusterMetadata{
			TopologyType:     "replicaset",
			MongoDBVersion:   "7.0.14",
			NodeCount:        3,
			DatabasesScanned: []string{"app", "views_db"},
		},
		Collections: []schema.CollectionCapture{
			{
				Database:                "app",
				Collection:              "orders",
				CollectionType:          "collection",
				DocumentCount:           1000,
				LogicalBSONBytes:        1 << 20,
				MaxFieldNameBytes:       1200, // valid root-level key <= 1500B
				NestedLongFieldNameHits: 0,    // verified 0 nested long keys
			},
			{
				Database:       "views_db",
				Collection:     "orders_view",
				CollectionType: "view",
			},
		},
	}
	res1 := Evaluate(cap1, Options{Host: hostenv.HostProfile{VCPUs: 8, MemoryBytes: 32 << 30}})
	assertValidFireSyncConfig(t, res1.Config)
	if res1.Config.ConvertLongFieldNamesInNestedDocs {
		t.Error("valid root-level 1200B key with CompatibilityCollected=true must not enable ConvertLongFieldNamesInNestedDocs")
	}
	if len(res1.Config.DatabasePairs) != 1 || res1.Config.DatabasePairs[0].Source.Database != "app" {
		t.Errorf("expected only app in databasePairs, got %+v", res1.Config.DatabasePairs)
	}
	joinedAdv1 := strings.Join(res1.Advisories, "\n")
	if !strings.Contains(joinedAdv1, "views_db.orders_view") {
		t.Errorf("expected exclusion advisory for views_db.orders_view, got:\n%s", joinedAdv1)
	}

	// 2. Capture where ALL collections in ALL databases are excluded must NOT emit empty target.collections for that DB.
	cap2 := &schema.WorkloadCapture{
		SchemaVersion: schema.CurrentSchemaVersion,
		Cluster: schema.ClusterMetadata{
			TopologyType:     "replicaset",
			MongoDBVersion:   "7.0.14",
			NodeCount:        3,
			DatabasesScanned: []string{"only_views"},
		},
		Collections: []schema.CollectionCapture{
			{Database: "only_views", Collection: "v1", CollectionType: "view"},
			{Database: "only_views", Collection: "fs.chunks", CollectionType: "collection"},
		},
	}
	res2 := Evaluate(cap2, Options{Host: hostenv.HostProfile{VCPUs: 8, MemoryBytes: 32 << 30}})
	assertValidFireSyncConfig(t, res2.Config)
	if len(res2.Config.DatabasePairs) != 1 || res2.Config.DatabasePairs[0].Source.Database != PlaceholderSourceDatabase {
		t.Errorf("all-excluded capture must fall back to placeholder database pair, got %+v", res2.Config.DatabasePairs)
	}
	joinedAdv2 := strings.Join(res2.Advisories, "\n")
	if !strings.Contains(joinedAdv2, "only_views.v1") || !strings.Contains(joinedAdv2, "only_views.fs.chunks") {
		t.Errorf("expected exclusion advisories for all excluded collections, got:\n%s", joinedAdv2)
	}
}

func TestEvaluate_ExtremeNumericInputsStayFiniteAndSafe(t *testing.T) {
	t.Parallel()

	hugeQPS := 1e308
	cap := &schema.WorkloadCapture{
		SchemaVersion: schema.CurrentSchemaVersion,
		Cluster: schema.ClusterMetadata{
			TopologyType:     "replicaset",
			MongoDBVersion:   "7.0.14",
			NodeCount:        3,
			DatabasesScanned: []string{"app"},
		},
		Collections: []schema.CollectionCapture{
			{Database: "app", Collection: "orders", CollectionType: "collection", DocumentCount: 1_000_000, LogicalBSONBytes: 1 << 30},
		},
	}

	res := Evaluate(cap, Options{
		Host: hostenv.HostProfile{
			VCPUs:       1_000_000_000,
			MemoryBytes: 64 << 30,
			NOFILEHard:  65536,
		},
		ExpectedWriteQPS: &hugeQPS,
	})
	assertValidFireSyncConfig(t, res.Config)
	if _, err := json.Marshal(res); err != nil {
		t.Fatalf("json.Marshal(Result) failed on extreme QPS (possible +Inf): %v", err)
	}
	if res.Config.TargetMaxPoolSize <= 32 {
		t.Errorf("TargetMaxPoolSize = %d, expected > 32 (float-to-int overflow)", res.Config.TargetMaxPoolSize)
	}
}

func TestWritePlaceholderConfigFile(t *testing.T) {
	t.Parallel()

	cap := &schema.WorkloadCapture{
		SchemaVersion: schema.CurrentSchemaVersion,
		Cluster: schema.ClusterMetadata{
			TopologyType:       "replicaset",
			MongoDBVersion:     "7.0.14",
			NodeCount:          3,
			DatabasesScanned:   []string{"orders"},
			OplogWindowSeconds: 48 * 3600,
		},
		Collections: []schema.CollectionCapture{
			{
				Database:         "orders",
				Collection:       "customers",
				CollectionType:   "collection",
				DocumentCount:    200_000,
				LogicalBSONBytes: 512 << 20,
				AvgBSONBytes:     1500,
			},
		},
	}

	res := Evaluate(cap, Options{
		Host: hostenv.HostProfile{
			VCPUs:       16,
			MemoryBytes: 64 << 30,
			NOFILEHard:  65536,
		},
	})

	dir := t.TempDir()
	outPath := filepath.Join(dir, "recommended_placeholder.json")
	if err := WritePlaceholderConfigFile(outPath, res, false); err != nil {
		t.Fatalf("WritePlaceholderConfigFile: %v", err)
	}
	// Refuses overwrite without allowOverwrite.
	if err := WritePlaceholderConfigFile(outPath, res, false); err == nil || !strings.Contains(err.Error(), "already exists") {
		t.Fatalf("expected already exists error, got %v", err)
	}
	// Allows overwrite when requested.
	if err := WritePlaceholderConfigFile(outPath, res, true); err != nil {
		t.Fatalf("WritePlaceholderConfigFile(overwrite): %v", err)
	}

	raw, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatalf("read placeholder json: %v", err)
	}
	var decoded PlaceholderMigrationConfig
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal placeholder json: %v", err)
	}
	if decoded.SchemaStatus != PlaceholderSchemaStatus {
		t.Errorf("SchemaStatus = %q, want %q", decoded.SchemaStatus, PlaceholderSchemaStatus)
	}
	if decoded.SourceConnection.ConnectionString == "" {
		t.Error("expected placeholder source_connection.connectionString")
	}
	if decoded.RecommendedParameters.TargetMaxPoolSize <= 0 {
		t.Errorf("expected positive RecommendedParameters.TargetMaxPoolSize, got %d", decoded.RecommendedParameters.TargetMaxPoolSize)
	}
}

func TestEvaluate_DefaultRecommendsHostFromMongoCapacityWithoutLocalVM(t *testing.T) {
	t.Parallel()

	cap := &schema.WorkloadCapture{
		SchemaVersion: schema.CurrentSchemaVersion,
		Cluster: schema.ClusterMetadata{
			TopologyType:       "replicaset",
			MongoDBVersion:     "7.0.14",
			NodeCount:          3,
			DatabasesScanned:   []string{"shop"},
			OplogWindowSeconds: 48 * 3600,
		},
		Collections: []schema.CollectionCapture{
			{
				Database:         "shop",
				Collection:       "orders",
				CollectionType:   "collection",
				DocumentCount:    300_000_000,
				LogicalBSONBytes: 300 << 30,
				AvgBSONBytes:     1024,
			},
		},
	}

	// Default (AssessMigrationVM=false, zero Host): recommends large (32 vCPU / 128 GiB) host and tunes to it.
	resDefault := Evaluate(cap, Options{
		SourceCapacity: &SourceClusterCapacity{
			DataNodeCount:           3,
			SecondaryCount:          2,
			MinNodeCPUCores:         16,
			TotalDataNodeCPUCores:   48,
			MinConnectionsAvailable: 2000,
		},
		SourceImpact: SourceImpactBalanced,
	})
	if resDefault.HostProfile.Source != hostenv.SourceRecommendedVM || resDefault.HostProfile.VCPUs != 32 {
		t.Fatalf("default HostProfile = %+v, want SourceRecommendedVM with 32 vCPUs", resDefault.HostProfile)
	}
	if resDefault.RecommendedVM.FitStatus != VMFitRecommended || resDefault.RecommendedVM.Tier != "large" {
		t.Errorf("default RecommendedVM = %+v, want FitStatus=recommended tier=large", resDefault.RecommendedVM)
	}

	// Tightly constrained source MongoDB host under low impact caps recommended host to medium (16 vCPU).
	resConstrained := Evaluate(cap, Options{
		SourceCapacity: &SourceClusterCapacity{
			DataNodeCount:           1,
			SecondaryCount:          0,
			MinNodeCPUCores:         4,
			TotalDataNodeCPUCores:   4,
			MinConnectionsAvailable: 100,
		},
		SourceImpact: SourceImpactLow,
	})
	if resConstrained.RecommendedVM.Tier != "medium" || resConstrained.HostProfile.VCPUs != 16 {
		t.Errorf("constrained source RecommendedVM/HostProfile = %s / %d vCPU, want medium / 16", resConstrained.RecommendedVM.Tier, resConstrained.HostProfile.VCPUs)
	}

	// Opt-in AssessMigrationVM=true tunes to the assessed 4-vCPU / 8-GiB VM and reports undersized fit.
	resAssessed := Evaluate(cap, Options{
		AssessMigrationVM: true,
		Host: hostenv.HostProfile{
			OS:          "linux",
			Arch:        "amd64",
			VCPUs:       4,
			MemoryBytes: 8 << 30,
			NOFILEHard:  65536,
			Source:      hostenv.SourceDetected,
		},
	})
	if resAssessed.HostProfile.Source != hostenv.SourceDetected || resAssessed.HostProfile.VCPUs != 4 {
		t.Errorf("assessed HostProfile = %+v, want detected 4 vCPU", resAssessed.HostProfile)
	}
	if resAssessed.RecommendedVM.FitStatus != VMFitUndersized {
		t.Errorf("assessed FitStatus = %q, want %q", resAssessed.RecommendedVM.FitStatus, VMFitUndersized)
	}
}

func TestEvaluate_CodePathAlignmentProtections(t *testing.T) {
	t.Parallel()

	highQPS := 20000.0
	cap := &schema.WorkloadCapture{
		SchemaVersion: schema.CurrentSchemaVersion,
		Cluster: schema.ClusterMetadata{
			TopologyType:       "replicaset",
			MongoDBVersion:     "7.0.14",
			NodeCount:          3,
			DatabasesScanned:   []string{"db1", "db2"},
			OplogWindowSeconds: 48 * 3600,
		},
		ChangeStreamUsage: &schema.ChangeStreamUsageCapture{
			Detected:               true,
			MaxConcurrentConsumers: 4,
		},
		Collections: []schema.CollectionCapture{
			{
				Database:         "db1",
				Collection:       "orders",
				CollectionType:   "collection",
				DocumentCount:    100_000_000,
				LogicalBSONBytes: 100 << 30,
				AvgBSONBytes:     1024,
				Indexes: []schema.IndexCapture{
					{Name: "_id_", KeyFields: []string{"_id"}, KeyTypes: []string{"asc"}},
					{Name: "idx1", KeyFields: []string{"tags"}, KeyTypes: []string{"asc"}},
				},
				DocSamples: []schema.DocShapeSample{
					{
						RawBSONBytes: 1024,
						IndexSamples: []schema.IndexEntrySample{
							{IndexName: "idx1", EntryCount: 20},
						},
					},
				},
			},
			{
				Database:         "db2",
				Collection:       "events",
				CollectionType:   "collection",
				DocumentCount:    100_000_000,
				LogicalBSONBytes: 100 << 30,
				AvgBSONBytes:     1024,
				Indexes: []schema.IndexCapture{
					{Name: "_id_", KeyFields: []string{"_id"}, KeyTypes: []string{"asc"}},
					{Name: "idx1", KeyFields: []string{"tags"}, KeyTypes: []string{"asc"}},
				},
				DocSamples: []schema.DocShapeSample{
					{
						RawBSONBytes: 1024,
						IndexSamples: []schema.IndexEntrySample{
							{IndexName: "idx1", EntryCount: 20},
						},
					},
				},
			},
		},
	}

	// Healthy source baseline vs. WiredTiger cache pressure + tight tickets + low conn headroom.
	healthy := Evaluate(cap, Options{
		ExpectedWriteQPS: &highQPS,
		SourceURIHint:    "mongodb+srv://u:p@cluster.example.net/?readPreference=secondaryPreferred",
		SourceCapacity: &SourceClusterCapacity{
			DataNodeCount:           3,
			SecondaryCount:          2,
			MinNodeCPUCores:         32,
			TotalDataNodeCPUCores:   96,
			MinConnectionsAvailable: 5000,
			MinWiredTigerCacheBytes: 64 << 30,
		},
	})
	pressured := Evaluate(cap, Options{
		ExpectedWriteQPS: &highQPS,
		SourceURIHint:    "mongodb+srv://u:p@cluster.example.net/",
		SourceCapacity: &SourceClusterCapacity{
			DataNodeCount:               3,
			SecondaryCount:              2,
			MinNodeCPUCores:             16,
			TotalDataNodeCPUCores:       48,
			MinConnectionsAvailable:     200, // < 128 * 2 pairs = 256
			MinWiredTigerCacheBytes:     32 << 30,
			MaxWiredTigerCacheFillRatio: 0.88,
			MaxWiredTigerDirtyRatio:     0.18,
			MinReadTicketsAvailable:     12,
		},
	})

	if pressured.Config.MaxReadPartitions >= healthy.Config.MaxReadPartitions {
		t.Errorf("expected WiredTiger pressure + low read tickets to throttle MaxReadPartitions: pressured=%d healthy=%d",
			pressured.Config.MaxReadPartitions, healthy.Config.MaxReadPartitions)
	}
	if pressured.Config.IncrementalStreamPartitions > 4 {
		t.Errorf("expected IncrementalStreamPartitions bounded by source cores + existing streams + updateLookup, got %d",
			pressured.Config.IncrementalStreamPartitions)
	}
	if pressured.Config.IncrementalWorkerCount > pressured.Config.TargetMaxPoolSize {
		t.Errorf("IncrementalWorkerCount=%d exceeds TargetMaxPoolSize=%d",
			pressured.Config.IncrementalWorkerCount, pressured.Config.TargetMaxPoolSize)
	}
	if pressured.Config.InitialWriteBatchSize > 64 {
		t.Errorf("expected InitialWriteBatchSize scaled down for 20 index entries/doc, got %d", pressured.Config.InitialWriteBatchSize)
	}
	if pressured.Config.BackfillRampUp.StartQps > 1500 {
		t.Errorf("expected BackfillRampUp.StartQps scaled down for 20 index entries/doc, got %.0f", pressured.Config.BackfillRampUp.StartQps)
	}
	adv := strings.Join(pressured.Advisories, "\n")
	for _, want := range []string{
		"MinPoolSize=128",
		"WiredTiger cache is under pressure",
		"concurrent read tickets are low",
		"index write amplification",
		"does not set `readPreference=secondary`",
	} {
		if !strings.Contains(adv, want) {
			t.Errorf("expected advisory containing %q, got:\n%s", want, adv)
		}
	}
}

func TestEvaluate_ZeroAvailableConnectionsAndReadTicketsThrottleAndCapVM(t *testing.T) {
	t.Parallel()

	cap := &schema.WorkloadCapture{
		SchemaVersion: schema.CurrentSchemaVersion,
		Cluster: schema.ClusterMetadata{
			TopologyType:   "replicaset",
			MongoDBVersion: "7.0.12",
			NodeCount:      3,
		},
		Collections: []schema.CollectionCapture{
			{
				Database:         "shop",
				Collection:       "orders",
				CollectionType:   "collection",
				DocumentCount:    10_000_000,
				LogicalBSONBytes: 20 << 30, // >= 10 GiB (would scale up to medium if conn headroom treated as absent!)
				AvgBSONBytes:     2048,
			},
		},
	}

	lowQPS := 100.0
	sat := Evaluate(cap, Options{
		ExpectedWriteQPS: &lowQPS,
		SourceCapacity: &SourceClusterCapacity{
			DataNodeCount:           3,
			SecondaryCount:          2,
			MinNodeCPUCores:         16,
			TotalDataNodeCPUCores:   48,
			MinConnectionsAvailable: 0,
			HasConnectionsAvailable: true,
			MinReadTicketsAvailable: 0,
			HasReadTicketsAvailable: true,
		},
	})
	if sat.RecommendedVM.Tier != "small" {
		t.Errorf("expected 0 available connections to prevent VM scale-up to medium, got tier=%q", sat.RecommendedVM.Tier)
	}
	if sat.Config.MaxReadPartitions != 2 {
		t.Errorf("expected MaxReadPartitions clamped to 2 at 0 conn/ticket headroom, got %d", sat.Config.MaxReadPartitions)
	}
	if sat.Config.IncrementalStreamPartitions != 1 {
		t.Errorf("expected IncrementalStreamPartitions clamped to 1 at 0 conn headroom, got %d", sat.Config.IncrementalStreamPartitions)
	}
	adv := strings.Join(sat.Advisories, "\n")
	if !strings.Contains(adv, "MinPoolSize=128") || !strings.Contains(adv, "concurrent read tickets are low (0 available)") {
		t.Errorf("expected both connection and read-ticket saturation advisories for 0 headroom, got:\n%s", adv)
	}
}

func TestComputeSnapshotWriteRate_ReplicaSetFailoverRoleSwitchAndOfflineGap(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC)
	snaps := []schema.NodeCounterSnapshot{
		// nodeA primary for 2 minutes at 500 writes/sec
		{Timestamp: t0, NodeID: "nodeA", Role: "primary", UptimeSeconds: 1000, OpInsert: 0},
		{Timestamp: t0.Add(1 * time.Minute), NodeID: "nodeA", Role: "primary", UptimeSeconds: 1060, OpInsert: 30000},
		{Timestamp: t0.Add(2 * time.Minute), NodeID: "nodeA", Role: "primary", UptimeSeconds: 1120, OpInsert: 60000},
		// nodeA steps down to secondary during failover while replicating 120,000 ops over 4m
		{Timestamp: t0.Add(4 * time.Minute), NodeID: "nodeA", Role: "secondary", UptimeSeconds: 1240, OpInsert: 120000},
		// nodeB becomes primary for 2 minutes at 500 writes/sec
		{Timestamp: t0.Add(2 * time.Minute), NodeID: "nodeB", Role: "primary", UptimeSeconds: 1120, OpInsert: 60000},
		{Timestamp: t0.Add(3 * time.Minute), NodeID: "nodeB", Role: "primary", UptimeSeconds: 1180, OpInsert: 90000},
		{Timestamp: t0.Add(4 * time.Minute), NodeID: "nodeB", Role: "primary", UptimeSeconds: 1240, OpInsert: 120000},
		// nodeA steps back up as primary after a 2-hour offline gap (must NOT bridge secondary interval or 2h gap)
		{Timestamp: t0.Add(2*time.Hour + 4*time.Minute), NodeID: "nodeA", Role: "primary", UptimeSeconds: 8440, OpInsert: 5_000_000},
		{Timestamp: t0.Add(2*time.Hour + 5*time.Minute), NodeID: "nodeA", Role: "primary", UptimeSeconds: 8500, OpInsert: 5_030_000},
	}

	avg, peak, _, ok := computeSnapshotWriteRate(snaps)
	if !ok {
		t.Fatal("expected ok=true")
	}
	if avg < 499 || avg > 501 {
		t.Errorf("avgQPS across replica-set failover = %.2f, want ~500 (not 1000+)", avg)
	}
	if peak < 499 || peak > 501 {
		t.Errorf("peakQPS across replica-set failover = %.2f, want ~500 (not 1000+)", peak)
	}
}

func TestSizeCDCWorkersAndQueues_MultiDBAndLowRAMContainerRespectMemoryBudget(t *testing.T) {
	t.Parallel()

	// 1. Multi-DB scaling must never increase workers or keep high-vCPU floor above memory budget.
	singleW, _, _, _, _, _ := sizeCDCWorkersAndQueues(64, 20<<30, 0, 1, 2, 1000, 64, 512)
	multiW, _, _, _, _, _ := sizeCDCWorkersAndQueues(64, 20<<30, 0, 8, 2, 1000, 64, 512)
	if multiW >= singleW {
		t.Errorf("multi-DB workers (%d) must be strictly less than single-DB workers (%d)", multiW, singleW)
	}
	if multiW != 8 {
		t.Errorf("8-DB workers on 64-vCPU/20GiB host = %d, want 8 (64/8)", multiW)
	}

	// 2. High-vCPU / low-RAM multi-DB host clamps down to minWorkers=8 under memory pressure.
	tightW, tightInQ, tightProcQ, _, _, tightClamped := sizeCDCWorkersAndQueues(64, 5200<<20, 0, 8, 4, 2000, 64, 100<<10)
	if !tightClamped {
		t.Error("expected memClamped=true on high-vCPU/low-RAM multi-DB host")
	}
	if tightW != 8 || tightInQ != 128 || tightProcQ != 16 {
		t.Errorf("tight multi-DB clamp = (workers=%d, inQ=%d, procQ=%d), want (8, 128, 16)", tightW, tightInQ, tightProcQ)
	}

	// 3. Low-RAM container (< 4 GiB usable) must stay <= larger VM at identical vCPU count (not jump to vcpus*4=64).
	lowRAMW, _, _, _, _, _ := sizeCDCWorkersAndQueues(16, 2600<<20, 0, 1, 1, 200, 64, 1024)
	largerVMW, _, _, _, _, _ := sizeCDCWorkersAndQueues(16, 16<<30, 0, 1, 1, 200, 64, 1024)
	if lowRAMW > 16 {
		t.Errorf("low-RAM 16-vCPU container workers = %d, want <= 16", lowRAMW)
	}
	if lowRAMW > largerVMW {
		t.Errorf("low-RAM container workers (%d) exceeded larger VM workers (%d)", lowRAMW, largerVMW)
	}

	// 4. Low-RAM container under payload pressure clamps workers to 8 so peak stays within usable memory.
	const containerMem int64 = 1500 << 20
	clampedW, _, _, _, clampedPeak, clamped := sizeCDCWorkersAndQueues(16, containerMem, 0, 1, 1, 200, 64, 64<<10)
	if !clamped || clampedW != 8 {
		t.Errorf("low-RAM container under payload pressure: workers=%d memClamped=%v, want (8, true)", clampedW, clamped)
	}
	if clampedPeak > containerMem {
		t.Errorf("low-RAM container clamped peakBytes=%d exceeds usableMemBytes=%d", clampedPeak, containerMem)
	}
}
