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
	dir := t.TempDir()
	path := filepath.Join(dir, "recommended.json")
	if err := WriteConfigFile(path, &cfg, false, false); err != nil {
		t.Fatalf("WriteConfigFile: %v", err)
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
	if res.Config.IncrementalStreamPartitions != 32 {
		t.Errorf("incrementalStreamPartitions = %d, want 32", res.Config.IncrementalStreamPartitions)
	}
	if res.Config.IncrementalWorkerCount != 4096 {
		t.Errorf("incrementalWorkerCount = %d, want 4096", res.Config.IncrementalWorkerCount)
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

func TestMergeIntoExistingConfig_PreservesSecretsAndMappings(t *testing.T) {
	t.Parallel()

	existing := &config.Config{
		DatabasePairs: []config.DatabasePair{
			{
				Source: config.SourceConfig{
					ConnectionString: "mongodb://realuser:realpass@db.internal:27017/?replicaSet=rs0&tls=true",
					Database:         "app",
				},
				Target: config.TargetConfig{
					ConnectionString: "mongodb://fsuser:fspass@firestore.example:443/?loadBalanced=true&tls=true&authMechanism=SCRAM-SHA-256&retryWrites=false",
					Database:         "prod-fs",
					UpsertMode:       true,
					Collections: []config.CollectionConfig{
						{SourceCollection: "orders", TargetCollection: "orders_v2", UpsertMode: true},
					},
				},
			},
		},
		SaveThreshold:            100,
		IncrementalWorkerCount:   4096,
		ForceOrderedOperations:   true,
		TargetMaxConnIdleSeconds: 120,
		DropEmptyFieldNames:      true, // already enabled by user; must stay true even if rec says false
		FullDocumentMode:         config.FullDocumentModeRequired,
		Telemetry: config.TelemetryConfig{
			HTTPAddr:    "127.0.0.1:9090",
			MetricsFile: "/tmp/metrics.json",
		},
		AllowInsecureTransport: false,
	}

	cap := &schema.WorkloadCapture{
		SchemaVersion: schema.CurrentSchemaVersion,
		Cluster: schema.ClusterMetadata{
			TopologyType:   "replicaset",
			MongoDBVersion: "5.0.24", // does NOT support fullDocumentMode=required
			NodeCount:      3,
		},
		Collections: []schema.CollectionCapture{
			{
				Database:                "app",
				Collection:              "orders",
				CollectionType:          "collection",
				DocumentCount:           100_000,
				LogicalBSONBytes:        100 << 20,
				NestedLongFieldNameHits: 5,
			},
		},
	}

	rec := Evaluate(cap, Options{
		Host: hostenv.HostProfile{VCPUs: 4, MemoryBytes: 8 << 30, NOFILEHard: 65536},
	})

	merged, diffs, err := MergeIntoExistingConfig(existing, rec)
	if err != nil {
		t.Fatalf("MergeIntoExistingConfig: %v", err)
	}
	if merged.DatabasePairs[0].Source.ConnectionString != existing.DatabasePairs[0].Source.ConnectionString {
		t.Error("source connectionString was modified")
	}
	if merged.DatabasePairs[0].Target.ConnectionString != existing.DatabasePairs[0].Target.ConnectionString {
		t.Error("target connectionString was modified")
	}
	if len(merged.DatabasePairs[0].Target.Collections) != 1 || merged.DatabasePairs[0].Target.Collections[0].TargetCollection != "orders_v2" {
		t.Errorf("custom collection mapping was clobbered: %+v", merged.DatabasePairs[0].Target.Collections)
	}
	if merged.Telemetry != existing.Telemetry {
		t.Errorf("telemetry config was clobbered: %+v", merged.Telemetry)
	}
	if !merged.ForceOrderedOperations {
		t.Error("existing ForceOrderedOperations=true was clobbered")
	}
	if merged.TargetMaxConnIdleSeconds != 120 {
		t.Errorf("existing TargetMaxConnIdleSeconds=120 was clobbered to %d", merged.TargetMaxConnIdleSeconds)
	}
	if !merged.DropEmptyFieldNames {
		t.Error("monotonically-enabled DropEmptyFieldNames was turned off")
	}
	if !merged.ConvertLongFieldNamesInNestedDocs {
		t.Error("expected ConvertLongFieldNamesInNestedDocs=true")
	}
	if merged.FullDocumentMode != config.FullDocumentModeUpdateLookup {
		t.Errorf("expected incompatible fullDocumentMode=required downgraded to updateLookup on MongoDB 5.0, got %q", merged.FullDocumentMode)
	}
	if len(diffs) == 0 {
		t.Fatal("expected non-empty diffs")
	}
	for _, d := range diffs {
		if strings.Contains(strings.ToLower(d.Field), "connectionstring") {
			t.Errorf("diff must never include connectionString: %+v", d)
		}
	}

	// WriteConfigFile overwrite protection & 0600 permission check.
	dir := t.TempDir()
	outPath := filepath.Join(dir, "cfg.json")
	if err := WriteConfigFile(outPath, merged, false, false); err != nil {
		t.Fatalf("WriteConfigFile(new): %v", err)
	}
	info, err := os.Stat(outPath)
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("file mode = %o, want 0600", info.Mode().Perm())
	}
	if err := WriteConfigFile(outPath, merged, false, false); err == nil || !strings.Contains(err.Error(), "already exists") {
		t.Errorf("expected already-exists error without --overwrite, got %v", err)
	}
	if err := WriteConfigFile(outPath, merged, true, true); err != nil {
		t.Fatalf("WriteConfigFile(overwrite): %v", err)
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

	// 3. MarshalAndValidateConfig must preserve readable '<', '>', and '&' in URIs (no HTML escaping).
	raw, err := MarshalAndValidateConfig(&config.Config{
		DatabasePairs: []config.DatabasePair{{
			Source: config.SourceConfig{ConnectionString: PlaceholderSourceURI, Database: "app"},
			Target: config.TargetConfig{ConnectionString: PlaceholderTargetURI, Database: PlaceholderTargetDatabase},
		}},
	})
	if err != nil {
		t.Fatalf("MarshalAndValidateConfig: %v", err)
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

func TestEvaluate_ConfigV1YAMLAndMultiDBSelection(t *testing.T) {
	t.Parallel()

	ttl := int64(7776000)
	cap := &schema.WorkloadCapture{
		SchemaVersion: schema.CurrentSchemaVersion,
		Cluster: schema.ClusterMetadata{
			TopologyType:       "replicaset",
			MongoDBVersion:     "7.0.14",
			NodeCount:          3,
			DatabasesScanned:   []string{"orders", "small_aux"},
			OplogWindowSeconds: 48 * 3600,
		},
		Collections: []schema.CollectionCapture{
			{
				Database:                "orders",
				Collection:              "customers",
				CollectionType:          "collection",
				DocumentCount:           2_000_000,
				LogicalBSONBytes:        3 << 30,
				AvgBSONBytes:            1500,
				EmptyFieldNameHits:      4,
				NestedLongFieldNameHits: 2,
				MaxIDBytes:              1800,
				IDDunderHits:            1,
				IDTypeCounts:            map[string]int{"ObjectID": 90, "Array": 10},
				Indexes: []schema.IndexCapture{
					{Name: "_id_", KeyFields: []string{"_id"}, KeyTypes: []string{"asc"}},
					{Name: "email_1", KeyFields: []string{"email"}, KeyTypes: []string{"asc"}, Unique: true},
					{Name: "cust_created", KeyFields: []string{"customer_id", "created_at"}, KeyTypes: []string{"asc", "desc"}, Sparse: true},
					{Name: "expires_at_1", KeyFields: []string{"expires_at"}, KeyTypes: []string{"asc"}, IsTTL: true, ExpireAfterSeconds: &ttl},
				},
			},
			{
				Database:       "orders",
				Collection:     "recent_logs",
				CollectionType: "collection",
				Capped:         true,
			},
			{
				Database:         "small_aux",
				Collection:       "meta",
				CollectionType:   "collection",
				DocumentCount:    100,
				LogicalBSONBytes: 100 << 10,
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
	if res.ConfigV1 == nil {
		t.Fatal("expected non-nil ConfigV1")
	}

	// Single databasePair selected (largest DB: orders) + advisory mentioning small_aux with --db flag.
	if len(res.ConfigV1.Schema.DatabasePairs) != 1 || res.ConfigV1.Schema.DatabasePairs[0].Source.Database != "orders" {
		t.Fatalf("unexpected v1 databasePairs: %+v", res.ConfigV1.Schema.DatabasePairs)
	}
	joinedAdv := strings.Join(res.Advisories, "\n")
	if !strings.Contains(joinedAdv, "small_aux") || !strings.Contains(joinedAdv, "--db <db>") || strings.Contains(joinedAdv, "--databases") {
		t.Errorf("expected multi-DB advisory mentioning small_aux and --db <db>, got: %v", res.Advisories)
	}
	if !strings.Contains(joinedAdv, "exceeding 1,500 bytes") || !strings.Contains(joinedAdv, "__.*__") {
		t.Errorf("expected advisories for oversized and reserved _id values, got: %v", res.Advisories)
	}
	if res.ConfigV1.Verify != nil {
		t.Errorf("expected Verify to be omitted until implemented, got %+v", res.ConfigV1.Verify)
	}

	pair := res.ConfigV1.Schema.DatabasePairs[0]
	if pair.Source.ConnectionStringFile != PlaceholderSourceURIFile || pair.Source.ConnectionString != "" {
		t.Errorf("starter v1 source should use connectionStringFile placeholder: %+v", pair.Source)
	}
	if pair.Collections == nil || len(pair.Collections.Include) != 0 || len(pair.Collections.Exclude) != 1 || pair.Collections.Exclude[0] != "recent_logs" {
		t.Errorf("expected only recent_logs in collections.exclude (with collections.include omitted): %+v", pair.Collections)
	}
	if pair.Indexes == nil || pair.Indexes.SyncAll || len(pair.Indexes.Include) != 3 {
		t.Fatalf("expected 3 explicit indexes.include entries, got %+v", pair.Indexes)
	}
	if res.ConfigV1.Backfill.Local.IDTypeForPartition != "mixed" {
		t.Errorf("idTypeForPartition = %q, want mixed", res.ConfigV1.Backfill.Local.IDTypeForPartition)
	}
	tr := res.ConfigV1.Schema.Transforms
	if tr == nil || tr.DocumentID == nil || tr.Fields == nil ||
		tr.DocumentID.UnsupportedType == nil || tr.DocumentID.Oversized != nil || tr.DocumentID.Reserved != nil ||
		tr.Fields.EmptyFieldName == nil || tr.Fields.LongNestedFieldName == nil {
		t.Fatalf("expected only runtime-supported transforms populated (unsupportedType, emptyFieldName, longNestedFieldName): %+v", tr)
	}

	// Write YAML and verify strict round-trip parse.
	dir := t.TempDir()
	yamlPath := filepath.Join(dir, "firesync_config.yaml")
	if err := WriteConfigV1File(yamlPath, res.ConfigV1, FormatConfigV1CommentHeader(res), false, false); err != nil {
		t.Fatalf("WriteConfigV1File(YAML): %v", err)
	}
	rawYAML, err := os.ReadFile(yamlPath)
	if err != nil {
		t.Fatalf("read yaml: %v", err)
	}
	if !strings.Contains(string(rawYAML), "key: {customer_id: 1, created_at: -1}") {
		t.Errorf("YAML output missing ordered compound index key:\n%s", string(rawYAML))
	}
	if _, err := config.ParseConfigV1Bytes(rawYAML, config.LoadOptions{}); err != nil {
		t.Fatalf("ParseConfigV1Bytes rejected generated YAML: %v", err)
	}

	// Anonymized capture must NOT leak stateDir, target.database, or secret file paths from ExistingConfigV1.
	anonCap := *cap
	anonCap.Anonymized = true
	existingV1 := &config.ConfigV1{
		SchemaVersion: config.SchemaVersionV1,
		Schema: config.SchemaConfigV1{
			StateDir: "/private/corp/state-dir",
			DatabasePairs: []config.DatabasePairV1{{
				Source: config.SourceEndpointV1{ConnectionStringFile: "/run/secrets/corp_src", Database: "other_db"},
				Target: config.TargetEndpointV1{ConnectionStringFile: "/run/secrets/corp_dst", Database: "corp-prod-firestore"},
			}},
		},
	}
	anonRes := Evaluate(&anonCap, Options{
		Host:             hostenv.HostProfile{VCPUs: 8, MemoryBytes: 32 << 30, NOFILEHard: 65536},
		ExistingConfigV1: existingV1,
	})
	if anonRes.ConfigV1.Schema.StateDir != config.DefaultStateDir {
		t.Errorf("anonymized ConfigV1 leaked stateDir: %q", anonRes.ConfigV1.Schema.StateDir)
	}
	anonPair := anonRes.ConfigV1.Schema.DatabasePairs[0]
	if anonPair.Target.Database != PlaceholderTargetDatabase ||
		anonPair.Source.ConnectionStringFile != PlaceholderSourceURIFile ||
		anonPair.Target.ConnectionStringFile != PlaceholderTargetURIFile {
		t.Errorf("anonymized ConfigV1 leaked existing config fields: %+v", anonPair)
	}

	// Non-anonymized capture with mismatched existing source.database must NOT copy unrelated target.database.
	nonAnonRes := Evaluate(cap, Options{
		Host:             hostenv.HostProfile{VCPUs: 8, MemoryBytes: 32 << 30, NOFILEHard: 65536},
		ExistingConfigV1: existingV1,
	})
	if nonAnonRes.ConfigV1.Schema.DatabasePairs[0].Target.Database != PlaceholderTargetDatabase {
		t.Errorf("mismatched existing source.database copied unrelated target.database: %q", nonAnonRes.ConfigV1.Schema.DatabasePairs[0].Target.Database)
	}

	// MergeIntoExistingConfigV1 must not panic when rec.ConfigV1 has nil optional blocks.
	merged, _, err := MergeIntoExistingConfigV1(existingV1, &Result{
		ConfigV1: &config.ConfigV1{SchemaVersion: config.SchemaVersionV1},
	})
	if err != nil || merged == nil {
		t.Fatalf("MergeIntoExistingConfigV1(partial rec.ConfigV1) = (%v, %v), want non-nil merged without panic", merged, err)
	}
}
