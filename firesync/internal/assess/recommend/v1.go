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
	"fmt"
	"path/filepath"
	"sort"
	"strings"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
)

func boolPtr(v bool) *bool { return &v }

// buildRecommendedConfigV1 constructs a schemaVersion 1 configuration
// separating the immutable migration contract (schema) from mutable runtime tuning.
// Starter credentials always use connectionStringFile placeholders (never raw secrets).
func buildRecommendedConfigV1(cap *schema.WorkloadCapture, ew extractedWorkload, cfg config.Config, opts Options) (*config.ConfigV1, []string) {
	var advisories []string
	wp := ew.summary
	anonymized := cap != nil && cap.Anonymized

	stateDir := config.DefaultStateDir
	schemaRef := config.DefaultV1SchemaRef
	srcURIFile := PlaceholderSourceURIFile
	dstURIFile := PlaceholderTargetURIFile
	targetDB := PlaceholderTargetDatabase
	onDup := config.OnDuplicateUpsert

	selected, skippedDBs := selectPrimaryDBPlan(ew, opts)
	if len(skippedDBs) > 0 && selected != nil {
		advisories = append(advisories, fmt.Sprintf(
			"FireSync schemaVersion 1 supports 1 databasePair per config file; generated config targets database %q. Generate separate configs for remaining migratable database(s) (%s) using --db <db>.",
			selected.name, strings.Join(skippedDBs, ", "),
		))
	}

	var existingPairV1 *config.DatabasePairV1
	if opts.ExistingConfigV1 != nil && !anonymized {
		if strings.TrimSpace(opts.ExistingConfigV1.Schema.StateDir) != "" {
			stateDir = opts.ExistingConfigV1.Schema.StateDir
		}
		if strings.TrimSpace(opts.ExistingConfigV1.SchemaRef) != "" {
			schemaRef = opts.ExistingConfigV1.SchemaRef
		}
		if len(opts.ExistingConfigV1.Schema.DatabasePairs) > 0 {
			existingPairV1 = &opts.ExistingConfigV1.Schema.DatabasePairs[0]
			if strings.TrimSpace(existingPairV1.Source.ConnectionStringFile) != "" {
				srcURIFile = existingPairV1.Source.ConnectionStringFile
			}
			if strings.TrimSpace(existingPairV1.Target.ConnectionStringFile) != "" {
				dstURIFile = existingPairV1.Target.ConnectionStringFile
			}
			if (selected == nil || existingPairV1.Source.Database == selected.name) && strings.TrimSpace(existingPairV1.Target.Database) != "" {
				targetDB = existingPairV1.Target.Database
			}
			if strings.TrimSpace(existingPairV1.Target.OnDuplicate) != "" {
				onDup = existingPairV1.Target.OnDuplicate
			}
		}
	}

	srcDB := PlaceholderSourceDatabase
	var collsV1 *config.CollectionsConfigV1
	var indexesV1 *config.IndexesSchemaConfigV1
	idTypeForPartition := "auto"

	if selected != nil {
		srcDB = selected.name
		idTypeForPartition = inferIDTypeForPartition(selected.idTypesSeen)

		if opts.ExistingConfig != nil && !anonymized && (existingPairV1 == nil || targetDB == PlaceholderTargetDatabase) {
			for _, ex := range opts.ExistingConfig.DatabasePairs {
				if ex.Source.Database == selected.name && strings.TrimSpace(ex.Target.Database) != "" {
					targetDB = ex.Target.Database
					break
				}
			}
		}

		if selected.hasExcludedOrRenamed {
			collsV1 = &config.CollectionsConfigV1{}
			if len(selected.excludedCollections) > 0 {
				excl := make([]string, 0, len(selected.excludedCollections))
				for _, e := range selected.excludedCollections {
					excl = append(excl, e.name)
				}
				sort.Strings(excl)
				collsV1.Exclude = excl
			}
			for _, m := range selected.migratableCollections {
				if m.needsRename {
					if collsV1.Rename == nil {
						collsV1.Rename = make(map[string]string)
					}
					collsV1.Rename[m.sourceName] = m.targetName
				}
			}
		}

		if selected.totalSecondaryIndexes > 0 {
			hasUnsupported := len(selected.unsupportedIndexNotes) > 0
			isSmallDB := selected.totalDocs < 1_000_000 && selected.totalLogicalBytes < (5<<30)
			if !hasUnsupported && !selected.hasUniqueIndexes && isSmallDB {
				indexesV1 = &config.IndexesSchemaConfigV1{SyncAll: true}
			} else if defs := buildIndexDefinitionsV1(selected.supportedIndexes); len(defs) > 0 {
				indexesV1 = &config.IndexesSchemaConfigV1{Include: defs}
			}
		}
	}

	transformsV1 := buildObservedTransformsV1(wp)
	if wp.HasOversizedIDs {
		advisories = append(advisories, "Sampled documents contain _id values exceeding 1,500 bytes; automatic oversized _id transforms are not yet implemented, so affected documents will be routed to the DLQ unless shortened at the source.")
	}
	if wp.HasReservedIDs {
		advisories = append(advisories, "Sampled documents contain Firestore-reserved __.*__ _id values; automatic reserved _id transforms are not yet implemented, so affected documents will be routed to the DLQ unless renamed at the source.")
	}

	v1 := &config.ConfigV1{
		SchemaRef:     schemaRef,
		SchemaVersion: config.SchemaVersionV1,
		Schema: config.SchemaConfigV1{
			StateDir: stateDir,
			DatabasePairs: []config.DatabasePairV1{
				{
					Source: config.SourceEndpointV1{
						ConnectionStringFile: srcURIFile,
						Database:             srcDB,
					},
					Target: config.TargetEndpointV1{
						ConnectionStringFile: dstURIFile,
						Database:             targetDB,
						OnDuplicate:          onDup,
					},
					Collections: collsV1,
					Indexes:     indexesV1,
				},
			},
			Transforms: transformsV1,
		},
		Indexes: &config.IndexesRuntimeConfigV1{
			Concurrency: cfg.IndexConcurrency,
		},
		Backfill: &config.BackfillConfigV1{
			Runner: config.BackfillRunnerLocal,
			Local: &config.BackfillLocalConfigV1{
				Workers:                 cfg.InitialMigrationWorkers,
				ReadBatchSize:           cfg.InitialReadBatchSize,
				WriteBatchSize:          cfg.InitialWriteBatchSize,
				MaxReadPartitions:       cfg.MaxReadPartitions,
				IDTypeForPartition:      idTypeForPartition,
				ConcurrentCollections:   cfg.ConcurrentCollections,
				ChannelBufferSize:       cfg.InitialChannelBufferSize,
				ParallelReadsEnabled:    boolPtr(cfg.ParallelReadsEnabled),
				MaxBackfillSplits:       cfg.MaxBackfillSplits,
				MinDocsPerPartition:     cfg.MinDocsPerPartition,
				MinDocsForParallelReads: cfg.MinDocsForParallelReads,
				SampleSize:              cfg.SampleSize,
				WorkersPerPartition:     cfg.WorkersPerPartition,
				RampUp: &config.BackfillRampUpV1{
					Enabled:             cfg.BackfillRampUp.Enabled,
					Strategy:            cfg.BackfillRampUp.Strategy,
					StartQps:            cfg.BackfillRampUp.StartQps,
					MaxQps:              cfg.BackfillRampUp.MaxQps,
					RampRatePerMin:      cfg.BackfillRampUp.RampRatePerMin,
					UpdateIntervalMs:    cfg.BackfillRampUp.UpdateIntervalMs,
					UseStaggeredWorkers: cfg.BackfillRampUp.UseStaggeredWorkers,
					WorkerDelayMs:       cfg.BackfillRampUp.WorkerDelayMs,
				},
			},
		},
		CDC: &config.CDCConfigV1{
			StreamPartitions:       cfg.IncrementalStreamPartitions,
			ReadBatchSize:          cfg.IncrementalReadBatchSize,
			WriteBatchSize:         cfg.IncrementalWriteBatchSize,
			Workers:                cfg.IncrementalWorkerCount,
			FlushIntervalMs:        cfg.FlushIntervalMs,
			ForceOrderedOperations: cfg.ForceOrderedOperations,
			GroupOpsByDistinctId:   cfg.GroupOpsByDistinctId,
			FullDocumentMode:       cfg.FullDocumentMode,
			IncomingQueueSize:      cfg.IncrementalIncomingQueueSize,
			ProcessingQueueSize:    cfg.IncrementalProcessingQueueSize,
			Checkpoint: &config.CDCCheckpointConfigV1{
				SaveThreshold:   cfg.SaveThreshold,
				IntervalMinutes: cfg.CheckpointIntervalMinutes,
			},
		},
		Retry: &config.RetryConfigV1{
			MaxRetries:           cfg.RetryConfig.MaxRetries,
			BaseDelayMs:          cfg.RetryConfig.BaseDelayMs,
			MaxDelayMs:           cfg.RetryConfig.MaxDelayMs,
			EnableBatchSplitting: boolPtr(cfg.RetryConfig.EnableBatchSplitting),
			MinBatchSize:         cfg.RetryConfig.MinBatchSize,
		},
		TargetPool: &config.TargetPoolConfigV1{
			MinSize:            cfg.TargetMinPoolSize,
			MaxSize:            cfg.TargetMaxPoolSize,
			MaxConnIdleSeconds: cfg.TargetMaxConnIdleSeconds,
		},
		Logging: &config.LoggingConfigV1{
			Level:                "info",
			StatsIntervalMinutes: cfg.StatsIntervalMinutes,
		},
		AllowInsecureTransport: cfg.AllowInsecureTransport,
	}

	return v1, advisories
}

func selectPrimaryDBPlan(ew extractedWorkload, opts Options) (*dbPlan, []string) {
	if len(ew.dbPlans) == 0 {
		return nil, nil
	}
	if len(ew.dbPlans) == 1 {
		p := ew.dbPlans[0]
		return &p, nil
	}

	// Prefer the database configured in --config when present.
	preferredDB := ""
	if opts.ExistingConfigV1 != nil && len(opts.ExistingConfigV1.Schema.DatabasePairs) > 0 {
		preferredDB = opts.ExistingConfigV1.Schema.DatabasePairs[0].Source.Database
	} else if opts.ExistingConfig != nil && len(opts.ExistingConfig.DatabasePairs) > 0 {
		preferredDB = opts.ExistingConfig.DatabasePairs[0].Source.Database
	}

	bestIdx := -1
	if preferredDB != "" {
		for i := range ew.dbPlans {
			if ew.dbPlans[i].name == preferredDB {
				bestIdx = i
				break
			}
		}
	}
	if bestIdx < 0 {
		bestIdx = 0
		for i := 1; i < len(ew.dbPlans); i++ {
			a, b := ew.dbPlans[i], ew.dbPlans[bestIdx]
			if a.totalLogicalBytes > b.totalLogicalBytes ||
				(a.totalLogicalBytes == b.totalLogicalBytes && a.totalDocs > b.totalDocs) {
				bestIdx = i
			}
		}
	}

	var skipped []string
	for i := range ew.dbPlans {
		if i != bestIdx {
			skipped = append(skipped, ew.dbPlans[i].name)
		}
	}
	sort.Strings(skipped)
	chosen := ew.dbPlans[bestIdx]
	return &chosen, skipped
}

func inferIDTypeForPartition(idTypes map[string]int) string {
	if len(idTypes) == 0 {
		return "auto"
	}
	hasObjectID := false
	hasNumeric := false
	hasOther := false
	for k, cnt := range idTypes {
		if cnt <= 0 {
			continue
		}
		switch strings.ToLower(strings.TrimSpace(k)) {
		case "objectid":
			hasObjectID = true
		case "int32", "int64", "double", "decimal128":
			hasNumeric = true
		default:
			hasOther = true
		}
	}
	switch {
	case hasObjectID && !hasNumeric && !hasOther:
		return "objectid"
	case hasNumeric && !hasObjectID && !hasOther:
		return "numeric"
	case (hasObjectID && hasNumeric) || hasOther:
		return "mixed"
	default:
		return "auto"
	}
}

func buildIndexDefinitionsV1(specs []dbIndexSpec) []config.IndexDefinitionV1 {
	defs := make([]config.IndexDefinitionV1, 0, len(specs))
	for _, sp := range specs {
		idx := sp.capture
		if strings.TrimSpace(idx.Name) == "" || len(idx.KeyFields) == 0 {
			continue
		}
		key := make(config.IndexKeySpec, 0, len(idx.KeyFields))
		for i, field := range idx.KeyFields {
			if strings.TrimSpace(field) == "" {
				continue
			}
			kt := "asc"
			if i < len(idx.KeyTypes) {
				kt = strings.ToLower(strings.TrimSpace(idx.KeyTypes[i]))
			}
			var val any
			switch kt {
			case "", "asc", "1":
				val = 1
			case "desc", "-1":
				val = -1
			default:
				val = kt
			}
			key = append(key, config.IndexKeyField{Field: field, Value: val})
		}
		if len(key) == 0 {
			continue
		}
		var exp *int64
		if idx.ExpireAfterSeconds != nil && *idx.ExpireAfterSeconds >= 0 {
			v := *idx.ExpireAfterSeconds
			exp = &v
		}
		defs = append(defs, config.IndexDefinitionV1{
			Collection:         sp.collection,
			Name:               idx.Name,
			Key:                key,
			Unique:             idx.Unique,
			Sparse:             idx.Sparse,
			ExpireAfterSeconds: exp,
			BuildTiming:        config.IndexBuildAfterBackfill,
		})
	}
	return defs
}

func buildObservedTransformsV1(wp WorkloadSummary) *config.TransformsConfigV1 {
	var docID *config.DocumentIDTransformsV1
	if wp.HasUnsupportedIDTypes {
		docID = &config.DocumentIDTransformsV1{
			OnPreserveFieldCollision: config.TransformActionDLQ,
			UnsupportedType: &config.IDTransformRuleV1{
				Action: config.TransformActionStringify,
				Prefix: config.DefaultUnsupportedIDPrefix,
			},
		}
	}

	var fields *config.FieldTransformsV1
	if wp.HasEmptyFieldNames || wp.HasNestedLongFieldNames {
		fields = &config.FieldTransformsV1{}
		if wp.HasEmptyFieldNames {
			fields.EmptyFieldName = &config.EmptyFieldNameTransformV1{
				Action: config.TransformActionDrop,
			}
		}
		if wp.HasNestedLongFieldNames {
			fields.LongNestedFieldName = &config.LongNestedFieldNameTransformV1{
				MaxLength: config.DefaultLongNestedFieldLen,
				Action:    config.TransformActionStringifyParent,
			}
		}
	}

	if docID == nil && fields == nil {
		return nil
	}
	return &config.TransformsConfigV1{
		DocumentID: docID,
		Fields:     fields,
	}
}

// FormatConfigV1CommentHeader builds a concise, credential-free YAML header comment
// for starter configs written by `firesync assess --config-out`.
func FormatConfigV1CommentHeader(rec *Result) string {
	var b strings.Builder
	b.WriteString("# yaml-language-server: $schema=./schemas/firesync-config.v1.schema.json\n")
	b.WriteString("# Generated by `firesync assess --recommend-config` (schemaVersion: 1).\n")
	if rec != nil {
		b.WriteString(fmt.Sprintf("# Sized for %d vCPU(s), source-impact=%s, VM fit=%s (recommended tier: %s).\n",
			rec.HostProfile.VCPUs, rec.SourceImpact, rec.RecommendedVM.FitStatus, rec.RecommendedVM.Tier))
		if len(rec.Config.DatabasePairs) > 0 && rec.Config.DatabasePairs[0].Source.ConnectionString != "" {
			b.WriteString(fmt.Sprintf("# Populate %s with your source URI (e.g. %s).\n",
				PlaceholderSourceURIFile, rec.Config.DatabasePairs[0].Source.ConnectionString))
		}
		b.WriteString(fmt.Sprintf("# Populate %s with your target Firestore URI (`gcloud firestore databases connection-string ...`).\n",
			PlaceholderTargetURIFile))
	}
	b.WriteString("# For local dev only, you may replace connectionStringFile with connectionString.\n\n")
	return b.String()
}

// MarshalAndValidateConfigV1 serializes cfg as YAML (default) or JSON (when asJSON is true)
// and validates strict schemaVersion 1 decoding, field constraints, and inline transport security.
func MarshalAndValidateConfigV1(cfg *config.ConfigV1, asJSON bool, commentHeader string) ([]byte, error) {
	if cfg == nil {
		return nil, fmt.Errorf("config must not be nil")
	}
	var raw []byte
	var err error
	if asJSON {
		raw, err = config.MarshalConfigV1JSON(cfg)
	} else {
		body, merr := config.MarshalConfigV1YAML(cfg)
		if merr != nil {
			return nil, merr
		}
		if commentHeader != "" {
			raw = append([]byte(commentHeader), body...)
		} else {
			raw = body
		}
	}
	if err != nil {
		return nil, err
	}
	if _, err := config.ParseConfigV1Bytes(raw, config.LoadOptions{}); err != nil {
		return nil, fmt.Errorf("strict schemaVersion 1 config validation failed: %w", err)
	}
	return raw, nil
}

// WriteConfigV1File validates and atomically writes cfg to path with 0600 permissions.
// Output format defaults to YAML and switches to JSON when path ends with ".json".
func WriteConfigV1File(path string, cfg *config.ConfigV1, commentHeader string, allowOverwrite, preserveMode bool) error {
	clean := filepath.Clean(path)
	asJSON := strings.EqualFold(filepath.Ext(clean), ".json")
	return WriteConfigV1FileWithFormat(clean, cfg, asJSON, commentHeader, allowOverwrite, preserveMode)
}

// WriteConfigV1FileWithFormat validates and atomically writes cfg to path in the
// explicitly requested format (JSON when asJSON is true, YAML otherwise).
func WriteConfigV1FileWithFormat(path string, cfg *config.ConfigV1, asJSON bool, commentHeader string, allowOverwrite, preserveMode bool) error {
	clean := filepath.Clean(path)
	raw, err := MarshalAndValidateConfigV1(cfg, asJSON, commentHeader)
	if err != nil {
		return err
	}
	return writeAtomicConfigBytes(clean, raw, allowOverwrite, preserveMode)
}

// MergeIntoExistingConfigV1 applies recommended runtime tuning and monotonic transform
// rules onto a deep copy of existing while preserving verbatim $schema, schema.stateDir,
// credentials (connectionStringFile or connectionString), database names, onDuplicate,
// collections, indexes, cdc.forceOrderedOperations, targetPool.maxConnIdleSeconds,
// logging.level, logging.file, verify, telemetry, and allowInsecureTransport.
func MergeIntoExistingConfigV1(existing *config.ConfigV1, rec *Result) (*config.ConfigV1, []ConfigDiffEntry, error) {
	if existing == nil {
		return nil, nil, fmt.Errorf("existing schemaVersion 1 config must not be nil")
	}
	if rec == nil || rec.ConfigV1 == nil {
		return nil, nil, fmt.Errorf("recommendation result with schemaVersion 1 config is required")
	}

	merged := existing.Clone()
	src := rec.ConfigV1
	var diffs []ConfigDiffEntry

	// indexes.concurrency
	if src.Indexes != nil {
		if merged.Indexes == nil {
			merged.Indexes = &config.IndexesRuntimeConfigV1{}
		}
		setField(&diffs, "indexes.concurrency", &merged.Indexes.Concurrency, src.Indexes.Concurrency, "Serialize Firestore index builds to avoid contention.")
	}

	// backfill.local
	if src.Backfill != nil && src.Backfill.Local != nil {
		if merged.Backfill == nil {
			merged.Backfill = &config.BackfillConfigV1{Runner: config.BackfillRunnerLocal}
		}
		if merged.Backfill.Runner == "" {
			merged.Backfill.Runner = config.BackfillRunnerLocal
		}
		if merged.Backfill.Local == nil {
			merged.Backfill.Local = &config.BackfillLocalConfigV1{}
		}
		ml := merged.Backfill.Local
		sl := src.Backfill.Local
		setField(&diffs, "backfill.local.workers", &ml.Workers, sl.Workers, "Sized to VM CPU and target pool budget.")
		setField(&diffs, "backfill.local.readBatchSize", &ml.ReadBatchSize, sl.ReadBatchSize, "Sized to document byte payload and VM tier.")
		setField(&diffs, "backfill.local.writeBatchSize", &ml.WriteBatchSize, sl.WriteBatchSize, "Sized to document byte payload (~512 KiB target batch).")
		setField(&diffs, "backfill.local.maxReadPartitions", &ml.MaxReadPartitions, sl.MaxReadPartitions, "Bounded by VM CPU, source pool cap, and source capacity.")
		setField(&diffs, "backfill.local.idTypeForPartition", &ml.IDTypeForPartition, sl.IDTypeForPartition, "Matches observed _id types in sampled documents.")
		setField(&diffs, "backfill.local.concurrentCollections", &ml.ConcurrentCollections, sl.ConcurrentCollections, "Sized to collection skew and VM CPU.")
		setField(&diffs, "backfill.local.channelBufferSize", &ml.ChannelBufferSize, sl.ChannelBufferSize, "Bounded to backfill RAM budget.")
		if sl.ParallelReadsEnabled != nil {
			setBoolPtrField(&diffs, "backfill.local.parallelReadsEnabled", &ml.ParallelReadsEnabled, *sl.ParallelReadsEnabled, "Enabled when largest collection meets parallel threshold.")
		}
		setField(&diffs, "backfill.local.maxBackfillSplits", &ml.MaxBackfillSplits, sl.MaxBackfillSplits, "Work-stealing range splits for largest collection.")
		setField(&diffs, "backfill.local.minDocsPerPartition", &ml.MinDocsPerPartition, sl.MinDocsPerPartition, "Minimum docs per backfill range split.")
		setField(&diffs, "backfill.local.minDocsForParallelReads", &ml.MinDocsForParallelReads, sl.MinDocsForParallelReads, "Minimum docs before parallel partitioning engages.")
		setField(&diffs, "backfill.local.sampleSize", &ml.SampleSize, sl.SampleSize, "Sized to split count and _id key distribution.")
		setField(&diffs, "backfill.local.workersPerPartition", &ml.WorkersPerPartition, sl.WorkersPerPartition, "Shared writers per reader cursor.")

		if sl.RampUp != nil {
			if ml.RampUp == nil {
				ml.RampUp = &config.BackfillRampUpV1{}
			}
			sru := sl.RampUp
			// Preserve any explicit user-configured maxQps ceiling; clamp startQps if needed.
			wantStartQps := sru.StartQps
			if ml.RampUp.MaxQps > 0 && wantStartQps > ml.RampUp.MaxQps {
				wantStartQps = ml.RampUp.MaxQps
			}
			setField(&diffs, "backfill.local.rampUp.enabled", &ml.RampUp.Enabled, sru.Enabled, "Protects target Firestore scaling during backfill start.")
			setField(&diffs, "backfill.local.rampUp.strategy", &ml.RampUp.Strategy, sru.Strategy, "Adaptive latency/error feedback ramp-up.")
			setField(&diffs, "backfill.local.rampUp.startQps", &ml.RampUp.StartQps, wantStartQps, "Initial backfill write QPS.")
			setField(&diffs, "backfill.local.rampUp.rampRatePerMin", &ml.RampUp.RampRatePerMin, sru.RampRatePerMin, "Backfill QPS ramp rate per minute.")
			setField(&diffs, "backfill.local.rampUp.updateIntervalMs", &ml.RampUp.UpdateIntervalMs, sru.UpdateIntervalMs, "Ramp-up recalculation cadence.")
			setField(&diffs, "backfill.local.rampUp.useStaggeredWorkers", &ml.RampUp.UseStaggeredWorkers, sru.UseStaggeredWorkers, "Use QPS limiter instead of staggered workers.")
			setField(&diffs, "backfill.local.rampUp.workerDelayMs", &ml.RampUp.WorkerDelayMs, sru.WorkerDelayMs, "No staggered worker delay when QPS throttler is active.")
		}
	}

	// cdc
	if src.CDC != nil {
		if merged.CDC == nil {
			merged.CDC = &config.CDCConfigV1{}
		}
		mc := merged.CDC
		sc := src.CDC
		setField(&diffs, "cdc.streamPartitions", &mc.StreamPartitions, sc.StreamPartitions, "Sized to design CDC write QPS and source headroom.")
		setField(&diffs, "cdc.readBatchSize", &mc.ReadBatchSize, sc.ReadBatchSize, "Sized to document payload and write rate.")
		setField(&diffs, "cdc.writeBatchSize", &mc.WriteBatchSize, sc.WriteBatchSize, "Sized to document payload and CDC latency target.")
		setField(&diffs, "cdc.workers", &mc.Workers, sc.Workers, "Bounded to VM RAM budget.")
		setField(&diffs, "cdc.incomingQueueSize", &mc.IncomingQueueSize, sc.IncomingQueueSize, "Bounded to VM RAM budget.")
		setField(&diffs, "cdc.processingQueueSize", &mc.ProcessingQueueSize, sc.ProcessingQueueSize, "Bounded to VM RAM budget.")
		setField(&diffs, "cdc.groupOpsByDistinctId", &mc.GroupOpsByDistinctId, sc.GroupOpsByDistinctId, "Optimizes CDC batching for updates and multi-collection workloads.")
		setField(&diffs, "cdc.flushIntervalMs", &mc.FlushIntervalMs, sc.FlushIntervalMs, "Balances CDC latency and batching efficiency.")

		wantFDM := mergeFullDocumentMode(mc.FullDocumentMode, sc.FullDocumentMode)
		setField(&diffs, "cdc.fullDocumentMode", &mc.FullDocumentMode, wantFDM, "Matches source MongoDB version and changeStreamPreAndPostImages availability.")

		if sc.Checkpoint != nil {
			if mc.Checkpoint == nil {
				mc.Checkpoint = &config.CDCCheckpointConfigV1{}
			}
			setField(&diffs, "cdc.checkpoint.saveThreshold", &mc.Checkpoint.SaveThreshold, sc.Checkpoint.SaveThreshold, "Balances checkpoint frequency with write volume.")
			setField(&diffs, "cdc.checkpoint.intervalMinutes", &mc.Checkpoint.IntervalMinutes, sc.Checkpoint.IntervalMinutes, "Periodic checkpoint flush interval.")
		}
	}

	// retry
	if src.Retry != nil {
		if merged.Retry == nil {
			merged.Retry = &config.RetryConfigV1{}
		}
		setField(&diffs, "retry.maxRetries", &merged.Retry.MaxRetries, src.Retry.MaxRetries, "Retry attempts per failed batch.")
		setField(&diffs, "retry.baseDelayMs", &merged.Retry.BaseDelayMs, src.Retry.BaseDelayMs, "Initial retry backoff delay.")
		setField(&diffs, "retry.maxDelayMs", &merged.Retry.MaxDelayMs, src.Retry.MaxDelayMs, "Maximum retry backoff delay.")
		if src.Retry.EnableBatchSplitting != nil {
			setBoolPtrField(&diffs, "retry.enableBatchSplitting", &merged.Retry.EnableBatchSplitting, *src.Retry.EnableBatchSplitting, "Split batches on contention errors.")
		}
		setField(&diffs, "retry.minBatchSize", &merged.Retry.MinBatchSize, src.Retry.MinBatchSize, "Minimum split batch size.")
	}

	// targetPool (preserve maxConnIdleSeconds)
	if src.TargetPool != nil {
		if merged.TargetPool == nil {
			merged.TargetPool = &config.TargetPoolConfigV1{}
		}
		setField(&diffs, "targetPool.minSize", &merged.TargetPool.MinSize, src.TargetPool.MinSize, "Warmed target connections.")
		setField(&diffs, "targetPool.maxSize", &merged.TargetPool.MaxSize, src.TargetPool.MaxSize, "Covers peak backfill/CDC writers within OS FD limit.")
	}

	// logging (preserve level and file; update statsIntervalMinutes)
	if src.Logging != nil {
		if merged.Logging == nil {
			merged.Logging = &config.LoggingConfigV1{Level: "info"}
		}
		setField(&diffs, "logging.statsIntervalMinutes", &merged.Logging.StatsIntervalMinutes, src.Logging.StatsIntervalMinutes, "Stats logging cadence.")
	}

	// Monotonic schema.transforms: populate detected remediation rules only when unset,
	// never weakening or overwriting an explicit user transform policy.
	if src.Schema.Transforms != nil {
		mergeMonotonicTransformsV1(&diffs, merged, src.Schema.Transforms)
	}

	return merged, diffs, nil
}

func setBoolPtrField(diffs *[]ConfigDiffEntry, field string, dst **bool, want bool, reason string) {
	if *dst == nil || **dst != want {
		var oldVal any
		if *dst != nil {
			oldVal = **dst
		}
		*diffs = append(*diffs, ConfigDiffEntry{
			Field:    field,
			OldValue: oldVal,
			NewValue: want,
			Reason:   reason,
		})
	}
	v := want
	*dst = &v
}

func mergeMonotonicTransformsV1(diffs *[]ConfigDiffEntry, merged *config.ConfigV1, src *config.TransformsConfigV1) {
	ensureTransforms := func() *config.TransformsConfigV1 {
		if merged.Schema.Transforms == nil {
			merged.Schema.Transforms = &config.TransformsConfigV1{}
		}
		return merged.Schema.Transforms
	}
	if src.DocumentID != nil {
		ensureDocID := func() *config.DocumentIDTransformsV1 {
			tr := ensureTransforms()
			if tr.DocumentID == nil {
				tr.DocumentID = &config.DocumentIDTransformsV1{
					OnPreserveFieldCollision: config.TransformActionDLQ,
				}
			}
			return tr.DocumentID
		}
		if src.DocumentID.UnsupportedType != nil {
			d := ensureDocID()
			if d.UnsupportedType == nil {
				u := *src.DocumentID.UnsupportedType
				d.UnsupportedType = &u
				*diffs = append(*diffs, ConfigDiffEntry{
					Field:    "schema.transforms.documentId.unsupportedType.action",
					OldValue: nil,
					NewValue: u.Action,
					Reason:   "Sampled documents contain unsupported _id types.",
				})
			}
		}
	}
	if src.Fields != nil {
		ensureFields := func() *config.FieldTransformsV1 {
			tr := ensureTransforms()
			if tr.Fields == nil {
				tr.Fields = &config.FieldTransformsV1{}
			}
			return tr.Fields
		}
		if src.Fields.EmptyFieldName != nil {
			f := ensureFields()
			if f.EmptyFieldName == nil {
				e := *src.Fields.EmptyFieldName
				f.EmptyFieldName = &e
				*diffs = append(*diffs, ConfigDiffEntry{
					Field:    "schema.transforms.fields.emptyFieldName.action",
					OldValue: nil,
					NewValue: e.Action,
					Reason:   "Sampled documents contain empty field names.",
				})
			}
		}
		if src.Fields.LongNestedFieldName != nil {
			f := ensureFields()
			if f.LongNestedFieldName == nil {
				l := *src.Fields.LongNestedFieldName
				f.LongNestedFieldName = &l
				*diffs = append(*diffs, ConfigDiffEntry{
					Field:    "schema.transforms.fields.longNestedFieldName.action",
					OldValue: nil,
					NewValue: l.Action,
					Reason:   "Sampled nested documents contain field names > 1,000 bytes.",
				})
			}
		}
	}
}
