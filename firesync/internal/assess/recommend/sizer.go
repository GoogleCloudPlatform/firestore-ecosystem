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
	"math"
	"slices"
	"strings"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/hostenv"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/firesyncrules"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
)

const (
	// FireSync's migrator opens a hardcoded 256-connection source MongoDB pool per database pair
	// (pkg/migration/migrator.go). Reserve 56 connections for heartbeats, metadata, and streams.
	hardcodedSourcePoolMax     = 256
	safeSourcePoolCapPerPair   = 200
	firesyncTargetOpenFileMax  = uint64(65536)
	reservedProcessFDs         = 256
	defaultUnknownMemoryBytes  = int64(8) << 30 // Conservative 8 GiB fallback if OS RAM unavailable
	goChanInterfaceSlotBytes   = int64(16)
	goChanPointerSlotBytes     = int64(8)
	goChanQueueEventSlotBytes  = int64(72)
	goWorkerGoroutineBaseBytes = int64(16 * 1024) // 2 goroutines * ~8 KiB baseline stack
	minRecommendedOplogSeconds = int64(24 * 3600)
)

// Evaluate produces a workload-, source-capacity-, and VM-aware FireSync migration
// configuration recommendation alongside resource budgets, VM fit advice, rationales,
// and operational advisories.
func Evaluate(cap *schema.WorkloadCapture, opts Options) *Result {
	impact := opts.SourceImpact
	if impact == "" {
		impact = SourceImpactBalanced
	}

	ew := extractWorkload(cap, opts)
	wp := ew.summary

	vmAdvice := recommendProvisionedVM(wp, opts.SourceCapacity, impact)

	host := opts.Host
	usingRecommendedHost := !opts.AssessMigrationVM && host.VCPUs <= 0
	if usingRecommendedHost {
		host = hostenv.HostProfile{
			VCPUs:         vmAdvice.MinVCPUs,
			MemoryBytes:   int64(vmAdvice.MinMemoryGiB) << 30,
			DiskFreeBytes: int64(vmAdvice.RecommendedDiskGiB) << 30,
			NOFILESoft:    65536,
			NOFILEHard:    65536,
			Source:        hostenv.SourceRecommendedVM,
		}
		vmAdvice.FitStatus = VMFitRecommended
	} else {
		if host.VCPUs <= 0 {
			host.VCPUs = 1
		} else if host.VCPUs > 65536 {
			host.VCPUs = 65536
		}
		if host.Source == "" {
			host.Source = hostenv.SourceDetected
		}
		vmAdvice = applyMigrationVMFit(vmAdvice, host)
	}

	res := &Result{
		HostProfile:     host,
		SourceCapacity:  cloneSourceCapacity(opts.SourceCapacity),
		SourceImpact:    string(impact),
		WorkloadProfile: wp,
	}

	// 1. Compute hard VM RAM, file-descriptor, and disk budgets.
	budget, budgetAdvisories := computeResourceBudgets(host, wp)
	res.Advisories = append(res.Advisories, budgetAdvisories...)

	// 2. Compute document-size- and index-amplification-aware read/write batch sizes.
	initWriteBatch := sizeInitialWriteBatch(wp.EffectiveDocBytes, wp.AvgIndexMutationsPerDoc)
	initReadBatch := sizeInitialReadBatch(wp.EffectiveDocBytes, initWriteBatch, host.VCPUs)
	incWriteBatch := sizeIncrementalWriteBatch(wp.EffectiveDocBytes, wp.DesignWriteQPS, wp.AvgIndexMutationsPerDoc)
	incReadBatch := sizeIncrementalReadBatch(wp.EffectiveDocBytes, incWriteBatch, wp.DesignWriteQPS)

	// 3. Compute backfill parallelism, partitioning, ramp-up, and channel buffers.
	minDocsForParallel := 50000
	minDocsPerPartition := 10000
	if wp.MaxCollectionDocs >= 10000 && wp.MaxCollectionDocs < 50000 && wp.MaxCollectionBytes >= (1<<30) {
		minDocsForParallel = 10000
		minDocsPerPartition = 2000
	}
	parallelEnabled := wp.MaxCollectionDocs >= int64(minDocsForParallel) && host.VCPUs >= 2

	concurrentColls := sizeConcurrentCollections(ew, host.VCPUs, parallelEnabled, impact)
	maxReadPartitions, sourceCappedReads := sizeMaxReadPartitions(wp, host.VCPUs, concurrentColls, minDocsPerPartition, parallelEnabled, impact)
	if sourceCappedReads {
		budget.SourceConstrained = true
	}

	workersPerPart, initWorkers, initChanBuf, backfillPeakBytes, bfMemClamped, bfFDClamped := sizeBackfillWritersAndBuffers(
		host.VCPUs, budget.UsableMemoryBytes, budget.MaxTargetPoolByFD,
		concurrentColls, maxReadPartitions, initWriteBatch, wp.EffectiveDocBytes, parallelEnabled,
	)
	budget.EstimatedBackfillPeakBytes = backfillPeakBytes
	if bfMemClamped {
		budget.MemoryClamped = true
	}
	if bfFDClamped {
		budget.FDClamped = true
	}

	maxBackfillSplits := sizeMaxBackfillSplits(wp.MaxCollectionDocs, minDocsPerPartition, maxReadPartitions, parallelEnabled)
	sampleSize := sizeSampleSize(maxBackfillSplits, wp.HasNonObjectIDKeys || wp.HasMixedIDTypes)
	rampUp := sizeBackfillRampUp(wp, host.VCPUs)

	// 4. Compute CDC stream partitions, memory-bounded workers/queues, batching & checkpointing.
	fullDocMode := selectFullDocumentMode(wp)
	streamPartitions, sourceCappedCDC := sizeIncrementalStreamPartitions(wp, host.VCPUs, impact, fullDocMode)
	if sourceCappedCDC {
		budget.SourceConstrained = true
	}

	numLivePairs := max(1, wp.DatabasesCount)
	incWorkers, incInQ, incProcQ, cdcStaticBytes, cdcPeakBytes, cdcMemClamped := sizeCDCWorkersAndQueues(
		host.VCPUs, budget.UsableMemoryBytes, budget.MaxTargetPoolByFD, numLivePairs, streamPartitions,
		wp.DesignWriteQPS, incWriteBatch, wp.EffectiveDocBytes,
	)
	budget.EstimatedCDCStaticChanBytes = cdcStaticBytes
	budget.EstimatedCDCPeakBytes = cdcPeakBytes
	if cdcMemClamped {
		budget.MemoryClamped = true
	}

	groupByDistinctID := wp.DesignWriteQPS >= 500 || wp.UpdateReplaceFraction >= 0.15 || wp.MigratableCollections > 1
	flushIntervalMs := sizeFlushIntervalMs(wp.DesignWriteQPS)
	saveThreshold := sizeSaveThreshold(wp)
	checkpointIntervalMin := 5
	if wp.OplogWindowSeconds > 0 && wp.OplogWindowSeconds < minRecommendedOplogSeconds {
		checkpointIntervalMin = 2
	}
	statsIntervalMin := 5
	if wp.TotalDocuments >= 1_000_000 || wp.DesignWriteQPS >= 500 {
		statsIntervalMin = 1
	}

	// 5. Target connection pool sized to peak backfill + CDC concurrency, bounded by RLIMIT_NOFILE.
	backfillWriterDemand := concurrentColls * initWorkers
	if parallelEnabled {
		backfillWriterDemand = concurrentColls * maxReadPartitions * workersPerPart
	}
	cdcConnDemand := incWorkers
	if qpsConns := math.Ceil(wp.DesignWriteQPS / 25.0); qpsConns < float64(incWorkers) {
		cdcConnDemand = max(32, int(qpsConns))
	}
	rawTargetMax := roundUpPoolSize(max(backfillWriterDemand, cdcConnDemand))
	targetMaxPool := clampInt(rawTargetMax, 32, min(1536, budget.MaxTargetPoolByFD))
	if rawTargetMax > budget.MaxTargetPoolByFD {
		budget.FDClamped = true
	}
	targetMinPool := clampInt(targetMaxPool/2, 16, min(512, targetMaxPool))

	// 6. Retry and compatibility data transforms.
	isLargeMigration := wp.TotalDocuments >= 1_000_000 || wp.TotalLogicalBSONBytes >= (10<<30) || wp.DesignWriteQPS >= 500
	retryCfg := config.RetryConfig{
		MaxRetries:           5,
		BaseDelayMs:          100,
		MaxDelayMs:           5000,
		EnableBatchSplitting: true,
		MinBatchSize:         max(1, min(10, initWriteBatch)),
		ConvertInvalidIds:    true,
	}
	if isLargeMigration {
		retryCfg.MaxRetries = 10
		retryCfg.BaseDelayMs = 200
		retryCfg.MaxDelayMs = 10000
	}

	// 7. Build required databasePairs (always credential-scrubbed placeholders in Result.Config).
	pairs, reqInputs, pairAdvisories := buildRecommendedDatabasePairs(cap, ew, opts)
	res.RequiredUserInputs = append(res.RequiredUserInputs, reqInputs...)
	res.Advisories = append(res.Advisories, pairAdvisories...)

	cfg := config.Config{
		DatabasePairs:                     pairs,
		SaveThreshold:                     saveThreshold,
		CheckpointIntervalMinutes:         checkpointIntervalMin,
		ForceOrderedOperations:            false,
		FlushIntervalMs:                   flushIntervalMs,
		TargetMaxConnIdleSeconds:          0,
		TargetMinPoolSize:                 targetMinPool,
		TargetMaxPoolSize:                 targetMaxPool,
		IndexConcurrency:                  1,
		InitialReadBatchSize:              initReadBatch,
		InitialWriteBatchSize:             initWriteBatch,
		InitialChannelBufferSize:          initChanBuf,
		InitialMigrationWorkers:           initWorkers,
		ConcurrentCollections:             concurrentColls,
		IncrementalReadBatchSize:          incReadBatch,
		IncrementalStreamPartitions:       streamPartitions,
		IncrementalWriteBatchSize:         incWriteBatch,
		IncrementalWorkerCount:            incWorkers,
		StatsIntervalMinutes:              statsIntervalMin,
		GroupOpsByDistinctId:              groupByDistinctID,
		IncrementalIncomingQueueSize:      incInQ,
		IncrementalProcessingQueueSize:    incProcQ,
		ParallelReadsEnabled:              parallelEnabled,
		MaxReadPartitions:                 maxReadPartitions,
		MaxBackfillSplits:                 maxBackfillSplits,
		MinDocsPerPartition:               minDocsPerPartition,
		MinDocsForParallelReads:           minDocsForParallel,
		SampleSize:                        sampleSize,
		WorkersPerPartition:               workersPerPart,
		IDTypeForPartition:                "auto",
		BackfillRampUp:                    rampUp,
		RetryConfig:                       retryCfg,
		DropEmptyFieldNames:               wp.HasEmptyFieldNames,
		ConvertLongFieldNamesInNestedDocs: wp.HasNestedLongFieldNames,
		FullDocumentMode:                  fullDocMode,
		AllowInsecureTransport:            opts.AllowInsecureTransport,
	}

	res.ResourceBudget = budget
	res.Config = cfg
	res.RecommendedVM = vmAdvice
	res.ParameterRationale = buildParameterRationales(cfg, wp, host, budget, impact)
	res.Advisories = append(res.Advisories, buildOperationalAdvisories(cap, wp, host, budget, res.RecommendedVM, opts.SourceURIHint)...)
	return res
}

func computeResourceBudgets(host hostenv.HostProfile, wp WorkloadSummary) (ResourceBudget, []string) {
	var advisories []string
	memBytes := host.MemoryBytes
	if memBytes <= 0 {
		memBytes = defaultUnknownMemoryBytes
		advisories = append(advisories, "Assessed migration VM RAM could not be detected; sized conservatively for 8 GiB RAM.")
	}
	memFactor := 0.65
	if memBytes <= (2 << 30) {
		memFactor = 0.50
	}
	usableMem := int64(float64(memBytes) * memFactor)

	const maxEffectiveFDs = uint64(1 << 20)
	effectiveMaxFDs := firesyncTargetOpenFileMax
	if host.NOFILEHard > 0 && host.NOFILEHard < effectiveMaxFDs {
		effectiveMaxFDs = host.NOFILEHard
	}
	if host.NOFILESoft > effectiveMaxFDs {
		effectiveMaxFDs = host.NOFILESoft
	}
	if effectiveMaxFDs > maxEffectiveFDs {
		effectiveMaxFDs = maxEffectiveFDs
	}
	numPairs := max(1, wp.DatabasesCount)
	availFDs := int(effectiveMaxFDs) - reservedProcessFDs
	if availFDs < 64 {
		availFDs = 64
	}
	perPairFDs := availFDs / numPairs
	maxTargetPoolByFD := perPairFDs - hardcodedSourcePoolMax
	if maxTargetPoolByFD < 32 {
		// On very tight FD ceilings (e.g. 1024), allocate half of remaining FDs to target pool.
		maxTargetPoolByFD = max(32, perPairFDs/2)
	}
	if maxTargetPoolByFD > 2048 {
		maxTargetPoolByFD = 2048
	}

	// Disk budget: checkpoints + logs + DLQ headroom (~2% of logical BSON, clamped to [10 GiB, 500 GiB]).
	diskNeeded := int64(10) << 30
	if twoPct := wp.TotalLogicalBSONBytes / 50; twoPct > diskNeeded {
		diskNeeded = twoPct
	}
	if diskNeeded > (500 << 30) {
		diskNeeded = 500 << 30
	}

	return ResourceBudget{
		UsableMemoryBytes:        usableMem,
		SourcePoolCapPerPair:     safeSourcePoolCapPerPair,
		MaxTargetPoolByFD:        maxTargetPoolByFD,
		EstimatedDiskNeededBytes: diskNeeded,
	}, advisories
}

func sizeInitialWriteBatch(effDocBytes int64, avgIdxMutationsPerDoc float64) int {
	if effDocBytes > (2 << 20) {
		return 1
	}
	raw := int((512 * 1024) / max(int64(1), effDocBytes))
	if avgIdxMutationsPerDoc > 4 {
		// Keep total Firestore index mutations per InsertMany RPC bounded (~1024 mutations/batch).
		byIdx := max(1, int(math.Floor(1024.0/avgIdxMutationsPerDoc)))
		if byIdx < raw {
			raw = byIdx
		}
	}
	return floorFriendlyBatch(clampInt(raw, 1, 128))
}

func sizeInitialReadBatch(effDocBytes int64, writeBatch, vcpus int) int {
	maxCap := 8192
	if vcpus >= 32 {
		maxCap = 12000
	} else if vcpus >= 16 {
		maxCap = 10000
	}
	byPayload := int((16 * 1024 * 1024) / max(int64(1), effDocBytes))
	low := min(maxCap, max(16, writeBatch*4))
	val := clampInt(byPayload, low, maxCap)
	return clampInt(val, 16, 12000)
}

func sizeIncrementalWriteBatch(effDocBytes int64, designWPS, avgIdxMutationsPerDoc float64) int {
	if effDocBytes > (2 << 20) {
		return 1
	}
	maxCap := 128
	if designWPS >= 1000 {
		maxCap = 64
	}
	raw := int((256 * 1024) / max(int64(1), effDocBytes))
	if avgIdxMutationsPerDoc > 4 {
		byIdx := max(1, int(math.Floor(512.0/avgIdxMutationsPerDoc)))
		if byIdx < raw {
			raw = byIdx
		}
	}
	return floorFriendlyBatch(clampInt(raw, 1, maxCap))
}

func sizeIncrementalReadBatch(effDocBytes int64, incWriteBatch int, designWPS float64) int {
	maxCap := 8192
	if designWPS >= 5000 {
		maxCap = 12000
	}
	byPayload := int((16 * 1024 * 1024) / max(int64(1), effDocBytes))
	low := min(maxCap, max(64, incWriteBatch*4))
	return clampInt(byPayload, low, maxCap)
}

func sizeConcurrentCollections(ew extractedWorkload, vcpus int, parallelEnabled bool, impact SourceImpact) int {
	maxColls := 0
	for _, dp := range ew.dbPlans {
		if len(dp.migratableCollections) > maxColls {
			maxColls = len(dp.migratableCollections)
		}
	}
	if maxColls <= 1 {
		return 1
	}
	// When 1-2 massive collections hold >=80% of data and parallel reads are active,
	// focus reader/writer concurrency on the dominant collection(s) rather than fragmenting pools.
	if parallelEnabled && ew.summary.LargestCollectionShare >= 0.80 {
		if vcpus >= 32 && impact == SourceImpactHigh && maxColls >= 2 {
			return 2
		}
		return 1
	}
	capByCPU := max(2, vcpus/2)
	if impact == SourceImpactLow {
		capByCPU = min(capByCPU, 4)
	}
	if maxColls >= 8 {
		return clampInt(min(maxColls, capByCPU), 2, 16)
	}
	return clampInt(min(maxColls, capByCPU), 1, 4)
}

func sizeMaxReadPartitions(wp WorkloadSummary, vcpus, concurrentColls, minDocsPerPart int, parallelEnabled bool, impact SourceImpact) (int, bool) {
	if !parallelEnabled {
		return clampInt(min(vcpus, 8), 2, 8), false
	}

	// 1. Data-driven maximum useful partitions.
	dataCap := 128
	if wp.MaxCollectionDocs > 0 && minDocsPerPart > 0 {
		splits := int(wp.MaxCollectionDocs / int64(minDocsPerPart))
		if splits < 2 {
			splits = 2
		}
		if splits < dataCap {
			dataCap = splits
		}
	}

	// 2. VM CPU bound.
	cpuMult := 1.0
	switch impact {
	case SourceImpactLow:
		cpuMult = 0.5
	case SourceImpactHigh:
		cpuMult = 1.5
	}
	vmCap := clampInt(int(math.Round(float64(vcpus)*cpuMult)), 2, 128)
	if impact == SourceImpactHigh && vcpus >= 64 && wp.SecondaryCount >= 2 {
		vmCap = 128
	}

	// 3. Hardcoded FireSync source pool cap (256 maxPoolSize -> <= 200 active readers across concurrentCollections).
	poolCap := max(2, safeSourcePoolCapPerPair/max(1, concurrentColls))

	// 4. Source cluster capacity bound (connections, CPU cores, shards/secondaries).
	sourceCap := 128
	if wp.hasConnHeadroom() {
		connShare := 0.25
		if impact == SourceImpactLow {
			connShare = 0.15
		} else if impact == SourceImpactHigh {
			connShare = 0.40
		}
		connBudget := int(float64(wp.SourceMinConnectionsAvail) * connShare)
		byConn := max(2, connBudget/max(1, concurrentColls))
		if byConn < sourceCap {
			sourceCap = byConn
		}
	}
	if wp.SourceMinCPUCores > 0 {
		shards := max(1, wp.ShardCount)
		secFactor := 1.0
		if wp.SecondaryCount >= 2 {
			secFactor = 1.5
		}
		byCPU := max(2, int(math.Round(float64(wp.SourceMinCPUCores*shards)*secFactor*cpuMult))/max(1, concurrentColls))
		if byCPU < sourceCap {
			sourceCap = byCPU
		}
	} else {
		// Topology-only fallback when hostInfo is unavailable.
		shards := max(1, wp.ShardCount)
		readNodes := shards * (1 + min(wp.SecondaryCount, 2))
		perNode := 16
		if impact == SourceImpactLow {
			perNode = 8
		} else if impact == SourceImpactHigh {
			perNode = 32
		}
		if wp.IsAtlas && wp.SecondaryCount <= 1 && impact != SourceImpactHigh {
			perNode = min(perNode, 12)
		}
		byTopo := max(2, (readNodes*perNode)/max(1, concurrentColls))
		if byTopo < sourceCap {
			sourceCap = byTopo
		}
	}

	// Throttle parallel Find() scans when live WiredTiger cache or read tickets show saturation.
	if wp.SourceMaxWTCacheFillRatio >= 0.80 || wp.SourceMaxWTDirtyRatio >= 0.15 {
		sourceCap = max(2, sourceCap/2)
	}
	if wp.hasReadTickets() && wp.SourceMinReadTicketsAvail < 32 {
		byTickets := max(2, int(wp.SourceMinReadTicketsAvail)/4/max(1, concurrentColls))
		if byTickets < sourceCap {
			sourceCap = byTickets
		}
	}

	unconstrained := min(dataCap, min(vmCap, poolCap))
	chosen := min(unconstrained, sourceCap)
	sourceConstrained := sourceCap < unconstrained
	return floorCleanPartitionCount(clampInt(chosen, 2, 128)), sourceConstrained
}

func sizeBackfillWritersAndBuffers(
	vcpus int,
	usableMemBytes int64,
	maxTargetPoolByFD int,
	concurrentColls, maxReadPartitions, writeBatch int,
	effDocBytes int64,
	parallelEnabled bool,
) (workersPerPart, initWorkers, chanBuf int, peakBytes int64, memClamped, fdClamped bool) {
	// Sequential collection writer count (used for collections below minDocsForParallelReads).
	initWorkers = clampInt(vcpus, 4, 32)
	if maxPerColl := max(2, maxTargetPoolByFD/max(1, concurrentColls)); initWorkers > maxPerColl {
		initWorkers = maxPerColl
		fdClamped = true
	}

	// Parallel shared writer pool: total = concurrentColls * maxReadPartitions * workersPerPart.
	unclampedWriters := clampInt(vcpus*16, 16, 1536)
	targetTotalWriters := unclampedWriters
	if targetTotalWriters > maxTargetPoolByFD {
		targetTotalWriters = max(16, maxTargetPoolByFD)
		fdClamped = true
	}
	activeReaders := max(1, concurrentColls*maxReadPartitions)
	workersPerPart = clampInt(targetTotalWriters/activeReaders, 2, 16)

	// Initial channel buffer size per reader (pkg/migration/backfill_parallel.go:270).
	switch {
	case vcpus >= 64 && usableMemBytes >= (128<<30):
		chanBuf = 64
	case vcpus >= 32 && usableMemBytes >= (32<<30):
		chanBuf = 32
	case vcpus >= 8 && usableMemBytes >= (8<<30):
		chanBuf = 16
	default:
		chanBuf = 8
	}

	// Enforce backfill memory ceiling <= 40% of usable VM RAM (accounting for ~2.5x Go bson.D decode expansion).
	bfBudget := int64(float64(usableMemBytes) * 0.40)
	if bfBudget < (64 << 20) {
		bfBudget = 64 << 20
	}
	batchMemBytes := max(int64(4096), int64(float64(int64(writeBatch)*effDocBytes)*2.5))

	estimatePeak := func(wpp, iw, cb int) int64 {
		if !parallelEnabled {
			return int64(concurrentColls) * int64(cb+iw) * batchMemBytes
		}
		totalW := concurrentColls * maxReadPartitions * wpp
		totalSlots := concurrentColls * maxReadPartitions * cb
		return int64(totalSlots+totalW) * batchMemBytes
	}

	peakBytes = estimatePeak(workersPerPart, initWorkers, chanBuf)
	for peakBytes > bfBudget && (chanBuf > 4 || workersPerPart > 2 || initWorkers > 2) {
		memClamped = true
		switch {
		case chanBuf > 4:
			chanBuf = max(4, chanBuf/2)
		case workersPerPart > 2:
			workersPerPart = max(2, workersPerPart-1)
		case initWorkers > 2:
			initWorkers = max(2, initWorkers/2)
		}
		peakBytes = estimatePeak(workersPerPart, initWorkers, chanBuf)
	}
	return workersPerPart, initWorkers, chanBuf, peakBytes, memClamped, fdClamped
}

func sizeMaxBackfillSplits(maxCollDocs int64, minDocsPerPart, maxReadPartitions int, parallelEnabled bool) int {
	base := maxReadPartitions * 16
	if !parallelEnabled {
		return max(16, base)
	}
	target := base
	switch {
	case maxCollDocs >= 100_000_000:
		target = clampInt(max(maxReadPartitions*64, 4096), base, 8192)
	case maxCollDocs >= 10_000_000:
		target = clampInt(max(maxReadPartitions*32, 1024), base, 4096)
	default:
		target = clampInt(base, 16, 1024)
	}
	if maxCollDocs > 0 && minDocsPerPart > 0 {
		byDocs := int(maxCollDocs / int64(minDocsPerPart))
		if byDocs >= maxReadPartitions && byDocs < target {
			target = byDocs
		}
	}
	return max(maxReadPartitions, target)
}

func sizeSampleSize(maxBackfillSplits int, nonUniformIDs bool) int {
	mult := 8
	if nonUniformIDs {
		mult = 16
	}
	return clampInt(maxBackfillSplits*mult, 1000, 50000)
}

func sizeBackfillRampUp(wp WorkloadSummary, vcpus int) config.BackfillRampUpConfig {
	startQPS := 1000.0
	rampRate := 5000.0
	switch {
	case (wp.TotalDocuments >= 50_000_000 || wp.TotalLogicalBSONBytes >= (50<<30)) && vcpus >= 32:
		startQPS = 5000.0
		rampRate = 15000.0
	case wp.TotalDocuments >= 1_000_000 || wp.TotalLogicalBSONBytes >= (5<<30) || vcpus >= 8:
		startQPS = 2000.0
		rampRate = 10000.0
	}
	// Scale QPS down for large documents (> 64 KiB) so target MB/s ramp stays smooth.
	if wp.EffectiveDocBytes > (64 << 10) {
		scale := float64(64<<10) / float64(wp.EffectiveDocBytes)
		startQPS = math.Max(100.0, math.Round(startQPS*scale/50.0)*50.0)
		rampRate = math.Max(500.0, math.Round(rampRate*scale/250.0)*250.0)
	}
	// Scale QPS down for heavy secondary index / multikey write amplification (> 4 index entries/doc).
	if wp.AvgIndexMutationsPerDoc > 4 {
		idxScale := math.Max(0.15, 4.0/wp.AvgIndexMutationsPerDoc)
		startQPS = math.Max(100.0, math.Round(startQPS*idxScale/50.0)*50.0)
		rampRate = math.Max(500.0, math.Round(rampRate*idxScale/250.0)*250.0)
	}
	return config.BackfillRampUpConfig{
		Enabled:             true,
		Strategy:            "adaptive",
		StartQps:            startQPS,
		RampRatePerMin:      rampRate,
		UpdateIntervalMs:    1000,
		UseStaggeredWorkers: false,
		WorkerDelayMs:       0,
	}
}

func selectFullDocumentMode(wp WorkloadSummary) string {
	ver, err := firesyncrules.ParseMongoVersionString(wp.MongoDBVersion)
	if err == nil && ver.Major >= 6 && wp.AllPrePostImagesEnabled {
		return config.FullDocumentModeRequired
	}
	return config.FullDocumentModeUpdateLookup
}

func sizeIncrementalStreamPartitions(wp WorkloadSummary, vcpus int, impact SourceImpact, fullDocMode string) (int, bool) {
	if wp.TopologyType == "standalone" {
		return 1, false
	}
	desired := 1
	switch {
	case wp.DesignWriteQPS >= 15000:
		desired = 16
	case wp.DesignWriteQPS >= 6000:
		desired = 8
	case wp.DesignWriteQPS >= 2000:
		desired = 4
	case wp.DesignWriteQPS >= 500:
		desired = 2
	case wp.ShardCount >= 2 && wp.TotalLogicalBSONBytes >= (50<<30):
		desired = 2
	}
	if impact == SourceImpactLow && desired > 2 {
		desired = max(1, desired/2)
	}
	if desired > vcpus {
		desired = max(1, vcpus)
	}
	sourceConstrained := false
	numPairs := max(1, wp.DatabasesCount)
	// updateLookup triggers a point lookup per update on source MongoDB; bound fan-out.
	if fullDocMode == config.FullDocumentModeUpdateLookup && desired > 8 {
		desired = 8
		sourceConstrained = true
	}
	// Each stream partition scans the full oplog and evaluates the FNV-1a pipeline on MongoDB;
	// bound total streams across all concurrent databasePairs by source CPU cores minus existing streams.
	if wp.SourceMinCPUCores > 0 {
		totalCores := wp.SourceMinCPUCores * max(1, wp.ShardCount)
		maxTotalStreams := max(1, totalCores/2-wp.ExistingChangeStreams)
		if impact == SourceImpactLow {
			maxTotalStreams = max(1, totalCores/4-wp.ExistingChangeStreams)
		}
		maxByCPU := max(1, maxTotalStreams/numPairs)
		if desired > maxByCPU {
			desired = maxByCPU
			sourceConstrained = true
		}
	}
	if wp.hasConnHeadroom() {
		// Each stream partition opens a change stream cursor per shard.
		connShare := 0.15
		if impact == SourceImpactHigh {
			connShare = 0.25
		}
		maxByConn := max(1, int(float64(wp.SourceMinConnectionsAvail)*connShare)/numPairs)
		if desired > maxByConn {
			desired = maxByConn
			sourceConstrained = true
		}
	}
	return floorPowerOfTwo(clampInt(desired, 1, 16)), sourceConstrained
}

func sizeCDCWorkersAndQueues(
	vcpus int,
	usableMemBytes int64,
	maxTargetPoolByFD int,
	numPairs, streamPartitions int,
	designWPS float64,
	incWriteBatch int,
	effDocBytes int64,
) (workers, inQ, procQ int, staticChanBytes, peakBytes int64, memClamped bool) {
	// Baseline tier from VM CPU/RAM and CDC write QPS, aligned with target connection pool
	// to avoid excess goroutines and 100ms per-worker tickers fighting over pool checkout.
	switch {
	case vcpus >= 64 && usableMemBytes >= (200<<30) && designWPS >= 10000:
		workers, inQ, procQ = 512, 1024, 256
	case vcpus >= 64 && usableMemBytes >= (128<<30) && designWPS >= 4000:
		workers, inQ, procQ = 384, 1024, 256
	case vcpus >= 32 && usableMemBytes >= (64<<30) && designWPS >= 2000:
		workers, inQ, procQ = 256, 1024, 256
	case vcpus >= 16 && usableMemBytes >= (32<<30) && designWPS >= 500:
		workers, inQ, procQ = 128, 512, 128
	case vcpus >= 8 && usableMemBytes >= (12<<30):
		workers, inQ, procQ = 64, 512, 128
	case vcpus >= 4 && usableMemBytes >= (4<<30):
		workers, inQ, procQ = 32, 256, 64
	default:
		workers, inQ, procQ = clampInt(vcpus*4, 8, 16), 256, 64
	}

	// Scale per-pair workers down when multiple databasePairs run CDC concurrently.
	if numPairs > 1 {
		workers = max(8, floorPowerOfTwo(workers/numPairs))
	}
	if maxTargetPoolByFD > 0 && workers > maxTargetPoolByFD {
		workers = max(8, floorPowerOfTwo(maxTargetPoolByFD))
	}

	const minWorkers = 8
	const minInQ = 128
	const minProcQ = 16

	staticBudget := max(int64(16<<20), int64(float64(usableMemBytes)*0.10))

	estimateMem := func(w, iq, pq int) (staticBytes, peak int64) {
		perPairStatic := int64(w)*(int64(iq)*goChanInterfaceSlotBytes+int64(pq)*goChanPointerSlotBytes) +
			int64(streamPartitions)*int64(iq)*goChanQueueEventSlotBytes +
			int64(w)*goWorkerGoroutineBaseBytes
		staticBytes = int64(numPairs) * perPairStatic

		// Worst-case backpressure payload estimate during a Firestore stall:
		// - full ingestQueue (streamPartitions * inQ)
		// - full per-worker batchingQueue (workers * inQ)
		// - queued write groups (workers * min(procQ, 16) * incWriteBatch)
		// with 2x Go BSON decode overhead.
		bufferedEventsPerPair := int64(streamPartitions)*int64(iq) +
			int64(w)*int64(iq) +
			int64(w)*int64(min(pq, 16))*int64(incWriteBatch)
		payloadBytes := int64(numPairs) * bufferedEventsPerPair * effDocBytes * 2
		peak = staticBytes + payloadBytes
		return staticBytes, peak
	}

	staticChanBytes, peakBytes = estimateMem(workers, inQ, procQ)
	for (staticChanBytes > staticBudget || peakBytes > usableMemBytes) &&
		(procQ > minProcQ || inQ > minInQ || workers > minWorkers) {
		memClamped = true
		switch {
		case procQ > minProcQ:
			procQ = max(minProcQ, procQ/2)
		case inQ > minInQ:
			inQ = max(minInQ, inQ/2)
		case workers > minWorkers:
			workers = max(minWorkers, workers/2)
		}
		staticChanBytes, peakBytes = estimateMem(workers, inQ, procQ)
	}
	return workers, inQ, procQ, staticChanBytes, peakBytes, memClamped
}

func sizeFlushIntervalMs(designWPS float64) int {
	switch {
	case designWPS >= 2000:
		return 10
	case designWPS >= 200:
		return 50
	default:
		return 250
	}
}

func sizeSaveThreshold(wp WorkloadSummary) int {
	switch {
	case wp.DesignWriteQPS >= 10000 || wp.TotalDocuments >= 250_000_000:
		return 1000000
	case wp.DesignWriteQPS >= 2000 || wp.TotalDocuments >= 25_000_000:
		return 100000
	case wp.DesignWriteQPS >= 500 || wp.TotalDocuments >= 1_000_000:
		return 10000
	default:
		return 1000
	}
}

func buildRecommendedDatabasePairs(cap *schema.WorkloadCapture, ew extractedWorkload, opts Options) ([]config.DatabasePair, []string, []string) {
	var reqInputs []string
	advisories := append([]string(nil), ew.excludedAdvisories...)
	anonymized := cap != nil && cap.Anonymized
	sourceURI := buildRecommendedSourceURI(opts.SourceURIHint, ew.summary, opts.AllowInsecureTransport, anonymized)

	if len(ew.dbPlans) == 0 {
		pair := config.DatabasePair{
			Source: config.SourceConfig{
				ConnectionString:  sourceURI,
				Database:          PlaceholderSourceDatabase,
				ReplicationMethod: "changestream",
			},
			Target: config.TargetConfig{
				ConnectionString: PlaceholderTargetURI,
				Database:         PlaceholderTargetDatabase,
			},
		}
		reqInputs = append(reqInputs,
			"Replace <SOURCE_DATABASE>, source credentials, <TARGET_FIRESTORE_DATABASE_ID>, and target Firestore connection string before running FireSync.",
		)
		return []config.DatabasePair{pair}, reqInputs, advisories
	}

	pairs := make([]config.DatabasePair, 0, len(ew.dbPlans))
	for _, dp := range ew.dbPlans {
		tgt := config.TargetConfig{
			ConnectionString: PlaceholderTargetURI,
			Database:         PlaceholderTargetDatabase,
			IndexOnly:        false,
			UpsertMode:       false,
		}

		// Populate explicit collections only when non-migratable or rename-required collections exist.
		if dp.hasExcludedOrRenamed && len(dp.migratableCollections) > 0 {
			tgt.Collections = make([]config.CollectionConfig, 0, len(dp.migratableCollections))
			for _, cp := range dp.migratableCollections {
				tgt.Collections = append(tgt.Collections, config.CollectionConfig{
					SourceCollection: cp.sourceName,
					TargetCollection: cp.targetName,
				})
				if cp.needsRename {
					reqInputs = append(reqInputs, fmt.Sprintf("Rename targetCollection for %s.%s (%s; currently placeholder %q).", dp.name, cp.sourceName, cp.renameReason, cp.targetName))
				}
			}
		}

		// Index synchronization recommendation.
		if dp.totalSecondaryIndexes > 0 {
			hasUnsupported := len(dp.unsupportedIndexNotes) > 0
			isSmallDB := dp.totalDocs < 1_000_000 && dp.totalLogicalBytes < (5<<30)
			switch {
			case !hasUnsupported && !dp.hasUniqueIndexes && isSmallDB:
				tgt.SyncAllIndexes = true
			case hasUnsupported:
				tgt.SyncAllIndexes = false
				if isSmallDB && !dp.hasUniqueIndexes && len(dp.supportedIndexByColl) > 0 {
					tgt.Indexes = buildIndexSyncList(dp.supportedIndexByColl)
				}
				advisories = append(advisories, fmt.Sprintf(
					"Database %q has %d unsupported secondary index(es) (for example: %s); syncAllIndexes is set to false so incompatible definitions are not attempted.",
					dp.name, len(dp.unsupportedIndexNotes), strings.Join(dp.unsupportedIndexNotes[:min(3, len(dp.unsupportedIndexNotes))], ", "),
				))
			case dp.hasUniqueIndexes:
				tgt.SyncAllIndexes = false
				advisories = append(advisories, fmt.Sprintf(
					"Database %q contains unique secondary index(es); syncAllIndexes is set to false during backfill. Create unique indexes after backfill via a separate indexOnly run.",
					dp.name,
				))
			default:
				tgt.SyncAllIndexes = false
				advisories = append(advisories, fmt.Sprintf(
					"Database %q has %d secondary index(es) and >=1M docs (or >=5 GiB); syncAllIndexes is set to false to keep backfill write throughput high. Sync indexes in a dedicated indexOnly pass or set syncAllIndexes=true to pre-create on an empty target.",
					dp.name, dp.totalSecondaryIndexes,
				))
			}
		}

		pairs = append(pairs, config.DatabasePair{
			Source: config.SourceConfig{
				ConnectionString:  sourceURI,
				Database:          dp.name,
				ReplicationMethod: "changestream",
			},
			Target: tgt,
		})
	}

	reqInputs = append(reqInputs,
		"Fill in real source MongoDB credentials in source.connectionString (placeholders are emitted for security).",
		"Fill in target Firestore connectionString (`gcloud firestore databases connection-string ...`) and target.database ID.",
	)
	if anonymized {
		reqInputs = append(reqInputs, "Capture was anonymized (--anonymize-names); replace hashed database/collection names with real names before migrating.")
	}
	return pairs, reqInputs, advisories
}

func buildIndexSyncList(byColl map[string][]string) []config.IndexSyncConfig {
	colls := make([]string, 0, len(byColl))
	for c := range byColl {
		if len(byColl[c]) > 0 {
			colls = append(colls, c)
		}
	}
	if len(colls) == 0 {
		return nil
	}
	slices.Sort(colls)
	out := make([]config.IndexSyncConfig, 0, len(colls))
	for _, c := range colls {
		out = append(out, config.IndexSyncConfig{
			SourceCollection: c,
			IndexNames:       append([]string(nil), byColl[c]...),
		})
	}
	return out
}

func buildRecommendedSourceURI(hint string, wp WorkloadSummary, allowInsecure, anonymized bool) string {
	fallback := PlaceholderSourceURI
	if wp.IsAtlas || wp.SecondaryCount > 0 || strings.HasPrefix(strings.ToLower(strings.TrimSpace(hint)), "mongodb+srv://") {
		fallback = PlaceholderSourceSRVURI
	}
	if anonymized || strings.TrimSpace(hint) == "" {
		return fallback
	}
	sanitized := scrubURIToPlaceholder(hint, "<SOURCE_USER>", "<SOURCE_PASSWORD>", fallback, allowInsecure)
	if wp.SecondaryCount > 0 && !strings.Contains(strings.ToLower(sanitized), "readpreference=") {
		sanitized = appendMongoURIQueryParam(sanitized, "readPreference", "secondary")
	}
	return sanitized
}

func appendMongoURIQueryParam(uri, key, val string) string {
	base, frag, hasFrag := strings.Cut(uri, "#")
	schemeEnd := strings.Index(base, "://")
	if schemeEnd < 0 {
		return uri
	}
	rest := base[schemeEnd+3:]
	var sep string
	switch {
	case strings.Contains(rest, "?"):
		sep = "&"
	case strings.Contains(rest, "/"):
		sep = "?"
	default:
		sep = "/?"
	}
	out := base + sep + key + "=" + val
	if hasFrag {
		out += "#" + frag
	}
	return out
}

func scrubURIToPlaceholder(rawURI, userPH, passPH, fallbackURI string, allowInsecure bool) string {
	trimmed := strings.TrimSpace(rawURI)
	lower := strings.ToLower(trimmed)
	if !strings.HasPrefix(lower, "mongodb://") && !strings.HasPrefix(lower, "mongodb+srv://") {
		return fallbackURI
	}
	scrubbed := anonymize.ScrubURI(trimmed)
	schemeEnd := strings.Index(scrubbed, "://")
	if schemeEnd < 0 {
		return fallbackURI
	}
	prefix := scrubbed[:schemeEnd+3]
	rest := scrubbed[schemeEnd+3:]
	authEnd := strings.IndexAny(rest, "/?#")
	authority := rest
	suffix := ""
	if authEnd >= 0 {
		authority = rest[:authEnd]
		suffix = rest[authEnd:]
	}
	if atIdx := strings.LastIndex(authority, "@"); atIdx >= 0 {
		hostPart := authority[atIdx+1:]
		if strings.TrimSpace(hostPart) == "" {
			return fallbackURI
		}
		authority = userPH + ":" + passPH + "@" + hostPart
	}
	out := prefix + authority + suffix
	// Ensure valid TLS unless allowInsecure is explicitly enabled.
	if !allowInsecure {
		if issues, err := config.InspectConnectionTransport(out); err != nil || len(issues) > 0 {
			if strings.HasPrefix(strings.ToLower(out), "mongodb://") &&
				!strings.Contains(strings.ToLower(out), "tls=") &&
				!strings.Contains(strings.ToLower(out), "ssl=") {
				out = appendMongoURIQueryParam(out, "tls", "true")
			}
			if issues2, err2 := config.InspectConnectionTransport(out); err2 != nil || len(issues2) > 0 {
				return fallbackURI
			}
		}
	}
	return out
}

func cloneSourceCapacity(in *SourceClusterCapacity) *SourceClusterCapacity {
	if in == nil {
		return nil
	}
	cp := *in
	return &cp
}

func vmTierSpec(tierIdx int) VMSizingAdvice {
	switch tierIdx {
	case 3:
		return VMSizingAdvice{
			Tier:               "xlarge",
			MinVCPUs:           64,
			MinMemoryGiB:       256,
			RecommendedDiskGiB: 500,
			NetworkTier:        "TIER_1 (gVNIC)",
			ExampleMachineType: "n2-highmem-64 (64 vCPUs, 512 GiB RAM)",
		}
	case 2:
		return VMSizingAdvice{
			Tier:               "large",
			MinVCPUs:           32,
			MinMemoryGiB:       128,
			RecommendedDiskGiB: 300,
			NetworkTier:        "TIER_1 (gVNIC)",
			ExampleMachineType: "n2-highmem-32 (32 vCPUs, 256 GiB RAM)",
		}
	case 1:
		return VMSizingAdvice{
			Tier:               "medium",
			MinVCPUs:           16,
			MinMemoryGiB:       64,
			RecommendedDiskGiB: 200,
			NetworkTier:        "Standard / gVNIC",
			ExampleMachineType: "n2-standard-16 (16 vCPUs, 64 GiB RAM)",
		}
	default:
		return VMSizingAdvice{
			Tier:               "small",
			MinVCPUs:           4,
			MinMemoryGiB:       16,
			RecommendedDiskGiB: 100,
			NetworkTier:        "Standard",
			ExampleMachineType: "n2-standard-8 (8 vCPUs, 32 GiB RAM) or n2-standard-4 (4 vCPUs, 16 GiB RAM)",
		}
	}
}

// recommendProvisionedVM selects the recommended migration host size to provision based on
// MongoDB workload scale, source MongoDB host capacity, and connection/impact headroom.
func recommendProvisionedVM(wp WorkloadSummary, sc *SourceClusterCapacity, impact SourceImpact) VMSizingAdvice {
	const giB = int64(1 << 30)
	tierIdx := 0
	switch {
	case wp.TotalLogicalBSONBytes >= 1024*giB || wp.TotalDocuments >= 1_000_000_000 || wp.DesignWriteQPS >= 10000:
		tierIdx = 3
	case wp.TotalLogicalBSONBytes >= 250*giB || wp.TotalDocuments >= 250_000_000 || wp.DesignWriteQPS >= 3000:
		tierIdx = 2
	case wp.TotalLogicalBSONBytes >= 50*giB || wp.TotalDocuments >= 50_000_000 || wp.DesignWriteQPS >= 500:
		tierIdx = 1
	default:
		tierIdx = 0
	}

	sourceNote := ""
	if sc != nil {
		hasConn := sc.HasConnHeadroom()
		// Avoid over-provisioning a large migration host when the source MongoDB host or
		// available connection headroom is tightly constrained.
		if (impact == SourceImpactLow && sc.MinNodeCPUCores > 0 && sc.MinNodeCPUCores <= 4 && sc.SecondaryCount == 0) ||
			(hasConn && sc.MinConnectionsAvailable < 150) {
			if tierIdx > 1 {
				tierIdx = 1
			}
			sourceNote = fmt.Sprintf(" Capped to %s tier to match source MongoDB host headroom (minCores=%d, minConnAvail=%d, impact=%s).",
				vmTierSpec(tierIdx).Tier, sc.MinNodeCPUCores, sc.MinConnectionsAvailable, impact)
		} else if impact != SourceImpactLow && tierIdx == 0 &&
			wp.TotalLogicalBSONBytes >= 10*giB &&
			sc.TotalDataNodeCPUCores >= 32 &&
			(!hasConn || sc.MinConnectionsAvailable >= 500) {
			tierIdx = 1
			sourceNote = fmt.Sprintf(" Sized up to medium tier to utilize large source MongoDB cluster headroom (totalCores=%d, secondaries=%d).",
				sc.TotalDataNodeCPUCores, sc.SecondaryCount)
		} else if sc.MinNodeCPUCores > 0 || hasConn {
			sourceNote = fmt.Sprintf(" Accounts for source MongoDB host capacity (minCores=%d, minConnAvail=%d, secondaries=%d, impact=%s).",
				sc.MinNodeCPUCores, sc.MinConnectionsAvailable, sc.SecondaryCount, impact)
		}
	}

	advice := vmTierSpec(tierIdx)
	advice.FitStatus = VMFitRecommended
	advice.Reason = fmt.Sprintf(
		"Provision a %s migration host (%d+ vCPUs, %d+ GiB RAM, %d+ GiB disk, e.g. %s).%s Migration parameters are tuned for this recommended host; run with --assess-migration-vm on your chosen VM to tune for a different host size.",
		advice.Tier, advice.MinVCPUs, advice.MinMemoryGiB, advice.RecommendedDiskGiB, advice.ExampleMachineType, sourceNote,
	)
	return advice
}

func applyMigrationVMFit(advice VMSizingAdvice, host hostenv.HostProfile) VMSizingAdvice {
	const giB = int64(1 << 30)
	if host.MemoryBytes <= 0 {
		advice.FitStatus = VMFitUnknown
		advice.Reason = fmt.Sprintf("Workload fits %s migration tier (%s); unable to determine assessed migration VM memory.", advice.Tier, advice.ExampleMachineType)
		return advice
	}

	hostMemGiB := float64(host.MemoryBytes) / float64(giB)
	if host.VCPUs < advice.MinVCPUs || hostMemGiB < float64(advice.MinMemoryGiB)*0.90 {
		advice.FitStatus = VMFitUndersized
		advice.Reason = fmt.Sprintf(
			"Assessed migration VM (%d vCPUs, %.1f GiB RAM) is below the recommended %s tier (%d+ vCPUs, %d+ GiB RAM, e.g. %s). Recommended settings are safely capped to fit this migration VM without OOM.",
			host.VCPUs, hostMemGiB, advice.Tier, advice.MinVCPUs, advice.MinMemoryGiB, advice.ExampleMachineType,
		)
	} else {
		advice.FitStatus = VMFitSufficient
		advice.Reason = fmt.Sprintf(
			"Assessed migration VM (%d vCPUs, %.1f GiB RAM) meets the recommended %s tier (%d+ vCPUs, %d+ GiB RAM).",
			host.VCPUs, hostMemGiB, advice.Tier, advice.MinVCPUs, advice.MinMemoryGiB,
		)
	}
	return advice
}

func buildParameterRationales(cfg config.Config, wp WorkloadSummary, host hostenv.HostProfile, budget ResourceBudget, impact SourceImpact) []ParameterRationale {
	rationale := []ParameterRationale{
		{
			Parameter: "parallelReadsEnabled",
			Value:     cfg.ParallelReadsEnabled,
			Reason:    fmt.Sprintf("Largest collection has %d docs (threshold %d, %d vCPUs).", wp.MaxCollectionDocs, cfg.MinDocsForParallelReads, host.VCPUs),
		},
		{
			Parameter: "concurrentCollections",
			Value:     cfg.ConcurrentCollections,
			Reason:    fmt.Sprintf("%d migratable collection(s), largest collection holds %.0f%% of data.", wp.MigratableCollections, wp.LargestCollectionShare*100),
		},
		{
			Parameter: "maxReadPartitions",
			Value:     cfg.MaxReadPartitions,
			Reason:    fmt.Sprintf("Bounded by VM CPUs (%d), source impact=%s, 200-conn source pool cap, and source capacity (constrained=%v).", host.VCPUs, impact, budget.SourceConstrained),
		},
		{
			Parameter: "workersPerPartition",
			Value:     cfg.WorkersPerPartition,
			Reason:    fmt.Sprintf("%d total parallel writers/collection sized for Firestore write latency within memory & target pool limits.", cfg.MaxReadPartitions*cfg.WorkersPerPartition),
		},
		{
			Parameter: "maxBackfillSplits",
			Value:     cfg.MaxBackfillSplits,
			Reason:    fmt.Sprintf("Work-stealing _id range splits (sampleSize=%d, minDocsPerPartition=%d).", cfg.SampleSize, cfg.MinDocsPerPartition),
		},
		{
			Parameter: "initialWriteBatchSize",
			Value:     cfg.InitialWriteBatchSize,
			Reason:    fmt.Sprintf("Effective doc size %d B (avg=%d B, P95=%d B); keeps bulk writes <= ~512 KiB (readBatch=%d).", wp.EffectiveDocBytes, wp.WeightedAvgDocBytes, wp.P95SampledDocBytes, cfg.InitialReadBatchSize),
		},
		{
			Parameter: "backfillRampUp",
			Value:     fmt.Sprintf("enabled=%v strategy=%s startQps=%.0f rampRatePerMin=%.0f", cfg.BackfillRampUp.Enabled, cfg.BackfillRampUp.Strategy, cfg.BackfillRampUp.StartQps, cfg.BackfillRampUp.RampRatePerMin),
			Reason:    "Adaptive QPS ramp protects target Firestore auto-scaling and backs off automatically on latency spikes.",
		},
		{
			Parameter: "fullDocumentMode",
			Value:     cfg.FullDocumentMode,
			Reason:    fmt.Sprintf("MongoDB %s, pre/post images on all collections=%v.", nonEmptyOr(wp.MongoDBVersion, "unknown"), wp.AllPrePostImagesEnabled),
		},
		{
			Parameter: "incrementalStreamPartitions",
			Value:     cfg.IncrementalStreamPartitions,
			Reason:    fmt.Sprintf("Sized for design write rate %.1f QPS (%s) across %s topology.", wp.DesignWriteQPS, wp.WriteQPSSource, wp.TopologyType),
		},
		{
			Parameter: "incrementalWorkerCount",
			Value:     cfg.IncrementalWorkerCount,
			Reason:    fmt.Sprintf("Queues (%d incoming / %d processing) bounded to ~%.1f MiB static channels and ~%.1f MiB estimated CDC peak RAM (memory_clamped=%v).", cfg.IncrementalIncomingQueueSize, cfg.IncrementalProcessingQueueSize, bytesToMiB(budget.EstimatedCDCStaticChanBytes), bytesToMiB(budget.EstimatedCDCPeakBytes), budget.MemoryClamped),
		},
		{
			Parameter: "targetMinPoolSize / targetMaxPoolSize",
			Value:     fmt.Sprintf("%d / %d", cfg.TargetMinPoolSize, cfg.TargetMaxPoolSize),
			Reason:    fmt.Sprintf("Covers peak backfill/CDC writers within RLIMIT_NOFILE target cap (%d, fd_clamped=%v).", budget.MaxTargetPoolByFD, budget.FDClamped),
		},
		{
			Parameter: "saveThreshold / flushIntervalMs",
			Value:     fmt.Sprintf("%d / %dms", cfg.SaveThreshold, cfg.FlushIntervalMs),
			Reason:    fmt.Sprintf("Balances checkpoint I/O and CDC tail latency for %.1f QPS (checkpointIntervalMinutes=%d).", wp.DesignWriteQPS, cfg.CheckpointIntervalMinutes),
		},
		{
			Parameter: "indexConcurrency",
			Value:     cfg.IndexConcurrency,
			Reason:    "Serialized (1) for Firestore targets to prevent cross-transaction metadata contention.",
		},
		{
			Parameter: "retryConfig.enableBatchSplitting",
			Value:     cfg.RetryConfig.EnableBatchSplitting,
			Reason:    fmt.Sprintf("Splits contention batches down to minBatchSize=%d with maxRetries=%d.", cfg.RetryConfig.MinBatchSize, cfg.RetryConfig.MaxRetries),
		},
	}

	if cfg.DropEmptyFieldNames {
		rationale = append(rationale, ParameterRationale{
			Parameter: "dropEmptyFieldNames",
			Value:     true,
			Reason:    "Sampled documents contain empty (\"\") field names, which Firestore rejects.",
		})
	}
	if cfg.ConvertLongFieldNamesInNestedDocs {
		rationale = append(rationale, ParameterRationale{
			Parameter: "convertLongFieldNamesInNestedDocs",
			Value:     true,
			Reason:    "Sampled nested documents contain field names exceeding 1,000 bytes.",
		})
	}
	if wp.HasUnsupportedIDTypes {
		rationale = append(rationale, ParameterRationale{
			Parameter: "retryConfig.convertInvalidIds",
			Value:     true,
			Reason:    "Sampled documents contain unsupported _id types or invalid composite _id keys.",
		})
	}
	return rationale
}

func buildOperationalAdvisories(cap *schema.WorkloadCapture, wp WorkloadSummary, host hostenv.HostProfile, budget ResourceBudget, vm VMSizingAdvice, sourceURIHint string) []string {
	var out []string
	if vm.FitStatus == VMFitUndersized {
		out = append(out, vm.Reason)
	}
	if wp.WriteQPSSource == WriteQPSSourceUnobserved {
		out = append(out, fmt.Sprintf(
			"Live write QPS was not observed (instant capture); CDC parameters used a %.0f QPS dataset-scale baseline. Re-run with --expected-write-qps <N> or a timed --duration (e.g. 1h/24h), and verify with `firesync -mode=cdc-only -dry-run`.",
			wp.DesignWriteQPS,
		))
	}
	if wp.TopologyType == "standalone" {
		out = append(out, "Source MongoDB is standalone (no oplog); only `-mode=backfill-only` is supported. Convert to a replica set before running live CDC.")
	} else if wp.OplogWindowSeconds == 0 {
		out = append(out, "Source oplog retention window was not measured (grant read on local.oplog.rs or verify retention comfortably exceeds expected backfill duration).")
	} else if wp.OplogWindowSeconds < minRecommendedOplogSeconds {
		out = append(out, fmt.Sprintf("Source oplog window is %.1fh (<24h recommended floor); expand oplog before starting a large backfill + CDC migration.", float64(wp.OplogWindowSeconds)/3600.0))
	}
	if wp.hasConnHeadroom() {
		minPoolNeed := int64(max(1, wp.DatabasesCount) * 128)
		if minPoolNeed > wp.SourceMinConnectionsAvail {
			out = append(out, fmt.Sprintf(
				"FireSync opens MinPoolSize=128 source connections per databasePair concurrently during CDC (%d connections across %d pair(s)), exceeding observed source connection headroom (%d available). Reduce concurrent databasePairs or increase MongoDB maxIncomingConnections before starting CDC.",
				minPoolNeed, max(1, wp.DatabasesCount), wp.SourceMinConnectionsAvail,
			))
		}
	}
	if wp.SourceMaxWTCacheFillRatio >= 0.80 || wp.SourceMaxWTDirtyRatio >= 0.15 {
		out = append(out, fmt.Sprintf(
			"Source WiredTiger cache is under pressure (fill=%.0f%%, dirty=%.0f%%); backfill maxReadPartitions was throttled to protect production working-set latency.",
			wp.SourceMaxWTCacheFillRatio*100, wp.SourceMaxWTDirtyRatio*100,
		))
	}
	if wp.hasReadTickets() && wp.SourceMinReadTicketsAvail < 32 {
		out = append(out, fmt.Sprintf(
			"Source WiredTiger concurrent read tickets are low (%d available); backfill maxReadPartitions was throttled to avoid queueing production reads.",
			wp.SourceMinReadTicketsAvail,
		))
	}
	if wp.AvgIndexMutationsPerDoc > 4 {
		out = append(out, fmt.Sprintf(
			"High secondary index write amplification (~%.1f index entries/doc); backfill ramp-up and write batch sizes were scaled down to avoid Firestore write throttling.",
			wp.AvgIndexMutationsPerDoc,
		))
	}
	if host.NOFILEHard > 0 && host.NOFILEHard < 8192 {
		out = append(out, fmt.Sprintf("Host RLIMIT_NOFILE hard limit is %d (<8192); raise OS file descriptor limits (e.g. `ulimit -n 65536`) on the migration VM to avoid connection pool starvation.", host.NOFILEHard))
	}
	if host.DiskFreeBytes > 0 && host.DiskFreeBytes < budget.EstimatedDiskNeededBytes {
		out = append(out, fmt.Sprintf("Free disk space (%.1f GiB) is below recommended headroom (%.1f GiB) for backfill checkpoints, logs, and DLQ files.", bytesToGiB(host.DiskFreeBytes), bytesToGiB(budget.EstimatedDiskNeededBytes)))
	}
	if wp.SecondaryCount > 0 {
		lowerURI := strings.ToLower(sourceURIHint)
		if sourceURIHint != "" && !strings.Contains(lowerURI, "readpreference=secondary") {
			out = append(out, fmt.Sprintf("Detected %d secondary node(s), but your source URI does not set `readPreference=secondary` or `secondaryPreferred`; FireSync backfill readers will hit the primary unless you add `readPreference=secondaryPreferred` to the source connectionString.", wp.SecondaryCount))
		} else {
			out = append(out, fmt.Sprintf("Detected %d secondary node(s); reading backfill via `readPreference=secondary` is recommended to shield primary production traffic.", wp.SecondaryCount))
		}
	}
	if ver, err := firesyncrules.ParseMongoVersionString(wp.MongoDBVersion); err == nil && ver.Major >= 6 && !wp.AllPrePostImagesEnabled && wp.MigratableCollections > 0 {
		out = append(out, "MongoDB 6.0+ detected, but not all collections have changeStreamPreAndPostImages enabled; using fullDocumentMode=\"updateLookup\". Enabling pre/post images allows switching to \"required\" for higher CDC throughput.")
	}
	if cap != nil && cap.Anonymized {
		out = append(out, "Capture is anonymized (--anonymize-names); database/collection names in the recommended config are hashed placeholders.")
	}
	return out
}

func clampInt(v, low, high int) int {
	if v < low {
		return low
	}
	if v > high {
		return high
	}
	return v
}

func floorFriendlyBatch(v int) int {
	steps := []int{128, 100, 64, 32, 16, 8, 4, 2, 1}
	for _, s := range steps {
		if v >= s {
			return s
		}
	}
	return 1
}

func floorCleanPartitionCount(v int) int {
	steps := []int{128, 96, 64, 48, 32, 24, 16, 12, 8, 6, 4, 2}
	for _, s := range steps {
		if v >= s {
			return s
		}
	}
	return 2
}

func floorPowerOfTwo(v int) int {
	if v <= 1 {
		return 1
	}
	p := 1
	for p*2 <= v {
		p *= 2
	}
	return p
}

func roundUpPoolSize(v int) int {
	steps := []int{32, 64, 128, 256, 384, 512, 768, 1024, 1536}
	for _, s := range steps {
		if v <= s {
			return s
		}
	}
	return 1536
}

func bytesToMiB(b int64) float64 {
	return float64(b) / (1024 * 1024)
}

func bytesToGiB(b int64) float64 {
	return float64(b) / (1024 * 1024 * 1024)
}

func nonEmptyOr(s, fallback string) string {
	if strings.TrimSpace(s) == "" {
		return fallback
	}
	return s
}
