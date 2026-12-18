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

package cli

import (
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/compat"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/hostenv"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/recommend"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/reportstore"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

func formatPrereqBadge(status string) string {
	switch status {
	case compat.StatusPass:
		return "[PASS]"
	case compat.StatusWarn:
		return "[WARN]"
	case compat.StatusFail:
		return "[FAIL]"
	default:
		return "[INFO]"
	}
}

func renderAssessReportHuman(w io.Writer, report *compat.AssessReport, capture *schema.WorkloadCapture) {
	if w == nil || report == nil {
		return
	}
	headerID := report.ReportID
	if headerID == "" {
		headerID = "offline"
	}
	fmt.Fprintf(w, "======================================================================\n")
	fmt.Fprintf(w, " FireSync Assessment Report (%s)\n", headerID)
	fmt.Fprintf(w, "======================================================================\n")
	fmt.Fprintf(w, " Generated At   : %s\n", report.GeneratedAt.UTC().Format(time.RFC3339))
	fmt.Fprintf(w, " Tool / Schema  : %s (%s)\n", report.ToolVersion, report.CaptureSchemaVersion)
	if report.CapturePath != "" {
		fmt.Fprintf(w, " Capture File   : %s (anonymized=%v)\n", report.CapturePath, report.Anonymized)
	} else {
		fmt.Fprintf(w, " Anonymized     : %v\n", report.Anonymized)
	}
	if report.ReportPath != "" {
		fmt.Fprintf(w, " Report Saved   : %s\n", report.ReportPath)
	}
	if report.ConfigPath != "" {
		fmt.Fprintf(w, " Config File    : %s\n", report.ConfigPath)
	}
	fmt.Fprintf(w, " Source Cluster : %s (MongoDB %s, Atlas=%v, Nodes=%d)\n",
		report.Cluster.TopologyType, report.Cluster.MongoDBVersion, report.Cluster.IsAtlas, report.Cluster.NodeCount)
	if report.Cluster.OplogWindowSeconds > 0 {
		fmt.Fprintf(w, " Oplog Window   : %.1f hours (%d s)\n",
			float64(report.Cluster.OplogWindowSeconds)/3600.0, report.Cluster.OplogWindowSeconds)
	}
	if report.Cluster.PreAndPostImagesExpireAfterSeconds > 0 {
		fmt.Fprintf(w, " Image Expire   : %d s\n", report.Cluster.PreAndPostImagesExpireAfterSeconds)
	}

	if len(report.Prerequisites) > 0 {
		fmt.Fprintf(w, "\nSource Prerequisites\n")
		for _, p := range report.Prerequisites {
			fmt.Fprintf(w, "  %-6s %-20s %s\n", formatPrereqBadge(p.Status), p.Name+":", p.Summary)
			if p.Remediation != "" && p.Status != compat.StatusPass {
				fmt.Fprintf(w, "         Action: %s\n", p.Remediation)
			}
		}
	}

	cs := report.CaptureSummary
	fmt.Fprintf(w, "\nSource Schema & Workload Summary\n")
	fmt.Fprintf(w, "  Databases      : %d | Collections: %d (Views: %d, TimeSeries: %d, Capped: %d)\n",
		cs.DatabasesCount, cs.CollectionsCount, cs.ViewsCount, cs.TimeSeriesCount, cs.CappedCount)
	fmt.Fprintf(w, "  Documents      : %d (Logical BSON: %.2f GiB, Sampled: %d, Indexes: %d)\n",
		cs.TotalDocuments, float64(cs.TotalLogicalBSONBytes)/(1024*1024*1024), cs.SampledDocuments, cs.TotalIndexes)
	fmt.Fprintf(w, "  Snapshots      : %d", cs.SnapshotsCount)
	if cs.ObservedWindowSecs > 0 {
		fmt.Fprintf(w, " (span: %s)", (time.Duration(cs.ObservedWindowSecs) * time.Second).Round(time.Second))
	}
	csEventsPart := ""
	if cs.ChangeStreamEvents > 0 {
		csEventsPart = fmt.Sprintf(" (%d events)", cs.ChangeStreamEvents)
	}
	fmt.Fprintf(w, " | Query Profile: source=%s (sampled_ops=%d) | CS Bursts: %d%s\n",
		cs.QueryProfileSource, cs.QueryOpsSampled, cs.ChangeStreamBursts, csEventsPart)
	if cs.ObservedReadOps > 0 || cs.ObservedWriteOps > 0 {
		fmt.Fprintf(w, "  Observed Ops   : reads=%d | writes=%d\n", cs.ObservedReadOps, cs.ObservedWriteOps)
	}
	if cs.SourceFilesScanned > 0 {
		fmt.Fprintf(w, "  Source Scan    : %d file(s), %d distinct operator(s), %d distinct command(s)\n",
			cs.SourceFilesScanned, cs.DistinctOperators, cs.DistinctCommands)
	}
	if capture != nil && len(capture.Collections) > 0 {
		fmt.Fprintf(w, "  Collections    :\n")
		for _, c := range capture.Collections {
			extra := ""
			if c.HasPreAndPostImages {
				extra = " | pre_post_images=true"
			}
			fmt.Fprintf(w, "    - %s.%s | docs=%d | avgBSON=%.0f B | samples=%d | indexes=%d | reads=%d | writes=%d%s\n",
				c.Database, c.Collection, c.DocumentCount, c.AvgBSONBytes, len(c.DocSamples), len(c.Indexes),
				c.ObservedReadOps, c.ObservedWriteOps, extra)
		}
	}

	if report.CompatibilityChecked && report.Compatibility != nil {
		comp := report.Compatibility
		fmt.Fprintf(w, "\nCompatibility (Firestore Enterprise MongoDB %s, matrix %s)\n",
			comp.MongoDBAPIVersion, comp.MatrixVersion)
		fmt.Fprintf(w, "  Status         : %s (%d blocker(s), %d warning(s), %d info)\n",
			strings.ToUpper(comp.Summary.Status), comp.Summary.Blockers, comp.Summary.Warnings, comp.Summary.Info)
		if len(comp.Findings) == 0 {
			fmt.Fprintf(w, "  Findings       : None detected.\n")
		} else {
			fmt.Fprintf(w, "  Findings       :\n")
			for _, f := range comp.Findings {
				locPart := ""
				if f.Location != "" {
					locPart = " [" + f.Location + "]"
				}
				occPart := ""
				if f.Occurrences > 0 {
					occPart = fmt.Sprintf(" (%d hits)", f.Occurrences)
				}
				fmt.Fprintf(w, "    [%s] %s: %s%s%s\n", f.Severity, f.Category, f.Feature, locPart, occPart)
				fmt.Fprintf(w, "      %s\n", f.Detail)
				if len(f.SampleLocations) > 0 {
					fmt.Fprintf(w, "      Locations: %s\n", strings.Join(f.SampleLocations, ", "))
				}
				if f.Remediation != "" {
					fmt.Fprintf(w, "      Fix: %s\n", f.Remediation)
				}
			}
		}
		if len(comp.ProposedConfig) > 0 {
			fmt.Fprintf(w, "  Proposed FireSync Config Changes:\n")
			for _, pc := range comp.ProposedConfig {
				fmt.Fprintf(w, "    - %s: %v  (%s)\n", pc.Flag, pc.Value, pc.Reason)
			}
		}
	}

	if report.ConfigRecommended && report.ConfigRecommendation != nil {
		renderConfigRecommendationHuman(w, report.ConfigRecommendation)
	}

	fmt.Fprintf(w, "\nPrivacy & Completeness Audit\n")
	if report.PrivacyAudit.Pass {
		fmt.Fprintf(w, "  Privacy Audit  : PASS (no URI credentials detected; schema stores counts/shapes only; anonymized=%v).\n", report.PrivacyAudit.Anonymized)
	} else {
		fmt.Fprintf(w, "  Privacy Audit  : WARNING (%d finding(s)):\n", len(report.PrivacyAudit.Failures))
		for _, issue := range report.PrivacyAudit.Failures {
			fmt.Fprintf(w, "    ! %s\n", issue)
		}
	}
	if len(report.Warnings) > 0 {
		fmt.Fprintf(w, "  Warnings (%d)   :\n", len(report.Warnings))
		for _, warn := range report.Warnings {
			fmt.Fprintf(w, "    ! %s\n", warn)
		}
	}
	if capture != nil && len(capture.QueryProfile.OperatorsSeen) > 0 {
		ops := make([]string, 0, len(capture.QueryProfile.OperatorsSeen))
		for op := range capture.QueryProfile.OperatorsSeen {
			ops = append(ops, op)
		}
		sort.Strings(ops)
		fmt.Fprintf(w, "  Operators Seen : %s\n", strings.Join(ops, ", "))
	}

	if len(report.NextActions) > 0 {
		fmt.Fprintf(w, "\nNext Steps\n")
		for _, act := range report.NextActions {
			fmt.Fprintf(w, "  - %s\n    %s\n", act.Command, act.Description)
		}
	}
	fmt.Fprintf(w, "======================================================================\n")
}

func formatDurationCompact(secs float64) string {
	if secs <= 0 {
		return "0s"
	}
	d := (time.Duration(secs*float64(time.Second)) + 500*time.Millisecond).Truncate(time.Second)
	if d <= 0 {
		return "<1s"
	}
	return d.String()
}

func formatProgressBar(pct float64, width int) string {
	if width <= 0 {
		width = 24
	}
	if pct < 0 {
		pct = 0
	}
	if pct > 100 {
		pct = 100
	}
	filled := int((pct / 100.0) * float64(width))
	if filled > width {
		filled = width
	}
	return "[" + strings.Repeat("#", filled) + strings.Repeat("-", width-filled) + "]"
}

func renderLiveRunStatusHuman(w io.Writer, st *reportstore.LiveRunStatus) {
	if w == nil || st == nil {
		return
	}
	fmt.Fprintf(w, "======================================================================\n")
	fmt.Fprintf(w, " FireSync Assessment Run Status (%s)\n", st.RunID)
	fmt.Fprintf(w, "======================================================================\n")
	fmt.Fprintf(w, " State          : %s (phase=%s", strings.ToUpper(st.State), st.Phase)
	if st.PID > 0 {
		fmt.Fprintf(w, ", pid=%d", st.PID)
	}
	fmt.Fprintf(w, ")\n")
	if !st.StartedAt.IsZero() {
		fmt.Fprintf(w, " Started At     : %s\n", st.StartedAt.UTC().Format(time.RFC3339))
	}
	if !st.UpdatedAt.IsZero() {
		fmt.Fprintf(w, " Last Updated   : %s\n", st.UpdatedAt.UTC().Format(time.RFC3339))
	}
	if st.CapturePath != "" {
		fmt.Fprintf(w, " Output Capture : %s\n", st.CapturePath)
	}

	if st.DurationSeconds > 0 {
		fmt.Fprintf(w, " Progress       : %s %.1f%%\n", formatProgressBar(st.ProgressPercent, 24), st.ProgressPercent)
		fmt.Fprintf(w, " Elapsed / Dur  : %s / %s\n", formatDurationCompact(st.ElapsedSeconds), formatDurationCompact(st.DurationSeconds))
		fmt.Fprintf(w, " Time Left      : %s", formatDurationCompact(st.RemainingSeconds))
		if st.State == reportstore.LiveStateRunning && st.EstimatedEndAt != nil && !st.EstimatedEndAt.IsZero() {
			fmt.Fprintf(w, " (est. completion: %s)", st.EstimatedEndAt.UTC().Format(time.RFC3339))
		}
		fmt.Fprintf(w, "\n")
	} else {
		fmt.Fprintf(w, " Progress       : %s %.1f%% (instant metadata & sample run)\n", formatProgressBar(st.ProgressPercent, 24), st.ProgressPercent)
		fmt.Fprintf(w, " Elapsed        : %s | Time Left: 0s\n", formatDurationCompact(st.ElapsedSeconds))
	}
	if st.Error != "" {
		fmt.Fprintf(w, " Error          : %s\n", st.Error)
	}

	s := st.Stats
	fmt.Fprintf(w, "\nData Collected So Far\n")
	fmt.Fprintf(w, "  Schema         : %d database(s), %d collection(s), %d index(es)\n",
		s.DatabasesScanned, s.CollectionsCount, s.TotalIndexes)
	fmt.Fprintf(w, "  Samples        : %d sampled document(s) | %d serverStatus snapshot(s) | %d query op(s) sampled\n",
		s.SampledDocuments, s.SnapshotsCount, s.QueryOpsSampled)
	fmt.Fprintf(w, "  Change Streams : %d burst(s), %d event(s) (inserts=%d, updates=%d, replaces=%d, deletes=%d)\n",
		s.ChangeStreamBursts, s.ChangeStreamEvents,
		s.ChangeStreamInsertEvents, s.ChangeStreamUpdateEvents, s.ChangeStreamReplaceEvents, s.ChangeStreamDeleteEvents)
	fmt.Fprintf(w, "  Observed Reads : %d op(s) (query=%d, getmore=%d) | %d doc(s) returned\n",
		s.ObservedReadOps, s.ObservedQueryOps, s.ObservedGetMoreOps, s.ObservedDocsReturned)
	fmt.Fprintf(w, "  Observed Writes: %d op(s) (insert=%d, update=%d, delete=%d) | docs: ins=%d, upd=%d, del=%d\n",
		s.ObservedWriteOps, s.ObservedInsertOps, s.ObservedUpdateOps, s.ObservedDeleteOps,
		s.ObservedDocsInserted, s.ObservedDocsUpdated, s.ObservedDocsDeleted)
	if s.WarningsCount > 0 {
		fmt.Fprintf(w, "  Warnings       : %d\n", s.WarningsCount)
	}
	fmt.Fprintf(w, "======================================================================\n")
}

func renderReportListHuman(w io.Writer, storeDir string, items []reportstore.Summary) {
	if w == nil {
		return
	}
	fmt.Fprintf(w, "FireSync Assessment Reports (%s)\n", storeDir)
	if len(items) == 0 {
		fmt.Fprintf(w, "  (none) Run `firesync assess start --uri ...` to generate a report.\n")
		return
	}
	for _, it := range items {
		compatLabel := "compat=off"
		if it.CompatibilityChecked {
			compatLabel = fmt.Sprintf("compat=%s (blockers=%d, warnings=%d)", it.CompatibilityStatus, it.Blockers, it.Warnings)
		}
		recLabel := ""
		if it.ConfigRecommended {
			recLabel = " | recommend=on"
		}
		fmt.Fprintf(w, "  - %-26s | %s | %s%s\n", it.ReportID, it.GeneratedAt.UTC().Format(time.RFC3339), compatLabel, recLabel)
	}
}

func renderConfigRecommendationHuman(w io.Writer, rec *recommend.Result) {
	if w == nil || rec == nil {
		return
	}
	hp := rec.HostProfile
	wp := rec.WorkloadProfile
	rb := rec.ResourceBudget
	vm := rec.RecommendedVM
	cfg := rec.Config

	fmt.Fprintf(w, "\nRecommended Migration Configuration (source-impact=%s)\n", rec.SourceImpact)

	ramStr := "unknown"
	if hp.MemoryBytes > 0 {
		ramStr = fmt.Sprintf("%.1f GiB", float64(hp.MemoryBytes)/(1024*1024*1024))
	}
	diskStr := ""
	if hp.DiskFreeBytes > 0 {
		diskStr = fmt.Sprintf(", Free Disk=%.1f GiB", float64(hp.DiskFreeBytes)/(1024*1024*1024))
	}
	nofileStr := ""
	if hp.NOFILEHard > 0 {
		nofileStr = fmt.Sprintf(", NOFILE=%d/%d", hp.NOFILESoft, hp.NOFILEHard)
	}
	if hp.Source == hostenv.SourceRecommendedVM {
		fmt.Fprintf(w, "  Host Sizing    : Provision %s tier (%d+ vCPUs, %d+ GiB RAM, %d+ GiB disk — e.g. %s)\n",
			vm.Tier, vm.MinVCPUs, vm.MinMemoryGiB, vm.RecommendedDiskGiB, vm.ExampleMachineType)
	} else {
		fmt.Fprintf(w, "  Migration VM   : %d vCPUs, %s RAM%s%s (%s/%s, %s)\n",
			hp.VCPUs, ramStr, diskStr, nofileStr, hp.OS, hp.Arch, hp.Source)
	}
	if wp.SourceMinCPUCores > 0 || wp.HasSourceConnectionsAvail || wp.SourceMinConnectionsAvail > 0 || wp.SourceMinWiredTigerCache > 0 || wp.HasSourceReadTicketsAvail {
		extra := ""
		if wp.SourceMaxWTCacheFillRatio > 0 {
			extra += fmt.Sprintf(", wtFill=%.0f%%", wp.SourceMaxWTCacheFillRatio*100)
		}
		if wp.HasSourceReadTicketsAvail || wp.SourceMinReadTicketsAvail > 0 {
			extra += fmt.Sprintf(", readTickets=%d", wp.SourceMinReadTicketsAvail)
		}
		fmt.Fprintf(w, "  Source Capacity: minCores=%d, minConnAvail=%d, minWTCache=%.1f GiB%s, secondaries=%d\n",
			wp.SourceMinCPUCores, wp.SourceMinConnectionsAvail,
			float64(wp.SourceMinWiredTigerCache)/(1024*1024*1024), extra, wp.SecondaryCount)
	}
	if hp.Source != hostenv.SourceRecommendedVM {
		fmt.Fprintf(w, "  VM Sizing Fit  : [%s] tier=%s (%s)\n",
			strings.ToUpper(vm.FitStatus), vm.Tier, vm.ExampleMachineType)
	}
	fmt.Fprintf(w, "  Memory Budget  : usable=%.1f GiB | est. backfill peak=%.1f MiB | est. CDC peak=%.1f MiB (static chans=%.1f MiB)\n",
		float64(rb.UsableMemoryBytes)/(1024*1024*1024),
		float64(rb.EstimatedBackfillPeakBytes)/(1024*1024),
		float64(rb.EstimatedCDCPeakBytes)/(1024*1024),
		float64(rb.EstimatedCDCStaticChanBytes)/(1024*1024))
	fmt.Fprintf(w, "  Workload Basis : %d DB pair(s), %d migratable coll(s), effDoc=%d B, designWriteQPS=%.1f (%s)\n",
		len(cfg.DatabasePairs), wp.MigratableCollections, wp.EffectiveDocBytes, wp.DesignWriteQPS, wp.WriteQPSSource)

	fmt.Fprintf(w, "  Backfill       : parallelReads=%v | concurrentCollections=%d | maxReadPartitions=%d | workersPerPartition=%d | splits=%d | sampleSize=%d\n",
		cfg.ParallelReadsEnabled, cfg.ConcurrentCollections, cfg.MaxReadPartitions, cfg.WorkersPerPartition, cfg.MaxBackfillSplits, cfg.SampleSize)
	fmt.Fprintf(w, "                   readBatch=%d | writeBatch=%d | chanBuf=%d | seqWorkers=%d | rampUp=%s (start=%.0f, +%.0f/min)\n",
		cfg.InitialReadBatchSize, cfg.InitialWriteBatchSize, cfg.InitialChannelBufferSize, cfg.InitialMigrationWorkers,
		cfg.BackfillRampUp.Strategy, cfg.BackfillRampUp.StartQps, cfg.BackfillRampUp.RampRatePerMin)
	fmt.Fprintf(w, "  CDC            : streamPartitions=%d | workers=%d | inQueue=%d | procQueue=%d | readBatch=%d | writeBatch=%d\n",
		cfg.IncrementalStreamPartitions, cfg.IncrementalWorkerCount, cfg.IncrementalIncomingQueueSize, cfg.IncrementalProcessingQueueSize,
		cfg.IncrementalReadBatchSize, cfg.IncrementalWriteBatchSize)
	fmt.Fprintf(w, "                   fullDocumentMode=%s | groupByDistinctId=%v | flushIntervalMs=%d | saveThreshold=%d | checkpointMin=%d\n",
		cfg.FullDocumentMode, cfg.GroupOpsByDistinctId, cfg.FlushIntervalMs, cfg.SaveThreshold, cfg.CheckpointIntervalMinutes)
	fmt.Fprintf(w, "  Pool & Safety  : targetPool=%d..%d | indexConcurrency=%d | batchSplit=%v (minBatch=%d, retries=%d)\n",
		cfg.TargetMinPoolSize, cfg.TargetMaxPoolSize, cfg.IndexConcurrency,
		cfg.RetryConfig.EnableBatchSplitting, cfg.RetryConfig.MinBatchSize, cfg.RetryConfig.MaxRetries)
	fmt.Fprintf(w, "  Transforms     : dropEmptyFieldNames=%v | convertLongFieldNamesInNestedDocs=%v | convertInvalidIds=%v\n",
		cfg.DropEmptyFieldNames, cfg.ConvertLongFieldNamesInNestedDocs, cfg.RetryConfig.ConvertInvalidIds)

	if len(rec.ParameterRationale) > 0 {
		fmt.Fprintf(w, "  Key Rationale  :\n")
		for _, pr := range rec.ParameterRationale {
			fmt.Fprintf(w, "    - %s = %v: %s\n", pr.Parameter, pr.Value, pr.Reason)
		}
	}
	if len(rec.RequiredUserInputs) > 0 {
		fmt.Fprintf(w, "  Required Inputs:\n")
		for _, item := range rec.RequiredUserInputs {
			fmt.Fprintf(w, "    * %s\n", item)
		}
	}
	if len(rec.Advisories) > 0 {
		fmt.Fprintf(w, "  Advisories     :\n")
		for _, adv := range rec.Advisories {
			fmt.Fprintf(w, "    ! %s\n", adv)
		}
	}
	if rec.ConfigOutPath != "" {
		fmt.Fprintf(w, "  Config Written : %s (mode 0600, placeholder JSON with source_connection placeholder)\n", rec.ConfigOutPath)
	}
}
