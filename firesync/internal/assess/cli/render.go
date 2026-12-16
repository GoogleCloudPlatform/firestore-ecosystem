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
	fmt.Fprintf(w, " | Query Profile: source=%s (sampled_ops=%d) | CS Bursts: %d\n",
		cs.QueryProfileSource, cs.QueryOpsSampled, cs.ChangeStreamBursts)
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
		renderConfigRecommendationHuman(w, report.ConfigRecommendation, report.ConfigPath)
	}

	if report.TargetWriteProbesRun {
		fmt.Fprintf(w, "\nTarget Write Probes\n")
		if len(report.TargetProbes) == 0 {
			fmt.Fprintf(w, "  No target write probe outcomes recorded.\n")
		} else {
			supportedCnt, unsupportedCnt := 0, 0
			for _, p := range report.TargetProbes {
				if p.Supported {
					supportedCnt++
				} else {
					unsupportedCnt++
				}
			}
			fmt.Fprintf(w, "  Executed %d probe(s): %d supported, %d unsupported\n", len(report.TargetProbes), supportedCnt, unsupportedCnt)
			for _, p := range report.TargetProbes {
				status := "PASS"
				if !p.Supported {
					status = "FAIL"
				}
				if p.Error != "" {
					fmt.Fprintf(w, "    [%s] [Pair %d: %s] %s - %s (%s)\n", status, p.PairIndex, p.TargetDatabase, p.Category, p.TestName, p.Error)
				} else {
					fmt.Fprintf(w, "    [%s] [Pair %d: %s] %s - %s\n", status, p.PairIndex, p.TargetDatabase, p.Category, p.TestName)
				}
			}
		}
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

func renderConfigRecommendationHuman(w io.Writer, rec *recommend.Result, cfgPath string) {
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
	fmt.Fprintf(w, "  Target VM      : %d vCPUs, %s RAM%s%s (%s/%s, %s)\n",
		hp.VCPUs, ramStr, diskStr, nofileStr, hp.OS, hp.Arch, hp.Source)
	if wp.SourceMinCPUCores > 0 || wp.SourceMinConnectionsAvail > 0 || wp.SourceMinWiredTigerCache > 0 {
		fmt.Fprintf(w, "  Source Capacity: minCores=%d, minConnAvail=%d, minWTCache=%.1f GiB, secondaries=%d\n",
			wp.SourceMinCPUCores, wp.SourceMinConnectionsAvail,
			float64(wp.SourceMinWiredTigerCache)/(1024*1024*1024), wp.SecondaryCount)
	}
	fmt.Fprintf(w, "  VM Sizing Fit  : [%s] tier=%s (%s)\n",
		strings.ToUpper(vm.FitStatus), vm.Tier, vm.ExampleMachineType)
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
		fmt.Fprintf(w, "  Config Written : %s (mode 0600, schemaVersion 1, connectionStringFile placeholders)\n", rec.ConfigOutPath)
	}
	if rec.ConfigApplied {
		fmt.Fprintf(w, "  Config Applied : %s (%d field(s) updated; credentials and custom mappings preserved)\n", cfgPath, len(rec.AppliedChanges))
		for _, d := range rec.AppliedChanges {
			fmt.Fprintf(w, "    ~ %s: %v -> %v\n", d.Field, d.OldValue, d.NewValue)
		}
	}
}
