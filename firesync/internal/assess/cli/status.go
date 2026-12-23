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
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	ucli "github.com/urfave/cli/v3"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/capturefile"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/compat"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/reportstore"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

// StatusOptions holds parsed CLI options for `firesync assess status`.
type StatusOptions struct {
	InputPath          string
	ReportID           string
	CheckCompatibility bool
	List               bool
}

func statusFlags() []ucli.Flag {
	return []ucli.Flag{
		&ucli.StringFlag{
			Name:  "input",
			Local: true,
			Usage: "Optional path to a workload_capture.json, checkpoint.jsonl, or saved assess-*.json report (defaults to latest report in ReportStore)",
		},
		&ucli.StringFlag{
			Name:  "report-id",
			Local: true,
			Usage: "Optional saved report ID from ReportStore (e.g. assess-20261215-024500z)",
		},
		&ucli.BoolFlag{
			Name:  "compatibility",
			Local: true,
			Usage: "Evaluate and display the Firestore Enterprise MongoDB compatibility report (runs offline evaluation when reading a raw capture file)",
		},
		&ucli.BoolFlag{
			Name:  "list",
			Local: true,
			Usage: "List saved assessment reports in the local ReportStore",
		},
	}
}

func newStatusCommand(baseRT RuntimeOptions) *ucli.Command {
	return &ucli.Command{
		Name:  "status",
		Usage: "Show live assessment progress and collected stats for an active run, read the latest saved report, or audit a capture file offline",
		Flags: statusFlags(),
		Action: func(_ context.Context, cmd *ucli.Command) error {
			rt := resolveRuntimeOptions(cmd, baseRT)
			return RunStatus(StatusOptions{
				InputPath:          cmd.String("input"),
				ReportID:           cmd.String("report-id"),
				CheckCompatibility: cmd.Bool("compatibility"),
				List:               cmd.Bool("list"),
			}, rt)
		},
	}
}

// RunStatus reads an assessment report from the lock-free ReportStore or audits a local capture file.
func RunStatus(opts StatusOptions, rt RuntimeOptions) error {
	rt = normalizeRuntime(rt)

	fail := func(err error, remediation string, actions []string) error {
		if rt.JSONOutput {
			return writeJSONEnvelopeError(rt.Stdout, "assess status", err, remediation, actions)
		}
		return err
	}

	if opts.InputPath != "" && opts.ReportID != "" {
		return fail(usageErrorf("--input and --report-id cannot be used together"), "Pass either --input or --report-id.", nil)
	}
	if opts.List && (opts.InputPath != "" || opts.ReportID != "") {
		return fail(usageErrorf("--list cannot be combined with --input or --report-id"), "Run `firesync assess status --list` on its own.", nil)
	}

	store := reportstore.New(rt.StateDir)
	if opts.List {
		items, err := store.List()
		if err != nil {
			return fail(err, "Verify permissions on the ReportStore directory.", nil)
		}
		if items == nil {
			items = []reportstore.Summary{}
		}
		var actions []string
		if len(items) > 0 {
			actions = []string{fmt.Sprintf("firesync assess status --report-id %s", items[0].ReportID)}
		} else {
			actions = []string{"firesync assess start --uri <mongo-uri>"}
		}
		if rt.JSONOutput {
			return writeJSONEnvelopeOK(rt.Stdout, "assess status", map[string]any{
				"store_dir": store.Dir(),
				"reports":   items,
			}, actions)
		}
		renderReportListHuman(rt.Stdout, store.Dir(), items)
		return nil
	}

	var (
		report  *compat.AssessReport
		capture *schema.WorkloadCapture
		err     error
	)

	switch {
	case opts.InputPath != "":
		report, capture, err = loadStatusFromInput(opts.InputPath, opts.CheckCompatibility, rt)
		if err != nil {
			return fail(err, "Ensure --input points to a valid workload_capture.json, checkpoint.jsonl, or assess-*.json report.", nil)
		}
	case opts.ReportID != "":
		report, _, err = store.Get(opts.ReportID)
		if err != nil {
			return fail(err, "Run `firesync assess status --list` to view available report IDs.", []string{"firesync assess status --list"})
		}
	default:
		live, lerr := store.ReadLiveStatus(rt.NowFunc().UTC())
		if lerr == nil && live != nil && live.State == reportstore.LiveStateRunning {
			if opts.CheckCompatibility {
				return fail(
					fmt.Errorf("assessment run %s is currently in progress (%.1f%% complete, %s remaining)", live.RunID, live.ProgressPercent, formatDurationCompact(live.RemainingSeconds)),
					"Wait for the active assessment run to finish, or pass --report-id <id> or --input <workload_capture.json> to inspect a completed capture.",
					[]string{"firesync assess status", "firesync assess status --list"},
				)
			}
			actions := []string{"firesync assess status"}
			if rt.JSONOutput {
				return writeJSONEnvelopeOK(rt.Stdout, "assess status", live, actions)
			}
			renderLiveRunStatusHuman(rt.Stdout, live)
			return nil
		}
		report, _, err = store.Latest()
		if err != nil {
			if lerr == nil && live != nil && live.State != reportstore.LiveStateCompleted && !opts.CheckCompatibility {
				actions := []string{"firesync assess start --uri <mongo-uri>"}
				if rt.JSONOutput {
					return writeJSONEnvelopeOK(rt.Stdout, "assess status", live, actions)
				}
				renderLiveRunStatusHuman(rt.Stdout, live)
				return nil
			}
			return fail(err, "Run `firesync assess start --uri <mongo-uri>` first, or pass --input <workload_capture.json>.", []string{"firesync assess start --compatibility --uri <mongo-uri>"})
		}
	}

	if opts.CheckCompatibility && !report.CompatibilityChecked {
		if err := hydrateReportCompatibility(report, rt); err != nil {
			return fail(err, "Pass --input <workload_capture.json> --compatibility to run offline compatibility evaluation.", nil)
		}
	}

	report.NextActions = buildNextActions(report)

	if rt.JSONOutput {
		return writeJSONEnvelopeOK(rt.Stdout, "assess status", report, nextActionCommands(report.NextActions))
	}
	renderAssessReportHuman(rt.Stdout, report, capture)
	return nil
}

func loadStatusFromInput(
	inputPath string,
	checkCompat bool,
	rt RuntimeOptions,
) (*compat.AssessReport, *schema.WorkloadCapture, error) {
	clean := filepath.Clean(inputPath)
	var (
		capture *schema.WorkloadCapture
		err     error
	)
	if strings.HasSuffix(strings.ToLower(clean), ".jsonl") {
		noteOut := rt.Stderr
		if !rt.allowsInfoLogs() {
			noteOut = io.Discard
		}
		capture, err = loadCapture(clean, noteOut)
		if err != nil {
			return nil, nil, err
		}
	} else {
		raw, rerr := os.ReadFile(clean)
		if rerr != nil {
			return nil, nil, rerr
		}
		if reportstore.IsReportJSON(raw) {
			rep, perr := reportstore.Parse(raw, clean)
			if perr != nil {
				return nil, nil, perr
			}
			return rep, nil, nil
		}
		var cap schema.WorkloadCapture
		if uerr := json.Unmarshal(raw, &cap); uerr != nil {
			return nil, nil, uerr
		}
		capture = &cap
	}
	report, err := buildAssessReport(capture, buildReportOptions{
		CapturePath:        clean,
		CheckCompatibility: checkCompat,
	})
	if err != nil {
		return nil, nil, err
	}
	return report, capture, nil
}

func hydrateReportCompatibility(report *compat.AssessReport, rt RuntimeOptions) error {
	if report == nil || report.CapturePath == "" {
		return fmt.Errorf("saved report %q was generated without --compatibility and has no linked capture file", report.ReportID)
	}
	noteOut := rt.Stderr
	if !rt.allowsInfoLogs() {
		noteOut = io.Discard
	}
	capture, err := loadCapture(report.CapturePath, noteOut)
	if err != nil {
		return fmt.Errorf("load linked capture %q for compatibility evaluation: %w", report.CapturePath, err)
	}
	compRes, err := compat.Evaluate(capture)
	if err != nil {
		return err
	}
	report.CompatibilityChecked = true
	report.Compatibility = compRes
	return nil
}

func auditCapturePrivacy(capture *schema.WorkloadCapture) []string {
	var issues []string
	checkURI := func(label, s string) {
		if anonymize.HasUnscrubbedURIsInText(s) {
			issues = append(issues, fmt.Sprintf("unscrubbed MongoDB URI credential pattern in %s", label))
		}
	}
	for i, w := range capture.Warnings {
		checkURI(fmt.Sprintf("warnings[%d]", i), w)
	}
	if capture.Anonymized {
		isHashed := func(tok string) bool {
			return tok == "" || tok == "_id" || tok == "_id_" || anonymize.IsRedactedToken(tok)
		}
		if !isHashed(capture.Cluster.ClusterID) {
			issues = append(issues, fmt.Sprintf("unhashed cluster_id in anonymized capture: %q", capture.Cluster.ClusterID))
		}
		if !isHashed(capture.Cluster.ReplicaSetName) {
			issues = append(issues, fmt.Sprintf("unhashed replica_set_name in anonymized capture: %q", capture.Cluster.ReplicaSetName))
		}
		for _, n := range capture.Cluster.NodesDiscovered {
			if !isHashed(n) {
				issues = append(issues, fmt.Sprintf("unhashed node name in anonymized capture: %q", n))
				break
			}
		}
		for _, c := range capture.Collections {
			if !isHashed(c.Database) || !isHashed(c.Collection) {
				issues = append(issues, fmt.Sprintf("unhashed namespace in anonymized capture: %s.%s", c.Database, c.Collection))
				break
			}
		}
		for _, c := range capture.Collections {
			foundUnhashedShard := false
			for sh := range c.ShardDistribution {
				if !isHashed(sh) {
					issues = append(issues, fmt.Sprintf("unhashed shard name in anonymized capture: %q", sh))
					foundUnhashedShard = true
					break
				}
			}
			if foundUnhashedShard {
				break
			}
		}
		for _, snap := range capture.Snapshots {
			if !isHashed(snap.ShardID) {
				issues = append(issues, fmt.Sprintf("unhashed snapshot shard_id in anonymized capture: %q", snap.ShardID))
				break
			}
		}
	}
	return issues
}

func loadCapture(path string, stderr io.Writer) (*schema.WorkloadCapture, error) {
	return capturefile.Load(path, stderr)
}
