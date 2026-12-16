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
	"regexp"
	"strings"

	ucli "github.com/urfave/cli/v3"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/capturefile"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/compat"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/reportstore"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
)

// StatusOptions holds parsed CLI options for `firesync assess status`.
type StatusOptions struct {
	InputPath          string
	ReportID           string
	ConfigPath         string
	CheckCompatibility bool
	Recommend          RecommendCLIOptions
	List               bool
}

func statusFlags() []ucli.Flag {
	base := []ucli.Flag{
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
		&ucli.StringFlag{
			Name:  "config",
			Local: true,
			Usage: "Optional FireSync config JSON path (used with --apply-config or --recommend-config)",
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
	return append(base, recommendFlags()...)
}

func newStatusCommand(baseRT RuntimeOptions) *ucli.Command {
	return &ucli.Command{
		Name:  "status",
		Usage: "Read the latest saved assessment report from ReportStore or audit a capture JSON/JSONL file offline",
		Flags: statusFlags(),
		Action: func(_ context.Context, cmd *ucli.Command) error {
			rt := resolveRuntimeOptions(cmd, baseRT)
			return RunStatus(StatusOptions{
				InputPath:          cmd.String("input"),
				ReportID:           cmd.String("report-id"),
				ConfigPath:         strings.TrimSpace(cmd.String("config")),
				CheckCompatibility: cmd.Bool("compatibility"),
				Recommend:          parseRecommendCLIOptions(cmd),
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
	if opts.List && (opts.InputPath != "" || opts.ReportID != "" || opts.ConfigPath != "" || opts.Recommend.Enabled() || opts.Recommend.HasOverrides() || opts.Recommend.Overwrite) {
		return fail(usageErrorf("--list cannot be combined with --input, --report-id, --config, or recommendation flags"), "Run `firesync assess status --list` on its own.", nil)
	}
	if opts.ConfigPath != "" && !opts.Recommend.Enabled() {
		return fail(usageErrorf("--config on assess status requires --recommend-config, --config-out, or --apply-config"), "Pass --recommend-config, --config-out, or --apply-config with --config.", nil)
	}
	if err := validateRecommendCLIOptions(opts.Recommend, opts.ConfigPath, false); err != nil {
		return fail(err, "Check command flags with `firesync assess status --help`.", nil)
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

	var existingCfg *config.Config
	var existingCfgV1 *config.ConfigV1
	var cfgSourceURI string
	var cfgAllowInsecure bool
	if opts.ConfigPath != "" {
		loaded, cerr := loadAssessConfig(opts.ConfigPath, config.LoadOptions{})
		if cerr != nil {
			return fail(usageErrorf("load --config %q: %w", opts.ConfigPath, cerr), "Verify --config points to a valid FireSync config file (schemaVersion 1 YAML/JSON or legacy JSON).", nil)
		}
		if loaded.v1 != nil {
			existingCfgV1 = loaded.v1
			cfgAllowInsecure = loaded.v1.AllowInsecureTransport
			if len(loaded.v1.Schema.DatabasePairs) > 0 && loaded.v1.Schema.DatabasePairs[0].Source.ConnectionString != "" {
				cfgSourceURI = strings.TrimSpace(loaded.v1.Schema.DatabasePairs[0].Source.ConnectionString)
			}
		} else if loaded.legacy != nil {
			existingCfg = loaded.legacy
			cfgAllowInsecure = loaded.legacy.AllowInsecureTransport
			if len(loaded.legacy.DatabasePairs) > 0 {
				cfgSourceURI = strings.TrimSpace(loaded.legacy.DatabasePairs[0].Source.ConnectionString)
			}
		}
	}

	recExec := recommendExecutionContext{
		CLIOpts:                opts.Recommend,
		ConfigPath:             opts.ConfigPath,
		ExistingConfig:         existingCfg,
		ExistingConfigV1:       existingCfgV1,
		SourceURIHint:          cfgSourceURI,
		AllowInsecureTransport: cfgAllowInsecure,
		RT:                     rt,
	}

	var (
		report  *compat.AssessReport
		capture *schema.WorkloadCapture
		err     error
	)

	switch {
	case opts.InputPath != "":
		report, capture, err = loadStatusFromInput(opts.InputPath, opts.CheckCompatibility, recExec)
		if err != nil {
			return fail(err, "Ensure --input points to a valid workload_capture.json, checkpoint.jsonl, or assess-*.json report.", nil)
		}
	case opts.ReportID != "":
		report, _, err = store.Get(opts.ReportID)
		if err != nil {
			return fail(err, "Run `firesync assess status --list` to view available report IDs.", []string{"firesync assess status --list"})
		}
	default:
		report, _, err = store.Latest()
		if err != nil {
			return fail(err, "Run `firesync assess start --uri <mongo-uri>` first, or pass --input <workload_capture.json>.", []string{"firesync assess start --compatibility --uri <mongo-uri>"})
		}
	}

	if opts.CheckCompatibility && !report.CompatibilityChecked {
		if err := hydrateReportCompatibility(report, rt); err != nil {
			return fail(err, "Pass --input <workload_capture.json> --compatibility to run offline compatibility evaluation.", nil)
		}
	}

	if opts.Recommend.Enabled() {
		needsV1 := opts.Recommend.ConfigOutPath != "" && report.ConfigRecommendation != nil && report.ConfigRecommendation.ConfigV1 == nil
		needsEval := !report.ConfigRecommended || report.ConfigRecommendation == nil || needsV1 || opts.Recommend.HasOverrides() || opts.ConfigPath != ""
		if needsEval && capture == nil {
			if err := hydrateReportRecommendation(report, recExec); err != nil {
				return fail(err, "Pass --input <workload_capture.json> --recommend-config to compute recommendations offline.", nil)
			}
		}
		if report.ConfigRecommendation != nil {
			capAnon := report.Anonymized || (capture != nil && capture.Anonymized)
			if perr := persistRecommendedConfig(report.ConfigRecommendation, opts.Recommend, opts.ConfigPath, capAnon); perr != nil {
				return fail(perr, "Check --config-out / --apply-config options or pass --overwrite to replace an existing file.", nil)
			}
		}
		if opts.ConfigPath != "" {
			report.ConfigPath = opts.ConfigPath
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
	recExec recommendExecutionContext,
) (*compat.AssessReport, *schema.WorkloadCapture, error) {
	clean := filepath.Clean(inputPath)
	var (
		capture *schema.WorkloadCapture
		err     error
	)
	if strings.HasSuffix(strings.ToLower(clean), ".jsonl") {
		noteOut := recExec.RT.Stderr
		if !recExec.RT.allowsInfoLogs() {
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
		CapturePath:            clean,
		ConfigPath:             recExec.ConfigPath,
		ExistingConfig:         recExec.ExistingConfig,
		ExistingConfigV1:       recExec.ExistingConfigV1,
		SourceCapacity:         recExec.SourceCapacity,
		SourceURIHint:          recExec.SourceURIHint,
		AllowInsecureTransport: recExec.AllowInsecureTransport,
		CheckCompatibility:     checkCompat,
		Recommend:              recExec.CLIOpts,
		RT:                     recExec.RT,
	})
	if err != nil {
		return nil, nil, err
	}
	return report, capture, nil
}

func hydrateReportRecommendation(report *compat.AssessReport, recExec recommendExecutionContext) error {
	if report == nil {
		return fmt.Errorf("assessment report is nil")
	}
	canReuseSaved := report.ConfigRecommended && report.ConfigRecommendation != nil && recExec.CLIOpts.ApplyConfig && !recExec.CLIOpts.HasOverrides() &&
		(recExec.ExistingConfigV1 == nil || report.ConfigRecommendation.ConfigV1 != nil)
	if report.CapturePath == "" {
		if canReuseSaved {
			return nil
		}
		return fmt.Errorf("saved report %q has no linked capture file to evaluate recommendations", report.ReportID)
	}
	noteOut := recExec.RT.Stderr
	if !recExec.RT.allowsInfoLogs() {
		noteOut = io.Discard
	}
	capture, err := loadCapture(report.CapturePath, noteOut)
	if err != nil {
		if canReuseSaved {
			return nil
		}
		return fmt.Errorf("load linked capture %q for config recommendation: %w", report.CapturePath, err)
	}
	ec := recExec
	ec.Capture = capture
	if ec.SourceCapacity == nil && report.ConfigRecommendation != nil && report.ConfigRecommendation.SourceCapacity != nil {
		ec.SourceCapacity = report.ConfigRecommendation.SourceCapacity
	}
	recRes, err := evaluateRecommendation(ec)
	if err != nil {
		return err
	}
	report.ConfigRecommended = true
	report.ConfigRecommendation = recRes
	return nil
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

var reInspectHashedTok = regexp.MustCompile(`^(?:db|coll|idx|field|node|rs|path)_[0-9a-f]{10}$`)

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
			return tok == "" || tok == "_id" || tok == "_id_" || reInspectHashedTok.MatchString(tok)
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
	}
	return issues
}

func loadCapture(path string, stderr io.Writer) (*schema.WorkloadCapture, error) {
	return capturefile.Load(path, stderr)
}
