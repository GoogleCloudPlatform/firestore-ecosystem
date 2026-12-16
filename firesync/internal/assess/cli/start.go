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
	"strings"
	"time"

	ucli "github.com/urfave/cli/v3"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/collector"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/compat"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/recommend"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/reportstore"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
)

// StartOptions holds parsed CLI options for `firesync assess start`.
type StartOptions struct {
	URI                    string
	ConfigPath             string
	AllowInsecureTransport *bool // nil when --allow-insecure-transport was omitted
	Databases              []string
	ExcludeDatabases       []string
	Label                  string
	WindowWeightHours      float64
	Duration               time.Duration
	PollInterval           time.Duration
	SampleDocsPerColl      int
	MaxSampleTime          time.Duration
	EnableProfiler         bool
	ProfilerSampleRate     float64
	EnableChangeStreams    bool
	WatchBurstDuration     time.Duration
	WatchBurstInterval     time.Duration
	WatchMaxEventsPerBurst int
	WatchFullDoc           bool
	MongoLogFilePath       string
	SourceDir              string
	CheckCompatibility     bool // Strictly gates compatibility report & extra compatibility collection
	Recommend              RecommendCLIOptions
	ProbeWrites            bool // Strictly opt-in target Firestore write probes (requires --config)
	AnonymizeNames         bool
	AnonymizeSalt          string
	CheckpointPath         string
	OutputPath             string
	ReportOutPath          string
}

func startFlags() []ucli.Flag {
	return []ucli.Flag{
		// Keep --uri empty with no EnvVars source so -h or parse errors never print MONGO_URI credentials.
		&ucli.StringFlag{
			Name:  "uri",
			Local: true,
			Usage: "MongoDB connection URI (defaults to MONGO_URI env var to keep credentials out of process args)",
		},
		&ucli.StringFlag{
			Name:  "config",
			Local: true,
			Usage: "Optional FireSync config JSON path to read source connectionString and database list (connects to target only with --probe-writes)",
		},
		&ucli.BoolFlag{
			Name:  "allow-insecure-transport",
			Local: true,
			Usage: "Allow plaintext mongodb:// URIs or disabled TLS certificate/hostname verification (for local or debug environments only)",
		},
		&ucli.BoolFlag{
			Name:  "compatibility",
			Local: true,
			Usage: "Enable Firestore Enterprise MongoDB compatibility checks, extra compatibility inspection, and compatibility report output (defaults --duration to 0s unless --duration is explicitly set)",
		},
		&ucli.BoolFlag{
			Name:  "probe-writes",
			Local: true,
			Usage: "OPT-IN: run live target Firestore write probes using --config (writes and deletes temporary test documents on target)",
		},
		&ucli.StringFlag{
			Name:  "db",
			Local: true,
			Usage: "Comma-separated list of databases to include (default: all non-system DBs)",
		},
		&ucli.StringFlag{
			Name:  "exclude-db",
			Local: true,
			Usage: "Comma-separated list of databases to exclude",
		},
		&ucli.StringFlag{
			Name:  "label",
			Value: "continuous",
			Local: true,
			Usage: "Window label (e.g. peak, offpeak, batch, continuous)",
		},
		&ucli.Float64Flag{
			Name:  "window-weight-hours",
			Local: true,
			Usage: "Optional hours/week represented by this window (for multi-window sampling)",
		},
		&ucli.DurationFlag{
			Name:  "duration",
			Value: 1 * time.Hour,
			Local: true,
			Usage: "Total sampling duration (default 1h; defaults to 0s when --compatibility or --recommend-config is set and --duration is omitted)",
		},
		&ucli.DurationFlag{
			Name:  "poll-interval",
			Value: 30 * time.Second,
			Local: true,
			Usage: "Interval between serverStatus polls",
		},
		&ucli.IntFlag{
			Name:  "sample-docs",
			Value: 200,
			Local: true,
			Usage: "Max documents to $sample per collection (0 disables document sampling)",
		},
		&ucli.DurationFlag{
			Name:  "max-sample-time",
			Value: 10 * time.Second,
			Local: true,
			Usage: "Timeout per collection $sample",
		},
		&ucli.BoolFlag{
			Name:  "enable-profiler",
			Local: true,
			Usage: "OPT-IN: temporarily enable sampled profiler (auto-restored on exit)",
		},
		&ucli.Float64Flag{
			Name:  "profiler-sample-rate",
			Value: 0.02,
			Local: true,
			Usage: "Profiler sampleRate when --enable-profiler is set",
		},
		&ucli.BoolFlag{
			Name:  "enable-changestreams",
			Value: true,
			Local: true,
			Usage: "Run bounded duty-cycled Change Stream bursts",
		},
		&ucli.DurationFlag{
			Name:  "watch-burst-duration",
			Value: 30 * time.Second,
			Local: true,
			Usage: "Duration of each Change Stream burst",
		},
		&ucli.DurationFlag{
			Name:  "watch-burst-interval",
			Value: 1 * time.Hour,
			Local: true,
			Usage: "Interval between Change Stream bursts",
		},
		&ucli.IntFlag{
			Name:  "watch-max-events",
			Value: 5000,
			Local: true,
			Usage: "Max events per Change Stream burst",
		},
		&ucli.BoolFlag{
			Name:  "watch-full-document",
			Local: true,
			Usage: "OPT-IN: request fullDocument:updateLookup during Change Stream bursts",
		},
		&ucli.StringFlag{
			Name:  "mongo-log-file",
			Local: true,
			Usage: "Optional offline MongoDB slow-query log file (.log or .gz; supports 4.4-9.0+ JSON and 2.6-4.2 plain-text)",
		},
		&ucli.StringFlag{
			Name:  "source-dir",
			Local: true,
			Usage: "OPTIONAL: application source code directory to inventory MongoDB $-operators (and unsupported commands when --compatibility is set)",
		},
		&ucli.BoolFlag{
			Name:  "anonymize-names",
			Local: true,
			Usage: "Deterministically hash database, collection, index, field, and host names",
		},
		&ucli.StringFlag{
			Name:  "anonymize-salt",
			Local: true,
			Usage: "Optional salt for deterministic hashing across multi-window runs",
		},
		&ucli.StringFlag{
			Name:  "checkpoint",
			Local: true,
			Usage: "Optional append-only JSONL checkpoint path for crash recovery",
		},
		&ucli.StringFlag{
			Name:  "out",
			Value: "workload_capture.json",
			Local: true,
			Usage: "Output workload capture JSON file path",
		},
		&ucli.StringFlag{
			Name:  "report-out",
			Local: true,
			Usage: "Optional explicit path to write the assessment report JSON in addition to the ReportStore",
		},
	}
}

func startCommandFlags() []ucli.Flag {
	return append(startFlags(), recommendFlags()...)
}

func newStartCommand(baseRT RuntimeOptions) *ucli.Command {
	return &ucli.Command{
		Name:  "start",
		Usage: "Run a read-only MongoDB preflight check, workload capture, and optional Firestore compatibility or config recommendation report",
		Flags: startCommandFlags(),
		Action: func(ctx context.Context, cmd *ucli.Command) error {
			rt := resolveRuntimeOptions(cmd, baseRT)
			checkCompat := cmd.Bool("compatibility")
			recOpts := parseRecommendCLIOptions(cmd)
			dur := cmd.Duration("duration")
			// When --compatibility or --recommend-config is enabled and --duration is not
			// explicitly set, default to instant metadata + $sample evaluation (0s) instead
			// of waiting 1 hour.
			if (checkCompat || recOpts.Enabled()) && !cmd.IsSet("duration") {
				dur = 0
			}
			return RunStart(ctx, StartOptions{
				URI:                    cmd.String("uri"),
				ConfigPath:             cmd.String("config"),
				AllowInsecureTransport: optionalBoolFlag(cmd, "allow-insecure-transport"),
				Databases:              splitCSV(cmd.String("db")),
				ExcludeDatabases:       splitCSV(cmd.String("exclude-db")),
				Label:                  cmd.String("label"),
				WindowWeightHours:      cmd.Float64("window-weight-hours"),
				Duration:               dur,
				PollInterval:           cmd.Duration("poll-interval"),
				SampleDocsPerColl:      cmd.Int("sample-docs"),
				MaxSampleTime:          cmd.Duration("max-sample-time"),
				EnableProfiler:         cmd.Bool("enable-profiler"),
				ProfilerSampleRate:     cmd.Float64("profiler-sample-rate"),
				EnableChangeStreams:    cmd.Bool("enable-changestreams"),
				WatchBurstDuration:     cmd.Duration("watch-burst-duration"),
				WatchBurstInterval:     cmd.Duration("watch-burst-interval"),
				WatchMaxEventsPerBurst: cmd.Int("watch-max-events"),
				WatchFullDoc:           cmd.Bool("watch-full-document"),
				MongoLogFilePath:       cmd.String("mongo-log-file"),
				SourceDir:              cmd.String("source-dir"),
				CheckCompatibility:     checkCompat,
				Recommend:              recOpts,
				ProbeWrites:            cmd.Bool("probe-writes"),
				AnonymizeNames:         cmd.Bool("anonymize-names"),
				AnonymizeSalt:          cmd.String("anonymize-salt"),
				CheckpointPath:         cmd.String("checkpoint"),
				OutputPath:             cmd.String("out"),
				ReportOutPath:          cmd.String("report-out"),
			}, rt)
		},
	}
}

func validateStartOptions(opts StartOptions, rt RuntimeOptions) error {
	if err := collector.ValidateCollectOptions(collector.Options{
		EnableProfiler:     opts.EnableProfiler,
		LogFilePath:        opts.MongoLogFilePath,
		Duration:           opts.Duration,
		PollInterval:       opts.PollInterval,
		WindowWeightHours:  opts.WindowWeightHours,
		SampleDocsPerColl:  opts.SampleDocsPerColl,
		ProfilerSampleRate: opts.ProfilerSampleRate,
	}, true); err != nil {
		return wrapUsageError(err)
	}
	if opts.ProbeWrites {
		if strings.TrimSpace(opts.ConfigPath) == "" {
			return usageErrorf("--probe-writes requires --config with target Firestore connection details")
		}
		if rt.TargetProbeRunner == nil {
			return usageErrorf("--probe-writes is not supported by this legacy driver build; run the main firesync binary")
		}
	}
	if err := validateRecommendCLIOptions(opts.Recommend, opts.ConfigPath, opts.AnonymizeNames); err != nil {
		return err
	}
	return nil
}

// RunStart validates options, executes the read-only MongoDB capture (with optional gated
// compatibility inspection and optional target write probes), writes an immutable AssessReport
// into the lock-free ReportStore, and renders the report to stdout.
func RunStart(ctx context.Context, opts StartOptions, rt RuntimeOptions) error {
	rt = normalizeRuntime(rt)

	fail := func(err error, remediation string) error {
		if rt.JSONOutput {
			return writeJSONEnvelopeError(rt.Stdout, "assess start", err, remediation, nil)
		}
		return err
	}

	if err := validateStartOptions(opts, rt); err != nil {
		return fail(err, "Check command flags with `firesync assess start --help`.")
	}

	targetMeta, err := resolveMongoTarget(
		opts.URI, opts.ConfigPath, opts.Databases, opts.AllowInsecureTransport,
		"--uri, --config, or MONGO_URI is required", rt,
	)
	if err != nil {
		return fail(err, "Export MONGO_URI or pass --uri / --config.")
	}
	if opts.Recommend.ApplyConfig {
		// Pre-validate the on-disk --config without transient CLI --allow-insecure-transport
		// mutation so plaintext configs fail fast before running a live capture.
		if _, cerr := loadAssessConfig(opts.ConfigPath, config.LoadOptions{}); cerr != nil {
			return fail(
				usageErrorf("validate --config %q for --apply-config (without CLI --allow-insecure-transport): %w", opts.ConfigPath, cerr),
				"Enable TLS 1.2+ in --config or explicitly set allowInsecureTransport: true in the config file before using --apply-config.",
			)
		}
	}

	logWriter := rt.Stderr
	if !rt.allowsWarnLogs() {
		logWriter = io.Discard
	}

	sharedRedactor := anonymize.New(opts.AnonymizeNames, opts.AnonymizeSalt)
	var liveSourceCap *recommend.SourceClusterCapacity

	collOpts := collector.Options{
		URI:                    targetMeta.uri,
		Databases:              targetMeta.dbs,
		ExcludeDatabases:       opts.ExcludeDatabases,
		Label:                  opts.Label,
		WindowWeightHours:      opts.WindowWeightHours,
		Duration:               opts.Duration,
		PollInterval:           opts.PollInterval,
		SampleDocsPerColl:      opts.SampleDocsPerColl,
		DisableDocSampling:     opts.SampleDocsPerColl == 0,
		MaxSampleTime:          opts.MaxSampleTime,
		EnableProfiler:         opts.EnableProfiler,
		ProfilerSampleRate:     opts.ProfilerSampleRate,
		EnableChangeStreams:    opts.EnableChangeStreams,
		WatchBurstDuration:     opts.WatchBurstDuration,
		WatchBurstInterval:     opts.WatchBurstInterval,
		WatchMaxEventsPerBurst: opts.WatchMaxEventsPerBurst,
		WatchFullDoc:           opts.WatchFullDoc,
		LogFilePath:            opts.MongoLogFilePath,
		SourceDir:              opts.SourceDir,
		CheckCompatibility:     opts.CheckCompatibility,
		CollectSourceCapacity:  opts.Recommend.Enabled(),
		OnSourceCapacity: func(sc *recommend.SourceClusterCapacity) {
			liveSourceCap = sc
		},
		AnonymizeNames:         opts.AnonymizeNames,
		AnonymizeSalt:          opts.AnonymizeSalt,
		Redactor:               sharedRedactor,
		CheckpointPath:         opts.CheckpointPath,
		OutputPath:             opts.OutputPath,
		ToolVersion:            fullToolVersion(),
		AllowInsecureTransport: targetMeta.allowInsecureTransport,
		LogWriter:              logWriter,
		ErrWriter:              rt.Stderr,
	}

	if rt.allowsInfoLogs() {
		fmt.Fprintf(rt.Stderr, "[%s] Starting read-only assessment (duration=%s, compatibility=%v, anonymize=%v)...\n",
			fullToolVersion(), collOpts.Duration, collOpts.CheckCompatibility, collOpts.AnonymizeNames)
	}

	runCtx, stopSignals := notifyCollectSignals(ctx)
	stopAfter := context.AfterFunc(runCtx, stopSignals)
	defer func() {
		stopAfter()
		stopSignals()
	}()

	capture, err := rt.CollectorFunc(runCtx, collOpts)
	if err != nil {
		return fail(err, "Verify MongoDB connectivity, TLS settings, and read-only privileges.")
	}

	var probeResults []compat.TargetProbeResult
	if opts.ProbeWrites {
		if rt.allowsInfoLogs() {
			fmt.Fprintf(rt.Stderr, "[firesync assess] Running opt-in target Firestore write probes using %s...\n", opts.ConfigPath)
		}
		probeResults, err = rt.TargetProbeRunner(runCtx, opts.ConfigPath, opts.AllowInsecureTransport, rt.Stderr)
		if err != nil {
			return fail(fmt.Errorf("target write probes failed: %w", err), "Verify target Firestore connectivity and permissions in --config.")
		}
		if opts.AnonymizeNames || capture.Anonymized {
			probeRedactor := sharedRedactor
			if !probeRedactor.Enabled() {
				probeRedactor = anonymize.New(true, opts.AnonymizeSalt)
			}
			probeResults = redactTargetProbeResults(probeResults, probeRedactor)
		}
	}

	report, err := buildAssessReport(capture, buildReportOptions{
		CapturePath:            opts.OutputPath,
		ConfigPath:             opts.ConfigPath,
		ExistingConfig:         targetMeta.loadedConfig,
		ExistingConfigV1:       targetMeta.loadedConfigV1,
		SourceCapacity:         liveSourceCap,
		SourceURIHint:          targetMeta.uri,
		AllowInsecureTransport: targetMeta.allowInsecureTransport,
		FullDocumentMode:       targetMeta.fullDocumentMode,
		CheckCompatibility:     opts.CheckCompatibility,
		Recommend:              opts.Recommend,
		ProbeWrites:            opts.ProbeWrites,
		TargetProbes:           probeResults,
		DeferNextActions:       true,
		RT:                     rt,
	})
	if err != nil {
		return fail(err, "")
	}

	if report.ConfigRecommended && report.ConfigRecommendation != nil {
		if perr := persistRecommendedConfig(report.ConfigRecommendation, opts.Recommend, opts.ConfigPath, capture.Anonymized); perr != nil {
			return fail(perr, "Check --config-out / --apply-config path permissions or pass --overwrite to replace an existing file.")
		}
	}

	store := reportstore.New(rt.StateDir)
	if _, _, serr := store.PutWithPrepare(report, func(r *compat.AssessReport) {
		r.NextActions = buildNextActions(r)
	}); serr != nil {
		if opts.ReportOutPath == "" && opts.OutputPath == "" {
			return fail(serr, "Pass --state-dir <writable-dir> or --report-out <path>.")
		}
		if rt.allowsWarnLogs() {
			fmt.Fprintf(rt.Stderr, "[firesync assess] WARNING: could not persist report to %s: %v\n", store.Dir(), serr)
		}
		report.NextActions = buildNextActions(report)
	}

	if opts.ReportOutPath != "" {
		rawRep, merr := json.MarshalIndent(report, "", "  ")
		if merr != nil {
			return fail(merr, "")
		}
		if werr := collector.WriteFileAtomic(opts.ReportOutPath, append(rawRep, '\n')); werr != nil {
			return fail(fmt.Errorf("write --report-out %q: %w", opts.ReportOutPath, werr), "")
		}
	}

	if rt.allowsInfoLogs() {
		fmt.Fprintf(rt.Stderr, "[firesync assess] Assessment complete: %d collections, %d snapshots, %d Change Stream bursts -> %s\n",
			len(capture.Collections), len(capture.Snapshots), len(capture.ChangeStreamBursts), opts.OutputPath)
	}

	if rt.JSONOutput {
		return writeJSONEnvelopeOK(rt.Stdout, "assess start", report, nextActionCommands(report.NextActions))
	}
	renderAssessReportHuman(rt.Stdout, report, capture)
	return nil
}

type buildReportOptions struct {
	CapturePath            string
	ConfigPath             string
	ExistingConfig         *config.Config
	ExistingConfigV1       *config.ConfigV1
	SourceCapacity         *recommend.SourceClusterCapacity
	SourceURIHint          string
	AllowInsecureTransport bool
	FullDocumentMode       string
	CheckCompatibility     bool
	Recommend              RecommendCLIOptions
	ProbeWrites            bool
	TargetProbes           []compat.TargetProbeResult
	DeferNextActions       bool
	RT                     RuntimeOptions
}

func redactTargetProbeResults(in []compat.TargetProbeResult, redactor *anonymize.Redactor) []compat.TargetProbeResult {
	if len(in) == 0 || redactor == nil || !redactor.Enabled() {
		return in
	}
	out := make([]compat.TargetProbeResult, len(in))
	for i, r := range in {
		rawDB := r.TargetDatabase
		redDB := redactor.DB(rawDB)
		r.TargetDatabase = redDB
		if r.Error != "" {
			var repl map[string]string
			if rawDB != "" && redDB != rawDB {
				repl = map[string]string{rawDB: redDB}
			}
			r.Error = redactor.SanitizeWarning(r.Error, repl)
		}
		out[i] = r
	}
	return out
}

func buildAssessReport(capture *schema.WorkloadCapture, opts buildReportOptions) (*compat.AssessReport, error) {
	auditIssues := auditCapturePrivacy(capture)
	genAt := capture.GeneratedAt.UTC()
	if genAt.IsZero() {
		genAt = time.Now().UTC()
	}
	report := &compat.AssessReport{
		GeneratedAt:          genAt,
		ToolVersion:          capture.ToolVersion,
		CaptureSchemaVersion: capture.SchemaVersion,
		CapturePath:          opts.CapturePath,
		ConfigPath:           opts.ConfigPath,
		Anonymized:           capture.Anonymized,
		CompatibilityChecked: opts.CheckCompatibility,
		TargetWriteProbesRun: opts.ProbeWrites,
		Cluster:              capture.Cluster,
		Prerequisites:        compat.EvaluatePrerequisites(capture, compat.PrereqOptions{FullDocumentMode: opts.FullDocumentMode}),
		CaptureSummary:       compat.SummarizeCapture(capture),
		PrivacyAudit: compat.PrivacyAuditSummary{
			Pass:       len(auditIssues) == 0,
			Anonymized: capture.Anonymized,
			Failures:   auditIssues,
		},
		TargetProbes: opts.TargetProbes,
		Warnings:     append([]string(nil), capture.Warnings...),
	}
	if opts.CheckCompatibility {
		compRes, err := compat.Evaluate(capture)
		if err != nil {
			return nil, err
		}
		report.Compatibility = compRes
	}
	if opts.Recommend.Enabled() {
		recRes, err := evaluateRecommendation(recommendExecutionContext{
			Capture:                capture,
			SourceCapacity:         opts.SourceCapacity,
			CLIOpts:                opts.Recommend,
			ConfigPath:             opts.ConfigPath,
			ExistingConfig:         opts.ExistingConfig,
			ExistingConfigV1:       opts.ExistingConfigV1,
			SourceURIHint:          opts.SourceURIHint,
			AllowInsecureTransport: opts.AllowInsecureTransport,
			RT:                     opts.RT,
		})
		if err != nil {
			return nil, err
		}
		report.ConfigRecommended = true
		report.ConfigRecommendation = recRes
	}
	if !opts.DeferNextActions {
		report.NextActions = buildNextActions(report)
	}
	return report, nil
}

func buildNextActions(report *compat.AssessReport) []compat.NextAction {
	if report == nil {
		return nil
	}
	var actions []compat.NextAction
	if report.ReportID != "" {
		actions = append(actions, compat.NextAction{
			Command:     fmt.Sprintf("firesync assess status --report-id %s --json", report.ReportID),
			Description: "Inspect this saved assessment report in machine-readable JSON.",
		})
	}
	if !report.CompatibilityChecked {
		if report.CapturePath != "" {
			actions = append(actions, compat.NextAction{
				Command:     fmt.Sprintf("firesync assess status --input %s --compatibility", report.CapturePath),
				Description: "Run offline Firestore Enterprise compatibility evaluation on this capture (or re-run `firesync assess start --compatibility` for extended live signals).",
			})
		} else {
			actions = append(actions, compat.NextAction{
				Command:     "firesync assess start --compatibility",
				Description: "Run full Firestore Enterprise MongoDB 8.0 compatibility checks.",
			})
		}
	} else if report.Compatibility != nil && report.Compatibility.Summary.Blockers > 0 {
		actions = append(actions, compat.NextAction{
			Command:     "firesync assess start --compatibility --source-dir <app-repo>",
			Description: "Resolve compatibility blockers above (apply proposed FireSync transform flags where applicable) and re-run check.",
		})
	} else if report.ConfigPath != "" {
		actions = append(actions, compat.NextAction{
			Command:     fmt.Sprintf("firesync -config=%s -mode=backfill-only -dry-run", report.ConfigPath),
			Description: "Preview migration partitioning with a dry run before starting backfill.",
		})
	}
	if report.ConfigRecommended && report.ConfigRecommendation != nil {
		rec := report.ConfigRecommendation
		capPath := strings.TrimSpace(report.CapturePath)
		if capPath == "" {
			capPath = "<workload_capture.json>"
		}
		switch {
		case rec.ConfigOutPath != "":
			actions = append(actions, compat.NextAction{
				Command:     fmt.Sprintf("firesync -config=%s -mode=backfill-only -dry-run", rec.ConfigOutPath),
				Description: "Fill in source/target credentials in the generated starter config, then run a dry-run backfill.",
			})
		case rec.ConfigApplied && report.ConfigPath != "":
			actions = append(actions, compat.NextAction{
				Command:     fmt.Sprintf("firesync -config=%s -mode=backfill-only -dry-run", report.ConfigPath),
				Description: "Validate the updated configuration with a dry-run backfill.",
			})
		case report.ConfigPath != "":
			actions = append(actions, compat.NextAction{
				Command:     fmt.Sprintf("firesync assess status --input %s --config %s --apply-config", capPath, report.ConfigPath),
				Description: "Apply the recommended tunables and transform flags into your existing FireSync config in place.",
			})
		default:
			actions = append(actions, compat.NextAction{
				Command:     fmt.Sprintf("firesync assess status --input %s --config-out ./%s", capPath, config.DefaultConfigV1Path),
				Description: "Write the recommended starter FireSync YAML configuration file (0600 permissions).",
			})
		}
	}
	return actions
}
