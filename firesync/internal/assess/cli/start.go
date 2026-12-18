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
	"strings"
	"sync"
	"time"

	ucli "github.com/urfave/cli/v3"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/collector"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/compat"
	assessconfig "github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/recommend"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/reportstore"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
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
	AnonymizeNames         bool
	AnonymizeSalt          string
	OutputPath             string
	ReportOutPath          string
	ExplicitFlags          map[string]bool // Flags explicitly set on the CLI (nil for direct programmatic callers)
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
			Usage: "Optional assess JSON config, shared source_connection JSON, or FireSync migrate JSON config path (never connects to the target database)",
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
			Name:  "out",
			Value: "workload_capture.json",
			Local: true,
			Usage: "Output workload capture JSON file path (crash-safe checkpointing is automatic)",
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
			opts := StartOptions{
				URI:                    cmd.String("uri"),
				ConfigPath:             cmd.String("config"),
				AllowInsecureTransport: optionalBoolFlag(cmd, "allow-insecure-transport"),
				Databases:              splitCSV(cmd.String("db")),
				ExcludeDatabases:       splitCSV(cmd.String("exclude-db")),
				Label:                  cmd.String("label"),
				WindowWeightHours:      cmd.Float64("window-weight-hours"),
				Duration:               cmd.Duration("duration"),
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
				CheckCompatibility:     cmd.Bool("compatibility"),
				Recommend:              parseRecommendCLIOptions(cmd),
				AnonymizeNames:         cmd.Bool("anonymize-names"),
				AnonymizeSalt:          cmd.String("anonymize-salt"),
				OutputPath:             cmd.String("out"),
				ReportOutPath:          cmd.String("report-out"),
				ExplicitFlags:          collectExplicitFlags(cmd),
			}
			return RunStart(ctx, opts, rt)
		},
	}
}

func collectExplicitFlags(cmd *ucli.Command) map[string]bool {
	explicit := make(map[string]bool)
	if cmd == nil {
		return explicit
	}
	for _, f := range cmd.Flags {
		for _, name := range f.Names() {
			if cmd.IsSet(name) {
				explicit[name] = true
			}
		}
	}
	return explicit
}

func validateStartOptions(opts StartOptions) error {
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
	if err := validateRecommendCLIOptions(opts.Recommend); err != nil {
		return err
	}
	return nil
}

func applyAssessConfigToStartOptions(explicit map[string]bool, opts *StartOptions, loaded *assessconfig.LoadedConfig) {
	if loaded == nil || loaded.Assess == nil {
		return
	}
	isSet := func(name string) bool { return explicit[name] }
	cfg := loaded.Assess
	if !isSet("db") && len(cfg.Databases) > 0 {
		opts.Databases = append([]string(nil), cfg.Databases...)
	}
	if !isSet("exclude-db") && len(cfg.ExcludeDatabases) > 0 {
		opts.ExcludeDatabases = append([]string(nil), cfg.ExcludeDatabases...)
	}
	if !isSet("label") && cfg.Label != "" {
		opts.Label = cfg.Label
	}
	if !isSet("window-weight-hours") && cfg.WindowWeightHours != nil {
		opts.WindowWeightHours = *cfg.WindowWeightHours
	}
	if !isSet("duration") && loaded.Durations.Duration != nil {
		opts.Duration = *loaded.Durations.Duration
	}
	if !isSet("poll-interval") && loaded.Durations.PollInterval != nil {
		opts.PollInterval = *loaded.Durations.PollInterval
	}
	if !isSet("sample-docs") && cfg.SampleDocs != nil {
		opts.SampleDocsPerColl = *cfg.SampleDocs
	}
	if !isSet("max-sample-time") && loaded.Durations.MaxSampleTime != nil {
		opts.MaxSampleTime = *loaded.Durations.MaxSampleTime
	}
	if !isSet("compatibility") && cfg.Compatibility != nil {
		opts.CheckCompatibility = *cfg.Compatibility
	}
	if !isSet("enable-profiler") && cfg.EnableProfiler != nil {
		opts.EnableProfiler = *cfg.EnableProfiler
	}
	if !isSet("profiler-sample-rate") && cfg.ProfilerSampleRate != nil {
		opts.ProfilerSampleRate = *cfg.ProfilerSampleRate
	}
	if !isSet("enable-changestreams") && cfg.EnableChangeStreams != nil {
		opts.EnableChangeStreams = *cfg.EnableChangeStreams
	}
	if !isSet("watch-burst-duration") && loaded.Durations.WatchBurstDuration != nil {
		opts.WatchBurstDuration = *loaded.Durations.WatchBurstDuration
	}
	if !isSet("watch-burst-interval") && loaded.Durations.WatchBurstInterval != nil {
		opts.WatchBurstInterval = *loaded.Durations.WatchBurstInterval
	}
	if !isSet("watch-max-events") && cfg.WatchMaxEvents != nil {
		opts.WatchMaxEventsPerBurst = *cfg.WatchMaxEvents
	}
	if !isSet("watch-full-document") && cfg.WatchFullDocument != nil {
		opts.WatchFullDoc = *cfg.WatchFullDocument
	}
	if !isSet("mongo-log-file") && cfg.MongoLogFile != "" {
		opts.MongoLogFilePath = cfg.MongoLogFile
	}
	if !isSet("source-dir") && cfg.SourceDir != "" {
		opts.SourceDir = cfg.SourceDir
	}
	if !isSet("anonymize-names") && cfg.AnonymizeNames != nil {
		opts.AnonymizeNames = *cfg.AnonymizeNames
	}
	if !isSet("anonymize-salt") && cfg.AnonymizeSalt != "" {
		opts.AnonymizeSalt = cfg.AnonymizeSalt
	}
	if !isSet("out") && cfg.Out != "" {
		opts.OutputPath = cfg.Out
	}
	if !isSet("report-out") && cfg.ReportOut != "" {
		opts.ReportOutPath = cfg.ReportOut
	}
	if rc := cfg.RecommendConfig; rc != nil {
		cliEnabled := opts.Recommend.Enabled()
		cliExplicitlyDisabled := isSet("recommend-config") && !cliEnabled
		cfgExplicitlyDisabled := !cliEnabled && rc.Enabled != nil && !*rc.Enabled
		if !cliExplicitlyDisabled && !cfgExplicitlyDisabled {
			if !isSet("recommend-config") && rc.Enabled != nil {
				opts.Recommend.RecommendConfig = *rc.Enabled
			}
			if !isSet("assess-migration-vm") && rc.AssessMigrationVM != nil {
				opts.Recommend.AssessMigrationVM = *rc.AssessMigrationVM
			}
			if !isSet("config-out") && strings.TrimSpace(rc.ConfigOut) != "" {
				opts.Recommend.ConfigOutPath = strings.TrimSpace(rc.ConfigOut)
			}
			if !isSet("overwrite") && rc.Overwrite != nil && (!isSet("config-out") || opts.Recommend.ConfigOutPath != "") {
				opts.Recommend.Overwrite = *rc.Overwrite
			}
			if !isSet("source-impact") && strings.TrimSpace(rc.SourceImpact) != "" {
				opts.Recommend.SourceImpact = strings.TrimSpace(rc.SourceImpact)
				opts.Recommend.SourceImpactSet = true
			}
			if !isSet("expected-write-qps") && rc.ExpectedWriteQPS != nil {
				opts.Recommend.ExpectedWriteQPS = *rc.ExpectedWriteQPS
				opts.Recommend.ExpectedWriteQPSSet = true
			}
		}
	}
}

// RunStart validates options, executes the read-only MongoDB capture (with optional gated
// compatibility inspection), writes an immutable AssessReport
// into the lock-free ReportStore, and renders the report to stdout.
func RunStart(ctx context.Context, opts StartOptions, rt RuntimeOptions) error {
	rt = normalizeRuntime(rt)

	fail := func(err error, remediation string) error {
		if rt.JSONOutput {
			return writeJSONEnvelopeError(rt.Stdout, "assess start", err, remediation, nil)
		}
		return err
	}

	var preloaded *assessconfig.LoadedConfig
	configHasDuration := false
	if opts.ConfigPath != "" {
		loaded, lerr := assessconfig.Load(opts.ConfigPath, opts.AllowInsecureTransport)
		if lerr != nil {
			return fail(usageErrorf("load --config %q: %w", opts.ConfigPath, lerr), "Verify --config points to a valid JSON config file.")
		}
		preloaded = loaded
		applyAssessConfigToStartOptions(opts.ExplicitFlags, &opts, loaded)
		configHasDuration = loaded.Durations.Duration != nil
	}
	// Explicit CLI --assess-migration-vm is an instantaneous tuning pass (0s polling unless
	// --duration is explicitly passed on the CLI). Otherwise, --compatibility / --recommend-config
	// (including assess_migration_vm set inside assess_config.json) default to 0s only when
	// neither CLI --duration nor assess_config.json sets duration.
	if opts.Recommend.AssessMigrationVM && opts.ExplicitFlags["assess-migration-vm"] && !opts.ExplicitFlags["duration"] {
		opts.Duration = 0
	} else if (opts.CheckCompatibility || opts.Recommend.Enabled()) && !opts.ExplicitFlags["duration"] && !configHasDuration && (opts.ExplicitFlags != nil || opts.Duration == 0) {
		opts.Duration = 0
	}

	if err := validateStartOptions(opts); err != nil {
		return fail(err, "Check command flags with `firesync assess start --help`.")
	}

	targetMeta, err := resolveMongoTargetWithLoaded(
		opts.URI, opts.ConfigPath, preloaded, opts.Databases, opts.AllowInsecureTransport,
		"--uri, --config, or MONGO_URI is required", rt,
	)
	if err != nil {
		return fail(err, "Export MONGO_URI or pass --uri / --config.")
	}

	logWriter := rt.Stderr
	if !rt.allowsWarnLogs() {
		logWriter = io.Discard
	}

	store := reportstore.New(rt.StateDir)
	startedAt := rt.NowFunc().UTC()
	var liveMu sync.Mutex
	liveStatus := reportstore.LiveRunStatus{
		RunID:           fmt.Sprintf("assess-run-%s", startedAt.Format("20060102-150405z")),
		State:           reportstore.LiveStateRunning,
		Phase:           "starting",
		PID:             os.Getpid(),
		Label:           opts.Label,
		CapturePath:     opts.OutputPath,
		StartedAt:       startedAt,
		UpdatedAt:       startedAt,
		DurationSeconds: opts.Duration.Seconds(),
	}
	_ = store.WriteLiveStatus(&liveStatus)

	markLiveFailed := func(runErr error) {
		liveMu.Lock()
		defer liveMu.Unlock()
		if runErr != nil && (ctx.Err() != nil || strings.Contains(strings.ToLower(runErr.Error()), "canceled")) {
			liveStatus.State = reportstore.LiveStateInterrupted
		} else {
			liveStatus.State = reportstore.LiveStateFailed
		}
		liveStatus.Phase = liveStatus.State
		if runErr != nil {
			liveStatus.Error = runErr.Error()
		}
		liveStatus.UpdatedAt = rt.NowFunc().UTC()
		_ = store.WriteLiveStatus(&liveStatus)
	}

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
		OnProgress: func(ps collector.ProgressSnapshot) {
			liveMu.Lock()
			defer liveMu.Unlock()
			liveStatus.Phase = ps.Phase
			liveStatus.UpdatedAt = rt.NowFunc().UTC()
			if ps.PriorDuration > 0 {
				liveStatus.PriorDurationSeconds = ps.PriorDuration.Seconds()
			}
			if !ps.WindowStartedAt.IsZero() {
				ws := ps.WindowStartedAt.UTC()
				liveStatus.WindowStartedAt = &ws
			}
			if !ps.EstimatedEndAt.IsZero() {
				ee := ps.EstimatedEndAt.UTC()
				liveStatus.EstimatedEndAt = &ee
			}
			liveStatus.Stats = reportstore.LiveRunStats{
				DatabasesScanned:          ps.DatabasesScanned,
				CollectionsCount:          ps.CollectionsCount,
				TotalIndexes:              ps.TotalIndexes,
				SampledDocuments:          ps.SampledDocuments,
				SnapshotsCount:            ps.SnapshotsCount,
				QueryOpsSampled:           ps.QueryOpsSampled,
				ChangeStreamBursts:        ps.ChangeStreamBursts,
				ChangeStreamEvents:        ps.ChangeStreamEvents,
				ChangeStreamInsertEvents:  ps.ChangeStreamInsertEvents,
				ChangeStreamUpdateEvents:  ps.ChangeStreamUpdateEvents,
				ChangeStreamReplaceEvents: ps.ChangeStreamReplaceEvents,
				ChangeStreamDeleteEvents:  ps.ChangeStreamDeleteEvents,
				ObservedReadOps:           ps.ObservedReadOps,
				ObservedWriteOps:          ps.ObservedWriteOps,
				ObservedInsertOps:         ps.ObservedInsertOps,
				ObservedQueryOps:          ps.ObservedQueryOps,
				ObservedUpdateOps:         ps.ObservedUpdateOps,
				ObservedDeleteOps:         ps.ObservedDeleteOps,
				ObservedGetMoreOps:        ps.ObservedGetMoreOps,
				ObservedDocsReturned:      ps.ObservedDocsReturned,
				ObservedDocsInserted:      ps.ObservedDocsInserted,
				ObservedDocsUpdated:       ps.ObservedDocsUpdated,
				ObservedDocsDeleted:       ps.ObservedDocsDeleted,
				WarningsCount:             ps.WarningsCount,
			}
			_ = store.WriteLiveStatus(&liveStatus)
		},
		AnonymizeNames:         opts.AnonymizeNames,
		AnonymizeSalt:          opts.AnonymizeSalt,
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
		markLiveFailed(err)
		return fail(err, "Verify MongoDB connectivity, TLS settings, and read-only privileges.")
	}

	report, err := buildAssessReport(capture, buildReportOptions{
		CapturePath:            opts.OutputPath,
		ConfigPath:             opts.ConfigPath,
		ConfigKind:             targetMeta.configKind,
		SourceCapacity:         liveSourceCap,
		SourceURIHint:          targetMeta.uri,
		AllowInsecureTransport: targetMeta.allowInsecureTransport,
		FullDocumentMode:       targetMeta.fullDocumentMode,
		CheckCompatibility:     opts.CheckCompatibility,
		Recommend:              opts.Recommend,
		DeferNextActions:       true,
		RT:                     rt,
	})
	if err != nil {
		markLiveFailed(err)
		return fail(err, "")
	}

	if report.ConfigRecommended && report.ConfigRecommendation != nil {
		if perr := persistRecommendedConfig(report.ConfigRecommendation, opts.Recommend); perr != nil {
			markLiveFailed(perr)
			return fail(perr, "Check --config-out path permissions or pass --overwrite to replace an existing file.")
		}
	}

	if _, _, serr := store.PutWithPrepare(report, func(r *compat.AssessReport) {
		r.NextActions = buildNextActions(r)
	}); serr != nil {
		if opts.ReportOutPath == "" && opts.OutputPath == "" {
			markLiveFailed(serr)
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
			markLiveFailed(merr)
			return fail(merr, "")
		}
		if werr := collector.WriteFileAtomic(opts.ReportOutPath, append(rawRep, '\n')); werr != nil {
			markLiveFailed(werr)
			return fail(fmt.Errorf("write --report-out %q: %w", opts.ReportOutPath, werr), "")
		}
	}

	liveMu.Lock()
	liveStatus.State = reportstore.LiveStateCompleted
	liveStatus.Phase = "completed"
	liveStatus.ReportID = report.ReportID
	liveStatus.ReportPath = report.ReportPath
	liveStatus.UpdatedAt = rt.NowFunc().UTC()
	populateFinalLiveStats(&liveStatus.Stats, report, capture)
	_ = store.WriteLiveStatus(&liveStatus)
	liveMu.Unlock()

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
	ConfigKind             string
	SourceCapacity         *recommend.SourceClusterCapacity
	SourceURIHint          string
	AllowInsecureTransport bool
	FullDocumentMode       string
	CheckCompatibility     bool
	Recommend              RecommendCLIOptions
	DeferNextActions       bool
	RT                     RuntimeOptions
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
		ConfigKind:           opts.ConfigKind,
		Anonymized:           capture.Anonymized,
		CompatibilityChecked: opts.CheckCompatibility,
		Cluster:              capture.Cluster,
		Prerequisites:        compat.EvaluatePrerequisites(capture, compat.PrereqOptions{FullDocumentMode: opts.FullDocumentMode}),
		CaptureSummary:       compat.SummarizeCapture(capture),
		PrivacyAudit: compat.PrivacyAuditSummary{
			Pass:       len(auditIssues) == 0,
			Anonymized: capture.Anonymized,
			Failures:   auditIssues,
		},
		Warnings: append([]string(nil), capture.Warnings...),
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
	} else if report.ConfigPath != "" && (report.ConfigKind == "" || report.ConfigKind == "migrate") {
		actions = append(actions, compat.NextAction{
			Command:     fmt.Sprintf("firesync -config=%s -mode=backfill-only -dry-run", report.ConfigPath),
			Description: "Preview migration partitioning with a dry run before starting backfill.",
		})
	}
	if report.ConfigRecommended && report.ConfigRecommendation != nil {
		rec := report.ConfigRecommendation
		switch {
		case rec.ConfigOutPath != "":
			actions = append(actions, compat.NextAction{
				Command:     fmt.Sprintf("cat %s", rec.ConfigOutPath),
				Description: "Review the placeholder recommended migration configuration JSON.",
			})
		case report.ReportID != "":
			actions = append(actions, compat.NextAction{
				Command:     fmt.Sprintf("firesync assess status --report-id %s --config-out ./recommended_config.json", report.ReportID),
				Description: "Write the placeholder recommended migration configuration JSON (0600 permissions, preserving recorded source capacity and options).",
			})
		default:
			capPath := strings.TrimSpace(report.CapturePath)
			if capPath == "" {
				capPath = "<workload_capture.json>"
			}
			actions = append(actions, compat.NextAction{
				Command:     fmt.Sprintf("firesync assess status --input %s --config-out ./recommended_config.json", capPath),
				Description: "Write the placeholder recommended migration configuration JSON (0600 permissions).",
			})
		}
	}
	return actions
}

func populateFinalLiveStats(dst *reportstore.LiveRunStats, report *compat.AssessReport, capture *schema.WorkloadCapture) {
	if dst == nil || report == nil {
		return
	}
	cs := report.CaptureSummary
	dst.DatabasesScanned = cs.DatabasesCount
	dst.CollectionsCount = cs.CollectionsCount
	dst.TotalIndexes = cs.TotalIndexes
	dst.SampledDocuments = cs.SampledDocuments
	dst.SnapshotsCount = cs.SnapshotsCount
	if cs.QueryOpsSampled > dst.QueryOpsSampled {
		dst.QueryOpsSampled = cs.QueryOpsSampled
	}
	dst.ChangeStreamBursts = cs.ChangeStreamBursts
	dst.ChangeStreamEvents = cs.ChangeStreamEvents
	if cs.ObservedReadOps > dst.ObservedReadOps {
		dst.ObservedReadOps = cs.ObservedReadOps
	}
	if cs.ObservedWriteOps > dst.ObservedWriteOps {
		dst.ObservedWriteOps = cs.ObservedWriteOps
	}
	dst.WarningsCount = len(report.Warnings)
	if capture != nil {
		var ins, upd, rep, del int
		for _, b := range capture.ChangeStreamBursts {
			ins += b.InsertEvents
			upd += b.UpdateEvents
			rep += b.ReplaceEvents
			del += b.DeleteEvents
		}
		dst.ChangeStreamInsertEvents = ins
		dst.ChangeStreamUpdateEvents = upd
		dst.ChangeStreamReplaceEvents = rep
		dst.ChangeStreamDeleteEvents = del
	}
}
