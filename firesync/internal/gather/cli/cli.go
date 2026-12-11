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

// Package cli implements the firesync gather command-line subcommands (collect,
// restore-profiler, inspect, scan-source, simulate, and version) shared across
// all driver build variants.
package cli

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/gather/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/gather/collector"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/gather/mongoclient"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/gather/scanner"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/gather/simulate"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/gather/schema"
)

// Semantic process exit codes matching FireSync CLI conventions.
const (
	ExitCodeOK      = 0
	ExitCodeRuntime = 1
	ExitCodeUsage   = 2
)

// toolVersion is overridden at build time via -ldflags "-X .../internal/gather/cli.toolVersion=<ver>".
var toolVersion = "1.0.0"

func fullToolVersion() string {
	return fmt.Sprintf("firesync gather %s [%s]", toolVersion, mongoclient.CurrentDriverInfo().Summary())
}

// UsageError indicates invalid CLI arguments, flags, or configuration (exit code 2).
// It implements ExitCode() int so callers (including future urfave/cli/v3 ExitCoder
// handlers) can exit cleanly after deferred cleanup completes.
type UsageError struct {
	Err error
}

func (e *UsageError) Error() string {
	if e == nil || e.Err == nil {
		return ""
	}
	return e.Err.Error()
}

func (e *UsageError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// ExitCode returns ExitCodeUsage (2).
func (e *UsageError) ExitCode() int {
	return ExitCodeUsage
}

func usageErrorf(format string, args ...any) error {
	return &UsageError{Err: fmt.Errorf(format, args...)}
}

func wrapUsageError(err error) error {
	if err == nil {
		return nil
	}
	var ue *UsageError
	if errors.As(err, &ue) {
		return err
	}
	return &UsageError{Err: err}
}

// ExitCode resolves err into a FireSync semantic exit code:
// 0 for nil, ec.ExitCode() when err implements ExitCode() int, and 1 otherwise.
func ExitCode(err error) int {
	if err == nil {
		return ExitCodeOK
	}
	var ec interface{ ExitCode() int }
	if errors.As(err, &ec) {
		return ec.ExitCode()
	}
	return ExitCodeRuntime
}

// RuntimeOptions holds host-CLI streams and inherited global persistent options
// (such as --json, --log-level, and a --log-file-backed stderr writer).
type RuntimeOptions struct {
	Stdout     io.Writer
	Stderr     io.Writer
	Getenv     func(string) string
	JSONOutput bool
	LogLevel   string
}

func normalizeRuntime(rt RuntimeOptions) RuntimeOptions {
	if rt.Stdout == nil {
		rt.Stdout = io.Discard
	}
	if rt.Stderr == nil {
		rt.Stderr = io.Discard
	}
	if rt.Getenv == nil {
		rt.Getenv = os.Getenv
	}
	return rt
}

func (rt RuntimeOptions) allowsInfoLogs() bool {
	switch strings.ToLower(strings.TrimSpace(rt.LogLevel)) {
	case "warn", "warning", "error":
		return false
	default:
		return true
	}
}

func (rt RuntimeOptions) allowsWarnLogs() bool {
	return !strings.EqualFold(strings.TrimSpace(rt.LogLevel), "error")
}

// SubcommandSpec describes a firesync gather subcommand and constructs its FlagSet.
// Keeping this declarative makes flag-contract verification and Wave 2 CLI mounting share
// a single source of truth across cmd/firesync and legacy driver wrappers.
type SubcommandSpec struct {
	Name        string
	Description string
	NewFlagSet  func() *flag.FlagSet
}

func subcommandSpecs() []SubcommandSpec {
	return []SubcommandSpec{
		{
			Name:        "collect",
			Description: "Connect read-only to MongoDB (On-Prem or Atlas) and write a PII-free workload capture file",
			NewFlagSet: func() *flag.FlagSet {
				fs := flag.NewFlagSet("firesync gather collect", flag.ContinueOnError)
				bindCollectFlags(fs)
				return fs
			},
		},
		{
			Name:        "restore-profiler",
			Description: "Restore MongoDB profiler settings saved in a sidecar file from an interrupted run",
			NewFlagSet: func() *flag.FlagSet {
				fs := flag.NewFlagSet("firesync gather restore-profiler", flag.ContinueOnError)
				bindRestoreProfilerFlags(fs)
				return fs
			},
		},
		{
			Name:        "inspect",
			Description: "Audit a generated capture JSON/JSONL file locally before sharing it",
			NewFlagSet: func() *flag.FlagSet {
				fs := flag.NewFlagSet("firesync gather inspect", flag.ContinueOnError)
				bindInspectFlags(fs)
				return fs
			},
		},
		{
			Name:        "scan-source",
			Description: "(OPTIONAL) Inventory MongoDB $-operator tokens in application source code",
			NewFlagSet: func() *flag.FlagSet {
				fs := flag.NewFlagSet("firesync gather scan-source", flag.ContinueOnError)
				bindScanSourceFlags(fs)
				return fs
			},
		},
		{
			Name:        "simulate",
			Description: "Generate a synthetic workload capture JSON file for dry-run testing",
			NewFlagSet: func() *flag.FlagSet {
				fs := flag.NewFlagSet("firesync gather simulate", flag.ContinueOnError)
				bindSimulateFlags(fs)
				return fs
			},
		},
		{
			Name:        "version",
			Description: "Print tool, driver variant, and capture schema version",
			NewFlagSet: func() *flag.FlagSet {
				return flag.NewFlagSet("firesync gather version", flag.ContinueOnError)
			},
		},
	}
}

// Subcommands returns the ordered list of firesync gather subcommand definitions.
func Subcommands() []SubcommandSpec {
	return subcommandSpecs()
}

func subcommandNames() []string {
	specs := subcommandSpecs()
	names := make([]string, len(specs))
	for i, s := range specs {
		names[i] = s.Name
	}
	return names
}

func findSubcommandSpec(name string) (SubcommandSpec, bool) {
	for _, spec := range subcommandSpecs() {
		if spec.Name == name {
			return spec, true
		}
	}
	return SubcommandSpec{}, false
}

// Run executes the firesync gather subcommand and returns an error on failure.
// Usage and configuration errors wrap *UsageError (exit code 2).
func Run(ctx context.Context, args []string, stdout, stderr io.Writer, getenv func(string) string) error {
	return RunWithOptions(ctx, args, RuntimeOptions{
		Stdout: stdout,
		Stderr: stderr,
		Getenv: getenv,
	})
}

// RunWithOptions executes the firesync gather subcommand with explicit host-CLI runtime options.
func RunWithOptions(ctx context.Context, args []string, rt RuntimeOptions) error {
	if ctx == nil {
		ctx = context.Background()
	}
	rt = normalizeRuntime(rt)

	if len(args) < 1 {
		printUsage(rt.Stderr)
		return usageErrorf("missing gather subcommand (expected one of: %s)", strings.Join(subcommandNames(), ", "))
	}

	sub := args[0]
	rest := args[1:]

	switch sub {
	case "collect":
		return cmdCollect(ctx, rest, rt)
	case "restore-profiler":
		return cmdRestoreProfiler(ctx, rest, rt)
	case "scan-source":
		return cmdScanSource(rest, rt)
	case "inspect":
		return cmdInspect(rest, rt)
	case "simulate":
		return cmdSimulate(rest, rt)
	case "version", "--version":
		return cmdVersion(rest, rt)
	case "help", "--help", "-h":
		return cmdHelp(rest, rt)
	default:
		printUsage(rt.Stderr)
		if hint := suggestSubcommand(sub, subcommandNames()); hint != "" {
			return usageErrorf("unknown gather subcommand %q (did you mean %q?)", sub, hint)
		}
		return usageErrorf("unknown gather subcommand %q (expected one of: %s)", sub, strings.Join(subcommandNames(), ", "))
	}
}

func cmdHelp(args []string, rt RuntimeOptions) error {
	if len(args) == 0 {
		printUsage(rt.Stdout)
		return nil
	}
	if len(args) > 1 {
		return usageErrorf("unexpected positional arguments for help: %v", args[1:])
	}
	spec, ok := findSubcommandSpec(args[0])
	if !ok {
		if hint := suggestSubcommand(args[0], subcommandNames()); hint != "" {
			return usageErrorf("unknown gather help topic %q (did you mean %q?)", args[0], hint)
		}
		return usageErrorf("unknown gather help topic %q (expected one of: %s)", args[0], strings.Join(subcommandNames(), ", "))
	}
	printFlagSetUsage(spec.NewFlagSet(), rt.Stdout)
	return nil
}

func suggestSubcommand(input string, candidates []string) string {
	lower := strings.ToLower(strings.TrimSpace(input))
	if lower == "" {
		return ""
	}
	best := ""
	bestDist := 3 // require edit distance <= 2
	for _, cand := range candidates {
		if strings.HasPrefix(cand, lower) && len(lower) >= 2 {
			return cand
		}
		if d := levenshteinDistance(lower, cand); d < bestDist {
			bestDist = d
			best = cand
		}
	}
	return best
}

func levenshteinDistance(a, b string) int {
	ra, rb := []rune(a), []rune(b)
	if len(ra) == 0 {
		return len(rb)
	}
	if len(rb) == 0 {
		return len(ra)
	}
	prev := make([]int, len(rb)+1)
	curr := make([]int, len(rb)+1)
	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(ra); i++ {
		curr[0] = i
		for j := 1; j <= len(rb); j++ {
			cost := 1
			if ra[i-1] == rb[j-1] {
				cost = 0
			}
			del := prev[j] + 1
			ins := curr[j-1] + 1
			sub := prev[j-1] + cost
			m := del
			if ins < m {
				m = ins
			}
			if sub < m {
				m = sub
			}
			curr[j] = m
		}
		prev, curr = curr, prev
	}
	return prev[len(rb)]
}

func printFlagSetUsage(fs *flag.FlagSet, w io.Writer) {
	fs.SetOutput(w)
	fmt.Fprintf(w, "Usage of %s:\n", fs.Name())
	fs.PrintDefaults()
}

func parseSubcommandFlags(fs *flag.FlagSet, args []string, stdout io.Writer) (helpShown bool, err error) {
	fs.SetOutput(io.Discard)
	fs.Usage = func() {}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			printFlagSetUsage(fs, stdout)
			return true, nil
		}
		return false, wrapUsageError(err)
	}
	if fs.NArg() > 0 {
		return false, usageErrorf("unexpected positional arguments: %v", fs.Args())
	}
	return false, nil
}

func writeJSONStdout(w io.Writer, v any) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(w, string(data))
	return err
}

func printUsage(w io.Writer) {
	fmt.Fprintf(w, "firesync gather - Zero-PII Read-Only MongoDB Workload Telemetry Collector\n")
	fmt.Fprintf(w, "Driver build: %s\n\n", mongoclient.CurrentDriverInfo().Summary())
	fmt.Fprintf(w, "USAGE:\n  firesync gather <command> [flags]\n\n")
	fmt.Fprintf(w, "COMMANDS:\n")
	for _, spec := range subcommandSpecs() {
		fmt.Fprintf(w, "  %-17s %s\n", spec.Name, spec.Description)
	}
	fmt.Fprintf(w, `
EXAMPLES:
  # 24-hour read-only production capture (export MONGO_URI to keep credentials out of argv/ps)
  export MONGO_URI="mongodb+srv://readonly_user:password@cluster.example.mongodb.net/?authSource=admin"
  firesync gather collect --duration 24h --anonymize-names \
    --checkpoint ./capture.jsonl --out ./workload_capture.json

  # Reuse source URI and databases from an existing FireSync config file (never connects to target)
  firesync gather collect --config ./mongodb_replication_config.json --duration 24h --out ./workload_capture.json

  # Audit the generated file locally before sharing
  firesync gather inspect --input ./workload_capture.json

  # Generate a synthetic sample capture for dry runs
  firesync gather simulate --duration-hours 24 --out ./sample_capture.json
`)
}

func resolveConfigSource(cfgPath, currentURI string, currentDBs []string, allowInsecureFlag *bool) (string, []string, bool, error) {
	cfg, err := config.LoadConfigWithOptions(cfgPath, config.LoadOptions{
		AllowInsecureTransport: allowInsecureFlag,
	})
	if err != nil {
		return "", nil, false, usageErrorf("load --config %q: %w", cfgPath, err)
	}
	if len(cfg.DatabasePairs) == 0 {
		return "", nil, false, usageErrorf("--config %q contains no databasePairs", cfgPath)
	}

	resolvedURI := currentURI
	if resolvedURI == "" {
		uniqueURIs := make(map[string]struct{})
		for _, pair := range cfg.DatabasePairs {
			u := strings.TrimSpace(pair.Source.ConnectionString)
			if u != "" {
				uniqueURIs[u] = struct{}{}
				if resolvedURI == "" {
					resolvedURI = u
				}
			}
		}
		if len(uniqueURIs) > 1 {
			return "", nil, false, usageErrorf("--config %q defines %d distinct source connection strings; pass --uri or MONGO_URI to select one cluster", cfgPath, len(uniqueURIs))
		}
	}

	resolvedDBs := currentDBs
	if len(resolvedDBs) == 0 {
		seen := make(map[string]bool)
		for _, pair := range cfg.DatabasePairs {
			db := strings.TrimSpace(pair.Source.Database)
			if db != "" && !seen[db] {
				seen[db] = true
				resolvedDBs = append(resolvedDBs, db)
			}
		}
	}
	return resolvedURI, resolvedDBs, cfg.AllowInsecureTransport, nil
}

// --- collect ---

// CollectOptions holds parsed CLI options for firesync gather collect.
type CollectOptions struct {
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
	AnonymizeNames         bool
	AnonymizeSalt          string
	CheckpointPath         string
	OutputPath             string
}

type collectFlagValues struct {
	uri            *string
	configPath     *string
	allowInsecure  *bool
	dbs            *string
	excludeDBs     *string
	label          *string
	weightHours    *float64
	duration       *time.Duration
	pollInterval   *time.Duration
	sampleDocs     *int
	maxSampleTime  *time.Duration
	enableProfiler *bool
	profilerRate   *float64
	enableCS       *bool
	burstDur       *time.Duration
	burstInterval  *time.Duration
	burstMax       *int
	watchFullDoc   *bool
	mongoLogFile   *string
	sourceDir      *string
	anonymizeNames *bool
	anonymizeSalt  *string
	checkpoint     *string
	out            *string
}

func bindCollectFlags(fs *flag.FlagSet) *collectFlagValues {
	return &collectFlagValues{
		// Keep the flag default empty so -h or flag parse errors never print MONGO_URI credentials.
		uri:            fs.String("uri", "", "MongoDB connection URI (defaults to MONGO_URI env var to keep credentials out of process args)"),
		configPath:     fs.String("config", "", "Optional FireSync config JSON path to read source connectionString and database list (never connects to target)"),
		allowInsecure:  fs.Bool("allow-insecure-transport", false, "Allow plaintext mongodb:// URIs or disabled TLS certificate/hostname verification (for local or debug environments only)"),
		dbs:            fs.String("db", "", "Comma-separated list of databases to include (default: all non-system DBs)"),
		excludeDBs:     fs.String("exclude-db", "", "Comma-separated list of databases to exclude"),
		label:          fs.String("label", "continuous", "Window label (e.g. peak, offpeak, batch, continuous)"),
		weightHours:    fs.Float64("window-weight-hours", 0, "Optional hours/week represented by this window (for multi-window sampling)"),
		duration:       fs.Duration("duration", 1*time.Hour, "Total sampling duration (e.g. 15m, 24h, 168h)"),
		pollInterval:   fs.Duration("poll-interval", 30*time.Second, "Interval between serverStatus polls"),
		sampleDocs:     fs.Int("sample-docs", 200, "Max documents to $sample per collection (0 disables document sampling)"),
		maxSampleTime:  fs.Duration("max-sample-time", 10*time.Second, "Timeout per collection $sample"),
		enableProfiler: fs.Bool("enable-profiler", false, "OPT-IN: temporarily enable sampled profiler (auto-restored on exit)"),
		profilerRate:   fs.Float64("profiler-sample-rate", 0.02, "Profiler sampleRate when --enable-profiler is set"),
		enableCS:       fs.Bool("enable-changestreams", true, "Run bounded duty-cycled Change Stream bursts"),
		burstDur:       fs.Duration("watch-burst-duration", 30*time.Second, "Duration of each Change Stream burst"),
		burstInterval:  fs.Duration("watch-burst-interval", 1*time.Hour, "Interval between Change Stream bursts"),
		burstMax:       fs.Int("watch-max-events", 5000, "Max events per Change Stream burst"),
		watchFullDoc:   fs.Bool("watch-full-document", false, "OPT-IN: request fullDocument:updateLookup during Change Stream bursts"),
		mongoLogFile:   fs.String("mongo-log-file", "", "Optional offline MongoDB slow-query log file (.log or .gz; supports 4.4-9.0+ JSON and 2.6-4.2 plain-text)"),
		sourceDir:      fs.String("source-dir", "", "OPTIONAL: application source code directory to inventory MongoDB $-operators"),
		anonymizeNames: fs.Bool("anonymize-names", false, "Deterministically hash database, collection, index, field, and host names"),
		anonymizeSalt:  fs.String("anonymize-salt", "", "Optional salt for deterministic hashing across multi-window runs"),
		checkpoint:     fs.String("checkpoint", "", "Optional append-only JSONL checkpoint path for crash recovery"),
		out:            fs.String("out", "workload_capture.json", "Output workload capture JSON file path"),
	}
}

func visitedBoolFlag(fs *flag.FlagSet, name string, val *bool) *bool {
	var out *bool
	fs.Visit(func(f *flag.Flag) {
		if f.Name == name {
			v := *val
			out = &v
		}
	})
	return out
}

func resolveMongoTarget(uri, cfgPath string, dbs []string, allowInsecure *bool, missingURIMsg string, rt RuntimeOptions) (string, []string, bool, error) {
	resolvedURI := uri
	if resolvedURI == "" {
		resolvedURI = rt.Getenv("MONGO_URI")
	}
	resolvedDBs := dbs
	effectiveAllowInsecure := allowInsecure != nil && *allowInsecure
	if cfgPath != "" {
		var err error
		resolvedURI, resolvedDBs, effectiveAllowInsecure, err = resolveConfigSource(cfgPath, resolvedURI, resolvedDBs, allowInsecure)
		if err != nil {
			return "", nil, false, err
		}
	}
	if resolvedURI == "" {
		return "", nil, false, usageErrorf("%s", missingURIMsg)
	}
	if warn, err := mongoclient.ValidateTransportSecurity(resolvedURI, effectiveAllowInsecure); err != nil {
		return "", nil, false, wrapUsageError(err)
	} else if warn != "" && rt.allowsWarnLogs() {
		fmt.Fprintf(rt.Stderr, "[firesync gather] WARNING: %s\n", warn)
	}
	return resolvedURI, resolvedDBs, effectiveAllowInsecure, nil
}

func cmdCollect(ctx context.Context, args []string, rt RuntimeOptions) error {
	fs := flag.NewFlagSet("firesync gather collect", flag.ContinueOnError)
	vals := bindCollectFlags(fs)
	if helpShown, err := parseSubcommandFlags(fs, args, rt.Stdout); err != nil || helpShown {
		return err
	}

	return RunCollect(ctx, CollectOptions{
		URI:                    *vals.uri,
		ConfigPath:             *vals.configPath,
		AllowInsecureTransport: visitedBoolFlag(fs, "allow-insecure-transport", vals.allowInsecure),
		Databases:              splitCSV(*vals.dbs),
		ExcludeDatabases:       splitCSV(*vals.excludeDBs),
		Label:                  *vals.label,
		WindowWeightHours:      *vals.weightHours,
		Duration:               *vals.duration,
		PollInterval:           *vals.pollInterval,
		SampleDocsPerColl:      *vals.sampleDocs,
		MaxSampleTime:          *vals.maxSampleTime,
		EnableProfiler:         *vals.enableProfiler,
		ProfilerSampleRate:     *vals.profilerRate,
		EnableChangeStreams:    *vals.enableCS,
		WatchBurstDuration:     *vals.burstDur,
		WatchBurstInterval:     *vals.burstInterval,
		WatchMaxEventsPerBurst: *vals.burstMax,
		WatchFullDoc:           *vals.watchFullDoc,
		MongoLogFilePath:       *vals.mongoLogFile,
		SourceDir:              *vals.sourceDir,
		AnonymizeNames:         *vals.anonymizeNames,
		AnonymizeSalt:          *vals.anonymizeSalt,
		CheckpointPath:         *vals.checkpoint,
		OutputPath:             *vals.out,
	}, rt)
}

// RunCollect validates options and executes a read-only MongoDB workload capture.
func RunCollect(ctx context.Context, opts CollectOptions, rt RuntimeOptions) error {
	rt = normalizeRuntime(rt)

	if opts.EnableProfiler && opts.MongoLogFilePath != "" {
		return usageErrorf("--enable-profiler and --mongo-log-file cannot be used together (choose live profiling or offline log parsing)")
	}
	if opts.Duration < 0 {
		return usageErrorf("--duration must be >= 0")
	}
	if opts.PollInterval <= 0 {
		return usageErrorf("--poll-interval must be > 0")
	}
	if math.IsNaN(opts.WindowWeightHours) || math.IsInf(opts.WindowWeightHours, 0) || opts.WindowWeightHours < 0 {
		return usageErrorf("--window-weight-hours must be a finite number >= 0")
	}
	if opts.SampleDocsPerColl < 0 {
		return usageErrorf("--sample-docs must be >= 0")
	}
	if math.IsNaN(opts.ProfilerSampleRate) || math.IsInf(opts.ProfilerSampleRate, 0) || opts.ProfilerSampleRate <= 0 || opts.ProfilerSampleRate > 1.0 {
		return usageErrorf("--profiler-sample-rate must be a finite number in (0, 1.0]")
	}

	resolvedURI, resolvedDBs, effectiveAllowInsecure, err := resolveMongoTarget(
		opts.URI, opts.ConfigPath, opts.Databases, opts.AllowInsecureTransport,
		"--uri, --config, or MONGO_URI is required", rt,
	)
	if err != nil {
		return err
	}

	logWriter := rt.Stderr
	if !rt.allowsWarnLogs() {
		logWriter = io.Discard
	}

	collOpts := collector.Options{
		URI:                    resolvedURI,
		Databases:              resolvedDBs,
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
		AnonymizeNames:         opts.AnonymizeNames,
		AnonymizeSalt:          opts.AnonymizeSalt,
		CheckpointPath:         opts.CheckpointPath,
		OutputPath:             opts.OutputPath,
		ToolVersion:            fullToolVersion(),
		AllowInsecureTransport: effectiveAllowInsecure,
		LogWriter:              logWriter,
		ErrWriter:              rt.Stderr,
	}

	if rt.allowsInfoLogs() {
		fmt.Fprintf(rt.Stderr, "[%s] Starting read-only workload capture (duration=%s, anonymize=%v)...\n",
			fullToolVersion(), collOpts.Duration, collOpts.AnonymizeNames)
	}

	runCtx, stopSignals := notifyCollectSignals(ctx)
	stopAfter := context.AfterFunc(runCtx, stopSignals)
	defer func() {
		stopAfter()
		stopSignals()
	}()

	capture, err := collector.Run(runCtx, collOpts)
	if err != nil {
		return err
	}

	if rt.allowsInfoLogs() {
		fmt.Fprintf(rt.Stderr, "[firesync gather] Capture complete: %d collections, %d snapshots, %d Change Stream bursts -> %s\n",
			len(capture.Collections), len(capture.Snapshots), len(capture.ChangeStreamBursts), opts.OutputPath)
		if len(capture.Warnings) > 0 {
			fmt.Fprintf(rt.Stderr, "[firesync gather] %d warning(s) recorded in capture file. Run `firesync gather inspect --input %s` to review.\n",
				len(capture.Warnings), opts.OutputPath)
		}
	}

	if rt.JSONOutput {
		return writeJSONStdout(rt.Stdout, map[string]any{
			"output_path":          opts.OutputPath,
			"schema_version":       capture.SchemaVersion,
			"tool_version":         capture.ToolVersion,
			"anonymized":           capture.Anonymized,
			"collections":          len(capture.Collections),
			"snapshots":            len(capture.Snapshots),
			"change_stream_bursts": len(capture.ChangeStreamBursts),
			"warnings":             len(capture.Warnings),
		})
	}
	return nil
}

// --- restore-profiler ---

// RestoreProfilerOptions holds parsed CLI options for firesync gather restore-profiler.
type RestoreProfilerOptions struct {
	URI                    string
	ConfigPath             string
	FromPath               string
	AllowInsecureTransport *bool // nil when --allow-insecure-transport was omitted
}

type restoreProfilerFlagValues struct {
	uri           *string
	configPath    *string
	from          *string
	allowInsecure *bool
}

func bindRestoreProfilerFlags(fs *flag.FlagSet) *restoreProfilerFlagValues {
	return &restoreProfilerFlagValues{
		uri:           fs.String("uri", "", "MongoDB connection URI (defaults to MONGO_URI env var)"),
		configPath:    fs.String("config", "", "Optional FireSync config JSON path to read source connectionString (never connects to target)"),
		from:          fs.String("from", "", "Path to the .profiler_state.json sidecar file written by an interrupted capture"),
		allowInsecure: fs.Bool("allow-insecure-transport", false, "Allow plaintext mongodb:// URIs or disabled TLS certificate/hostname verification (for local or debug environments only)"),
	}
}

func cmdRestoreProfiler(ctx context.Context, args []string, rt RuntimeOptions) error {
	fs := flag.NewFlagSet("firesync gather restore-profiler", flag.ContinueOnError)
	vals := bindRestoreProfilerFlags(fs)
	if helpShown, err := parseSubcommandFlags(fs, args, rt.Stdout); err != nil || helpShown {
		return err
	}

	return RunRestoreProfiler(ctx, RestoreProfilerOptions{
		URI:                    *vals.uri,
		ConfigPath:             *vals.configPath,
		FromPath:               *vals.from,
		AllowInsecureTransport: visitedBoolFlag(fs, "allow-insecure-transport", vals.allowInsecure),
	}, rt)
}

// RunRestoreProfiler restores saved MongoDB profiler settings from a sidecar state file.
func RunRestoreProfiler(ctx context.Context, opts RestoreProfilerOptions, rt RuntimeOptions) error {
	rt = normalizeRuntime(rt)

	if opts.FromPath == "" {
		return usageErrorf("--from is required")
	}
	resolvedURI, _, effectiveAllowInsecure, err := resolveMongoTarget(
		opts.URI, opts.ConfigPath, nil, opts.AllowInsecureTransport,
		"--uri, --config, or MONGO_URI is required to restore profiler state", rt,
	)
	if err != nil {
		return err
	}

	restored, err := collector.RestoreProfilerFromFile(ctx, resolvedURI, effectiveAllowInsecure, opts.FromPath, nil)
	if err != nil {
		return fmt.Errorf("restored %d database(s) before error: %w", restored, err)
	}
	if rt.JSONOutput {
		return writeJSONStdout(rt.Stdout, map[string]any{
			"from":               opts.FromPath,
			"restored_databases": restored,
		})
	}
	fmt.Fprintf(rt.Stdout, "Restored profiler settings for %d database(s) from %s\n", restored, opts.FromPath)
	return nil
}

// --- scan-source ---

// ScanSourceOptions holds parsed CLI options for firesync gather scan-source.
type ScanSourceOptions struct {
	SourceDir      string
	AnonymizeNames bool
	AnonymizeSalt  string
	OutputPath     string
}

type scanSourceFlagValues struct {
	dir            *string
	anonymizeNames *bool
	anonymizeSalt  *string
	out            *string
}

func bindScanSourceFlags(fs *flag.FlagSet) *scanSourceFlagValues {
	return &scanSourceFlagValues{
		dir:            fs.String("source-dir", "", "Application source code directory to scan for MongoDB $-operators"),
		anonymizeNames: fs.Bool("anonymize-names", false, "Deterministically hash root_dir and sample file paths"),
		anonymizeSalt:  fs.String("anonymize-salt", "", "Optional salt for deterministic path hashing"),
		out:            fs.String("out", "", "Optional JSON output file (default: stdout)"),
	}
}

func cmdScanSource(args []string, rt RuntimeOptions) error {
	fs := flag.NewFlagSet("firesync gather scan-source", flag.ContinueOnError)
	vals := bindScanSourceFlags(fs)
	if helpShown, err := parseSubcommandFlags(fs, args, rt.Stdout); err != nil || helpShown {
		return err
	}
	return RunScanSource(ScanSourceOptions{
		SourceDir:      *vals.dir,
		AnonymizeNames: *vals.anonymizeNames,
		AnonymizeSalt:  *vals.anonymizeSalt,
		OutputPath:     *vals.out,
	}, rt)
}

// RunScanSource scans an optional application source directory for MongoDB $-operators.
func RunScanSource(opts ScanSourceOptions, rt RuntimeOptions) error {
	rt = normalizeRuntime(rt)

	if opts.SourceDir == "" {
		return usageErrorf("--source-dir is required")
	}

	redactor := anonymize.New(opts.AnonymizeNames, opts.AnonymizeSalt)
	res, err := scanner.ScanSourceDirRedacted(opts.SourceDir, 0, redactor)
	if err != nil {
		return err
	}
	data, err := json.MarshalIndent(res, "", "  ")
	if err != nil {
		return err
	}
	if opts.OutputPath != "" {
		if err := collector.WriteFileAtomic(opts.OutputPath, append(data, '\n')); err != nil {
			return err
		}
		if rt.JSONOutput {
			return writeJSONStdout(rt.Stdout, map[string]any{
				"output_path":        opts.OutputPath,
				"files_scanned":      res.FilesScanned,
				"lines_scanned":      res.LinesScanned,
				"distinct_operators": len(res.OperatorsFound),
			})
		}
		return nil
	}
	fmt.Fprintln(rt.Stdout, string(data))
	return nil
}

// --- inspect ---

// InspectOptions holds parsed CLI options for firesync gather inspect.
type InspectOptions struct {
	InputPath string
}

type inspectFlagValues struct {
	input *string
}

func bindInspectFlags(fs *flag.FlagSet) *inspectFlagValues {
	return &inspectFlagValues{
		input: fs.String("input", "", "Path to workload_capture.json or checkpoint.jsonl"),
	}
}

func cmdInspect(args []string, rt RuntimeOptions) error {
	fs := flag.NewFlagSet("firesync gather inspect", flag.ContinueOnError)
	vals := bindInspectFlags(fs)
	if helpShown, err := parseSubcommandFlags(fs, args, rt.Stdout); err != nil || helpShown {
		return err
	}
	return RunInspect(InspectOptions{InputPath: *vals.input}, rt)
}

// RunInspect audits a workload capture JSON or JSONL file for completeness and privacy hygiene.
func RunInspect(opts InspectOptions, rt RuntimeOptions) error {
	rt = normalizeRuntime(rt)

	if opts.InputPath == "" {
		return usageErrorf("--input is required")
	}

	noteOut := rt.Stderr
	if !rt.allowsInfoLogs() {
		noteOut = io.Discard
	}
	capture, err := loadCapture(opts.InputPath, noteOut)
	if err != nil {
		return err
	}

	var totalDocs, totalLogical int64
	var totalSamples, totalIndexes, prePostImageColls int
	for _, c := range capture.Collections {
		totalDocs += c.DocumentCount
		totalLogical += c.LogicalBSONBytes
		totalSamples += len(c.DocSamples)
		totalIndexes += len(c.Indexes)
		if c.HasPreAndPostImages {
			prePostImageColls++
		}
	}

	var span time.Duration
	var minT, maxT time.Time
	if len(capture.Snapshots) >= 2 {
		minT, maxT = capture.Snapshots[0].Timestamp, capture.Snapshots[0].Timestamp
		for _, s := range capture.Snapshots[1:] {
			if s.Timestamp.Before(minT) {
				minT = s.Timestamp
			}
			if s.Timestamp.After(maxT) {
				maxT = s.Timestamp
			}
		}
		span = maxT.Sub(minT).Round(time.Second)
	}

	var opList []string
	for op := range capture.QueryProfile.OperatorsSeen {
		opList = append(opList, op)
	}
	sort.Strings(opList)
	auditIssues := auditCapturePrivacy(capture)

	if rt.JSONOutput {
		return writeJSONStdout(rt.Stdout, map[string]any{
			"schema_version":             capture.SchemaVersion,
			"tool_version":               capture.ToolVersion,
			"generated_at":               capture.GeneratedAt.Format(time.RFC3339),
			"label":                      capture.Label,
			"anonymized":                 capture.Anonymized,
			"cluster":                    capture.Cluster,
			"collections_count":          len(capture.Collections),
			"total_docs":                 totalDocs,
			"total_logical_bson_bytes":   totalLogical,
			"total_shape_samples":        totalSamples,
			"total_indexes":              totalIndexes,
			"pre_post_image_collections": prePostImageColls,
			"snapshots_count":            len(capture.Snapshots),
			"capture_span_seconds":       int64(span / time.Second),
			"query_profile_source":       capture.QueryProfile.Source,
			"query_profile_sampled_ops":  capture.QueryProfile.TotalSampledOps,
			"change_stream_bursts":       len(capture.ChangeStreamBursts),
			"change_stream_usage":        capture.ChangeStreamUsage,
			"warnings":                   capture.Warnings,
			"privacy_audit_pass":         len(auditIssues) == 0,
			"privacy_audit_issues":       auditIssues,
			"operators_seen":             opList,
		})
	}

	stdout := rt.Stdout
	fmt.Fprintf(stdout, "======================================================================\n")
	fmt.Fprintf(stdout, " firesync gather Capture Inspection (PII & Completeness Audit)\n")
	fmt.Fprintf(stdout, "======================================================================\n")
	fmt.Fprintf(stdout, " Schema Version : %s (tool %s)\n", capture.SchemaVersion, capture.ToolVersion)
	fmt.Fprintf(stdout, " Generated At   : %s\n", capture.GeneratedAt.Format(time.RFC3339))
	fmt.Fprintf(stdout, " Label          : %s\n", capture.Label)
	fmt.Fprintf(stdout, " Anonymized     : %v\n", capture.Anonymized)
	fmt.Fprintf(stdout, " Topology       : %s (MongoDB %s, Atlas=%v, Nodes=%d)\n",
		capture.Cluster.TopologyType, capture.Cluster.MongoDBVersion, capture.Cluster.IsAtlas, capture.Cluster.NodeCount)
	if capture.Cluster.OplogWindowSeconds > 0 {
		fmt.Fprintf(stdout, " Oplog Window   : %.1f hours (%d s)\n",
			float64(capture.Cluster.OplogWindowSeconds)/3600.0, capture.Cluster.OplogWindowSeconds)
	}
	if capture.Cluster.PreAndPostImagesExpireAfterSeconds > 0 {
		fmt.Fprintf(stdout, " Image Expire   : %d s\n", capture.Cluster.PreAndPostImagesExpireAfterSeconds)
	}
	fmt.Fprintf(stdout, " Collections    : %d\n", len(capture.Collections))
	fmt.Fprintf(stdout, " Total Docs     : %d (Logical BSON: %.2f GiB, Shape Samples: %d, Indexes: %d, Pre/Post-Images: %d coll(s))\n",
		totalDocs, float64(totalLogical)/(1024*1024*1024), totalSamples, totalIndexes, prePostImageColls)
	fmt.Fprintf(stdout, " Snapshots      : %d\n", len(capture.Snapshots))
	if len(capture.Snapshots) >= 2 {
		fmt.Fprintf(stdout, " Capture Span   : %s (%s -> %s)\n",
			span, minT.Format(time.RFC3339), maxT.Format(time.RFC3339))
	}
	fmt.Fprintf(stdout, " Query Profile  : source=%s, sampled_ops=%d (point=%d, ixscan=%d, distinct=%d, text=%d, geo=%d, collscan=%d, count=%d, dml=%d, slow_log_only=%v, wrapped=%v)\n",
		capture.QueryProfile.Source, capture.QueryProfile.TotalSampledOps,
		capture.QueryProfile.PointLookupCount, capture.QueryProfile.IXScanCount,
		capture.QueryProfile.DistinctScanCount,
		capture.QueryProfile.TextSearchCount, capture.QueryProfile.GeoSearchCount,
		capture.QueryProfile.CollScanCount, capture.QueryProfile.CountOnlyCount,
		capture.QueryProfile.DMLTotalSampled,
		capture.QueryProfile.SlowQueryLogOnly, capture.QueryProfile.ProfileCollectionWrapped)
	fmt.Fprintf(stdout, " Change Streams : %d burst(s)\n", len(capture.ChangeStreamBursts))
	if capture.ChangeStreamUsage != nil && capture.ChangeStreamUsage.Detected {
		fmt.Fprintf(stdout, " CS Consumers   : max_concurrent=%d, default=%v, updateLookup=%v, prePostImages=%v, sources=%s\n",
			capture.ChangeStreamUsage.MaxConcurrentConsumers,
			capture.ChangeStreamUsage.UsesDefaultMode,
			capture.ChangeStreamUsage.UsesUpdateLookup,
			capture.ChangeStreamUsage.UsesHistoricalPrePostImages,
			strings.Join(capture.ChangeStreamUsage.DetectionSources, ","))
	}
	if capture.SourceScan != nil {
		fmt.Fprintf(stdout, " Source Scan    : %d files, %d lines, %d distinct $-operators\n",
			capture.SourceScan.FilesScanned, capture.SourceScan.LinesScanned, len(capture.SourceScan.OperatorsFound))
	} else {
		fmt.Fprintf(stdout, " Source Scan    : not run (optional)\n")
	}

	fmt.Fprintf(stdout, "\n Collections Captured:\n")
	for _, c := range capture.Collections {
		extra := ""
		if c.HasPreAndPostImages {
			extra = " | pre_post_images=true"
		}
		fmt.Fprintf(stdout, "   - %s.%s | docs=%d | avgBSON=%.0f B | samples=%d | indexes=%d | reads=%d | writes=%d%s\n",
			c.Database, c.Collection, c.DocumentCount, c.AvgBSONBytes, len(c.DocSamples), len(c.Indexes),
			c.ObservedReadOps, c.ObservedWriteOps, extra)
	}

	if len(capture.Warnings) > 0 {
		fmt.Fprintf(stdout, "\n Warnings (%d):\n", len(capture.Warnings))
		for _, w := range capture.Warnings {
			fmt.Fprintf(stdout, "   ! %s\n", w)
		}
	}

	if len(auditIssues) == 0 {
		fmt.Fprintf(stdout, "\n Privacy Audit  : PASS (no URI credentials detected; schema stores counts/shapes only; anonymized=%v).\n", capture.Anonymized)
	} else {
		fmt.Fprintf(stdout, "\n Privacy Audit  : WARNING (%d finding(s)):\n", len(auditIssues))
		for _, issue := range auditIssues {
			fmt.Fprintf(stdout, "   ! %s\n", issue)
		}
	}
	if len(opList) > 0 {
		fmt.Fprintf(stdout, " Operators Seen : %s\n", strings.Join(opList, ", "))
	}
	fmt.Fprintf(stdout, "======================================================================\n")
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

// --- simulate ---

// SimulateOptions holds parsed CLI options for firesync gather simulate.
type SimulateOptions struct {
	DurationHours float64
	OutputPath    string
}

type simulateFlagValues struct {
	hours *float64
	out   *string
}

func bindSimulateFlags(fs *flag.FlagSet) *simulateFlagValues {
	return &simulateFlagValues{
		hours: fs.Float64("duration-hours", 24, "Simulated capture duration in hours"),
		out:   fs.String("out", "sample_capture.json", "Output path for synthetic workload capture JSON"),
	}
}

func cmdSimulate(args []string, rt RuntimeOptions) error {
	fs := flag.NewFlagSet("firesync gather simulate", flag.ContinueOnError)
	vals := bindSimulateFlags(fs)
	if helpShown, err := parseSubcommandFlags(fs, args, rt.Stdout); err != nil || helpShown {
		return err
	}
	return RunSimulate(SimulateOptions{
		DurationHours: *vals.hours,
		OutputPath:    *vals.out,
	}, rt)
}

// RunSimulate generates a deterministic synthetic workload capture JSON file.
func RunSimulate(opts SimulateOptions, rt RuntimeOptions) error {
	rt = normalizeRuntime(rt)

	if math.IsNaN(opts.DurationHours) || math.IsInf(opts.DurationHours, 0) || opts.DurationHours <= 0 {
		return usageErrorf("--duration-hours must be a finite number > 0")
	}

	capture := simulate.BuildSyntheticCapture(fullToolVersion(), opts.DurationHours)
	if err := collector.WriteCaptureJSON(opts.OutputPath, capture); err != nil {
		return err
	}
	if rt.JSONOutput {
		return writeJSONStdout(rt.Stdout, map[string]any{
			"output_path":    opts.OutputPath,
			"duration_hours": opts.DurationHours,
			"collections":    len(capture.Collections),
			"snapshots":      len(capture.Snapshots),
		})
	}
	fmt.Fprintf(rt.Stdout, "Wrote synthetic workload capture (%d collections, %d snapshots) to %s\n",
		len(capture.Collections), len(capture.Snapshots), opts.OutputPath)
	return nil
}

// --- version ---

func cmdVersion(args []string, rt RuntimeOptions) error {
	fs := flag.NewFlagSet("firesync gather version", flag.ContinueOnError)
	if helpShown, err := parseSubcommandFlags(fs, args, rt.Stdout); err != nil || helpShown {
		return err
	}
	return RunVersion(rt)
}

// RunVersion prints the gather version, compiled driver variant, and capture schema version.
func RunVersion(rt RuntimeOptions) error {
	rt = normalizeRuntime(rt)
	if rt.JSONOutput {
		info := mongoclient.CurrentDriverInfo()
		return writeJSONStdout(rt.Stdout, map[string]any{
			"version":        toolVersion,
			"full_version":   fullToolVersion(),
			"schema_version": schema.CurrentSchemaVersion,
			"driver": map[string]any{
				"variant":          info.Variant,
				"module":           info.DriverModule,
				"version":          info.DriverVersion,
				"min_mongo_server": info.MinMongoServer,
				"max_mongo_server": info.MaxMongoServer,
				"wire_range":       info.WireRange,
			},
		})
	}
	fmt.Fprintf(rt.Stdout, "%s (schema %s)\n", fullToolVersion(), schema.CurrentSchemaVersion)
	return nil
}

// --- checkpoint loader & helpers ---

func loadCapture(path string, stderr io.Writer) (*schema.WorkloadCapture, error) {
	if stderr == nil {
		stderr = io.Discard
	}
	clean := filepath.Clean(path)
	if strings.HasSuffix(strings.ToLower(clean), ".jsonl") {
		f, err := os.Open(clean)
		if err != nil {
			return nil, err
		}
		defer f.Close()
		var capture schema.WorkloadCapture
		var nonEmptyLines, validRecords, badLines int
		reader := bufio.NewReaderSize(f, 64*1024)
		for {
			rawLine, rerr := reader.ReadString('\n')
			line := strings.TrimSpace(rawLine)
			if line != "" {
				nonEmptyLines++
				var rec schema.CheckpointRecord
				if err := json.Unmarshal([]byte(line), &rec); err != nil || rec.RecordType == "" {
					badLines++
				} else {
					validRecords++
					switch rec.RecordType {
					case "header":
						if rec.Header != nil {
							h := rec.Header
							if h.SchemaVersion != "" {
								capture.SchemaVersion = h.SchemaVersion
							}
							if h.ToolVersion != "" {
								capture.ToolVersion = h.ToolVersion
							}
							if !h.GeneratedAt.IsZero() {
								capture.GeneratedAt = h.GeneratedAt
							}
							if h.Label != "" {
								capture.Label = h.Label
							}
							if h.WindowWeightHours != 0 {
								capture.WindowWeightHours = h.WindowWeightHours
							}
							capture.Anonymized = capture.Anonymized || h.Anonymized
							capture.Cluster = mergeClusterMetadata(capture.Cluster, h.Cluster)
							if len(h.Warnings) > 0 {
								capture.Warnings = mergeUniqueStrings(capture.Warnings, h.Warnings)
							}
							if len(h.Collections) > 0 && len(capture.Collections) == 0 {
								capture.Collections = h.Collections
							}
							if len(h.Snapshots) > 0 {
								capture.Snapshots = append(capture.Snapshots, h.Snapshots...)
							}
							if len(h.ChangeStreamBursts) > 0 {
								capture.ChangeStreamBursts = append(capture.ChangeStreamBursts, h.ChangeStreamBursts...)
							}
							if h.ChangeStreamUsage != nil {
								capture.ChangeStreamUsage = mergeChangeStreamUsage(capture.ChangeStreamUsage, h.ChangeStreamUsage)
							}
							if capture.QueryProfile.TotalSampledOps == 0 && h.QueryProfile.TotalSampledOps > 0 {
								capture.QueryProfile = h.QueryProfile
							}
							if capture.SourceScan == nil && h.SourceScan != nil {
								capture.SourceScan = h.SourceScan
							}
						}
					case "collection":
						if rec.Collection != nil {
							capture.Collections = mergeCollections(capture.Collections, []schema.CollectionCapture{*rec.Collection})
						}
					case "collections":
						if len(rec.Collections) > 0 {
							capture.Collections = mergeCollections(capture.Collections, rec.Collections)
						}
					case "snapshot":
						if rec.Snapshot != nil {
							capture.Snapshots = append(capture.Snapshots, *rec.Snapshot)
						}
					case "changestream_burst":
						if rec.CSBurst != nil {
							capture.ChangeStreamBursts = append(capture.ChangeStreamBursts, *rec.CSBurst)
						}
					case "changestream_usage":
						if rec.CSUsage != nil {
							capture.ChangeStreamUsage = mergeChangeStreamUsage(capture.ChangeStreamUsage, rec.CSUsage)
						}
					case "query_profile":
						if rec.QueryProf != nil && (rec.QueryProf.TotalSampledOps > 0 || rec.QueryProf.DMLTotalSampled > 0 || (capture.QueryProfile.TotalSampledOps == 0 && capture.QueryProfile.DMLTotalSampled == 0)) {
							capture.QueryProfile = *rec.QueryProf
						}
					case "source_scan":
						if rec.SourceScan != nil {
							capture.SourceScan = rec.SourceScan
						}
					case "warnings":
						if len(rec.Warnings) > 0 {
							capture.Warnings = mergeUniqueStrings(capture.Warnings, rec.Warnings)
						}
					}
				}
			}
			if rerr != nil {
				if errors.Is(rerr, io.EOF) {
					break
				}
				return &capture, rerr
			}
		}
		if nonEmptyLines > 0 && validRecords == 0 {
			return nil, fmt.Errorf("invalid JSONL checkpoint %q: %d malformed line(s), 0 valid records", clean, badLines)
		}
		if badLines > 0 {
			fmt.Fprintf(stderr, "[firesync gather] note: skipped %d malformed/truncated line(s) while reading %s\n", badLines, clean)
		}
		return &capture, nil
	}

	raw, err := os.ReadFile(clean)
	if err != nil {
		return nil, err
	}
	var capture schema.WorkloadCapture
	if err := json.Unmarshal(raw, &capture); err != nil {
		return nil, err
	}
	return &capture, nil
}

func mergeClusterMetadata(existing, incoming schema.ClusterMetadata) schema.ClusterMetadata {
	out := existing
	if incoming.TopologyType != "" {
		out.TopologyType = incoming.TopologyType
	}
	if incoming.MongoDBVersion != "" {
		out.MongoDBVersion = incoming.MongoDBVersion
	}
	out.IsAtlas = out.IsAtlas || incoming.IsAtlas
	if incoming.ReplicaSetName != "" {
		out.ReplicaSetName = incoming.ReplicaSetName
	}
	if incoming.ShardCount > 0 {
		out.ShardCount = incoming.ShardCount
	}
	if incoming.NodeCount > 0 {
		out.NodeCount = incoming.NodeCount
	}
	if incoming.NodesUnreachable > 0 {
		out.NodesUnreachable = incoming.NodesUnreachable
	}
	if len(incoming.NodesDiscovered) > 0 {
		out.NodesDiscovered = mergeUniqueStrings(out.NodesDiscovered, incoming.NodesDiscovered)
	}
	if len(incoming.DatabasesScanned) > 0 {
		out.DatabasesScanned = mergeUniqueStrings(out.DatabasesScanned, incoming.DatabasesScanned)
	}
	if incoming.OplogWindowSeconds > 0 {
		out.OplogWindowSeconds = incoming.OplogWindowSeconds
	}
	if incoming.PreAndPostImagesExpireAfterSeconds > 0 {
		out.PreAndPostImagesExpireAfterSeconds = incoming.PreAndPostImagesExpireAfterSeconds
	}
	return out
}

func mergeChangeStreamUsage(existing, incoming *schema.ChangeStreamUsageCapture) *schema.ChangeStreamUsageCapture {
	if incoming == nil || !incoming.Detected {
		return existing
	}
	if existing == nil || !existing.Detected {
		cp := *incoming
		cp.DetectionSources = append([]string(nil), incoming.DetectionSources...)
		sort.Strings(cp.DetectionSources)
		return &cp
	}
	out := *existing
	out.Detected = true
	if incoming.MaxConcurrentConsumers > out.MaxConcurrentConsumers {
		out.MaxConcurrentConsumers = incoming.MaxConcurrentConsumers
	}
	out.UsesDefaultMode = out.UsesDefaultMode || incoming.UsesDefaultMode
	out.UsesUpdateLookup = out.UsesUpdateLookup || incoming.UsesUpdateLookup
	out.UsesHistoricalPrePostImages = out.UsesHistoricalPrePostImages || incoming.UsesHistoricalPrePostImages
	if incoming.NamespacesObserved > out.NamespacesObserved {
		out.NamespacesObserved = incoming.NamespacesObserved
	}
	out.DetectionSources = mergeUniqueStrings(out.DetectionSources, incoming.DetectionSources)
	sort.Strings(out.DetectionSources)
	return &out
}

func mergeUniqueStrings(existing, incoming []string) []string {
	seen := make(map[string]bool, len(existing))
	out := make([]string, 0, len(existing)+len(incoming))
	for _, s := range existing {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	for _, s := range incoming {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}

func mergeCollections(existing, incoming []schema.CollectionCapture) []schema.CollectionCapture {
	if len(existing) == 0 {
		return incoming
	}
	idxByNS := make(map[string]int, len(existing))
	out := make([]schema.CollectionCapture, len(existing))
	copy(out, existing)
	for i, c := range out {
		idxByNS[c.Database+"."+c.Collection] = i
	}
	for _, c := range incoming {
		ns := c.Database + "." + c.Collection
		if pos, ok := idxByNS[ns]; ok {
			prev := out[pos]
			if c.ObservedReadOps == 0 && prev.ObservedReadOps > 0 {
				c.ObservedReadOps = prev.ObservedReadOps
			}
			if c.ObservedWriteOps == 0 && prev.ObservedWriteOps > 0 {
				c.ObservedWriteOps = prev.ObservedWriteOps
			}
			if len(c.IndexUpdateFreq) == 0 && len(prev.IndexUpdateFreq) > 0 {
				c.IndexUpdateFreq = prev.IndexUpdateFreq
			}
			c.HasPreAndPostImages = c.HasPreAndPostImages || prev.HasPreAndPostImages
			out[pos] = c
		} else {
			idxByNS[ns] = len(out)
			out = append(out, c)
		}
	}
	return out
}

func splitCSV(s string) []string {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	var out []string
	for _, p := range strings.Split(s, ",") {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	return out
}
