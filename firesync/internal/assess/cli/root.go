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

// Package cli implements the firesync assess command-line subcommands (start,
// status, restore-profiler, scan-source, simulate, and version) shared across
// all driver build variants.
package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	ucli "github.com/urfave/cli/v3"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/collector"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/compat"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/hostenv"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/mongoclient"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
)

// Semantic process exit codes matching FireSync CLI conventions.
const (
	ExitCodeOK      = 0
	ExitCodeRuntime = 1
	ExitCodeUsage   = 2
)

// toolVersion is overridden at build time via -ldflags "-X .../internal/assess/cli.toolVersion=<ver>".
var toolVersion = "1.0.0"

func fullToolVersion() string {
	return fmt.Sprintf("firesync assess %s [%s]", toolVersion, mongoclient.CurrentDriverInfo().Summary())
}

// UsageError indicates invalid CLI arguments, flags, or configuration (exit code 2).
// It implements ExitCode() int so callers (including urfave/cli/v3 ExitCoder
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

// TargetProbeFunc runs opt-in target Firestore write probes (--probe-writes) using a FireSync
// config path. Injected by cmd/firesync so legacy driver wrappers never depend on pkg/migration.
type TargetProbeFunc func(ctx context.Context, cfgPath string, allowInsecure *bool, stderr io.Writer) ([]compat.TargetProbeResult, error)

// RuntimeOptions holds host-CLI streams, inherited global persistent options
// (--json, --log-level, --state-dir), and optional target probe hooks.
type RuntimeOptions struct {
	Stdout            io.Writer
	Stderr            io.Writer
	Getenv            func(string) string
	JSONOutput        bool
	LogLevel          string
	StateDir          string
	TargetProbeRunner TargetProbeFunc
	CollectorFunc     func(ctx context.Context, opts collector.Options) (*schema.WorkloadCapture, error)
	DetectHostFunc    func(dir string) hostenv.HostProfile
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
	if rt.CollectorFunc == nil {
		rt.CollectorFunc = collector.Run
	}
	if rt.DetectHostFunc == nil {
		rt.DetectHostFunc = hostenv.Detect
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

// SubcommandSpec describes a firesync assess subcommand and its urfave/cli/v3 flags.
// Derived directly from NewCommand so flag-contract verification shares a single
// source of truth with the live command tree across cmd/firesync and legacy driver wrappers.
type SubcommandSpec struct {
	Name        string
	Description string
	Flags       []ucli.Flag
}

// Subcommands returns the ordered list of firesync assess subcommand definitions.
func Subcommands() []SubcommandSpec {
	root := NewCommand(RuntimeOptions{})
	specs := make([]SubcommandSpec, 0, len(root.Commands))
	for _, sub := range root.Commands {
		if sub.Hidden {
			continue
		}
		specs = append(specs, SubcommandSpec{
			Name:        sub.Name,
			Description: sub.Usage,
			Flags:       sub.Flags,
		})
	}
	return specs
}

// NewCommand constructs the composable urfave/cli/v3 "assess" command tree,
// ready to run standalone via RunWithOptions or mount directly as a child of
// a root urfave/cli/v3 FireSync CLI.
func NewCommand(rt RuntimeOptions) *ucli.Command {
	stopAfterSubcommand := 1
	assessCmd := &ucli.Command{
		Name:            "assess",
		Category:        "Assessment & Verification",
		Usage:           "Read-only MongoDB workload telemetry collector, source readiness verifier, and Firestore compatibility assessor",
		UsageText:       "firesync assess <command> [flags]",
		Description:     assessDescription(),
		Suggest:         true,
		HideVersion:     true,
		HideHelpCommand: true,
		StopOnNthArg:    &stopAfterSubcommand,
		Writer:          rt.Stdout,
		ErrWriter:       rt.Stderr,
		// Never call os.Exit inside library code; return errors so callers run deferred cleanup.
		ExitErrHandler: func(context.Context, *ucli.Command, error) {},
		Commands: []*ucli.Command{
			newStartCommand(rt),
			newStatusCommand(rt),
			newRestoreProfilerCommand(rt),
			newScanSourceCommand(rt),
			newSimulateCommand(rt),
			newVersionCommand(rt),
		},
		Action: func(ctx context.Context, cmd *ucli.Command) error {
			return runAssessRootAction(ctx, cmd, rt)
		},
	}

	_ = assessCmd.Walk(func(c *ucli.Command) error {
		c.Suggest = true
		c.HideVersion = true
		c.OnUsageError = func(_ context.Context, target *ucli.Command, err error, _ bool) error {
			uerr := wrapUsageError(err)
			effRT := resolveRuntimeOptions(target, rt)
			if effRT.JSONOutput {
				return writeJSONEnvelopeError(effRT.Stdout, fullEnvelopeCommand(target), uerr, "Run with --help to inspect valid flags and usage.", nil)
			}
			return uerr
		}
		c.CommandNotFound = func(_ context.Context, target *ucli.Command, name string) {
			fmt.Fprintf(commandErrWriter(target, rt), "%s\n", unknownSubcommandError(target, name).Error())
		}
		c.InvalidFlagAccessHandler = func(ctx context.Context, target *ucli.Command, name string) {
			for _, anc := range assessCmd.Lineage()[1:] {
				if anc.InvalidFlagAccessHandler != nil {
					anc.InvalidFlagAccessHandler(ctx, target, name)
					return
				}
			}
			fmt.Fprintf(commandErrWriter(target, rt), "[firesync assess] internal error: accessed undefined flag %q on %q\n", name, target.FullName())
		}
		if len(c.Commands) == 0 {
			c.ArgValidator = rejectPositionalArgs
		}
		return nil
	})

	return assessCmd
}

func fullEnvelopeCommand(cmd *ucli.Command) string {
	if cmd == nil {
		return "assess"
	}
	full := strings.TrimSpace(cmd.FullName())
	full = strings.TrimPrefix(full, "firesync ")
	if full == "" {
		return "assess"
	}
	return full
}

func assessDescription() string {
	return fmt.Sprintf(`Driver build: %s

EXAMPLES:
  # 24-hour read-only production workload capture (export MONGO_URI to keep credentials out of argv/ps)
  export MONGO_URI="mongodb+srv://readonly_user:password@cluster.example.mongodb.net/?authSource=admin"
  firesync assess start --duration 24h --anonymize-names \
    --checkpoint ./capture.jsonl --out ./workload_capture.json

  # Fast zero-PII Firestore Enterprise compatibility & prerequisite check (defaults to --duration 0s)
  firesync assess start --compatibility --config ./mongodb_replication_config.json

  # Recommend VM- & workload-tuned migration config defaults and write a 0600 starter config
  firesync assess start --recommend-config --config-out ./mongodb_replication_config.json

  # Combined 24h workload capture + Firestore compatibility report + optional source code scan
  firesync assess start --compatibility --duration 24h --source-dir ./app --out ./workload_capture.json

  # View the latest saved assessment report from ./.firesync/reports/ (or resize offline for a larger VM)
  firesync assess status
  firesync assess status --input ./workload_capture.json --recommend-config --target-vcpus 32 --target-memory-gb 256

  # Generate a synthetic sample capture for dry runs
  firesync assess simulate --duration-hours 24 --out ./sample_capture.json`, mongoclient.CurrentDriverInfo().Summary())
}

// Run executes the firesync assess subcommand and returns an error on failure.
// Usage and configuration errors wrap *UsageError (exit code 2).
func Run(ctx context.Context, args []string, stdout, stderr io.Writer, getenv func(string) string) error {
	return RunWithOptions(ctx, args, RuntimeOptions{
		Stdout: stdout,
		Stderr: stderr,
		Getenv: getenv,
	})
}

// RunWithOptions executes the firesync assess subcommand with explicit host-CLI runtime options.
// It wraps NewCommand inside a minimal standalone root exposing FireSync's global persistent
// flags (--json, --log-level, --state-dir) while keeping NewCommand itself free of
// root flags for collision-free mounting under a parent urfave/cli/v3 FireSync CLI.
func RunWithOptions(ctx context.Context, args []string, rt RuntimeOptions) error {
	if ctx == nil {
		ctx = context.Background()
	}
	rt = normalizeRuntime(rt)

	assessCmd := NewCommand(rt)
	standaloneRoot := &ucli.Command{
		Name:            "firesync",
		HideVersion:     true,
		HideHelpCommand: true,
		Writer:          rt.Stdout,
		ErrWriter:       rt.Stderr,
		ExitErrHandler:  func(context.Context, *ucli.Command, error) {},
		Flags: []ucli.Flag{
			&ucli.BoolFlag{Name: "json", Usage: "Emit structured v1 JSON output on stdout"},
			&ucli.StringFlag{Name: "log-level", Usage: "Log verbosity (debug, info, warn, error)"},
			&ucli.StringFlag{Name: "state-dir", Usage: "Directory for FireSync local state and assessment reports (default ./.firesync)"},
		},
		Commands: []*ucli.Command{assessCmd},
		OnUsageError: func(_ context.Context, target *ucli.Command, err error, _ bool) error {
			uerr := wrapUsageError(err)
			if rt.JSONOutput || argsHaveFlag(args, "--json") {
				return writeJSONEnvelopeError(rt.Stdout, fullEnvelopeCommand(target), uerr, "Run with --help to inspect valid flags and usage.", nil)
			}
			return uerr
		},
	}

	leadingRootFlags, restArgs := splitLeadingGlobalFlags(args)
	runArgs := make([]string, 0, len(args)+2)
	runArgs = append(runArgs, "firesync")
	runArgs = append(runArgs, leadingRootFlags...)
	runArgs = append(runArgs, "assess")
	if len(restArgs) > 0 && restArgs[0] == "--version" {
		runArgs = append(runArgs, "version")
		runArgs = append(runArgs, restArgs[1:]...)
	} else {
		runArgs = append(runArgs, restArgs...)
	}

	err := standaloneRoot.Run(ctx, runArgs)
	if err != nil && !IsAlreadyReported(err) && (rt.JSONOutput || argsHaveFlag(args, "--json")) {
		return writeJSONEnvelopeError(rt.Stdout, "assess", err, "", nil)
	}
	return err
}

// ExtractSubcommandArgs reports whether args invokes subcmd, including when
// persistent assess-root flags (--json, --log-level, --state-dir)
// precede subcmd (for example `firesync --json assess status`). When matched,
// it returns the leading global flags followed by all arguments after subcmd.
func ExtractSubcommandArgs(args []string, subcmd string) ([]string, bool) {
	leading, rest := splitLeadingGlobalFlags(args)
	if len(rest) == 0 || rest[0] != subcmd {
		return nil, false
	}
	out := make([]string, 0, len(leading)+len(rest)-1)
	out = append(out, leading...)
	out = append(out, rest[1:]...)
	return out, true
}

func splitLeadingGlobalFlags(args []string) (leading, rest []string) {
	i := 0
	for i < len(args) {
		a := args[i]
		if a == "--" || !strings.HasPrefix(a, "-") {
			break
		}
		name := strings.TrimLeft(a, "-")
		if eq := strings.IndexByte(name, '='); eq >= 0 {
			switch name[:eq] {
			case "json", "log-level", "state-dir":
				leading = append(leading, a)
				i++
				continue
			default:
				return leading, args[i:]
			}
		}
		switch name {
		case "json":
			leading = append(leading, a)
			i++
		case "log-level", "state-dir":
			if i+1 >= len(args) {
				return leading, args[i:]
			}
			leading = append(leading, a, args[i+1])
			i += 2
		default:
			return leading, args[i:]
		}
	}
	return leading, args[i:]
}

func argsHaveFlag(args []string, flagName string) bool {
	for _, a := range args {
		if a == "--" {
			return false
		}
		if a == flagName || strings.HasPrefix(a, flagName+"=true") {
			return true
		}
	}
	return false
}

func runAssessRootAction(_ context.Context, cmd *ucli.Command, baseRT RuntimeOptions) error {
	rt := resolveRuntimeOptions(cmd, baseRT)
	args := cmd.Args().Slice()
	if len(args) == 0 {
		err := usageErrorf("missing assess subcommand (expected one of: %s)", strings.Join(visibleSubcommandNames(cmd), ", "))
		if rt.JSONOutput {
			return writeJSONEnvelopeError(rt.Stdout, "assess", err, "Run `firesync assess --help` to see available subcommands.", nil)
		}
		renderCommandHelp(commandErrWriter(cmd, rt), cmd)
		return err
	}

	if args[0] == "help" {
		rest := args[1:]
		if len(rest) == 0 || (len(rest) == 1 && (rest[0] == "-h" || rest[0] == "--help")) {
			renderCommandHelp(commandWriter(cmd, rt), cmd)
			return nil
		}
		if len(rest) > 1 {
			return usageErrorf("unexpected positional arguments for help: %v", rest[1:])
		}
		sub := cmd.Command(rest[0])
		if sub == nil || sub.Hidden {
			return unknownHelpTopicError(cmd, rest[0])
		}
		renderCommandHelp(commandWriter(cmd, rt), sub)
		return nil
	}

	err := unknownSubcommandError(cmd, args[0])
	if rt.JSONOutput {
		return writeJSONEnvelopeError(rt.Stdout, "assess", err, "Run `firesync assess --help` to see available subcommands.", nil)
	}
	renderCommandHelp(commandErrWriter(cmd, rt), cmd)
	return err
}

func rejectPositionalArgs(_ context.Context, cmd *ucli.Command) error {
	if cmd.Args().Len() > 0 {
		return usageErrorf("unexpected positional arguments: %v", cmd.Args().Slice())
	}
	return nil
}

func visibleSubcommandNames(cmd *ucli.Command) []string {
	visible := cmd.VisibleCommands()
	names := make([]string, len(visible))
	for i, sub := range visible {
		names[i] = sub.Name
	}
	return names
}

func unknownSubcommandError(cmd *ucli.Command, name string) error {
	candidates := visibleSubcommandNames(cmd)
	if hint := suggestSubcommand(name, candidates); hint != "" {
		return usageErrorf("unknown assess subcommand %q (did you mean %q?)", name, hint)
	}
	return usageErrorf("unknown assess subcommand %q (expected one of: %s)", name, strings.Join(candidates, ", "))
}

func unknownHelpTopicError(cmd *ucli.Command, topic string) error {
	candidates := visibleSubcommandNames(cmd)
	if hint := suggestSubcommand(topic, candidates); hint != "" {
		return usageErrorf("unknown assess help topic %q (did you mean %q?)", topic, hint)
	}
	return usageErrorf("unknown assess help topic %q (expected one of: %s)", topic, strings.Join(candidates, ", "))
}

func renderCommandHelp(w io.Writer, cmd *ucli.Command) {
	if cmd == nil || w == nil {
		return
	}
	if cmd.Root() == cmd {
		tmpl := cmd.CustomRootCommandHelpTemplate
		if tmpl == "" {
			tmpl = ucli.RootCommandHelpTemplate
		}
		ucli.HelpPrinter(w, tmpl, cmd)
		return
	}
	tmpl := cmd.CustomHelpTemplate
	if tmpl == "" {
		if len(cmd.VisibleCommands()) == 0 {
			tmpl = ucli.CommandHelpTemplate
		} else {
			tmpl = ucli.SubcommandHelpTemplate
		}
	}
	ucli.HelpPrinter(w, tmpl, cmd)
}

func commandWriter(cmd *ucli.Command, rt RuntimeOptions) io.Writer {
	if rt.Stdout != nil {
		return rt.Stdout
	}
	if cmd != nil && cmd.Root() != nil && cmd.Root().Writer != nil {
		return cmd.Root().Writer
	}
	return io.Discard
}

func commandErrWriter(cmd *ucli.Command, rt RuntimeOptions) io.Writer {
	if rt.Stderr != nil {
		return rt.Stderr
	}
	if cmd != nil && cmd.Root() != nil && cmd.Root().ErrWriter != nil {
		return cmd.Root().ErrWriter
	}
	return io.Discard
}

func hasFlagInLineage(cmd *ucli.Command, name string) bool {
	if cmd == nil {
		return false
	}
	for _, pCmd := range cmd.Lineage() {
		for _, fl := range pCmd.Flags {
			if slices.Contains(fl.Names(), name) {
				return true
			}
		}
		for _, grp := range pCmd.MutuallyExclusiveFlags {
			for _, fls := range grp.Flags {
				for _, fl := range fls {
					if slices.Contains(fl.Names(), name) {
						return true
					}
				}
			}
		}
	}
	return false
}

// resolveRuntimeOptions merges host-provided RuntimeOptions with persistent global
// flags (--json, --log-level, --state-dir) and root I/O streams when mounted under a parent CLI.
func resolveRuntimeOptions(cmd *ucli.Command, base RuntimeOptions) RuntimeOptions {
	rt := normalizeRuntime(base)
	if cmd == nil {
		return rt
	}
	root := cmd.Root()
	if base.Stdout == nil && root != nil && root.Writer != nil {
		rt.Stdout = root.Writer
	}
	if base.Stderr == nil && root != nil && root.ErrWriter != nil {
		rt.Stderr = root.ErrWriter
	}
	if !rt.JSONOutput && hasFlagInLineage(cmd, "json") {
		rt.JSONOutput = cmd.Bool("json")
	}
	if rt.LogLevel == "" && hasFlagInLineage(cmd, "log-level") {
		if lvl := strings.TrimSpace(cmd.String("log-level")); lvl != "" {
			rt.LogLevel = lvl
		}
	}
	if rt.StateDir == "" && hasFlagInLineage(cmd, "state-dir") {
		if sd := strings.TrimSpace(cmd.String("state-dir")); sd != "" {
			rt.StateDir = sd
		}
	}
	return rt
}

func optionalBoolFlag(cmd *ucli.Command, name string) *bool {
	if !cmd.IsSet(name) {
		return nil
	}
	v := cmd.Bool(name)
	return &v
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

type resolvedConfigMeta struct {
	uri                    string
	dbs                    []string
	allowInsecureTransport bool
	fullDocumentMode       string
	loadedConfig           *config.Config
	loadedConfigV1         *config.ConfigV1
}

type loadedAssessConfig struct {
	v1     *config.ConfigV1
	legacy *config.Config
	isYAML bool
}

// loadAssessConfig loads either a schemaVersion 1 YAML/JSON config (without expanding
// external connectionStringFile secrets) or a legacy unversioned JSON config,
// applying opts consistently across both formats.
func loadAssessConfig(cfgPath string, opts config.LoadOptions) (loadedAssessConfig, error) {
	v1Cfg, isYAML, err := config.LoadConfigV1RawWithOptions(cfgPath, opts)
	if err != nil {
		return loadedAssessConfig{}, err
	}
	if v1Cfg != nil {
		return loadedAssessConfig{v1: v1Cfg, isYAML: isYAML}, nil
	}
	legacyCfg, err := config.LoadConfigWithOptions(cfgPath, opts)
	if err != nil {
		return loadedAssessConfig{}, err
	}
	return loadedAssessConfig{legacy: legacyCfg}, nil
}

func resolveConfigSource(cfgPath, currentURI string, currentDBs []string, allowInsecureFlag *bool) (resolvedConfigMeta, error) {
	loadOpts := config.LoadOptions{
		AllowInsecureTransport: allowInsecureFlag,
	}
	loaded, err := loadAssessConfig(cfgPath, loadOpts)
	if err != nil {
		return resolvedConfigMeta{}, usageErrorf("load --config %q: %w", cfgPath, err)
	}
	if loaded.v1 != nil {
		// For schemaVersion 1, resolve only the source URI (if not already provided by
		// --uri/MONGO_URI) so read-only assess start never requires target.connectionStringFile
		// to exist locally unless --probe-writes explicitly connects to target Firestore.
		resolvedURI := currentURI
		if resolvedURI == "" {
			var srcErr error
			resolvedURI, srcErr = config.ResolveSourceURIForV1(loaded.v1, filepath.Dir(cfgPath))
			if srcErr != nil {
				return resolvedConfigMeta{}, usageErrorf("load --config %q: %w", cfgPath, srcErr)
			}
		}
		resolvedDBs := currentDBs
		if len(resolvedDBs) == 0 {
			for _, pair := range loaded.v1.Schema.DatabasePairs {
				if db := strings.TrimSpace(pair.Source.Database); db != "" {
					resolvedDBs = append(resolvedDBs, db)
				}
			}
		}
		fdm := config.FullDocumentModeUpdateLookup
		if loaded.v1.CDC != nil && loaded.v1.CDC.FullDocumentMode != "" {
			fdm = loaded.v1.CDC.FullDocumentMode
		}
		return resolvedConfigMeta{
			uri:                    resolvedURI,
			dbs:                    resolvedDBs,
			allowInsecureTransport: loaded.v1.AllowInsecureTransport,
			fullDocumentMode:       fdm,
			loadedConfigV1:         loaded.v1,
		}, nil
	}

	cfg := loaded.legacy
	if len(cfg.DatabasePairs) == 0 {
		return resolvedConfigMeta{}, usageErrorf("--config %q contains no databasePairs", cfgPath)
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
			return resolvedConfigMeta{}, usageErrorf("--config %q defines %d distinct source connection strings; pass --uri or MONGO_URI to select one cluster", cfgPath, len(uniqueURIs))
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
	return resolvedConfigMeta{
		uri:                    resolvedURI,
		dbs:                    resolvedDBs,
		allowInsecureTransport: cfg.AllowInsecureTransport,
		fullDocumentMode:       cfg.FullDocumentMode,
		loadedConfig:           cfg,
		loadedConfigV1:         loaded.v1,
	}, nil
}

func resolveMongoTarget(uri, cfgPath string, dbs []string, allowInsecure *bool, missingURIMsg string, rt RuntimeOptions) (resolvedConfigMeta, error) {
	meta := resolvedConfigMeta{
		uri:                    uri,
		dbs:                    dbs,
		allowInsecureTransport: allowInsecure != nil && *allowInsecure,
	}
	if meta.uri == "" {
		meta.uri = rt.Getenv("MONGO_URI")
	}
	if cfgPath != "" {
		var err error
		meta, err = resolveConfigSource(cfgPath, meta.uri, meta.dbs, allowInsecure)
		if err != nil {
			return resolvedConfigMeta{}, err
		}
	}
	if meta.uri == "" {
		return resolvedConfigMeta{}, usageErrorf("%s", missingURIMsg)
	}
	if warn, err := mongoclient.ValidateTransportSecurity(meta.uri, meta.allowInsecureTransport); err != nil {
		return resolvedConfigMeta{}, wrapUsageError(err)
	} else if warn != "" && rt.allowsWarnLogs() {
		fmt.Fprintf(rt.Stderr, "[firesync assess] WARNING: %s\n", warn)
	}
	return meta, nil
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
