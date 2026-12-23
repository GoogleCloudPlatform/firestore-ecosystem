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

//go:build !v1cli

package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/telemetry"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

const (
	programName      = "firesync"
	subcommandAssess = "assess"

	flagConfig                    = "config"
	flagMode                      = "mode"
	flagLogLevel                  = "log-level"
	flagLogFile                   = "log-file"
	flagCDCStartTimestamp         = "cdc-start-timestamp"
	flagFullDocumentMode          = "full-document-mode"
	flagDryRun                    = "dry-run"
	flagTelemetryAddr             = "telemetry-addr"
	flagTelemetryAllowNonLoopback = "telemetry-allow-non-loopback"
	flagAllowInsecureTransport    = "allow-insecure-transport"
	flagMetricsFile               = "metrics-file"
	flagHelp                      = "help"

	defaultLogLevel = logger.LevelInfo

	// enableBackfillAndCDCEnv names the environment variable that switches the
	// backfill-and-cdc mode on. The mode is disabled by default and left out of the
	// help text; it runs only when this variable is set to enableBackfillAndCDCValue.
	enableBackfillAndCDCEnv   = "FIRESYNC_ENABLE_BACKFILL_AND_CDC"
	enableBackfillAndCDCValue = "1"
)

var (
	validLogLevels         = []string{logger.LevelDebug, logger.LevelInfo, logger.LevelWarn, logger.LevelError}
	validFullDocumentModes = []string{config.FullDocumentModeUpdateLookup, config.FullDocumentModeWhenAvailable, config.FullDocumentModeRequired, config.FullDocumentModeDefault}
)

// cliOptions holds parsed and validated command-line options for FireSync.
type cliOptions struct {
	ConfigPath                string
	Mode                      config.Mode
	LogLevel                  string
	LogFile                   string
	CDCStartTimestamp         *primitive.Timestamp
	FullDocumentMode          string
	DryRun                    bool
	TelemetryAddr             string
	TelemetryAllowNonLoopback *bool // nil when -telemetry-allow-non-loopback was omitted
	AllowInsecureTransport    *bool // nil when -allow-insecure-transport was omitted
	MetricsFile               string
}

// parseCLI parses and validates command-line arguments without reading global process state.
// When help is requested (-help, -h, --help), it returns (cliOptions{}, true, nil).
func parseCLI(args []string, getenv func(string) string) (cliOptions, bool, error) {
	fs := flag.NewFlagSet(programName, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.Usage = func() {}

	configPath := fs.String(flagConfig, config.DefaultConfigPath, "Path to configuration file")
	modeFlag := fs.String(flagMode, string(config.ModeBackfillOnly),
		fmt.Sprintf("Operation mode: '%s', '%s', '%s', or '%s'",
			config.ModeBackfillOnly, config.ModeCDCOnly, config.ModeRetryDLQ, config.ModeCaptureResumeToken))
	logLevelFlag := fs.String(flagLogLevel, defaultLogLevel,
		fmt.Sprintf("Log level: %s", strings.Join(validLogLevels, ", ")))
	logFile := fs.String(flagLogFile, "", "Path to log file (logs to both stdout and file when specified)")
	cdcStartTimeFlag := fs.String(flagCDCStartTimestamp, "",
		fmt.Sprintf("Start timestamp for %s replication (Unix epoch seconds or RFC3339 format)", config.ModeCDCOnly))
	fullDocumentModeFlag := fs.String(flagFullDocumentMode, "",
		fmt.Sprintf("Change stream full document mode: '%s' (default), '%s', '%s', or '%s'",
			config.FullDocumentModeUpdateLookup, config.FullDocumentModeWhenAvailable, config.FullDocumentModeRequired, config.FullDocumentModeDefault))
	dryRun := fs.Bool(flagDryRun, false, "Dry run mode (skips writes, outputs partitioning recommendations on backfill)")
	telemetryAddr := fs.String(flagTelemetryAddr, "", "Listen address (host:port) for telemetry HTTP server (/status)")
	telemetryAllowNonLoopback := fs.Bool(flagTelemetryAllowNonLoopback, false, "Allow -telemetry-addr to bind to non-loopback interfaces")
	allowInsecureTransport := fs.Bool(flagAllowInsecureTransport, false, "Allow plaintext or weakened-TLS MongoDB connection strings (for local/debug use only)")
	metricsFile := fs.String(flagMetricsFile, "", "Path to periodically write atomic JSON telemetry status snapshots (defaults to <stateDir>/metrics.json on non-dry-run runs; skipped on -dry-run unless explicitly configured; overrides telemetry.metricsFile)")
	help := fs.Bool(flagHelp, false, "Display help information")

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return cliOptions{}, true, nil
		}
		return cliOptions{}, false, err
	}
	if *help {
		return cliOptions{}, true, nil
	}
	if fs.NArg() > 0 {
		return cliOptions{}, false, fmt.Errorf("unexpected positional arguments: %q", fs.Args())
	}

	var allowNonLoopbackFlag *bool
	var allowInsecureTransportFlag *bool
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case flagTelemetryAllowNonLoopback:
			v := *telemetryAllowNonLoopback
			allowNonLoopbackFlag = &v
		case flagAllowInsecureTransport:
			v := *allowInsecureTransport
			allowInsecureTransportFlag = &v
		}
	})

	mode, err := config.ParseMode(*modeFlag)
	if err != nil {
		return cliOptions{}, false, err
	}
	if err := checkModeEnabled(mode, getenv); err != nil {
		return cliOptions{}, false, err
	}
	if *dryRun && mode == config.ModeRetryDLQ {
		return cliOptions{}, false, fmt.Errorf("-%s is not supported when -%s is '%s'", flagDryRun, flagMode, config.ModeRetryDLQ)
	}

	logLevel, err := parseLogLevel(*logLevelFlag)
	if err != nil {
		return cliOptions{}, false, err
	}

	fullDocMode, err := parseFullDocumentMode(*fullDocumentModeFlag)
	if err != nil {
		return cliOptions{}, false, err
	}

	// -cdc-start-timestamp is only valid in "cdc-only" mode because
	// backfill-and-cdc mode always captures the starting position automatically
	// prior to performing the initial copy phase.
	var cdcStartTime *primitive.Timestamp
	if *cdcStartTimeFlag != "" {
		if mode != config.ModeCDCOnly {
			return cliOptions{}, false, fmt.Errorf("-%s can only be specified when -%s is '%s'", flagCDCStartTimestamp, flagMode, config.ModeCDCOnly)
		}
		ts, err := parseStartTimestamp(*cdcStartTimeFlag)
		if err != nil {
			return cliOptions{}, false, fmt.Errorf("failed to parse -%s: %w", flagCDCStartTimestamp, err)
		}
		cdcStartTime = ts
	}

	if *telemetryAddr != "" {
		// Validate host:port syntax here; defer loopback enforcement until after
		// config.json merge unless -telemetry-allow-non-loopback=false was explicit.
		allowNonLoopback := allowNonLoopbackFlag == nil || *allowNonLoopbackFlag
		if err := telemetry.ValidateListenAddr(*telemetryAddr, allowNonLoopback); err != nil {
			return cliOptions{}, false, fmt.Errorf("invalid -%s: %w", flagTelemetryAddr, err)
		}
	}
	if *metricsFile != "" && strings.TrimSpace(*metricsFile) == "" {
		return cliOptions{}, false, fmt.Errorf("invalid -%s: path must not be whitespace-only", flagMetricsFile)
	}

	return cliOptions{
		ConfigPath:                *configPath,
		Mode:                      mode,
		LogLevel:                  logLevel,
		LogFile:                   *logFile,
		CDCStartTimestamp:         cdcStartTime,
		FullDocumentMode:          fullDocMode,
		DryRun:                    *dryRun,
		TelemetryAddr:             *telemetryAddr,
		TelemetryAllowNonLoopback: allowNonLoopbackFlag,
		AllowInsecureTransport:    allowInsecureTransportFlag,
		MetricsFile:               *metricsFile,
	}, false, nil
}

// printUsage writes the CLI help text to w.
func printUsage(w io.Writer) {
	if w == nil {
		return
	}
	fmt.Fprintf(w, "\nFireSync - MongoDB to Firestore Migration Tool\n")
	fmt.Fprintf(w, "==============================================\n")
	fmt.Fprintf(w, "Usage: %s [options]\n", programName)
	fmt.Fprintf(w, "       %s %s <start|status|scan-source|dry-run|version> [flags]\n", programName, subcommandAssess)
	fmt.Fprintf(w, "Subcommands:\n")
	fmt.Fprintf(w, "  %s\n", subcommandAssess)
	fmt.Fprintf(w, "        Run read-only MongoDB preflight checks, workload telemetry capture, and optional Firestore compatibility reports.\n")
	fmt.Fprintf(w, "        Run '%s %s --help' for subcommand options.\n", programName, subcommandAssess)
	fmt.Fprintf(w, "Options:\n")
	fmt.Fprintf(w, "  -%s string\n", flagConfig)
	fmt.Fprintf(w, "        Path to configuration file (default %q)\n", config.DefaultConfigPath)
	fmt.Fprintf(w, "  -%s string\n", flagMode)
	fmt.Fprintf(w, "        Operation mode: '%s', '%s', '%s', or '%s' (default %q)\n",
		config.ModeBackfillOnly, config.ModeCDCOnly, config.ModeRetryDLQ, config.ModeCaptureResumeToken, config.ModeBackfillOnly)
	fmt.Fprintf(w, "        Modes:\n")
	fmt.Fprintf(w, "          %s:\n", config.ModeBackfillOnly)
	fmt.Fprintf(w, "            Perform a one-time copy of existing data. Copies all data and indexes (if\n")
	fmt.Fprintf(w, "            configured) from source to target, then exits. Does not capture a replication\n")
	fmt.Fprintf(w, "            position or stream real-time changes. A document that cannot be written goes\n")
	fmt.Fprintf(w, "            to the dead letter queue (retry it with %s) and the copy continues.\n", config.ModeRetryDLQ)
	fmt.Fprintf(w, "            Collections or database pairs that encounter fatal errors are listed in the log and cause a non-zero exit status (documents routed to the DLQ do not).\n")
	fmt.Fprintf(w, "          %s:\n", config.ModeCDCOnly)
	fmt.Fprintf(w, "            Perform real-time incremental replication only. Skips the initial data\n")
	fmt.Fprintf(w, "            copy phase. Starts streaming real-time changes from the last saved resume token\n")
	fmt.Fprintf(w, "            (or current moment if none exists), or from a custom position when\n")
	fmt.Fprintf(w, "            -%s is specified.\n", flagCDCStartTimestamp)
	fmt.Fprintf(w, "            Refuses to start while the dead letter queue holds documents that failed\n")
	fmt.Fprintf(w, "            during the backfill.\n")
	fmt.Fprintf(w, "          %s:\n", config.ModeRetryDLQ)
	fmt.Fprintf(w, "            Reprocess the Dead Letter Queue (DLQ). Reads previous failed records from\n")
	fmt.Fprintf(w, "            the DLQ files, retries writing them to the target, and writes any subsequent\n")
	fmt.Fprintf(w, "            failures to new DLQ files.\n")
	fmt.Fprintf(w, "          %s:\n", config.ModeCaptureResumeToken)
	fmt.Fprintf(w, "            Connect to the source MongoDB cluster, capture the current Change Stream\n")
	fmt.Fprintf(w, "            resume token at the present moment, save it to disk checkpoint files,\n")
	fmt.Fprintf(w, "            and exit immediately. Used to establish the CDC starting point before\n")
	fmt.Fprintf(w, "            starting an external or decoupled backfill.\n")
	fmt.Fprintf(w, "  -%s string\n", flagLogLevel)
	fmt.Fprintf(w, "        Log level: %s (default %q)\n", strings.Join(validLogLevels, ", "), defaultLogLevel)
	fmt.Fprintf(w, "  -%s string\n", flagLogFile)
	fmt.Fprintf(w, "        Path to log file (logs to both stdout and file when specified)\n")
	fmt.Fprintf(w, "  -%s string\n", flagCDCStartTimestamp)
	fmt.Fprintf(w, "        Start timestamp for %s replication (Unix epoch seconds or RFC3339 format)\n", config.ModeCDCOnly)
	fmt.Fprintf(w, "        Debian command-line examples to get 'now':\n")
	fmt.Fprintf(w, "          * Unix epoch seconds:             date +%%s\n")
	fmt.Fprintf(w, "          * RFC3339 format:                 date --rfc-3339=seconds   (or: date -Iseconds)\n")
	fmt.Fprintf(w, "  -%s string\n", flagFullDocumentMode)
	fmt.Fprintf(w, "        Change stream full document mode: '%s' (default), '%s', '%s', or '%s'\n",
		config.FullDocumentModeUpdateLookup, config.FullDocumentModeWhenAvailable, config.FullDocumentModeRequired, config.FullDocumentModeDefault)
	fmt.Fprintf(w, "        - %s: MongoDB driver fetches the entire document for update events via an additional lookup.\n", config.FullDocumentModeUpdateLookup)
	fmt.Fprintf(w, "        - %s: MongoDB includes post-images directly in the change stream event if collection has\n", config.FullDocumentModeWhenAvailable)
	fmt.Fprintf(w, "          changeStreamPreAndPostImages enabled; avoids point lookups and improves throughput significantly.\n")
	fmt.Fprintf(w, "        - %s: Similar to %s, but MongoDB server raises an error if post-images are unavailable.\n",
		config.FullDocumentModeRequired, config.FullDocumentModeWhenAvailable)
	fmt.Fprintf(w, "        - %s: Standard change stream behavior (no post-images for updates).\n", config.FullDocumentModeDefault)
	fmt.Fprintf(w, "  -%s\n", flagDryRun)
	fmt.Fprintf(w, "        Dry run mode (skips target and local state-file writes; not supported with '%s').\n", config.ModeRetryDLQ)
	fmt.Fprintf(w, "        - In '%s' mode: connects to the source\n", config.ModeBackfillOnly)
	fmt.Fprintf(w, "          and target, runs target compatibility validations, samples source collections\n")
	fmt.Fprintf(w, "          to output partition recommendations, and exits without reading full collections.\n")
	fmt.Fprintf(w, "        - In '%s' mode: connects to the\n", config.ModeCDCOnly)
	fmt.Fprintf(w, "          source, starts the change stream readers to ingest live events, and prints\n")
	fmt.Fprintf(w, "          real-time ingestion lag statistics while discarding writes. Useful to test read\n")
	fmt.Fprintf(w, "          performance and change stream partitioning effectiveness.\n")
	fmt.Fprintf(w, "  -%s string\n", flagTelemetryAddr)
	fmt.Fprintf(w, "        Listen address (host:port) for telemetry HTTP server (/status)\n")
	fmt.Fprintf(w, "  -%s\n", flagTelemetryAllowNonLoopback)
	fmt.Fprintf(w, "        Allow -%s to bind to non-loopback interfaces\n", flagTelemetryAddr)
	fmt.Fprintf(w, "  -%s\n", flagAllowInsecureTransport)
	fmt.Fprintf(w, "        Allow plaintext or weakened-TLS MongoDB connection strings (for local/debug use only)\n")
	fmt.Fprintf(w, "  -%s string\n", flagMetricsFile)
	fmt.Fprintf(w, "        Path to periodically write atomic JSON telemetry status snapshots (defaults to\n")
	fmt.Fprintf(w, "        <stateDir>/metrics.json on non-dry-run runs; skipped on -%s unless explicitly\n", flagDryRun)
	fmt.Fprintf(w, "        configured; overrides telemetry.metricsFile)\n")
	fmt.Fprintf(w, "  -%s\n", flagHelp)
	fmt.Fprintf(w, "        Display this help information\n")
	fmt.Fprintf(w, "Examples:\n")
	fmt.Fprintf(w, "  %s -%s=%s\n", programName, flagMode, config.ModeBackfillOnly)
	fmt.Fprintf(w, "  %s -%s=%s -%s\n", programName, flagMode, config.ModeBackfillOnly, flagDryRun)
	fmt.Fprintf(w, "  %s -%s=%s\n", programName, flagMode, config.ModeCDCOnly)
	fmt.Fprintf(w, "  %s -%s=%s\n", programName, flagMode, config.ModeCaptureResumeToken)
	fmt.Fprintf(w, "  %s -%s=%s -%s\n", programName, flagMode, config.ModeCDCOnly, flagDryRun)
	fmt.Fprintf(w, "  %s -%s=%s -%s=1716234000\n", programName, flagMode, config.ModeCDCOnly, flagCDCStartTimestamp)
	fmt.Fprintf(w, "  %s -%s=%s -%s=2026-05-20T21:00:00Z\n", programName, flagMode, config.ModeCDCOnly, flagCDCStartTimestamp)
	fmt.Fprintf(w, "  %s -%s=%s -%s=2026-05-20T21:00:00Z -%s\n", programName, flagMode, config.ModeCDCOnly, flagCDCStartTimestamp, flagDryRun)
	fmt.Fprintf(w, "  %s -%s=%s -%s=migration.log\n", programName, flagMode, config.ModeCDCOnly, flagLogFile)
	fmt.Fprintf(w, "  %s -%s=%s -%s=127.0.0.1:9090 -%s=firesync_status.json\n", programName, flagMode, config.ModeCDCOnly, flagTelemetryAddr, flagMetricsFile)
	fmt.Fprintf(w, "  %s -%s=%s\n", programName, flagMode, config.ModeRetryDLQ)
	fmt.Fprintf(w, "  %s -%s=custom_config.json -%s=%s\n", programName, flagConfig, flagMode, config.ModeCaptureResumeToken)
	fmt.Fprintf(w, "  %s -%s=custom_config.json -%s=%s\n", programName, flagConfig, flagMode, config.ModeRetryDLQ)
	fmt.Fprintf(w, "  %s %s --help\n", programName, subcommandAssess)
	fmt.Fprintf(w, "  %s %s start --duration 24h --anonymize-names --out workload_capture.json\n", programName, subcommandAssess)
	fmt.Fprintf(w, "  %s %s start --compatibility --config mongodb_replication_config.json\n", programName, subcommandAssess)
	fmt.Fprintf(w, "  %s %s status --json\n", programName, subcommandAssess)
}

// checkModeEnabled returns an error if mode is disabled by default and has not been switched on.
func checkModeEnabled(mode config.Mode, getenv func(string) string) error {
	if mode != config.ModeBackfillAndCDC {
		return nil
	}
	var enabled string
	if getenv != nil {
		enabled = getenv(enableBackfillAndCDCEnv)
	}
	if enabled != enableBackfillAndCDCValue {
		return fmt.Errorf("mode '%s' is disabled. Run these three commands in order instead: %s -%s=%s, %s -%s=%s, %s -%s=%s",
			mode,
			programName, flagMode, config.ModeCaptureResumeToken,
			programName, flagMode, config.ModeBackfillOnly,
			programName, flagMode, config.ModeCDCOnly)
	}
	return nil
}

// parseLogLevel validates and normalizes -log-level to canonical lowercase.
func parseLogLevel(s string) (string, error) {
	return parseEnumOption(flagLogLevel, s, validLogLevels)
}

// parseFullDocumentMode validates and normalizes -full-document-mode to canonical camelCase.
// Empty string is allowed and returned unchanged to defer to the config file value.
func parseFullDocumentMode(s string) (string, error) {
	if s == "" {
		return "", nil
	}
	return parseEnumOption(flagFullDocumentMode, s, validFullDocumentModes)
}

func parseEnumOption(flagName, value string, valid []string) (string, error) {
	for _, opt := range valid {
		if strings.EqualFold(value, opt) {
			return opt, nil
		}
	}
	quoted := make([]string, len(valid))
	for i, opt := range valid {
		quoted[i] = "'" + opt + "'"
	}
	return "", fmt.Errorf("invalid -%s %q: must be one of %s", flagName, value, strings.Join(quoted, ", "))
}

// parseStartTimestamp parses Unix epoch seconds or RFC3339 into a BSON Timestamp (I=1),
// rejecting timestamps outside [0, math.MaxUint32].
func parseStartTimestamp(s string) (*primitive.Timestamp, error) {
	if s == "" {
		return nil, nil
	}

	// Try parsing the string strictly as an integer. We use strconv.ParseInt rather than
	// fmt.Sscan to ensure the entire string is a valid base-10 number (avoiding partial matches
	// such as extracting "2026" from "2026-05-20...").
	secs, err := strconv.ParseInt(s, 10, 64)
	if err == nil {
		if secs < 0 || secs > math.MaxUint32 {
			return nil, fmt.Errorf("timestamp %q out of range: must be between 0 and %d", s, uint64(math.MaxUint32))
		}
		return &primitive.Timestamp{T: uint32(secs), I: 1}, nil
	}
	if errors.Is(err, strconv.ErrRange) {
		return nil, fmt.Errorf("timestamp %q out of range: must be between 0 and %d", s, uint64(math.MaxUint32))
	}

	// If it is not a plain integer, fall back to parsing as an RFC3339 date string.
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return nil, fmt.Errorf("invalid timestamp format, must be Unix epoch seconds or RFC3339 (e.g. 2026-05-20T21:00:00Z): %w", err)
	}
	unixSecs := t.Unix()
	if unixSecs < 0 || unixSecs > math.MaxUint32 {
		return nil, fmt.Errorf("timestamp %q out of range: must be between 0 and %d", s, uint64(math.MaxUint32))
	}
	return &primitive.Timestamp{T: uint32(unixSecs), I: 1}, nil
}
