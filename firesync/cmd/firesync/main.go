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

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	assesscli "github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/cli"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/compat"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/migration"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/telemetry"
)

const (
	defaultShutdownTimeout   = 15 * time.Second
	telemetryShutdownTimeout = 5 * time.Second
)

type runDeps struct {
	shutdownTimeout time.Duration
	stderr          io.Writer
	maximizeFDLimit func(*logger.Logger)
	openLogFile     func(*logger.Logger, string) (*os.File, error)
	acquireDirLock  func(string) (*migration.DirLock, error)
	runMigrator     func(ctx context.Context, m *migration.Migrator, cfg *config.Config, opts cliOptions, log *logger.Logger) error
	runAssess       func(ctx context.Context, args []string, stdout, stderr io.Writer, getenv func(string) string) error
}

func defaultRunDeps() runDeps {
	return runDeps{
		shutdownTimeout: defaultShutdownTimeout,
		stderr:          os.Stderr,
		maximizeFDLimit: maximizeOpenFileLimit,
		openLogFile:     (*logger.Logger).SetOutputFile,
		acquireDirLock:  migration.AcquireDirLock,
		runMigrator: func(ctx context.Context, m *migration.Migrator, _ *config.Config, opts cliOptions, _ *logger.Logger) error {
			return m.Start(ctx, opts.Mode)
		},
		runAssess: func(ctx context.Context, args []string, stdout, stderr io.Writer, getenv func(string) string) error {
			return assesscli.RunWithOptions(ctx, args, assesscli.RuntimeOptions{
				Stdout:            stdout,
				Stderr:            stderr,
				Getenv:            getenv,
				TargetProbeRunner: runTargetWriteProbesAdapter,
			})
		},
	}
}

func runTargetWriteProbesAdapter(ctx context.Context, cfgPath string, allowInsecure *bool, stderr io.Writer) ([]compat.TargetProbeResult, error) {
	cfg, err := config.LoadConfigWithOptions(cfgPath, config.LoadOptions{
		AllowInsecureTransport: allowInsecure,
	})
	if err != nil {
		return nil, err
	}
	log := logger.New()
	if stderr != nil {
		log.SetOutput(stderr)
	}
	outcomes, err := migration.RunTargetWriteProbes(ctx, cfg, log)
	res := make([]compat.TargetProbeResult, 0, len(outcomes))
	for _, o := range outcomes {
		res = append(res, compat.TargetProbeResult{
			PairIndex:      o.PairIndex,
			TargetDatabase: o.TargetDatabase,
			Category:       o.Category,
			TestName:       o.TestName,
			Supported:      o.Supported,
			Error:          o.Error,
		})
	}
	return res, err
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	// Restore default OS signal handling on the first interrupt so a second signal terminates immediately.
	stopAfter := context.AfterFunc(ctx, stop)

	err := run(ctx, os.Args[1:], os.Stdout, os.Getenv)

	stopAfter()
	stop()
	if err != nil {
		if !assesscli.IsAlreadyReported(err) {
			fmt.Fprintf(os.Stderr, "%s: %v\n", programName, err)
		}
		os.Exit(assesscli.ExitCode(err))
	}
}

func run(ctx context.Context, args []string, stdout io.Writer, getenv func(string) string) error {
	return runWithDeps(ctx, args, stdout, getenv, defaultRunDeps())
}

func runWithDeps(ctx context.Context, args []string, stdout io.Writer, getenv func(string) string, deps runDeps) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if stdout == nil {
		stdout = io.Discard
	}
	defaults := defaultRunDeps()
	if deps.shutdownTimeout <= 0 {
		deps.shutdownTimeout = defaults.shutdownTimeout
	}
	if deps.maximizeFDLimit == nil {
		deps.maximizeFDLimit = defaults.maximizeFDLimit
	}
	if deps.openLogFile == nil {
		deps.openLogFile = defaults.openLogFile
	}
	if deps.acquireDirLock == nil {
		deps.acquireDirLock = defaults.acquireDirLock
	}
	if deps.runMigrator == nil {
		deps.runMigrator = defaults.runMigrator
	}
	if deps.stderr == nil {
		deps.stderr = defaults.stderr
	}
	if deps.runAssess == nil {
		deps.runAssess = defaults.runAssess
	}

	if checkArgs, ok := assesscli.ExtractSubcommandArgs(args, subcommandAssess); ok {
		return deps.runAssess(ctx, checkArgs, stdout, deps.stderr, getenv)
	}

	opts, helpRequested, err := parseCLI(args, getenv)
	if err != nil {
		return err
	}
	if helpRequested {
		printUsage(stdout)
		return nil
	}

	log := logger.New()
	log.SetOutput(stdout)
	log.SetLevel(opts.LogLevel)

	if opts.LogFile != "" {
		file, err := deps.openLogFile(log, opts.LogFile)
		if err != nil {
			return fmt.Errorf("failed to open log file %s: %w", opts.LogFile, err)
		}
		defer func() {
			// Restore stdout before closing the file so concurrent log writes cannot hit a closed fd.
			log.SetOutput(stdout)
			_ = file.Close()
		}()
		log.Infof("Logging to file: %s", opts.LogFile)
	}

	deps.maximizeFDLimit(log)

	log.Info("Loading configuration...")
	cfg, err := config.LoadConfigWithOptions(opts.ConfigPath, config.LoadOptions{
		AllowInsecureTransport: opts.AllowInsecureTransport,
	})
	if err != nil {
		log.Errorf("Failed to load configuration: %v", err)
		return fmt.Errorf("failed to load configuration: %w", err)
	}
	for _, warning := range cfg.InsecureTransportWarnings() {
		log.Warnf("WARNING: %s", warning)
	}

	if !opts.LogLevelSet && cfg.Logging.Level != "" {
		log.SetLevel(cfg.Logging.Level)
	}
	if opts.LogFile == "" && cfg.Logging.File != "" {
		cfgLogFile, err := deps.openLogFile(log, cfg.Logging.File)
		if err != nil {
			return fmt.Errorf("failed to open log file %s: %w", cfg.Logging.File, err)
		}
		defer func() {
			log.SetOutput(stdout)
			_ = cfgLogFile.Close()
		}()
		log.Infof("Logging to file: %s", cfg.Logging.File)
	}

	if opts.FullDocumentMode != "" {
		log.Infof("Overriding fullDocumentMode via command-line flag: '%s'", opts.FullDocumentMode)
		cfg.FullDocumentMode = opts.FullDocumentMode
	}

	cfg.Telemetry = mergeTelemetryConfig(cfg.Telemetry, opts)
	if err := cfg.Telemetry.Validate(); err != nil {
		log.Errorf("Invalid telemetry configuration: %v", err)
		return err
	}

	stateDir := "."
	if cfg.StateDir != "" {
		stateDir = cfg.StateDir
	}
	if !opts.DryRun {
		if cfg.StateDir != "" {
			if err := os.MkdirAll(stateDir, 0o700); err != nil {
				log.Errorf("Failed to create state directory %s: %v", stateDir, err)
				return fmt.Errorf("failed to create state directory %s: %w", stateDir, err)
			}
		}
		dirLock, err := deps.acquireDirLock(stateDir)
		if err != nil {
			log.Errorf("Failed to acquire working directory lock: %v", err)
			return err
		}
		defer func() {
			if releaseErr := dirLock.Release(); releaseErr != nil {
				log.Warnf("Failed to release working directory lock: %v", releaseErr)
			}
		}()
	}

	sanitizedJSON, err := cfg.SanitizedJSON()
	if err != nil {
		log.Warnf("Failed to format active configuration: %v", err)
	} else {
		log.Infof("Active Configuration:\n%s", sanitizedJSON)
	}

	m := newMigrator(cfg, opts, log)
	telRuntime, err := startTelemetryRuntime(cfg.Telemetry, opts, m, log)
	if err != nil {
		log.Errorf("Failed to start telemetry: %v", err)
		return err
	}

	startTime := time.Now()
	completed, err := runWithGracefulShutdown(ctx, opts.Mode, deps.shutdownTimeout, log, m.MarkDraining, func(runCtx context.Context) error {
		return deps.runMigrator(runCtx, m, cfg, opts, log)
	})

	candidatePhase := telemetry.PhaseDone
	if err != nil {
		candidatePhase = telemetry.PhaseFailed
	} else if !completed {
		candidatePhase = telemetry.PhaseInterrupted
	}
	m.FinalizePhase(candidatePhase)
	telRuntime.stop(log)

	if err != nil {
		return err
	}

	// Only log completion duration when an uncanceled one-shot mode finishes naturally.
	if completed && isBoundedMode(opts.Mode) {
		duration := time.Since(startTime)
		log.Infof("Process completed in %.2f seconds", duration.Seconds())
	}

	return nil
}

// runWithGracefulShutdown runs startFn in a goroutine and manages its shutdown lifecycle:
//  1. Normal exit: startFn completes before ctx is canceled.
//  2. Interrupt and bounded drain: when ctx is canceled, it invokes onDrain (if non-nil) and waits
//     up to shutdownTimeout for startFn to finish; if the grace period expires, it logs a warning
//     and returns (false, nil) so caller defers run (for example, closing -log-file) and the
//     process exits with status 0.
//  3. Error classification: context.Canceled is treated as a clean interrupt returning (false, nil),
//     while any other error is logged and returned to the caller.
//
// completed is true only when startFn finishes with a nil error while ctx was not canceled.
func runWithGracefulShutdown(ctx context.Context, mode config.Mode, shutdownTimeout time.Duration, log *logger.Logger, onDrain func(), startFn func(context.Context) error) (completed bool, err error) {
	// Buffer errCh so startFn's goroutine cannot leak on send if shutdown times out.
	errCh := make(chan error, 1)
	go func() {
		errCh <- startFn(ctx)
	}()

	var runErr error
	select {
	case runErr = <-errCh:
	case <-ctx.Done():
		if onDrain != nil {
			onDrain()
		}
		log.Info("Received interrupt signal. Shutting down...")
		log.Infof("Waiting up to %v for workers to finish...", shutdownTimeout)
		timer := time.NewTimer(shutdownTimeout)
		defer timer.Stop()

		select {
		case runErr = <-errCh:
		case <-timer.C:
			log.Warnf("Graceful shutdown timed out after %v; exiting", shutdownTimeout)
			return false, nil
		}
	}

	if runErr != nil {
		if errors.Is(runErr, context.Canceled) {
			log.Info("Process stopped due to user interrupt (Ctrl+C)")
			return false, nil
		}
		log.Errorf("Error during %s process: %v", mode, runErr)
		return false, fmt.Errorf("error during %s process: %w", mode, runErr)
	}

	return ctx.Err() == nil, nil
}

func newMigrator(cfg *config.Config, opts cliOptions, log *logger.Logger) *migration.Migrator {
	m := migration.NewMigrator(cfg, log)
	m.LiveStartTime = opts.CDCStartTimestamp
	m.DryRun = opts.DryRun
	if cfg != nil && cfg.StateDir != "" {
		m.CheckpointDir = cfg.StateDir
	}
	return m
}

func isBoundedMode(mode config.Mode) bool {
	return mode == config.ModeBackfillOnly || mode == config.ModeRetryDLQ || mode == config.ModeCaptureResumeToken
}

func mergeTelemetryConfig(base config.TelemetryConfig, opts cliOptions) config.TelemetryConfig {
	if opts.TelemetryAddr != "" {
		base.HTTPAddr = opts.TelemetryAddr
	}
	if opts.TelemetryAllowNonLoopback != nil {
		base.AllowNonLoopback = *opts.TelemetryAllowNonLoopback
	}
	if opts.MetricsFile != "" {
		base.MetricsFile = opts.MetricsFile
	}
	return base
}

type telemetryRuntime struct {
	sampler      *telemetry.Sampler
	httpServer   *telemetry.HTTPServer
	fileExporter *telemetry.FileExporter
}

func startTelemetryRuntime(telCfg config.TelemetryConfig, opts cliOptions, m *migration.Migrator, log *logger.Logger) (*telemetryRuntime, error) {
	if telCfg.HTTPAddr == "" && telCfg.MetricsFile == "" {
		return nil, nil
	}

	sampler := telemetry.NewSampler(
		telemetry.Metadata{
			PID:    os.Getpid(),
			Mode:   string(opts.Mode),
			DryRun: opts.DryRun,
		},
		m.CollectRawCounters,
	)
	sampler.Start(context.Background())

	rt := &telemetryRuntime{
		sampler: sampler,
	}

	if telCfg.HTTPAddr != "" {
		httpServer, err := telemetry.NewHTTPServer(telCfg.HTTPAddr, sampler, telemetry.WithAllowNonLoopback(telCfg.AllowNonLoopback))
		if err != nil {
			sampler.Stop()
			return nil, fmt.Errorf("failed to initialize telemetry HTTP server: %w", err)
		}
		if err := httpServer.Start(); err != nil {
			sampler.Stop()
			return nil, fmt.Errorf("failed to start telemetry HTTP server: %w", err)
		}
		rt.httpServer = httpServer
		log.Infof("Telemetry HTTP server listening on http://%s (/status)", httpServer.Addr())
	}

	if telCfg.MetricsFile != "" {
		fileExporter, err := telemetry.NewFileExporter(
			telCfg.MetricsFile,
			sampler,
			telemetry.WithFileExportErrorHandler(func(exportErr error) {
				if log != nil {
					log.Warnf("Failed to export telemetry snapshot to %s: %v", telCfg.MetricsFile, exportErr)
				}
			}),
		)
		if err != nil {
			rt.shutdownHTTPServer(nil)
			sampler.Stop()
			return nil, fmt.Errorf("failed to initialize telemetry file exporter: %w", err)
		}
		if err := fileExporter.Start(context.Background()); err != nil {
			rt.shutdownHTTPServer(nil)
			sampler.Stop()
			return nil, fmt.Errorf("failed to start telemetry file exporter: %w", err)
		}
		rt.fileExporter = fileExporter
		log.Infof("Exporting telemetry snapshots to: %s", telCfg.MetricsFile)
	}

	return rt, nil
}

func (rt *telemetryRuntime) shutdownHTTPServer(log *logger.Logger) {
	if rt == nil || rt.httpServer == nil {
		return
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), telemetryShutdownTimeout)
	defer cancel()
	if err := rt.httpServer.Shutdown(shutdownCtx); err != nil && log != nil {
		log.Warnf("Failed to shut down telemetry HTTP server: %v", err)
	}
}

func (rt *telemetryRuntime) stop(log *logger.Logger) {
	if rt == nil {
		return
	}
	if rt.sampler != nil {
		rt.sampler.Stop()
	}
	if rt.fileExporter != nil {
		if err := rt.fileExporter.StopAndFlush(); err != nil && log != nil {
			log.Warnf("Failed to flush telemetry status file: %v", err)
		}
	}
	rt.shutdownHTTPServer(log)
}
