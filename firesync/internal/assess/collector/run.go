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

// Package collector gathers read-only, zero-PII MongoDB topology, storage, index,
// BSON structural shape, serverStatus, query-profile, and Change Stream telemetry.
package collector

import (
	"context"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/mongoclient"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/recommend"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

const profileCheckpointInterval = 10 * time.Minute

// Options controls live read-only workload data collection from a source MongoDB deployment.
type Options struct {
	URI                    string
	Databases              []string
	ExcludeDatabases       []string
	Label                  string
	WindowWeightHours      float64
	Duration               time.Duration
	PollInterval           time.Duration
	SampleDocsPerColl      int
	DisableDocSampling     bool // Explicit opt-out (--sample-docs 0) without breaking zero-value Options default
	MaxSampleTime          time.Duration
	EnableProfiler         bool    // Strictly opt-in; read-only by default
	ProfilerSampleRate     float64 // e.g. 0.02 (2% sample at slowms=0)
	EnableChangeStreams    bool    // Duty-cycled bursts enabled by default
	WatchBurstDuration     time.Duration
	WatchBurstInterval     time.Duration
	WatchMaxEventsPerBurst int
	WatchFullDoc           bool                                   // Opt-in only; default avoids extra lookup load
	LogFilePath            string                                 // Optional offline mongodb.gz / slow-query log file
	SourceDir              string                                 // Strictly OPTIONAL static source code directory
	CheckCompatibility     bool                                   // Strictly opt-in (--compatibility): enables extra compatibility inspection & metadata parsing
	CollectSourceCapacity  bool                                   // Strictly opt-in (--recommend-config): parses serverStatus capacity headroom & runs best-effort hostInfo in memory
	OnSourceCapacity       func(*recommend.SourceClusterCapacity) // Optional in-memory sink for aggregated source capacity (never persisted into mongo-capture/1.0)
	AnonymizeNames         bool
	AnonymizeSalt          string
	Redactor               *anonymize.Redactor // Optional pre-initialized redactor shared with caller (preserves single ephemeral salt)
	CheckpointPath         string
	OutputPath             string
	ToolVersion            string
	AllowInsecureTransport bool
	LogWriter              io.Writer                 // Optional writer for non-fatal runtime warnings (defaults to os.Stderr)
	ErrWriter              io.Writer                 // Optional writer for critical errors such as failed profiler restoration (defaults to LogWriter, else os.Stderr)
	Connector              mongoclient.ConnectorFunc // Optional driver connector override (defaults to mongoclient.Connect)
}

func logWriterOf(w io.Writer) io.Writer {
	if w != nil {
		return w
	}
	return os.Stderr
}

func errWriterOf(errW, logW io.Writer) io.Writer {
	if errW != nil {
		return errW
	}
	return logWriterOf(logW)
}

func profilerStatePathFor(opts Options) string {
	if !opts.EnableProfiler {
		return ""
	}
	if opts.CheckpointPath != "" {
		return opts.CheckpointPath + ".profiler_state.json"
	}
	if opts.OutputPath != "" {
		return opts.OutputPath + ".profiler_state.json"
	}
	return ""
}

// ValidateCollectOptions validates numeric bounds and mutually exclusive flags shared by the CLI
// and library entry points. When strictBounds is true (CLI mode), PollInterval and
// ProfilerSampleRate must be strictly positive; when false (library mode), non-positive values
// fall back to library defaults in normalizeOptions.
func ValidateCollectOptions(opts Options, strictBounds bool) error {
	if opts.EnableProfiler && opts.LogFilePath != "" {
		return fmt.Errorf("--enable-profiler and --mongo-log-file cannot be used together (choose live profiling or offline log parsing)")
	}
	if opts.Duration < 0 {
		return fmt.Errorf("--duration must be >= 0")
	}
	if strictBounds && opts.PollInterval <= 0 {
		return fmt.Errorf("--poll-interval must be > 0")
	}
	if math.IsNaN(opts.WindowWeightHours) || math.IsInf(opts.WindowWeightHours, 0) || opts.WindowWeightHours < 0 {
		return fmt.Errorf("--window-weight-hours must be a finite number >= 0")
	}
	if opts.SampleDocsPerColl < 0 {
		return fmt.Errorf("--sample-docs must be >= 0")
	}
	if math.IsNaN(opts.ProfilerSampleRate) || math.IsInf(opts.ProfilerSampleRate, 0) || (strictBounds && (opts.ProfilerSampleRate <= 0 || opts.ProfilerSampleRate > 1.0)) {
		return fmt.Errorf("--profiler-sample-rate must be a finite number in (0, 1.0]")
	}
	return nil
}

func normalizeOptions(opts Options) (Options, error) {
	if opts.URI == "" {
		return opts, fmt.Errorf("--uri is required")
	}
	if err := ValidateCollectOptions(opts, false); err != nil {
		return opts, err
	}
	if opts.PollInterval <= 0 {
		opts.PollInterval = 30 * time.Second
	}
	if opts.SampleDocsPerColl == 0 && !opts.DisableDocSampling {
		opts.SampleDocsPerColl = 200
	}
	if opts.MaxSampleTime <= 0 {
		opts.MaxSampleTime = 10 * time.Second
	}
	if opts.WatchBurstDuration <= 0 {
		opts.WatchBurstDuration = 30 * time.Second
	}
	if opts.WatchBurstInterval <= 0 {
		opts.WatchBurstInterval = 1 * time.Hour
	}
	if opts.WatchMaxEventsPerBurst <= 0 {
		opts.WatchMaxEventsPerBurst = 5000
	}
	if opts.ProfilerSampleRate <= 0 || opts.ProfilerSampleRate > 1.0 {
		opts.ProfilerSampleRate = 0.02
	}
	if opts.Label == "" {
		opts.Label = "continuous"
	}
	if opts.Connector == nil {
		opts.Connector = mongoclient.Connect
	}
	return opts, nil
}

func disconnectWithTimeout(c mongoclient.Client) {
	if c == nil {
		return
	}
	dctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = c.Disconnect(dctx)
}

func registerSensitivePath(tokens map[string]string, redactor *anonymize.Redactor, rawPath string) {
	if rawPath == "" || !redactor.Enabled() {
		return
	}
	clean := filepath.Clean(rawPath)
	red := redactor.Path(clean)
	// Avoid registering punctuation-only relative paths like "." or ".." or "/" that would
	// match generic characters inside sentences, decimals, or redacted namespaces.
	isTrivial := func(p string) bool {
		return p == "" || p == "." || p == ".." || p == "/" || p == `\`
	}
	if !isTrivial(rawPath) {
		tokens[rawPath] = red
	}
	if !isTrivial(clean) {
		tokens[clean] = red
	}
	if abs, err := filepath.Abs(clean); err == nil && !isTrivial(abs) {
		tokens[abs] = red
	}
}

// validateInputsBeforeCapture verifies local input/output paths before spending a capture window.
func validateInputsBeforeCapture(opts Options) error {
	if opts.LogFilePath != "" {
		f, err := os.Open(filepath.Clean(opts.LogFilePath))
		if err != nil {
			return fmt.Errorf("open --mongo-log-file %q: %w", opts.LogFilePath, err)
		}
		_ = f.Close()
	}
	if opts.SourceDir != "" {
		fi, err := os.Stat(filepath.Clean(opts.SourceDir))
		if err != nil {
			return fmt.Errorf("stat --source-dir %q: %w", opts.SourceDir, err)
		}
		if !fi.IsDir() {
			return fmt.Errorf("--source-dir %q is not a directory", opts.SourceDir)
		}
	}
	if opts.OutputPath != "" {
		cleanOut := filepath.Clean(opts.OutputPath)
		dir := filepath.Dir(cleanOut)
		if dir != "" && dir != "." {
			if err := os.MkdirAll(dir, 0o750); err != nil {
				return fmt.Errorf("create output directory %q: %w", dir, err)
			}
		} else {
			dir = "."
		}
		probe, err := os.CreateTemp(dir, ".firesync-assess-probe-*.tmp")
		if err != nil {
			return fmt.Errorf("output directory %q is not writable: %w", dir, err)
		}
		probePath := probe.Name()
		_ = probe.Close()
		_ = os.Remove(probePath)
	}
	if statePath := profilerStatePathFor(opts); statePath != "" {
		if _, err := os.Stat(statePath); err == nil {
			return fmt.Errorf("leftover profiler state file %q exists from a previously interrupted run; refusing to overwrite original profiler baseline. Run `firesync assess restore-profiler --from %s` and remove the file before re-running with --enable-profiler", statePath, statePath)
		} else if !os.IsNotExist(err) {
			return fmt.Errorf("stat profiler state file %q: %w", statePath, err)
		}
	}
	return nil
}

// Run executes the production-safe, zero-PII MongoDB workload capture pass.
func Run(ctx context.Context, opts Options) (*schema.WorkloadCapture, error) {
	opts, err := normalizeOptions(opts)
	if err != nil {
		return nil, err
	}
	if err := validateInputsBeforeCapture(opts); err != nil {
		return nil, err
	}

	s, err := newCaptureSession(opts)
	if err != nil {
		return nil, err
	}

	if err := s.connectBaseClient(ctx); err != nil {
		return nil, err
	}
	defer disconnectWithTimeout(s.client)

	s.discoverTopologyAndSeedTokens(ctx)
	s.connectDirectNodes(ctx)
	defer s.disconnectDirectNodes()

	s.collectClusterOplogAndParams(ctx)

	if err := s.discoverTargetDatabases(ctx); err != nil {
		return nil, err
	}
	if err := s.openCheckpoint(); err != nil {
		return nil, err
	}
	defer s.closeCheckpoint()

	s.collectStaticMetadata(ctx)

	restoreList, err := s.setupProfiler(ctx)
	if err != nil {
		return nil, err
	}
	if len(restoreList) > 0 {
		defer s.restoreProfilers(restoreList)
	}

	s.pollWindow(ctx)
	s.finalizeWindow(ctx)
	s.collectSourceCapacity(ctx)
	s.collectQueryProfileAndActivity()
	s.scanOptionalSourceDir()

	if err := s.emitFinalOutputs(); err != nil {
		return s.capture, err
	}
	return s.capture, nil
}

func runPollingLoop(ctx context.Context, deadline time.Time, opts Options, profilerActive bool, onProfileDrain func(context.Context), onTick func(context.Context)) {
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return
	}
	deadlineTimer := time.NewTimer(remaining)
	defer deadlineTimer.Stop()

	ticker := time.NewTicker(opts.PollInterval)
	defer ticker.Stop()

	var profileTickerC <-chan time.Time
	if profilerActive && opts.LogFilePath == "" {
		drainEvery := profileDrainInterval(opts.PollInterval, opts.ProfilerSampleRate)
		if drainEvery > 0 && drainEvery < opts.PollInterval {
			pt := time.NewTicker(drainEvery)
			defer pt.Stop()
			profileTickerC = pt.C
		}
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-deadlineTimer.C:
			return
		case <-profileTickerC:
			onProfileDrain(ctx)
		case <-ticker.C:
			if !time.Now().Before(deadline) {
				return
			}
			onTick(ctx)
		}
	}
}

func registerSensitiveHost(tokens map[string]string, redactor *anonymize.Redactor, hostPort string) {
	h := strings.TrimSpace(hostPort)
	if h == "" {
		return
	}
	tokens[h] = redactor.Node(h)
	if host, _, err := net.SplitHostPort(h); err == nil && host != "" {
		tokens[host] = redactor.Node(host)
		if strings.Contains(host, ":") {
			bracketed := "[" + host + "]"
			tokens[bracketed] = redactor.Node(bracketed)
		}
	}
}

func extractURISeedHosts(rawURI string) []string {
	schemeEnd := strings.Index(rawURI, "://")
	if schemeEnd < 0 {
		return nil
	}
	rest := rawURI[schemeEnd+3:]
	if end := strings.IndexAny(rest, "/?"); end >= 0 {
		rest = rest[:end]
	}
	if at := strings.LastIndex(rest, "@"); at >= 0 {
		rest = rest[at+1:]
	}
	var out []string
	for _, part := range strings.Split(rest, ",") {
		if h := strings.TrimSpace(part); h != "" {
			out = append(out, h)
		}
	}
	return out
}
