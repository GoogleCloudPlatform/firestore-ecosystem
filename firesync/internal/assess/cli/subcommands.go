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
	"math"

	ucli "github.com/urfave/cli/v3"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/collector"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/compat"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/mongoclient"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/scanner"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/simulate"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

// --- restore-profiler ---

// RestoreProfilerOptions holds parsed CLI options for firesync assess restore-profiler.
type RestoreProfilerOptions struct {
	URI                    string
	ConfigPath             string
	FromPath               string
	AllowInsecureTransport *bool // nil when --allow-insecure-transport was omitted
}

func restoreProfilerFlags() []ucli.Flag {
	return []ucli.Flag{
		// Keep --uri empty with no EnvVars source so -h or parse errors never print MONGO_URI credentials.
		&ucli.StringFlag{
			Name:  "uri",
			Local: true,
			Usage: "MongoDB connection URI (defaults to MONGO_URI env var)",
		},
		&ucli.StringFlag{
			Name:  "config",
			Local: true,
			Usage: "Optional FireSync config JSON path to read source connectionString (never connects to target)",
		},
		&ucli.StringFlag{
			Name:  "from",
			Local: true,
			Usage: "Path to the .profiler_state.json sidecar file written by an interrupted capture",
		},
		&ucli.BoolFlag{
			Name:  "allow-insecure-transport",
			Local: true,
			Usage: "Allow plaintext mongodb:// URIs or disabled TLS certificate/hostname verification (for local or debug environments only)",
		},
	}
}

func newRestoreProfilerCommand(baseRT RuntimeOptions) *ucli.Command {
	return &ucli.Command{
		Name:  "restore-profiler",
		Usage: "Restore MongoDB profiler settings saved in a sidecar file from an interrupted run",
		Flags: restoreProfilerFlags(),
		Action: func(ctx context.Context, cmd *ucli.Command) error {
			rt := resolveRuntimeOptions(cmd, baseRT)
			return RunRestoreProfiler(ctx, RestoreProfilerOptions{
				URI:                    cmd.String("uri"),
				ConfigPath:             cmd.String("config"),
				FromPath:               cmd.String("from"),
				AllowInsecureTransport: optionalBoolFlag(cmd, "allow-insecure-transport"),
			}, rt)
		},
	}
}

// RunRestoreProfiler restores saved MongoDB profiler settings from a sidecar state file.
func RunRestoreProfiler(ctx context.Context, opts RestoreProfilerOptions, rt RuntimeOptions) error {
	rt = normalizeRuntime(rt)

	fail := func(err error, remediation string) error {
		if rt.JSONOutput {
			return writeJSONEnvelopeError(rt.Stdout, "assess restore-profiler", err, remediation, nil)
		}
		return err
	}

	if opts.FromPath == "" {
		return fail(usageErrorf("--from is required"), "Pass --from <path-to-.profiler_state.json>.")
	}
	targetMeta, err := resolveMongoTarget(
		opts.URI, opts.ConfigPath, nil, opts.AllowInsecureTransport,
		"--uri, --config, or MONGO_URI is required to restore profiler state", rt,
	)
	if err != nil {
		return fail(err, "Export MONGO_URI or pass --uri / --config.")
	}

	restored, err := collector.RestoreProfilerFromFile(ctx, targetMeta.uri, targetMeta.allowInsecureTransport, opts.FromPath, nil)
	if err != nil {
		return fail(fmt.Errorf("restored %d database(s) before error: %w", restored, err), "Check MongoDB privileges and re-run restore-profiler.")
	}
	if rt.JSONOutput {
		return writeJSONEnvelopeOK(rt.Stdout, "assess restore-profiler", map[string]any{
			"from":               opts.FromPath,
			"restored_databases": restored,
		}, nil)
	}
	fmt.Fprintf(rt.Stdout, "Restored profiler settings for %d database(s) from %s\n", restored, opts.FromPath)
	return nil
}

// --- scan-source ---

// ScanSourceOptions holds parsed CLI options for firesync assess scan-source.
type ScanSourceOptions struct {
	SourceDir          string
	CheckCompatibility bool
	AnonymizeNames     bool
	AnonymizeSalt      string
	OutputPath         string
}

func scanSourceFlags() []ucli.Flag {
	return []ucli.Flag{
		&ucli.StringFlag{
			Name:  "source-dir",
			Local: true,
			Usage: "Application source code directory to scan for MongoDB $-operators",
		},
		&ucli.BoolFlag{
			Name:  "compatibility",
			Local: true,
			Usage: "Also scan for unambiguous unsupported MongoDB API/command calls and evaluate compatibility findings",
		},
		&ucli.BoolFlag{
			Name:  "anonymize-names",
			Local: true,
			Usage: "Deterministically hash root_dir and sample file paths",
		},
		&ucli.StringFlag{
			Name:  "anonymize-salt",
			Local: true,
			Usage: "Optional salt for deterministic path hashing",
		},
		&ucli.StringFlag{
			Name:  "out",
			Local: true,
			Usage: "Optional JSON output file (default: stdout)",
		},
	}
}

func newScanSourceCommand(baseRT RuntimeOptions) *ucli.Command {
	return &ucli.Command{
		Name:  "scan-source",
		Usage: "(OPTIONAL) Inventory MongoDB $-operator tokens (and unsupported commands with --compatibility) in application source code",
		Flags: scanSourceFlags(),
		Action: func(_ context.Context, cmd *ucli.Command) error {
			rt := resolveRuntimeOptions(cmd, baseRT)
			return RunScanSource(ScanSourceOptions{
				SourceDir:          cmd.String("source-dir"),
				CheckCompatibility: cmd.Bool("compatibility"),
				AnonymizeNames:     cmd.Bool("anonymize-names"),
				AnonymizeSalt:      cmd.String("anonymize-salt"),
				OutputPath:         cmd.String("out"),
			}, rt)
		},
	}
}

// RunScanSource scans an optional application source directory for MongoDB $-operators
// (and unsupported API/command references plus compatibility evaluation when --compatibility is set).
func RunScanSource(opts ScanSourceOptions, rt RuntimeOptions) error {
	rt = normalizeRuntime(rt)

	fail := func(err error, remediation string) error {
		if rt.JSONOutput {
			return writeJSONEnvelopeError(rt.Stdout, "assess scan-source", err, remediation, nil)
		}
		return err
	}

	if opts.SourceDir == "" {
		return fail(usageErrorf("--source-dir is required"), "Pass --source-dir <path-to-repo>.")
	}

	redactor := anonymize.New(opts.AnonymizeNames, opts.AnonymizeSalt)
	res, err := scanner.ScanSourceDirWithOptions(opts.SourceDir, scanner.ScanOptions{
		Redactor:           redactor,
		CheckCompatibility: opts.CheckCompatibility,
	})
	if err != nil {
		return fail(err, "Verify --source-dir exists and is readable.")
	}

	var compRes *compat.CompatibilityResult
	if opts.CheckCompatibility {
		synth := &schema.WorkloadCapture{
			SchemaVersion:          schema.CurrentSchemaVersion,
			CompatibilityCollected: true,
			SourceScan:             res,
		}
		compRes, err = compat.Evaluate(synth)
		if err != nil {
			return fail(err, "")
		}
	}

	var rawPayload any = res
	envelopePayload := map[string]any{
		"source_scan": res,
	}
	if compRes != nil {
		envelopePayload["compatibility"] = compRes
		rawPayload = envelopePayload
	}

	if opts.OutputPath != "" {
		data, err := json.MarshalIndent(rawPayload, "", "  ")
		if err != nil {
			return fail(err, "")
		}
		if err := collector.WriteFileAtomic(opts.OutputPath, append(data, '\n')); err != nil {
			return fail(err, "")
		}
		if rt.JSONOutput {
			outData := map[string]any{
				"output_path":        opts.OutputPath,
				"files_scanned":      res.FilesScanned,
				"lines_scanned":      res.LinesScanned,
				"distinct_operators": len(res.OperatorsFound),
			}
			if compRes != nil {
				outData["distinct_commands"] = len(res.CommandsFound)
				outData["compatibility"] = compRes
			}
			return writeJSONEnvelopeOK(rt.Stdout, "assess scan-source", outData, nil)
		}
		return nil
	}

	if rt.JSONOutput {
		return writeJSONEnvelopeOK(rt.Stdout, "assess scan-source", envelopePayload, nil)
	}
	return writeJSONStdout(rt.Stdout, rawPayload)
}

// --- simulate ---

// SimulateOptions holds parsed CLI options for firesync assess simulate.
type SimulateOptions struct {
	DurationHours float64
	OutputPath    string
}

func simulateFlags() []ucli.Flag {
	return []ucli.Flag{
		&ucli.Float64Flag{
			Name:  "duration-hours",
			Value: 24,
			Local: true,
			Usage: "Simulated capture duration in hours",
		},
		&ucli.StringFlag{
			Name:  "out",
			Value: "sample_capture.json",
			Local: true,
			Usage: "Output path for synthetic workload capture JSON",
		},
	}
}

func newSimulateCommand(baseRT RuntimeOptions) *ucli.Command {
	return &ucli.Command{
		Name:  "simulate",
		Usage: "Generate a synthetic workload capture JSON file for dry-run testing",
		Flags: simulateFlags(),
		Action: func(_ context.Context, cmd *ucli.Command) error {
			rt := resolveRuntimeOptions(cmd, baseRT)
			return RunSimulate(SimulateOptions{
				DurationHours: cmd.Float64("duration-hours"),
				OutputPath:    cmd.String("out"),
			}, rt)
		},
	}
}

// RunSimulate generates a deterministic synthetic workload capture JSON file.
func RunSimulate(opts SimulateOptions, rt RuntimeOptions) error {
	rt = normalizeRuntime(rt)

	fail := func(err error, remediation string) error {
		if rt.JSONOutput {
			return writeJSONEnvelopeError(rt.Stdout, "assess simulate", err, remediation, nil)
		}
		return err
	}

	if math.IsNaN(opts.DurationHours) || math.IsInf(opts.DurationHours, 0) || opts.DurationHours <= 0 {
		return fail(usageErrorf("--duration-hours must be a finite number > 0"), "Pass a positive value such as --duration-hours 24.")
	}

	capture := simulate.BuildSyntheticCapture(fullToolVersion(), opts.DurationHours)
	if err := collector.WriteCaptureJSON(opts.OutputPath, capture); err != nil {
		return fail(err, "Verify output directory permissions.")
	}
	actions := []compat.NextAction{{
		Command:     fmt.Sprintf("firesync assess status --input %s --compatibility", opts.OutputPath),
		Description: "Inspect the simulated capture and run offline compatibility checks.",
	}}
	if rt.JSONOutput {
		return writeJSONEnvelopeOK(rt.Stdout, "assess simulate", map[string]any{
			"output_path":    opts.OutputPath,
			"duration_hours": opts.DurationHours,
			"collections":    len(capture.Collections),
			"snapshots":      len(capture.Snapshots),
		}, actions)
	}
	fmt.Fprintf(rt.Stdout, "Wrote synthetic workload capture (%d collections, %d snapshots) to %s\n",
		len(capture.Collections), len(capture.Snapshots), opts.OutputPath)
	return nil
}

// --- version ---

func newVersionCommand(baseRT RuntimeOptions) *ucli.Command {
	return &ucli.Command{
		Name:  "version",
		Usage: "Print tool, driver variant, and capture schema version",
		Action: func(_ context.Context, cmd *ucli.Command) error {
			rt := resolveRuntimeOptions(cmd, baseRT)
			return RunVersion(rt)
		},
	}
}

// RunVersion prints the assess version, compiled driver variant, and capture schema version.
func RunVersion(rt RuntimeOptions) error {
	rt = normalizeRuntime(rt)
	if rt.JSONOutput {
		info := mongoclient.CurrentDriverInfo()
		return writeJSONEnvelopeOK(rt.Stdout, "assess version", map[string]any{
			"version":                toolVersion,
			"full_version":           fullToolVersion(),
			"capture_schema_version": schema.CurrentSchemaVersion,
			"driver": map[string]any{
				"variant":          info.Variant,
				"module":           info.DriverModule,
				"version":          info.DriverVersion,
				"min_mongo_server": info.MinMongoServer,
				"max_mongo_server": info.MaxMongoServer,
				"wire_range":       info.WireRange,
			},
		}, nil)
	}
	fmt.Fprintf(rt.Stdout, "%s (schema %s)\n", fullToolVersion(), schema.CurrentSchemaVersion)
	return nil
}
