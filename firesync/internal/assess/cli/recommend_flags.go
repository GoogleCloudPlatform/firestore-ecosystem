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
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"

	ucli "github.com/urfave/cli/v3"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/compat"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/hostenv"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/recommend"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
)

const (
	minTargetSizeGiB    = 0.25                 // 256 MiB floor prevents sub-byte rounding to zero
	maxTargetSizeGiB    = float64(1024 * 1024) // 1 PiB ceiling prevents int64 byte overflow
	maxTargetVCPUs      = 65536
	maxExpectedWriteQPS = 1e9
)

// RecommendCLIOptions holds parsed CLI flags for opt-in migration configuration
// recommendations shared across `firesync assess start` and `firesync assess status`.
type RecommendCLIOptions struct {
	RecommendConfig     bool
	ConfigOutPath       string
	ApplyConfig         bool
	Overwrite           bool
	TargetVCPUs         int
	TargetMemoryGB      float64
	TargetDiskGB        float64
	ExpectedWriteQPS    float64
	ExpectedWriteQPSSet bool
	SourceImpact        string
	SourceImpactSet     bool
	TargetVCPUsSet      bool
	TargetMemoryGBSet   bool
	TargetDiskGBSet     bool
}

// Enabled reports whether config recommendation mode is active (explicitly via
// --recommend-config or implied by --config-out / --apply-config).
func (o RecommendCLIOptions) Enabled() bool {
	return o.RecommendConfig || strings.TrimSpace(o.ConfigOutPath) != "" || o.ApplyConfig
}

// HasOverrides reports whether any VM or workload sizing override was explicitly set.
func (o RecommendCLIOptions) HasOverrides() bool {
	return o.TargetVCPUsSet || o.TargetMemoryGBSet || o.TargetDiskGBSet ||
		o.ExpectedWriteQPSSet || o.SourceImpactSet ||
		o.TargetVCPUs != 0 || o.TargetMemoryGB != 0 || o.TargetDiskGB != 0 ||
		o.ExpectedWriteQPS != 0 || (o.SourceImpact != "" && !strings.EqualFold(strings.TrimSpace(o.SourceImpact), string(recommend.SourceImpactBalanced)))
}

func recommendFlags() []ucli.Flag {
	return []ucli.Flag{
		&ucli.BoolFlag{
			Name:  "recommend-config",
			Local: true,
			Usage: "OPT-IN: recommend FireSync migration config defaults sized to the VM, source MongoDB capacity, and workload (defaults --duration to 0s on start unless --duration is explicitly set)",
		},
		&ucli.StringFlag{
			Name:  "config-out",
			Local: true,
			Usage: "Write a new 0600 starter FireSync schemaVersion 1 config file (YAML by default, or JSON if path ends with .json) with connectionStringFile placeholders (implies --recommend-config)",
		},
		&ucli.BoolFlag{
			Name:  "apply-config",
			Local: true,
			Usage: "Atomically merge recommended tunables and transform flags into --config in place, preserving existing credentials and custom mappings (requires --config; implies --recommend-config)",
		},
		&ucli.BoolFlag{
			Name:  "overwrite",
			Local: true,
			Usage: "Allow --config-out to replace an existing file (requires --config-out)",
		},
		&ucli.IntFlag{
			Name:  "target-vcpus",
			Local: true,
			Usage: "Override detected migration VM vCPUs when sizing the recommended config (requires --recommend-config)",
		},
		&ucli.Float64Flag{
			Name:  "target-memory-gb",
			Local: true,
			Usage: "Override detected migration VM RAM in GiB when sizing the recommended config (requires --recommend-config)",
		},
		&ucli.Float64Flag{
			Name:  "target-disk-gb",
			Local: true,
			Usage: "Override detected free disk space in GiB when checking disk headroom (requires --recommend-config)",
		},
		&ucli.Float64Flag{
			Name:  "expected-write-qps",
			Local: true,
			Usage: "Override or supply expected peak CDC write ops/sec (useful for instant --duration 0s captures; requires --recommend-config)",
		},
		&ucli.StringFlag{
			Name:  "source-impact",
			Value: string(recommend.SourceImpactBalanced),
			Local: true,
			Usage: "Source MongoDB read/stream aggressiveness: low, balanced, or high (requires --recommend-config)",
		},
	}
}

func parseRecommendCLIOptions(cmd *ucli.Command) RecommendCLIOptions {
	return RecommendCLIOptions{
		RecommendConfig:     cmd.Bool("recommend-config"),
		ConfigOutPath:       strings.TrimSpace(cmd.String("config-out")),
		ApplyConfig:         cmd.Bool("apply-config"),
		Overwrite:           cmd.Bool("overwrite"),
		TargetVCPUs:         cmd.Int("target-vcpus"),
		TargetVCPUsSet:      cmd.IsSet("target-vcpus"),
		TargetMemoryGB:      cmd.Float64("target-memory-gb"),
		TargetMemoryGBSet:   cmd.IsSet("target-memory-gb"),
		TargetDiskGB:        cmd.Float64("target-disk-gb"),
		TargetDiskGBSet:     cmd.IsSet("target-disk-gb"),
		ExpectedWriteQPS:    cmd.Float64("expected-write-qps"),
		ExpectedWriteQPSSet: cmd.IsSet("expected-write-qps"),
		SourceImpact:        strings.TrimSpace(cmd.String("source-impact")),
		SourceImpactSet:     cmd.IsSet("source-impact"),
	}
}

func validateRecommendCLIOptions(opts RecommendCLIOptions, cfgPath string, anonymizeNames bool) error {
	if opts.Overwrite && strings.TrimSpace(opts.ConfigOutPath) == "" {
		return usageErrorf("--overwrite requires --config-out <path>")
	}
	if opts.ApplyConfig && strings.TrimSpace(opts.ConfigOutPath) != "" {
		return usageErrorf("--apply-config and --config-out cannot be used together")
	}
	if opts.ApplyConfig && strings.TrimSpace(cfgPath) == "" {
		return usageErrorf("--apply-config requires --config <path>")
	}
	if opts.ApplyConfig && anonymizeNames {
		return usageErrorf("--apply-config cannot be used with --anonymize-names (anonymized captures contain hashed database/collection names)")
	}
	if !opts.Enabled() {
		if opts.HasOverrides() {
			return usageErrorf("sizing override flags (--target-vcpus, --target-memory-gb, --target-disk-gb, --expected-write-qps, --source-impact) require --recommend-config, --config-out, or --apply-config")
		}
		return nil
	}

	if opts.TargetVCPUsSet || opts.TargetVCPUs != 0 {
		if opts.TargetVCPUs <= 0 || opts.TargetVCPUs > maxTargetVCPUs {
			return usageErrorf("--target-vcpus must be between 1 and %d", maxTargetVCPUs)
		}
	}
	if opts.TargetMemoryGBSet || opts.TargetMemoryGB != 0 {
		if math.IsNaN(opts.TargetMemoryGB) || math.IsInf(opts.TargetMemoryGB, 0) || opts.TargetMemoryGB < minTargetSizeGiB || opts.TargetMemoryGB > maxTargetSizeGiB {
			return usageErrorf("--target-memory-gb must be a finite number between %.2f and %.0f GiB", minTargetSizeGiB, maxTargetSizeGiB)
		}
	}
	if opts.TargetDiskGBSet || opts.TargetDiskGB != 0 {
		if math.IsNaN(opts.TargetDiskGB) || math.IsInf(opts.TargetDiskGB, 0) || opts.TargetDiskGB < minTargetSizeGiB || opts.TargetDiskGB > maxTargetSizeGiB {
			return usageErrorf("--target-disk-gb must be a finite number between %.2f and %.0f GiB", minTargetSizeGiB, maxTargetSizeGiB)
		}
	}
	if opts.ExpectedWriteQPSSet || opts.ExpectedWriteQPS != 0 {
		if math.IsNaN(opts.ExpectedWriteQPS) || math.IsInf(opts.ExpectedWriteQPS, 0) || opts.ExpectedWriteQPS <= 0 || opts.ExpectedWriteQPS > maxExpectedWriteQPS {
			return usageErrorf("--expected-write-qps must be a finite number between 0 and %.0f", maxExpectedWriteQPS)
		}
	}
	if _, err := recommend.ParseSourceImpact(opts.SourceImpact); err != nil {
		return wrapUsageError(err)
	}
	if opts.ConfigOutPath != "" {
		if err := precheckConfigOutPath(opts.ConfigOutPath, opts.Overwrite); err != nil {
			return err
		}
	}
	return nil
}

func precheckConfigOutPath(path string, overwrite bool) error {
	if strings.TrimSpace(path) == "" {
		return nil
	}
	clean := filepath.Clean(strings.TrimSpace(path))
	info, err := os.Stat(clean)
	if err == nil {
		if info.IsDir() {
			return usageErrorf("--config-out %q is a directory", clean)
		}
		if !overwrite {
			return usageErrorf("config output file %q already exists (pass --overwrite to replace it)", clean)
		}
		return nil
	}
	if !os.IsNotExist(err) {
		return usageErrorf("inspect --config-out %q: %w", clean, err)
	}
	return nil
}

type recommendExecutionContext struct {
	Capture                *schema.WorkloadCapture
	SourceCapacity         *recommend.SourceClusterCapacity
	CLIOpts                RecommendCLIOptions
	ConfigPath             string
	ExistingConfig         *config.Config
	ExistingConfigV1       *config.ConfigV1
	SourceURIHint          string
	AllowInsecureTransport bool
	RT                     RuntimeOptions
}

func evaluateRecommendation(ec recommendExecutionContext) (*recommend.Result, error) {
	impact, err := recommend.ParseSourceImpact(ec.CLIOpts.SourceImpact)
	if err != nil {
		return nil, wrapUsageError(err)
	}
	hostDir := "."
	if ec.CLIOpts.ConfigOutPath != "" {
		hostDir = filepath.Dir(ec.CLIOpts.ConfigOutPath)
	} else if ec.ConfigPath != "" {
		hostDir = filepath.Dir(ec.ConfigPath)
	}
	detectFn := ec.RT.DetectHostFunc
	if detectFn == nil {
		detectFn = hostenv.Detect
	}
	detectedHost := detectFn(hostDir)
	ov := hostenv.Overrides{
		VCPUs: ec.CLIOpts.TargetVCPUs,
	}
	if ec.CLIOpts.TargetMemoryGB > 0 {
		ov.MemoryBytes = int64(math.Round(ec.CLIOpts.TargetMemoryGB * float64(int64(1)<<30)))
	}
	if ec.CLIOpts.TargetDiskGB > 0 {
		ov.DiskBytes = int64(math.Round(ec.CLIOpts.TargetDiskGB * float64(int64(1)<<30)))
	}
	effectiveHost := hostenv.ApplyOverrides(detectedHost, ov)

	var expQPS *float64
	if ec.CLIOpts.ExpectedWriteQPS > 0 {
		v := ec.CLIOpts.ExpectedWriteQPS
		expQPS = &v
	}

	var idxFn func(schema.IndexCapture) (bool, string)
	var idFn func(string) bool
	if m, merr := compat.DefaultMatrix(); merr == nil && m != nil {
		idxFn = m.IsSupportedIndex
		idFn = m.IsSupportedIDType
	}

	rec := recommend.Evaluate(ec.Capture, recommend.Options{
		Host:                   effectiveHost,
		SourceCapacity:         ec.SourceCapacity,
		SourceImpact:           impact,
		ExpectedWriteQPS:       expQPS,
		SourceURIHint:          ec.SourceURIHint,
		AllowInsecureTransport: ec.AllowInsecureTransport,
		ExistingConfig:         ec.ExistingConfig,
		ExistingConfigV1:       ec.ExistingConfigV1,
		IndexSupportFn:         idxFn,
		IDTypeSupportedFn:      idFn,
	})
	return rec, nil
}

func persistRecommendedConfig(rec *recommend.Result, opts RecommendCLIOptions, cfgPath string, captureAnonymized bool) error {
	if rec == nil {
		return nil
	}
	if opts.ConfigOutPath != "" {
		cleanOut := filepath.Clean(opts.ConfigOutPath)
		header := recommend.FormatConfigV1CommentHeader(rec)
		if err := recommend.WriteConfigV1File(cleanOut, rec.ConfigV1, header, opts.Overwrite, false); err != nil {
			if strings.Contains(err.Error(), "already exists") {
				return wrapUsageError(err)
			}
			return fmt.Errorf("write --config-out %q: %w", cleanOut, err)
		}
		rec.ConfigOutPath = cleanOut
		rec.ConfigApplied = false
		rec.AppliedChanges = nil
		return nil
	}
	if opts.ApplyConfig {
		if captureAnonymized {
			return usageErrorf("--apply-config cannot be applied from an anonymized capture (contains hashed database/collection names)")
		}
		cleanCfg := filepath.Clean(cfgPath)
		// Inspect on-disk format first without CLI --allow-insecure-transport mutation
		// and without expanding connectionStringFile secrets into memory.
		loaded, rerr := loadAssessConfig(cfgPath, config.LoadOptions{})
		if rerr != nil {
			return usageErrorf("load --config %q for --apply-config: %w", cfgPath, rerr)
		}
		if loaded.v1 != nil {
			mergedV1, diffs, err := recommend.MergeIntoExistingConfigV1(loaded.v1, rec)
			if err != nil {
				return err
			}
			if err := recommend.WriteConfigV1FileWithFormat(cleanCfg, mergedV1, !loaded.isYAML, "", true, true); err != nil {
				return fmt.Errorf("apply config to %q: %w", cleanCfg, err)
			}
			rec.ConfigOutPath = ""
			rec.ConfigApplied = true
			rec.AppliedChanges = diffs
			return nil
		}

		// Legacy unversioned JSON config path (preserved for backwards compatibility).
		merged, diffs, err := recommend.MergeIntoExistingConfig(loaded.legacy, rec)
		if err != nil {
			return err
		}
		if err := recommend.WriteConfigFile(cleanCfg, merged, true, true); err != nil {
			return fmt.Errorf("apply config to %q: %w", cleanCfg, err)
		}
		rec.ConfigOutPath = ""
		rec.ConfigApplied = true
		rec.AppliedChanges = diffs
		return nil
	}
	return nil
}
