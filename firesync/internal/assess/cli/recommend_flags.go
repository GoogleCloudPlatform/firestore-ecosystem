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
)

const (
	maxExpectedWriteQPS = 1e9
)

// RecommendCLIOptions holds parsed CLI flags for opt-in migration configuration
// recommendations shared across `firesync assess start` and `firesync assess status`.
type RecommendCLIOptions struct {
	RecommendConfig     bool
	AssessMigrationVM   bool
	ConfigOutPath       string
	Overwrite           bool
	ExpectedWriteQPS    float64
	ExpectedWriteQPSSet bool
	SourceImpact        string
	SourceImpactSet     bool
}

// Enabled reports whether config recommendation mode is active (explicitly via
// --recommend-config or implied by --config-out / --assess-migration-vm).
func (o RecommendCLIOptions) Enabled() bool {
	return o.RecommendConfig || o.AssessMigrationVM || strings.TrimSpace(o.ConfigOutPath) != ""
}

// HasOverrides reports whether any workload sizing override or local VM assessment was explicitly set.
func (o RecommendCLIOptions) HasOverrides() bool {
	return o.AssessMigrationVM || o.ExpectedWriteQPSSet || o.SourceImpactSet ||
		o.ExpectedWriteQPS != 0 || (o.SourceImpact != "" && !strings.EqualFold(strings.TrimSpace(o.SourceImpact), string(recommend.SourceImpactBalanced)))
}

func recommendFlags() []ucli.Flag {
	return []ucli.Flag{
		&ucli.BoolFlag{
			Name:  "recommend-config",
			Local: true,
			Usage: "OPT-IN: recommend a migration host size to provision and FireSync config defaults sized to the MongoDB workload and source headroom (defaults --duration to 0s on start unless --duration is explicitly set)",
		},
		&ucli.BoolFlag{
			Name:  "assess-migration-vm",
			Local: true,
			Usage: "OPT-IN: inspect the current running VM (vCPUs, RAM, disk, NOFILE) and tune the recommended migration config to this host instead of the recommended host to provision (implies --recommend-config)",
		},
		&ucli.StringFlag{
			Name:  "config-out",
			Local: true,
			Usage: "Write a 0600 placeholder JSON file containing recommended sizing parameters and a shared source_connection placeholder (implies --recommend-config)",
		},
		&ucli.BoolFlag{
			Name:  "overwrite",
			Local: true,
			Usage: "Allow --config-out to replace an existing file (requires --config-out)",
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
		AssessMigrationVM:   cmd.Bool("assess-migration-vm"),
		ConfigOutPath:       strings.TrimSpace(cmd.String("config-out")),
		Overwrite:           cmd.Bool("overwrite"),
		ExpectedWriteQPS:    cmd.Float64("expected-write-qps"),
		ExpectedWriteQPSSet: cmd.IsSet("expected-write-qps"),
		SourceImpact:        strings.TrimSpace(cmd.String("source-impact")),
		SourceImpactSet:     cmd.IsSet("source-impact"),
	}
}

func validateRecommendCLIOptions(opts RecommendCLIOptions) error {
	if opts.Overwrite && strings.TrimSpace(opts.ConfigOutPath) == "" {
		return usageErrorf("--overwrite requires --config-out <path>")
	}
	if !opts.Enabled() {
		if opts.HasOverrides() {
			return usageErrorf("sizing override flags (--expected-write-qps, --source-impact) require --recommend-config, --assess-migration-vm, or --config-out")
		}
		return nil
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
	ConfigKind             string
	SourceURIHint          string
	AllowInsecureTransport bool
	RT                     RuntimeOptions
}

func evaluateRecommendation(ec recommendExecutionContext) (*recommend.Result, error) {
	impact, err := recommend.ParseSourceImpact(ec.CLIOpts.SourceImpact)
	if err != nil {
		return nil, wrapUsageError(err)
	}
	var effectiveHost hostenv.HostProfile
	if ec.CLIOpts.AssessMigrationVM {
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
		effectiveHost = detectFn(hostDir)
	}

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
		AssessMigrationVM:      ec.CLIOpts.AssessMigrationVM,
		Host:                   effectiveHost,
		SourceCapacity:         ec.SourceCapacity,
		SourceImpact:           impact,
		ExpectedWriteQPS:       expQPS,
		SourceURIHint:          ec.SourceURIHint,
		AllowInsecureTransport: ec.AllowInsecureTransport,
		IndexSupportFn:         idxFn,
		IDTypeSupportedFn:      idFn,
	})
	return rec, nil
}

func persistRecommendedConfig(rec *recommend.Result, opts RecommendCLIOptions) error {
	trimmedOut := strings.TrimSpace(opts.ConfigOutPath)
	if rec == nil || trimmedOut == "" {
		return nil
	}
	cleanOut := filepath.Clean(trimmedOut)
	if err := recommend.WritePlaceholderConfigFile(cleanOut, rec, opts.Overwrite); err != nil {
		if strings.Contains(err.Error(), "already exists") {
			return wrapUsageError(err)
		}
		return fmt.Errorf("write --config-out %q: %w", cleanOut, err)
	}
	rec.ConfigOutPath = cleanOut
	return nil
}
