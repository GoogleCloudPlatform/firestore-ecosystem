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
	"fmt"
	"io"
	"strings"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/output"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/tools/verify"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	ucli "github.com/urfave/cli/v3"
)

const flagConfig = "config"

func newVerifyCommand() *ucli.Command {
	return &ucli.Command{
		Name:  "verify",
		Usage: "Verify data and index parity between source and target",
		Commands: []*ucli.Command{
			{
				Name:  "start",
				Usage: "Start offline parity verification",
				Flags: []ucli.Flag{
					&ucli.StringFlag{
						Name:    flagConfig,
						Aliases: []string{"c"},
						Value:   config.DefaultSyncConfigPath,
						Usage:   "Path to configuration file",
					},
				},
				Action: runVerifyStart,
			},
			{
				Name:  "stop",
				Usage: "Gracefully stop running parity verification",
			},
			{
				Name:  "status",
				Usage: "Show parity verification status",
			},
		},
	}
}

func runVerifyStart(ctx context.Context, cmd *ucli.Command) error {
	cfgPath := cmd.String(flagConfig)
	if strings.TrimSpace(cfgPath) == "" {
		return usageErrorf("invalid --%s: path must not be empty or whitespace-only", flagConfig)
	}
	cfg, err := config.LoadSync(cfgPath)
	if err != nil {
		return fmt.Errorf("failed to load configuration: %w", err)
	}

	jsonMode := cmd.Bool("json")
	log := logger.New()
	if jsonMode {
		log.SetOutput(io.Discard)
	} else {
		log.SetOutput(cmd.Root().Writer)
	}

	v := verify.New(cfg.Sync, verify.OptionsFromConfig(cfg.Sync), log)
	summary, err := v.Run(ctx)
	if err != nil {
		return err
	}
	if summary.Status != verify.StatusMatch {
		return fmt.Errorf("verification completed with status %s (missing_in_target=%d, extra_in_target=%d)",
			summary.Status, summary.TotalMissingInTarget, summary.TotalExtraInTarget)
	}
	if jsonMode {
		w := output.NewWriter(output.Config{
			JSON:        true,
			Out:         cmd.Root().Writer,
			Err:         cmd.Root().ErrWriter,
			ErrorPrefix: programName,
		})
		return w.Render(output.Result{
			Command: "verify start",
			Data:    summary,
		})
	}
	return nil
}
