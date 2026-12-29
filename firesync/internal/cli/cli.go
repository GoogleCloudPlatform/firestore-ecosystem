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
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/output"
	ucli "github.com/urfave/cli/v3"
)

const (
	programName = "firesync"

	// ExitCodeOK indicates successful execution or help output.
	ExitCodeOK = 0
	// ExitCodeRuntime indicates a runtime or unimplemented command error.
	ExitCodeRuntime = 1
	// ExitCodeUsage indicates a CLI usage error such as an unknown command, flag, or argument.
	ExitCodeUsage = 2
)

// ErrNotImplemented is returned by stubbed v1.0 leaf subcommands.
var ErrNotImplemented = errors.New("not implemented")

// UsageError marks CLI usage errors so ExitCode maps them deterministically to ExitCodeUsage.
type UsageError struct {
	Err error
}

// Error returns the underlying usage error message.
func (e *UsageError) Error() string {
	if e == nil || e.Err == nil {
		return "invalid usage"
	}
	return e.Err.Error()
}

// Unwrap returns the wrapped usage error.
func (e *UsageError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// ExitCode implements urfave/cli/v3's exit-coder interface.
func (e *UsageError) ExitCode() int {
	return ExitCodeUsage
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

func usageErrorf(format string, args ...any) error {
	return &UsageError{Err: fmt.Errorf(format, args...)}
}

// ExitCode maps an execution error to its process exit status code.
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

type runState struct {
	command  string
	jsonMode bool
}

func (s *runState) record(cmd *ucli.Command) {
	if s == nil || cmd == nil {
		return
	}
	s.command = commandName(cmd)
	s.jsonMode = cmd.Bool("json")
}

func commandName(cmd *ucli.Command) string {
	if cmd == nil {
		return programName
	}
	full := cmd.FullName()
	if full == "" || full == programName {
		return programName
	}
	return strings.TrimPrefix(full, programName+" ")
}

// wantsJSON checks raw arguments for --json when CLI parsing fails early.
// Normal runs use the built-in --json flag, but flag parsing stops at an
// unknown flag or command (e.g. "firesync foo --json"), so this fallback lets
// usage errors still return JSON.
//
// Caveat: this raw token scan up to "--" does not know which flags take values
// and does not mirror StopOnNthArg, so passing "--json" as a flag value (for
// example "--config --json") or trailing "--json=false" after an unexpected
// positional argument can mismatch strict flag parsing. Follow-up PRs that add
// value-taking CLI flags (such as --config or --filter) should make this check
// flag-aware.
func wantsJSON(args []string) (bool, bool) {
	var jsonMode, seen bool
	for _, arg := range args {
		if arg == "--" {
			break
		}
		switch {
		case arg == "--json" || arg == "-json":
			jsonMode = true
			seen = true
		case strings.HasPrefix(arg, "--json=") || strings.HasPrefix(arg, "-json="):
			val := strings.SplitN(arg, "=", 2)[1]
			if parsed, err := strconv.ParseBool(val); err == nil {
				jsonMode = parsed
				seen = true
			}
		}
	}
	return jsonMode, seen
}

// annotateCLIError wraps unannotated *UsageError and ErrNotImplemented errors in
// *output.CommandError with canonical error codes (CodeInvalidUsage,
// CodeNotImplemented), leaving existing *output.CommandError and other errors
// unchanged.
func annotateCLIError(err error) error {
	if err == nil {
		return nil
	}
	var ce *output.CommandError
	if errors.As(err, &ce) {
		return err
	}
	var ue *UsageError
	if errors.As(err, &ue) {
		return &output.CommandError{
			Code: output.CodeInvalidUsage,
			Err:  err,
		}
	}
	if errors.Is(err, ErrNotImplemented) {
		return &output.CommandError{
			Code: output.CodeNotImplemented,
			Err:  err,
		}
	}
	return err
}

// Execute runs the v1.0 CLI command tree, writes any un-emitted error once in
// either JSON or human mode, and returns the semantic process exit code.
func Execute(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	state := &runState{command: programName}
	err := runWithState(ctx, args, stdout, stderr, state)
	if err == nil {
		return ExitCodeOK
	}
	if !output.IsEmitted(err) {
		jsonMode := state.jsonMode
		var ue *UsageError
		if errors.As(err, &ue) {
			if wants, seen := wantsJSON(args); seen {
				jsonMode = wants
			}
		}
		cmdName := state.command
		if cmdName == "" {
			cmdName = programName
		}
		w := output.NewWriter(output.Config{
			JSON:        jsonMode,
			Out:         stdout,
			Err:         stderr,
			ErrorPrefix: programName,
		})
		_ = w.EmitError(cmdName, annotateCLIError(err))
	}
	return ExitCode(err)
}

// Run builds and executes the v1.0 CLI command tree for args (excluding argv[0]).
func Run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	return runWithState(ctx, args, stdout, stderr, nil)
}

func runWithState(ctx context.Context, args []string, stdout, stderr io.Writer, state *runState) error {
	if ctx == nil {
		ctx = context.Background()
	}
	rootCmd := newRootCommand(stdout, stderr, state)
	return rootCmd.Run(ctx, slices.Concat([]string{programName}, args))
}

// NewRootCommand constructs an isolated FireSync v1.0 CLI command tree.
func NewRootCommand(stdout, stderr io.Writer) *ucli.Command {
	return newRootCommand(stdout, stderr, nil)
}

func newRootCommand(stdout, stderr io.Writer, state *runState) *ucli.Command {
	if stdout == nil {
		stdout = io.Discard
	}
	if stderr == nil {
		stderr = io.Discard
	}

	rootCmd := &ucli.Command{
		Name:      programName,
		Usage:     "Migrate data from MongoDB to Cloud Firestore with MongoDB compatibility",
		Writer:    stdout,
		ErrWriter: stderr,
		// Allocate a fresh flag instance per command tree so parallel runs do not
		// share mutable FlagBase parse state under -race.
		Flags: []ucli.Flag{
			&ucli.BoolFlag{
				Name:        "json",
				Usage:       "Emit machine-readable JSON output",
				HideDefault: true,
			},
		},
		Commands: []*ucli.Command{
			newSyncCommand(),
			newVerifyCommand(),
			newDLQCommand(),
		},
	}

	configureCommandTree(rootCmd, []string{programName}, state)
	return rootCmd
}

func configureCommandTree(cmd *ucli.Command, path []string, state *runState) {
	applyCommonCommandConfig(cmd, state)

	if len(cmd.Commands) > 0 {
		for _, sub := range cmd.Commands {
			configureCommandTree(sub, slices.Concat(path, []string{sub.Name}), state)
		}
		if cmd.Action == nil {
			cmd.Action = parentCommandAction(path, state)
		}
		cmd.Commands = append(cmd.Commands, newHelpCommand(cmd, path, state))
		return
	}

	cmd.ArgValidator = func(ctx context.Context, c *ucli.Command) error {
		state.record(c)
		return rejectPositionalArgs(ctx, c)
	}
	cmd.Action = func(ctx context.Context, c *ucli.Command) error {
		state.record(c)
		return unimplementedAction(ctx, c)
	}
}

func applyCommonCommandConfig(cmd *ucli.Command, state *runState) {
	stopAfterFirstArg := 1

	cmd.HideVersion = true
	cmd.HideHelpCommand = true
	// Stop flag parsing at the first positional token so trailing flags like
	// "firesync foo --help" or "firesync help sync --help" fail as usage errors.
	cmd.StopOnNthArg = &stopAfterFirstArg
	// Override ExitErrHandler so urfave/cli/v3 never calls os.Exit directly on
	// *UsageError during tests or embedded execution.
	cmd.ExitErrHandler = func(context.Context, *ucli.Command, error) {}
	// Suppress urfave/cli/v3's default "Incorrect Usage:" dump so Execute prints
	// a single diagnostic line (or JSON envelope) once.
	cmd.OnUsageError = func(_ context.Context, c *ucli.Command, err error, _ bool) error {
		if c == nil {
			c = cmd
		}
		state.record(c)
		return wrapUsageError(err)
	}
}

func parentCommandAction(parentPath []string, state *runState) ucli.ActionFunc {
	path := slices.Clone(parentPath)
	return func(_ context.Context, cmd *ucli.Command) error {
		state.record(cmd)
		if cmd.Args().Len() > 0 {
			return usageErrorf("unknown command %q for %q", cmd.Args().First(), strings.Join(path, " "))
		}
		return renderHelp(cmd.Root().Writer, cmd.Root().ErrWriter, path)
	}
}

func newHelpCommand(parent *ucli.Command, parentPath []string, state *runState) *ucli.Command {
	basePath := slices.Clone(parentPath)
	helpCmd := &ucli.Command{
		Name:      "help",
		Usage:     "Show help for a command",
		ArgsUsage: "[command...]",
		UsageText: fmt.Sprintf("%s help [command...]", strings.Join(basePath, " ")),
		Action: func(_ context.Context, cmd *ucli.Command) error {
			state.record(cmd)
			target := parent
			curPath := slices.Clone(basePath)
			for _, name := range cmd.Args().Slice() {
				sub := target.Command(name)
				if sub == nil || sub.Hidden {
					return usageErrorf("unknown help topic %q for %q", name, strings.Join(curPath, " "))
				}
				target = sub
				curPath = slices.Concat(curPath, []string{sub.Name})
			}
			return renderHelp(cmd.Root().Writer, cmd.Root().ErrWriter, curPath)
		},
	}
	applyCommonCommandConfig(helpCmd, state)
	return helpCmd
}

func renderHelp(stdout, stderr io.Writer, path []string) error {
	// Delegate to a fresh root command with "--help" so help output matches
	// "<cmd> --help" byte-for-byte with FullName() populated across all levels.
	// A fresh background context avoids urfave/cli's internal commandContextKey
	// in the active Action context re-parenting the new root command.
	return NewRootCommand(stdout, stderr).Run(context.Background(), slices.Concat(path, []string{"--help"}))
}

func rejectPositionalArgs(_ context.Context, cmd *ucli.Command) error {
	if cmd.Args().Len() > 0 {
		return usageErrorf("unexpected positional arguments: %q", cmd.Args().Slice())
	}
	return nil
}

func unimplementedAction(_ context.Context, cmd *ucli.Command) error {
	return &output.CommandError{
		Code: output.CodeNotImplemented,
		Err:  fmt.Errorf("%q is %w", cmd.FullName(), ErrNotImplemented),
	}
}
