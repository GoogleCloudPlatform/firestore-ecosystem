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
	"strings"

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

// Execute runs the v1.0 CLI command tree, writes any error once to stderr,
// and returns the semantic process exit code.
func Execute(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	err := Run(ctx, args, stdout, stderr)
	if err == nil {
		return ExitCodeOK
	}
	if stderr != nil {
		fmt.Fprintf(stderr, "%s: %v\n", programName, err)
	}
	return ExitCode(err)
}

// Run builds and executes the v1.0 CLI command tree for args (excluding argv[0]).
func Run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if ctx == nil {
		ctx = context.Background()
	}
	rootCmd := NewRootCommand(stdout, stderr)
	return rootCmd.Run(ctx, slices.Concat([]string{programName}, args))
}

// NewRootCommand constructs an isolated FireSync v1.0 CLI command tree.
func NewRootCommand(stdout, stderr io.Writer) *ucli.Command {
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
		Commands: []*ucli.Command{
			newSyncCommand(),
			newVerifyCommand(),
			newDLQCommand(),
		},
	}

	configureCommandTree(rootCmd, []string{programName})
	return rootCmd
}

func configureCommandTree(cmd *ucli.Command, path []string) {
	applyCommonCommandConfig(cmd)

	if len(cmd.Commands) > 0 {
		for _, sub := range cmd.Commands {
			configureCommandTree(sub, slices.Concat(path, []string{sub.Name}))
		}
		if cmd.Action == nil {
			cmd.Action = parentCommandAction(path)
		}
		cmd.Commands = append(cmd.Commands, newHelpCommand(cmd, path))
		return
	}

	cmd.ArgValidator = rejectPositionalArgs
	if cmd.Action == nil {
		cmd.Action = unimplementedAction
	}
}

func applyCommonCommandConfig(cmd *ucli.Command) {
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
	// a single diagnostic line to stderr.
	cmd.OnUsageError = func(_ context.Context, _ *ucli.Command, err error, _ bool) error {
		return wrapUsageError(err)
	}
}

func parentCommandAction(parentPath []string) ucli.ActionFunc {
	path := slices.Clone(parentPath)
	return func(_ context.Context, cmd *ucli.Command) error {
		if cmd.Args().Len() > 0 {
			return usageErrorf("unknown command %q for %q", cmd.Args().First(), strings.Join(path, " "))
		}
		return renderHelp(cmd.Root().Writer, cmd.Root().ErrWriter, path)
	}
}

func newHelpCommand(parent *ucli.Command, parentPath []string) *ucli.Command {
	basePath := slices.Clone(parentPath)
	helpCmd := &ucli.Command{
		Name:      "help",
		Usage:     "Show help for a command",
		ArgsUsage: "[command...]",
		UsageText: fmt.Sprintf("%s help [command...]", strings.Join(basePath, " ")),
		Action: func(_ context.Context, cmd *ucli.Command) error {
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
	applyCommonCommandConfig(helpCmd)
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
	return fmt.Errorf("%q is %w", cmd.FullName(), ErrNotImplemented)
}
