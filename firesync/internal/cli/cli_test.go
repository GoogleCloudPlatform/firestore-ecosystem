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

package cli_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/cli"
)

func executeCLI(t *testing.T, args ...string) (int, string, string) {
	t.Helper()
	var stdout, stderr bytes.Buffer
	code := cli.Execute(t.Context(), args, &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

func assertSingleLineStderr(t *testing.T, stderr string, wantSubstrings ...string) {
	t.Helper()
	trimmed := strings.TrimSuffix(stderr, "\n")
	if trimmed == "" || strings.Contains(trimmed, "\n") {
		t.Fatalf("stderr = %q, want a single non-empty diagnostic line", stderr)
	}
	for _, want := range wantSubstrings {
		if !strings.Contains(trimmed, want) {
			t.Errorf("stderr = %q, want substring %q", stderr, want)
		}
	}
}

func extractHelpCommands(t *testing.T, helpOut string) []string {
	t.Helper()
	const header = "COMMANDS:\n"
	idx := strings.Index(helpOut, header)
	if idx == -1 {
		t.Fatalf("help output missing COMMANDS section:\n%s", helpOut)
	}
	var commands []string
	for line := range strings.SplitSeq(helpOut[idx+len(header):], "\n") {
		if strings.TrimSpace(line) == "" {
			break
		}
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		commands = append(commands, strings.TrimSuffix(fields[0], ","))
	}
	return commands
}

func TestParentCommands_HelpAndBareInvocation_ExitZeroAndMatchHelpFlag(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name            string
		cmdArgs         []string
		wantSubcommands []string
		altInvocations  [][]string
	}{
		{
			name:            "root",
			cmdArgs:         nil,
			wantSubcommands: []string{"sync", "verify", "dlq", "help"},
			altInvocations: [][]string{
				{},
				{"-h"},
				{"--"},
				{"help"},
				{"help", "--"},
			},
		},
		{
			name:            "sync",
			cmdArgs:         []string{"sync"},
			wantSubcommands: []string{"start", "stop", "status", "reset"},
			altInvocations: [][]string{
				{"sync"},
				{"sync", "-h"},
				{"sync", "--"},
				{"help", "sync"},
				{"sync", "help"},
			},
		},
		{
			name:            "verify",
			cmdArgs:         []string{"verify"},
			wantSubcommands: []string{"start", "stop", "status"},
			altInvocations: [][]string{
				{"verify"},
				{"verify", "-h"},
				{"verify", "--"},
				{"help", "verify"},
				{"verify", "help"},
			},
		},
		{
			name:            "dlq",
			cmdArgs:         []string{"dlq"},
			wantSubcommands: []string{"status", "inspect", "retry"},
			altInvocations: [][]string{
				{"dlq"},
				{"dlq", "-h"},
				{"dlq", "--"},
				{"help", "dlq"},
				{"dlq", "help"},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			helpArgs := slices.Concat(tc.cmdArgs, []string{"--help"})
			code, canonicalOut, canonicalErr := executeCLI(t, helpArgs...)
			if code != cli.ExitCodeOK {
				t.Fatalf("Execute(%q) exit code = %d, want %d; stderr = %q", helpArgs, code, cli.ExitCodeOK, canonicalErr)
			}
			if canonicalErr != "" {
				t.Fatalf("Execute(%q) stderr = %q, want empty", helpArgs, canonicalErr)
			}
			gotCommands := extractHelpCommands(t, canonicalOut)
			if !slices.Equal(gotCommands, tc.wantSubcommands) {
				t.Errorf("Execute(%q) COMMANDS = %v, want %v\nfull output:\n%s", helpArgs, gotCommands, tc.wantSubcommands, canonicalOut)
			}

			for _, args := range tc.altInvocations {
				gotCode, gotOut, gotErr := executeCLI(t, args...)
				if gotCode != cli.ExitCodeOK {
					t.Errorf("Execute(%q) exit code = %d, want %d; stderr = %q", args, gotCode, cli.ExitCodeOK, gotErr)
				}
				if gotErr != "" {
					t.Errorf("Execute(%q) stderr = %q, want empty", args, gotErr)
				}
				if gotOut != canonicalOut {
					t.Errorf("Execute(%q) stdout differs from %q:\ngot:\n%s\nwant:\n%s", args, helpArgs, gotOut, canonicalOut)
				}
			}
		})
	}
}

func TestLeafCommands_HelpVariants_ExitZeroAndMatchHelpFlag(t *testing.T) {
	t.Parallel()

	cases := []struct {
		group string
		leaf  string
	}{
		{group: "sync", leaf: "start"},
		{group: "sync", leaf: "stop"},
		{group: "sync", leaf: "status"},
		{group: "sync", leaf: "reset"},
		{group: "verify", leaf: "start"},
		{group: "verify", leaf: "stop"},
		{group: "verify", leaf: "status"},
		{group: "dlq", leaf: "status"},
		{group: "dlq", leaf: "inspect"},
		{group: "dlq", leaf: "retry"},
	}

	for _, tc := range cases {
		t.Run(tc.group+"_"+tc.leaf, func(t *testing.T) {
			t.Parallel()

			fullName := "firesync " + tc.group + " " + tc.leaf
			code, canonicalOut, canonicalErr := executeCLI(t, tc.group, tc.leaf, "--help")
			if code != cli.ExitCodeOK {
				t.Fatalf("Execute(%q, %q, --help) exit code = %d, want %d; stderr = %q", tc.group, tc.leaf, code, cli.ExitCodeOK, canonicalErr)
			}
			if canonicalErr != "" {
				t.Fatalf("Execute(%q, %q, --help) stderr = %q, want empty", tc.group, tc.leaf, canonicalErr)
			}
			if !strings.Contains(canonicalOut, fullName) {
				t.Fatalf("stdout missing full command name %q:\n%s", fullName, canonicalOut)
			}

			altInvocations := [][]string{
				{tc.group, tc.leaf, "-h"},
				{"help", tc.group, tc.leaf},
				{tc.group, "help", tc.leaf},
			}
			for _, args := range altInvocations {
				gotCode, gotOut, gotErr := executeCLI(t, args...)
				if gotCode != cli.ExitCodeOK {
					t.Errorf("Execute(%q) exit code = %d, want %d; stderr = %q", args, gotCode, cli.ExitCodeOK, gotErr)
				}
				if gotErr != "" {
					t.Errorf("Execute(%q) stderr = %q, want empty", args, gotErr)
				}
				if gotOut != canonicalOut {
					t.Errorf("Execute(%q) stdout differs from --help:\ngot:\n%s\nwant:\n%s", args, gotOut, canonicalOut)
				}
			}
		})
	}
}

func TestHelpSubcommand_FlagsAndHelpTopic_ExitZeroWithoutRecursion(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		canonical []string
		variants  [][]string
		wantName  string
	}{
		{
			name:      "root_help",
			canonical: []string{"help", "--help"},
			variants: [][]string{
				{"help", "-h"},
				{"help", "help"},
			},
			wantName: "firesync help",
		},
		{
			name:      "sync_help",
			canonical: []string{"sync", "help", "--help"},
			variants: [][]string{
				{"sync", "help", "-h"},
				{"sync", "help", "help"},
				{"help", "sync", "help"},
			},
			wantName: "firesync sync help",
		},
		{
			name:      "verify_help",
			canonical: []string{"verify", "help", "--help"},
			variants: [][]string{
				{"verify", "help", "-h"},
				{"verify", "help", "help"},
				{"help", "verify", "help"},
			},
			wantName: "firesync verify help",
		},
		{
			name:      "dlq_help",
			canonical: []string{"dlq", "help", "--help"},
			variants: [][]string{
				{"dlq", "help", "-h"},
				{"dlq", "help", "help"},
				{"help", "dlq", "help"},
			},
			wantName: "firesync dlq help",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			code, canonicalOut, canonicalErr := executeCLI(t, tc.canonical...)
			if code != cli.ExitCodeOK {
				t.Fatalf("Execute(%q) exit code = %d, want %d; stderr = %q", tc.canonical, code, cli.ExitCodeOK, canonicalErr)
			}
			if canonicalErr != "" {
				t.Fatalf("Execute(%q) stderr = %q, want empty", tc.canonical, canonicalErr)
			}
			if !strings.Contains(canonicalOut, tc.wantName) {
				t.Fatalf("Execute(%q) stdout missing %q:\n%s", tc.canonical, tc.wantName, canonicalOut)
			}

			for _, args := range tc.variants {
				gotCode, gotOut, gotErr := executeCLI(t, args...)
				if gotCode != cli.ExitCodeOK {
					t.Errorf("Execute(%q) exit code = %d, want %d; stderr = %q", args, gotCode, cli.ExitCodeOK, gotErr)
				}
				if gotErr != "" {
					t.Errorf("Execute(%q) stderr = %q, want empty", args, gotErr)
				}
				if gotOut != canonicalOut {
					t.Errorf("Execute(%q) stdout differs from %q:\ngot:\n%s\nwant:\n%s", args, tc.canonical, gotOut, canonicalOut)
				}
			}
		})
	}
}

func TestAllCommands_ExposeOnlyHelpFlagAndRejectVersionFlags(t *testing.T) {
	t.Parallel()

	commandPaths := [][]string{
		nil,
		{"sync"},
		{"sync", "start"},
		{"sync", "stop"},
		{"sync", "status"},
		{"sync", "reset"},
		{"verify"},
		{"verify", "stop"},
		{"verify", "status"},
		{"dlq"},
		{"dlq", "status"},
		{"dlq", "inspect"},
		{"dlq", "retry"},
	}

	for _, cmdPath := range commandPaths {
		name := "root"
		if len(cmdPath) > 0 {
			name = strings.Join(cmdPath, "_")
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			helpArgs := slices.Concat(cmdPath, []string{"--help"})
			code, out, errOut := executeCLI(t, helpArgs...)
			if code != cli.ExitCodeOK {
				t.Fatalf("Execute(%q) exit code = %d, want %d; stderr = %q", helpArgs, code, cli.ExitCodeOK, errOut)
			}
			if errOut != "" {
				t.Fatalf("Execute(%q) stderr = %q, want empty", helpArgs, errOut)
			}

			// Verify only "--help, -h" appears in the options section and version is absent.
			optionsIdx := strings.Index(out, "OPTIONS:\n")
			if optionsIdx == -1 {
				t.Fatalf("Execute(%q) help output missing OPTIONS section:\n%s", helpArgs, out)
			}
			optionsBody := strings.TrimSpace(out[optionsIdx+len("OPTIONS:\n"):])
			if !strings.HasPrefix(optionsBody, "--help, -h") || strings.Contains(optionsBody, "\n") {
				t.Fatalf("Execute(%q) options section = %q, want single line with --help, -h only", helpArgs, optionsBody)
			}

			for _, versionFlag := range []string{"-v", "--version"} {
				vArgs := slices.Concat(cmdPath, []string{versionFlag})
				vCode, vOut, vErr := executeCLI(t, vArgs...)
				if vCode != cli.ExitCodeUsage {
					t.Errorf("Execute(%q) exit code = %d, want %d", vArgs, vCode, cli.ExitCodeUsage)
				}
				if vOut != "" {
					t.Errorf("Execute(%q) stdout = %q, want empty", vArgs, vOut)
				}
				assertSingleLineStderr(t, vErr, "firesync:")
			}
		})
	}
}

func TestLeafCommands_ReturnErrNotImplementedAndExitRuntime(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name     string
		args     []string
		fullName string
	}{
		{name: "sync_start", args: []string{"sync", "start"}, fullName: "firesync sync start"},
		{name: "sync_start_double_dash", args: []string{"sync", "start", "--"}, fullName: "firesync sync start"},
		{name: "sync_stop", args: []string{"sync", "stop"}, fullName: "firesync sync stop"},
		{name: "sync_status", args: []string{"sync", "status"}, fullName: "firesync sync status"},
		{name: "sync_reset", args: []string{"sync", "reset"}, fullName: "firesync sync reset"},
		{name: "verify_stop", args: []string{"verify", "stop"}, fullName: "firesync verify stop"},
		{name: "verify_status", args: []string{"verify", "status"}, fullName: "firesync verify status"},
		{name: "dlq_status", args: []string{"dlq", "status"}, fullName: "firesync dlq status"},
		{name: "dlq_inspect", args: []string{"dlq", "inspect"}, fullName: "firesync dlq inspect"},
		{name: "dlq_retry", args: []string{"dlq", "retry"}, fullName: "firesync dlq retry"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var runOut, runErr bytes.Buffer
			err := cli.Run(t.Context(), tc.args, &runOut, &runErr)
			if !errors.Is(err, cli.ErrNotImplemented) {
				t.Fatalf("Run(%q) err = %v, want errors.Is(_, cli.ErrNotImplemented)", tc.args, err)
			}
			if gotExit := cli.ExitCode(err); gotExit != cli.ExitCodeRuntime {
				t.Fatalf("ExitCode(%v) = %d, want %d", err, gotExit, cli.ExitCodeRuntime)
			}

			code, stdout, stderr := executeCLI(t, tc.args...)
			if code != cli.ExitCodeRuntime {
				t.Errorf("Execute(%q) exit code = %d, want %d", tc.args, code, cli.ExitCodeRuntime)
			}
			if stdout != "" {
				t.Errorf("Execute(%q) stdout = %q, want empty", tc.args, stdout)
			}
			assertSingleLineStderr(t, stderr, tc.fullName, cli.ErrNotImplemented.Error())
		})
	}
}

func TestUnknownCommands_ExitUsageWithSingleDiagnosticLine(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name        string
		args        []string
		wantSubstrs []string
	}{
		{name: "root_foo", args: []string{"foo"}, wantSubstrs: []string{"unknown command", `"foo"`, `"firesync"`}},
		{name: "root_init", args: []string{"init"}, wantSubstrs: []string{"unknown command", `"init"`, `"firesync"`}},
		{name: "root_assess", args: []string{"assess"}, wantSubstrs: []string{"unknown command", `"assess"`, `"firesync"`}},
		{name: "root_foo_trailing_help", args: []string{"foo", "--help"}, wantSubstrs: []string{"unknown command", `"foo"`, `"firesync"`}},
		{name: "sync_foo", args: []string{"sync", "foo"}, wantSubstrs: []string{"unknown command", `"foo"`, `"firesync sync"`}},
		{name: "sync_foo_trailing_help", args: []string{"sync", "foo", "--help"}, wantSubstrs: []string{"unknown command", `"foo"`, `"firesync sync"`}},
		{name: "verify_foo", args: []string{"verify", "foo"}, wantSubstrs: []string{"unknown command", `"foo"`, `"firesync verify"`}},
		{name: "dlq_foo", args: []string{"dlq", "foo"}, wantSubstrs: []string{"unknown command", `"foo"`, `"firesync dlq"`}},
		{name: "sync_double_dash_help", args: []string{"sync", "--", "--help"}, wantSubstrs: []string{"unknown command", `"--help"`, `"firesync sync"`}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			code, stdout, stderr := executeCLI(t, tc.args...)
			if code != cli.ExitCodeUsage {
				t.Errorf("Execute(%q) exit code = %d, want %d", tc.args, code, cli.ExitCodeUsage)
			}
			if stdout != "" {
				t.Errorf("Execute(%q) stdout = %q, want empty", tc.args, stdout)
			}
			assertSingleLineStderr(t, stderr, tc.wantSubstrs...)
		})
	}
}

func TestUnknownAndLegacyFlags_ExitUsageWithSingleDiagnosticLine(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		args []string
	}{
		{name: "legacy_mode", args: []string{"-mode=backfill-only"}},
		{name: "root_config", args: []string{"--config", "firesync.yaml"}},
		{name: "root_json", args: []string{"--json"}},
		{name: "sync_unknown", args: []string{"sync", "--unknown"}},
		{name: "sync_start_stage", args: []string{"sync", "start", "--stage", "backfill"}},
		{name: "sync_start_detach", args: []string{"sync", "start", "--detach"}},
		{name: "sync_start_unknown", args: []string{"sync", "start", "--unknown"}},
		{name: "verify_start_detach", args: []string{"verify", "start", "--detach"}},
		{name: "dlq_status_json", args: []string{"dlq", "status", "--json"}},
		{name: "help_unknown", args: []string{"help", "--unknown"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			code, stdout, stderr := executeCLI(t, tc.args...)
			if code != cli.ExitCodeUsage {
				t.Errorf("Execute(%q) exit code = %d, want %d", tc.args, code, cli.ExitCodeUsage)
			}
			if stdout != "" {
				t.Errorf("Execute(%q) stdout = %q, want empty", tc.args, stdout)
			}
			if strings.Contains(stderr, "Incorrect Usage:") {
				t.Errorf("Execute(%q) stderr leaked urfave default banner: %q", tc.args, stderr)
			}
			assertSingleLineStderr(t, stderr, "firesync:")
		})
	}
}

func TestLeafPositionalArguments_ExitUsageWithoutRenderingHelp(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		args []string
	}{
		{name: "sync_start_extra", args: []string{"sync", "start", "extra"}},
		{name: "verify_stop_two_args", args: []string{"verify", "stop", "a", "b"}},
		{name: "dlq_retry_after_double_dash", args: []string{"dlq", "retry", "--", "extra"}},
		{name: "sync_start_extra_then_help", args: []string{"sync", "start", "extra", "--help"}},
		{name: "sync_start_double_dash_then_help", args: []string{"sync", "start", "--", "--help"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			code, stdout, stderr := executeCLI(t, tc.args...)
			if code != cli.ExitCodeUsage {
				t.Errorf("Execute(%q) exit code = %d, want %d", tc.args, code, cli.ExitCodeUsage)
			}
			if stdout != "" {
				t.Errorf("Execute(%q) stdout = %q, want empty", tc.args, stdout)
			}
			assertSingleLineStderr(t, stderr, "unexpected positional arguments")
		})
	}
}

func TestInvalidHelpTopics_ExitUsageWithParentPath(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name       string
		args       []string
		wantTopic  string
		wantParent string
	}{
		{name: "help_foo", args: []string{"help", "foo"}, wantTopic: `"foo"`, wantParent: `"firesync"`},
		{name: "help_sync_foo", args: []string{"help", "sync", "foo"}, wantTopic: `"foo"`, wantParent: `"firesync sync"`},
		{name: "help_sync_help_flag", args: []string{"help", "sync", "--help"}, wantTopic: `"--help"`, wantParent: `"firesync sync"`},
		{name: "help_sync_start_extra", args: []string{"help", "sync", "start", "extra"}, wantTopic: `"extra"`, wantParent: `"firesync sync start"`},
		{name: "sync_help_foo", args: []string{"sync", "help", "foo"}, wantTopic: `"foo"`, wantParent: `"firesync sync"`},
		{name: "sync_help_start_extra", args: []string{"sync", "help", "start", "extra"}, wantTopic: `"extra"`, wantParent: `"firesync sync start"`},
		{name: "help_help_extra", args: []string{"help", "help", "extra"}, wantTopic: `"extra"`, wantParent: `"firesync help"`},
		{name: "help_double_dash_help", args: []string{"help", "--", "--help"}, wantTopic: `"--help"`, wantParent: `"firesync"`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			code, stdout, stderr := executeCLI(t, tc.args...)
			if code != cli.ExitCodeUsage {
				t.Errorf("Execute(%q) exit code = %d, want %d", tc.args, code, cli.ExitCodeUsage)
			}
			if stdout != "" {
				t.Errorf("Execute(%q) stdout = %q, want empty", tc.args, stdout)
			}
			assertSingleLineStderr(t, stderr, "unknown help topic", tc.wantTopic, tc.wantParent)
		})
	}
}

func TestNilStreamsAndContext_DoNotPanic(t *testing.T) {
	t.Parallel()

	inputs := []struct {
		name     string
		args     []string
		wantCode int
	}{
		{name: "help", args: []string{"--help"}, wantCode: cli.ExitCodeOK},
		{name: "leaf_stub", args: []string{"sync", "start"}, wantCode: cli.ExitCodeRuntime},
		{name: "usage_error", args: []string{"unknown"}, wantCode: cli.ExitCodeUsage},
	}

	for _, tc := range inputs {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			//nolint:staticcheck // Deliberately verifying nil ctx defensive handling.
			gotCode := cli.Execute(nil, tc.args, nil, nil)
			if gotCode != tc.wantCode {
				t.Errorf("Execute(nil, %q, nil, nil) = %d, want %d", tc.args, gotCode, tc.wantCode)
			}

			//nolint:staticcheck // Deliberately verifying nil ctx defensive handling.
			runErr := cli.Run(nil, tc.args, nil, nil)
			if gotRunCode := cli.ExitCode(runErr); gotRunCode != tc.wantCode {
				t.Errorf("ExitCode(Run(nil, %q, nil, nil)) = %d (err=%v), want %d", tc.args, gotRunCode, runErr, tc.wantCode)
			}

			rootCmd := cli.NewRootCommand(nil, nil)
			cmdErr := rootCmd.Run(context.Background(), slices.Concat([]string{"firesync"}, tc.args))
			if gotCmdCode := cli.ExitCode(cmdErr); gotCmdCode != tc.wantCode {
				t.Errorf("ExitCode(NewRootCommand(nil, nil).Run(%q)) = %d (err=%v), want %d", tc.args, gotCmdCode, cmdErr, tc.wantCode)
			}
		})
	}
}

type customExitError struct {
	code int
}

func (e customExitError) Error() string { return "custom exit" }
func (e customExitError) ExitCode() int { return e.code }

func TestUsageError_Contract(t *testing.T) {
	t.Parallel()

	var stdout, stderr bytes.Buffer
	err := cli.Run(t.Context(), []string{"unknown"}, &stdout, &stderr)
	var ue *cli.UsageError
	if !errors.As(err, &ue) {
		t.Fatalf("Run([unknown]) err = %v, want *cli.UsageError", err)
	}
	if ue.Unwrap() == nil {
		t.Fatal("ue.Unwrap() = nil, want underlying error")
	}
	if ue.Error() != ue.Unwrap().Error() {
		t.Errorf("ue.Error() = %q, want %q", ue.Error(), ue.Unwrap().Error())
	}
	if ue.ExitCode() != cli.ExitCodeUsage {
		t.Errorf("ue.ExitCode() = %d, want %d", ue.ExitCode(), cli.ExitCodeUsage)
	}

	var nilUE *cli.UsageError
	if nilUE.Error() != "invalid usage" {
		t.Errorf("(*UsageError)(nil).Error() = %q, want %q", nilUE.Error(), "invalid usage")
	}
	if nilUE.Unwrap() != nil {
		t.Errorf("(*UsageError)(nil).Unwrap() = %v, want nil", nilUE.Unwrap())
	}
	if nilUE.ExitCode() != cli.ExitCodeUsage {
		t.Errorf("(*UsageError)(nil).ExitCode() = %d, want %d", nilUE.ExitCode(), cli.ExitCodeUsage)
	}

	zeroUE := &cli.UsageError{}
	if zeroUE.Error() != "invalid usage" {
		t.Errorf("(&UsageError{}).Error() = %q, want %q", zeroUE.Error(), "invalid usage")
	}
	if zeroUE.Unwrap() != nil {
		t.Errorf("(&UsageError{}).Unwrap() = %v, want nil", zeroUE.Unwrap())
	}
	if zeroUE.ExitCode() != cli.ExitCodeUsage {
		t.Errorf("(&UsageError{}).ExitCode() = %d, want %d", zeroUE.ExitCode(), cli.ExitCodeUsage)
	}
}

func TestExitCode_Contract(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		err  error
		want int
	}{
		{name: "nil_error", err: nil, want: cli.ExitCodeOK},
		{name: "plain_error", err: errors.New("boom"), want: cli.ExitCodeRuntime},
		{name: "wrapped_usage_error", err: fmt.Errorf("wrap: %w", &cli.UsageError{Err: errors.New("bad flag")}), want: cli.ExitCodeUsage},
		{name: "custom_exit_coder", err: customExitError{code: 42}, want: 42},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			if got := cli.ExitCode(tc.err); got != tc.want {
				t.Errorf("ExitCode(%v) = %d, want %d", tc.err, got, tc.want)
			}
		})
	}
}

func TestVerifyStartCommand(t *testing.T) {
	t.Parallel()

	t.Run("help_exposes_config_and_help_flags_and_rejects_version", func(t *testing.T) {
		t.Parallel()

		code, out, errOut := executeCLI(t, "verify", "start", "--help")
		if code != cli.ExitCodeOK {
			t.Fatalf("Execute(verify start --help) exit code = %d, want %d; stderr = %q", code, cli.ExitCodeOK, errOut)
		}
		if errOut != "" {
			t.Fatalf("Execute(verify start --help) stderr = %q, want empty", errOut)
		}
		for _, want := range []string{"--config", "-c", "--help, -h"} {
			if !strings.Contains(out, want) {
				t.Errorf("verify start --help missing %q:\n%s", want, out)
			}
		}

		for _, versionFlag := range []string{"-v", "--version"} {
			vCode, vOut, vErr := executeCLI(t, "verify", "start", versionFlag)
			if vCode != cli.ExitCodeUsage {
				t.Errorf("Execute(verify start %s) exit code = %d, want %d", versionFlag, vCode, cli.ExitCodeUsage)
			}
			if vOut != "" {
				t.Errorf("Execute(verify start %s) stdout = %q, want empty", versionFlag, vOut)
			}
			assertSingleLineStderr(t, vErr, "firesync:")
		}
	})

	t.Run("whitespace_config_returns_usage_error", func(t *testing.T) {
		t.Parallel()

		code, out, errOut := executeCLI(t, "verify", "start", "--config", "   \t ")
		if code != cli.ExitCodeUsage {
			t.Fatalf("Execute(whitespace --config) exit code = %d, want %d; stderr = %q", code, cli.ExitCodeUsage, errOut)
		}
		if out != "" {
			t.Errorf("stdout = %q, want empty", out)
		}
		assertSingleLineStderr(t, errOut, "invalid --config", "whitespace-only")
	})

	t.Run("missing_config_file_returns_runtime_error", func(t *testing.T) {
		t.Parallel()

		missingPath := filepath.Join(t.TempDir(), "does-not-exist.json")
		code, out, errOut := executeCLI(t, "verify", "start", "--config", missingPath)
		if code != cli.ExitCodeRuntime {
			t.Fatalf("Execute(missing --config) exit code = %d, want %d; stderr = %q", code, cli.ExitCodeRuntime, errOut)
		}
		if out != "" {
			t.Errorf("stdout = %q, want empty", out)
		}
		assertSingleLineStderr(t, errOut, "failed to load configuration")
	})

	t.Run("invalid_verify_config_returns_runtime_error", func(t *testing.T) {
		t.Parallel()

		cfgPath := filepath.Join(t.TempDir(), "bad_verify.json")
		const badJSON = `{"databasePairs":[{"source":{"connectionString":"mongodb://localhost:27017?tls=true","database":"src"},"target":{"connectionString":"mongodb://localhost:27018?tls=true","database":"dst"}}],"verify":{"samplePercent":101}}`
		if err := os.WriteFile(cfgPath, []byte(badJSON), 0o600); err != nil {
			t.Fatalf("os.WriteFile: %v", err)
		}

		code, out, errOut := executeCLI(t, "verify", "start", "-c", cfgPath)
		if code != cli.ExitCodeRuntime {
			t.Fatalf("Execute(invalid verify config) exit code = %d, want %d; stderr = %q", code, cli.ExitCodeRuntime, errOut)
		}
		if out != "" {
			t.Errorf("stdout = %q, want empty", out)
		}
		assertSingleLineStderr(t, errOut, "verify.samplePercent")
	})

	t.Run("valid_config_reaches_not_implemented_stub", func(t *testing.T) {
		t.Parallel()

		cfgPath := filepath.Join(t.TempDir(), "valid_verify.json")
		const validJSON = `{"databasePairs":[{"source":{"connectionString":"mongodb://localhost:27017?tls=true","database":"src"},"target":{"connectionString":"mongodb://localhost:27018?tls=true","database":"dst"}}],"verify":{"workers":16,"batchSize":500,"samplePercent":100,"onUnresolvedDlq":"exclude_and_warn"}}`
		if err := os.WriteFile(cfgPath, []byte(validJSON), 0o600); err != nil {
			t.Fatalf("os.WriteFile: %v", err)
		}

		var runOut, runErr bytes.Buffer
		err := cli.Run(t.Context(), []string{"verify", "start", "--config", cfgPath}, &runOut, &runErr)
		if !errors.Is(err, cli.ErrNotImplemented) {
			t.Fatalf("Run(verify start --config valid) err = %v, want errors.Is(_, cli.ErrNotImplemented)", err)
		}

		code, out, errOut := executeCLI(t, "verify", "start", "-c", cfgPath)
		if code != cli.ExitCodeRuntime {
			t.Fatalf("Execute(verify start -c valid) exit code = %d, want %d; stderr = %q", code, cli.ExitCodeRuntime, errOut)
		}
		if out != "" {
			t.Errorf("stdout = %q, want empty", out)
		}
		assertSingleLineStderr(t, errOut, "firesync verify start", cli.ErrNotImplemented.Error())
	})
}
