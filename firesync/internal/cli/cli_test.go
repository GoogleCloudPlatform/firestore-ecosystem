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
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/cli"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/output"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/tui"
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

func decodeEnvelope(t *testing.T, stdout string) output.Envelope {
	t.Helper()
	if strings.Contains(stdout, "\x1b[") || tui.StripANSI(stdout) != stdout {
		t.Fatalf("stdout unexpectedly contains ANSI escape sequences: %q", stdout)
	}

	var raw map[string]any
	if err := json.Unmarshal([]byte(stdout), &raw); err != nil {
		t.Fatalf("json.Unmarshal raw stdout failed: %v\nstdout:\n%s", err, stdout)
	}
	requiredKeys := []string{"output_version", "command", "status", "data", "error", "next_actions"}
	for _, key := range requiredKeys {
		if _, ok := raw[key]; !ok {
			t.Errorf("JSON envelope missing required key %q\nstdout:\n%s", key, stdout)
		}
	}
	if len(raw) != len(requiredKeys) {
		t.Errorf("JSON envelope has %d keys, want %d\nstdout:\n%s", len(raw), len(requiredKeys), stdout)
	}
	if raw["output_version"] != float64(output.OutputVersion) {
		t.Errorf("output_version = %v, want %d", raw["output_version"], output.OutputVersion)
	}
	if actions, ok := raw["next_actions"].([]any); !ok || actions == nil {
		t.Errorf("next_actions = %#v, want non-null JSON array []", raw["next_actions"])
	}

	var env output.Envelope
	if err := json.Unmarshal([]byte(stdout), &env); err != nil {
		t.Fatalf("json.Unmarshal Envelope failed: %v\nstdout:\n%s", err, stdout)
	}
	return env
}

func assertJSONErrorEnvelope(t *testing.T, stdout, stderr, wantCmd, wantCode string) *output.ErrorDetail {
	t.Helper()
	if stderr != "" {
		t.Errorf("stderr = %q, want empty", stderr)
	}
	env := decodeEnvelope(t, stdout)
	if env.OutputVersion != output.OutputVersion {
		t.Errorf("OutputVersion = %d, want %d", env.OutputVersion, output.OutputVersion)
	}
	if env.Command != wantCmd {
		t.Errorf("Command = %q, want %q", env.Command, wantCmd)
	}
	if env.Status != output.StatusError {
		t.Errorf("Status = %q, want %q", env.Status, output.StatusError)
	}
	if env.Data != nil {
		t.Errorf("Data = %#v, want nil", env.Data)
	}
	if env.Error == nil {
		t.Fatalf("Error = nil, want non-nil")
	}
	if env.Error.Code != wantCode {
		t.Errorf("Error.Code = %q, want %q", env.Error.Code, wantCode)
	}
	if len(env.NextActions) != 0 {
		t.Errorf("NextActions = %#v, want empty", env.NextActions)
	}
	return env.Error
}

var leafCommands = []struct {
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

	for _, tc := range leafCommands {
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

func TestAllCommands_ExposeHelpAndGlobalJSONFlagsAndRejectVersionFlags(t *testing.T) {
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

			globalHeader := "GLOBAL OPTIONS:\n"
			globalIdx := strings.Index(out, globalHeader)
			if globalIdx == -1 {
				t.Fatalf("Execute(%q) help output missing GLOBAL OPTIONS section:\n%s", helpArgs, out)
			}
			globalBody := strings.TrimSpace(out[globalIdx+len(globalHeader):])

			if len(cmdPath) == 0 {
				if strings.Contains(out, "\nOPTIONS:\n") {
					t.Fatalf("Execute(%q) root help unexpectedly has OPTIONS section:\n%s", helpArgs, out)
				}
				globalLines := strings.Split(globalBody, "\n")
				if len(globalLines) != 2 ||
					!strings.Contains(globalLines[0], "--json") ||
					!strings.Contains(globalLines[1], "--help, -h") {
					t.Fatalf("Execute(%q) GLOBAL OPTIONS = %q, want --json and --help, -h only", helpArgs, globalBody)
				}
			} else {
				optionsHeader := "OPTIONS:\n"
				optionsIdx := strings.Index(out, optionsHeader)
				if optionsIdx == -1 || optionsIdx > globalIdx {
					t.Fatalf("Execute(%q) help output missing OPTIONS section before GLOBAL OPTIONS:\n%s", helpArgs, out)
				}
				optionsBody := strings.TrimSpace(out[optionsIdx+len(optionsHeader) : globalIdx])
				if !strings.HasPrefix(optionsBody, "--help, -h") || strings.Contains(optionsBody, "\n") {
					t.Fatalf("Execute(%q) OPTIONS = %q, want single line with --help, -h only", helpArgs, optionsBody)
				}
				if !strings.HasPrefix(globalBody, "--json") || strings.Contains(globalBody, "\n") {
					t.Fatalf("Execute(%q) GLOBAL OPTIONS = %q, want single line with --json only", helpArgs, globalBody)
				}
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
		{name: "sync_unknown", args: []string{"sync", "--unknown"}},
		{name: "sync_start_stage", args: []string{"sync", "start", "--stage", "backfill"}},
		{name: "sync_start_detach", args: []string{"sync", "start", "--detach"}},
		{name: "sync_start_unknown", args: []string{"sync", "start", "--unknown"}},
		{name: "verify_start_detach", args: []string{"verify", "start", "--detach"}},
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
		{name: "help_json", args: []string{"--json", "--help"}, wantCode: cli.ExitCodeOK},
		{name: "leaf_stub", args: []string{"sync", "start"}, wantCode: cli.ExitCodeRuntime},
		{name: "leaf_stub_json", args: []string{"sync", "start", "--json"}, wantCode: cli.ExitCodeRuntime},
		{name: "usage_error", args: []string{"unknown"}, wantCode: cli.ExitCodeUsage},
		{name: "usage_error_json", args: []string{"--json", "unknown"}, wantCode: cli.ExitCodeUsage},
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

func TestLeafCommands_JSONMode_EmitNotImplementedEnvelope(t *testing.T) {
	t.Parallel()

	for _, cmd := range leafCommands {
		if cmd.group == "verify" && cmd.leaf == "start" {
			continue
		}
		wantCmd := cmd.group + " " + cmd.leaf
		wantFullName := "firesync " + wantCmd

		t.Run(cmd.group+"_"+cmd.leaf, func(t *testing.T) {
			t.Parallel()

			var runOut, runErr bytes.Buffer
			runErrVal := cli.Run(t.Context(), []string{"--json", cmd.group, cmd.leaf}, &runOut, &runErr)
			if !errors.Is(runErrVal, cli.ErrNotImplemented) {
				t.Fatalf("Run([--json %s %s]) err = %v, want errors.Is(_, cli.ErrNotImplemented)", cmd.group, cmd.leaf, runErrVal)
			}
			if gotExit := cli.ExitCode(runErrVal); gotExit != cli.ExitCodeRuntime {
				t.Fatalf("ExitCode(%v) = %d, want %d", runErrVal, gotExit, cli.ExitCodeRuntime)
			}

			jsonVariants := []struct {
				name string
				args []string
			}{
				{name: "before", args: []string{"--json", cmd.group, cmd.leaf}},
				{name: "between", args: []string{cmd.group, "--json", cmd.leaf}},
				{name: "after", args: []string{cmd.group, cmd.leaf, "--json"}},
				{name: "equals_true", args: []string{cmd.group, cmd.leaf, "--json=true"}},
				{name: "single_dash", args: []string{cmd.group, cmd.leaf, "-json"}},
			}

			for _, v := range jsonVariants {
				t.Run(v.name, func(t *testing.T) {
					t.Parallel()

					code, stdout, stderr := executeCLI(t, v.args...)
					if code != cli.ExitCodeRuntime {
						t.Errorf("Execute(%q) exit code = %d, want %d", v.args, code, cli.ExitCodeRuntime)
					}
					errDetail := assertJSONErrorEnvelope(t, stdout, stderr, wantCmd, output.CodeNotImplemented)
					if !strings.Contains(errDetail.Message, wantFullName) || !strings.Contains(errDetail.Message, cli.ErrNotImplemented.Error()) {
						t.Errorf("Error.Message = %q, want substrings %q and %q", errDetail.Message, wantFullName, cli.ErrNotImplemented.Error())
					}
				})
			}

			overrideVariants := []struct {
				name string
				args []string
			}{
				{name: "override_false_after", args: []string{"--json", cmd.group, cmd.leaf, "--json=false"}},
				{name: "override_false_between", args: []string{"--json=true", cmd.group, "--json=false", cmd.leaf}},
			}

			for _, v := range overrideVariants {
				t.Run(v.name, func(t *testing.T) {
					t.Parallel()

					code, stdout, stderr := executeCLI(t, v.args...)
					if code != cli.ExitCodeRuntime {
						t.Errorf("Execute(%q) exit code = %d, want %d", v.args, code, cli.ExitCodeRuntime)
					}
					if stdout != "" {
						t.Errorf("Execute(%q) stdout = %q, want empty", v.args, stdout)
					}
					assertSingleLineStderr(t, stderr, wantFullName, cli.ErrNotImplemented.Error())
				})
			}
		})
	}
}

func TestUsageErrors_JSONMode_EmitInvalidUsageEnvelope(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		args    []string
		wantCmd string
	}{
		{name: "root_unknown_before", args: []string{"--json", "foo"}, wantCmd: "firesync"},
		{name: "root_unknown_after", args: []string{"foo", "--json"}, wantCmd: "firesync"},
		{name: "root_unknown_single_dash_before", args: []string{"-json", "foo"}, wantCmd: "firesync"},
		{name: "root_unknown_single_dash_after", args: []string{"foo", "-json"}, wantCmd: "firesync"},
		{name: "root_unknown_equals_true", args: []string{"--json=true", "foo"}, wantCmd: "firesync"},
		{name: "root_json_then_invalid_equals", args: []string{"--json", "--json=notabool"}, wantCmd: "firesync"},
		{name: "sync_unknown_after", args: []string{"sync", "foo", "--json"}, wantCmd: "sync"},
		{name: "leaf_unknown_flag_after", args: []string{"sync", "start", "--unknown", "--json"}, wantCmd: "sync start"},
		{name: "leaf_unknown_flag_before", args: []string{"sync", "start", "--json", "--unknown"}, wantCmd: "sync start"},
		{name: "leaf_extra_arg_after", args: []string{"sync", "start", "extra", "--json"}, wantCmd: "sync start"},
		{name: "leaf_extra_arg_after_double_dash", args: []string{"--json", "sync", "start", "--", "extra"}, wantCmd: "sync start"},
		{name: "leaf_json_false_after_double_dash", args: []string{"--json", "sync", "start", "--", "--json=false"}, wantCmd: "sync start"},
		{name: "help_unknown_topic", args: []string{"--json", "help", "foo"}, wantCmd: "help"},
		{name: "sync_version_flag", args: []string{"sync", "--json", "-v"}, wantCmd: "sync"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			code, stdout, stderr := executeCLI(t, tc.args...)
			if code != cli.ExitCodeUsage {
				t.Errorf("Execute(%q) exit code = %d, want %d", tc.args, code, cli.ExitCodeUsage)
			}
			errDetail := assertJSONErrorEnvelope(t, stdout, stderr, tc.wantCmd, output.CodeInvalidUsage)
			if strings.TrimSpace(errDetail.Message) == "" {
				t.Errorf("Error.Message = %q, want non-empty", errDetail.Message)
			}
		})
	}
}

func TestUsageErrors_DisabledOrPostDoubleDashJSON_EmitPlainStderr(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		args []string
	}{
		{name: "leaf_post_double_dash", args: []string{"sync", "start", "--", "--json"}},
		{name: "help_post_double_dash", args: []string{"help", "--", "--json"}},
		{name: "override_false_after_unknown", args: []string{"--json", "sync", "start", "--unknown", "--json=false"}},
		{name: "override_false_before_unknown", args: []string{"sync", "start", "--json=false", "--unknown"}},
		{name: "root_invalid_bool", args: []string{"--json=notabool"}},
		{name: "leaf_invalid_bool", args: []string{"sync", "start", "--json=notabool"}},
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
			assertSingleLineStderr(t, stderr, "firesync:")
		})
	}
}

func TestHelpAndBareParents_WithJSONFlag_RenderCanonicalHelp(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		canonical []string
		variants  [][]string
	}{
		{
			name:      "root",
			canonical: []string{"--help"},
			variants: [][]string{
				{"--json"},
				{"--json", "--help"},
				{"--help", "--json"},
			},
		},
		{
			name:      "sync",
			canonical: []string{"sync", "--help"},
			variants: [][]string{
				{"sync", "--json"},
				{"--json", "sync"},
				{"--json", "help", "sync"},
			},
		},
		{
			name:      "verify",
			canonical: []string{"verify", "--help"},
			variants: [][]string{
				{"verify", "--json"},
				{"--json", "verify"},
			},
		},
		{
			name:      "dlq",
			canonical: []string{"dlq", "--help"},
			variants: [][]string{
				{"dlq", "--json"},
				{"--json", "dlq"},
			},
		},
		{
			name:      "sync_start",
			canonical: []string{"sync", "start", "--help"},
			variants: [][]string{
				{"sync", "start", "--json", "--help"},
				{"sync", "start", "--help", "--json"},
				{"--json", "sync", "start", "--help"},
			},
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

func TestVerifyStartCommand(t *testing.T) {
	t.Parallel()

	t.Run("help_exposes_only_config_and_help_flags_and_rejects_version", func(t *testing.T) {
		t.Parallel()

		code, out, errOut := executeCLI(t, "verify", "start", "--help")
		if code != cli.ExitCodeOK {
			t.Fatalf("Execute(verify start --help) exit code = %d, want %d; stderr = %q", code, cli.ExitCodeOK, errOut)
		}
		if errOut != "" {
			t.Fatalf("Execute(verify start --help) stderr = %q, want empty", errOut)
		}

		globalHeader := "GLOBAL OPTIONS:\n"
		globalIdx := strings.Index(out, globalHeader)
		if globalIdx == -1 {
			t.Fatalf("verify start --help missing GLOBAL OPTIONS section:\n%s", out)
		}
		optionsHeader := "OPTIONS:\n"
		optionsIdx := strings.Index(out, optionsHeader)
		if optionsIdx == -1 || optionsIdx > globalIdx {
			t.Fatalf("verify start --help missing OPTIONS section before GLOBAL OPTIONS:\n%s", out)
		}
		optionLines := strings.Split(strings.TrimSpace(out[optionsIdx+len(optionsHeader):globalIdx]), "\n")
		if len(optionLines) != 2 {
			t.Fatalf("verify start --help OPTIONS lines = %q, want exactly 2 lines (--config and --help)", optionLines)
		}
		if !strings.Contains(optionLines[0], "--config") || !strings.Contains(optionLines[0], "-c") || !strings.Contains(optionLines[0], config.DefaultSyncConfigPath) {
			t.Errorf("first option line = %q, want --config/-c with default %q", optionLines[0], config.DefaultSyncConfigPath)
		}
		if !strings.HasPrefix(strings.TrimSpace(optionLines[1]), "--help, -h") {
			t.Errorf("second option line = %q, want --help, -h", optionLines[1])
		}
		globalBody := strings.TrimSpace(out[globalIdx+len(globalHeader):])
		if !strings.HasPrefix(globalBody, "--json") || strings.Contains(globalBody, "\n") {
			t.Errorf("GLOBAL OPTIONS = %q, want single line with --json only", globalBody)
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

	t.Run("empty_or_whitespace_config_returns_usage_error", func(t *testing.T) {
		t.Parallel()

		for _, tc := range []struct {
			name string
			val  string
		}{
			{name: "empty", val: ""},
			{name: "whitespace", val: "   \t "},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				code, out, errOut := executeCLI(t, "verify", "start", "--config", tc.val)
				if code != cli.ExitCodeUsage {
					t.Fatalf("Execute(--config %q) exit code = %d, want %d; stderr = %q", tc.val, code, cli.ExitCodeUsage, errOut)
				}
				if out != "" {
					t.Errorf("stdout = %q, want empty", out)
				}
				assertSingleLineStderr(t, errOut, "invalid --config", "empty or whitespace-only")
			})
		}
	})

	t.Run("missing_config_value_and_extra_positional_args_return_usage_error", func(t *testing.T) {
		t.Parallel()

		for _, tc := range []struct {
			name string
			args []string
		}{
			{name: "missing_value", args: []string{"verify", "start", "--config"}},
			{name: "trailing_positional_arg", args: []string{"verify", "start", "--config", "config.json", "extra"}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				code, out, errOut := executeCLI(t, tc.args...)
				if code != cli.ExitCodeUsage {
					t.Fatalf("Execute(%q) exit code = %d, want %d; stderr = %q", tc.args, code, cli.ExitCodeUsage, errOut)
				}
				if out != "" {
					t.Errorf("stdout = %q, want empty", out)
				}
				assertSingleLineStderr(t, errOut, "firesync:")
			})
		}
	})

	t.Run("missing_config_file_returns_runtime_error", func(t *testing.T) {
		t.Parallel()

		missingPath := filepath.Join(t.TempDir(), "does-not-exist.yaml")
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

		cfgPath := filepath.Join(t.TempDir(), "bad_verify.yaml")
		const badYAML = `syncConfigVersion: 1
spec:
  source:
    connectionStringFile: /run/secrets/source_mongo_uri
    database: src
  target:
    connectionStringFile: /run/secrets/target_firestore_uri
    database: dst
verify:
  samplePercent: 101
`
		if err := os.WriteFile(cfgPath, []byte(badYAML), 0o600); err != nil {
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

		cfgPath := filepath.Join(t.TempDir(), "valid_verify.yaml")
		const validYAML = `syncConfigVersion: 1
spec:
  source:
    connectionStringFile: /run/secrets/source_mongo_uri
    database: src
  target:
    connectionStringFile: /run/secrets/target_firestore_uri
    database: dst
verify:
  workers: 16
  batchSize: 500
  samplePercent: 100
  onUnresolvedDlq: exclude_and_warn
`
		if err := os.WriteFile(cfgPath, []byte(validYAML), 0o600); err != nil {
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

		jCode, jOut, jErr := executeCLI(t, "--json", "verify", "start", "-c", cfgPath)
		if jCode != cli.ExitCodeRuntime {
			t.Fatalf("Execute(--json verify start -c valid) exit code = %d, want %d; stderr = %q", jCode, cli.ExitCodeRuntime, jErr)
		}
		errDetail := assertJSONErrorEnvelope(t, jOut, jErr, "verify start", output.CodeNotImplemented)
		if !strings.Contains(errDetail.Message, "firesync verify start") || !strings.Contains(errDetail.Message, cli.ErrNotImplemented.Error()) {
			t.Errorf("Error.Message = %q, want substrings %q and %q", errDetail.Message, "firesync verify start", cli.ErrNotImplemented.Error())
		}
	})
}

func TestVerifyStartCommand_DefaultConfigPath(t *testing.T) {
	t.Run("omitted_config_falls_back_to_default_path_when_missing", func(t *testing.T) {
		t.Chdir(t.TempDir())

		code, out, errOut := executeCLI(t, "verify", "start")
		if code != cli.ExitCodeRuntime {
			t.Fatalf("Execute(verify start) exit code = %d, want %d; stderr = %q", code, cli.ExitCodeRuntime, errOut)
		}
		if out != "" {
			t.Errorf("stdout = %q, want empty", out)
		}
		assertSingleLineStderr(t, errOut, "failed to load configuration", config.DefaultSyncConfigPath)
	})

	t.Run("omitted_config_loads_default_path_when_present", func(t *testing.T) {
		dir := t.TempDir()
		t.Chdir(dir)

		const validYAML = `syncConfigVersion: 1
spec:
  source:
    connectionStringFile: /run/secrets/source_mongo_uri
    database: src
  target:
    connectionStringFile: /run/secrets/target_firestore_uri
    database: dst
`
		if err := os.WriteFile(filepath.Join(dir, config.DefaultSyncConfigPath), []byte(validYAML), 0o600); err != nil {
			t.Fatalf("os.WriteFile: %v", err)
		}

		var runOut, runErr bytes.Buffer
		err := cli.Run(t.Context(), []string{"verify", "start"}, &runOut, &runErr)
		if !errors.Is(err, cli.ErrNotImplemented) {
			t.Fatalf("Run(verify start) err = %v, want errors.Is(_, cli.ErrNotImplemented)", err)
		}

		code, out, errOut := executeCLI(t, "verify", "start")
		if code != cli.ExitCodeRuntime {
			t.Fatalf("Execute(verify start) exit code = %d, want %d; stderr = %q", code, cli.ExitCodeRuntime, errOut)
		}
		if out != "" {
			t.Errorf("stdout = %q, want empty", out)
		}
		assertSingleLineStderr(t, errOut, "firesync verify start", cli.ErrNotImplemented.Error())
	})
}
