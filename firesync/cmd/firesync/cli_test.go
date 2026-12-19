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
	"bytes"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

func boolPtr(v bool) *bool {
	return &v
}

func envWith(k, v string) func(string) string {
	return func(name string) string {
		if name == k {
			return v
		}
		return ""
	}
}

func assertBackfillAndCDCDisabledError(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("got nil error, want disabled backfill-and-cdc error")
	}
	msg := err.Error()
	last := -1
	for _, want := range []string{"'backfill-and-cdc' is disabled", "-mode=capture-resume-token", "-mode=backfill-only", "-mode=cdc-only"} {
		idx := strings.Index(msg, want)
		if idx <= last {
			t.Errorf("error = %q, want it to contain %q after the previous item", msg, want)
		}
		last = idx
	}
	if strings.Contains(msg, enableBackfillAndCDCEnv) {
		t.Errorf("error = %q, want it not to name %s", msg, enableBackfillAndCDCEnv)
	}
}

func TestParseCLI(t *testing.T) {
	t.Run("valid and help cases", func(t *testing.T) {
		tests := []struct {
			name     string
			args     []string
			getenv   func(string) string
			wantOpts cliOptions
			wantHelp bool
		}{
			{
				name:   "nil args uses defaults",
				args:   nil,
				getenv: nil,
				wantOpts: cliOptions{
					ConfigPath: config.DefaultConfigPath,
					Mode:       config.ModeBackfillOnly,
					LogLevel:   defaultLogLevel,
				},
			},
			{
				name:   "empty args uses defaults",
				args:   []string{},
				getenv: nil,
				wantOpts: cliOptions{
					ConfigPath: config.DefaultConfigPath,
					Mode:       config.ModeBackfillOnly,
					LogLevel:   defaultLogLevel,
				},
			},
			{
				name: "all explicit valid flags",
				args: []string{
					"-config=custom.json",
					"-mode=cdc-only",
					"-log-level=debug",
					"-log-file=out.log",
					"-cdc-start-timestamp=1716234000",
					"-full-document-mode=required",
					"-allow-insecure-transport",
					"-dry-run",
				},
				wantOpts: cliOptions{
					ConfigPath:             "custom.json",
					Mode:                   config.ModeCDCOnly,
					LogLevel:               logger.LevelDebug,
					LogFile:                "out.log",
					CDCStartTimestamp:      &primitive.Timestamp{T: 1716234000, I: 1},
					FullDocumentMode:       config.FullDocumentModeRequired,
					AllowInsecureTransport: boolPtr(true),
					DryRun:                 true,
				},
			},
			{
				name: "double dash flag",
				args: []string{"--mode=retry-dlq"},
				wantOpts: cliOptions{
					ConfigPath: config.DefaultConfigPath,
					Mode:       config.ModeRetryDLQ,
					LogLevel:   defaultLogLevel,
				},
			},
			{
				name: "bare double dash stops flag parsing with no positional args",
				args: []string{"--"},
				wantOpts: cliOptions{
					ConfigPath: config.DefaultConfigPath,
					Mode:       config.ModeBackfillOnly,
					LogLevel:   defaultLogLevel,
				},
			},
			{
				name: "mode backfill-only",
				args: []string{"-mode=backfill-only"},
				wantOpts: cliOptions{
					ConfigPath: config.DefaultConfigPath,
					Mode:       config.ModeBackfillOnly,
					LogLevel:   defaultLogLevel,
				},
			},
			{
				name: "mode cdc-only",
				args: []string{"-mode=cdc-only"},
				wantOpts: cliOptions{
					ConfigPath: config.DefaultConfigPath,
					Mode:       config.ModeCDCOnly,
					LogLevel:   defaultLogLevel,
				},
			},
			{
				name: "mode retry-dlq",
				args: []string{"-mode=retry-dlq"},
				wantOpts: cliOptions{
					ConfigPath: config.DefaultConfigPath,
					Mode:       config.ModeRetryDLQ,
					LogLevel:   defaultLogLevel,
				},
			},
			{
				name: "mode retry-dlq with explicit dry-run=false",
				args: []string{"-mode=retry-dlq", "-dry-run=false"},
				wantOpts: cliOptions{
					ConfigPath: config.DefaultConfigPath,
					Mode:       config.ModeRetryDLQ,
					LogLevel:   defaultLogLevel,
					DryRun:     false,
				},
			},
			{
				name: "mode capture-resume-token",
				args: []string{"-mode=capture-resume-token"},
				wantOpts: cliOptions{
					ConfigPath: config.DefaultConfigPath,
					Mode:       config.ModeCaptureResumeToken,
					LogLevel:   defaultLogLevel,
				},
			},
			{
				name:   "gated verify enabled defaults",
				args:   []string{"-mode=verify"},
				getenv: envWith(enableVerifyEnv, enableVerifyValue),
				wantOpts: cliOptions{
					ConfigPath: config.DefaultConfigPath,
					Mode:       config.ModeVerify,
					LogLevel:   defaultLogLevel,
				},
			},
			{
				name:   "gated verify enabled with explicit dry-run=false",
				args:   []string{"-mode=verify", "-dry-run=false"},
				getenv: envWith(enableVerifyEnv, enableVerifyValue),
				wantOpts: cliOptions{
					ConfigPath: config.DefaultConfigPath,
					Mode:       config.ModeVerify,
					LogLevel:   defaultLogLevel,
					DryRun:     false,
				},
			},
			{
				name:   "gated backfill-and-cdc enabled",
				args:   []string{"-mode=backfill-and-cdc"},
				getenv: envWith(enableBackfillAndCDCEnv, enableBackfillAndCDCValue),
				wantOpts: cliOptions{
					ConfigPath: config.DefaultConfigPath,
					Mode:       config.ModeBackfillAndCDC,
					LogLevel:   defaultLogLevel,
				},
			},
			{
				name:     "help short flag",
				args:     []string{"-h"},
				wantHelp: true,
			},
			{
				name:     "help single dash",
				args:     []string{"-help"},
				wantHelp: true,
			},
			{
				name:     "help double dash",
				args:     []string{"--help"},
				wantHelp: true,
			},
			{
				name:     "help explicit true",
				args:     []string{"-help=true"},
				wantHelp: true,
			},
			{
				name:     "help short-circuits invalid mode with -help",
				args:     []string{"-mode=invalid", "-help"},
				wantHelp: true,
			},
			{
				name:     "help short-circuits invalid mode with -h",
				args:     []string{"-mode=invalid", "-h"},
				wantHelp: true,
			},
			{
				name:     "help short-circuits retry-dlq with dry-run",
				args:     []string{"-mode=retry-dlq", "-dry-run", "-help"},
				wantHelp: true,
			},
			{
				name: "help=false parses normally",
				args: []string{"-help=false"},
				wantOpts: cliOptions{
					ConfigPath: config.DefaultConfigPath,
					Mode:       config.ModeBackfillOnly,
					LogLevel:   defaultLogLevel,
				},
			},
			{
				name: "log-level DEBUG normalized",
				args: []string{"-log-level=DEBUG"},
				wantOpts: cliOptions{
					ConfigPath: config.DefaultConfigPath,
					Mode:       config.ModeBackfillOnly,
					LogLevel:   logger.LevelDebug,
				},
			},
			{
				name: "log-level Warn normalized",
				args: []string{"-log-level=Warn"},
				wantOpts: cliOptions{
					ConfigPath: config.DefaultConfigPath,
					Mode:       config.ModeBackfillOnly,
					LogLevel:   logger.LevelWarn,
				},
			},
			{
				name: "log-level ErRoR normalized",
				args: []string{"-log-level=ErRoR"},
				wantOpts: cliOptions{
					ConfigPath: config.DefaultConfigPath,
					Mode:       config.ModeBackfillOnly,
					LogLevel:   logger.LevelError,
				},
			},
			{
				name: "full-document-mode UPDATELOOKUP normalized",
				args: []string{"-full-document-mode=UPDATELOOKUP"},
				wantOpts: cliOptions{
					ConfigPath:       config.DefaultConfigPath,
					Mode:             config.ModeBackfillOnly,
					LogLevel:         defaultLogLevel,
					FullDocumentMode: config.FullDocumentModeUpdateLookup,
				},
			},
			{
				name: "full-document-mode whenavailable normalized",
				args: []string{"-full-document-mode=whenavailable"},
				wantOpts: cliOptions{
					ConfigPath:       config.DefaultConfigPath,
					Mode:             config.ModeBackfillOnly,
					LogLevel:         defaultLogLevel,
					FullDocumentMode: config.FullDocumentModeWhenAvailable,
				},
			},
			{
				name: "full-document-mode REQUIRED normalized",
				args: []string{"-full-document-mode=REQUIRED"},
				wantOpts: cliOptions{
					ConfigPath:       config.DefaultConfigPath,
					Mode:             config.ModeBackfillOnly,
					LogLevel:         defaultLogLevel,
					FullDocumentMode: config.FullDocumentModeRequired,
				},
			},
			{
				name: "full-document-mode Default normalized",
				args: []string{"-full-document-mode=Default"},
				wantOpts: cliOptions{
					ConfigPath:       config.DefaultConfigPath,
					Mode:             config.ModeBackfillOnly,
					LogLevel:         defaultLogLevel,
					FullDocumentMode: config.FullDocumentModeDefault,
				},
			},
			{
				name: "full-document-mode empty stays empty",
				args: []string{"-full-document-mode="},
				wantOpts: cliOptions{
					ConfigPath:       config.DefaultConfigPath,
					Mode:             config.ModeBackfillOnly,
					LogLevel:         defaultLogLevel,
					FullDocumentMode: "",
				},
			},
			{
				name: "telemetry flags enabled",
				args: []string{
					"-telemetry-addr=127.0.0.1:9090",
					"-telemetry-allow-non-loopback",
					"-metrics-file=firesync_status.json",
				},
				wantOpts: cliOptions{
					ConfigPath:                config.DefaultConfigPath,
					Mode:                      config.ModeBackfillOnly,
					LogLevel:                  defaultLogLevel,
					TelemetryAddr:             "127.0.0.1:9090",
					TelemetryAllowNonLoopback: boolPtr(true),
					MetricsFile:               "firesync_status.json",
				},
			},
			{
				name: "telemetry non-loopback addr with allow flag enabled",
				args: []string{"-telemetry-addr=0.0.0.0:9090", "-telemetry-allow-non-loopback"},
				wantOpts: cliOptions{
					ConfigPath:                config.DefaultConfigPath,
					Mode:                      config.ModeBackfillOnly,
					LogLevel:                  defaultLogLevel,
					TelemetryAddr:             "0.0.0.0:9090",
					TelemetryAllowNonLoopback: boolPtr(true),
				},
			},
			{
				name: "telemetry non-loopback addr without allow flag defers to config",
				args: []string{"-telemetry-addr=0.0.0.0:9090"},
				wantOpts: cliOptions{
					ConfigPath:    config.DefaultConfigPath,
					Mode:          config.ModeBackfillOnly,
					LogLevel:      defaultLogLevel,
					TelemetryAddr: "0.0.0.0:9090",
				},
			},
			{
				name: "telemetry explicit allow-non-loopback=false tracks presence",
				args: []string{"-telemetry-addr=127.0.0.1:9090", "-telemetry-allow-non-loopback=false"},
				wantOpts: cliOptions{
					ConfigPath:                config.DefaultConfigPath,
					Mode:                      config.ModeBackfillOnly,
					LogLevel:                  defaultLogLevel,
					TelemetryAddr:             "127.0.0.1:9090",
					TelemetryAllowNonLoopback: boolPtr(false),
				},
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				gotOpts, gotHelp, err := parseCLI(tc.args, tc.getenv)
				if err != nil {
					t.Fatalf("parseCLI(%v) unexpected error: %v", tc.args, err)
				}
				if gotHelp != tc.wantHelp {
					t.Fatalf("parseCLI(%v) helpRequested = %v, want %v", tc.args, gotHelp, tc.wantHelp)
				}
				if !reflect.DeepEqual(gotOpts, tc.wantOpts) {
					t.Errorf("parseCLI(%v) opts = %+v, want %+v", tc.args, gotOpts, tc.wantOpts)
				}
			})
		}
	})

	t.Run("gated backfill-and-cdc rejections", func(t *testing.T) {
		tests := []struct {
			name   string
			getenv func(string) string
		}{
			{name: "nil getenv", getenv: nil},
			{name: "unset env", getenv: envWith(enableBackfillAndCDCEnv, "")},
			{name: "zero env", getenv: envWith(enableBackfillAndCDCEnv, "0")},
			{name: "true env", getenv: envWith(enableBackfillAndCDCEnv, "true")},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				_, helpRequested, err := parseCLI([]string{"-mode=backfill-and-cdc"}, tc.getenv)
				if helpRequested {
					t.Fatal("helpRequested = true, want false")
				}
				assertBackfillAndCDCDisabledError(t, err)
			})
		}
	})

	t.Run("fail-fast rejections", func(t *testing.T) {
		tests := []struct {
			name       string
			args       []string
			getenv     func(string) string
			wantErrSub string
			wantErrAll []string
		}{
			{
				name:       "unknown flag",
				args:       []string{"-unknown"},
				wantErrSub: "flag provided but not defined: -unknown",
			},
			{
				name:       "invalid mode live",
				args:       []string{"-mode=live"},
				wantErrSub: "invalid mode 'live'",
			},
			{
				name:       "invalid log-level empty",
				args:       []string{"-log-level="},
				wantErrSub: "invalid -log-level",
			},
			{
				name:       "invalid log-level verbose",
				args:       []string{"-log-level=verbose"},
				wantErrSub: "invalid -log-level",
			},
			{
				name:       "invalid log-level warning",
				args:       []string{"-log-level=warning"},
				wantErrSub: "invalid -log-level",
			},
			{
				name:       "invalid log-level whitespace padded",
				args:       []string{"-log-level= info "},
				wantErrSub: "invalid -log-level",
			},
			{
				name:       "invalid full-document-mode",
				args:       []string{"-full-document-mode=invalid"},
				wantErrSub: "invalid -full-document-mode",
			},
			{
				name:       "invalid full-document-mode underscore",
				args:       []string{"-full-document-mode=when_available"},
				wantErrSub: "invalid -full-document-mode",
			},
			{
				name:       "invalid full-document-mode whitespace padded",
				args:       []string{"-full-document-mode= required "},
				wantErrSub: "invalid -full-document-mode",
			},
			{
				name:       "unexpected single positional arg",
				args:       []string{"extra"},
				wantErrSub: `unexpected positional arguments: ["extra"]`,
			},
			{
				name:       "unexpected multiple positional args",
				args:       []string{"a", "b"},
				wantErrSub: `unexpected positional arguments: ["a" "b"]`,
			},
			{
				name:       "boolean flag space-separated value treated as positional arg",
				args:       []string{"-dry-run", "true"},
				wantErrSub: `unexpected positional arguments: ["true"]`,
			},
			{
				name:       "positional arg after double dash",
				args:       []string{"--", "extra"},
				wantErrSub: `unexpected positional arguments: ["extra"]`,
			},
			{
				name:       "dry-run rejected in retry-dlq",
				args:       []string{"-mode=retry-dlq", "-dry-run"},
				wantErrSub: "-dry-run is not supported when -mode is 'retry-dlq'",
			},
			{
				name:       "dry-run=true rejected in retry-dlq",
				args:       []string{"-mode=retry-dlq", "-dry-run=true"},
				wantErrSub: "-dry-run is not supported when -mode is 'retry-dlq'",
			},
			{
				name:       "cdc-start-timestamp rejected in backfill-only",
				args:       []string{"-mode=backfill-only", "-cdc-start-timestamp=1716234000"},
				wantErrSub: "-cdc-start-timestamp can only be specified when -mode is 'cdc-only'",
			},
			{
				name:       "cdc-start-timestamp rejected in retry-dlq",
				args:       []string{"-mode=retry-dlq", "-cdc-start-timestamp=1716234000"},
				wantErrSub: "-cdc-start-timestamp can only be specified when -mode is 'cdc-only'",
			},
			{
				name:       "cdc-start-timestamp rejected in capture-resume-token",
				args:       []string{"-mode=capture-resume-token", "-cdc-start-timestamp=1716234000"},
				wantErrSub: "-cdc-start-timestamp can only be specified when -mode is 'cdc-only'",
			},
			{
				name:       "cdc-start-timestamp rejected in enabled backfill-and-cdc",
				args:       []string{"-mode=backfill-and-cdc", "-cdc-start-timestamp=1716234000"},
				getenv:     envWith(enableBackfillAndCDCEnv, enableBackfillAndCDCValue),
				wantErrSub: "-cdc-start-timestamp can only be specified when -mode is 'cdc-only'",
			},
			{
				name:       "gated verify rejected when env unset",
				args:       []string{"-mode=verify"},
				wantErrSub: "mode 'verify' is disabled",
			},
			{
				name:       "gated verify rejected when env not 1",
				args:       []string{"-mode=verify"},
				getenv:     envWith(enableVerifyEnv, "true"),
				wantErrSub: "mode 'verify' is disabled",
			},
			{
				name:       "cdc-start-timestamp rejected in enabled verify",
				args:       []string{"-mode=verify", "-cdc-start-timestamp=1716234000"},
				getenv:     envWith(enableVerifyEnv, enableVerifyValue),
				wantErrSub: "-cdc-start-timestamp can only be specified when -mode is 'cdc-only'",
			},
			{
				name:       "dry-run rejected in enabled verify",
				args:       []string{"-mode=verify", "-dry-run"},
				getenv:     envWith(enableVerifyEnv, enableVerifyValue),
				wantErrSub: "-dry-run is not supported when -mode is 'verify'",
			},
			{
				name:       "dry-run=true rejected in enabled verify",
				args:       []string{"-mode=verify", "-dry-run=true"},
				getenv:     envWith(enableVerifyEnv, enableVerifyValue),
				wantErrSub: "-dry-run is not supported when -mode is 'verify'",
			},
			{
				name:       "invalid cdc-start-timestamp format in cdc-only",
				args:       []string{"-mode=cdc-only", "-cdc-start-timestamp=not-a-timestamp"},
				wantErrAll: []string{"failed to parse -cdc-start-timestamp", "invalid timestamp format"},
			},
			{
				name:       "out-of-range negative cdc-start-timestamp in cdc-only",
				args:       []string{"-mode=cdc-only", "-cdc-start-timestamp=-1"},
				wantErrAll: []string{"failed to parse -cdc-start-timestamp", "out of range"},
			},
			{
				name:       "out-of-range overflow cdc-start-timestamp in cdc-only",
				args:       []string{"-mode=cdc-only", "-cdc-start-timestamp=4294967296"},
				wantErrAll: []string{"failed to parse -cdc-start-timestamp", "out of range"},
			},
			{
				name:       "telemetry-addr invalid syntax delegates to ValidateListenAddr",
				args:       []string{"-telemetry-addr=127.0.0.1:70000"},
				wantErrSub: "invalid -telemetry-addr",
			},
			{
				name:       "telemetry-addr non-loopback rejected when allow-non-loopback explicitly false",
				args:       []string{"-telemetry-addr=0.0.0.0:9090", "-telemetry-allow-non-loopback=false"},
				wantErrAll: []string{"invalid -telemetry-addr", "non-loopback"},
			},
			{
				name:       "metrics-file whitespace-only rejected",
				args:       []string{"-metrics-file=   \t "},
				wantErrAll: []string{"invalid -metrics-file", "whitespace-only"},
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				_, helpRequested, err := parseCLI(tc.args, tc.getenv)
				if err == nil {
					t.Fatalf("parseCLI(%v) = nil error, want error", tc.args)
				}
				if helpRequested {
					t.Errorf("parseCLI(%v) helpRequested = true, want false", tc.args)
				}
				msg := err.Error()
				if tc.wantErrSub != "" && !strings.Contains(msg, tc.wantErrSub) {
					t.Errorf("parseCLI(%v) error = %q, want substring %q", tc.args, msg, tc.wantErrSub)
				}
				for _, sub := range tc.wantErrAll {
					if !strings.Contains(msg, sub) {
						t.Errorf("parseCLI(%v) error = %q, want substring %q", tc.args, msg, sub)
					}
				}
			})
		}
	})
}

func TestParseStartTimestamp(t *testing.T) {
	tests := []struct {
		name       string
		input      string
		wantT      uint32
		wantNil    bool
		wantErrSub string
	}{
		{
			name:    "empty string",
			input:   "",
			wantNil: true,
		},
		{
			name:  "zero unix timestamp",
			input: "0",
			wantT: 0,
		},
		{
			name:  "valid unix timestamp",
			input: "1716234000",
			wantT: 1716234000,
		},
		{
			name:  "max uint32 unix timestamp",
			input: "4294967295",
			wantT: math.MaxUint32,
		},
		{
			name:  "epoch RFC3339",
			input: "1970-01-01T00:00:00Z",
			wantT: 0,
		},
		{
			name:  "valid RFC3339 UTC",
			input: "2026-05-20T21:00:00Z",
			wantT: uint32(time.Date(2026, 5, 20, 21, 0, 0, 0, time.UTC).Unix()),
		},
		{
			name:  "valid RFC3339 offset",
			input: "2026-05-20T21:00:00+02:00",
			wantT: uint32(time.Date(2026, 5, 20, 19, 0, 0, 0, time.UTC).Unix()),
		},
		{
			name:  "max uint32 RFC3339",
			input: "2106-02-07T06:28:15Z",
			wantT: math.MaxUint32,
		},
		{
			name:       "negative unix timestamp",
			input:      "-1",
			wantErrSub: "out of range",
		},
		{
			name:       "above max uint32 unix timestamp",
			input:      "4294967296",
			wantErrSub: "out of range",
		},
		{
			name:       "int64 overflow unix timestamp",
			input:      "99999999999999999999999",
			wantErrSub: "out of range",
		},
		{
			name:       "int64 underflow unix timestamp",
			input:      "-99999999999999999999999",
			wantErrSub: "out of range",
		},
		{
			name:       "pre-epoch RFC3339",
			input:      "1969-12-31T23:59:59Z",
			wantErrSub: "out of range",
		},
		{
			name:       "above max uint32 RFC3339",
			input:      "2106-02-07T06:28:16Z",
			wantErrSub: "out of range",
		},
		{
			name:       "invalid string format",
			input:      "not-a-timestamp",
			wantErrSub: "invalid timestamp format",
		},
		{
			name:       "date without time",
			input:      "2026-05-20",
			wantErrSub: "invalid timestamp format",
		},
		{
			name:       "fractional unix timestamp",
			input:      "1716234000.5",
			wantErrSub: "invalid timestamp format",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseStartTimestamp(tc.input)
			if tc.wantErrSub != "" {
				if err == nil {
					t.Fatalf("parseStartTimestamp(%q) = %+v, nil; want error containing %q", tc.input, got, tc.wantErrSub)
				}
				if !strings.Contains(err.Error(), tc.wantErrSub) {
					t.Errorf("parseStartTimestamp(%q) error = %q, want substring %q", tc.input, err.Error(), tc.wantErrSub)
				}
				return
			}

			if err != nil {
				t.Fatalf("parseStartTimestamp(%q) unexpected error: %v", tc.input, err)
			}

			if tc.wantNil {
				if got != nil {
					t.Errorf("parseStartTimestamp(%q) = %+v, want nil", tc.input, got)
				}
				return
			}

			if got == nil {
				t.Fatalf("parseStartTimestamp(%q) = nil, want non-nil", tc.input)
			}
			if got.T != tc.wantT {
				t.Errorf("parseStartTimestamp(%q).T = %d, want %d", tc.input, got.T, tc.wantT)
			}
			if got.I != 1 {
				t.Errorf("parseStartTimestamp(%q).I = %d, want 1", tc.input, got.I)
			}
		})
	}
}

func TestParseLogLevel(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		want    string
		wantErr bool
	}{
		{name: "debug lowercase", input: "debug", want: "debug"},
		{name: "debug uppercase", input: "DEBUG", want: "debug"},
		{name: "debug mixed", input: "DeBuG", want: "debug"},
		{name: "info lowercase", input: "info", want: "info"},
		{name: "info uppercase", input: "INFO", want: "info"},
		{name: "info mixed", input: "InFo", want: "info"},
		{name: "warn lowercase", input: "warn", want: "warn"},
		{name: "warn uppercase", input: "WARN", want: "warn"},
		{name: "warn mixed", input: "Warn", want: "warn"},
		{name: "error lowercase", input: "error", want: "error"},
		{name: "error uppercase", input: "ERROR", want: "error"},
		{name: "error mixed", input: "ErRoR", want: "error"},
		{name: "empty", input: "", wantErr: true},
		{name: "warning", input: "warning", wantErr: true},
		{name: "trace", input: "trace", wantErr: true},
		{name: "fatal", input: "fatal", wantErr: true},
		{name: "whitespace padded", input: " info ", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseLogLevel(tc.input)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("parseLogLevel(%q) = %q, nil; want error", tc.input, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseLogLevel(%q) unexpected error: %v", tc.input, err)
			}
			if got != tc.want {
				t.Errorf("parseLogLevel(%q) = %q, want %q", tc.input, got, tc.want)
			}
		})
	}
}

func TestParseFullDocumentMode(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		want    string
		wantErr bool
	}{
		{name: "empty defers to config", input: "", want: ""},
		{name: "updateLookup canonical", input: "updateLookup", want: "updateLookup"},
		{name: "updateLookup lowercase", input: "updatelookup", want: "updateLookup"},
		{name: "updateLookup uppercase", input: "UPDATELOOKUP", want: "updateLookup"},
		{name: "updateLookup mixed", input: "UpDaTeLoOkUp", want: "updateLookup"},
		{name: "whenAvailable canonical", input: "whenAvailable", want: "whenAvailable"},
		{name: "whenAvailable lowercase", input: "whenavailable", want: "whenAvailable"},
		{name: "whenAvailable uppercase", input: "WHENAVAILABLE", want: "whenAvailable"},
		{name: "whenAvailable mixed", input: "WhenAvailable", want: "whenAvailable"},
		{name: "required canonical", input: "required", want: "required"},
		{name: "required uppercase", input: "REQUIRED", want: "required"},
		{name: "required mixed", input: "ReQuIrEd", want: "required"},
		{name: "default canonical", input: "default", want: "default"},
		{name: "default uppercase", input: "DEFAULT", want: "default"},
		{name: "default mixed", input: "Default", want: "default"},
		{name: "when_available underscore rejected", input: "when_available", wantErr: true},
		{name: "update_lookup underscore rejected", input: "update_lookup", wantErr: true},
		{name: "full rejected", input: "full", wantErr: true},
		{name: "whitespace padded rejected", input: " required ", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseFullDocumentMode(tc.input)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("parseFullDocumentMode(%q) = %q, nil; want error", tc.input, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseFullDocumentMode(%q) unexpected error: %v", tc.input, err)
			}
			if got != tc.want {
				t.Errorf("parseFullDocumentMode(%q) = %q, want %q", tc.input, got, tc.want)
			}
		})
	}
}

func TestCheckModeEnabled(t *testing.T) {
	env := func(value string) func(string) string {
		return func(name string) string {
			if name == enableBackfillAndCDCEnv {
				return value
			}
			return ""
		}
	}

	// backfill-and-cdc runs only when the variable is exactly "1".
	for _, value := range []string{"", "0", "true", "yes", " 1", "11"} {
		err := checkModeEnabled(config.ModeBackfillAndCDC, env(value))
		if err == nil {
			t.Errorf("checkModeEnabled(%q) with %s=%q = nil, want an error", config.ModeBackfillAndCDC, enableBackfillAndCDCEnv, value)
			continue
		}
		// The error names the three commands to run instead, in order.
		msg := err.Error()
		last := -1
		for _, want := range []string{"'backfill-and-cdc' is disabled", "-mode=capture-resume-token", "-mode=backfill-only", "-mode=cdc-only"} {
			idx := strings.Index(msg, want)
			if idx <= last {
				t.Errorf("checkModeEnabled(%q) error = %q, want it to contain %q after the previous item", config.ModeBackfillAndCDC, msg, want)
			}
			last = idx
		}
		// The mode is hidden, so the error does not say how to switch it on.
		if strings.Contains(msg, enableBackfillAndCDCEnv) {
			t.Errorf("checkModeEnabled(%q) error = %q, want it not to name %s", config.ModeBackfillAndCDC, msg, enableBackfillAndCDCEnv)
		}
	}
	if err := checkModeEnabled(config.ModeBackfillAndCDC, env(enableBackfillAndCDCValue)); err != nil {
		t.Errorf("checkModeEnabled(%q) with %s=%s = %v, want nil", config.ModeBackfillAndCDC, enableBackfillAndCDCEnv, enableBackfillAndCDCValue, err)
	}
	if err := checkModeEnabled(config.ModeBackfillAndCDC, nil); err == nil {
		t.Errorf("checkModeEnabled(%q) with nil getenv = nil, want an error", config.ModeBackfillAndCDC)
	} else {
		assertBackfillAndCDCDisabledError(t, err)
	}

	// verify runs only when FIRESYNC_ENABLE_VERIFY is exactly "1".
	verifyEnv := func(value string) func(string) string {
		return func(name string) string {
			if name == enableVerifyEnv {
				return value
			}
			return ""
		}
	}
	for _, value := range []string{"", "0", "true", "yes", " 1", "11"} {
		err := checkModeEnabled(config.ModeVerify, verifyEnv(value))
		if err == nil {
			t.Errorf("checkModeEnabled(%q) with %s=%q = nil, want an error", config.ModeVerify, enableVerifyEnv, value)
			continue
		}
		if !strings.Contains(err.Error(), "'verify' is disabled") {
			t.Errorf("checkModeEnabled(%q) error = %q, want it to contain %q", config.ModeVerify, err, "'verify' is disabled")
		}
		if strings.Contains(err.Error(), enableVerifyEnv) {
			t.Errorf("checkModeEnabled(%q) error = %q, want it not to name %s", config.ModeVerify, err, enableVerifyEnv)
		}
	}
	if err := checkModeEnabled(config.ModeVerify, verifyEnv(enableVerifyValue)); err != nil {
		t.Errorf("checkModeEnabled(%q) with %s=%s = %v, want nil", config.ModeVerify, enableVerifyEnv, enableVerifyValue, err)
	}
	if err := checkModeEnabled(config.ModeVerify, nil); err == nil {
		t.Errorf("checkModeEnabled(%q) with nil getenv = nil, want an error", config.ModeVerify)
	}

	// Every other mode runs whether or not the variable is set.
	for _, mode := range []config.Mode{config.ModeBackfillOnly, config.ModeCDCOnly, config.ModeRetryDLQ, config.ModeCaptureResumeToken} {
		for _, value := range []string{"", enableBackfillAndCDCValue} {
			if err := checkModeEnabled(mode, env(value)); err != nil {
				t.Errorf("checkModeEnabled(%q) with %s=%q = %v, want nil", mode, enableBackfillAndCDCEnv, value, err)
			}
		}
		if err := checkModeEnabled(mode, nil); err != nil {
			t.Errorf("checkModeEnabled(%q) with nil getenv = %v, want nil", mode, err)
		}
	}
}

func TestPrintUsage(t *testing.T) {
	var buf bytes.Buffer
	printUsage(&buf)
	out := buf.String()

	required := []string{
		"FireSync - MongoDB to Firestore Migration Tool",
		"-config string",
		"-mode string",
		"-log-level string",
		"-log-file string",
		"-cdc-start-timestamp string",
		"-full-document-mode string",
		"-dry-run",
		"Dry run mode (skips target and local state-file writes; not supported with 'retry-dlq').",
		"-telemetry-addr string",
		"Listen address (host:port) for telemetry HTTP server (/status)\n",
		"-telemetry-allow-non-loopback",
		"-allow-insecure-transport",
		"-metrics-file string",
		"-help",
		"backfill-only:",
		"Collections or database pairs that encounter fatal errors are listed in the log and cause a non-zero exit status (documents routed to the DLQ do not).",
		"cdc-only:",
		"retry-dlq:",
		"capture-resume-token:",
		"date +%s",
		"date --rfc-3339=seconds",
	}
	for _, want := range required {
		if !strings.Contains(out, want) {
			t.Errorf("printUsage output missing %q", want)
		}
	}

	forbidden := []string{
		string(config.ModeBackfillAndCDC),
		enableBackfillAndCDCEnv,
		"verify:",
		"'verify'",
		"-verify-run-id",
		enableVerifyEnv,
	}
	for _, bad := range forbidden {
		if strings.Contains(out, bad) {
			t.Errorf("printUsage output unexpectedly contains %q", bad)
		}
	}

	// printUsage(nil) must not panic.
	printUsage(nil)
}
