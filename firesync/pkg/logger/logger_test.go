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

package logger

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
)

func TestNew(t *testing.T) {
	log := New()
	if log == nil || log.Logger == nil {
		t.Fatal("New() returned nil logger")
	}
	if log.Out != os.Stdout {
		t.Fatalf("log.Out = %v, want os.Stdout", log.Out)
	}
	if got := log.GetLevel(); got != logrus.InfoLevel {
		t.Fatalf("log.GetLevel() = %v, want %v", got, logrus.InfoLevel)
	}
	formatter, ok := log.Formatter.(*logrus.TextFormatter)
	if !ok {
		t.Fatalf("log.Formatter type = %T, want *logrus.TextFormatter", log.Formatter)
	}
	if !formatter.FullTimestamp {
		t.Fatal("formatter.FullTimestamp = false, want true")
	}
	if formatter.TimestampFormat != time.RFC3339 {
		t.Fatalf("formatter.TimestampFormat = %q, want %q", formatter.TimestampFormat, time.RFC3339)
	}
}

func TestSetLevel(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  logrus.Level
	}{
		{name: "debug", input: LevelDebug, want: logrus.DebugLevel},
		{name: "info", input: LevelInfo, want: logrus.InfoLevel},
		{name: "warn", input: LevelWarn, want: logrus.WarnLevel},
		{name: "error", input: LevelError, want: logrus.ErrorLevel},
		{name: "unknown_falls_back_to_info", input: "trace", want: logrus.InfoLevel},
		{name: "empty_falls_back_to_info", input: "", want: logrus.InfoLevel},
		{name: "wrong_case_debug_falls_back_to_info", input: "DEBUG", want: logrus.InfoLevel},
		{name: "wrong_case_warn_falls_back_to_info", input: "Warn", want: logrus.InfoLevel},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			log := New()
			// Start from a non-Info level when testing Info/fallback to confirm SetLevel updates it.
			if tc.want == logrus.InfoLevel {
				log.SetLevel(LevelError)
			}

			log.SetLevel(tc.input)
			if got := log.GetLevel(); got != tc.want {
				t.Fatalf("SetLevel(%q): GetLevel() = %v, want %v", tc.input, got, tc.want)
			}
		})
	}
}

func closeAndAssertClosed(t *testing.T, f *os.File) {
	t.Helper()
	if err := f.Close(); err != nil {
		t.Fatalf("f.Close() error = %v", err)
	}
	_, writeErr := f.Write([]byte("after close"))
	if !errors.Is(writeErr, os.ErrClosed) {
		t.Fatalf("post-close f.Write error = %v, want errors.Is(_, os.ErrClosed)", writeErr)
	}
}

func TestSetOutputFile(t *testing.T) {
	t.Run("preserves_custom_out_and_dual_writes", func(t *testing.T) {
		log := New()
		var customOut bytes.Buffer
		log.SetOutput(&customOut)

		logPath := filepath.Join(t.TempDir(), "firesync.log")
		file, err := log.SetOutputFile(logPath)
		if err != nil {
			t.Fatalf("SetOutputFile(%q) error = %v", logPath, err)
		}

		log.Info("dual write message")
		log.SetOutput(io.Discard)
		closeAndAssertClosed(t, file)

		fileBytes, err := os.ReadFile(logPath)
		if err != nil {
			t.Fatalf("os.ReadFile(%q) error = %v", logPath, err)
		}
		if !strings.Contains(customOut.String(), "dual write message") {
			t.Fatalf("customOut = %q, want substring %q", customOut.String(), "dual write message")
		}
		if string(fileBytes) != customOut.String() {
			t.Fatalf("file content = %q, want exact match with customOut = %q", string(fileBytes), customOut.String())
		}
	})

	t.Run("appends_to_existing_file", func(t *testing.T) {
		log := New()
		var customOut bytes.Buffer
		log.SetOutput(&customOut)

		logPath := filepath.Join(t.TempDir(), "existing.log")
		const existingContent = "previous run entry\n"
		if err := os.WriteFile(logPath, []byte(existingContent), 0644); err != nil {
			t.Fatalf("os.WriteFile(%q) error = %v", logPath, err)
		}

		file, err := log.SetOutputFile(logPath)
		if err != nil {
			t.Fatalf("SetOutputFile(%q) error = %v", logPath, err)
		}

		log.Info("appended entry")
		log.SetOutput(io.Discard)
		closeAndAssertClosed(t, file)

		fileBytes, err := os.ReadFile(logPath)
		if err != nil {
			t.Fatalf("os.ReadFile(%q) error = %v", logPath, err)
		}
		got := string(fileBytes)
		if !strings.HasPrefix(got, existingContent) {
			t.Fatalf("file content = %q, want prefix %q", got, existingContent)
		}
		if !strings.Contains(got, "appended entry") {
			t.Fatalf("file content = %q, want substring %q", got, "appended entry")
		}
		if !strings.Contains(customOut.String(), "appended entry") {
			t.Fatalf("customOut = %q, want substring %q", customOut.String(), "appended entry")
		}
	})

	t.Run("nil_out_falls_back_to_stdout", func(t *testing.T) {
		origStdout := os.Stdout
		r, w, err := os.Pipe()
		if err != nil {
			t.Fatalf("os.Pipe() error = %v", err)
		}
		os.Stdout = w
		t.Cleanup(func() {
			os.Stdout = origStdout
			_ = r.Close()
			_ = w.Close()
		})

		log := New()
		log.SetOutput(nil)

		logPath := filepath.Join(t.TempDir(), "stdout-fallback.log")
		file, err := log.SetOutputFile(logPath)
		if err != nil {
			t.Fatalf("SetOutputFile(%q) error = %v", logPath, err)
		}
		if log.Out == nil {
			t.Fatal("log.Out = nil after SetOutputFile, want non-nil MultiWriter")
		}

		log.Info("stdout fallback message")
		log.SetOutput(io.Discard)
		closeAndAssertClosed(t, file)

		if err := w.Close(); err != nil {
			t.Fatalf("pipe writer Close() error = %v", err)
		}
		stdoutBytes, err := io.ReadAll(r)
		if err != nil {
			t.Fatalf("io.ReadAll(pipe) error = %v", err)
		}
		fileBytes, err := os.ReadFile(logPath)
		if err != nil {
			t.Fatalf("os.ReadFile(%q) error = %v", logPath, err)
		}

		if !strings.Contains(string(stdoutBytes), "stdout fallback message") {
			t.Fatalf("stdout = %q, want substring %q", string(stdoutBytes), "stdout fallback message")
		}
		if string(fileBytes) != string(stdoutBytes) {
			t.Fatalf("file content = %q, want exact match with stdout = %q", string(fileBytes), string(stdoutBytes))
		}
	})

	t.Run("invalid_path_preserves_existing_out", func(t *testing.T) {
		badPaths := []string{
			t.TempDir(),
			filepath.Join(t.TempDir(), "missing-dir", "firesync.log"),
		}
		for _, badPath := range badPaths {
			log := New()
			var customOut bytes.Buffer
			log.SetOutput(&customOut)

			file, err := log.SetOutputFile(badPath)
			if err == nil {
				_ = file.Close()
				t.Fatalf("SetOutputFile(%q) succeeded, want error", badPath)
			}
			if file != nil {
				_ = file.Close()
				t.Fatalf("SetOutputFile(%q) returned non-nil file on error", badPath)
			}
			if log.Out != &customOut {
				t.Fatalf("SetOutputFile(%q) mutated log.Out on error", badPath)
			}

			log.Info("preserved custom output")
			if !strings.Contains(customOut.String(), "preserved custom output") {
				t.Fatalf("customOut = %q, want substring %q", customOut.String(), "preserved custom output")
			}
		}
	})
}
