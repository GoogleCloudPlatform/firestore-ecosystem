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
	"io"
	"os"
	"time"

	"github.com/sirupsen/logrus"
)

// Supported log level names accepted by Logger.SetLevel.
const (
	LevelDebug = "debug"
	LevelInfo  = "info"
	LevelWarn  = "warn"
	LevelError = "error"
)

// Logger is a wrapper around logrus.Logger
type Logger struct {
	*logrus.Logger
}

// New creates a new logger
func New() *Logger {
	log := logrus.New()
	log.SetOutput(os.Stdout)
	log.SetFormatter(&logrus.TextFormatter{
		FullTimestamp:   true,
		TimestampFormat: time.RFC3339,
	})
	log.SetLevel(logrus.InfoLevel)

	return &Logger{Logger: log}
}

// SetOutputFile configures the logger to write to both its current output (defaulting
// to stdout when unset) and the specified file.
// The file is opened in append mode (created if it doesn't exist).
// Returns the file handle so the caller can close it on shutdown.
func (l *Logger) SetOutputFile(filePath string) (*os.File, error) {
	file, err := os.OpenFile(filePath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		return nil, err
	}
	existingOut := l.Out
	if existingOut == nil {
		existingOut = os.Stdout
	}
	l.Logger.SetOutput(io.MultiWriter(existingOut, file))
	return file, nil
}

// SetLevel sets the logging level
func (l *Logger) SetLevel(level string) {
	switch level {
	case LevelDebug:
		l.Logger.SetLevel(logrus.DebugLevel)
	case LevelInfo:
		l.Logger.SetLevel(logrus.InfoLevel)
	case LevelWarn:
		l.Logger.SetLevel(logrus.WarnLevel)
	case LevelError:
		l.Logger.SetLevel(logrus.ErrorLevel)
	default:
		l.Logger.SetLevel(logrus.InfoLevel)
	}
}
