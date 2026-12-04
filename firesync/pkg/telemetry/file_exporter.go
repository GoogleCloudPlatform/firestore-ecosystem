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

package telemetry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// DefaultFileExportInterval is the default periodic export cadence for FileExporter.
const DefaultFileExportInterval = time.Second

// ErrFileExporterStopped is returned by Start after StopAndFlush has been called.
var ErrFileExporterStopped = errors.New("telemetry file exporter is stopped")

// FileExporterOption configures optional FileExporter behavior.
type FileExporterOption func(*FileExporter)

// WithFileExportInterval sets the background periodic export interval.
// Non-positive durations are ignored.
func WithFileExportInterval(d time.Duration) FileExporterOption {
	return func(e *FileExporter) {
		if d > 0 {
			e.interval = d
		}
	}
}

// WithFileExportErrorHandler registers a callback invoked when a background
// periodic tick write fails. Nil handlers are ignored.
func WithFileExportErrorHandler(fn func(error)) FileExporterOption {
	return func(e *FileExporter) {
		if fn != nil {
			e.onError = fn
		}
	}
}

// FileExporter periodically writes JSON telemetry snapshots atomically from a
// Snapshotter to a configured file path.
type FileExporter struct {
	path      string
	source    Snapshotter
	interval  time.Duration
	onError   func(error)
	newTicker func(time.Duration) (<-chan time.Time, func())

	// Lock ordering (acyclic):
	//   startMu -> stateMu
	//   startMu -> writeMu
	// stateMu is never held during writeMu, SnapshotNow(), onError, or I/O.
	// StopAndFlush, WriteNow, run, and onError never acquire startMu.
	startMu sync.Mutex

	stateMu sync.Mutex
	started bool
	stopped bool
	stopCh  chan struct{}
	doneCh  chan struct{}

	writeMu sync.Mutex
}

// NewFileExporter creates a FileExporter writing JSON snapshots from source to path.
func NewFileExporter(path string, source Snapshotter, opts ...FileExporterOption) (*FileExporter, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("telemetry file exporter path must not be empty")
	}
	if source == nil {
		return nil, errors.New("telemetry file exporter source must not be nil")
	}

	e := &FileExporter{
		path:      filepath.Clean(path),
		source:    source,
		interval:  DefaultFileExportInterval,
		newTicker: defaultNewTicker,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(e)
		}
	}
	return e, nil
}

// Start writes an initial snapshot synchronously and launches the background
// periodic export loop until StopAndFlush is called or ctx is canceled.
// Calling Start more than once is a no-op; calling Start after StopAndFlush
// returns ErrFileExporterStopped.
func (e *FileExporter) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	e.startMu.Lock()
	defer e.startMu.Unlock()

	e.stateMu.Lock()
	if e.stopped {
		e.stateMu.Unlock()
		return ErrFileExporterStopped
	}
	if e.started {
		e.stateMu.Unlock()
		return nil
	}
	e.started = true
	stopCh := make(chan struct{})
	doneCh := make(chan struct{})
	e.stopCh = stopCh
	e.doneCh = doneCh
	e.stateMu.Unlock()

	if err := e.WriteNow(); err != nil {
		e.stateMu.Lock()
		e.started = false
		e.stopCh = nil
		e.doneCh = nil
		close(doneCh)
		e.stateMu.Unlock()
		return err
	}

	e.stateMu.Lock()
	if e.stopped || ctx.Err() != nil {
		close(doneCh)
		e.stateMu.Unlock()
		return nil
	}
	e.stateMu.Unlock()

	go e.run(ctx, stopCh, doneCh)
	return nil
}

func (e *FileExporter) run(ctx context.Context, stopCh <-chan struct{}, doneCh chan struct{}) {
	defer close(doneCh)

	select {
	case <-ctx.Done():
		return
	case <-stopCh:
		return
	default:
	}

	tickC, stopTicker := e.newTicker(e.interval)
	if stopTicker != nil {
		defer stopTicker()
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-stopCh:
			return
		case <-tickC:
			select {
			case <-ctx.Done():
				return
			case <-stopCh:
				return
			default:
			}
			if err := e.WriteNow(); err != nil && e.onError != nil {
				e.onError(err)
			}
		}
	}
}

// WriteNow captures a snapshot and atomically writes it as JSON to the target
// file. It is safe to call before Start, concurrently with background exports,
// and after StopAndFlush.
func (e *FileExporter) WriteNow() error {
	e.writeMu.Lock()
	defer e.writeMu.Unlock()

	snap := e.source.SnapshotNow()
	data, err := json.Marshal(snap)
	if err != nil {
		return fmt.Errorf("marshal telemetry snapshot: %w", err)
	}
	data = append(data, '\n')

	dir := filepath.Dir(e.path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create telemetry directory %q: %w", dir, err)
	}

	tmpFile, err := os.CreateTemp(dir, ".firesync-metrics-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp telemetry file in %q: %w", dir, err)
	}
	tmpPath := tmpFile.Name()
	renamed := false
	defer func() {
		if !renamed {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := tmpFile.Write(data); err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("write temp telemetry file %q: %w", tmpPath, err)
	}
	if err := tmpFile.Close(); err != nil {
		return fmt.Errorf("close temp telemetry file %q: %w", tmpPath, err)
	}
	if err := os.Rename(tmpPath, e.path); err != nil {
		return fmt.Errorf("rename temp telemetry file %q to %q: %w", tmpPath, e.path, err)
	}
	renamed = true
	return nil
}

// StopAndFlush stops the background export loop, waits for it to exit, and
// writes a final terminal snapshot. It is idempotent and safe to call before
// Start or concurrently from multiple goroutines.
func (e *FileExporter) StopAndFlush() error {
	e.stateMu.Lock()
	wasStopped := e.stopped
	e.stopped = true
	stopCh := e.stopCh
	doneCh := e.doneCh
	e.stateMu.Unlock()

	if !wasStopped && stopCh != nil {
		close(stopCh)
	}
	if doneCh != nil {
		<-doneCh
	}
	return e.WriteNow()
}
