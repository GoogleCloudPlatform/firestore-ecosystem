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

package reportstore

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/atomicfile"
)

// Live run lifecycle states recorded in <state-dir>/reports/active_run.json.
const (
	LiveStateRunning     = "running"
	LiveStateCompleted   = "completed"
	LiveStateFailed      = "failed"
	LiveStateInterrupted = "interrupted"
	LiveStateStale       = "stale"
)

const activeRunFilename = "active_run.json"

// LiveRunStats holds cumulative zero-PII collection counters observed so far in an assessment run.
type LiveRunStats struct {
	DatabasesScanned          int   `json:"databases_scanned"`
	CollectionsCount          int   `json:"collections_count"`
	TotalIndexes              int   `json:"total_indexes"`
	SampledDocuments          int   `json:"sampled_documents"`
	SnapshotsCount            int   `json:"snapshots_count"`
	QueryOpsSampled           int   `json:"query_ops_sampled"`
	ChangeStreamBursts        int   `json:"change_stream_bursts"`
	ChangeStreamEvents        int   `json:"change_stream_events"`
	ChangeStreamInsertEvents  int   `json:"change_stream_insert_events,omitempty"`
	ChangeStreamUpdateEvents  int   `json:"change_stream_update_events,omitempty"`
	ChangeStreamReplaceEvents int   `json:"change_stream_replace_events,omitempty"`
	ChangeStreamDeleteEvents  int   `json:"change_stream_delete_events,omitempty"`
	ObservedReadOps           int64 `json:"observed_read_ops"`
	ObservedWriteOps          int64 `json:"observed_write_ops"`
	ObservedInsertOps         int64 `json:"observed_insert_ops,omitempty"`
	ObservedQueryOps          int64 `json:"observed_query_ops,omitempty"`
	ObservedUpdateOps         int64 `json:"observed_update_ops,omitempty"`
	ObservedDeleteOps         int64 `json:"observed_delete_ops,omitempty"`
	ObservedGetMoreOps        int64 `json:"observed_getmore_ops,omitempty"`
	ObservedDocsReturned      int64 `json:"observed_docs_returned,omitempty"`
	ObservedDocsInserted      int64 `json:"observed_docs_inserted,omitempty"`
	ObservedDocsUpdated       int64 `json:"observed_docs_updated,omitempty"`
	ObservedDocsDeleted       int64 `json:"observed_docs_deleted,omitempty"`
	WarningsCount             int   `json:"warnings_count,omitempty"`
}

// LiveRunStatus tracks an active or recently finished `firesync assess start` run
// so `firesync assess status` can report live progress percentage, time remaining,
// and data collected so far without touching migration locks.
type LiveRunStatus struct {
	RunID                string       `json:"run_id"`
	State                string       `json:"state"`
	Phase                string       `json:"phase"`
	PID                  int          `json:"pid,omitempty"`
	Label                string       `json:"label,omitempty"`
	CapturePath          string       `json:"capture_path,omitempty"`
	ReportID             string       `json:"report_id,omitempty"`
	ReportPath           string       `json:"report_path,omitempty"`
	StartedAt            time.Time    `json:"started_at"`
	UpdatedAt            time.Time    `json:"updated_at"`
	WindowStartedAt      *time.Time   `json:"window_started_at,omitempty"`
	EstimatedEndAt       *time.Time   `json:"estimated_end_at,omitempty"`
	DurationSeconds      float64      `json:"duration_seconds"`
	PriorDurationSeconds float64      `json:"prior_duration_seconds,omitempty"`
	ElapsedSeconds       float64      `json:"elapsed_seconds"`
	RemainingSeconds     float64      `json:"remaining_seconds"`
	ProgressPercent      float64      `json:"progress_percent"`
	Stats                LiveRunStats `json:"stats"`
	Error                string       `json:"error,omitempty"`
}

// LiveStatusPath returns the path to the atomic live run status snapshot file.
func (s *Store) LiveStatusPath() string {
	return filepath.Join(s.reportsDir, activeRunFilename)
}

// Refresh recomputes elapsed time, remaining time, progress percentage, and PID liveness
// relative to now so callers see up-to-the-second progress even between poll ticks.
func (r *LiveRunStatus) Refresh(now time.Time) {
	if r == nil {
		return
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if r.State == LiveStateRunning && r.PID > 0 && !isProcessAlive(r.PID) {
		r.State = LiveStateStale
	}
	if r.State == LiveStateCompleted {
		if r.DurationSeconds > 0 {
			r.ElapsedSeconds = roundOneDecimal(r.DurationSeconds)
		} else if !r.StartedAt.IsZero() {
			ref := now
			if !r.UpdatedAt.IsZero() {
				ref = r.UpdatedAt
			}
			r.ElapsedSeconds = roundOneDecimal(math.Max(0, ref.Sub(r.StartedAt).Seconds()))
		}
		r.RemainingSeconds = 0
		r.ProgressPercent = 100
		return
	}

	// For terminal/stopped runs (failed, interrupted, stale), freeze progress at the last
	// recorded heartbeat rather than letting wall-clock time advance progress after exit.
	refTime := now
	if r.State != LiveStateRunning && !r.UpdatedAt.IsZero() {
		refTime = r.UpdatedAt
	}

	if r.DurationSeconds > 0 {
		if r.EstimatedEndAt != nil && !r.EstimatedEndAt.IsZero() {
			rem := r.EstimatedEndAt.Sub(refTime).Seconds()
			if rem < 0 {
				rem = 0
			}
			if rem > r.DurationSeconds {
				rem = r.DurationSeconds
			}
			elapsed := r.DurationSeconds - rem
			pct := (elapsed / r.DurationSeconds) * 100.0
			if pct < 0 {
				pct = 0
			}
			if pct > 100 {
				pct = 100
			}
			// While still actively finalizing after the sampling window ends, cap at 99.9%
			// until the final capture and report are written and State flips to completed.
			if r.State == LiveStateRunning && pct >= 100 {
				pct = 99.9
			}
			r.ElapsedSeconds = roundOneDecimal(elapsed)
			r.RemainingSeconds = roundOneDecimal(rem)
			r.ProgressPercent = roundOneDecimal(pct)
			return
		}
		prior := math.Max(0, r.PriorDurationSeconds)
		if prior > r.DurationSeconds {
			prior = r.DurationSeconds
		}
		rem := math.Max(0, r.DurationSeconds-prior)
		pct := (prior / r.DurationSeconds) * 100.0
		if r.State == LiveStateRunning && pct >= 100 {
			pct = 99.9
		}
		r.ElapsedSeconds = roundOneDecimal(prior)
		r.RemainingSeconds = roundOneDecimal(rem)
		r.ProgressPercent = roundOneDecimal(pct)
		return
	}

	// Instant (duration == 0s) run.
	if !r.StartedAt.IsZero() {
		r.ElapsedSeconds = roundOneDecimal(math.Max(0, refTime.Sub(r.StartedAt).Seconds()))
	}
	r.RemainingSeconds = 0
	r.ProgressPercent = 0
}

func roundOneDecimal(v float64) float64 {
	return math.Round(v*10) / 10
}

// WriteLiveStatus atomically persists status to <state-dir>/reports/active_run.json (mode 0600).
func (s *Store) WriteLiveStatus(status *LiveRunStatus) error {
	if status == nil {
		return fmt.Errorf("cannot write nil live run status")
	}
	if err := os.MkdirAll(s.reportsDir, 0o750); err != nil {
		return fmt.Errorf("create report store directory %q: %w", s.reportsDir, err)
	}
	cp := *status
	if cp.UpdatedAt.IsZero() {
		cp.UpdatedAt = time.Now().UTC()
	}
	cp.Refresh(cp.UpdatedAt)
	raw, err := json.MarshalIndent(&cp, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal live run status: %w", err)
	}
	raw = append(raw, '\n')
	return atomicfile.WriteReplace(s.LiveStatusPath(), raw, 0o600)
}

// ReadLiveStatus loads and refreshes the live run status from <state-dir>/reports/active_run.json.
func (s *Store) ReadLiveStatus(now time.Time) (*LiveRunStatus, error) {
	p := s.LiveStatusPath()
	raw, err := os.ReadFile(p)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("%w: %s", ErrNotFound, p)
		}
		return nil, fmt.Errorf("read live run status %q: %w", p, err)
	}
	var st LiveRunStatus
	if err := json.Unmarshal(raw, &st); err != nil {
		return nil, fmt.Errorf("parse live run status %q: %w", p, err)
	}
	st.Refresh(now)
	return &st, nil
}
