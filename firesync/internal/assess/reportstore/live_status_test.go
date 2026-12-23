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
	"os"
	"runtime"
	"testing"
	"time"
)

func TestLiveStatus_WriteReadRefreshProgressAndStale(t *testing.T) {
	t.Parallel()

	store := New(t.TempDir())
	start := time.Date(2026, 12, 17, 1, 0, 0, 0, time.UTC)
	winStart := start.Add(10 * time.Second)
	estEnd := winStart.Add(1 * time.Hour)

	st := &LiveRunStatus{
		RunID:           "assess-run-20261217-010000z",
		State:           LiveStateRunning,
		Phase:           "polling",
		PID:             os.Getpid(),
		Label:           "continuous",
		CapturePath:     "workload_capture.json",
		StartedAt:       start,
		UpdatedAt:       winStart.Add(15 * time.Minute),
		WindowStartedAt: &winStart,
		EstimatedEndAt:  &estEnd,
		DurationSeconds: 3600,
		Stats: LiveRunStats{
			DatabasesScanned:         2,
			CollectionsCount:         5,
			TotalIndexes:             14,
			SampledDocuments:         1000,
			SnapshotsCount:           30,
			QueryOpsSampled:          420,
			ChangeStreamBursts:       1,
			ChangeStreamEvents:       250,
			ChangeStreamInsertEvents: 100,
			ChangeStreamUpdateEvents: 120,
			ChangeStreamDeleteEvents: 30,
			ObservedReadOps:          5400,
			ObservedWriteOps:         1800,
		},
	}

	if err := store.WriteLiveStatus(st); err != nil {
		t.Fatalf("WriteLiveStatus: %v", err)
	}
	if runtime.GOOS != "windows" {
		fi, err := os.Stat(store.LiveStatusPath())
		if err != nil {
			t.Fatalf("stat active_run.json: %v", err)
		}
		if fi.Mode().Perm() != 0o600 {
			t.Errorf("active_run.json permissions = %o, want 0600", fi.Mode().Perm())
		}
	}

	// Query 30 minutes into a 60-minute window -> 50.0% progress, 1800s elapsed, 1800s remaining.
	got, err := store.ReadLiveStatus(winStart.Add(30 * time.Minute))
	if err != nil {
		t.Fatalf("ReadLiveStatus: %v", err)
	}
	if got.State != LiveStateRunning {
		t.Fatalf("State = %q, want running", got.State)
	}
	if got.ProgressPercent != 50.0 || got.ElapsedSeconds != 1800.0 || got.RemainingSeconds != 1800.0 {
		t.Errorf("progress = (%.1f%%, elapsed=%.1fs, rem=%.1fs), want (50.0%%, 1800.0s, 1800.0s)",
			got.ProgressPercent, got.ElapsedSeconds, got.RemainingSeconds)
	}
	if got.Stats.SampledDocuments != 1000 || got.Stats.ChangeStreamEvents != 250 ||
		got.Stats.ObservedReadOps != 5400 || got.Stats.ObservedWriteOps != 1800 {
		t.Errorf("unexpected live stats: %+v", got.Stats)
	}

	// Past estimated end while still finalizing -> capped at 99.9% and 0s remaining until completed.
	gotFin, err := store.ReadLiveStatus(estEnd.Add(30 * time.Second))
	if err != nil {
		t.Fatalf("ReadLiveStatus(finalizing): %v", err)
	}
	if gotFin.ProgressPercent != 99.9 || gotFin.RemainingSeconds != 0 {
		t.Errorf("finalizing progress = (%.1f%%, rem=%.1fs), want (99.9%%, 0s)",
			gotFin.ProgressPercent, gotFin.RemainingSeconds)
	}

	// Failed/interrupted status freezes progress at UpdatedAt rather than advancing with wall clock.
	failed := *st
	failed.State = LiveStateInterrupted
	failed.Phase = LiveStateInterrupted
	failed.UpdatedAt = winStart.Add(15 * time.Minute) // 25%
	if err := store.WriteLiveStatus(&failed); err != nil {
		t.Fatalf("WriteLiveStatus(interrupted): %v", err)
	}
	gotInt, err := store.ReadLiveStatus(winStart.Add(55 * time.Minute))
	if err != nil {
		t.Fatalf("ReadLiveStatus(interrupted): %v", err)
	}
	if gotInt.ProgressPercent != 25.0 || gotInt.RemainingSeconds != 2700.0 {
		t.Errorf("interrupted progress drifted to (%.1f%%, rem=%.1fs), want frozen (25.0%%, 2700.0s)",
			gotInt.ProgressPercent, gotInt.RemainingSeconds)
	}

	// Dead PID on Unix transitions running -> stale and freezes at UpdatedAt.
	if runtime.GOOS != "windows" {
		dead := *st
		dead.PID = 999999999
		dead.State = LiveStateRunning
		dead.UpdatedAt = winStart.Add(15 * time.Minute)
		if err := store.WriteLiveStatus(&dead); err != nil {
			t.Fatalf("WriteLiveStatus(dead): %v", err)
		}
		gotDead, err := store.ReadLiveStatus(winStart.Add(50 * time.Minute))
		if err != nil {
			t.Fatalf("ReadLiveStatus(dead): %v", err)
		}
		if gotDead.State != LiveStateStale {
			t.Errorf("dead PID State = %q, want stale", gotDead.State)
		}
		if gotDead.ProgressPercent != 25.0 {
			t.Errorf("stale PID progress = %.1f%%, want frozen 25.0%%", gotDead.ProgressPercent)
		}
	}

	// Completed status always reports 100.0% and 0s remaining.
	done := *st
	done.State = LiveStateCompleted
	done.Phase = "completed"
	done.ReportID = "assess-20261217-020010z"
	if err := store.WriteLiveStatus(&done); err != nil {
		t.Fatalf("WriteLiveStatus(completed): %v", err)
	}
	gotDone, err := store.ReadLiveStatus(estEnd.Add(5 * time.Minute))
	if err != nil {
		t.Fatalf("ReadLiveStatus(completed): %v", err)
	}
	if gotDone.ProgressPercent != 100.0 || gotDone.RemainingSeconds != 0 {
		t.Errorf("completed progress = (%.1f%%, rem=%.1fs), want (100.0%%, 0s)",
			gotDone.ProgressPercent, gotDone.RemainingSeconds)
	}
}
