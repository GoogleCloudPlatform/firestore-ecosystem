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

// Package reportstore implements a lock-free immutable JSON snapshot store for
// `firesync assess` diagnostic reports under <state-dir>/reports/.
// Reading or writing assessment reports never acquires or mutates migration job locks.
package reportstore

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/compat"
)

// DefaultStateDir is the default FireSync local state root directory.
const DefaultStateDir = ".firesync"

// ErrNotFound is returned when no assessment report matches a lookup or the store is empty.
var ErrNotFound = errors.New("assessment report not found")

var validReportIDRe = regexp.MustCompile(`^assess-[0-9]{8}-[0-9]{6}z(?:-[0-9]+)?$`)

// Summary holds lightweight metadata for listing stored assessment reports.
type Summary struct {
	ReportID             string    `json:"report_id"`
	GeneratedAt          time.Time `json:"generated_at"`
	ReportPath           string    `json:"report_path"`
	CompatibilityChecked bool      `json:"compatibility_checked"`
	CompatibilityStatus  string    `json:"compatibility_status,omitempty"`
	Blockers             int       `json:"blockers,omitempty"`
	Warnings             int       `json:"warnings,omitempty"`
}

// Store persists and reads immutable assess-*.json reports without locking migration state.
type Store struct {
	reportsDir string
}

// New creates a ReportStore rooted at <stateDir>/reports (defaulting stateDir to ./.firesync).
func New(stateDir string) *Store {
	base := strings.TrimSpace(stateDir)
	if base == "" {
		base = DefaultStateDir
	}
	return &Store{
		reportsDir: filepath.Join(filepath.Clean(base), "reports"),
	}
}

// Dir returns the directory where immutable assessment reports are stored.
func (s *Store) Dir() string {
	return s.reportsDir
}

const maxReportCollisionRetries = 1000

// Put writes report as an immutable assess-<timestamp>.json file using atomic exclusive
// creation with 0600 permissions. It assigns ReportID and ReportPath on report before saving.
func (s *Store) Put(report *compat.AssessReport) (string, string, error) {
	return s.PutWithPrepare(report, nil)
}

// PutWithPrepare writes report as an immutable assess-<timestamp>.json file and invokes
// beforeMarshal (when non-nil) on a per-attempt copy after assigning ReportID and
// ReportPath so derived fields such as next_actions are persisted consistently with
// stdout and --report-out. Caller-owned fields on report are updated only after the
// exclusive atomic write succeeds.
func (s *Store) PutWithPrepare(report *compat.AssessReport, beforeMarshal func(*compat.AssessReport)) (string, string, error) {
	if report == nil {
		return "", "", fmt.Errorf("cannot store nil assessment report")
	}
	if err := os.MkdirAll(s.reportsDir, 0o750); err != nil {
		return "", "", fmt.Errorf("create report store directory %q: %w", s.reportsDir, err)
	}

	ts := report.GeneratedAt.UTC()
	if ts.IsZero() {
		ts = time.Now().UTC()
	}

	baseID := report.ReportID
	if baseID == "" {
		baseID = fmt.Sprintf("assess-%s", ts.Format("20060102-150405z"))
	} else if !validReportIDRe.MatchString(baseID) {
		return "", "", fmt.Errorf("invalid report ID %q", baseID)
	}

	tsBase, startSuffix := splitReportKey(baseID)
	formatID := func(suffix int) string {
		if suffix <= 1 {
			return tsBase
		}
		return fmt.Sprintf("%s-%d", tsBase, suffix)
	}

	// Ensure lock-free immutability: atomically link into an unused filename, retrying
	// with monotonically increasing suffixes on collision and failing fast on non-ENOENT errors.
	for attempt := 0; attempt < maxReportCollisionRetries; attempt++ {
		reportID := formatID(startSuffix + attempt)
		targetPath := filepath.Join(s.reportsDir, reportID+".json")

		if _, err := os.Stat(targetPath); err == nil {
			continue
		} else if !errors.Is(err, os.ErrNotExist) {
			return "", "", fmt.Errorf("stat report path %q: %w", targetPath, err)
		}

		candidate := *report
		candidate.GeneratedAt = ts
		candidate.ReportID = reportID
		candidate.ReportPath = targetPath
		if beforeMarshal != nil {
			beforeMarshal(&candidate)
		}

		payload, err := json.MarshalIndent(&candidate, "", "  ")
		if err != nil {
			return "", "", fmt.Errorf("marshal assessment report: %w", err)
		}
		payload = append(payload, '\n')

		err = writeExclusiveAtomic(targetPath, payload)
		if err == nil {
			*report = candidate
			return reportID, targetPath, nil
		}
		if errors.Is(err, os.ErrExist) {
			continue
		}
		return "", "", err
	}
	return "", "", fmt.Errorf("exhausted %d report ID collision retries for %s", maxReportCollisionRetries, tsBase)
}

// Get loads a stored assessment report by its report ID.
func (s *Store) Get(reportID string) (*compat.AssessReport, string, error) {
	id := strings.TrimSuffix(strings.TrimSpace(reportID), ".json")
	if !validReportIDRe.MatchString(id) {
		return nil, "", fmt.Errorf("invalid report ID %q (expected assess-YYYYMMDD-HHMMSSz)", reportID)
	}
	path := filepath.Join(s.reportsDir, id+".json")
	rep, err := LoadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, path, fmt.Errorf("%w: %s", ErrNotFound, id)
		}
		return nil, path, err
	}
	return rep, path, nil
}

func (s *Store) sortedReportFiles() ([]string, error) {
	entries, err := os.ReadDir(s.reportsDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("read report store %q: %w", s.reportsDir, err)
	}

	var names []string
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		id := strings.TrimSuffix(entry.Name(), ".json")
		if validReportIDRe.MatchString(id) {
			names = append(names, entry.Name())
		}
	}
	sort.Slice(names, func(i, j int) bool {
		return compareReportFilenames(names[i], names[j]) > 0
	})
	return names, nil
}

// Latest loads the most recent assess-*.json report in the store.
func (s *Store) Latest() (*compat.AssessReport, string, error) {
	candidates, err := s.sortedReportFiles()
	if err != nil {
		return nil, "", err
	}
	if len(candidates) == 0 {
		return nil, "", fmt.Errorf("%w in %s", ErrNotFound, s.reportsDir)
	}

	latestPath := filepath.Join(s.reportsDir, candidates[0])
	rep, err := LoadFile(latestPath)
	if err != nil {
		return nil, latestPath, err
	}
	return rep, latestPath, nil
}

// List returns summaries of all stored assessment reports, newest first.
func (s *Store) List() ([]Summary, error) {
	names, err := s.sortedReportFiles()
	if err != nil {
		return nil, err
	}
	if len(names) == 0 {
		return nil, nil
	}

	out := make([]Summary, 0, len(names))
	for _, name := range names {
		p := filepath.Join(s.reportsDir, name)
		rep, err := LoadFile(p)
		if err != nil {
			continue
		}
		sum := Summary{
			ReportID:             rep.ReportID,
			GeneratedAt:          rep.GeneratedAt,
			ReportPath:           p,
			CompatibilityChecked: rep.CompatibilityChecked,
		}
		if rep.Compatibility != nil {
			sum.CompatibilityStatus = rep.Compatibility.Summary.Status
			sum.Blockers = rep.Compatibility.Summary.Blockers
			sum.Warnings = rep.Compatibility.Summary.Warnings
		}
		out = append(out, sum)
	}
	return out, nil
}

// LoadFile reads and decodes a AssessReport JSON file from disk.
func LoadFile(path string) (*compat.AssessReport, error) {
	clean := filepath.Clean(path)
	raw, err := os.ReadFile(clean)
	if err != nil {
		return nil, err
	}
	return Parse(raw, clean)
}

// Parse decodes a AssessReport JSON payload and defaults ReportPath to path when unset.
func Parse(raw []byte, path string) (*compat.AssessReport, error) {
	var rep compat.AssessReport
	if err := json.Unmarshal(raw, &rep); err != nil {
		return nil, fmt.Errorf("parse assessment report %q: %w", path, err)
	}
	if rep.ReportPath == "" && path != "" {
		rep.ReportPath = filepath.Clean(path)
	}
	return &rep, nil
}

// IsReportJSON reports whether raw JSON bytes represent a saved AssessReport (as opposed to a WorkloadCapture).
// Checks report-exclusive fields so reports written via --report-out when ReportStore persistence
// failed (leaving report_id empty) are still recognized as AssessReport documents.
func IsReportJSON(raw []byte) bool {
	var probe struct {
		ReportID             string          `json:"report_id"`
		CaptureSchemaVersion string          `json:"capture_schema_version"`
		PrivacyAudit         json.RawMessage `json:"privacy_audit"`
		CaptureSummary       json.RawMessage `json:"capture_summary"`
	}
	if err := json.Unmarshal(raw, &probe); err != nil {
		return false
	}
	isPresent := func(m json.RawMessage) bool {
		s := strings.TrimSpace(string(m))
		return s != "" && s != "null"
	}
	return probe.ReportID != "" ||
		probe.CaptureSchemaVersion != "" ||
		isPresent(probe.PrivacyAudit) ||
		isPresent(probe.CaptureSummary)
}

func compareReportFilenames(a, b string) int {
	// Format: assess-YYYYMMDD-HHMMSSz.json or assess-YYYYMMDD-HHMMSSz-N.json
	baseA, sufA := splitReportKey(strings.TrimSuffix(a, ".json"))
	baseB, sufB := splitReportKey(strings.TrimSuffix(b, ".json"))
	if baseA != baseB {
		if baseA < baseB {
			return -1
		}
		return 1
	}
	if sufA < sufB {
		return -1
	}
	if sufA > sufB {
		return 1
	}
	return 0
}

const reportIDBaseLen = len("assess-20060102-150405z")

func splitReportKey(id string) (tsPart string, suffix int) {
	if len(id) <= reportIDBaseLen {
		return id, 1
	}
	tsPart = id[:reportIDBaseLen]
	if id[reportIDBaseLen] == '-' {
		_, _ = fmt.Sscanf(id[reportIDBaseLen+1:], "%d", &suffix)
	}
	if suffix < 1 {
		suffix = 1
	}
	return tsPart, suffix
}

// writeExclusiveAtomic writes data to a 0600 temp file and publishes it to path without
// ever overwriting an existing file. It prefers os.Link + os.Remove (atomic and exclusive on
// POSIX/Windows NTFS) and falls back to O_CREATE|O_EXCL when hard links are not permitted.
func writeExclusiveAtomic(path string, data []byte) error {
	clean := filepath.Clean(path)
	dir := filepath.Dir(clean)
	tmp, err := os.CreateTemp(dir, ".firesync-assess-report-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp report file: %w", err)
	}
	tmpPath := tmp.Name()
	defer func() {
		_ = os.Remove(tmpPath)
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	linkErr := os.Link(tmpPath, clean)
	if linkErr == nil {
		return nil
	}
	if errors.Is(linkErr, os.ErrExist) {
		return linkErr
	}
	// Fallback for filesystems where hard links are disallowed: exclusive create without overwrite.
	f, openErr := os.OpenFile(clean, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if openErr != nil {
		if errors.Is(openErr, os.ErrExist) {
			return openErr
		}
		return linkErr
	}
	if _, werr := f.Write(data); werr != nil {
		_ = f.Close()
		_ = os.Remove(clean)
		return werr
	}
	if serr := f.Sync(); serr != nil {
		_ = f.Close()
		_ = os.Remove(clean)
		return serr
	}
	return f.Close()
}
