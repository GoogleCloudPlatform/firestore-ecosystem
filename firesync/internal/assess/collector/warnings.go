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

package collector

import (
	"fmt"
	"sync"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

// warningSink deduplicates and sanitizes capture warnings in place while optionally emitting
// newly seen warnings to an append-only checkpoint callback. Callers share capMu with the
// owning WorkloadCapture so warning updates and checkpoint writes stay serialized.
type warningSink struct {
	mu              *sync.Mutex
	capture         *schema.WorkloadCapture
	redactor        *anonymize.Redactor
	sensitiveTokens map[string]string
	onNewLocked     func(schema.CheckpointRecord)

	idx    map[string]int
	counts map[string]int
}

func newWarningSink(mu *sync.Mutex, capture *schema.WorkloadCapture, redactor *anonymize.Redactor, sensitiveTokens map[string]string, onNewLocked func(schema.CheckpointRecord)) *warningSink {
	return &warningSink{
		mu:              mu,
		capture:         capture,
		redactor:        redactor,
		sensitiveTokens: sensitiveTokens,
		onNewLocked:     onNewLocked,
		idx:             make(map[string]int),
		counts:          make(map[string]int),
	}
}

func (s *warningSink) add(w string) {
	if w == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	sanitized := s.redactor.SanitizeWarning(w, s.sensitiveTokens)
	if pos, seen := s.idx[sanitized]; seen {
		s.counts[sanitized]++
		s.capture.Warnings[pos] = fmt.Sprintf("%s (repeated %dx)", sanitized, s.counts[sanitized])
		return
	}
	s.idx[sanitized] = len(s.capture.Warnings)
	s.counts[sanitized] = 1
	s.capture.Warnings = append(s.capture.Warnings, sanitized)
	if s.onNewLocked != nil {
		s.onNewLocked(schema.CheckpointRecord{
			RecordType: "warnings",
			RecordedAt: time.Now().UTC(),
			Warnings:   []string{sanitized},
		})
	}
}

// sanitizeExistingLocked re-runs URI/token sanitization across all recorded warnings (used
// before writing the initial header checkpoint and before final output emission).
func (s *warningSink) sanitizeExistingLocked() {
	for i, w := range s.capture.Warnings {
		s.capture.Warnings[i] = s.redactor.SanitizeWarning(w, s.sensitiveTokens)
	}
}
