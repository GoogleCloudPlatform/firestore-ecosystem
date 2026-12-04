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

package migration

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/telemetry"
	"go.mongodb.org/mongo-driver/bson"
)

const (
	// DLQPhaseBackfill identifies the phase-scoped DLQ file for initial backfill.
	DLQPhaseBackfill = "backfill"
	// DLQPhaseCDC identifies the phase-scoped DLQ file for live CDC replication.
	DLQPhaseCDC = "cdc"
)

// GetPhaseDLQPath returns the phase-scoped DLQ filename for a database pair.
// Single-pair configs use "dlq-<phase>-global.jsonl"; multi-pair configs use
// "dlq-<phase>-pair<N>.jsonl".
func GetPhaseDLQPath(pairCount, pairIndex int, phase string) string {
	if pairCount == 1 {
		return fmt.Sprintf("dlq-%s-global.jsonl", phase)
	}
	return fmt.Sprintf("dlq-%s-pair%d.jsonl", phase, pairIndex)
}

func validateDLQHeaderLine(line string) (isHeader bool, err error) {
	var header struct {
		DLQVersion bson.RawValue `bson:"dlqVersion"`
	}
	if err := bson.UnmarshalExtJSON([]byte(line), false, &header); err != nil || header.DLQVersion.Type == 0 {
		return false, nil
	}
	ver, ok := header.DLQVersion.StringValueOK()
	if !ok {
		return false, fmt.Errorf("unsupported DLQ version of type %s (expected string %q)", header.DLQVersion.Type, DLQVersion)
	}
	if ver != DLQVersion {
		return false, fmt.Errorf("unsupported DLQ version %q (expected %q)", ver, DLQVersion)
	}
	return true, nil
}

// ReadDLQRecordsStreaming streams Extended JSON DLQ records from filePath without
// bufio.Scanner's 64 KB line limit. It validates any dlqVersion header on the
// first non-empty line, skips blank lines, and (when allowCorruptEOF is true)
// tolerates a single trailing corrupt/truncated record at EOF while rejecting
// middle-file corruption.
func ReadDLQRecordsStreaming(
	filePath string,
	allowCorruptEOF bool,
	log *logger.Logger,
	visit func(rawLine string, rec DLQRecord) error,
) error {
	file, err := os.Open(filePath)
	if err != nil {
		return fmt.Errorf("failed to open DLQ file %s: %w", filePath, err)
	}
	defer file.Close()

	reader := bufio.NewReader(file)
	isFirstNonEmpty := true
	lineNum := 0
	var pendingCorruptErr error
	var pendingCorruptLine int

	for atEOF := false; !atEOF; {
		rawBytes, readErr := reader.ReadBytes('\n')
		atEOF = errors.Is(readErr, io.EOF)
		if readErr != nil && !atEOF {
			return fmt.Errorf("error reading DLQ file %s at line %d: %w", filePath, lineNum+1, readErr)
		}
		if len(rawBytes) == 0 {
			continue
		}

		lineNum++
		line := strings.TrimRight(string(rawBytes), "\r\n")
		if strings.TrimSpace(line) == "" {
			continue
		}
		if pendingCorruptErr != nil {
			return fmt.Errorf("corrupted DLQ record at line %d in %s: %w", pendingCorruptLine, filePath, pendingCorruptErr)
		}

		isHeader := false
		var hdrErr error
		if isFirstNonEmpty {
			isFirstNonEmpty = false
			isHeader, hdrErr = validateDLQHeaderLine(line)
		}
		if hdrErr != nil {
			return hdrErr
		}
		if isHeader {
			continue
		}

		var rec DLQRecord
		recErr := bson.UnmarshalExtJSON([]byte(line), false, &rec)
		if recErr != nil && !allowCorruptEOF {
			return fmt.Errorf("corrupted DLQ record at line %d in %s: %w", lineNum, filePath, recErr)
		}
		if recErr != nil {
			pendingCorruptErr = recErr
			pendingCorruptLine = lineNum
			continue
		}

		var visitErr error
		if visit != nil {
			visitErr = visit(line, rec)
		}
		if visitErr != nil {
			return visitErr
		}
	}

	if pendingCorruptErr != nil && hasLogger(log) {
		log.Warnf("DLQ: Skipping truncated/corrupted trailing line %d in %s: %v", pendingCorruptLine, filePath, pendingCorruptErr)
	}

	return nil
}

// DLQLedgerEntry tracks the phase and normalized error category of an unresolved
// failed document in a DLQLedger.
type DLQLedgerEntry struct {
	Phase         string
	ErrorCategory string
}

// DLQLedger maintains an in-memory, thread-safe index of active unresolved DLQ
// document keys and their O(1) category counts. Both a zero-value DLQLedger
// and a nil *DLQLedger receiver are safe to use.
type DLQLedger struct {
	mu      sync.RWMutex
	entries map[string]DLQLedgerEntry
	counts  telemetry.DLQCategoryCounts
}

// NewDLQLedger returns an initialized empty DLQLedger.
func NewDLQLedger() *DLQLedger {
	return &DLQLedger{
		entries: make(map[string]DLQLedgerEntry),
	}
}

// LoadDLQLedger replays a DLQ JSONL file chronologically into a new DLQLedger.
// An empty filePath or missing file (os.ErrNotExist) returns NewDLQLedger(), nil.
func LoadDLQLedger(filePath string, allowCorruptEOF bool, log *logger.Logger) (*DLQLedger, error) {
	if filePath == "" {
		return NewDLQLedger(), nil
	}

	ledger := NewDLQLedger()
	err := ReadDLQRecordsStreaming(filePath, allowCorruptEOF, log, func(_ string, rec DLQRecord) error {
		if rec.ResolvedID != nil {
			ledger.MarkResolved(rec.SourceDB, rec.SourceCollection, rec.ResolvedID)
			return nil
		}
		ledger.MarkFailed(rec.SourceDB, rec.SourceCollection, rec.DocumentID, rec.Phase, rec.ErrorCategory)
		return nil
	})
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return NewDLQLedger(), nil
		}
		return nil, err
	}
	return ledger, nil
}

// MergeTombstonesFromFile streams resolution tombstones (records with non-nil
// ResolvedID) from filePath and removes matching keys from the ledger atomically
// once streaming succeeds. Failure records in filePath are ignored, and missing
// files or empty paths are treated as no-ops.
func (l *DLQLedger) MergeTombstonesFromFile(filePath string, allowCorruptEOF bool, log *logger.Logger) error {
	if l == nil || filePath == "" {
		return nil
	}

	var resolvedKeys []string
	err := ReadDLQRecordsStreaming(filePath, allowCorruptEOF, log, func(_ string, rec DLQRecord) error {
		if rec.ResolvedID != nil {
			resolvedKeys = append(resolvedKeys, MakeDLQKey(rec.SourceDB, rec.SourceCollection, rec.ResolvedID))
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if len(resolvedKeys) == 0 {
		return nil
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	for _, key := range resolvedKeys {
		l.markResolvedKeyLocked(key)
	}
	return nil
}

// MarkFailed records or updates an active failure for the given document key
// and updates O(1) category counts without double-counting repeated failures.
func (l *DLQLedger) MarkFailed(sourceDB, sourceCollection string, documentID interface{}, phase, errorCategory string) {
	if l == nil {
		return
	}

	cat := NormalizeDLQErrorCategory(errorCategory)
	key := MakeDLQKey(sourceDB, sourceCollection, documentID)

	l.mu.Lock()
	defer l.mu.Unlock()
	if l.entries == nil {
		l.entries = make(map[string]DLQLedgerEntry)
	}
	if prev, exists := l.entries[key]; exists {
		l.adjustCategoryCountLocked(prev.ErrorCategory, -1)
	}
	l.entries[key] = DLQLedgerEntry{
		Phase:         phase,
		ErrorCategory: cat,
	}
	l.adjustCategoryCountLocked(cat, 1)
}

// MarkResolved removes an active failure for the given document key, returning
// the prior entry and true if it existed.
func (l *DLQLedger) MarkResolved(sourceDB, sourceCollection string, documentID interface{}) (DLQLedgerEntry, bool) {
	if l == nil {
		return DLQLedgerEntry{}, false
	}

	key := MakeDLQKey(sourceDB, sourceCollection, documentID)
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.markResolvedKeyLocked(key)
}

// Has reports whether the document key currently has an active failure in the ledger.
func (l *DLQLedger) Has(sourceDB, sourceCollection string, documentID interface{}) (DLQLedgerEntry, bool) {
	if l == nil {
		return DLQLedgerEntry{}, false
	}

	key := MakeDLQKey(sourceDB, sourceCollection, documentID)
	l.mu.RLock()
	defer l.mu.RUnlock()
	entry, exists := l.entries[key]
	return entry, exists
}

// Count returns the total number of active unresolved document keys in the ledger.
func (l *DLQLedger) Count() int64 {
	if l == nil {
		return 0
	}

	l.mu.RLock()
	defer l.mu.RUnlock()
	return int64(len(l.entries))
}

// CategoryCounts returns a snapshot of active unresolved document counts by error category.
func (l *DLQLedger) CategoryCounts() telemetry.DLQCategoryCounts {
	if l == nil {
		return telemetry.DLQCategoryCounts{}
	}

	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.counts
}

func (l *DLQLedger) markResolvedKeyLocked(key string) (DLQLedgerEntry, bool) {
	if l.entries == nil {
		return DLQLedgerEntry{}, false
	}
	prev, exists := l.entries[key]
	if !exists {
		return DLQLedgerEntry{}, false
	}
	delete(l.entries, key)
	l.adjustCategoryCountLocked(prev.ErrorCategory, -1)
	return prev, true
}

func (l *DLQLedger) adjustCategoryCountLocked(category string, delta int64) {
	switch category {
	case DLQCategoryTransient:
		l.counts.Transient += delta
	case DLQCategoryPermanent:
		l.counts.Permanent += delta
	default:
		l.counts.Unknown += delta
	}
}
