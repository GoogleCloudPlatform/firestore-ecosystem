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
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/state"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

// DLQVersion represents the current DLQ record schema & reprocessing strategy version
const DLQVersion = "v1"

// ErrDLQWriterClosed is returned when attempting to write to a closed DLQWriter.
var ErrDLQWriterClosed = errors.New("DLQ writer is closed")

func isContextCanceledError(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, context.Canceled) || strings.Contains(err.Error(), "context canceled")
}

func hasLogger(log *logger.Logger) bool {
	return log != nil && log.Logger != nil
}

// DLQRecord represents a single failed document record in the Dead Letter Queue
type DLQRecord struct {
	SourceDB         string      `bson:"sourceDB" json:"sourceDB"`
	SourceCollection string      `bson:"sourceCollection" json:"sourceCollection"`
	DocumentID       interface{} `bson:"documentID" json:"documentID"`
	ResolvedID       interface{} `bson:"resolvedID,omitempty" json:"resolvedID,omitempty"`
	Error            string      `bson:"error,omitempty" json:"error,omitempty"`
	ErrorCategory    string      `bson:"errorCategory,omitempty" json:"errorCategory,omitempty"` // "transient" | "permanent" | "unknown"
	ErrorType        string      `bson:"errorType,omitempty" json:"errorType,omitempty"`         // "connection" | "contention" | "transform" | "invalid_id" | "validation" | "other"
	ErrorMessage     string      `bson:"errorMessage,omitempty" json:"errorMessage,omitempty"`   // Concise, actionable summary; zero credentials or raw payloads
	Phase            string      `bson:"phase" json:"phase"`
	OpType           string      `bson:"opType,omitempty" json:"opType,omitempty"`
	Timestamp        string      `bson:"timestamp" json:"timestamp"`
	EventTime        string      `bson:"eventTime,omitempty" json:"eventTime,omitempty"` // Time when the change event occurred (incremental phase only)
	Document         interface{} `bson:"document,omitempty" json:"document,omitempty"`
}

// DLQWriter provides thread-safe writing of failed documents to a JSONL file
type DLQWriter struct {
	filePath      string
	file          *os.File
	mu            sync.Mutex
	count         int64 // atomic counter for total records written
	failedCount   int64 // atomic counter for failed document records written
	resolvedCount int64 // atomic counter for resolution tombstone records written
	log           *logger.Logger
}

// NewDLQWriter creates a new DLQ writer that appends to the given file path.
// The file is created if it doesn't exist, or appended to if it does.
func NewDLQWriter(filePath string, log *logger.Logger) (*DLQWriter, error) {
	if err := state.EnsureDir(filepath.Dir(filePath)); err != nil {
		return nil, fmt.Errorf("failed to prepare DLQ directory: %w", err)
	}

	file, err := os.OpenFile(filePath, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("failed to open DLQ file %s: %w", filePath, err)
	}

	fileInfo, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("failed to stat DLQ file %s: %w", filePath, err)
	}
	if runtime.GOOS != "windows" && fileInfo.Mode().IsRegular() && fileInfo.Mode().Perm()&0o077 != 0 {
		if chmodErr := file.Chmod(0o600); chmodErr != nil {
			_ = file.Close()
			return nil, fmt.Errorf("failed to restrict permissions on DLQ file %s: %w", filePath, chmodErr)
		}
	}
	// If the file is newly created (size is 0), write the DLQ version header as the first line.
	if fileInfo.Size() == 0 {
		header := map[string]string{"dlqVersion": DLQVersion}
		data, marshalErr := bson.MarshalExtJSON(header, true, false)
		if marshalErr != nil {
			_ = file.Close()
			return nil, fmt.Errorf("failed to marshal DLQ header for %s: %w", filePath, marshalErr)
		}
		data = append(data, '\n')
		if _, writeErr := file.Write(data); writeErr != nil {
			_ = file.Close()
			return nil, fmt.Errorf("failed to write DLQ header to %s: %w", filePath, writeErr)
		}
	}

	if hasLogger(log) {
		log.Infof("DLQ file opened: %s", filePath)
	}

	return &DLQWriter{
		filePath: filePath,
		file:     file,
		log:      log,
	}, nil
}

func formatEventTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.Format(time.RFC3339)
}

func (w *DLQWriter) appendRecord(record DLQRecord, counter *int64, kind, closedKind, closedTarget, idLabel string, id interface{}) error {
	// Use Canonical Extended JSON (canonical=true) so 64-bit integer _id and field values within
	// int32 range serialize with $numberLong instead of being silently narrowed to int32 on read.
	data, marshalErr := bson.MarshalExtJSON(record, true, false)
	if marshalErr != nil {
		if hasLogger(w.log) {
			w.log.Errorf("DLQ: Failed to marshal %s for %s.%s %s=%v: %v", kind, record.SourceDB, record.SourceCollection, idLabel, id, marshalErr)
		}
		return fmt.Errorf("DLQ: failed to marshal %s for %s.%s %s=%v: %w", kind, record.SourceDB, record.SourceCollection, idLabel, id, marshalErr)
	}

	// Append newline for JSONL format
	data = append(data, '\n')

	w.mu.Lock()
	// Thread-Safety Check: If the DLQ writer has been closed (e.g., during active worker shutdown or test cleanup),
	// w.file is nil. Writing to a nil file raises a nil pointer panic. We check this under the lock and abort safely.
	if w.file == nil {
		w.mu.Unlock()
		if hasLogger(w.log) {
			w.log.Warnf("DLQ: Attempted to write %s a closed DLQ writer [db=%s, collection=%s, %s=%v]", closedTarget, record.SourceDB, record.SourceCollection, idLabel, id)
		}
		return fmt.Errorf("%w: cannot write %s for %s.%s %s=%v", ErrDLQWriterClosed, closedKind, record.SourceDB, record.SourceCollection, idLabel, id)
	}
	_, writeErr := w.file.Write(data)
	if writeErr == nil {
		atomic.AddInt64(counter, 1)
		atomic.AddInt64(&w.count, 1)
	}
	w.mu.Unlock()

	if writeErr != nil {
		if hasLogger(w.log) {
			w.log.Errorf("DLQ: Failed to write %s for %s.%s %s=%v: %v", kind, record.SourceDB, record.SourceCollection, idLabel, id, writeErr)
		}
		return fmt.Errorf("DLQ: failed to write %s for %s.%s %s=%v: %w", kind, record.SourceDB, record.SourceCollection, idLabel, id, writeErr)
	}
	return nil
}

// WriteFailed appends a failed document record to the DLQ file.
// This method is safe to call from multiple goroutines.
func (w *DLQWriter) WriteFailed(sourceDB, sourceCollection string, documentID interface{}, err error, phase, opType string, document interface{}, eventTime time.Time) error {
	if isContextCanceledError(err) {
		return nil
	}

	var errStr string
	if err != nil {
		errStr = err.Error()
	}

	record := DLQRecord{
		SourceDB:         sourceDB,
		SourceCollection: sourceCollection,
		DocumentID:       documentID,
		Error:            errStr,
		Phase:            phase,
		OpType:           opType,
		Timestamp:        time.Now().Format(time.RFC3339),
		EventTime:        formatEventTime(eventTime),
		Document:         document,
	}

	if writeErr := w.appendRecord(record, &w.failedCount, "record", "failed record", "to", "_id", documentID); writeErr != nil {
		return writeErr
	}

	if hasLogger(w.log) {
		w.log.Warnf("DLQ: Document written to dead letter queue [db=%s, collection=%s, _id=%v, phase=%s, opType=%s, error=%v]",
			sourceDB, sourceCollection, documentID, phase, opType, err)
	}
	return nil
}

// WriteResolved appends a resolution/tombstone record to the DLQ file.
// This indicates a previously failed document ID has now been successfully replicated.
func (w *DLQWriter) WriteResolved(sourceDB, sourceCollection string, documentID interface{}, phase string, eventTime time.Time) error {
	record := DLQRecord{
		SourceDB:         sourceDB,
		SourceCollection: sourceCollection,
		ResolvedID:       documentID,
		Phase:            phase,
		Timestamp:        time.Now().Format(time.RFC3339),
		EventTime:        formatEventTime(eventTime),
	}

	if writeErr := w.appendRecord(record, &w.resolvedCount, "resolution record", "resolution record", "resolution to", "resolved_id", documentID); writeErr != nil {
		return writeErr
	}

	if hasLogger(w.log) {
		w.log.Infof("DLQ: Resolution record written to dead letter queue [db=%s, collection=%s, resolved_id=%v, phase=%s]",
			sourceDB, sourceCollection, documentID, phase)
	}
	return nil
}

// Count returns the total number of records written to this DLQ file.
func (w *DLQWriter) Count() int64 {
	return atomic.LoadInt64(&w.count)
}

// failedAndResolvedCounts returns the atomic counts of failed document records
// and resolution tombstones written through this DLQWriter.
func (w *DLQWriter) failedAndResolvedCounts() (failed, resolved int64) {
	if w == nil {
		return 0, 0
	}
	return atomic.LoadInt64(&w.failedCount), atomic.LoadInt64(&w.resolvedCount)
}

// FilePath returns the file path of this DLQ writer.
func (w *DLQWriter) FilePath() string {
	return w.filePath
}

// WriteRawLine appends a raw JSON line string directly to the DLQ file.
func (w *DLQWriter) WriteRawLine(line string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		return ErrDLQWriterClosed
	}
	_, err := w.file.Write([]byte(line + "\n"))
	if err == nil {
		atomic.AddInt64(&w.count, 1)
	}
	return err
}

// Close flushes and closes the DLQ file, logging a summary.
func (w *DLQWriter) Close() {
	if w == nil {
		return
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if w.file == nil {
		return
	}

	if err := w.file.Sync(); err != nil && hasLogger(w.log) {
		w.log.Errorf("DLQ: Failed to sync file %s: %v", w.filePath, err)
	}

	if err := w.file.Close(); err != nil && hasLogger(w.log) {
		w.log.Errorf("DLQ: Failed to close file %s: %v", w.filePath, err)
	}

	w.file = nil

	failed := atomic.LoadInt64(&w.failedCount)
	resolved := atomic.LoadInt64(&w.resolvedCount)
	unresolved := max(int64(0), failed-resolved)
	if hasLogger(w.log) {
		switch {
		case unresolved > 0 && resolved > 0:
			w.log.Warnf("DLQ: %d unresolved failed documents written to %s (failed: %d, resolved: %d)", unresolved, w.filePath, failed, resolved)
		case unresolved > 0:
			w.log.Warnf("DLQ: %d failed documents written to %s", unresolved, w.filePath)
		case resolved > 0:
			w.log.Infof("DLQ: No unresolved failed documents (failed: %d, resolved: %d, file: %s)", failed, resolved, w.filePath)
		default:
			w.log.Infof("DLQ: No failed documents (file: %s)", w.filePath)
		}
	}
}

// NopDLQWriter is a no-op DLQ writer that discards all records.
// Used as a safe default when DLQ is not configured.
type NopDLQWriter struct{}

// WriteFailed is a no-op for NopDLQWriter.
func (w *NopDLQWriter) WriteFailed(sourceDB, sourceCollection string, documentID interface{}, err error, phase, opType string, document interface{}, eventTime time.Time) error {
	return nil
}

// WriteResolved is a no-op for NopDLQWriter.
func (w *NopDLQWriter) WriteResolved(sourceDB, sourceCollection string, documentID interface{}, phase string, eventTime time.Time) error {
	return nil
}

// FilePath returns empty string for NopDLQWriter.
func (w *NopDLQWriter) FilePath() string { return "" }

// Count always returns 0 for NopDLQWriter.
func (w *NopDLQWriter) Count() int64 { return 0 }

// Close is a no-op for NopDLQWriter.
func (w *NopDLQWriter) Close() {}

// DLQ is the interface that both DLQWriter and NopDLQWriter implement.
type DLQ interface {
	WriteFailed(sourceDB, sourceCollection string, documentID interface{}, err error, phase, opType string, document interface{}, eventTime time.Time) error
	WriteResolved(sourceDB, sourceCollection string, documentID interface{}, phase string, eventTime time.Time) error
	Count() int64
	Close()
	FilePath() string
}

// PopulateActiveFailedIDs reads the DLQ file and populates a map with active failed document IDs.
// It parses the file chronologically, letting resolutions delete previous failures.
func PopulateActiveFailedIDs(dlqPath string, log *logger.Logger) (map[string]string, error) {
	activeMap := make(map[string]string)
	if dlqPath == "" {
		return activeMap, nil
	}

	err := ReadDLQRecordsStreaming(dlqPath, true, log, func(_ string, record DLQRecord) error {
		if record.ResolvedID != nil {
			uniqueKey := MakeDLQKey(record.SourceDB, record.SourceCollection, record.ResolvedID)
			delete(activeMap, uniqueKey)
		} else {
			uniqueKey := MakeDLQKey(record.SourceDB, record.SourceCollection, record.DocumentID)
			activeMap[uniqueKey] = record.Phase
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return activeMap, nil
		}
		return nil, fmt.Errorf("error reading DLQ file during pre-scan: %w", err)
	}

	if !hasLogger(log) {
		return activeMap, nil
	}
	if len(activeMap) == 0 {
		log.Info("DLQ pre-scan findings: 0 active failed IDs found")
		return activeMap, nil
	}

	phaseCounts := make(map[string]int)
	nsCounts := make(map[string]int)
	for key, phase := range activeMap {
		phaseCounts[phase]++
		parts := strings.SplitN(key, ":", 3)
		if len(parts) >= 2 {
			nsCounts[parts[0]+"."+parts[1]]++
		}
	}

	log.Infof("DLQ pre-scan findings: active failed IDs count = %d [phase breakdown: %s] [namespace breakdown: %s]",
		len(activeMap),
		formatSortedCounts(phaseCounts),
		formatSortedCounts(nsCounts),
	)

	return activeMap, nil
}

func formatSortedCounts(counts map[string]int) string {
	keys := make([]string, 0, len(counts))
	for k := range counts {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s: %d", k, counts[k]))
	}
	return strings.Join(parts, ", ")
}

// CountQueuedBackfillFailures returns the number of documents in the queue file at dlqPath that
// failed during the backfill (phase "initial") and have not been resolved since. A file that
// does not exist counts as zero. It returns an error when the file cannot be read.
func CountQueuedBackfillFailures(dlqPath string, log *logger.Logger) (int, error) {
	active, err := PopulateActiveFailedIDs(dlqPath, log)
	if err != nil {
		return 0, err
	}
	count := 0
	for _, phase := range active {
		if phase == "initial" {
			count++
		}
	}
	return count, nil
}

// SerializeID converts any document ID type into a deterministic unique string.
// Optimizes standard ObjectID and string types to bypass CPU allocations.
func SerializeID(id interface{}) string {
	if id == nil {
		return "nil"
	}
	switch val := id.(type) {
	case string:
		return "s:" + val
	case primitive.ObjectID:
		return "o:" + val.Hex()
	default:
		data, err := bson.Marshal(bson.M{"id": id})
		if err == nil {
			return string(data)
		}
		return fmt.Sprintf("v:%v", id)
	}
}

// MakeDLQKey constructs a deterministic unique key for a document ID within a collection.
func MakeDLQKey(dbName, collName string, docID interface{}) string {
	return dbName + ":" + collName + ":" + SerializeID(docID)
}

// HasActiveFailedRecords checks if the DLQ file exists and contains any unresolved failed records.
func HasActiveFailedRecords(filePath string) (bool, error) {
	ledger, err := LoadDLQLedger(filePath, true, nil)
	if err != nil {
		return false, err
	}
	return ledger.Count() > 0, nil
}

// BackupAndClearDLQ renames the DLQ file if it exists and contains unresolved failed records, appending a timestamp to preserve history.
func BackupAndClearDLQ(filePath string, log *logger.Logger) error {
	hasFailed, err := HasActiveFailedRecords(filePath)
	if err != nil {
		return err
	}
	if !hasFailed {
		return nil
	}
	backupPath := fmt.Sprintf("%s.backup-%s", filePath, time.Now().Format("20060102-150405"))
	if hasLogger(log) {
		log.Infof("DLQ: Active failures from a previous interrupted run found. Backing up DLQ file to %s and starting fresh.", backupPath)
	}
	if err := os.Rename(filePath, backupPath); err != nil {
		return fmt.Errorf("DLQ: failed to backup DLQ file from %s to %s: %w", filePath, backupPath, err)
	}
	return nil
}
