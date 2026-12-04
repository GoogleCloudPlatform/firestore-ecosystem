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
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/telemetry"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

func collectStreamIDs(path string, allowCorruptEOF bool, log *logger.Logger) ([]any, error) {
	var ids []any
	err := ReadDLQRecordsStreaming(path, allowCorruptEOF, log, func(_ string, rec DLQRecord) error {
		ids = append(ids, rec.DocumentID)
		return nil
	})
	return ids, err
}

func TestGetPhaseDLQPath(t *testing.T) {
	cases := []struct {
		name      string
		pairCount int
		pairIndex int
		phase     string
		want      string
	}{
		{name: "single pair backfill", pairCount: 1, pairIndex: 0, phase: DLQPhaseBackfill, want: "dlq-backfill-global.jsonl"},
		{name: "single pair cdc", pairCount: 1, pairIndex: 0, phase: DLQPhaseCDC, want: "dlq-cdc-global.jsonl"},
		{name: "multi pair 0 backfill", pairCount: 2, pairIndex: 0, phase: DLQPhaseBackfill, want: "dlq-backfill-pair0.jsonl"},
		{name: "multi pair 1 cdc", pairCount: 2, pairIndex: 1, phase: DLQPhaseCDC, want: "dlq-cdc-pair1.jsonl"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := GetPhaseDLQPath(tc.pairCount, tc.pairIndex, tc.phase); got != tc.want {
				t.Errorf("GetPhaseDLQPath(%d, %d, %q) = %q, want %q", tc.pairCount, tc.pairIndex, tc.phase, got, tc.want)
			}
		})
	}
}

func TestReadDLQRecordsStreaming_RecordRoundTripAndOmitEmpty(t *testing.T) {
	legacyRec := DLQRecord{
		SourceDB:         "appdb",
		SourceCollection: "orders",
		DocumentID:       "doc-legacy",
		Error:            "timeout",
		Phase:            "initial",
		Timestamp:        "2026-12-01T00:00:00Z",
	}
	legacyBytes, err := bson.MarshalExtJSON(legacyRec, false, false)
	if err != nil {
		t.Fatalf("MarshalExtJSON(legacyRec): %v", err)
	}
	legacyJSON := string(legacyBytes)
	for _, omittedKey := range []string{`"errorCategory"`, `"errorType"`, `"errorMessage"`} {
		if strings.Contains(legacyJSON, omittedKey) {
			t.Fatalf("expected %s to be omitted from empty DLQRecord, got %s", omittedKey, legacyJSON)
		}
	}

	classifiedRec := DLQRecord{
		SourceDB:         "appdb",
		SourceCollection: "orders",
		DocumentID:       "doc-classified",
		Error:            "rpc error: code = Unavailable",
		ErrorCategory:    DLQCategoryTransient,
		ErrorType:        DLQErrorTypeConnection,
		ErrorMessage:     "Transient connection/timeout/unavailability error; re-run -mode=retry-dlq -dlq-error-category=transient.",
		Phase:            "initial",
		Timestamp:        "2026-12-01T00:00:01Z",
	}

	dlqPath := filepath.Join(t.TempDir(), "roundtrip.jsonl")
	mustWriteDLQRecords(t, dlqPath, true, legacyRec, classifiedRec)

	var got []DLQRecord
	if err := ReadDLQRecordsStreaming(dlqPath, false, newDiscardLogger(), func(_ string, rec DLQRecord) error {
		got = append(got, rec)
		return nil
	}); err != nil {
		t.Fatalf("ReadDLQRecordsStreaming: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("len(got) = %d, want 2", len(got))
	}
	if got[0].ErrorCategory != "" || got[0].ErrorType != "" || got[0].ErrorMessage != "" {
		t.Errorf("legacy record classification fields = (%q, %q, %q), want empty", got[0].ErrorCategory, got[0].ErrorType, got[0].ErrorMessage)
	}
	if got[1].ErrorCategory != DLQCategoryTransient || got[1].ErrorType != DLQErrorTypeConnection || got[1].ErrorMessage != classifiedRec.ErrorMessage {
		t.Errorf("classified record = %+v, want category=%q type=%q msg=%q", got[1], DLQCategoryTransient, DLQErrorTypeConnection, classifiedRec.ErrorMessage)
	}
}

func TestReadDLQRecordsStreaming_LargeRecordsAndLineEndings(t *testing.T) {
	rec128KB := DLQRecord{
		SourceDB:         "appdb",
		SourceCollection: "blobs",
		DocumentID:       "doc-128kb",
		Error:            "err",
		Phase:            "initial",
		Timestamp:        "2026-12-01T00:00:00Z",
		Document:         bson.D{{Key: "_id", Value: "doc-128kb"}, {Key: "pad", Value: strings.Repeat("a", 128*1024)}},
	}
	rec1200KB := DLQRecord{
		SourceDB:         "appdb",
		SourceCollection: "blobs",
		DocumentID:       "doc-1.2mb",
		Error:            "err",
		Phase:            "initial",
		Timestamp:        "2026-12-01T00:00:01Z",
		Document:         bson.D{{Key: "_id", Value: "doc-1.2mb"}, {Key: "pad", Value: strings.Repeat("b", 1200*1024)}},
	}

	line1, err := bson.MarshalExtJSON(rec128KB, false, false)
	if err != nil {
		t.Fatalf("MarshalExtJSON(128KB): %v", err)
	}
	line2, err := bson.MarshalExtJSON(rec1200KB, false, false)
	if err != nil {
		t.Fatalf("MarshalExtJSON(1.2MB): %v", err)
	}

	dlqPath := filepath.Join(t.TempDir(), "large.jsonl")
	// Mix CRLF, blank line, and no trailing newline at EOF.
	content := "{\"dlqVersion\":\"v1\"}\r\n" + string(line1) + "\r\n   \r\n" + string(line2)
	mustWriteFile(t, dlqPath, []byte(content))

	var visitedIDs []interface{}
	var rawLines []string
	if err := ReadDLQRecordsStreaming(dlqPath, false, newDiscardLogger(), func(rawLine string, rec DLQRecord) error {
		visitedIDs = append(visitedIDs, rec.DocumentID)
		rawLines = append(rawLines, rawLine)
		return nil
	}); err != nil {
		t.Fatalf("ReadDLQRecordsStreaming: %v", err)
	}

	if len(visitedIDs) != 2 {
		t.Fatalf("visited count = %d, want 2", len(visitedIDs))
	}
	if visitedIDs[0] != "doc-128kb" || visitedIDs[1] != "doc-1.2mb" {
		t.Errorf("visitedIDs = %v, want [doc-128kb doc-1.2mb]", visitedIDs)
	}
	for i, rl := range rawLines {
		if strings.HasSuffix(rl, "\r") || strings.HasSuffix(rl, "\n") {
			t.Errorf("rawLines[%d] has trailing CR/LF", i)
		}
	}
}

func TestReadDLQRecordsStreaming_VersionsAndMissingFiles(t *testing.T) {
	t.Run("missing file returns os.ErrNotExist", func(t *testing.T) {
		missingPath := filepath.Join(t.TempDir(), "does-not-exist.jsonl")
		err := ReadDLQRecordsStreaming(missingPath, true, newDiscardLogger(), nil)
		if !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("err = %v, want errors.Is(os.ErrNotExist)", err)
		}
	})

	for _, tc := range []struct {
		name    string
		content string
	}{
		{name: "empty file succeeds with zero visits", content: ""},
		{name: "blank lines only succeeds with zero visits", content: "\n  \r\n"},
		{name: "header only succeeds with zero visits", content: "{\"dlqVersion\":\"v1\"}\n"},
		{name: "header only without trailing newline succeeds with zero visits", content: "{\"dlqVersion\":\"v1\"}"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "file.jsonl")
			mustWriteFile(t, p, []byte(tc.content))
			ids, err := collectStreamIDs(p, false, newDiscardLogger())
			if err != nil {
				t.Fatalf("ReadDLQRecordsStreaming: %v", err)
			}
			if len(ids) != 0 {
				t.Errorf("visited = %v, want empty", ids)
			}
		})
	}

	t.Run("headerless legacy file visits record", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "legacy.jsonl")
		mustWriteDLQRecords(t, p, false, DLQRecord{
			SourceDB:         "db",
			SourceCollection: "coll",
			DocumentID:       "legacy-1",
			Phase:            "initial",
			Timestamp:        "2026-12-01T00:00:00Z",
		})
		ids, err := collectStreamIDs(p, false, newDiscardLogger())
		if err != nil {
			t.Fatalf("ReadDLQRecordsStreaming: %v", err)
		}
		if len(ids) != 1 || ids[0] != "legacy-1" {
			t.Errorf("ids = %v, want [legacy-1]", ids)
		}
	})

	validRecordLine := `{"sourceDB":"db","sourceCollection":"coll","documentID":"id1","phase":"initial","timestamp":"2026-12-01T00:00:00Z"}`
	for _, tc := range []struct {
		name       string
		headerLine string
		wantErrSub string
	}{
		{
			name:       "unsupported string version v999",
			headerLine: `{"dlqVersion":"v999"}`,
			wantErrSub: `unsupported DLQ version "v999" (expected "v1")`,
		},
		{
			name:       "numeric dlqVersion",
			headerLine: `{"dlqVersion":2}`,
			wantErrSub: "unsupported DLQ version",
		},
		{
			name:       "explicit null dlqVersion",
			headerLine: `{"dlqVersion":null}`,
			wantErrSub: "unsupported DLQ version",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "badver.jsonl")
			mustWriteFile(t, p, []byte(tc.headerLine+"\n"+validRecordLine+"\n"))
			ids, err := collectStreamIDs(p, true, newDiscardLogger())
			if err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
			if !strings.Contains(err.Error(), tc.wantErrSub) {
				t.Errorf("err = %q, want substring %q", err.Error(), tc.wantErrSub)
			}
			if len(ids) != 0 {
				t.Errorf("visit callback was invoked on invalid header: %v", ids)
			}
		})
	}
}

func TestReadDLQRecordsStreaming_CorruptionAndCallbacks(t *testing.T) {
	validLine := `{"sourceDB":"db","sourceCollection":"coll","documentID":"ok-1","phase":"initial","timestamp":"2026-12-01T00:00:00Z"}`
	validLine2 := `{"sourceDB":"db","sourceCollection":"coll","documentID":"ok-2","phase":"initial","timestamp":"2026-12-01T00:00:01Z"}`
	secretTruncated := `{"sourceDB":"db","documentID":"secret-customer-payload-999","broken":`

	for _, tc := range []struct {
		name    string
		content string
	}{
		{
			name:    "truncated EOF without newline",
			content: "{\"dlqVersion\":\"v1\"}\n" + validLine + "\n" + secretTruncated,
		},
		{
			name:    "corrupt final line with newline and trailing blanks",
			content: "{\"dlqVersion\":\"v1\"}\n" + validLine + "\n" + secretTruncated + "\n  \n\t\n",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "corrupt_eof.jsonl")
			mustWriteFile(t, p, []byte(tc.content))

			log, buf := newBufferedLogger()
			visited, err := collectStreamIDs(p, true, log)
			if err != nil {
				t.Fatalf("allowCorruptEOF=true returned error: %v", err)
			}
			if len(visited) != 1 || visited[0] != "ok-1" {
				t.Errorf("visited = %v, want [ok-1]", visited)
			}
			logOut := buf.String()
			if !strings.Contains(logOut, "line 3") || !strings.Contains(logOut, p) {
				t.Errorf("expected warning mentioning line 3 and path %s, got %q", p, logOut)
			}
			if strings.Contains(logOut, "secret-customer-payload-999") {
				t.Errorf("warning log leaked raw line payload: %q", logOut)
			}

			if err := ReadDLQRecordsStreaming(p, false, newDiscardLogger(), nil); err == nil {
				t.Fatal("allowCorruptEOF=false succeeded on corrupt EOF, want error")
			}
		})
	}

	t.Run("corrupt middle line fails even when allowCorruptEOF is true", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "corrupt_mid.jsonl")
		content := "{\"dlqVersion\":\"v1\"}\n" + validLine + "\n" + secretTruncated + "\n" + validLine2 + "\n"
		mustWriteFile(t, p, []byte(content))

		for _, allowEOF := range []bool{true, false} {
			visited, err := collectStreamIDs(p, allowEOF, newDiscardLogger())
			if err == nil {
				t.Fatalf("allowCorruptEOF=%v succeeded on middle corruption, want error", allowEOF)
			}
			if len(visited) != 1 || visited[0] != "ok-1" {
				t.Errorf("allowCorruptEOF=%v visited = %v, want [ok-1] (must fail before visiting ok-2)", allowEOF, visited)
			}
		}
	})

	t.Run("callback error aborts immediately and nil log or visit never panics", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "callback.jsonl")
		content := "{\"dlqVersion\":\"v1\"}\n" + validLine + "\n" + validLine2 + "\n" + secretTruncated
		mustWriteFile(t, p, []byte(content))

		sentinel := errors.New("stop early")
		visits := 0
		err := ReadDLQRecordsStreaming(p, true, nil, func(_ string, _ DLQRecord) error {
			visits++
			return sentinel
		})
		if !errors.Is(err, sentinel) {
			t.Fatalf("err = %v, want sentinel", err)
		}
		if visits != 1 {
			t.Errorf("visits = %d, want 1", visits)
		}

		if err := ReadDLQRecordsStreaming(p, true, nil, nil); err != nil {
			t.Fatalf("nil log + nil visit returned error: %v", err)
		}
	})
}

func TestDLQLedger_LifecycleAndInvariants(t *testing.T) {
	t.Run("empty path and missing file return initialized non-nil ledger", func(t *testing.T) {
		for _, p := range []string{"", filepath.Join(t.TempDir(), "missing.jsonl")} {
			ledger, err := LoadDLQLedger(p, true, newDiscardLogger())
			if err != nil {
				t.Fatalf("LoadDLQLedger(%q) error = %v, want nil", p, err)
			}
			if ledger == nil {
				t.Fatalf("LoadDLQLedger(%q) returned nil ledger", p)
			}
			if ledger.Count() != 0 {
				t.Errorf("Count() = %d, want 0", ledger.Count())
			}
			ledger.MarkFailed("db", "coll", "id1", DLQPhaseBackfill, DLQCategoryTransient)
			if ledger.Count() != 1 {
				t.Errorf("Count() after MarkFailed = %d, want 1", ledger.Count())
			}
		}
	})

	t.Run("chronological transitions, legacy records, and diverse BSON IDs", func(t *testing.T) {
		oid := primitive.NewObjectID()
		bigIntID := int64(9876543210)
		if bigIntID <= math.MaxInt32 {
			t.Fatalf("test assumption failed: %d must be > MaxInt32", bigIntID)
		}
		compositeID := bson.D{{Key: "tenant", Value: "acme"}, {Key: "seq", Value: int32(42)}}

		records := []DLQRecord{
			// fail(transient) -> resolve -> fail(permanent) -> fail(transient) on "doc-cycle"
			{SourceDB: "db", SourceCollection: "c", DocumentID: "doc-cycle", ErrorCategory: DLQCategoryTransient, Phase: "initial", Timestamp: "2026-12-01T00:00:00Z"},
			{SourceDB: "db", SourceCollection: "c", ResolvedID: "doc-cycle", Phase: "cdc", Timestamp: "2026-12-01T00:00:01Z"},
			{SourceDB: "db", SourceCollection: "c", DocumentID: "doc-cycle", ErrorCategory: DLQCategoryPermanent, Phase: "initial", Timestamp: "2026-12-01T00:00:02Z"},
			{SourceDB: "db", SourceCollection: "c", DocumentID: "doc-cycle", ErrorCategory: DLQCategoryTransient, Phase: "cdc", Timestamp: "2026-12-01T00:00:03Z"},
			// legacy record omitting errorCategory -> unknown
			{SourceDB: "db", SourceCollection: "c", DocumentID: oid, Phase: "initial", Timestamp: "2026-12-01T00:00:04Z"},
			// int64 > MaxInt32 round-trip via Relaxed Extended JSON
			{SourceDB: "db", SourceCollection: "c", DocumentID: bigIntID, ErrorCategory: DLQCategoryPermanent, Phase: "initial", Timestamp: "2026-12-01T00:00:05Z"},
			// composite bson.D _id
			{SourceDB: "db", SourceCollection: "c", DocumentID: compositeID, ErrorCategory: DLQCategoryPermanent, Phase: "initial", Timestamp: "2026-12-01T00:00:06Z"},
			// nil _id (e.g. missing _id failure)
			{SourceDB: "db", SourceCollection: "c", DocumentID: nil, ErrorCategory: DLQCategoryPermanent, Phase: "initial", Timestamp: "2026-12-01T00:00:07Z"},
		}

		p := filepath.Join(t.TempDir(), "lifecycle.jsonl")
		mustWriteDLQRecords(t, p, true, records...)

		ledger, err := LoadDLQLedger(p, true, newDiscardLogger())
		if err != nil {
			t.Fatalf("LoadDLQLedger: %v", err)
		}

		if got := ledger.Count(); got != 5 {
			t.Fatalf("Count() = %d, want 5", got)
		}
		wantCounts := telemetry.DLQCategoryCounts{Transient: 1, Permanent: 3, Unknown: 1}
		if got := ledger.CategoryCounts(); got != wantCounts {
			t.Fatalf("CategoryCounts() = %+v, want %+v", got, wantCounts)
		}

		for _, tc := range []struct {
			name     string
			id       interface{}
			wantCat  string
			wantPhas string
		}{
			{name: "string cycle", id: "doc-cycle", wantCat: DLQCategoryTransient, wantPhas: "cdc"},
			{name: "ObjectID legacy", id: oid, wantCat: DLQCategoryUnknown, wantPhas: "initial"},
			{name: "int64 > MaxInt32", id: bigIntID, wantCat: DLQCategoryPermanent, wantPhas: "initial"},
			{name: "composite bson.D", id: compositeID, wantCat: DLQCategoryPermanent, wantPhas: "initial"},
			{name: "nil _id", id: nil, wantCat: DLQCategoryPermanent, wantPhas: "initial"},
		} {
			entry, ok := ledger.Has("db", "c", tc.id)
			if !ok {
				t.Errorf("Has(%s) = false, want true", tc.name)
				continue
			}
			if entry.ErrorCategory != tc.wantCat || entry.Phase != tc.wantPhas {
				t.Errorf("Has(%s) = %+v, want category=%q phase=%q", tc.name, entry, tc.wantCat, tc.wantPhas)
			}
		}

		if prev, ok := ledger.MarkResolved("db", "c", bigIntID); !ok || prev.ErrorCategory != DLQCategoryPermanent {
			t.Errorf("MarkResolved(int64) = (%+v, %v), want permanent/true", prev, ok)
		}
		if _, ok := ledger.MarkResolved("db", "c", bigIntID); ok {
			t.Error("second MarkResolved(int64) returned true, want false")
		}
		if got := ledger.Count(); got != 4 {
			t.Errorf("Count() after resolve = %d, want 4", got)
		}
		wantAfterResolve := telemetry.DLQCategoryCounts{Transient: 1, Permanent: 2, Unknown: 1}
		if got := ledger.CategoryCounts(); got != wantAfterResolve {
			t.Errorf("CategoryCounts() after resolve = %+v, want %+v", got, wantAfterResolve)
		}
	})

	validLine := `{"sourceDB":"db","sourceCollection":"coll","documentID":"ok-1","errorCategory":"transient","phase":"initial","timestamp":"2026-12-01T00:00:00Z"}`
	validLine2 := `{"sourceDB":"db","sourceCollection":"coll","documentID":"ok-2","errorCategory":"permanent","phase":"initial","timestamp":"2026-12-01T00:00:01Z"}`

	for _, tc := range []struct {
		name    string
		content string
	}{
		{
			name:    "unsupported dlqVersion returns nil ledger and error",
			content: "{\"dlqVersion\":\"v999\"}\n" + validLine + "\n",
		},
		{
			name:    "middle-file corruption returns nil ledger and error",
			content: "{\"dlqVersion\":\"v1\"}\n" + validLine + "\n{\"broken\":\n" + validLine2 + "\n",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(t.TempDir(), "invalid.jsonl")
			mustWriteFile(t, p, []byte(tc.content))
			ledger, err := LoadDLQLedger(p, true, newDiscardLogger())
			if err == nil || ledger != nil {
				t.Fatalf("LoadDLQLedger = (%v, %v), want (nil, non-nil error)", ledger, err)
			}
		})
	}

	t.Run("truncated EOF respects allowCorruptEOF flag", func(t *testing.T) {
		p := filepath.Join(t.TempDir(), "trunceof.jsonl")
		content := "{\"dlqVersion\":\"v1\"}\n" + validLine + "\n{\"sourceDB\":\"db\",\"broken\":"
		mustWriteFile(t, p, []byte(content))

		ledgerStrict, errStrict := LoadDLQLedger(p, false, newDiscardLogger())
		if errStrict == nil || ledgerStrict != nil {
			t.Fatalf("LoadDLQLedger(allowCorruptEOF=false) = (%v, %v), want (nil, non-nil error)", ledgerStrict, errStrict)
		}

		ledgerAllow, errAllow := LoadDLQLedger(p, true, newDiscardLogger())
		if errAllow != nil || ledgerAllow == nil {
			t.Fatalf("LoadDLQLedger(allowCorruptEOF=true) = (%v, %v), want (non-nil, nil)", ledgerAllow, errAllow)
		}
		if ledgerAllow.Count() != 1 {
			t.Errorf("Count() = %d, want 1", ledgerAllow.Count())
		}
		if _, ok := ledgerAllow.Has("db", "coll", "ok-1"); !ok {
			t.Error("expected preceding record ok-1 to load cleanly")
		}
	})
}

func TestDLQLedger_MergeTombstonesFromFile(t *testing.T) {
	t.Run("applies tombstones and ignores CDC failures", func(t *testing.T) {
		ledger := NewDLQLedger()
		ledger.MarkFailed("db", "coll", "id-resolved-in-cdc", DLQPhaseBackfill, DLQCategoryTransient)
		ledger.MarkFailed("db", "coll", "id-still-failing", DLQPhaseBackfill, DLQCategoryPermanent)

		cdcPath := filepath.Join(t.TempDir(), "dlq-cdc-global.jsonl")
		mustWriteDLQRecords(t, cdcPath, true,
			DLQRecord{SourceDB: "db", SourceCollection: "coll", ResolvedID: "id-resolved-in-cdc", Phase: "cdc", Timestamp: "2026-12-01T00:00:00Z"},
			DLQRecord{SourceDB: "db", SourceCollection: "coll", DocumentID: "id-new-cdc-failure", Error: "err", ErrorCategory: "transient", Phase: "cdc", Timestamp: "2026-12-01T00:00:01Z"},
		)

		if err := ledger.MergeTombstonesFromFile(cdcPath, true, newDiscardLogger()); err != nil {
			t.Fatalf("MergeTombstonesFromFile: %v", err)
		}

		if _, ok := ledger.Has("db", "coll", "id-resolved-in-cdc"); ok {
			t.Error("expected id-resolved-in-cdc to be removed from ledger")
		}
		if _, ok := ledger.Has("db", "coll", "id-still-failing"); !ok {
			t.Error("expected id-still-failing to remain in ledger")
		}
		if _, ok := ledger.Has("db", "coll", "id-new-cdc-failure"); ok {
			t.Error("CDC failure record must NOT be added to backfill ledger")
		}
		if got := ledger.Count(); got != 1 {
			t.Errorf("Count() = %d, want 1", got)
		}
		if got := ledger.CategoryCounts(); got != (telemetry.DLQCategoryCounts{Permanent: 1}) {
			t.Errorf("CategoryCounts() = %+v, want {Permanent:1}", got)
		}
	})

	t.Run("missing file and empty path are no-ops", func(t *testing.T) {
		ledger := NewDLQLedger()
		ledger.MarkFailed("db", "coll", "id-1", DLQPhaseBackfill, DLQCategoryTransient)

		if err := ledger.MergeTombstonesFromFile("", true, newDiscardLogger()); err != nil {
			t.Fatalf("MergeTombstonesFromFile(\"\"): %v", err)
		}
		if err := ledger.MergeTombstonesFromFile(filepath.Join(t.TempDir(), "missing.jsonl"), true, newDiscardLogger()); err != nil {
			t.Fatalf("MergeTombstonesFromFile(missing): %v", err)
		}
		if ledger.Count() != 1 {
			t.Errorf("Count() = %d, want 1", ledger.Count())
		}
	})

	t.Run("failures-only CDC file with zero tombstones leaves ledger unchanged", func(t *testing.T) {
		ledger := NewDLQLedger()
		ledger.MarkFailed("db", "coll", "id-1", DLQPhaseBackfill, DLQCategoryTransient)

		cdcPath := filepath.Join(t.TempDir(), "failures_only_cdc.jsonl")
		mustWriteDLQRecords(t, cdcPath, true,
			DLQRecord{SourceDB: "db", SourceCollection: "coll", DocumentID: "id-1", Error: "err", ErrorCategory: "permanent", Phase: "cdc", Timestamp: "2026-12-01T00:00:00Z"},
			DLQRecord{SourceDB: "db", SourceCollection: "coll", DocumentID: "id-cdc-only", Error: "err", ErrorCategory: "transient", Phase: "cdc", Timestamp: "2026-12-01T00:00:01Z"},
		)

		if err := ledger.MergeTombstonesFromFile(cdcPath, true, newDiscardLogger()); err != nil {
			t.Fatalf("MergeTombstonesFromFile: %v", err)
		}
		if ledger.Count() != 1 {
			t.Errorf("Count() = %d, want 1", ledger.Count())
		}
		if got := ledger.CategoryCounts(); got != (telemetry.DLQCategoryCounts{Transient: 1}) {
			t.Errorf("CategoryCounts() = %+v, want {Transient:1}", got)
		}
	})

	t.Run("middle-file corruption leaves ledger completely unchanged", func(t *testing.T) {
		ledger := NewDLQLedger()
		ledger.MarkFailed("db", "coll", "id-1", DLQPhaseBackfill, DLQCategoryTransient)
		ledger.MarkFailed("db", "coll", "id-2", DLQPhaseBackfill, DLQCategoryPermanent)

		cdcLines := []string{
			`{"dlqVersion":"v1"}`,
			`{"sourceDB":"db","sourceCollection":"coll","resolvedID":"id-1","phase":"cdc","timestamp":"2026-12-01T00:00:00Z"}`,
			`{"sourceDB":"db","broken":`,
			`{"sourceDB":"db","sourceCollection":"coll","resolvedID":"id-2","phase":"cdc","timestamp":"2026-12-01T00:00:02Z"}`,
		}
		cdcPath := filepath.Join(t.TempDir(), "corrupt_cdc.jsonl")
		mustWriteFile(t, cdcPath, []byte(strings.Join(cdcLines, "\n")+"\n"))

		if err := ledger.MergeTombstonesFromFile(cdcPath, true, newDiscardLogger()); err == nil {
			t.Fatal("MergeTombstonesFromFile succeeded on middle-file corruption, want error")
		}
		if got := ledger.Count(); got != 2 {
			t.Errorf("Count() = %d, want 2 (no half-applied tombstones)", got)
		}
		if _, ok := ledger.Has("db", "coll", "id-1"); !ok {
			t.Error("id-1 was half-applied despite middle-file corruption error")
		}
		if got := ledger.CategoryCounts(); got != (telemetry.DLQCategoryCounts{Transient: 1, Permanent: 1}) {
			t.Errorf("CategoryCounts() = %+v, want {Transient:1 Permanent:1}", got)
		}
	})
}

func TestDLQLedger_ConcurrencyAndNilSafety(t *testing.T) {
	// Nil receiver safety.
	var nilLedger *DLQLedger
	nilLedger.MarkFailed("db", "coll", "id1", DLQPhaseBackfill, DLQCategoryTransient)
	if _, ok := nilLedger.MarkResolved("db", "coll", "id1"); ok {
		t.Error("nil MarkResolved returned true")
	}
	if _, ok := nilLedger.Has("db", "coll", "id1"); ok {
		t.Error("nil Has returned true")
	}
	if nilLedger.Count() != 0 {
		t.Errorf("nil Count() = %d, want 0", nilLedger.Count())
	}
	if got := nilLedger.CategoryCounts(); got != (telemetry.DLQCategoryCounts{}) {
		t.Errorf("nil CategoryCounts() = %+v, want zero", got)
	}
	if err := nilLedger.MergeTombstonesFromFile("unused.jsonl", true, nil); err != nil {
		t.Errorf("nil MergeTombstonesFromFile error = %v, want nil", err)
	}

	// Zero-value safety.
	var zeroLedger DLQLedger
	if _, ok := zeroLedger.Has("db", "coll", "id1"); ok {
		t.Error("zero Has returned true")
	}
	if _, ok := zeroLedger.MarkResolved("db", "coll", "id1"); ok {
		t.Error("zero MarkResolved returned true")
	}
	zeroLedger.MarkFailed("db", "coll", "id1", DLQPhaseCDC, DLQCategoryPermanent)
	if zeroLedger.Count() != 1 || zeroLedger.CategoryCounts().Permanent != 1 {
		t.Errorf("zero-value ledger after MarkFailed: count=%d counts=%+v", zeroLedger.Count(), zeroLedger.CategoryCounts())
	}

	// Concurrent 8-goroutine stress under -race.
	ledger := NewDLQLedger()
	const workers = 8
	const iters = 100
	var wg sync.WaitGroup
	wg.Add(workers)
	categories := []string{DLQCategoryTransient, DLQCategoryPermanent, DLQCategoryUnknown}
	for w := 0; w < workers; w++ {
		workerID := w
		go func() {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				var id string
				if i%2 == 0 {
					id = fmt.Sprintf("k-shared-%d", i%5)
				} else {
					id = fmt.Sprintf("k-%d-%d", workerID, i%15)
				}
				cat := categories[(workerID+i)%len(categories)]
				ledger.MarkFailed("db", "coll", id, DLQPhaseBackfill, cat)
				_, _ = ledger.Has("db", "coll", id)
				if i%3 == 0 {
					ledger.MarkResolved("db", "coll", id)
				}
				_ = ledger.Count()
				_ = ledger.CategoryCounts()
			}
		}()
	}
	wg.Wait()

	counts := ledger.CategoryCounts()
	if counts.Transient < 0 || counts.Permanent < 0 || counts.Unknown < 0 {
		t.Fatalf("CategoryCounts() has negative values: %+v", counts)
	}
	total := counts.Transient + counts.Permanent + counts.Unknown
	if total != ledger.Count() {
		t.Fatalf("CategoryCounts sum (%d) != Count() (%d); counts=%+v", total, ledger.Count(), counts)
	}
}
