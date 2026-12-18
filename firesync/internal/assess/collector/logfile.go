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
	"bufio"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

// ParseMongoDBLogFile ingests offline MongoDB structured JSON logs (4.4-9.0+) and legacy
// plain-text slow-query logs (2.6-4.2, .log or .gz, including MongoDB Atlas mongodb.gz logs)
// to extract query execution plans, scan counters, DML match/modify/shrink signals, and
// MQL operators with ZERO PII persisted.
func ParseMongoDBLogFile(path string, redactor *anonymize.Redactor) (schema.QueryProfileCapture, error) {
	prof, _, err := parseMongoDBLogFileWithCSForDBs(path, redactor, nil, false)
	return prof, err
}

// ParseMongoDBLogFileWithCS parses an offline MongoDB .log or .gz file and returns both
// QueryProfileCapture and any detected customer ChangeStreamUsageCapture.
func ParseMongoDBLogFileWithCS(path string, redactor *anonymize.Redactor) (schema.QueryProfileCapture, *schema.ChangeStreamUsageCapture, error) {
	return parseMongoDBLogFileWithCSForDBs(path, redactor, nil, false)
}

func parseMongoDBLogFileWithCSForDBs(path string, redactor *anonymize.Redactor, targetDBs []string, checkCompat bool) (schema.QueryProfileCapture, *schema.ChangeStreamUsageCapture, error) {
	cleanPath := filepath.Clean(path)
	displayPath := cleanPath
	var pathRepl map[string]string
	if redactor != nil && redactor.Enabled() {
		displayPath = redactor.Path(cleanPath)
		pathRepl = map[string]string{path: displayPath, cleanPath: displayPath}
	}
	f, err := os.Open(cleanPath)
	if err != nil {
		if pathRepl != nil {
			return schema.QueryProfileCapture{}, nil, fmt.Errorf("open MongoDB log file %q: %s", displayPath, redactor.SanitizeWarning(err.Error(), pathRepl))
		}
		return schema.QueryProfileCapture{}, nil, fmt.Errorf("open MongoDB log file %q: %w", cleanPath, err)
	}
	defer f.Close()

	var reader io.Reader = f
	if strings.HasSuffix(strings.ToLower(cleanPath), ".gz") {
		gz, err := gzip.NewReader(f)
		if err != nil {
			if pathRepl != nil {
				return schema.QueryProfileCapture{}, nil, fmt.Errorf("open gzip log %q: %s", displayPath, redactor.SanitizeWarning(err.Error(), pathRepl))
			}
			return schema.QueryProfileCapture{}, nil, fmt.Errorf("open gzip log %q: %w", cleanPath, err)
		}
		defer gz.Close()
		reader = gz
	}

	return parseMongoDBLogReaderWithOptionsForDBs(reader, redactor, targetDBs, checkCompat)
}

// ParseMongoDBLogReader parses MongoDB 4.4-9.0+ structured JSON logs and MongoDB 2.6-4.2
// plain-text slow-query logs from an io.Reader.
func ParseMongoDBLogReader(r io.Reader, redactor *anonymize.Redactor) (schema.QueryProfileCapture, error) {
	prof, _, err := parseMongoDBLogReaderWithOptionsForDBs(r, redactor, nil, false)
	return prof, err
}

// ParseMongoDBLogReaderWithCS parses MongoDB logs from an io.Reader and returns both
// QueryProfileCapture and any detected customer ChangeStreamUsageCapture.
func ParseMongoDBLogReaderWithCS(r io.Reader, redactor *anonymize.Redactor) (schema.QueryProfileCapture, *schema.ChangeStreamUsageCapture, error) {
	return parseMongoDBLogReaderWithOptionsForDBs(r, redactor, nil, false)
}

// ParseMongoDBLogReaderWithOptions parses MongoDB logs with optional compatibility-mode
// command verb and command option tracking.
func ParseMongoDBLogReaderWithOptions(r io.Reader, redactor *anonymize.Redactor, checkCompat bool) (schema.QueryProfileCapture, *schema.ChangeStreamUsageCapture, error) {
	return parseMongoDBLogReaderWithOptionsForDBs(r, redactor, nil, checkCompat)
}

func buildTargetDBSet(targetDBs []string) map[string]bool {
	if len(targetDBs) == 0 {
		return nil
	}
	set := make(map[string]bool, len(targetDBs))
	for _, db := range targetDBs {
		if db = strings.TrimSpace(db); db != "" {
			set[db] = true
		}
	}
	if len(set) == 0 {
		return nil
	}
	return set
}

func namespaceMatchesTargetDBs(ns string, targetDBSet map[string]bool) bool {
	if len(targetDBSet) == 0 || ns == "" {
		return true
	}
	db := ns
	if dot := strings.IndexByte(ns, '.'); dot >= 0 {
		db = ns[:dot]
	}
	return targetDBSet[db]
}

// readBoundedLine reads one newline-delimited line up to maxBytes. If a single line exceeds
// maxBytes, the remaining bytes up to the next newline are drained and skipped=true is returned
// so one oversized log entry never aborts parsing the remainder of the log file.
func readBoundedLine(reader *bufio.Reader, maxBytes int) (line string, skipped bool, err error) {
	var buf []byte
	for {
		frag, rerr := reader.ReadSlice('\n')
		if len(buf)+len(frag) <= maxBytes {
			buf = append(buf, frag...)
		} else {
			skipped = true
			buf = buf[:0]
		}
		if errors.Is(rerr, bufio.ErrBufferFull) {
			continue
		}
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				if len(buf) == 0 && !skipped {
					return "", false, io.EOF
				}
				return string(buf), skipped, nil
			}
			return "", false, rerr
		}
		return string(buf), skipped, nil
	}
}

func parseMongoDBLogReaderWithCSForDBs(r io.Reader, redactor *anonymize.Redactor, targetDBs []string) (schema.QueryProfileCapture, *schema.ChangeStreamUsageCapture, error) {
	return parseMongoDBLogReaderWithOptionsForDBs(r, redactor, targetDBs, false)
}

func parseMongoDBLogReaderWithOptionsForDBs(r io.Reader, redactor *anonymize.Redactor, targetDBs []string, checkCompat bool) (schema.QueryProfileCapture, *schema.ChangeStreamUsageCapture, error) {
	acc := newQueryProfileAccumulatorWithOptions("mongodb_log", checkCompat)
	acc.summary.SlowQueryLogOnly = true
	targetDBSet := buildTargetDBSet(targetDBs)

	reader := bufio.NewReaderSize(r, 64*1024)
	for {
		rawLine, skipped, rerr := readBoundedLine(reader, maxLogLineBytes)
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				break
			}
			return acc.finalize(), acc.csAcc.finalize(), rerr
		}
		if skipped {
			continue
		}
		line := strings.TrimSpace(rawLine)
		if line == "" {
			continue
		}
		if !strings.HasPrefix(line, "{") {
			parseLegacyPlainTextLogLine(line, acc, redactor, targetDBSet)
			continue
		}
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			continue
		}
		attr, ok := entry["attr"].(map[string]any)
		if !ok {
			continue
		}
		if isCollectorClientOp(attr) || isFailedOp(attr) {
			continue
		}
		cmd, hasCmd := attr["command"].(map[string]any)
		if !hasCmd {
			continue
		}
		origCmd, _ := attr["originatingCommand"].(map[string]any)
		ns, _ := attr["ns"].(string)
		planSummary, _ := attr["planSummary"].(string)
		acc.ingestStructured(structuredOpInput{
			csSource:          "mongodb_log",
			doc:               attr,
			cmd:               cmd,
			origCmd:           origCmd,
			ns:                ns,
			opType:            inferLogOpType(cmd, attr, checkCompat),
			planSummary:       planSummary,
			targetDBSet:       targetDBSet,
			skipCmdWrapperDML: true,
			extractCounters:   true,
			redactor:          redactor,
		})
	}

	return acc.finalize(), acc.csAcc.finalize(), nil
}
