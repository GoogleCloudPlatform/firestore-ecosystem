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

// Package scanner performs strictly OPTIONAL static scanning of an application codebase
// to inventory MongoDB $-operator and $$system-variable tokens referenced in source code.
// It persists zero code snippets and zero literal values.
package scanner

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/gather/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/gather/schema"
)

// operatorTokenRe matches MongoDB $operator and $$SYSVAR tokens in quoted keys or unquoted JS/YAML keys
// (including 2-character operators like $in, $eq, $ne, $gt, $lt, $or).
var operatorTokenRe = regexp.MustCompile(`["'](\$\$[A-Z_]{2,24}|\$[a-zA-Z][a-zA-Z0-9_]{1,30})["']|(?:^|[\s{,(])(\$\$[A-Z_]{2,24}|\$[a-z][a-zA-Z0-9_]{1,30}):`)

var defaultScanExtensions = map[string]bool{
	".js": true, ".mjs": true, ".cjs": true, ".ts": true, ".tsx": true, ".jsx": true,
	".py": true, ".java": true, ".kt": true, ".go": true, ".cs": true, ".rb": true,
	".php": true, ".rs": true, ".scala": true, ".json": true, ".yaml": true, ".yml": true,
	".mongo": true, ".mql": true,
}

var skipDirs = map[string]bool{
	".git": true, "node_modules": true, "vendor": true, "dist": true, "build": true,
	"target": true, ".venv": true, "venv": true, "__pycache__": true, ".idea": true,
	".vscode": true, ".next": true, "coverage": true,
}

// ScanSourceDir scans rootDir for MongoDB $operator tokens and records counts and first
// relative file:line sample locations without persisting any source code or literal values.
func ScanSourceDir(rootDir string, maxFileBytes int64) (*schema.SourceScanCapture, error) {
	return ScanSourceDirRedacted(rootDir, maxFileBytes, nil)
}

// ScanSourceDirRedacted scans rootDir and redacts root_dir and sample_locations when redactor
// is enabled so source paths are never leaked in anonymized captures.
func ScanSourceDirRedacted(rootDir string, maxFileBytes int64, redactor *anonymize.Redactor) (*schema.SourceScanCapture, error) {
	if maxFileBytes <= 0 {
		maxFileBytes = 2 * 1024 * 1024 // 2 MiB per source file
	}
	cleanRoot := filepath.Clean(rootDir)
	outRoot := cleanRoot
	if redactor != nil && redactor.Enabled() {
		outRoot = redactor.Path(cleanRoot)
	}
	info, err := os.Lstat(cleanRoot)
	if err != nil {
		if redactor != nil && redactor.Enabled() {
			repl := map[string]string{rootDir: outRoot, cleanRoot: outRoot}
			return nil, fmt.Errorf("stat source dir %q: %s", outRoot, redactor.SanitizeWarning(err.Error(), repl))
		}
		return nil, fmt.Errorf("stat source dir %q: %w", cleanRoot, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		// Resolve a top-level symlink explicitly supplied by the user, while still blocking
		// symlinks encountered inside the scanned directory tree.
		info, err = os.Stat(cleanRoot)
		if err != nil {
			if redactor != nil && redactor.Enabled() {
				repl := map[string]string{rootDir: outRoot, cleanRoot: outRoot}
				return nil, fmt.Errorf("stat source dir %q: %s", outRoot, redactor.SanitizeWarning(err.Error(), repl))
			}
			return nil, fmt.Errorf("stat source dir %q: %w", cleanRoot, err)
		}
	}
	summary := &schema.SourceScanCapture{
		RootDir:         outRoot,
		OperatorsFound:  make(map[string]int),
		SampleLocations: make(map[string]string),
	}

	scanFile := func(path string) error {
		ext := strings.ToLower(filepath.Ext(path))
		if !defaultScanExtensions[ext] {
			return nil
		}
		lfi, err := os.Lstat(path)
		if err != nil || lfi.Mode()&os.ModeSymlink != 0 || !lfi.Mode().IsRegular() || lfi.Size() > maxFileBytes {
			return nil
		}
		f, err := os.Open(filepath.Clean(path))
		if err != nil {
			return nil
		}
		defer f.Close()

		// Re-check opened descriptor to guard against TOCTOU replacement with a FIFO/device or oversized file.
		fi, err := f.Stat()
		if err != nil || !fi.Mode().IsRegular() || fi.Size() > maxFileBytes {
			return nil
		}

		summary.FilesScanned++
		rel, _ := filepath.Rel(cleanRoot, path)
		if rel == "" || rel == "." {
			rel = filepath.Base(path)
		}
		outRel := rel
		if redactor != nil && redactor.Enabled() {
			outRel = redactor.Path(rel)
		}

		// Bound reads with io.LimitReader and use bufio.Reader instead of bufio.Scanner so
		// single-line minified JS/TS/JSON files never abort scanning silently or grow unboundedly.
		limited := io.LimitReader(f, maxFileBytes+1)
		reader := bufio.NewReaderSize(limited, 64*1024)
		lineNo := 0
		var bytesRead int64
		for {
			line, rerr := reader.ReadString('\n')
			if len(line) > 0 {
				bytesRead += int64(len(line))
				if bytesRead > maxFileBytes {
					break
				}
				lineNo++
				summary.LinesScanned++
				if strings.Contains(line, "$") {
					matches := operatorTokenRe.FindAllStringSubmatch(line, -1)
					for _, m := range matches {
						op := m[1]
						if op == "" {
							op = m[2]
						}
						if op == "" {
							continue
						}
						// Ignore common non-MQL template/variable tokens, and under anonymization
						// strictly allowlist known MongoDB operators so proprietary $tokens never leak.
						if strings.HasPrefix(op, "$schema") || strings.HasPrefix(op, "$ref") || strings.HasPrefix(op, "$id") {
							continue
						}
						if redactor != nil && redactor.Enabled() && !IsKnownMQLOperator(op) {
							continue
						}
						summary.OperatorsFound[op]++
						if _, seen := summary.SampleLocations[op]; !seen {
							summary.SampleLocations[op] = fmt.Sprintf("%s:%d", outRel, lineNo)
						}
					}
				}
			}
			if rerr != nil {
				if errors.Is(rerr, io.EOF) {
					break
				}
				return nil
			}
		}
		return nil
	}

	if !info.IsDir() {
		if err := scanFile(cleanRoot); err != nil {
			return nil, err
		}
	} else {
		err = filepath.WalkDir(cleanRoot, func(path string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return nil
			}
			if d.IsDir() {
				if skipDirs[d.Name()] {
					return filepath.SkipDir
				}
				return nil
			}
			// Never follow symlinks or read non-regular files (FIFOs, sockets, devices).
			if d.Type()&os.ModeSymlink != 0 || !d.Type().IsRegular() {
				return nil
			}
			return scanFile(path)
		})
		if err != nil {
			return nil, err
		}
	}

	return summary, nil
}
