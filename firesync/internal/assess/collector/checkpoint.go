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
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

const checkpointSyncInterval = 10

type checkpointWriter struct {
	file   *os.File
	writes int
}

func newCheckpointWriter(path string) (*checkpointWriter, error) {
	return openCheckpointWriter(path, false)
}

func openCheckpointWriter(path string, truncate bool) (*checkpointWriter, error) {
	clean := filepath.Clean(path)
	if dir := filepath.Dir(clean); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o750); err != nil {
			return nil, err
		}
	}
	if fi, err := os.Lstat(clean); err == nil {
		if fi.Mode()&os.ModeSymlink != 0 {
			return nil, fmt.Errorf("refusing to open symlink checkpoint path %q", clean)
		}
		if !fi.Mode().IsRegular() {
			return nil, fmt.Errorf("checkpoint path %q is not a regular file", clean)
		}
	}
	flags := os.O_CREATE | os.O_WRONLY | os.O_APPEND
	if truncate {
		flags = os.O_CREATE | os.O_WRONLY | os.O_TRUNC
	}
	f, err := os.OpenFile(clean, flags, 0o600)
	if err != nil {
		return nil, err
	}
	if fi, err := f.Stat(); err != nil || !fi.Mode().IsRegular() {
		_ = f.Close()
		if err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("checkpoint path %q is not a regular file", clean)
	}
	if err := f.Chmod(0o600); err != nil {
		_ = f.Close()
		return nil, err
	}
	return &checkpointWriter{file: f}, nil
}

// append serializes rec and writes a complete newline-terminated JSON record in one write call
// so a failed write cannot leave partial bytes buffered for concatenation onto later records.
func (w *checkpointWriter) append(rec schema.CheckpointRecord) error {
	line, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	line = append(line, '\n')
	if _, err := w.file.Write(line); err != nil {
		return err
	}
	w.writes++
	if w.writes%checkpointSyncInterval == 0 {
		_ = w.file.Sync()
	}
	return nil
}

func (w *checkpointWriter) close() {
	if w == nil {
		return
	}
	_ = w.file.Sync()
	_ = w.file.Close()
}
