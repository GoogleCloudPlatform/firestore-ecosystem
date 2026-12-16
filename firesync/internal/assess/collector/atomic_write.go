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

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/assess/atomicfile"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/assess/schema"
)

// WriteCaptureJSON persists a WorkloadCapture atomically as compact JSON with 0600 permissions.
func WriteCaptureJSON(path string, capture *schema.WorkloadCapture) error {
	encoded, err := json.Marshal(capture)
	if err != nil {
		return err
	}
	encoded = append(encoded, '\n')
	return WriteFileAtomic(path, encoded)
}

// WriteFileAtomic writes encoded bytes to path via a 0600 temp file + fsync + atomic rename.
func WriteFileAtomic(path string, encoded []byte) error {
	return atomicfile.WriteReplace(path, encoded, 0o600)
}
