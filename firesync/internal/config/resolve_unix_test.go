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

//go:build unix

package config_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/config"
)

func TestResolveConnections_RejectsFIFOWithoutBlocking(t *testing.T) {
	fifoPath := filepath.Join(t.TempDir(), "secret.fifo")
	if err := unix.Mkfifo(fifoPath, 0o600); err != nil {
		t.Fatalf("create FIFO %q: %v", fifoPath, err)
	}

	linkPath := filepath.Join(t.TempDir(), "secret-fifo.link")
	if err := os.Symlink(fifoPath, linkPath); err != nil {
		t.Fatalf("create symlink to FIFO: %v", err)
	}

	validTarget := writeSecretFile(t, "target.uri", validTargetSRVURI, 0o600)

	cases := []struct {
		name string
		path string
	}{
		{name: "direct FIFO", path: fifoPath},
		{name: "symlink to FIFO", path: linkPath},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := newTestSyncConfig(tc.path, validTarget)
			errCh := make(chan error, 1)
			go func() {
				_, err := cfg.ResolveConnections(config.ResolveOptions{})
				errCh <- err
			}()

			timer := time.NewTimer(5 * time.Second)
			defer timer.Stop()

			select {
			case err := <-errCh:
				if err == nil {
					t.Fatalf("ResolveConnections(%s) succeeded, want non-regular file error", tc.name)
				}
				for _, wantSub := range []string{"spec.source.connectionStringFile", tc.path, "must be a regular file"} {
					if !strings.Contains(err.Error(), wantSub) {
						t.Errorf("error = %q, want substring %q", err.Error(), wantSub)
					}
				}
			case <-timer.C:
				// Unblock any goroutine stuck opening the read end of the FIFO before failing.
				if w, err := os.OpenFile(fifoPath, os.O_WRONLY|unix.O_NONBLOCK, 0); err == nil {
					_ = w.Close()
				}
				<-errCh
				t.Fatalf("ResolveConnections(%s) blocked on FIFO open", tc.name)
			}
		})
	}
}
