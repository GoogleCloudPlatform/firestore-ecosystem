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

//go:build !(darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd || windows)

package state

import (
	"fmt"
	"os"
	"runtime"
	"sync"
)

const advisoryDirLockSupported = false

var dirLockUnsupportedOnce sync.Once

func lockDirFile(f *os.File) error {
	dirLockUnsupportedOnce.Do(func() {
		fmt.Fprintf(os.Stderr, "firesync: warning: advisory state-directory file locking is not supported on %s; proceeding without lock (%s)\n", runtime.GOOS, f.Name())
	})
	return nil
}

func unlockDirFile(f *os.File) error {
	return nil
}
