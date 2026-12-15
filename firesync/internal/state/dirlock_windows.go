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

//go:build windows

package state

import (
	"errors"
	"os"
	"runtime"

	"golang.org/x/sys/windows"
)

const (
	advisoryDirLockSupported = true

	dirLockReserved uint32 = 0
	dirLockAllBytes uint32 = ^uint32(0)
)

func lockDirFile(f *os.File) error {
	defer runtime.KeepAlive(f)
	ol := new(windows.Overlapped)
	err := windows.LockFileEx(
		windows.Handle(f.Fd()),
		windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY,
		dirLockReserved,
		dirLockAllBytes,
		dirLockAllBytes,
		ol,
	)
	if err == nil {
		return nil
	}
	if errors.Is(err, windows.ERROR_LOCK_VIOLATION) || errors.Is(err, windows.ERROR_SHARING_VIOLATION) {
		return ErrDirLockHeld
	}
	return err
}

func unlockDirFile(f *os.File) error {
	defer runtime.KeepAlive(f)
	ol := new(windows.Overlapped)
	return windows.UnlockFileEx(
		windows.Handle(f.Fd()),
		dirLockReserved,
		dirLockAllBytes,
		dirLockAllBytes,
		ol,
	)
}
