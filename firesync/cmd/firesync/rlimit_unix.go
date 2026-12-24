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

//go:build !v1cli && (linux || darwin || openbsd || netbsd || solaris)

package main

import (
	"syscall"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
)

// maximizeOpenFileLimit raises the soft open-file descriptor limit (ulimit -n)
// toward targetOpenFileLimit without lowering an existing limit or modifying the hard limit.
func maximizeOpenFileLimit(log *logger.Logger) {
	var rLimit syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &rLimit); err != nil {
		log.Warnf("Failed to get current open file resource limit: %v", err)
		return
	}

	newCur, shouldUpdate, capped := desiredOpenFileLimit(rLimit.Cur, rLimit.Max)
	if !shouldUpdate {
		if rLimit.Cur < targetOpenFileLimit {
			log.Warnf("Open file resource limit (%d) is already at system hard limit (%d), which is lower than requested %d", rLimit.Cur, rLimit.Max, targetOpenFileLimit)
		} else {
			log.Debugf("Open file resource limit (%d) already meets or exceeds target (%d)", rLimit.Cur, targetOpenFileLimit)
		}
		return
	}

	if capped {
		log.Warnf("System hard limit for open file descriptors is %d, which is lower than requested %d. Raising soft limit to system maximum.", rLimit.Max, targetOpenFileLimit)
	}

	rLimit.Cur = newCur
	if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &rLimit); err != nil {
		log.Warnf("Failed to set open file resource limit (ulimit) to %d: %v", newCur, err)
	} else {
		log.Infof("Successfully adjusted open file descriptor resource limit (ulimit) to %d", newCur)
	}
}
