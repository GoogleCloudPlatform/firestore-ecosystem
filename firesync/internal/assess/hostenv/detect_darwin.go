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

//go:build darwin

package hostenv

import (
	"context"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func detectPlatform(dir string) HostProfile {
	p := HostProfile{
		OS:    runtime.GOOS,
		Arch:  runtime.GOARCH,
		VCPUs: max(1, runtime.NumCPU()),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	out, err := exec.CommandContext(ctx, "sysctl", "-n", "hw.memsize").Output()
	cancel()
	if err == nil {
		if mem, perr := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64); perr == nil && mem > 0 {
			p.MemoryBytes = mem
		}
	}

	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err == nil && st.Bsize > 0 {
		p.DiskFreeBytes = int64(st.Bavail) * int64(st.Bsize)
	}

	var rl syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &rl); err == nil {
		p.NOFILESoft = rl.Cur
		p.NOFILEHard = rl.Max
	}

	return p
}
