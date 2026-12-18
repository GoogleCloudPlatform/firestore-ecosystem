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

//go:build linux

package hostenv

import (
	"os"
	"runtime"
	"syscall"
)

func detectPlatform(dir string) HostProfile {
	p := HostProfile{
		OS:    runtime.GOOS,
		Arch:  runtime.GOARCH,
		VCPUs: max(1, runtime.NumCPU()),
	}

	// 1. CPU quota from cgroup v2, falling back to cgroup v1.
	if cgCPUs, ok := detectLinuxCgroupCPU(); ok && cgCPUs < p.VCPUs {
		p.VCPUs = cgCPUs
		p.Containerized = true
	}

	// 2. Host RAM from /proc/meminfo, falling back to syscall.Sysinfo.
	if raw, err := os.ReadFile("/proc/meminfo"); err == nil {
		p.MemoryBytes, p.AvailableBytes = parseMeminfo(string(raw))
	}
	if p.MemoryBytes <= 0 {
		var si syscall.Sysinfo_t
		if err := syscall.Sysinfo(&si); err == nil && si.Totalram > 0 {
			unit := uint64(si.Unit)
			if unit == 0 {
				unit = 1
			}
			p.MemoryBytes = int64(uint64(si.Totalram) * unit)
			if p.AvailableBytes <= 0 && si.Freeram > 0 {
				p.AvailableBytes = int64(uint64(si.Freeram) * unit)
			}
		}
	}
	if cgMem, ok := detectLinuxCgroupMemory(); ok && (p.MemoryBytes <= 0 || cgMem < p.MemoryBytes) {
		p.MemoryBytes = cgMem
		if p.AvailableBytes <= 0 || p.AvailableBytes > cgMem {
			p.AvailableBytes = cgMem
		}
		p.Containerized = true
	}

	// 3. Free disk space at working/output directory.
	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err == nil && st.Bsize > 0 {
		p.DiskFreeBytes = int64(st.Bavail) * int64(st.Bsize)
	}

	// 4. Open file descriptor limits (RLIMIT_NOFILE).
	var rl syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &rl); err == nil {
		p.NOFILESoft = rl.Cur
		p.NOFILEHard = rl.Max
	}

	return p
}

func detectLinuxCgroupCPU() (int, bool) {
	if raw, err := os.ReadFile("/sys/fs/cgroup/cpu.max"); err == nil {
		if n, ok := parseCgroupV2CPUMax(string(raw)); ok {
			return n, true
		}
	}
	qRaw, err1 := os.ReadFile("/sys/fs/cgroup/cpu/cpu.cfs_quota_us")
	pRaw, err2 := os.ReadFile("/sys/fs/cgroup/cpu/cpu.cfs_period_us")
	if err1 == nil && err2 == nil {
		return parseCgroupV1CPUQuota(string(qRaw), string(pRaw))
	}
	return 0, false
}

func detectLinuxCgroupMemory() (int64, bool) {
	for _, path := range []string{
		"/sys/fs/cgroup/memory.max",
		"/sys/fs/cgroup/memory/memory.limit_in_bytes",
	} {
		raw, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		if limit, ok := parseCgroupMemoryLimit(string(raw)); ok {
			return limit, true
		}
	}
	return 0, false
}
