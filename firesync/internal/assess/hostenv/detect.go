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

// Package hostenv inspects local compute, memory, disk, and open-file descriptor
// capacities using pure Go standard library primitives (respecting Linux cgroup
// limits when running inside containers). It records only numeric resource
// capacities and OS/architecture names; no hostnames, IPs, usernames, or cloud
// instance identifiers are collected.
package hostenv

import (
	"bufio"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
)

const (
	// SourceDetected indicates all resource values were probed from the local host.
	SourceDetected = "detected"
	// SourceOverride indicates all key compute values were supplied via CLI overrides.
	SourceOverride = "override"
	// SourceDetectedAndOverride indicates a mix of detected host values and CLI overrides.
	SourceDetectedAndOverride = "detected+override"

	// cgroupUnlimitedThreshold filters Linux kernel sentinel values (e.g. PAGE_COUNTER_MAX
	// near 2^63-4096) reported by cgroup v1 when no memory limit is configured.
	cgroupUnlimitedThreshold int64 = 1 << 58
)

// HostProfile describes the migration host or target VM hardware limits used to
// size FireSync worker counts, queues, connection pools, and memory budgets.
type HostProfile struct {
	OS             string `json:"os"`
	Arch           string `json:"arch"`
	VCPUs          int    `json:"vcpus"`
	MemoryBytes    int64  `json:"memory_bytes"`
	AvailableBytes int64  `json:"available_bytes,omitempty"`
	DiskFreeBytes  int64  `json:"disk_free_bytes,omitempty"`
	NOFILESoft     uint64 `json:"nofile_soft,omitempty"`
	NOFILEHard     uint64 `json:"nofile_hard,omitempty"`
	Containerized  bool   `json:"containerized,omitempty"`
	Source         string `json:"source"`
}

// Overrides carries explicit CLI target VM resource overrides (for example when
// running `firesync assess` on a workstation to plan a Compute Engine migration VM).
type Overrides struct {
	VCPUs       int
	MemoryBytes int64
	DiskBytes   int64
}

// Any reports whether at least one override value is positive.
func (o Overrides) Any() bool {
	return o.VCPUs > 0 || o.MemoryBytes > 0 || o.DiskBytes > 0
}

// Detect probes the local host's CPU, RAM, free disk at dir (defaulting to "."),
// and open-file descriptor limits.
func Detect(dir string) HostProfile {
	targetDir := resolveExistingDir(dir)
	p := detectPlatform(targetDir)
	if p.OS == "" {
		p.OS = runtime.GOOS
	}
	if p.Arch == "" {
		p.Arch = runtime.GOARCH
	}
	if p.VCPUs <= 0 {
		p.VCPUs = max(1, runtime.NumCPU())
	}
	p.Source = SourceDetected
	return p
}

// ApplyOverrides overlays explicit target VM specifications onto detected host values.
// When both VCPUs and MemoryBytes are overridden (planning for a different target VM),
// local container and RLIMIT_NOFILE caps from the workstation are cleared so they do
// not artificially constrain the target VM's config.
func ApplyOverrides(detected HostProfile, ov Overrides) HostProfile {
	if !ov.Any() {
		if detected.Source == "" {
			detected.Source = SourceDetected
		}
		return detected
	}
	out := detected
	if ov.VCPUs > 0 {
		out.VCPUs = ov.VCPUs
	}
	if ov.MemoryBytes > 0 {
		out.MemoryBytes = ov.MemoryBytes
		out.AvailableBytes = ov.MemoryBytes
	}
	if ov.DiskBytes > 0 {
		out.DiskFreeBytes = ov.DiskBytes
	}
	if ov.VCPUs > 0 && ov.MemoryBytes > 0 {
		out.Source = SourceOverride
		out.Containerized = false
		out.NOFILESoft = 0
		out.NOFILEHard = 0
		if ov.DiskBytes <= 0 {
			out.DiskFreeBytes = 0
		}
	} else {
		out.Source = SourceDetectedAndOverride
	}
	return out
}

func resolveExistingDir(dir string) string {
	clean := strings.TrimSpace(dir)
	if clean == "" {
		clean = "."
	}
	clean = filepath.Clean(clean)
	for {
		info, err := os.Stat(clean)
		if err == nil {
			if info.IsDir() {
				return clean
			}
			return filepath.Dir(clean)
		}
		parent := filepath.Dir(clean)
		if parent == clean {
			return "."
		}
		clean = parent
	}
}

// parseMeminfo extracts MemTotal and MemAvailable (in bytes) from Linux /proc/meminfo text.
func parseMeminfo(raw string) (totalBytes, availBytes int64) {
	sc := bufio.NewScanner(strings.NewReader(raw))
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		switch {
		case strings.HasPrefix(line, "MemTotal:"):
			totalBytes = parseMeminfoKBLine(line)
		case strings.HasPrefix(line, "MemAvailable:"):
			availBytes = parseMeminfoKBLine(line)
		}
	}
	return totalBytes, availBytes
}

func parseMeminfoKBLine(line string) int64 {
	fields := strings.Fields(line)
	if len(fields) < 2 {
		return 0
	}
	val, err := strconv.ParseInt(fields[1], 10, 64)
	if err != nil || val <= 0 {
		return 0
	}
	if len(fields) >= 3 && strings.EqualFold(fields[2], "kB") {
		return val * 1024
	}
	return val
}

// parseCgroupV2CPUMax parses Linux cgroup v2 cpu.max ("<quota> <period>" or "max <period>").
// Returns effective whole vCPUs (rounded up, minimum 1) and ok=true when a quota is active.
func parseCgroupV2CPUMax(raw string) (int, bool) {
	fields := strings.Fields(strings.TrimSpace(raw))
	if len(fields) < 2 || strings.EqualFold(fields[0], "max") {
		return 0, false
	}
	quota, err1 := strconv.ParseInt(fields[0], 10, 64)
	period, err2 := strconv.ParseInt(fields[1], 10, 64)
	if err1 != nil || err2 != nil || quota <= 0 || period <= 0 {
		return 0, false
	}
	cpus := int(math.Ceil(float64(quota) / float64(period)))
	if cpus < 1 {
		cpus = 1
	}
	return cpus, true
}

// parseCgroupV1CPUQuota parses Linux cgroup v1 cpu.cfs_quota_us and cpu.cfs_period_us.
func parseCgroupV1CPUQuota(quotaRaw, periodRaw string) (int, bool) {
	quota, err1 := strconv.ParseInt(strings.TrimSpace(quotaRaw), 10, 64)
	period, err2 := strconv.ParseInt(strings.TrimSpace(periodRaw), 10, 64)
	if err1 != nil || err2 != nil || quota <= 0 || period <= 0 {
		return 0, false
	}
	cpus := int(math.Ceil(float64(quota) / float64(period)))
	if cpus < 1 {
		cpus = 1
	}
	return cpus, true
}

// parseCgroupMemoryLimit parses Linux cgroup v2 memory.max or cgroup v1 memory.limit_in_bytes.
// Returns (bytes, true) when a bounded numeric limit below cgroupUnlimitedThreshold is set.
func parseCgroupMemoryLimit(raw string) (int64, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.EqualFold(trimmed, "max") {
		return 0, false
	}
	val, err := strconv.ParseInt(trimmed, 10, 64)
	if err != nil || val <= 0 || val >= cgroupUnlimitedThreshold {
		return 0, false
	}
	return val, true
}
