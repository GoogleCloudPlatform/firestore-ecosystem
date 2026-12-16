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

package hostenv

import (
	"path/filepath"
	"runtime"
	"testing"
)

func TestParseMeminfo(t *testing.T) {
	t.Parallel()

	raw := `MemTotal:       65810432 kB
MemFree:         2048000 kB
MemAvailable:   41943040 kB
Buffers:          512000 kB
`
	total, avail := parseMeminfo(raw)
	if total != 65810432*1024 {
		t.Errorf("total = %d, want %d", total, int64(65810432)*1024)
	}
	if avail != 41943040*1024 {
		t.Errorf("avail = %d, want %d", avail, int64(41943040)*1024)
	}
}

func TestParseCgroupCPU(t *testing.T) {
	t.Parallel()

	if n, ok := parseCgroupV2CPUMax("max 100000\n"); ok || n != 0 {
		t.Errorf("v2 max = (%d, %v), want (0, false)", n, ok)
	}
	if n, ok := parseCgroupV2CPUMax("250000 100000\n"); !ok || n != 3 {
		t.Errorf("v2 2.5 cores = (%d, %v), want (3, true)", n, ok)
	}
	if n, ok := parseCgroupV2CPUMax("50000 100000"); !ok || n != 1 {
		t.Errorf("v2 0.5 core = (%d, %v), want (1, true)", n, ok)
	}

	if n, ok := parseCgroupV1CPUQuota("-1\n", "100000\n"); ok || n != 0 {
		t.Errorf("v1 unlimited = (%d, %v), want (0, false)", n, ok)
	}
	if n, ok := parseCgroupV1CPUQuota("400000\n", "100000\n"); !ok || n != 4 {
		t.Errorf("v1 4 cores = (%d, %v), want (4, true)", n, ok)
	}
}

func TestParseCgroupMemoryLimit(t *testing.T) {
	t.Parallel()

	if v, ok := parseCgroupMemoryLimit("max\n"); ok || v != 0 {
		t.Errorf("max = (%d, %v), want (0, false)", v, ok)
	}
	if v, ok := parseCgroupMemoryLimit("9223372036854771712\n"); ok || v != 0 {
		t.Errorf("sentinel = (%d, %v), want (0, false)", v, ok)
	}
	if v, ok := parseCgroupMemoryLimit("17179869184\n"); !ok || v != 16<<30 {
		t.Errorf("16GiB = (%d, %v), want (%d, true)", v, ok, int64(16)<<30)
	}
}

func TestApplyOverrides(t *testing.T) {
	t.Parallel()

	base := HostProfile{
		OS:             "linux",
		Arch:           "amd64",
		VCPUs:          4,
		MemoryBytes:    8 << 30,
		AvailableBytes: 6 << 30,
		DiskFreeBytes:  50 << 30,
		NOFILESoft:     1024,
		NOFILEHard:     4096,
		Containerized:  true,
		Source:         SourceDetected,
	}

	// No overrides preserves detected profile.
	same := ApplyOverrides(base, Overrides{})
	if same != base {
		t.Fatalf("empty overrides mutated profile: got %+v, want %+v", same, base)
	}

	// Partial override preserves remaining detected constraints.
	partial := ApplyOverrides(base, Overrides{VCPUs: 16})
	if partial.Source != SourceDetectedAndOverride || partial.VCPUs != 16 || partial.MemoryBytes != 8<<30 || partial.NOFILEHard != 4096 {
		t.Fatalf("partial override unexpected: %+v", partial)
	}

	// Full target VM override clears workstation NOFILE/container/disk caps unless disk overridden.
	full := ApplyOverrides(base, Overrides{VCPUs: 64, MemoryBytes: 512 << 30})
	if full.Source != SourceOverride || full.VCPUs != 64 || full.MemoryBytes != 512<<30 || full.Containerized || full.NOFILEHard != 0 || full.DiskFreeBytes != 0 {
		t.Fatalf("full override unexpected: %+v", full)
	}

	fullWithDisk := ApplyOverrides(base, Overrides{VCPUs: 32, MemoryBytes: 256 << 30, DiskBytes: 500 << 30})
	if fullWithDisk.DiskFreeBytes != 500<<30 || fullWithDisk.Source != SourceOverride {
		t.Fatalf("full override with disk unexpected: %+v", fullWithDisk)
	}
}

func TestDetect_Smoke(t *testing.T) {
	t.Parallel()

	// Non-existent nested path under TempDir should resolve cleanly to parent directory.
	p := Detect(filepath.Join(t.TempDir(), "nested", "missing"))
	if p.OS != runtime.GOOS || p.Arch != runtime.GOARCH {
		t.Errorf("OS/Arch = %s/%s, want %s/%s", p.OS, p.Arch, runtime.GOOS, runtime.GOARCH)
	}
	if p.VCPUs < 1 {
		t.Errorf("VCPUs = %d, want >= 1", p.VCPUs)
	}
	if p.Source != SourceDetected {
		t.Errorf("Source = %q, want %q", p.Source, SourceDetected)
	}
	if runtime.GOOS == "linux" {
		if p.MemoryBytes <= 0 {
			t.Errorf("MemoryBytes = %d on linux, want > 0", p.MemoryBytes)
		}
		if p.DiskFreeBytes <= 0 {
			t.Errorf("DiskFreeBytes = %d on linux, want > 0", p.DiskFreeBytes)
		}
		if p.NOFILEHard == 0 {
			t.Errorf("NOFILEHard = 0 on linux, want > 0")
		}
	}
}
