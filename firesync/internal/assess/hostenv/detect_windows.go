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

package hostenv

import (
	"runtime"
	"syscall"
	"unsafe"
)

type memoryStatusEx struct {
	length               uint32
	memoryLoad           uint32
	totalPhys            uint64
	availPhys            uint64
	totalPageFile        uint64
	availPageFile        uint64
	totalVirtual         uint64
	availVirtual         uint64
	availExtendedVirtual uint64
}

func detectPlatform(dir string) HostProfile {
	p := HostProfile{
		OS:    runtime.GOOS,
		Arch:  runtime.GOARCH,
		VCPUs: max(1, runtime.NumCPU()),
	}

	kernel32 := syscall.NewLazyDLL("kernel32.dll")
	if proc := kernel32.NewProc("GlobalMemoryStatusEx"); proc.Find() == nil {
		var ms memoryStatusEx
		ms.length = uint32(unsafe.Sizeof(ms))
		r1, _, _ := proc.Call(uintptr(unsafe.Pointer(&ms)))
		if r1 != 0 {
			p.MemoryBytes = int64(ms.totalPhys)
			p.AvailableBytes = int64(ms.availPhys)
		}
	}
	if proc := kernel32.NewProc("GetDiskFreeSpaceExW"); proc.Find() == nil {
		if pathPtr, err := syscall.UTF16PtrFromString(dir); err == nil {
			var freeAvail, totalBytes, totalFree uint64
			r1, _, _ := proc.Call(
				uintptr(unsafe.Pointer(pathPtr)),
				uintptr(unsafe.Pointer(&freeAvail)),
				uintptr(unsafe.Pointer(&totalBytes)),
				uintptr(unsafe.Pointer(&totalFree)),
			)
			if r1 != 0 {
				p.DiskFreeBytes = int64(freeAvail)
			}
		}
	}
	return p
}
