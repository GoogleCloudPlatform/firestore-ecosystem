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

//go:build !v1cli

package main

const targetOpenFileLimit uint64 = 65536

// desiredOpenFileLimit computes whether the soft open-file limit (cur) should be
// raised toward targetOpenFileLimit without exceeding max or lowering an existing limit.
func desiredOpenFileLimit(cur, max uint64) (newCur uint64, shouldUpdate bool, capped bool) {
	if cur >= targetOpenFileLimit || max <= cur {
		return cur, false, false
	}
	if max < targetOpenFileLimit {
		return max, true, true
	}
	return targetOpenFileLimit, true, false
}
