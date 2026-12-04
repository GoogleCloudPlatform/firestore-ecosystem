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

package telemetry

import (
	"strings"
	"testing"
)

func TestValidateListenAddr(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name              string
		addr              string
		wantErrLoopback   bool
		wantErrAllowNonLB bool
		wantNonLoopback   bool
	}{
		// Valid loopback addresses (accepted regardless of allowNonLoopback).
		{name: "ipv4_loopback", addr: "127.0.0.1:9090"},
		{name: "ipv4_loopback_port_zero", addr: "127.0.0.1:0"},
		{name: "ipv4_loopback_port_max", addr: "127.0.0.1:65535"},
		{name: "ipv4_loopback_127_0_0_2", addr: "127.0.0.2:9090"},
		{name: "localhost_lower", addr: "localhost:9090"},
		{name: "localhost_upper", addr: "LOCALHOST:9090"},
		{name: "ipv6_loopback", addr: "[::1]:9090"},
		{name: "ipv6_loopback_port_zero", addr: "[::1]:0"},
		{name: "ipv4_mapped_ipv6_loopback", addr: "[::ffff:127.0.0.1]:9090"},

		// Non-loopback addresses (rejected by default, allowed with opt-in).
		{name: "empty_host_port", addr: ":9090", wantErrLoopback: true, wantNonLoopback: true},
		{name: "empty_host_port_zero", addr: ":0", wantErrLoopback: true, wantNonLoopback: true},
		{name: "ipv4_wildcard", addr: "0.0.0.0:9090", wantErrLoopback: true, wantNonLoopback: true},
		{name: "ipv4_wildcard_port_zero", addr: "0.0.0.0:0", wantErrLoopback: true, wantNonLoopback: true},
		{name: "ipv6_wildcard", addr: "[::]:9090", wantErrLoopback: true, wantNonLoopback: true},
		{name: "ipv4_lan", addr: "192.168.1.5:9090", wantErrLoopback: true, wantNonLoopback: true},
		{name: "ipv6_public", addr: "[2001:db8::1]:9090", wantErrLoopback: true, wantNonLoopback: true},
		{name: "hostname", addr: "example.com:9090", wantErrLoopback: true, wantNonLoopback: true},
		{name: "unicode_long_s_localhost", addr: "localho\u017ft:9090", wantErrLoopback: true, wantNonLoopback: true},

		// Unconditionally malformed addresses and ports (rejected even with allowNonLoopback).
		{name: "empty", addr: "", wantErrLoopback: true, wantErrAllowNonLB: true},
		{name: "missing_port_ipv4", addr: "127.0.0.1", wantErrLoopback: true, wantErrAllowNonLB: true},
		{name: "missing_port_localhost", addr: "localhost", wantErrLoopback: true, wantErrAllowNonLB: true},
		{name: "unbracketed_ipv6", addr: "::1:9090", wantErrLoopback: true, wantErrAllowNonLB: true},
		{name: "empty_port", addr: "127.0.0.1:", wantErrLoopback: true, wantErrAllowNonLB: true},
		{name: "empty_host_and_port", addr: ":", wantErrLoopback: true, wantErrAllowNonLB: true},
		{name: "alpha_port", addr: "127.0.0.1:abc", wantErrLoopback: true, wantErrAllowNonLB: true},
		{name: "service_name_port", addr: "127.0.0.1:http", wantErrLoopback: true, wantErrAllowNonLB: true},
		{name: "negative_port", addr: "127.0.0.1:-1", wantErrLoopback: true, wantErrAllowNonLB: true},
		{name: "plus_prefixed_port", addr: "127.0.0.1:+9090", wantErrLoopback: true, wantErrAllowNonLB: true},
		{name: "port_65536", addr: "127.0.0.1:65536", wantErrLoopback: true, wantErrAllowNonLB: true},
		{name: "port_70000", addr: "127.0.0.1:70000", wantErrLoopback: true, wantErrAllowNonLB: true},
		{name: "non_loopback_port_70000", addr: "0.0.0.0:70000", wantErrLoopback: true, wantErrAllowNonLB: true},
		{name: "leading_space", addr: " 127.0.0.1:9090", wantErrLoopback: true, wantErrAllowNonLB: true},
		{name: "space_before_port", addr: "127.0.0.1: 9090", wantErrLoopback: true, wantErrAllowNonLB: true},
		{name: "trailing_space", addr: "127.0.0.1:9090 ", wantErrLoopback: true, wantErrAllowNonLB: true},
		{name: "leading_space_non_loopback", addr: " 0.0.0.0:9090", wantErrLoopback: true, wantErrAllowNonLB: true},
		{name: "tab_whitespace", addr: "\t127.0.0.1:9090", wantErrLoopback: true, wantErrAllowNonLB: true},
		{name: "newline_whitespace", addr: "127.0.0.1:9090\n", wantErrLoopback: true, wantErrAllowNonLB: true},
		{name: "carriage_return_whitespace", addr: "127.0.0.1:9090\r", wantErrLoopback: true, wantErrAllowNonLB: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			errDefault := ValidateListenAddr(tc.addr, false)
			if tc.wantErrLoopback {
				if errDefault == nil {
					t.Fatalf("ValidateListenAddr(%q, false) = nil, want error", tc.addr)
				}
				if tc.wantNonLoopback && !strings.Contains(errDefault.Error(), "non-loopback") {
					t.Errorf("ValidateListenAddr(%q, false) error = %q, want mention of non-loopback", tc.addr, errDefault.Error())
				}
			} else if errDefault != nil {
				t.Fatalf("ValidateListenAddr(%q, false) = %v, want nil", tc.addr, errDefault)
			}

			errAllow := ValidateListenAddr(tc.addr, true)
			if tc.wantErrAllowNonLB {
				if errAllow == nil {
					t.Fatalf("ValidateListenAddr(%q, true) = nil, want error", tc.addr)
				}
			} else if errAllow != nil {
				t.Fatalf("ValidateListenAddr(%q, true) = %v, want nil", tc.addr, errAllow)
			}
		})
	}
}
