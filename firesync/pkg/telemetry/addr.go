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
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
)

// ValidateListenAddr validates a TCP listen address ("host:port") for telemetry HTTP serving.
// It always requires a valid numeric port in [0, 65535] with no whitespace padding, and
// restricts the host to loopback addresses (localhost, 127.0.0.0/8, ::1) unless
// allowNonLoopback is true.
func ValidateListenAddr(addr string, allowNonLoopback bool) error {
	if addr == "" {
		return errors.New("listen address must not be empty")
	}
	if strings.ContainsAny(addr, " \t\r\n") {
		return fmt.Errorf("listen address %q must not contain whitespace", addr)
	}

	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("invalid listen address %q: %w", addr, err)
	}

	if portStr == "" {
		return fmt.Errorf("invalid listen address %q: port must not be empty", addr)
	}
	for i := 0; i < len(portStr); i++ {
		if portStr[i] < '0' || portStr[i] > '9' {
			return fmt.Errorf("invalid listen address %q: port %q must be numeric", addr, portStr)
		}
	}
	if _, err := strconv.ParseUint(portStr, 10, 16); err != nil {
		return fmt.Errorf("invalid listen address %q: invalid port %q: %w", addr, portStr, err)
	}

	if !allowNonLoopback && !isLoopbackHost(host) {
		return fmt.Errorf("listen address %q is non-loopback; bind to a loopback address (127.0.0.1, localhost, ::1) or explicitly enable non-loopback binding", addr)
	}

	return nil
}

func isLoopbackHost(host string) bool {
	if len(host) == len("localhost") && strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
