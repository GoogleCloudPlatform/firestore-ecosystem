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

package config

import (
	"fmt"
	"strings"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/mongouri"
)

// InspectConnectionTransport parses a MongoDB connection URI offline and reports any
// transport security issues (plaintext transport or disabled certificate/hostname checks).
// An error is returned if the URI scheme or TLS query parameters are invalid or conflicting.
func InspectConnectionTransport(uri string) ([]string, error) {
	return mongouri.InspectTransport(uri)
}

type endpointConn struct {
	pairIndex int
	role      string
	uri       string
}

func (c *Config) endpointConnections() []endpointConn {
	if c == nil {
		return nil
	}
	out := make([]endpointConn, 0, len(c.DatabasePairs)*2)
	for i, pair := range c.DatabasePairs {
		out = append(out,
			endpointConn{pairIndex: i, role: "source", uri: pair.Source.ConnectionString},
			endpointConn{pairIndex: i, role: "target", uri: pair.Target.ConnectionString},
		)
	}
	return out
}

// ValidateTransportSecurity verifies that all configured source and target connection
// strings use valid TLS 1.2+ transport unless AllowInsecureTransport is true.
func (c *Config) ValidateTransportSecurity() error {
	for _, ep := range c.endpointConnections() {
		issues, err := InspectConnectionTransport(ep.uri)
		if err != nil {
			return fmt.Errorf("database pair %d %s connectionString: %w", ep.pairIndex, ep.role, err)
		}
		if len(issues) > 0 && !c.AllowInsecureTransport {
			return fmt.Errorf(
				"database pair %d %s connectionString (%q) rejected by transport security policy (%s): enable TLS 1.2+ (for example ?tls=true or mongodb+srv://) or pass -allow-insecure-transport / set \"allowInsecureTransport\": true for local or debug environments",
				ep.pairIndex, ep.role, SanitizeConnectionString(ep.uri), strings.Join(issues, "; "),
			)
		}
	}
	return nil
}

// InsecureTransportWarnings returns sanitized warning messages for any source or target
// connection strings with disabled or weakened TLS when AllowInsecureTransport is enabled.
func (c *Config) InsecureTransportWarnings() []string {
	if c == nil || !c.AllowInsecureTransport {
		return nil
	}
	var warnings []string
	for _, ep := range c.endpointConnections() {
		issues, err := InspectConnectionTransport(ep.uri)
		if err != nil || len(issues) == 0 {
			continue
		}
		warnings = append(warnings, fmt.Sprintf(
			"database pair %d %s (%q) is using insecure transport (%s); allowInsecureTransport/-allow-insecure-transport is active and must not be used in production",
			ep.pairIndex, ep.role, SanitizeConnectionString(ep.uri), strings.Join(issues, "; "),
		))
	}
	return warnings
}
