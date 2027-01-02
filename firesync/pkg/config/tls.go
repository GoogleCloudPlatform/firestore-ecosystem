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
	"net/url"
	"strings"
)

// InspectConnectionTransport parses a MongoDB connection URI offline and reports any
// transport security issues (plaintext transport or disabled certificate/hostname checks).
// An error is returned if the URI scheme or TLS query parameters are invalid or conflicting.
func InspectConnectionTransport(uri string) ([]string, error) {
	trimmed := strings.TrimSpace(uri)
	lower := strings.ToLower(trimmed)

	var isSRV bool
	switch {
	case strings.HasPrefix(lower, mongoSRVSchemePrefix):
		isSRV = true
	case strings.HasPrefix(lower, mongoSchemePrefix):
		isSRV = false
	default:
		return nil, fmt.Errorf("invalid connection string %q: scheme must be %s or %s",
			SanitizeConnectionString(uri), mongoSchemePrefix, mongoSRVSchemePrefix)
	}

	withoutFragment, _, _ := strings.Cut(trimmed, "#")
	_, query, hasQuery := strings.Cut(withoutFragment, "?")

	tlsEnabled := isSRV
	var tlsOpt, sslOpt *bool
	var tlsInsecure, allowInvalidCerts, allowInvalidHosts bool

	if hasQuery && query != "" {
		pairs := strings.FieldsFunc(query, func(r rune) bool {
			return r == '&' || r == ';'
		})
		for _, pair := range pairs {
			rawKey, rawVal, hasEq := strings.Cut(pair, "=")
			if !hasEq || rawKey == "" {
				continue
			}
			key, err := url.QueryUnescape(rawKey)
			if err != nil {
				return nil, fmt.Errorf("invalid query option key in %q: %w", SanitizeConnectionString(uri), err)
			}
			val, err := url.QueryUnescape(rawVal)
			if err != nil {
				return nil, fmt.Errorf("invalid query option value for %q in %q: %w", key, SanitizeConnectionString(uri), err)
			}

			switch strings.ToLower(key) {
			case "tls":
				b, err := parseTransportBool(key, val, uri)
				if err != nil {
					return nil, err
				}
				tlsOpt = &b
				tlsEnabled = b
			case "ssl":
				b, err := parseTransportBool(key, val, uri)
				if err != nil {
					return nil, err
				}
				sslOpt = &b
				tlsEnabled = b
			case "tlscafile", "sslcertificateauthorityfile",
				"tlscertificatekeyfile", "sslclientcertificatekeyfile",
				"tlscertificatefile", "tlsprivatekeyfile",
				"tlsdisableocspendpointcheck":
				tlsEnabled = true
			case "tlsinsecure", "sslinsecure":
				b, err := parseTransportBool(key, val, uri)
				if err != nil {
					return nil, err
				}
				tlsInsecure = b
			case "tlsallowinvalidcertificates":
				b, err := parseTransportBool(key, val, uri)
				if err != nil {
					return nil, err
				}
				allowInvalidCerts = b
			case "tlsallowinvalidhostnames":
				b, err := parseTransportBool(key, val, uri)
				if err != nil {
					return nil, err
				}
				allowInvalidHosts = b
			}
		}
	}

	if tlsOpt != nil && sslOpt != nil && *tlsOpt != *sslOpt {
		return nil, fmt.Errorf("invalid connection string %q: conflicting tls and ssl options", SanitizeConnectionString(uri))
	}

	var issues []string
	if !tlsEnabled {
		issues = append(issues, "TLS is disabled (plaintext transport)")
	}
	if tlsInsecure {
		issues = append(issues, "tlsInsecure=true disables TLS certificate and hostname verification")
	}
	if allowInvalidCerts {
		issues = append(issues, "tlsAllowInvalidCertificates=true disables TLS certificate verification")
	}
	if allowInvalidHosts {
		issues = append(issues, "tlsAllowInvalidHostnames=true disables TLS hostname verification")
	}

	return issues, nil
}

func parseTransportBool(key, val, rawURI string) (bool, error) {
	switch strings.ToLower(val) {
	case "true":
		return true, nil
	case "false":
		return false, nil
	default:
		return false, fmt.Errorf("invalid boolean value %q for %q in %q", val, key, SanitizeConnectionString(rawURI))
	}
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

// ValidateConnectionTransport validates a single endpoint connection URI against
// FireSync's TLS 1.2+ transport security policy. When allowInsecure is false,
// plaintext or weakened-TLS URIs return a sanitized error; when allowInsecure is
// true, they return a sanitized warning string and a nil error.
func ValidateConnectionTransport(label, uri string, allowInsecure bool) (string, error) {
	issues, err := InspectConnectionTransport(uri)
	if err != nil {
		return "", fmt.Errorf("%s: %w", label, err)
	}
	if len(issues) == 0 {
		return "", nil
	}
	sanitized := SanitizeConnectionString(uri)
	if !allowInsecure {
		return "", fmt.Errorf(
			"%s (%q) rejected by transport security policy (%s): enable TLS 1.2+ (for example ?tls=true or mongodb+srv://) or pass -allow-insecure-transport / set \"allowInsecureTransport\": true for local or debug environments",
			label, sanitized, strings.Join(issues, "; "),
		)
	}
	return fmt.Sprintf(
		"%s (%q) is using insecure transport (%s); allowInsecureTransport/-allow-insecure-transport is active and must not be used in production",
		label, sanitized, strings.Join(issues, "; "),
	), nil
}

// ValidateTransportSecurity verifies that all configured source and target connection
// strings use valid TLS 1.2+ transport unless AllowInsecureTransport is true.
func (c *Config) ValidateTransportSecurity() error {
	for _, ep := range c.endpointConnections() {
		label := fmt.Sprintf("database pair %d %s connectionString", ep.pairIndex, ep.role)
		if _, err := ValidateConnectionTransport(label, ep.uri, c.AllowInsecureTransport); err != nil {
			return err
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
		label := fmt.Sprintf("database pair %d %s", ep.pairIndex, ep.role)
		if warn, err := ValidateConnectionTransport(label, ep.uri, true); err == nil && warn != "" {
			warnings = append(warnings, warn)
		}
	}
	return warnings
}
