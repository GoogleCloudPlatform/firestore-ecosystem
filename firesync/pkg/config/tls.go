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
	"net"
	"net/url"
	"strconv"
	"strings"
	"unicode"
)

// IsValidMongoConnectionString checks offline (without DNS or network calls) that
// uri contains no ASCII control characters, starts with mongodb:// or mongodb+srv://,
// and has a structurally valid host authority. For mongodb+srv://, multi-host lists
// and explicit ports are rejected per the MongoDB SRV connection string specification.
func IsValidMongoConnectionString(uri string) bool {
	if hasControlChars(uri) {
		return false
	}
	rest, isSRV, ok := splitMongoScheme(uri)
	if !ok {
		return false
	}

	authority := rest
	if delimIdx := strings.IndexAny(rest, authorityDelimiters); delimIdx != -1 {
		authority = rest[:delimIdx]
	}

	hostList := authority
	if atIdx := strings.LastIndex(authority, "@"); atIdx != -1 {
		hostList = authority[atIdx+1:]
	}
	if hostList == "" || hasWhitespaceOrControl(hostList) {
		return false
	}
	if isSRV {
		return !strings.ContainsAny(hostList, ",:[]")
	}

	for _, entry := range strings.Split(hostList, ",") {
		if !isValidMongoHostPort(entry) {
			return false
		}
	}
	return true
}

func splitMongoScheme(uri string) (rest string, isSRV, ok bool) {
	lower := strings.ToLower(uri)
	switch {
	case strings.HasPrefix(lower, mongoSRVSchemePrefix):
		return uri[len(mongoSRVSchemePrefix):], true, true
	case strings.HasPrefix(lower, mongoSchemePrefix):
		return uri[len(mongoSchemePrefix):], false, true
	default:
		return "", false, false
	}
}

func isValidMongoHostPort(entry string) bool {
	if entry == "" {
		return false
	}
	if strings.HasPrefix(entry, "[") {
		if strings.HasSuffix(entry, "]") {
			addr := entry[1 : len(entry)-1]
			return addr != "" && !strings.ContainsAny(addr, "[]")
		}
		host, port, err := net.SplitHostPort(entry)
		return err == nil && host != "" && !strings.ContainsAny(host, "[]") && isValidPort(port)
	}
	if strings.ContainsAny(entry, "[]") {
		return false
	}
	if !strings.Contains(entry, ":") {
		return true
	}
	host, port, err := net.SplitHostPort(entry)
	return err == nil && host != "" && isValidPort(port)
}

func isValidPort(s string) bool {
	if s == "" || s[0] == '0' {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	port, err := strconv.Atoi(s)
	return err == nil && port >= 1 && port <= 65535
}

func hasControlChars(s string) bool {
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			return true
		}
	}
	return false
}

func hasWhitespaceOrControl(s string) bool {
	for _, r := range s {
		if r <= 0x20 || r == 0x7f || unicode.IsSpace(r) {
			return true
		}
	}
	return false
}

// InspectConnectionTransport parses a MongoDB connection URI offline and reports any
// transport security issues (plaintext transport or disabled certificate/hostname checks).
// An error is returned if the URI scheme, host authority, or TLS query parameters are
// invalid or conflicting.
func InspectConnectionTransport(uri string) ([]string, error) {
	trimmed := strings.TrimSpace(uri)
	_, isSRV, ok := splitMongoScheme(trimmed)
	if !ok {
		return nil, fmt.Errorf("invalid connection string: scheme must be %s or %s",
			mongoSchemePrefix, mongoSRVSchemePrefix)
	}
	if !IsValidMongoConnectionString(trimmed) {
		return nil, fmt.Errorf("invalid connection string: malformed host authority")
	}

	sanitized := SanitizeConnectionString(trimmed)
	// Parse query pairs from trimmed rather than sanitized so invalid percent-escapes
	// inside sensitive query values are still caught before reaching the driver.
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
				return nil, fmt.Errorf("invalid query option key in %q: %w", sanitized, err)
			}
			val, err := url.QueryUnescape(rawVal)
			if err != nil {
				if shouldMaskQueryParam(rawKey) {
					// Omit url.EscapeError details so raw bytes from sensitive values cannot leak.
					return nil, fmt.Errorf("invalid query option value for %q in %q: invalid URL escape", key, sanitized)
				}
				return nil, fmt.Errorf("invalid query option value for %q in %q: %w", key, sanitized, err)
			}

			switch strings.ToLower(key) {
			case "tls":
				b, err := parseTransportBool(key, val, sanitized)
				if err != nil {
					return nil, err
				}
				tlsOpt = &b
				tlsEnabled = b
			case "ssl":
				b, err := parseTransportBool(key, val, sanitized)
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
				b, err := parseTransportBool(key, val, sanitized)
				if err != nil {
					return nil, err
				}
				tlsInsecure = b
			case "tlsallowinvalidcertificates":
				b, err := parseTransportBool(key, val, sanitized)
				if err != nil {
					return nil, err
				}
				allowInvalidCerts = b
			case "tlsallowinvalidhostnames":
				b, err := parseTransportBool(key, val, sanitized)
				if err != nil {
					return nil, err
				}
				allowInvalidHosts = b
			}
		}
	}

	if tlsOpt != nil && sslOpt != nil && *tlsOpt != *sslOpt {
		return nil, fmt.Errorf("invalid connection string %q: conflicting tls and ssl options", sanitized)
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

func parseTransportBool(key, val, sanitizedURI string) (bool, error) {
	switch strings.ToLower(val) {
	case "true":
		return true, nil
	case "false":
		return false, nil
	default:
		return false, fmt.Errorf("invalid boolean value %q for %q in %q", val, key, sanitizedURI)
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
