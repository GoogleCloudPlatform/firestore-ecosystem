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

package mongouri

import (
	"errors"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"unicode"
)

// ParseEndpoint parses a MongoDB connection URI strictly offline (zero DNS or SRV lookups).
// It strips userinfo, path, query, and fragment, normalizes the scheme and host list,
// and never echoes rawURI, credentials, tokens, or query parameters in returned errors.
func ParseEndpoint(rawURI string) (scheme string, hosts []string, err error) {
	trimmed := strings.TrimSpace(rawURI)
	if trimmed == "" {
		return "", nil, errors.New("endpoint URI must not be empty")
	}

	parts, ok := splitRawURI(trimmed)
	if !ok {
		return "", nil, errors.New("endpoint URI must include scheme separator ://")
	}

	scheme, err = normalizeScheme(parts.rawScheme)
	if err != nil {
		return "", nil, err
	}

	if parts.hostList == "" {
		return "", nil, errors.New("endpoint URI must include at least one host")
	}
	if strings.IndexFunc(parts.hostList, unicode.IsSpace) >= 0 {
		return "", nil, errors.New("endpoint URI host list must not contain whitespace")
	}

	rawHosts := strings.Split(parts.hostList, ",")
	normalized, err := NormalizeHosts(scheme, rawHosts)
	if err != nil {
		return "", nil, err
	}
	return scheme, normalized, nil
}

// NormalizeHosts validates and canonicalizes rawHosts for scheme ("mongodb" or "mongodb+srv").
// It validates scheme case-insensitively, rejecting whitespace or unsupported schemes.
// For "mongodb", each host defaults to port 27017 when omitted, IPv6
// literals are canonicalized in brackets, and the returned slice is freshly allocated, sorted,
// and deduplicated. For "mongodb+srv", exactly one host without port, brackets, or empty DNS
// labels is required and returned lowercased in a freshly allocated slice. Returned errors
// never echo raw host inputs.
func NormalizeHosts(scheme string, rawHosts []string) ([]string, error) {
	normScheme, err := normalizeScheme(scheme)
	if err != nil {
		return nil, err
	}
	if len(rawHosts) == 0 {
		return nil, errors.New("endpoint URI must include at least one host")
	}

	if normScheme == SchemeMongoDBSRV {
		if len(rawHosts) != 1 {
			return nil, errors.New("mongodb+srv URI must specify exactly one host")
		}
		host, err := parseSRVHost(rawHosts[0])
		if err != nil {
			return nil, err
		}
		return []string{host}, nil
	}

	hosts := make([]string, 0, len(rawHosts))
	for _, seg := range rawHosts {
		hostPort, err := parseMongoHostPort(seg)
		if err != nil {
			return nil, err
		}
		hosts = append(hosts, hostPort)
	}
	slices.Sort(hosts)
	hosts = slices.Compact(hosts)
	return hosts, nil
}

// parseSRVHost validates a single mongodb+srv hostname (rejecting ports, brackets, whitespace,
// forbidden URI delimiters, and empty DNS labels) and lowercases it.
func parseSRVHost(raw string) (string, error) {
	if raw == "" {
		return "", errors.New("mongodb+srv host must not be empty")
	}
	if strings.IndexFunc(raw, unicode.IsSpace) >= 0 {
		return "", errors.New("mongodb+srv host must not contain whitespace")
	}
	if strings.ContainsAny(raw, ":[]") {
		return "", errors.New("mongodb+srv host must not specify a port or brackets")
	}
	if strings.ContainsAny(raw, "@?#/,") {
		return "", errors.New("mongodb+srv host contains forbidden URI delimiter")
	}
	host := strings.ToLower(raw)
	for _, label := range strings.Split(host, ".") {
		if label == "" {
			return "", errors.New("mongodb+srv host must not contain empty DNS labels")
		}
	}
	return host, nil
}

func parseMongoHostPort(seg string) (string, error) {
	if seg == "" {
		return "", errors.New("endpoint URI contains empty host entry")
	}
	if strings.IndexFunc(seg, unicode.IsSpace) >= 0 {
		return "", errors.New("endpoint URI host must not contain whitespace")
	}
	if strings.ContainsAny(seg, "@?#/,") {
		return "", errors.New("endpoint URI host contains forbidden URI delimiter")
	}

	if strings.HasPrefix(seg, "[") {
		closeIdx := strings.IndexByte(seg, ']')
		if closeIdx < 0 {
			return "", errors.New("endpoint URI contains unclosed IPv6 bracket")
		}
		hostPart := seg[1:closeIdx]
		after := seg[closeIdx+1:]
		if hostPart == "" {
			return "", errors.New("endpoint URI contains empty bracketed host")
		}
		if strings.ContainsAny(hostPart, "[]") {
			return "", errors.New("endpoint URI contains invalid nested brackets")
		}

		port := defaultMongoPort
		if after != "" {
			if after[0] != ':' {
				return "", errors.New("endpoint URI contains invalid suffix after IPv6 bracket")
			}
			var err error
			port, err = parseStrictPort(after[1:])
			if err != nil {
				return "", err
			}
		}

		addr, err := netip.ParseAddr(hostPart)
		if err != nil || !addr.Is6() {
			return "", errors.New("endpoint URI bracketed host must be a valid IPv6 literal")
		}
		return net.JoinHostPort(addr.String(), strconv.Itoa(port)), nil
	}

	if strings.ContainsAny(seg, "[]") {
		return "", errors.New("endpoint URI contains unexpected bracket in host")
	}

	colonCount := strings.Count(seg, ":")
	if colonCount > 1 {
		return "", errors.New("endpoint URI IPv6 address must be enclosed in brackets")
	}

	hostPart := seg
	port := defaultMongoPort
	if colonCount == 1 {
		var portStr string
		hostPart, portStr, _ = strings.Cut(seg, ":")
		var err error
		port, err = parseStrictPort(portStr)
		if err != nil {
			return "", err
		}
	}
	if hostPart == "" {
		return "", errors.New("endpoint URI contains empty host")
	}

	if addr, err := netip.ParseAddr(hostPart); err == nil {
		hostPart = addr.String()
	} else {
		hostPart = strings.ToLower(hostPart)
	}
	return net.JoinHostPort(hostPart, strconv.Itoa(port)), nil
}

func parseStrictPort(s string) (int, error) {
	if s == "" {
		return 0, errors.New("endpoint URI port must not be empty")
	}
	if s[0] == '0' {
		return 0, errors.New("endpoint URI port must not have leading zeros")
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, errors.New("endpoint URI port must contain only ASCII digits")
		}
	}
	port, err := strconv.Atoi(s)
	if err != nil || port < 1 || port > 65535 {
		return 0, errors.New("endpoint URI port must be between 1 and 65535")
	}
	return port, nil
}
