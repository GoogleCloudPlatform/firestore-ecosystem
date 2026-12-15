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
	"fmt"
	"net/url"
	"strings"
)

// InspectTransport parses a MongoDB connection URI offline and reports any
// transport security issues (plaintext transport or disabled certificate/hostname checks).
// An error is returned if the URI scheme or TLS query parameters are invalid or conflicting.
// Returned errors always use Sanitize to prevent credential leakage.
func InspectTransport(uri string) ([]string, error) {
	trimmed := strings.TrimSpace(uri)
	parts, ok := splitRawURI(trimmed)
	if !ok {
		return nil, fmt.Errorf("invalid connection string %q: scheme must be %s or %s",
			Sanitize(uri), mongoSchemePrefix, mongoSRVSchemePrefix)
	}
	scheme, err := normalizeScheme(parts.rawScheme)
	if err != nil {
		return nil, fmt.Errorf("invalid connection string %q: scheme must be %s or %s",
			Sanitize(uri), mongoSchemePrefix, mongoSRVSchemePrefix)
	}

	withoutFragment, _, _ := strings.Cut(parts.suffix, "#")
	_, query, hasQuery := strings.Cut(withoutFragment, "?")

	tlsEnabled := scheme == SchemeMongoDBSRV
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
				return nil, fmt.Errorf("invalid query option key in %q: %w", Sanitize(uri), err)
			}
			val, err := url.QueryUnescape(rawVal)
			if err != nil {
				return nil, fmt.Errorf("invalid query option value for %q in %q: %w", key, Sanitize(uri), err)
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
		return nil, fmt.Errorf("invalid connection string %q: conflicting tls and ssl options", Sanitize(uri))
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
		return false, fmt.Errorf("invalid boolean value %q for %q in %q", val, key, Sanitize(rawURI))
	}
}
