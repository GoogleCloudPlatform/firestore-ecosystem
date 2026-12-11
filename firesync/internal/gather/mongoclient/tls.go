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

package mongoclient

import (
	"crypto/tls"
	"fmt"
	"strings"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/gather/anonymize"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
)

const plaintextTransportIssue = "TLS is disabled (plaintext transport)"

// InspectConnectionTransport parses a MongoDB connection URI offline via
// pkg/config.InspectConnectionTransport and reports any transport security
// issues (plaintext transport or disabled certificate/hostname checks), along
// with whether TLS is enabled by the URI. An error is returned if the URI
// scheme or TLS query parameters are invalid or conflicting.
func InspectConnectionTransport(uri string) (issues []string, tlsEnabled bool, err error) {
	issues, err = config.InspectConnectionTransport(uri)
	if err != nil {
		sanitized := config.SanitizeConnectionString(uri)
		scrubbed := anonymize.ScrubURI(uri)
		if sanitized != "" && sanitized != scrubbed {
			return nil, false, fmt.Errorf("%s", strings.ReplaceAll(err.Error(), sanitized, scrubbed))
		}
		return nil, false, err
	}
	tlsEnabled = true
	for _, issue := range issues {
		if issue == plaintextTransportIssue {
			tlsEnabled = false
			break
		}
	}
	return issues, tlsEnabled, nil
}

// ValidateTransportSecurity verifies that uri uses valid TLS 1.2+ transport unless
// allowInsecure is true. When allowInsecure is true and transport issues exist, it
// returns a sanitized warning message and a nil error.
func ValidateTransportSecurity(uri string, allowInsecure bool) (warning string, err error) {
	issues, _, err := InspectConnectionTransport(uri)
	if err != nil {
		return "", err
	}
	if len(issues) == 0 {
		return "", nil
	}
	scrubbed := anonymize.ScrubURI(uri)
	if !allowInsecure {
		return "", fmt.Errorf(
			"MongoDB URI (%q) rejected by transport security policy (%s): enable TLS 1.2+ (for example ?tls=true or mongodb+srv://) or pass --allow-insecure-transport for local or debug environments",
			scrubbed, strings.Join(issues, "; "),
		)
	}
	return fmt.Sprintf(
		"MongoDB URI (%q) is using insecure transport (%s); --allow-insecure-transport is active and must not be used in production",
		scrubbed, strings.Join(issues, "; "),
	), nil
}

// EnforceMinTLSVersion ensures tlsCfg enforces at least TLS 1.2 when TLS is enabled,
// allocating a new *tls.Config when existing is nil and tlsEnabled is true.
func EnforceMinTLSVersion(existing *tls.Config, tlsEnabled bool) *tls.Config {
	if existing != nil {
		if existing.MinVersion < tls.VersionTLS12 {
			existing.MinVersion = tls.VersionTLS12
		}
		return existing
	}
	if tlsEnabled {
		return &tls.Config{MinVersion: tls.VersionTLS12}
	}
	return nil
}
