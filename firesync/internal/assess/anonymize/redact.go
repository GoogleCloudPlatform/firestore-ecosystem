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

// Package anonymize provides deterministic identifier hashing, warning sanitization,
// and MongoDB connection URI credential scrubbing for zero-PII workload captures.
package anonymize

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/url"
	"regexp"
	"sort"
	"strings"
)

// Redactor deterministically hashes database, collection, index, field, and node names
// when --anonymize-names is enabled so workload capture files can be shared externally
// without revealing proprietary schema or business naming.
type Redactor struct {
	enabled    bool
	salt       string
	randomSalt bool
}

// New creates a Redactor. If enabled is true and salt is empty, a random per-run salt is generated.
func New(enabled bool, salt string) *Redactor {
	randomSalt := false
	if enabled && salt == "" {
		randomSalt = true
		buf := make([]byte, 16)
		if _, err := rand.Read(buf); err == nil {
			salt = hex.EncodeToString(buf)
		} else {
			salt = "firesync-assess-default-salt"
		}
	}
	return &Redactor{enabled: enabled, salt: salt, randomSalt: randomSalt}
}

// Enabled reports whether identifier anonymization is active.
func (r *Redactor) Enabled() bool {
	return r != nil && r.enabled
}

// UsingRandomSalt reports whether anonymization is enabled with an auto-generated per-run salt.
func (r *Redactor) UsingRandomSalt() bool {
	return r != nil && r.enabled && r.randomSalt
}

func (r *Redactor) hash(prefix, raw string) string {
	if r == nil || !r.enabled || raw == "" {
		return raw
	}
	if raw == "_id" || raw == "_id_" {
		return raw
	}
	sum := sha256.Sum256([]byte(r.salt + ":" + prefix + ":" + raw))
	return fmt.Sprintf("%s_%s", prefix, hex.EncodeToString(sum[:5]))
}

// DB returns the redacted database name when enabled, or name unchanged.
func (r *Redactor) DB(name string) string { return r.hash("db", name) }

// Collection returns the redacted collection name when enabled, or name unchanged.
func (r *Redactor) Collection(name string) string { return r.hash("coll", name) }

// Index returns the redacted index name when enabled, preserving _id_.
func (r *Redactor) Index(name string) string { return r.hash("idx", name) }

// Field returns the redacted field path when enabled, preserving _id.
func (r *Redactor) Field(name string) string { return r.hash("field", name) }

// Node returns the redacted host or node identifier when enabled.
func (r *Redactor) Node(name string) string { return r.hash("node", name) }

// ReplicaSet returns the redacted replica-set name when enabled.
func (r *Redactor) ReplicaSet(name string) string { return r.hash("rs", name) }

// Shard returns the redacted shard identifier when enabled.
func (r *Redactor) Shard(name string) string { return r.hash("shard", name) }

// Cluster returns the redacted cluster identifier when enabled.
func (r *Redactor) Cluster(name string) string { return r.hash("cluster", name) }

// Path returns the redacted filesystem path when enabled.
func (r *Redactor) Path(p string) string { return r.hash("path", p) }

// Namespace returns the redacted "db.collection" namespace when enabled.
func (r *Redactor) Namespace(ns string) string {
	if r == nil || !r.enabled {
		return ns
	}
	parts := strings.SplitN(ns, ".", 2)
	if len(parts) != 2 {
		return r.Collection(ns)
	}
	return r.DB(parts[0]) + "." + r.Collection(parts[1])
}

const redactedTokenPattern = `(?:db|coll|idx|field|node|rs|shard|cluster|path)_[0-9a-f]{10}`

var (
	reMongoURIInMsg       = regexp.MustCompile(`mongodb(?:\+srv)?://[^\s"']+`)
	reRedactedTokenPrefix = regexp.MustCompile(`^` + redactedTokenPattern)
	reRedactedTokenExact  = regexp.MustCompile(`^` + redactedTokenPattern + `$`)
	reHostPortInMsg       = regexp.MustCompile(`\[[0-9a-fA-F:]+\]:\d{2,5}|\b(?:[a-zA-Z0-9-]+(?:\.[a-zA-Z0-9-]+)+|\d{1,3}(?:\.\d{1,3}){3}):\d{2,5}\b|\b[a-zA-Z][a-zA-Z0-9-]*:\d{4,5}\b`)
)

// IsRedactedToken reports whether tok is a canonical deterministic redaction token.
func IsRedactedToken(tok string) bool {
	return reRedactedTokenExact.MatchString(tok)
}

func splitTrailingURIPunct(raw string) (uriPart, trailing string) {
	end := len(raw)
	for end > 0 {
		switch raw[end-1] {
		case ',', ';', ')', '.', ':':
			end--
		default:
			return raw[:end], raw[end:]
		}
	}
	return raw, ""
}

var nonHostPortLabels = map[string]bool{
	"errcode": true, "code": true, "port": true, "line": true, "offset": true,
	"slowms": true, "millis": true, "numyields": true, "keysexamined": true,
	"docsexamined": true, "nreturned": true, "nmatched": true, "nmodified": true,
	"ndeleted": true, "nupserted": true, "keysinserted": true, "keysdeleted": true,
	"limit": true, "skip": true, "batchsize": true, "timeout": true,
	"http": true, "https": true, "tcp": true, "udp": true, "unix": true,
}

func isIdentChar(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '_'
}

func hasAlphaNum(s string) bool {
	for i := 0; i < len(s); i++ {
		b := s[i]
		if (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') {
			return true
		}
	}
	return false
}

// SanitizeWarning always scrubs credentials from any embedded MongoDB URIs (even when
// anonymization is disabled), and when anonymization is enabled also redacts known raw
// identifiers (namespaces, databases, collections, hosts, replica-set names, file paths)
// and host:port endpoints. Replacement is single-pass, token-boundary-aware, and idempotent.
func (r *Redactor) SanitizeWarning(msg string, replacements map[string]string) string {
	if msg == "" {
		return msg
	}
	if r == nil || !r.enabled {
		return reMongoURIInMsg.ReplaceAllStringFunc(msg, func(u string) string {
			uriPart, trailing := splitTrailingURIPunct(u)
			return ScrubURI(uriPart) + trailing
		})
	}
	out := reMongoURIInMsg.ReplaceAllStringFunc(msg, func(u string) string {
		uriPart, trailing := splitTrailingURIPunct(u)
		return r.Node(ScrubURI(uriPart)) + trailing
	})
	if len(replacements) > 0 {
		// Match longer tokens first so "db.coll" or full paths win over shorter prefixes.
		// Skip punctuation-only tokens (e.g., ".", "..", "/") so generic characters in prose
		// or numbers are never corrupted.
		keys := make([]string, 0, len(replacements))
		for k := range replacements {
			if k != "" && hasAlphaNum(k) {
				keys = append(keys, k)
			}
		}
		sort.Slice(keys, func(i, j int) bool {
			if len(keys[i]) != len(keys[j]) {
				return len(keys[i]) > len(keys[j])
			}
			return keys[i] < keys[j]
		})
		var sb strings.Builder
		sb.Grow(len(out))
		for i := 0; i < len(out); {
			// Skip already-redacted tokens so repeated passes and short names like "db" never double-mangle hashes.
			if i == 0 || !isIdentChar(out[i-1]) {
				if loc := reRedactedTokenPrefix.FindStringIndex(out[i:]); loc != nil {
					end := i + loc[1]
					if end == len(out) || !isIdentChar(out[end]) {
						sb.WriteString(out[i:end])
						i = end
						continue
					}
				}
			}
			matched := false
			for _, k := range keys {
				if len(k) > len(out)-i || out[i:i+len(k)] != k {
					continue
				}
				startOK := !isIdentChar(k[0]) || i == 0 || !isIdentChar(out[i-1])
				end := i + len(k)
				endOK := !isIdentChar(k[len(k)-1]) || end == len(out) || !isIdentChar(out[end])
				if startOK && endOK {
					sb.WriteString(replacements[k])
					i = end
					matched = true
					break
				}
			}
			if !matched {
				sb.WriteByte(out[i])
				i++
			}
		}
		out = sb.String()
	}
	out = reHostPortInMsg.ReplaceAllStringFunc(out, func(hp string) string {
		if !strings.HasPrefix(hp, "[") && !strings.Contains(hp, ".") {
			if colon := strings.LastIndexByte(hp, ':'); colon > 0 {
				if nonHostPortLabels[strings.ToLower(hp[:colon])] {
					return hp
				}
			}
		}
		return r.Node(hp)
	})
	return out
}

func isSecretQueryKey(key string) bool {
	lower := strings.ToLower(strings.TrimSpace(key))
	if lower == "authmechanismproperties" {
		return true
	}
	return strings.Contains(lower, "password") ||
		strings.Contains(lower, "passwd") ||
		strings.Contains(lower, "secret") ||
		strings.Contains(lower, "token")
}

func scrubURIQuery(rawQuery string) string {
	if rawQuery == "" {
		return ""
	}
	queryBody, frag, hasFrag := strings.Cut(rawQuery, "#")
	parts := strings.Split(queryBody, "&")
	changed := false
	for i, part := range parts {
		if part == "" {
			continue
		}
		eq := strings.IndexByte(part, '=')
		if eq <= 0 {
			continue
		}
		key := part[:eq]
		decodedKey, err := url.QueryUnescape(key)
		if err != nil {
			decodedKey = key
		}
		if isSecretQueryKey(decodedKey) {
			parts[i] = key + "=***"
			changed = true
		}
	}
	if !changed {
		return rawQuery
	}
	rebuilt := strings.Join(parts, "&")
	if hasFrag {
		return rebuilt + "#" + frag
	}
	return rebuilt
}

func isNumericPort(s string) bool {
	if len(s) == 0 || len(s) > 5 {
		return false
	}
	n := 0
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
		n = n*10 + int(s[i]-'0')
	}
	return n >= 1 && n <= 65535
}

func isValidHostChars(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		b := s[i]
		if (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') ||
			b == '.' || b == '-' || b == '_' || b == '%' {
			continue
		}
		return false
	}
	return true
}

func hasNumericPortSuffix(s string) bool {
	if s == "" {
		return false
	}
	if s[0] == '[' {
		end := strings.IndexByte(s, ']')
		if end <= 1 || end+2 > len(s) || s[end+1] != ':' {
			return false
		}
		return isNumericPort(s[end+2:])
	}
	colon := strings.LastIndexByte(s, ':')
	if colon <= 0 {
		return false
	}
	return isValidHostChars(s[:colon]) && isNumericPort(s[colon+1:])
}

func looksLikeMongoHost(entry string, isSRV bool) bool {
	if entry == "" {
		return false
	}
	if entry[0] == '[' {
		if isSRV {
			return false
		}
		end := strings.IndexByte(entry, ']')
		if end <= 1 {
			return false
		}
		inner := entry[1:end]
		for i := 0; i < len(inner); i++ {
			b := inner[i]
			if (b >= '0' && b <= '9') || (b >= 'a' && b <= 'f') || (b >= 'A' && b <= 'F') || b == ':' || b == '.' {
				continue
			}
			return false
		}
		suffix := entry[end+1:]
		if suffix == "" {
			return true
		}
		return len(suffix) > 1 && suffix[0] == ':' && isNumericPort(suffix[1:])
	}
	if colon := strings.IndexByte(entry, ':'); colon != -1 {
		if isSRV {
			return false
		}
		return isValidHostChars(entry[:colon]) && isNumericPort(entry[colon+1:])
	}
	return isValidHostChars(entry)
}

func looksLikeMongoHostList(hostList string, isSRV bool) bool {
	if hostList == "" {
		return false
	}
	if isSRV && strings.Contains(hostList, ",") {
		return false
	}
	for _, entry := range strings.Split(hostList, ",") {
		if !looksLikeMongoHost(entry, isSRV) {
			return false
		}
	}
	return true
}

func isSRVScheme(rawURI string) bool {
	return strings.HasPrefix(strings.ToLower(rawURI), "mongodb+srv://")
}

func splitMongoURIAuthAndQuery(rest string, isSRV bool) (authAndPath, query string) {
	for offset := 0; offset < len(rest); {
		rel := strings.IndexByte(rest[offset:], '?')
		if rel == -1 {
			break
		}
		qIdx := offset + rel
		offset = qIdx + 1
		before, after := rest[:qIdx], rest[qIdx+1:]
		qNoFrag, _, _ := strings.Cut(after, "#")
		if !strings.Contains(qNoFrag, "=") {
			continue
		}
		hostAndPath := before
		hasAtBefore := false
		if at := strings.LastIndex(before, "@"); at != -1 {
			hostAndPath = before[at+1:]
			hasAtBefore = true
		}
		hostList, _, _ := strings.Cut(hostAndPath, "/")
		if !looksLikeMongoHostList(hostList, isSRV) {
			continue
		}
		if lastAt := strings.LastIndex(qNoFrag, "@"); lastAt != -1 {
			afterAt, _, _ := strings.Cut(qNoFrag[lastAt+1:], "&")
			// Treat '@' as an authority separator if the token after it looks like host/path,
			// host:port, or a dotted host when no valid host/userinfo preceded '?'.
			if strings.Contains(afterAt, "/") ||
				hasNumericPortSuffix(afterAt) ||
				(strings.Contains(afterAt, ".") && (!hasAtBefore || !strings.ContainsAny(hostList, ".:"))) {
				continue
			}
		}
		return before, after
	}
	return rest, ""
}

// HasUnscrubbedURICreds reports whether rawURI contains MongoDB userinfo credentials that
// have not been replaced by the redacted placeholder, or any unredacted secret query param.
func HasUnscrubbedURICreds(rawURI string) bool {
	schemeEnd := strings.Index(rawURI, "://")
	if schemeEnd == -1 {
		return false
	}
	authAndPath, rawQuery := splitMongoURIAuthAndQuery(rawURI[schemeEnd+3:], isSRVScheme(rawURI))
	if at := strings.LastIndex(authAndPath, "@"); at != -1 {
		userinfo := authAndPath[:at]
		if userinfo != "***:***" && userinfo != "%2A%2A%2A:%2A%2A%2A" {
			return true
		}
	}
	if rawQuery != "" && scrubURIQuery(rawQuery) != rawQuery {
		return true
	}
	return false
}

// HasUnscrubbedURIsInText reports whether msg contains any MongoDB URI with
// unscrubbed userinfo credentials or secret-bearing query parameters.
func HasUnscrubbedURIsInText(msg string) bool {
	for _, u := range reMongoURIInMsg.FindAllString(msg, -1) {
		uriPart, _ := splitTrailingURIPunct(u)
		if HasUnscrubbedURICreds(uriPart) {
			return true
		}
	}
	return false
}

// ScrubURI strips userinfo/passwords and secret-bearing query parameters from MongoDB
// connection URIs before printing, logging, or recording warnings.
func ScrubURI(rawURI string) string {
	parsed, err := url.Parse(rawURI)
	if err == nil && (parsed.User != nil || !strings.Contains(rawURI, "@")) &&
		!strings.Contains(parsed.Path, "@") &&
		!strings.Contains(parsed.Fragment, "@") &&
		!strings.Contains(parsed.RawQuery, "@") {
		if parsed.User != nil {
			parsed.User = url.UserPassword("***", "***")
		}
		if parsed.RawQuery != "" {
			parsed.RawQuery = scrubURIQuery(parsed.RawQuery)
		}
		return parsed.String()
	}

	// Fallback for malformed URIs (for example, unescaped '/', '?', '#', or '%' in passwords):
	// locate the authority '@' without stopping early at '/', '?', or '#' inside a raw password,
	// and still scrub trailing query parameters.
	schemeEnd := strings.Index(rawURI, "://")
	if schemeEnd == -1 {
		return rawURI
	}
	prefix := rawURI[:schemeEnd+3]
	rest := rawURI[schemeEnd+3:]

	authAndPath, rawQuery := splitMongoURIAuthAndQuery(rest, isSRVScheme(rawURI))
	queryPart := ""
	if rawQuery != "" {
		queryPart = scrubURIQuery(rawQuery)
	}

	if at := strings.LastIndex(authAndPath, "@"); at != -1 {
		authAndPath = "***:***@" + authAndPath[at+1:]
	}
	if queryPart != "" {
		return prefix + authAndPath + "?" + queryPart
	}
	return prefix + authAndPath
}
