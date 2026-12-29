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

package config_test

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"go.yaml.in/yaml/v3"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/config"
)

const (
	validSourceTLSURI = "mongodb://alice:src-pass-123@source.example.com:27017/orders?tls=true"
	validTargetSRVURI = "mongodb+srv://access_token:dst-token-456@target.example.net/orders?retryWrites=false"
)

func writeSecretFile(t *testing.T, name, content string, mode os.FileMode) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write secret file %q: %v", path, err)
	}
	if runtime.GOOS != "windows" {
		if err := os.Chmod(path, mode); err != nil {
			t.Fatalf("chmod secret file %q to %04o: %v", path, mode, err)
		}
		t.Cleanup(func() { _ = os.Chmod(path, 0o600) })
	}
	return path
}

func newTestSyncConfig(sourceFile, targetFile string) *config.SyncConfig {
	return &config.SyncConfig{
		SyncConfigVersion: config.SyncConfigVersion1,
		Spec: config.SyncSpec{
			StateDir: ".firesync",
			Source: config.EndpointConfig{
				ConnectionStringFile: sourceFile,
				Database:             "orders",
			},
			Target: config.EndpointConfig{
				ConnectionStringFile: targetFile,
				Database:             "orders-db",
			},
		},
	}
}

func TestResolveConnections_ValidFilesAndNonMutation(t *testing.T) {
	t.Run("0400 and 0600 regular files with trailing newlines", func(t *testing.T) {
		srcFile := writeSecretFile(t, "source.uri", validSourceTLSURI+"\n", 0o400)
		dstFile := writeSecretFile(t, "target.uri", "  "+validTargetSRVURI+"\r\n", 0o600)
		cfg := newTestSyncConfig(srcFile, dstFile)
		before := *cfg

		got, err := cfg.ResolveConnections(config.ResolveOptions{})
		if err != nil {
			t.Fatalf("ResolveConnections() failed: %v", err)
		}
		want := &config.ResolvedConnections{
			SourceURI: validSourceTLSURI,
			TargetURI: validTargetSRVURI,
		}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Fatalf("ResolveConnections() mismatch (-want +got):\n%s", diff)
		}
		if diff := cmp.Diff(before, *cfg); diff != "" {
			t.Fatalf("ResolveConnections() mutated SyncConfig (-want +got):\n%s", diff)
		}
	})

	t.Run("mixed-case MongoDB schemes, multi-host IPv6, and unescaped @ in password", func(t *testing.T) {
		srcURI := "MONGODB://alice:p@ss@h1.example.com:27017,[::1]:27017,[::1]/orders?replicaSet=rs0&tls=true"
		dstURI := "MongoDB+SRV://bob:dst-pass@target.example.net/orders"
		srcFile := writeSecretFile(t, "source.uri", srcURI, 0o600)
		dstFile := writeSecretFile(t, "target.uri", dstURI, 0o400)
		cfg := newTestSyncConfig(srcFile, dstFile)

		got, err := cfg.ResolveConnections(config.ResolveOptions{})
		if err != nil {
			t.Fatalf("ResolveConnections() failed: %v", err)
		}
		if got.SourceURI != srcURI {
			t.Errorf("SourceURI = %q, want %q", got.SourceURI, srcURI)
		}
		if got.TargetURI != dstURI {
			t.Errorf("TargetURI = %q, want %q", got.TargetURI, dstURI)
		}
		if len(got.Warnings) != 0 {
			t.Errorf("Warnings = %v, want empty", got.Warnings)
		}
	})

	t.Run("exact 64 KiB boundary succeeds", func(t *testing.T) {
		prefix := "mongodb://alice:src-pass@source.example.com:27017/orders?tls=true&appName="
		exact64KiB := prefix + strings.Repeat("a", 64*1024-len(prefix))
		srcFile := writeSecretFile(t, "exact.uri", exact64KiB, 0o600)
		dstFile := writeSecretFile(t, "target.uri", validTargetSRVURI, 0o600)
		cfg := newTestSyncConfig(srcFile, dstFile)

		got, err := cfg.ResolveConnections(config.ResolveOptions{})
		if err != nil {
			t.Fatalf("ResolveConnections(64 KiB file) failed: %v", err)
		}
		if got.SourceURI != exact64KiB {
			t.Errorf("len(SourceURI) = %d, want %d", len(got.SourceURI), len(exact64KiB))
		}
	})
}

func TestResolveConnections_SymlinksToValidFiles(t *testing.T) {
	srcTarget := writeSecretFile(t, "source-real.uri", validSourceTLSURI+"\n", 0o400)
	dstTarget := writeSecretFile(t, "target-real.uri", validTargetSRVURI+"\r\n", 0o600)

	linkDir := t.TempDir()
	srcLink := filepath.Join(linkDir, "source.link")
	dstLink := filepath.Join(linkDir, "target.link")
	if err := os.Symlink(srcTarget, srcLink); err != nil {
		if runtime.GOOS == "windows" {
			t.Skipf("os.Symlink unsupported without privileges on Windows: %v", err)
		}
		t.Fatalf("create source symlink: %v", err)
	}
	if err := os.Symlink(dstTarget, dstLink); err != nil {
		if runtime.GOOS == "windows" {
			t.Skipf("os.Symlink unsupported without privileges on Windows: %v", err)
		}
		t.Fatalf("create target symlink: %v", err)
	}

	cfg := newTestSyncConfig(srcLink, dstLink)
	got, err := cfg.ResolveConnections(config.ResolveOptions{})
	if err != nil {
		t.Fatalf("ResolveConnections(symlinks) failed: %v", err)
	}
	if got.SourceURI != validSourceTLSURI || got.TargetURI != validTargetSRVURI {
		t.Fatalf("ResolveConnections(symlinks) = (%q, %q), want (%q, %q)",
			got.SourceURI, got.TargetURI, validSourceTLSURI, validTargetSRVURI)
	}
}

func TestResolveConnections_WarnsOnPermissiveUnixModes(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX file mode bits are not inspected on Windows")
	}

	const secretPassword = "do-not-leak-perm-secret"
	secretURI := "mongodb://alice:" + secretPassword + "@source.example.com:27017/orders?tls=true"
	validTarget := writeSecretFile(t, "target.uri", validTargetSRVURI, 0o600)

	tests := []struct {
		name     string
		mode     os.FileMode
		wantMode string
		symlink  bool
	}{
		{name: "world readable with zero group bits 0604", mode: 0o604, wantMode: "0604"},
		{name: "group readable 0640", mode: 0o640, wantMode: "0640"},
		{name: "world readable 0644", mode: 0o644, wantMode: "0644"},
		{name: "world writable 0666", mode: 0o666, wantMode: "0666"},
		{name: "symlink to 0644 file", mode: 0o644, wantMode: "0644", symlink: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			path := writeSecretFile(t, "secret.uri", secretURI, tc.mode)
			if tc.symlink {
				linkPath := filepath.Join(t.TempDir(), "secret.link")
				if err := os.Symlink(path, linkPath); err != nil {
					t.Fatalf("create symlink: %v", err)
				}
				path = linkPath
			}

			cfg := newTestSyncConfig(path, validTarget)
			got, err := cfg.ResolveConnections(config.ResolveOptions{})
			if err != nil {
				t.Fatalf("ResolveConnections(mode %s) failed unexpectedly: %v", tc.wantMode, err)
			}
			if got.SourceURI != secretURI || got.TargetURI != validTargetSRVURI {
				t.Fatalf("ResolveConnections(mode %s) = (%q, %q), want (%q, %q)",
					tc.wantMode, got.SourceURI, got.TargetURI, secretURI, validTargetSRVURI)
			}
			if len(got.Warnings) != 1 {
				t.Fatalf("len(Warnings) = %d, want 1: %v", len(got.Warnings), got.Warnings)
			}
			for _, wantSub := range []string{"spec.source.connectionStringFile", path, tc.wantMode, "use 0400 or 0600"} {
				if !strings.Contains(got.Warnings[0], wantSub) {
					t.Errorf("Warnings[0] = %q, want substring %q", got.Warnings[0], wantSub)
				}
			}
			if strings.Contains(got.Warnings[0], secretPassword) {
				t.Fatalf("warning leaked secret password: %q", got.Warnings[0])
			}
		})
	}

	t.Run("owner-only 0400 and 0600 emit no warnings", func(t *testing.T) {
		srcFile := writeSecretFile(t, "source.uri", secretURI, 0o400)
		dstFile := writeSecretFile(t, "target.uri", validTargetSRVURI, 0o600)
		cfg := newTestSyncConfig(srcFile, dstFile)

		got, err := cfg.ResolveConnections(config.ResolveOptions{})
		if err != nil {
			t.Fatalf("ResolveConnections(0400/0600) failed: %v", err)
		}
		if len(got.Warnings) != 0 {
			t.Errorf("Warnings = %v, want empty", got.Warnings)
		}
	})

	t.Run("combines permissive mode and insecure transport warnings for source and target in order", func(t *testing.T) {
		const targetSecret = "do-not-leak-target-perm-secret"
		plainSrcURI := "mongodb://alice:" + secretPassword + "@source.example.com:27017/orders"
		weakDstURI := "mongodb://access_token:" + targetSecret + "@target.example.com:443/orders?tls=true&tlsAllowInvalidCertificates=true"
		srcFile := writeSecretFile(t, "plain-perm-src.uri", plainSrcURI, 0o644)
		dstFile := writeSecretFile(t, "weak-perm-dst.uri", weakDstURI, 0o640)
		cfg := newTestSyncConfig(srcFile, dstFile)

		if _, err := cfg.ResolveConnections(config.ResolveOptions{AllowInsecureTransport: false}); err == nil {
			t.Fatal("ResolveConnections(0644 plaintext, AllowInsecureTransport=false) succeeded, want transport policy error")
		}

		got, err := cfg.ResolveConnections(config.ResolveOptions{AllowInsecureTransport: true})
		if err != nil {
			t.Fatalf("ResolveConnections(permissive+insecure, AllowInsecureTransport=true) failed: %v", err)
		}
		if got.SourceURI != plainSrcURI || got.TargetURI != weakDstURI {
			t.Fatalf("ResolveConnections() = (%q, %q), want (%q, %q)", got.SourceURI, got.TargetURI, plainSrcURI, weakDstURI)
		}
		if len(got.Warnings) != 4 {
			t.Fatalf("len(Warnings) = %d, want 4: %v", len(got.Warnings), got.Warnings)
		}
		wantOrder := [][]string{
			{"spec.source.connectionStringFile", "0644", "use 0400 or 0600"},
			{"spec.source", "TLS is disabled", "alice:*****@"},
			{"spec.target.connectionStringFile", "0640", "use 0400 or 0600"},
			{"spec.target", "tlsAllowInvalidCertificates=true", "access_token:*****@"},
		}
		for i, wantSubs := range wantOrder {
			for _, sub := range wantSubs {
				if !strings.Contains(got.Warnings[i], sub) {
					t.Errorf("Warnings[%d] = %q, want substring %q", i, got.Warnings[i], sub)
				}
			}
		}
		joined := strings.Join(got.Warnings, "\n")
		if strings.Contains(joined, secretPassword) || strings.Contains(joined, targetSecret) {
			t.Fatalf("warnings leaked secret credentials: %s", joined)
		}
	})
}

func TestResolveConnections_RejectsInvalidFilesAndContents(t *testing.T) {
	t.Run("nil SyncConfig", func(t *testing.T) {
		var nilCfg *config.SyncConfig
		_, err := nilCfg.ResolveConnections(config.ResolveOptions{})
		if err == nil {
			t.Fatal("(*SyncConfig)(nil).ResolveConnections() succeeded, want error")
		}
		if want := "sync config must not be nil"; !strings.Contains(err.Error(), want) {
			t.Fatalf("error = %q, want substring %q", err.Error(), want)
		}
	})

	validSrc := writeSecretFile(t, "valid-src.uri", validSourceTLSURI, 0o600)
	validDst := writeSecretFile(t, "valid-dst.uri", validTargetSRVURI, 0o600)

	const rawToken = "oauth2.fake-secret-token"
	const secretPass = "super-secret-content-pw"

	tests := []struct {
		name      string
		setup     func(t *testing.T) *config.SyncConfig
		wantErr   []string
		forbidErr []string
	}{
		{
			name:    "blank source path",
			setup:   func(t *testing.T) *config.SyncConfig { return newTestSyncConfig("", validDst) },
			wantErr: []string{"spec.source.connectionStringFile must not be empty"},
		},
		{
			name:    "whitespace target path",
			setup:   func(t *testing.T) *config.SyncConfig { return newTestSyncConfig(validSrc, "   ") },
			wantErr: []string{"spec.target.connectionStringFile must not be empty"},
		},
		{
			name: "missing source file",
			setup: func(t *testing.T) *config.SyncConfig {
				return newTestSyncConfig(filepath.Join(t.TempDir(), "missing.uri"), validDst)
			},
			wantErr: []string{"spec.source.connectionStringFile", "missing.uri"},
		},
		{
			name: "missing target file",
			setup: func(t *testing.T) *config.SyncConfig {
				return newTestSyncConfig(validSrc, filepath.Join(t.TempDir(), "missing-dst.uri"))
			},
			wantErr: []string{"spec.target.connectionStringFile", "missing-dst.uri"},
		},
		{
			name: "dangling symlink",
			setup: func(t *testing.T) *config.SyncConfig {
				linkPath := filepath.Join(t.TempDir(), "dangling.link")
				if err := os.Symlink(filepath.Join(t.TempDir(), "nonexistent.uri"), linkPath); err != nil {
					if runtime.GOOS == "windows" {
						t.Skipf("os.Symlink unsupported without privileges on Windows: %v", err)
					}
					t.Fatalf("create dangling symlink: %v", err)
				}
				return newTestSyncConfig(linkPath, validDst)
			},
			wantErr: []string{"spec.source.connectionStringFile", "dangling.link"},
		},
		{
			name:    "directory path",
			setup:   func(t *testing.T) *config.SyncConfig { return newTestSyncConfig(t.TempDir(), validDst) },
			wantErr: []string{"spec.source.connectionStringFile", "must be a regular file"},
		},
		{
			name: "oversized file over 64 KiB",
			setup: func(t *testing.T) *config.SyncConfig {
				prefix := "mongodb://alice:" + secretPass + "@source.example.com:27017/orders?tls=true&pad="
				body := prefix + strings.Repeat("x", 64*1024-len(prefix)+1)
				return newTestSyncConfig(writeSecretFile(t, "huge.uri", body, 0o600), validDst)
			},
			wantErr:   []string{"spec.source.connectionStringFile", "exceeds maximum size of 65536 bytes"},
			forbidErr: []string{secretPass, "mongodb://"},
		},
		{
			name: "empty file",
			setup: func(t *testing.T) *config.SyncConfig {
				return newTestSyncConfig(writeSecretFile(t, "empty.uri", "", 0o600), validDst)
			},
			wantErr: []string{"spec.source.connectionStringFile", "must not be empty"},
		},
		{
			name: "whitespace-only file",
			setup: func(t *testing.T) *config.SyncConfig {
				return newTestSyncConfig(writeSecretFile(t, "spaces.uri", " \t\r\n ", 0o600), validDst)
			},
			wantErr: []string{"spec.source.connectionStringFile", "must not be empty"},
		},
		{
			name: "file containing trailing NUL byte",
			setup: func(t *testing.T) *config.SyncConfig {
				body := "mongodb://alice:" + secretPass + "@source.example.com:27017/orders?tls=true\x00"
				return newTestSyncConfig(writeSecretFile(t, "nul.uri", body, 0o600), validDst)
			},
			wantErr:   []string{"spec.source.connectionStringFile", "must not contain NUL bytes"},
			forbidErr: []string{secretPass},
		},
		{
			name: "file containing leading NUL byte",
			setup: func(t *testing.T) *config.SyncConfig {
				body := "\x00mongodb://alice:" + secretPass + "@source.example.com:27017/orders?tls=true"
				return newTestSyncConfig(writeSecretFile(t, "nul-lead.uri", body, 0o600), validDst)
			},
			wantErr:   []string{"spec.source.connectionStringFile", "must not contain NUL bytes"},
			forbidErr: []string{secretPass},
		},
		{
			name: "multiline file with embedded LF",
			setup: func(t *testing.T) *config.SyncConfig {
				body := "mongodb://alice:" + secretPass + "@a.example.com:27017/db?tls=true\nmongodb://b.example.com:27017/db?tls=true\n"
				return newTestSyncConfig(writeSecretFile(t, "multi-lf.uri", body, 0o600), validDst)
			},
			wantErr:   []string{"spec.source.connectionStringFile", "single-line connection string"},
			forbidErr: []string{secretPass},
		},
		{
			name: "multiline file with embedded CR",
			setup: func(t *testing.T) *config.SyncConfig {
				body := "mongodb://alice:" + secretPass + "@a.example.com:27017/db?tls=true\rmongodb://b.example.com:27017/db?tls=true"
				return newTestSyncConfig(writeSecretFile(t, "multi-cr.uri", body, 0o600), validDst)
			},
			wantErr:   []string{"spec.source.connectionStringFile", "single-line connection string"},
			forbidErr: []string{secretPass},
		},
		{
			name: "raw non-URI token never leaks",
			setup: func(t *testing.T) *config.SyncConfig {
				return newTestSyncConfig(validSrc, writeSecretFile(t, "token.txt", rawToken+"\n", 0o600))
			},
			wantErr:   []string{"spec.target.connectionStringFile", "token.txt", "mongodb:// or mongodb+srv://"},
			forbidErr: []string{rawToken},
		},
		{
			name: "non-MongoDB HTTPS scheme never leaks",
			setup: func(t *testing.T) *config.SyncConfig {
				body := "https://alice:" + secretPass + "@example.com/orders"
				return newTestSyncConfig(writeSecretFile(t, "https.uri", body, 0o600), validDst)
			},
			wantErr:   []string{"spec.source.connectionStringFile", "https.uri", "mongodb:// or mongodb+srv://"},
			forbidErr: []string{secretPass, "https://"},
		},
		{
			name: "bearer scheme with token never leaks",
			setup: func(t *testing.T) *config.SyncConfig {
				body := "bearer://secret-bearer-token"
				return newTestSyncConfig(writeSecretFile(t, "bearer.uri", body, 0o600), validDst)
			},
			wantErr:   []string{"spec.source.connectionStringFile", "bearer.uri", "mongodb:// or mongodb+srv://"},
			forbidErr: []string{"secret-bearer-token", "bearer://"},
		},
		{
			name: "https query api_key never leaks",
			setup: func(t *testing.T) *config.SyncConfig {
				body := "https://example.com?api_key=" + secretPass
				return newTestSyncConfig(writeSecretFile(t, "https-query.uri", body, 0o600), validDst)
			},
			wantErr:   []string{"spec.source.connectionStringFile", "https-query.uri", "mongodb:// or mongodb+srv://"},
			forbidErr: []string{secretPass, "https://"},
		},
		{
			name: "mistyped scheme never leaks",
			setup: func(t *testing.T) *config.SyncConfig {
				body := "mongod://alice:" + secretPass + "@example.com:27017/orders"
				return newTestSyncConfig(writeSecretFile(t, "typo.uri", body, 0o600), validDst)
			},
			wantErr:   []string{"spec.source.connectionStringFile", "typo.uri", "mongodb:// or mongodb+srv://"},
			forbidErr: []string{secretPass, "mongod://"},
		},
		{
			name: "empty mongodb+srv authority",
			setup: func(t *testing.T) *config.SyncConfig {
				return newTestSyncConfig(writeSecretFile(t, "empty-srv.uri", "mongodb+srv://", 0o600), validDst)
			},
			wantErr: []string{"spec.source.connectionStringFile", "empty-srv.uri", "valid mongodb:// or mongodb+srv://"},
		},
		{
			name: "hostless mongodb+srv with credentials never leaks",
			setup: func(t *testing.T) *config.SyncConfig {
				body := "mongodb+srv://alice:" + secretPass + "@"
				return newTestSyncConfig(writeSecretFile(t, "hostless-srv.uri", body, 0o600), validDst)
			},
			wantErr:   []string{"spec.source.connectionStringFile", "hostless-srv.uri", "valid mongodb:// or mongodb+srv://"},
			forbidErr: []string{secretPass},
		},
		{
			name: "hostless mongodb with query only",
			setup: func(t *testing.T) *config.SyncConfig {
				return newTestSyncConfig(writeSecretFile(t, "hostless-q.uri", "mongodb://?tls=true", 0o600), validDst)
			},
			wantErr: []string{"spec.source.connectionStringFile", "hostless-q.uri", "valid mongodb:// or mongodb+srv://"},
		},
		{
			name: "missing @ between password and host never leaks",
			setup: func(t *testing.T) *config.SyncConfig {
				body := "mongodb://alice:" + secretPass
				return newTestSyncConfig(writeSecretFile(t, "no-at.uri", body, 0o600), validDst)
			},
			wantErr:   []string{"spec.source.connectionStringFile", "no-at.uri", "valid mongodb:// or mongodb+srv://"},
			forbidErr: []string{secretPass},
		},
		{
			name: "unescaped slash in password never leaks",
			setup: func(t *testing.T) *config.SyncConfig {
				body := "mongodb://alice:pa/" + secretPass + "@host:27017/orders?tls=true"
				return newTestSyncConfig(writeSecretFile(t, "slash-pw.uri", body, 0o600), validDst)
			},
			wantErr:   []string{"spec.source.connectionStringFile", "slash-pw.uri", "valid mongodb:// or mongodb+srv://"},
			forbidErr: []string{secretPass, "pa/"},
		},
		{
			name: "unescaped question mark in password never leaks",
			setup: func(t *testing.T) *config.SyncConfig {
				body := "mongodb://alice:pa?tls=" + secretPass + "@host:27017/orders"
				return newTestSyncConfig(writeSecretFile(t, "query-pw.uri", body, 0o600), validDst)
			},
			wantErr:   []string{"spec.source.connectionStringFile", "query-pw.uri", "valid mongodb:// or mongodb+srv://"},
			forbidErr: []string{secretPass, "pa?"},
		},
		{
			name: "unescaped hash in password never leaks",
			setup: func(t *testing.T) *config.SyncConfig {
				body := "mongodb://alice:pa#" + secretPass + "@host:27017/orders"
				return newTestSyncConfig(writeSecretFile(t, "hash-pw.uri", body, 0o600), validDst)
			},
			wantErr:   []string{"spec.source.connectionStringFile", "hash-pw.uri", "valid mongodb:// or mongodb+srv://"},
			forbidErr: []string{secretPass, "pa#"},
		},
		{
			name: "invalid port out of range never leaks",
			setup: func(t *testing.T) *config.SyncConfig {
				body := "mongodb://alice:" + secretPass + "@host:65536/orders?tls=true"
				return newTestSyncConfig(writeSecretFile(t, "bad-port.uri", body, 0o600), validDst)
			},
			wantErr:   []string{"spec.source.connectionStringFile", "bad-port.uri", "valid mongodb:// or mongodb+srv://"},
			forbidErr: []string{secretPass},
		},
		{
			name: "invalid IPv6 bracket syntax never leaks",
			setup: func(t *testing.T) *config.SyncConfig {
				body := "mongodb://alice:" + secretPass + "@[::1/orders?tls=true"
				return newTestSyncConfig(writeSecretFile(t, "bad-ipv6.uri", body, 0o600), validDst)
			},
			wantErr:   []string{"spec.source.connectionStringFile", "bad-ipv6.uri", "valid mongodb:// or mongodb+srv://"},
			forbidErr: []string{secretPass},
		},
		{
			name: "nested IPv6 brackets never leaks",
			setup: func(t *testing.T) *config.SyncConfig {
				body := "mongodb://alice:" + secretPass + "@[::[1]]/orders?tls=true"
				return newTestSyncConfig(writeSecretFile(t, "nested-ipv6.uri", body, 0o600), validDst)
			},
			wantErr:   []string{"spec.source.connectionStringFile", "nested-ipv6.uri", "valid mongodb:// or mongodb+srv://"},
			forbidErr: []string{secretPass},
		},
		{
			name: "invalid IPv6 suffix without colon never leaks",
			setup: func(t *testing.T) *config.SyncConfig {
				body := "mongodb://alice:" + secretPass + "@[::1]extra/orders?tls=true"
				return newTestSyncConfig(writeSecretFile(t, "ipv6-suffix.uri", body, 0o600), validDst)
			},
			wantErr:   []string{"spec.source.connectionStringFile", "ipv6-suffix.uri", "valid mongodb:// or mongodb+srv://"},
			forbidErr: []string{secretPass},
		},
		{
			name: "stray bracket in hostname never leaks",
			setup: func(t *testing.T) *config.SyncConfig {
				body := "mongodb://alice:" + secretPass + "@host]:27017/orders?tls=true"
				return newTestSyncConfig(writeSecretFile(t, "stray-bracket.uri", body, 0o600), validDst)
			},
			wantErr:   []string{"spec.source.connectionStringFile", "stray-bracket.uri", "valid mongodb:// or mongodb+srv://"},
			forbidErr: []string{secretPass},
		},
		{
			name: "missing hostname before port never leaks",
			setup: func(t *testing.T) *config.SyncConfig {
				body := "mongodb://alice:" + secretPass + "@:27017/orders?tls=true"
				return newTestSyncConfig(writeSecretFile(t, "empty-hostname.uri", body, 0o600), validDst)
			},
			wantErr:   []string{"spec.source.connectionStringFile", "empty-hostname.uri", "valid mongodb:// or mongodb+srv://"},
			forbidErr: []string{secretPass},
		},
		{
			name: "empty host in comma-separated list never leaks",
			setup: func(t *testing.T) *config.SyncConfig {
				body := "mongodb://alice:" + secretPass + "@h1:27017,,h2:27017/orders?tls=true"
				return newTestSyncConfig(writeSecretFile(t, "empty-host.uri", body, 0o600), validDst)
			},
			wantErr:   []string{"spec.source.connectionStringFile", "empty-host.uri", "valid mongodb:// or mongodb+srv://"},
			forbidErr: []string{secretPass},
		},
		{
			name: "whitespace in hostlist never leaks",
			setup: func(t *testing.T) *config.SyncConfig {
				body := "mongodb://alice:" + secretPass + "@bad host:27017/orders?tls=true"
				return newTestSyncConfig(writeSecretFile(t, "space-host.uri", body, 0o600), validDst)
			},
			wantErr:   []string{"spec.source.connectionStringFile", "space-host.uri", "valid mongodb:// or mongodb+srv://"},
			forbidErr: []string{secretPass},
		},
		{
			name: "mongodb+srv with explicit port never leaks",
			setup: func(t *testing.T) *config.SyncConfig {
				body := "mongodb+srv://alice:" + secretPass + "@cluster.example.net:27017/orders"
				return newTestSyncConfig(writeSecretFile(t, "srv-port.uri", body, 0o600), validDst)
			},
			wantErr:   []string{"spec.source.connectionStringFile", "srv-port.uri", "valid mongodb:// or mongodb+srv://"},
			forbidErr: []string{secretPass},
		},
		{
			name: "mongodb+srv with multiple hosts never leaks",
			setup: func(t *testing.T) *config.SyncConfig {
				body := "mongodb+srv://alice:" + secretPass + "@h1.example.net,h2.example.net/orders"
				return newTestSyncConfig(writeSecretFile(t, "srv-multi.uri", body, 0o600), validDst)
			},
			wantErr:   []string{"spec.source.connectionStringFile", "srv-multi.uri", "valid mongodb:// or mongodb+srv://"},
			forbidErr: []string{secretPass},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := tc.setup(t)
			before := *cfg

			_, err := cfg.ResolveConnections(config.ResolveOptions{})
			if err == nil {
				t.Fatalf("ResolveConnections(%s) succeeded, want error containing %v", tc.name, tc.wantErr)
			}
			for _, wantSub := range tc.wantErr {
				if !strings.Contains(err.Error(), wantSub) {
					t.Errorf("error = %q, want substring %q", err.Error(), wantSub)
				}
			}
			for _, forbidSub := range tc.forbidErr {
				if strings.Contains(err.Error(), forbidSub) {
					t.Errorf("error leaked forbidden substring %q: %q", forbidSub, err.Error())
				}
			}
			if diff := cmp.Diff(before, *cfg); diff != "" {
				t.Errorf("ResolveConnections(%s) mutated SyncConfig (-want +got):\n%s", tc.name, diff)
			}
		})
	}
}

func TestResolveConnections_TransportSecurityPolicy(t *testing.T) {
	const srcSecret = "plain-src-pw"
	const dstSecret = "weak-dst-pw"
	plaintextSrcURI := "mongodb://alice:" + srcSecret + "@source.example.com:27017/orders"
	weakenedDstURI := "mongodb://access_token:" + dstSecret + "@target.example.com:443/orders?tls=true&tlsAllowInvalidCertificates=true"

	t.Run("rejects plaintext source without AllowInsecureTransport", func(t *testing.T) {
		srcFile := writeSecretFile(t, "plain-src.uri", plaintextSrcURI, 0o600)
		dstFile := writeSecretFile(t, "tls-dst.uri", validTargetSRVURI, 0o600)
		cfg := newTestSyncConfig(srcFile, dstFile)

		_, err := cfg.ResolveConnections(config.ResolveOptions{AllowInsecureTransport: false})
		if err == nil {
			t.Fatal("ResolveConnections(plaintext) succeeded, want transport security error")
		}
		for _, wantSub := range []string{"spec.source.connectionStringFile", "alice:*****@", "TLS is disabled", "--allow-insecure-transport"} {
			if !strings.Contains(err.Error(), wantSub) {
				t.Errorf("error = %q, want substring %q", err.Error(), wantSub)
			}
		}
		if strings.Contains(err.Error(), srcSecret) {
			t.Fatalf("error leaked source password: %v", err)
		}
		if strings.Contains(err.Error(), "allowInsecureTransport") {
			t.Errorf("error should direct users to CLI flag, not config field: %q", err.Error())
		}
	})

	t.Run("rejects weakened TLS target without AllowInsecureTransport", func(t *testing.T) {
		weakURIs := []struct {
			name    string
			uri     string
			wantSub string
		}{
			{
				name:    "tlsAllowInvalidCertificates",
				uri:     weakenedDstURI,
				wantSub: "tlsAllowInvalidCertificates=true",
			},
			{
				name:    "tlsInsecure",
				uri:     "mongodb://access_token:" + dstSecret + "@target.example.com:443/orders?tls=true&tlsInsecure=true",
				wantSub: "tlsInsecure=true",
			},
			{
				name:    "tlsAllowInvalidHostnames",
				uri:     "mongodb://access_token:" + dstSecret + "@target.example.com:443/orders?tls=true&tlsAllowInvalidHostnames=true",
				wantSub: "tlsAllowInvalidHostnames=true",
			},
			{
				name:    "srv with tls=false",
				uri:     "mongodb+srv://access_token:" + dstSecret + "@target.example.net/orders?tls=false",
				wantSub: "TLS is disabled",
			},
		}

		srcFile := writeSecretFile(t, "tls-src.uri", validSourceTLSURI, 0o600)
		for _, tc := range weakURIs {
			t.Run(tc.name, func(t *testing.T) {
				dstFile := writeSecretFile(t, "weak-dst.uri", tc.uri, 0o600)
				cfg := newTestSyncConfig(srcFile, dstFile)

				_, err := cfg.ResolveConnections(config.ResolveOptions{AllowInsecureTransport: false})
				if err == nil {
					t.Fatalf("ResolveConnections(%s) succeeded, want transport security error", tc.name)
				}
				for _, wantSub := range []string{"spec.target.connectionStringFile", "access_token:*****@", tc.wantSub, "--allow-insecure-transport"} {
					if !strings.Contains(err.Error(), wantSub) {
						t.Errorf("error = %q, want substring %q", err.Error(), wantSub)
					}
				}
				if strings.Contains(err.Error(), dstSecret) {
					t.Fatalf("error leaked target password: %v", err)
				}
				if strings.Contains(err.Error(), "allowInsecureTransport") {
					t.Errorf("error should direct users to CLI flag, not config field: %q", err.Error())
				}
			})
		}
	})

	t.Run("AllowInsecureTransport permits plaintext and weakened TLS with sanitized warnings", func(t *testing.T) {
		srcFile := writeSecretFile(t, "plain-src.uri", plaintextSrcURI, 0o600)
		dstFile := writeSecretFile(t, "weak-dst.uri", weakenedDstURI, 0o600)
		cfg := newTestSyncConfig(srcFile, dstFile)

		got, err := cfg.ResolveConnections(config.ResolveOptions{AllowInsecureTransport: true})
		if err != nil {
			t.Fatalf("ResolveConnections(AllowInsecureTransport: true) failed: %v", err)
		}
		if got.SourceURI != plaintextSrcURI {
			t.Errorf("SourceURI = %q, want %q", got.SourceURI, plaintextSrcURI)
		}
		if got.TargetURI != weakenedDstURI {
			t.Errorf("TargetURI = %q, want %q", got.TargetURI, weakenedDstURI)
		}
		if len(got.Warnings) != 2 {
			t.Fatalf("len(Warnings) = %d, want 2: %v", len(got.Warnings), got.Warnings)
		}
		for _, wantSub := range []string{"spec.source", "alice:*****@", "TLS is disabled", "--allow-insecure-transport"} {
			if !strings.Contains(got.Warnings[0], wantSub) {
				t.Errorf("Warnings[0] = %q, want substring %q", got.Warnings[0], wantSub)
			}
		}
		for _, wantSub := range []string{"spec.target", "access_token:*****@", "tlsAllowInvalidCertificates=true", "--allow-insecure-transport"} {
			if !strings.Contains(got.Warnings[1], wantSub) {
				t.Errorf("Warnings[1] = %q, want substring %q", got.Warnings[1], wantSub)
			}
		}
		joined := strings.Join(got.Warnings, "\n")
		if strings.Contains(joined, srcSecret) || strings.Contains(joined, dstSecret) {
			t.Fatalf("warnings leaked raw passwords: %s", joined)
		}
		if strings.Contains(joined, "allowInsecureTransport") {
			t.Errorf("warnings should reference CLI flag only, got: %s", joined)
		}
	})

	t.Run("conflicting or invalid TLS query params rejected even with AllowInsecureTransport", func(t *testing.T) {
		badURIs := []struct {
			name    string
			uri     string
			wantSub string
		}{
			{
				name:    "conflicting tls=true and ssl=false",
				uri:     "mongodb://alice:" + srcSecret + "@source.example.com:27017/orders?tls=true&ssl=false",
				wantSub: "conflicting tls and ssl options",
			},
			{
				name:    "conflicting duplicate tls=false and tls=true",
				uri:     "mongodb://alice:" + srcSecret + "@source.example.com:27017/orders?tls=false&tls=true",
				wantSub: "conflicting tls and ssl options",
			},
			{
				name:    "conflicting duplicate ssl=false and ssl=true",
				uri:     "mongodb://alice:" + srcSecret + "@source.example.com:27017/orders?ssl=false&ssl=true",
				wantSub: "conflicting tls and ssl options",
			},
			{
				name:    "invalid tls boolean",
				uri:     "mongodb://alice:" + srcSecret + "@source.example.com:27017/orders?tls=maybe",
				wantSub: `invalid boolean value "maybe"`,
			},
		}

		dstFile := writeSecretFile(t, "tls-dst.uri", validTargetSRVURI, 0o600)
		for _, tc := range badURIs {
			t.Run(tc.name, func(t *testing.T) {
				srcFile := writeSecretFile(t, "bad-tls.uri", tc.uri, 0o600)
				cfg := newTestSyncConfig(srcFile, dstFile)

				_, err := cfg.ResolveConnections(config.ResolveOptions{AllowInsecureTransport: true})
				if err == nil {
					t.Fatalf("ResolveConnections(%s) succeeded, want error", tc.name)
				}
				for _, wantSub := range []string{"spec.source.connectionStringFile", "alice:*****@", tc.wantSub} {
					if !strings.Contains(err.Error(), wantSub) {
						t.Errorf("error = %q, want substring %q", err.Error(), wantSub)
					}
				}
				if strings.Contains(err.Error(), srcSecret) {
					t.Fatalf("error leaked source password: %v", err)
				}
			})
		}
	})
	t.Run("hash in query value cannot bypass TLS 1.2+ policy", func(t *testing.T) {
		bypassURIs := []struct {
			name    string
			uri     string
			wantSub string
		}{
			{
				name:    "srv with hash before tls=false",
				uri:     "mongodb+srv://alice:" + srcSecret + "@source.example.net/orders?appName=a#b&tls=false",
				wantSub: "TLS is disabled",
			},
			{
				name:    "tls=true with hash before tlsInsecure=true",
				uri:     "mongodb://alice:" + srcSecret + "@source.example.com:27017/orders?tls=true&appName=a#b&tlsInsecure=true",
				wantSub: "tlsInsecure=true",
			},
		}

		dstFile := writeSecretFile(t, "tls-dst.uri", validTargetSRVURI, 0o600)
		for _, tc := range bypassURIs {
			t.Run(tc.name, func(t *testing.T) {
				srcFile := writeSecretFile(t, "hash-bypass.uri", tc.uri, 0o600)
				cfg := newTestSyncConfig(srcFile, dstFile)

				_, err := cfg.ResolveConnections(config.ResolveOptions{AllowInsecureTransport: false})
				if err == nil {
					t.Fatalf("ResolveConnections(%s) succeeded, want transport policy rejection", tc.name)
				}
				if !strings.Contains(err.Error(), tc.wantSub) {
					t.Errorf("error = %q, want substring %q", err.Error(), tc.wantSub)
				}
				if strings.Contains(err.Error(), srcSecret) {
					t.Fatalf("error leaked source password: %v", err)
				}
			})
		}
	})
}

func TestResolveConnections_RedactsSensitiveQueryParams(t *testing.T) {
	validDst := writeSecretFile(t, "tls-dst.uri", validTargetSRVURI, 0o600)

	t.Run("masks sensitive query params in policy errors and warnings while preserving raw URI on success", func(t *testing.T) {
		srcURI := "mongodb://alice:user-pw-1@source.example.com:27017/orders?tls=false&tlsCertificateKeyFilePassword=key-pass-99#key-suffix;sslClientCertificateKeyPassword=ssl-pass-88&authMechanismProperties=AWS_SESSION_TOKEN:aws-tok-77#tok-suffix"
		srcFile := writeSecretFile(t, "sensitive-query.uri", srcURI, 0o600)
		cfg := newTestSyncConfig(srcFile, validDst)

		_, err := cfg.ResolveConnections(config.ResolveOptions{AllowInsecureTransport: false})
		if err == nil {
			t.Fatal("ResolveConnections(AllowInsecureTransport: false) succeeded, want transport policy error")
		}
		for _, secret := range []string{"user-pw-1", "key-pass-99", "key-suffix", "ssl-pass-88", "aws-tok-77", "tok-suffix"} {
			if strings.Contains(err.Error(), secret) {
				t.Errorf("policy error leaked %q: %q", secret, err.Error())
			}
		}
		wantMasked := "mongodb://alice:*****@source.example.com:27017/orders?tls=false&tlsCertificateKeyFilePassword=*****;sslClientCertificateKeyPassword=*****&authMechanismProperties=*****"
		if !strings.Contains(err.Error(), wantMasked) {
			t.Errorf("policy error = %q, want masked URI %q", err.Error(), wantMasked)
		}

		res, err := cfg.ResolveConnections(config.ResolveOptions{AllowInsecureTransport: true})
		if err != nil {
			t.Fatalf("ResolveConnections(AllowInsecureTransport: true) failed: %v", err)
		}
		if res.SourceURI != srcURI {
			t.Errorf("SourceURI was altered: got %q, want original %q", res.SourceURI, srcURI)
		}
		if len(res.Warnings) != 1 {
			t.Fatalf("len(Warnings) = %d, want 1: %v", len(res.Warnings), res.Warnings)
		}
		for _, secret := range []string{"user-pw-1", "key-pass-99", "key-suffix", "ssl-pass-88", "aws-tok-77", "tok-suffix"} {
			if strings.Contains(res.Warnings[0], secret) {
				t.Errorf("warning leaked %q: %q", secret, res.Warnings[0])
			}
		}
		if !strings.Contains(res.Warnings[0], wantMasked) {
			t.Errorf("Warnings[0] = %q, want masked URI %q", res.Warnings[0], wantMasked)
		}
	})

	t.Run("masks sensitive query params and malformed keys in InspectConnectionTransport errors", func(t *testing.T) {
		cases := []struct {
			name      string
			uri       string
			wantErr   []string
			forbidErr []string
		}{
			{
				name:      "conflicting tls and ssl with tlsCertificateKeyFilePassword",
				uri:       "mongodb://alice:user-pw-1@source.example.com:27017/orders?tls=true&ssl=false&tlsCertificateKeyFilePassword=key-pass-99",
				wantErr:   []string{"conflicting tls and ssl options", "tlsCertificateKeyFilePassword=*****"},
				forbidErr: []string{"user-pw-1", "key-pass-99"},
			},
			{
				name:      "semicolon separated sslClientCertificateKeyPassword and authMechanismProperties on invalid tls",
				uri:       "mongodb://alice:user-pw-1@source.example.com:27017/orders?sslClientCertificateKeyPassword=ssl-pass-88;AuthMechanismProperties=AWS_SESSION_TOKEN:aws-tok-77;tls=maybe",
				wantErr:   []string{`invalid boolean value "maybe"`, "sslClientCertificateKeyPassword=*****", "AuthMechanismProperties=*****"},
				forbidErr: []string{"user-pw-1", "ssl-pass-88", "aws-tok-77"},
			},
			{
				name:      "malformed percent-escaped query key masks its value",
				uri:       "mongodb://alice:user-pw-1@source.example.com:27017/orders?tls=true&%ZZ=opaque-key-secret",
				wantErr:   []string{"invalid query option key", "%ZZ=*****"},
				forbidErr: []string{"user-pw-1", "opaque-key-secret"},
			},
			{
				name:      "invalid percent-escape in tlsCertificateKeyFilePassword never leaks",
				uri:       "mongodb://alice:user-pw-1@source.example.com:27017/orders?tls=true&tlsCertificateKeyFilePassword=super%secret",
				wantErr:   []string{`invalid query option value for "tlsCertificateKeyFilePassword"`, "tlsCertificateKeyFilePassword=*****", "invalid URL escape"},
				forbidErr: []string{"user-pw-1", "super%secret", "%se"},
			},
			{
				name:      "invalid percent-escape in sslClientCertificateKeyPassword never leaks",
				uri:       "mongodb://alice:user-pw-1@source.example.com:27017/orders?tls=true&sslClientCertificateKeyPassword=%ZZ",
				wantErr:   []string{`invalid query option value for "sslClientCertificateKeyPassword"`, "sslClientCertificateKeyPassword=*****", "invalid URL escape"},
				forbidErr: []string{"user-pw-1", "%ZZ"},
			},
			{
				name:      "invalid percent-escape in authMechanismProperties never leaks",
				uri:       "mongodb://alice:user-pw-1@source.example.com:27017/orders?tls=true&authMechanismProperties=AWS_SESSION_TOKEN:tok%ZZ",
				wantErr:   []string{`invalid query option value for "authMechanismProperties"`, "authMechanismProperties=*****", "invalid URL escape"},
				forbidErr: []string{"user-pw-1", "AWS_SESSION_TOKEN", "tok%ZZ", "%ZZ"},
			},
			{
				name:      "invalid percent-escape in tls option fails without leaking password",
				uri:       "mongodb://alice:user-pw-1@source.example.com:27017/orders?tls=%ZZ",
				wantErr:   []string{`invalid query option value for "tls"`, "alice:*****@", "invalid URL escape"},
				forbidErr: []string{"user-pw-1"},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				srcFile := writeSecretFile(t, "bad-query.uri", tc.uri, 0o600)
				cfg := newTestSyncConfig(srcFile, validDst)

				_, err := cfg.ResolveConnections(config.ResolveOptions{AllowInsecureTransport: true})
				if err == nil {
					t.Fatalf("ResolveConnections(%s) succeeded, want error", tc.name)
				}
				for _, wantSub := range tc.wantErr {
					if !strings.Contains(err.Error(), wantSub) {
						t.Errorf("error = %q, want substring %q", err.Error(), wantSub)
					}
				}
				for _, secret := range tc.forbidErr {
					if strings.Contains(err.Error(), secret) {
						t.Errorf("error leaked %q: %q", secret, err.Error())
					}
				}
			})
		}
	})
}

func TestResolvedConnections_RedactionAndSerialization(t *testing.T) {
	t.Run("masks URI credentials and sensitive query params in String and GoString", func(t *testing.T) {
		res := config.ResolvedConnections{
			SourceURI: "mongodb://alice:src-pass-123@source.example.com:27017/orders?tls=true&tlsCertificateKeyFilePassword=key-pass-99#key-suffix;authMechanismProperties=AWS_SESSION_TOKEN:aws-tok-77#tok-suffix",
			TargetURI: "mongodb+srv://access_token:p@ss-word-456@target.example.net/orders?sslClientCertificateKeyPassword=ssl-pass-88&retryWrites=false",
			Warnings:  []string{"example warning"},
		}
		formats := []struct {
			verb string
			out  string
		}{
			{verb: "String()", out: res.String()},
			{verb: "GoString()", out: res.GoString()},
			{verb: "%s", out: fmt.Sprintf("%s", res)},
			{verb: "%v", out: fmt.Sprintf("%v", res)},
			{verb: "%+v", out: fmt.Sprintf("%+v", res)},
			{verb: "%#v", out: fmt.Sprintf("%#v", res)},
			{verb: "ptr %v", out: fmt.Sprintf("%v", &res)},
			{verb: "ptr %#v", out: fmt.Sprintf("%#v", &res)},
		}

		wantSrc := "mongodb://alice:*****@source.example.com:27017/orders?tls=true&tlsCertificateKeyFilePassword=*****;authMechanismProperties=*****"
		wantDst := "mongodb+srv://access_token:*****@target.example.net/orders?sslClientCertificateKeyPassword=*****&retryWrites=false"
		secrets := []string{"src-pass-123", "p@ss-word-456", "key-pass-99", "key-suffix", "aws-tok-77", "tok-suffix", "ssl-pass-88"}

		for _, f := range formats {
			for _, secret := range secrets {
				if strings.Contains(f.out, secret) {
					t.Errorf("%s leaked %q: %s", f.verb, secret, f.out)
				}
			}
			if !strings.Contains(f.out, wantSrc) {
				t.Errorf("%s = %q, want masked source %q", f.verb, f.out, wantSrc)
			}
			if !strings.Contains(f.out, wantDst) {
				t.Errorf("%s = %q, want masked target %q", f.verb, f.out, wantDst)
			}
		}
	})

	t.Run("redacts non-MongoDB schemes and malformed authorities as [REDACTED]", func(t *testing.T) {
		cases := []struct {
			name   string
			raw    string
			secret string
		}{
			{name: "raw non-URI token", raw: "oauth2.fake-secret-token", secret: "oauth2.fake-secret-token"},
			{name: "bearer scheme", raw: "bearer://secret-bearer-token", secret: "secret-bearer-token"},
			{name: "https scheme with token user", raw: "https://api-token-secret@example.com/path", secret: "api-token-secret"},
			{name: "empty scheme with separator", raw: "://raw-secret-value", secret: "raw-secret-value"},
			{name: "mongodb missing @", raw: "mongodb://alice:missing-at-secret", secret: "missing-at-secret"},
			{name: "mongodb unescaped slash in password", raw: "mongodb://alice:pa/slash-secret@host:27017/orders", secret: "slash-secret"},
			{name: "mongodb numeric password prefix before slash", raw: "mongodb://alice:1234/slash-secret@host:27017/orders?tls=false", secret: "slash-secret"},
			{name: "mongodb numeric password prefix before query", raw: "mongodb://alice:1234?query-secret@host:27017/orders", secret: "query-secret"},
			{name: "mongodb numeric password prefix before hash", raw: "mongodb://alice:1234#hash-secret@host:27017/orders", secret: "hash-secret"},
			{name: "mongodb+srv hostless credentials", raw: "mongodb+srv://alice:hostless-secret@", secret: "hostless-secret"},
			{name: "mongodb+srv explicit port", raw: "mongodb+srv://alice:srv-port-secret@cluster.example.net:27017/orders", secret: "srv-port-secret"},
			{name: "mongodb+srv multiple hosts", raw: "mongodb+srv://alice:srv-multi-secret@h1.example.net,h2.example.net/orders", secret: "srv-multi-secret"},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				res := config.ResolvedConnections{SourceURI: tc.raw}
				for _, formatted := range []string{res.String(), res.GoString()} {
					if strings.Contains(formatted, tc.secret) {
						t.Fatalf("formatted output leaked %q: %s", tc.secret, formatted)
					}
					if !strings.Contains(formatted, `SourceURI:"[REDACTED]"`) {
						t.Errorf("formatted = %q, want SourceURI:\"[REDACTED]\"", formatted)
					}
				}
			})
		}
	})

	t.Run("preserves empty URIs and formats nil pointer safely", func(t *testing.T) {
		empty := config.ResolvedConnections{}
		for _, formatted := range []string{empty.String(), empty.GoString()} {
			if strings.Contains(formatted, "[REDACTED]") {
				t.Errorf("empty ResolvedConnections unexpectedly redacted: %s", formatted)
			}
			if !strings.Contains(formatted, `SourceURI:""`) || !strings.Contains(formatted, `TargetURI:""`) {
				t.Errorf("formatted = %q, want empty SourceURI and TargetURI", formatted)
			}
		}

		var nilConn *config.ResolvedConnections
		for _, verb := range []string{"%s", "%v", "%+v", "%#v"} {
			if got := fmt.Sprintf(verb, nilConn); got != "<nil>" {
				t.Errorf("fmt.Sprintf(%s, nil) = %q, want %q", verb, got, "<nil>")
			}
		}
	})

	t.Run("json.Marshal omits SourceURI and TargetURI", func(t *testing.T) {
		res := config.ResolvedConnections{
			SourceURI: "mongodb://alice:json-src-secret@source.example.com:27017/orders?tls=true",
			TargetURI: "mongodb+srv://bob:json-dst-secret@target.example.net/orders",
			Warnings:  []string{"sanitized warning"},
		}
		data, err := json.Marshal(res)
		if err != nil {
			t.Fatalf("json.Marshal(ResolvedConnections) failed: %v", err)
		}
		out := string(data)
		for _, forbidden := range []string{"json-src-secret", "json-dst-secret", "source.example.com", "target.example.net"} {
			if strings.Contains(out, forbidden) {
				t.Fatalf("json.Marshal leaked %q: %s", forbidden, out)
			}
		}
		if want := `{"warnings":["sanitized warning"]}`; out != want {
			t.Errorf("json.Marshal(ResolvedConnections) = %s, want %s", out, want)
		}
	})

	t.Run("yaml.Marshal omits SourceURI and TargetURI", func(t *testing.T) {
		res := config.ResolvedConnections{
			SourceURI: "mongodb://alice:yaml-src-secret@source.example.com:27017/orders?tls=true",
			TargetURI: "mongodb+srv://bob:yaml-dst-secret@target.example.net/orders",
			Warnings:  []string{"sanitized warning"},
		}
		data, err := yaml.Marshal(res)
		if err != nil {
			t.Fatalf("yaml.Marshal(ResolvedConnections) failed: %v", err)
		}
		out := string(data)
		for _, forbidden := range []string{"yaml-src-secret", "yaml-dst-secret", "source.example.com", "target.example.net"} {
			if strings.Contains(out, forbidden) {
				t.Fatalf("yaml.Marshal leaked %q: %s", forbidden, out)
			}
		}
		if want := "warnings:\n    - sanitized warning\n"; out != want {
			t.Errorf("yaml.Marshal(ResolvedConnections) = %q, want %q", out, want)
		}
	})
}
