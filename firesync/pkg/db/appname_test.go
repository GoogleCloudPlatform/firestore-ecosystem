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

package db

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/internal/version"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/x/mongo/driver/wiremessage"
)

func TestTargetAppNameToken(t *testing.T) {
	tests := []struct {
		name string
		ver  string
		mode TargetAppMode
		want string
	}{
		{
			name: "semver_and_backfill",
			ver:  "1.0.1",
			mode: AppModeBackfill,
			want: "goog-firesync/1.0.1/m=bf",
		},
		{
			name: "strips_leading_lowercase_v",
			ver:  "v0.2.0-rc.1",
			mode: AppModeCDC,
			want: "goog-firesync/0.2.0-rc.1/m=cdc",
		},
		{
			name: "preserves_full_go_pseudo_version",
			ver:  "v0.2.1-0.20260415123456-abcdef123456",
			mode: AppModeBackfill,
			want: "goog-firesync/0.2.1-0.20260415123456-abcdef123456/m=bf",
		},
		{
			name: "dirty_version_defaults_to_dev",
			ver:  "v0.2.0-rc.1+dirty",
			mode: AppModeCDC,
			want: "goog-firesync/dev/m=cdc",
		},
		{
			name: "non_semver_defaults_to_dev",
			ver:  "vdev",
			mode: AppModeBackfill,
			want: "goog-firesync/dev/m=bf",
		},
		{
			name: "empty_version_defaults_to_dev",
			ver:  "",
			mode: AppModeDryRun,
			want: "goog-firesync/dev/m=dry",
		},
		{
			name: "empty_mode_omits_mode_segment",
			ver:  "1.0.0",
			mode: "",
			want: "goog-firesync/1.0.0",
		},
		{
			name: "strips_delimiters_from_mode_and_rejects_invalid_version",
			ver:  "1.0.0|,; ",
			mode: TargetAppMode("bf,bad|x"),
			want: "goog-firesync/dev/m=bfbadx",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := targetAppNameToken(tc.ver, tc.mode); got != tc.want {
				t.Errorf("targetAppNameToken(%q, %q) = %q, want %q", tc.ver, tc.mode, got, tc.want)
			}
		})
	}
}

func TestMergeTargetAppName(t *testing.T) {
	tests := []struct {
		name              string
		existing          string
		ver               string
		mode              TargetAppMode
		wantExact         string
		wantSubstrings    []string
		wantNotSubstrings []string
	}{
		{
			name:      "no_existing_appname",
			existing:  "",
			ver:       "1.0.1",
			mode:      AppModeBackfill,
			wantExact: "goog-firesync/1.0.1/m=bf",
		},
		{
			name:      "preserves_user_appname",
			existing:  "my-migration-app",
			ver:       "1.0.1",
			mode:      AppModeCDC,
			wantExact: "goog-firesync/1.0.1/m=cdc,my-migration-app",
		},
		{
			name:      "preserves_key_value_option_before_label",
			existing:  "my-migration-app,customOpt=true",
			ver:       "1.0.1",
			mode:      AppModeIndex,
			wantExact: "goog-firesync/1.0.1/m=idx,customOpt=true,my-migration-app",
		},
		{
			name:      "degenerate_equals_stay_in_label_order",
			existing:  "=,key=,=val,bad key=1,other/1.0/m=x,okOpt=1",
			ver:       "1.0.1",
			mode:      AppModeBackfill,
			wantExact: "goog-firesync/1.0.1/m=bf,okOpt=1,=,key=,=val,bad key=1,other/1.0/m=x",
		},
		{
			name:      "idempotent_replaces_existing_firesync_token",
			existing:  "customOpt=true,goog-firesync/0.1.0/m=dry,my-migration-app",
			ver:       "1.0.1",
			mode:      AppModeBackfill,
			wantExact: "goog-firesync/1.0.1/m=bf,customOpt=true,my-migration-app",
		},
		{
			name:     "truncates_long_user_label_preserving_token_and_key_value_option",
			existing: strings.Repeat("x", 100) + ",customOpt=true",
			ver:      "1.0.1",
			mode:     AppModeRetryDLQ,
			wantSubstrings: []string{
				"goog-firesync/1.0.1/m=dlq",
				"customOpt=true",
			},
		},
		{
			name:      "oversized_key_value_option_is_skipped_atomically_never_sliced",
			existing:  "keepOpt=true," + "hugeOpt=" + strings.Repeat("v", 110) + ",shortOpt=1",
			ver:       "1.0.1",
			mode:      AppModeBackfill,
			wantExact: "goog-firesync/1.0.1/m=bf,keepOpt=true,shortOpt=1",
			wantNotSubstrings: []string{
				"hugeOpt=",
			},
		},
		{
			name:     "utf8_safe_truncation_never_splits_multibyte_runes",
			existing: strings.Repeat("🔥", 40),
			ver:      "1.0.1",
			mode:     AppModeBackfill,
			wantSubstrings: []string{
				"goog-firesync/1.0.1/m=bf",
			},
		},
		{
			name:      "sanitizes_invalid_utf8_under_limit",
			existing:  "bad\xfflabel",
			ver:       "1.0.1",
			mode:      AppModeBackfill,
			wantExact: "goog-firesync/1.0.1/m=bf,badlabel",
		},
		{
			name:     "sanitizes_invalid_utf8_over_limit_without_splitting_runes",
			existing: "\xff\xfe" + strings.Repeat("🔥", 35),
			ver:      "1.0.1",
			mode:     AppModeBackfill,
			wantSubstrings: []string{
				"goog-firesync/1.0.1/m=bf",
				"🔥",
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := mergeTargetAppName(tc.existing, targetAppNameToken(tc.ver, tc.mode))
			if len(got) > maxAppNameBytes {
				t.Fatalf("len(%q) = %d, exceeds maxAppNameBytes (%d)", got, len(got), maxAppNameBytes)
			}
			if !utf8.ValidString(got) {
				t.Fatalf("mergeTargetAppName produced invalid UTF-8: %q", got)
			}
			if strings.HasSuffix(got, ",") {
				t.Fatalf("mergeTargetAppName produced trailing comma: %q", got)
			}
			if tc.wantExact != "" && got != tc.wantExact {
				t.Errorf("mergeTargetAppName() = %q, want %q", got, tc.wantExact)
			}
			for _, sub := range tc.wantSubstrings {
				if !strings.Contains(got, sub) {
					t.Errorf("mergeTargetAppName() = %q, missing %q", got, sub)
				}
			}
			for _, sub := range tc.wantNotSubstrings {
				if strings.Contains(got, sub) {
					t.Errorf("mergeTargetAppName() = %q, unexpectedly contains %q", got, sub)
				}
			}
		})
	}
}

func TestTruncateUTF8_EdgeCases(t *testing.T) {
	if got := truncateUTF8("\xff🔥aaaaaa", 6); got != "🔥aa" {
		t.Errorf("truncateUTF8(invalid+emoji, 6) = %q, want %q", got, "🔥aa")
	}
	if got := truncateUTF8("🔥a", 3); got != "" {
		t.Errorf("truncateUTF8(emoji, 3) = %q, want empty", got)
	}
	if got := sanitizeTokenSegment("abc", 0); got != "" {
		t.Errorf("sanitizeTokenSegment(abc, 0) = %q, want empty", got)
	}
	if got := sanitizeTokenSegment("abc", -5); got != "" {
		t.Errorf("sanitizeTokenSegment(abc, -5) = %q, want empty", got)
	}
	// Oversized multi-byte prefix truncated to <128B must not append userParts.
	oddOversizedPrefix := "a" + strings.Repeat("🔥", 32) // 129 bytes -> truncates to 125 bytes
	if got := mergeTargetAppName("user-app", oddOversizedPrefix); strings.Contains(got, "user-app") {
		t.Errorf("mergeTargetAppName appended user-app onto truncated prefix: %q", got)
	}
}

func TestBuildClientOptions_TargetAppName(t *testing.T) {
	t.Run("source_connection_leaves_uri_appname_untouched", func(t *testing.T) {
		opts := buildClientOptions("mongodb://127.0.0.1:27017/db?appName=source-monitor", 1, 4, 0, 120*time.Second, nil, "")
		if err := opts.Validate(); err != nil {
			t.Fatalf("opts.Validate() error = %v", err)
		}
		if opts.AppName == nil || *opts.AppName != "source-monitor" {
			t.Fatalf("opts.AppName = %v, want %q", opts.AppName, "source-monitor")
		}
	})

	t.Run("target_connection_sets_and_merges_within_spec_limit", func(t *testing.T) {
		longUserApp := strings.Repeat("u", 100)
		uri := "mongodb://127.0.0.1:27017/db?appName=" + longUserApp + ",customOpt=true"
		opts := buildClientOptions(uri, 1, 4, 0, 120*time.Second, nil, "goog-firesync/1.0.1/m=bf")
		if err := opts.Validate(); err != nil {
			t.Fatalf("opts.Validate() error = %v", err)
		}
		if opts.AppName == nil {
			t.Fatal("opts.AppName = nil, want non-nil")
		}
		got := *opts.AppName
		if len(got) > maxAppNameBytes {
			t.Fatalf("len(AppName) = %d, want <= %d", len(got), maxAppNameBytes)
		}
		if !strings.Contains(got, "customOpt=true") || !strings.Contains(got, "goog-firesync/1.0.1/m=bf") {
			t.Errorf("opts.AppName = %q, want both option and firesync token", got)
		}
	})
}

// TestNewMongoDB_HandshakeAppNameOnWire verifies end-to-end through NewMongoDB
// that mongo-driver transmits the expected client.application.name BSON value
// over TCP for target (OpQuery & OpMsg loadBalanced), 128-byte boundary, and
// untouched source connections.
func TestNewMongoDB_HandshakeAppNameOnWire(t *testing.T) {
	origVersion := version.Version
	version.Version = "1.0.1"
	t.Cleanup(func() { version.Version = origVersion })

	longLabel := strings.Repeat("u", 110)
	want128 := mergeTargetAppName(longLabel, "goog-firesync/1.0.1/m=bf")
	if len(want128) != maxAppNameBytes {
		t.Fatalf("test setup error: len(want128) = %d, want %d", len(want128), maxAppNameBytes)
	}

	tests := []struct {
		name        string
		uriQuery    string
		connectOpts []ConnectOption
		wantAppName string
	}{
		{
			name:        "target_direct_merges_user_appname",
			uriQuery:    "appName=my-migration-app&directConnection=true&serverSelectionTimeoutMS=200",
			connectOpts: []ConnectOption{WithTargetAppName(AppModeBackfill)},
			wantAppName: "goog-firesync/1.0.1/m=bf,my-migration-app",
		},
		{
			name:        "target_loadBalanced_uses_opmsg_handshake",
			uriQuery:    "appName=customOpt=true&loadBalanced=true&serverSelectionTimeoutMS=200",
			connectOpts: []ConnectOption{WithTargetAppName(AppModeCDC)},
			wantAppName: "goog-firesync/1.0.1/m=cdc,customOpt=true",
		},
		{
			name:        "target_128_byte_appname_preserved_within_512b_client_doc",
			uriQuery:    "appName=" + longLabel + "&directConnection=true&serverSelectionTimeoutMS=200",
			connectOpts: []ConnectOption{WithTargetAppName(AppModeBackfill)},
			wantAppName: want128,
		},
		{
			name:        "source_connection_leaves_uri_appname_untouched",
			uriQuery:    "appName=source-monitor&directConnection=true&serverSelectionTimeoutMS=200",
			connectOpts: nil,
			wantAppName: "source-monitor",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("net.Listen() error = %v", err)
			}

			appNameCh := make(chan string, 1)
			errCh := make(chan error, 1)
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				conn, acceptErr := ln.Accept()
				if acceptErr != nil {
					errCh <- acceptErr
					return
				}
				// Close listener immediately after capturing the first handshake so
				// subsequent server-selection retries fail fast instead of sleeping.
				_ = ln.Close()
				defer conn.Close()
				_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))

				var header [4]byte
				if _, readErr := io.ReadFull(conn, header[:]); readErr != nil {
					errCh <- readErr
					return
				}
				msgLen := int(binary.LittleEndian.Uint32(header[:]))
				if msgLen < 16 || msgLen > 1<<20 {
					errCh <- fmt.Errorf("invalid MongoDB wire message length: %d", msgLen)
					return
				}
				frame := make([]byte, msgLen)
				copy(frame[:4], header[:])
				if _, readErr := io.ReadFull(conn, frame[4:]); readErr != nil {
					errCh <- readErr
					return
				}

				cmdDoc, parseErr := extractHandshakeDoc(frame)
				if parseErr != nil {
					errCh <- parseErr
					return
				}
				var doc struct {
					Client struct {
						Application struct {
							Name string `bson:"name"`
						} `bson:"application"`
					} `bson:"client"`
				}
				if unmarshalErr := bson.Unmarshal(cmdDoc, &doc); unmarshalErr != nil {
					errCh <- unmarshalErr
					return
				}
				appNameCh <- doc.Client.Application.Name
			}()

			t.Cleanup(func() {
				_ = ln.Close()
				wg.Wait()
			})

			uri := "mongodb://" + ln.Addr().String() + "/testdb?" + tc.uriQuery
			// Ping fails once the test listener closes the connection after reading hello.
			_, _ = NewMongoDB(uri, "testdb", 0, 1, 0, nil, nil, tc.connectOpts...)

			select {
			case got := <-appNameCh:
				if got != tc.wantAppName {
					t.Errorf("wire client.application.name = %q, want %q", got, tc.wantAppName)
				}
			case captureErr := <-errCh:
				t.Fatalf("failed to capture handshake frame: %v", captureErr)
			case <-time.After(3 * time.Second):
				t.Fatal("timed out waiting for MongoDB handshake frame")
			}
		})
	}
}

func extractHandshakeDoc(frame []byte) ([]byte, error) {
	_, _, _, opCode, rem, ok := wiremessage.ReadHeader(frame)
	if !ok {
		return nil, io.ErrUnexpectedEOF
	}
	switch opCode {
	case wiremessage.OpQuery:
		_, rem, ok = wiremessage.ReadQueryFlags(rem)
		if !ok {
			return nil, io.ErrUnexpectedEOF
		}
		_, rem, ok = wiremessage.ReadQueryFullCollectionName(rem)
		if !ok {
			return nil, io.ErrUnexpectedEOF
		}
		_, rem, ok = wiremessage.ReadQueryNumberToSkip(rem)
		if !ok {
			return nil, io.ErrUnexpectedEOF
		}
		_, rem, ok = wiremessage.ReadQueryNumberToReturn(rem)
		if !ok {
			return nil, io.ErrUnexpectedEOF
		}
		doc, _, ok := wiremessage.ReadQueryQuery(rem)
		if !ok {
			return nil, io.ErrUnexpectedEOF
		}
		return doc, nil
	case wiremessage.OpMsg:
		_, rem, ok = wiremessage.ReadMsgFlags(rem)
		if !ok {
			return nil, io.ErrUnexpectedEOF
		}
		var sectionType wiremessage.SectionType
		sectionType, rem, ok = wiremessage.ReadMsgSectionType(rem)
		if !ok {
			return nil, io.ErrUnexpectedEOF
		}
		if sectionType != wiremessage.SingleDocument {
			return nil, fmt.Errorf("unexpected OP_MSG section type: %v", sectionType)
		}
		doc, _, ok := wiremessage.ReadMsgSectionSingleDocument(rem)
		if !ok {
			return nil, io.ErrUnexpectedEOF
		}
		return doc, nil
	default:
		return nil, fmt.Errorf("unexpected MongoDB opCode: %v", opCode)
	}
}
