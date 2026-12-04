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

// Package firestore provides shared E2E helpers for provisioning and tearing
// down ephemeral MongoDB-compatible Enterprise Cloud Firestore databases.
package firestore

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

const (
	defaultLocation = "us-central1"

	pingMaxAttempts    = 36
	pingAttemptTimeout = 10 * time.Second
	pingRetryDelay     = 5 * time.Second
	disconnectTimeout  = 5 * time.Second

	deleteMaxAttempts    = 5
	deleteAttemptTimeout = 20 * time.Second
	deleteRetryDelay     = 5 * time.Second
)

var (
	uriCredentialPattern = regexp.MustCompile(`(mongodb(?:\+srv)?://)[^\s"'?#]+@`)
	mongoURIPattern      = regexp.MustCompile(`mongodb(?:\+srv)?://[^\s"']+`)
)

// Database holds connection metadata for an ephemeral Firestore test instance.
type Database struct {
	ID       string
	Location string
	URI      string
}

// RedactURI masks credentials embedded in any mongodb:// or mongodb+srv:// URI.
func RedactURI(s string) string {
	return uriCredentialPattern.ReplaceAllString(s, "${1}<redacted>@")
}

// ProvisionMongoCompatDB creates an ephemeral Enterprise MongoDB-compatible
// Firestore database (`e2e-<unix_ts>-<rand>`), resolves an IAM access-token
// connection URI, polls Ping until reachable, and registers a retry-safe
// t.Cleanup deletion hook.
func ProvisionMongoCompatDB(ctx context.Context, t testing.TB, projectID, location string) *Database {
	t.Helper()
	projectID = strings.TrimSpace(projectID)
	if projectID == "" {
		t.Fatal("ProvisionMongoCompatDB: projectID must not be empty")
	}
	location = strings.TrimSpace(location)
	if location == "" {
		location = defaultLocation
	}

	dbID := fmt.Sprintf("e2e-%d-%s", time.Now().Unix(), randomHex(t, 2))

	// Register teardown prior to creation so partial or failed runs always clean up.
	t.Cleanup(func() {
		t.Logf("Tearing down ephemeral Firestore database %s...", dbID)
		if err := deleteDatabaseWithRetry(projectID, dbID); err != nil {
			t.Errorf("deleteDatabaseWithRetry(%q, %q): %v", projectID, dbID, err)
		}
	})

	t.Logf("Provisioning ephemeral Firestore database %s in %s...", dbID, location)
	if _, err := runGcloud(ctx,
		"firestore", "databases", "create",
		"--database="+dbID,
		"--edition=enterprise",
		"--location="+location,
		"--enable-mongodb-compatible-data-access",
		"--project="+projectID,
		"--quiet",
	); err != nil {
		t.Fatalf("creating Firestore database %s: %v", dbID, err)
	}

	tokenOut, err := runGcloud(ctx, "auth", "print-access-token")
	if err != nil {
		t.Fatalf("printing gcloud access token: %v", err)
	}
	token := strings.TrimSpace(tokenOut)

	uri, err := resolveConnectionURI(ctx, projectID, location, dbID, token)
	if err != nil {
		t.Fatalf("resolving connection URI for %s: %v", dbID, RedactURI(err.Error()))
	}

	clientOpts := options.Client().ApplyURI(uri)
	if err := clientOpts.Validate(); err != nil {
		t.Fatalf("validating Firestore MongoDB URI for %s: %v", dbID, RedactURI(err.Error()))
	}

	if err := waitForDatabaseReady(ctx, clientOpts, dbID); err != nil {
		t.Fatalf("waiting for Firestore database %s readiness: %v", dbID, RedactURI(err.Error()))
	}

	return &Database{
		ID:       dbID,
		Location: location,
		URI:      uri,
	}
}

func resolveConnectionURI(ctx context.Context, projectID, location, dbID, token string) (string, error) {
	rawConn, connErr := runGcloud(ctx,
		"firestore", "databases", "connection-string",
		"--database="+dbID,
		"--auth=access-token",
		"--project="+projectID,
	)
	if connErr == nil {
		uri, expandErr := expandConnectionURI(rawConn, token)
		if expandErr == nil {
			return uri, nil
		}
		connErr = expandErr
	}
	if ctx.Err() != nil {
		return "", connErr
	}

	uidOut, descErr := runGcloud(ctx,
		"firestore", "databases", "describe",
		"--database="+dbID,
		"--project="+projectID,
		"--format=value(uid)",
	)
	if descErr != nil {
		return "", fmt.Errorf("%v; describe fallback: %w", connErr, descErr)
	}
	uri, buildErr := buildFallbackURI(dbID, location, strings.TrimSpace(uidOut), token)
	if buildErr != nil {
		return "", fmt.Errorf("%v; building fallback URI: %w", connErr, buildErr)
	}
	return uri, nil
}

func waitForDatabaseReady(ctx context.Context, clientOpts *options.ClientOptions, dbID string) error {
	var lastErr error
	for attempt := 1; attempt <= pingMaxAttempts; attempt++ {
		pingCtx, cancel := context.WithTimeout(ctx, pingAttemptTimeout)
		err := pingDatabase(pingCtx, clientOpts, dbID)
		cancel()
		if err == nil {
			return nil
		}
		lastErr = err

		if attempt == pingMaxAttempts || ctx.Err() != nil {
			break
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w (last ping error: %v)", ctx.Err(), lastErr)
		case <-time.After(pingRetryDelay):
		}
	}
	return lastErr
}

func pingDatabase(ctx context.Context, clientOpts *options.ClientOptions, dbID string) error {
	client, err := mongo.Connect(ctx, clientOpts)
	if err != nil {
		return err
	}
	defer func() {
		disconnectCtx, cancel := context.WithTimeout(context.Background(), disconnectTimeout)
		defer cancel()
		_ = client.Disconnect(disconnectCtx)
	}()
	return client.Database(dbID).RunCommand(ctx, bson.D{{Key: "ping", Value: 1}}).Err()
}

func expandConnectionURI(rawOutput, token string) (string, error) {
	token = strings.TrimSpace(token)
	if token == "" {
		return "", fmt.Errorf("empty access token")
	}
	escapedToken := escapeUserinfoPassword(token)
	expanded := strings.ReplaceAll(rawOutput, "$(gcloud auth print-access-token)", escapedToken)
	expanded = strings.ReplaceAll(expanded, "$(gcloud auth application-default print-access-token)", escapedToken)

	uri := mongoURIPattern.FindString(expanded)
	if uri == "" || strings.Contains(uri, "$(") || strings.Contains(uri, "`") {
		return "", fmt.Errorf("extracting expanded mongodb URI from gcloud output")
	}
	return uri, nil
}

func buildFallbackURI(dbID, location, uid, token string) (string, error) {
	dbID = strings.TrimSpace(dbID)
	location = strings.TrimSpace(location)
	uid = strings.TrimSpace(uid)
	token = strings.TrimSpace(token)
	if dbID == "" || location == "" || uid == "" || token == "" {
		return "", fmt.Errorf("missing fallback URI component (dbID=%q, location=%q, uid=%q, hasToken=%t)", dbID, location, uid, token != "")
	}
	userInfo := url.UserPassword("access_token", token).String()
	return fmt.Sprintf(
		"mongodb://%s@%s.%s.firestore.goog:443/%s?loadBalanced=true&tls=true&retryWrites=false&authMechanism=PLAIN&authSource=$external",
		userInfo, uid, location, dbID,
	), nil
}

func escapeUserinfoPassword(password string) string {
	return strings.TrimPrefix(url.UserPassword("", password).String(), ":")
}

func deleteDatabaseWithRetry(projectID, dbID string) error {
	var lastErr error
	for attempt := 1; attempt <= deleteMaxAttempts; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), deleteAttemptTimeout)
		_, err := runGcloud(ctx,
			"firestore", "databases", "delete",
			"--database="+dbID,
			"--project="+projectID,
			"--quiet",
		)
		cancel()
		if err == nil || isNotFoundError(err) {
			return nil
		}
		lastErr = err
		if attempt < deleteMaxAttempts {
			time.Sleep(deleteRetryDelay)
		}
	}
	return fmt.Errorf("deleting database %s after %d attempts: %w", dbID, deleteMaxAttempts, lastErr)
}

func isNotFoundError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToUpper(err.Error())
	return strings.Contains(msg, "NOT_FOUND") || strings.Contains(msg, "NOT FOUND")
}

func runGcloud(ctx context.Context, args ...string) (string, error) {
	var stdout, stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, "gcloud", args...)
	cmd.Env = append(os.Environ(), "CLOUDSDK_CORE_DISABLE_FILE_LOGGING=1")
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		subcmd := RedactURI(strings.Join(args, " "))
		errText := RedactURI(strings.TrimSpace(stderr.String()))
		if errText != "" {
			return "", fmt.Errorf("gcloud %s (%s): %w", subcmd, errText, err)
		}
		return "", fmt.Errorf("gcloud %s: %w", subcmd, err)
	}
	return stdout.String(), nil
}

func randomHex(t testing.TB, nBytes int) string {
	t.Helper()
	buf := make([]byte, nBytes)
	if _, err := rand.Read(buf); err != nil {
		t.Fatalf("generating random suffix: %v", err)
	}
	return hex.EncodeToString(buf)
}
