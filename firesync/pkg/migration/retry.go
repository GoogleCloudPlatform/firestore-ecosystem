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

package migration

import (
	"context"
	"errors"
	"math"
	"math/rand"
	"strings"
	"time"

	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/config"
	"github.com/GoogleCloudPlatform/firestore-ecosystem/firesync/pkg/logger"
	"go.mongodb.org/mongo-driver/mongo"
)

// ErrorType categorizes different types of errors
type ErrorType int

const (
	ErrorTypeConnection ErrorType = iota
	ErrorTypeContention
	ErrorTypeInvalidIdType // New error type for invalid _id type errors
	ErrorTypeOther
)

// RetryManager handles retrying operations with different strategies
type RetryManager struct {
	MaxRetries        int
	BaseDelay         time.Duration
	MaxDelay          time.Duration
	EnableBatchSplit  bool
	MinBatchSize      int
	ConvertInvalidIds bool // New field to control _id conversion
	Logger            *logger.Logger
}

// NewRetryManagerFromConfig creates a RetryManager from config settings
func NewRetryManagerFromConfig(cfg *config.Config, log *logger.Logger) *RetryManager {
	return NewRetryManager(
		cfg.RetryConfig.MaxRetries,
		time.Duration(cfg.RetryConfig.BaseDelayMs)*time.Millisecond,
		time.Duration(cfg.RetryConfig.MaxDelayMs)*time.Millisecond,
		cfg.RetryConfig.EnableBatchSplitting,
		cfg.RetryConfig.MinBatchSize,
		cfg.RetryConfig.ConvertInvalidIds,
		log,
	)
}

// NewRetryManager creates a new retry manager
func NewRetryManager(maxRetries int, baseDelay, maxDelay time.Duration, enableBatchSplit bool, minBatchSize int, convertInvalidIds bool, log *logger.Logger) *RetryManager {
	return &RetryManager{
		MaxRetries:        maxRetries,
		BaseDelay:         baseDelay,
		MaxDelay:          maxDelay,
		EnableBatchSplit:  enableBatchSplit,
		MinBatchSize:      minBatchSize,
		ConvertInvalidIds: convertInvalidIds,
		Logger:            log,
	}
}

// ClassifyError determines the type of error.
func (r *RetryManager) ClassifyError(err error) ErrorType {
	errType := classifyRetryError(err)
	if errType == ErrorTypeInvalidIdType && r != nil {
		r.logDebugf("Invalid _id type error detected: %s", err.Error())
	}
	return errType
}

// classifyRetryError classifies err into transient connection/contention, invalid _id, or other.
func classifyRetryError(err error) ErrorType {
	if err == nil {
		return ErrorTypeOther
	}

	if errors.Is(err, context.DeadlineExceeded) {
		return ErrorTypeConnection
	}

	errStr := err.Error()
	errLower := strings.ToLower(errStr)

	// Check for connection errors
	if containsAny(errLower,
		"socket was unexpectedly closed",
		"eof",
		"connection reset by peer",
		"broken pipe",
		"i/o timeout",
		"deadlineexceeded",
		"deadline exceeded",
		"deadline_exceeded",
		"shutdowninprogress",
		"shutdown in progress",
		"unavailable",
	) {
		return ErrorTypeConnection
	}

	// Check for contention and throttling errors (includes Firestore "schema change" during concurrent index builds)
	if containsAny(errLower,
		"too much contention",
		"cross-transaction contention",
		"lock timeout",
		"transienttransactionerror",
		"transient transaction error",
		"writeconflict",
		"write conflict",
		"schema change",
		"exceeded time limit",
	) || (strings.Contains(errLower, "operationfailed") && strings.Contains(errLower, "aborted")) ||
		isResourceExhaustedError(errLower) {
		return ErrorTypeContention
	}

	// Check for invalid _id type errors
	if isInvalidIDTypeErrorMessage(errStr) {
		return ErrorTypeInvalidIdType
	}

	return ErrorTypeOther
}

func (r *RetryManager) logDebugf(format string, args ...interface{}) {
	if r != nil && r.Logger != nil {
		r.Logger.Debugf(format, args...)
	}
}

func (r *RetryManager) logInfof(format string, args ...interface{}) {
	if r != nil && r.Logger != nil {
		r.Logger.Infof(format, args...)
	}
}

func (r *RetryManager) logWarnf(format string, args ...interface{}) {
	if r != nil && r.Logger != nil {
		r.Logger.Warnf(format, args...)
	}
}

func containsAny(s string, subs ...string) bool {
	for _, sub := range subs {
		if strings.Contains(s, sub) {
			return true
		}
	}
	return false
}

func isInvalidIDTypeErrorMessage(msg string) bool {
	lower := strings.ToLower(msg)
	return containsAny(lower,
		"_id must be an objectid, string, long",
		"_id is unsupported",
		"map key in document id",
		"in document ids",
		"the document id is larger than ",
	) ||
		(strings.Contains(lower, "document ids of type ") && strings.Contains(lower, "are not supported")) ||
		(strings.Contains(lower, "_id of type ") && strings.Contains(lower, "is not supported")) ||
		(containsAny(lower, `in document id "`, `key path element name "`) && strings.Contains(lower, `" is reserved`))
}

// RetryWithBackoff retries an operation with exponential backoff
func (r *RetryManager) RetryWithBackoff(ctx context.Context, operation func() error) error {
	var err error

	for attempt := 0; attempt < r.MaxRetries; attempt++ {
		err = operation()
		if err == nil {
			return nil
		}

		// Check for context cancellation
		if ctx.Err() != nil {
			return ctx.Err()
		}

		// Special handling for contention errors - use a fixed 5-second delay
		if r.ClassifyError(err) == ErrorTypeContention {
			r.logInfof("Contention error detected. Waiting 5 seconds before retry %d/%d...",
				attempt+1, r.MaxRetries)

			// Wait for 5 seconds or until context is canceled
			select {
			case <-time.After(5 * time.Second):
				// Continue to next attempt
			case <-ctx.Done():
				return ctx.Err()
			}
			continue
		}

		// Special handling for connection errors - add extra 5 seconds to the backoff
		if r.ClassifyError(err) == ErrorTypeConnection {
			// Calculate regular backoff
			regularDelay := r.calculateBackoff(attempt)
			// Add extra 5 seconds
			totalDelay := regularDelay + (5 * time.Second)

			r.logInfof("Connection error detected. Adding extra 5 seconds to backoff. Waiting %v before retry %d/%d...",
				totalDelay, attempt+1, r.MaxRetries)

			// Wait for the total delay or until context is canceled
			select {
			case <-time.After(totalDelay):
				// Continue to next attempt
			case <-ctx.Done():
				return ctx.Err()
			}
			continue
		}

		// Calculate delay with exponential backoff and jitter for non-contention errors
		delay := r.calculateBackoff(attempt)

		r.logDebugf("Operation failed (attempt %d/%d): %v. Retrying in %v...",
			attempt+1, r.MaxRetries, err, delay)

		// Wait for the delay or until context is canceled
		select {
		case <-time.After(delay):
			// Continue to next attempt
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	return err
}

// RetryWithSplit retries a batch operation with progressive splitting
func (r *RetryManager) RetryWithSplit(ctx context.Context, batch []interface{},
	collectionName string, processBatch func([]interface{}) error) error {

	// Try processing the full batch first
	err := processBatch(batch)
	if err == nil {
		return nil
	}

	// Convert eligible invalid _ids before contention splitting/backoff so mixed BulkWriteExceptions
	// (e.g., contention on one document + unsupported _id on another) convert invalid _ids first.
	invalidIndices, allFailedIndices := r.extractFailedIndicesFromError(err)
	if len(invalidIndices) > 0 || r.ClassifyError(err) == ErrorTypeInvalidIdType {
		if !r.ConvertInvalidIds {
			return err
		}
		r.logInfof("Collection '%s': Invalid _id type error detected. Converting problematic _ids to strings.",
			collectionName)

		convertedBatch, convertedCount := r.convertInvalidIdsWithCount(batch, invalidIndices, collectionName)
		if convertedCount == 0 {
			return err
		}
		retryBatch := filterBatchByIndices(convertedBatch, allFailedIndices)
		retryErr := r.RetryWithSplit(ctx, retryBatch, collectionName, processBatch)
		if retryErr != nil {
			r.logWarnf("Collection '%s': Retry with converted _id fields failed: %v",
				collectionName, retryErr)
			return retryErr
		}
		r.logInfof("Collection '%s': Retry with converted _id fields succeeded",
			collectionName)
		return nil
	}

	// If batch splitting is not enabled or batch is already small, use backoff
	if !r.EnableBatchSplit || len(batch) <= r.MinBatchSize {
		return r.RetryWithBackoff(ctx, func() error {
			return processBatch(batch)
		})
	}

	// If it's a contention error, split the batch and retry
	if r.ClassifyError(err) == ErrorTypeContention {
		r.logDebugf("Contention error detected. Splitting batch of size %d", len(batch))

		// Split the batch in half
		mid := len(batch) / 2
		firstHalf := batch[:mid]
		secondHalf := batch[mid:]

		// Process each half
		err1 := r.RetryWithSplit(ctx, firstHalf, collectionName, processBatch)
		if ctx.Err() != nil {
			return ctx.Err()
		}

		err2 := r.RetryWithSplit(ctx, secondHalf, collectionName, processBatch)

		// If both halves succeeded, return nil
		if err1 == nil && err2 == nil {
			return nil
		}

		// Otherwise, return the first non-nil error
		if err1 != nil {
			return err1
		}
		return err2
	}

	// For connection errors, use backoff with the full batch
	if r.ClassifyError(err) == ErrorTypeConnection {
		r.logDebugf("Connection error detected. Retrying batch of size %d with backoff", len(batch))
		return r.RetryWithBackoff(ctx, func() error {
			return processBatch(batch)
		})
	}

	// For duplicate key errors, use upsert instead of retrying
	var bulkWriteErr mongo.BulkWriteException
	if errors.As(err, &bulkWriteErr) {
		if len(bulkWriteErr.WriteErrors) == 0 || isAllDuplicateKeyWriteErrors(bulkWriteErr) {
			r.logDebugf("Bulk write error detected with %d duplicate key errors. Using upsert instead.",
				len(bulkWriteErr.WriteErrors))

			// Extract the documents that failed due to duplicate keys
			failedIndices := make(map[int]bool)
			for _, writeErr := range bulkWriteErr.WriteErrors {
				if writeErr.Index >= 0 {
					failedIndices[writeErr.Index] = true
				}
			}

			// Create a new batch with only the failed documents
			var failedBatch []interface{}
			for i, doc := range batch {
				if failedIndices[i] {
					failedBatch = append(failedBatch, doc)
				}
			}

			// Use upsert for the failed documents
			return processBatch(failedBatch)
		}

		// For other bulk write errors, retry with backoff
		r.logDebugf("Bulk write error detected with %d non-duplicate key errors. Retrying with backoff.",
			len(bulkWriteErr.WriteErrors))
	}

	// For other errors, use backoff with the full batch
	return r.RetryWithBackoff(ctx, func() error {
		return processBatch(batch)
	})
}

func isAllDuplicateKeyWriteErrors(bwe mongo.BulkWriteException) bool {
	if len(bwe.WriteErrors) == 0 {
		return false
	}
	for _, writeErr := range bwe.WriteErrors {
		if writeErr.Code != 11000 { // 11000 is the code for duplicate key error
			return false
		}
	}
	return true
}

// calculateBackoff calculates the backoff delay with jitter
func (r *RetryManager) calculateBackoff(attempt int) time.Duration {
	// Calculate exponential backoff: baseDelay * 2^attempt
	backoff := float64(r.BaseDelay) * math.Pow(2, float64(attempt))

	// Add jitter: random value between 0.5 and 1.5 of the calculated backoff
	jitter := 0.5 + rand.Float64()
	backoff = backoff * jitter

	// Cap at max delay
	if backoff > float64(r.MaxDelay) {
		backoff = float64(r.MaxDelay)
	}

	return time.Duration(backoff)
}

// extractFailedIndicesFromError extracts the batch indices that failed with an invalid _id type error
// alongside all batch indices that failed in an unordered BulkWriteException.
func (r *RetryManager) extractFailedIndicesFromError(err error) (map[int]bool, map[int]bool) {
	var bulkWriteErr mongo.BulkWriteException
	if !errors.As(err, &bulkWriteErr) || len(bulkWriteErr.WriteErrors) == 0 {
		return nil, nil
	}

	invalidIndices := make(map[int]bool)
	var allFailedIndices map[int]bool
	if bulkWriteErr.WriteConcernError == nil {
		allFailedIndices = make(map[int]bool, len(bulkWriteErr.WriteErrors))
	}
	for _, writeErr := range bulkWriteErr.WriteErrors {
		if writeErr.Index < 0 {
			continue
		}
		if allFailedIndices != nil {
			allFailedIndices[writeErr.Index] = true
		}
		if isInvalidIDTypeErrorMessage(writeErr.Message) {
			invalidIndices[writeErr.Index] = true
		}
	}
	return invalidIndices, allFailedIndices
}

// filterBatchByIndices returns the subset of batch whose indices are present
// in indices, or batch unchanged when indices is empty or matches nothing.
func filterBatchByIndices(batch []interface{}, indices map[int]bool) []interface{} {
	if len(indices) == 0 {
		return batch
	}
	filtered := make([]interface{}, 0, len(indices))
	for i, doc := range batch {
		if indices[i] {
			filtered = append(filtered, doc)
		}
	}
	if len(filtered) == 0 {
		return batch
	}
	return filtered
}

// convertInvalidIds converts invalid _id types to strings for specific documents
func (r *RetryManager) convertInvalidIds(batch []interface{}, failedIndices map[int]bool, collectionName string) []interface{} {
	converted, _ := r.convertInvalidIdsWithCount(batch, failedIndices, collectionName)
	return converted
}

func (r *RetryManager) convertInvalidIdsWithCount(batch []interface{}, failedIndices map[int]bool, collectionName string) ([]interface{}, int) {
	checkAll := len(failedIndices) == 0
	shouldConvert := func(id any) bool {
		return !checkAll || !isValidIDType(id)
	}

	result := make([]interface{}, len(batch))
	convertedCount := 0
	for i, doc := range batch {
		if !checkAll && !failedIndices[i] {
			result[i] = doc
			continue
		}
		conv := cloneDocWithConvertedID(doc, shouldConvert)
		if conv.converted {
			r.logDebugf("Collection '%s': Converting invalid _id %v (type: %T) to string: %s",
				collectionName, conv.origID, conv.origID, conv.newID)
			convertedCount++
		}
		result[i] = conv.doc
	}

	if convertedCount > 0 {
		r.logInfof("Collection '%s': Converted %d _id fields to strings",
			collectionName, convertedCount)
	}
	return result, convertedCount
}
