// Package store contains the database layer for jobplane.
package store

import (
	"context"
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// Queue defines the interface for job queue operations.
// Implementations must use SELECT ... FOR UPDATE SKIP LOCKED semantics.
type Queue interface {
	// Enqueue adds a new execution to the queue.
	Enqueue(ctx context.Context, tx DBTransaction, executionID uuid.UUID, payload json.RawMessage, visibleAfter time.Time) (int64, error)

	// DequeueBatch claims up to 'limit' available executions atomically.
	// Returns nil slice if queue is empty.
	DequeueBatch(ctx context.Context, tenantIDs []uuid.UUID, limit int) ([]QueueItem, error)

	// Complete marks execution as SUCCEEDED/COMPLETED and saves the exit code.
	Complete(ctx context.Context, tx DBTransaction, executionID uuid.UUID, exitCode int, result json.RawMessage) error

	// Fail marks execution as FAILED.
	// If retries are exhausted, it saves the errMsg.
	Fail(ctx context.Context, tx DBTransaction, executionID uuid.UUID, exitCode *int, errMsg string) error

	// SetVisibleAfter extends the visibility timeout (heartbeat).
	SetVisibleAfter(ctx context.Context, tx DBTransaction, executionID uuid.UUID, visibleAfter time.Time) error

	// Count tracks count of items in queue
	Count(ctx context.Context) (int64, error)

	// CountRunningExecutions returns the number of executions currently
	// running for a given tenant (status = RUNNING).
	CountRunningExecutions(ctx context.Context, tx DBTransaction, tenantID uuid.UUID) (int64, error)
}

// DrainQueue extends Queue with ownership fencing and graceful-drain semantics.
// It is a separate contract so existing Queue implementations and mocks remain
// valid; production stores implement both.
//
// Ownership model: every successful claim stamps a worker ID (claimed_by) and a
// monotonically increasing claim_epoch on the queue row. All later mutations by
// that owner carry the same epoch; a mutation whose epoch no longer matches the
// row is rejected, so a stale worker can never overwrite a newer owner's result.
type DrainQueue interface {
	// ClaimBatch atomically claims up to 'limit' visible rows on behalf of
	// workerID. Rows released by a draining worker (visible immediately) and
	// rows whose visibility timeout expired are both eligible; the returned
	// Claims explain why each row is being re-handed-out via LastReleaseReason.
	ClaimBatch(ctx context.Context, tenantIDs []uuid.UUID, limit int, workerID string) ([]Claim, error)

	// ReleaseForMaintenance releases an execution claimed by workerID at
	// claimEpoch so it becomes immediately reclaimable. It never increments the
	// business failure budget. When runtimeConfirmed is true the worker verified
	// the runtime process/container has stopped (execution -> PENDING); otherwise
	// the execution enters RELEASING and the next owner must reclaim stale runtime
	// resources before restarting. Returns false (no error) when the fence does
	// not match (the row was already claimed by a newer owner).
	ReleaseForMaintenance(ctx context.Context, executionID uuid.UUID, claimEpoch int64, workerID string, runtimeConfirmed bool) (bool, error)

	// CompleteWithFence is the ownership-checked variant of Complete.
	// Returns false (without mutating) when claimEpoch/workerID do not match.
	CompleteWithFence(ctx context.Context, tx DBTransaction, executionID uuid.UUID, claimEpoch int64, workerID string, exitCode int, result json.RawMessage) (bool, error)

	// FailWithFence is the ownership-checked variant of Fail. Business failures
	// (and visibility-timeout reaps) increment fail_count; maintenance releases do
	// not. Returns false when the fence does not match.
	FailWithFence(ctx context.Context, tx DBTransaction, executionID uuid.UUID, claimEpoch int64, workerID string, exitCode *int, errMsg string) (bool, error)

	// HeartbeatWithFence extends visibility only while the caller still owns the
	// row. Returns false when the caller has been fenced out.
	HeartbeatWithFence(ctx context.Context, tx DBTransaction, executionID uuid.UUID, claimEpoch int64, workerID string, visibleAfter time.Time) (bool, error)
}

// QueueItem represents a dequeued execution from the queue.
type QueueItem struct {
	ExecutionID uuid.UUID
	Payload     json.RawMessage
}

// Claim is a queue row handed to a worker together with its ownership metadata.
type Claim struct {
	ExecutionID uuid.UUID
	Payload     json.RawMessage

	// ClaimEpoch is the monotonic ownership token for this claim. The worker
	// must echo it on every heartbeat, result and release call.
	ClaimEpoch int64
	// ClaimedBy is the worker ID that now owns the row.
	ClaimedBy string

	// LastReleaseReason is "" on the very first claim. Otherwise it is
	// store.ReleaseReasonMaintenance or store.ReleaseReasonVisibilityTimeout and
	// tells the new owner whether prior runtime resources may still exist.
	LastReleaseReason string
	// LastClaimedBy identifies the previous owner (empty on first claim).
	LastClaimedBy string
}
