package postgres

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"jobplane/internal/store"

	"github.com/google/uuid"
	"github.com/lib/pq"
)

// Default retry policy
const (
	MaxRetries        = 5
	VisibilityTimeout = 5 * time.Minute
)

// Enqueue adds a job to the execution_queue.
func (s *Store) Enqueue(ctx context.Context, tx store.DBTransaction, executionID uuid.UUID, payload json.RawMessage, visibleAfter time.Time) (int64, error) {
	if visibleAfter.IsZero() {
		visibleAfter = time.Now()
	}

	query := `
		INSERT INTO execution_queue (execution_id, tenant_id, payload, priority, visible_after)
		SELECT $1, tenant_id, $2, priority, $3
		FROM executions
		WHERE id = $1
		RETURNING id
	`

	var executor store.DBTransaction = s.db
	if tx != nil {
		executor = tx
	}

	var id int64
	err := executor.QueryRowContext(ctx, query, executionID, payload, visibleAfter).Scan(&id)
	if err != nil {
		return 0, fmt.Errorf("failed to enqueue execution %s: %w", executionID, err)
	}

	return id, nil
}

// DequeueBatch claims up to 'limit' available jobs atomically using SELECT ... FOR UPDATE SKIP LOCKED.
// Returns nil slice if no jobs are available.
//
// Deprecated: prefer ClaimBatch, which returns ownership metadata (claim epoch,
// worker owner, release reason) needed for graceful drain and fencing.
func (s *Store) DequeueBatch(ctx context.Context, tenantIDs []uuid.UUID, limit int) ([]store.QueueItem, error) {
	claims, err := s.ClaimBatch(ctx, tenantIDs, limit, "")
	if err != nil {
		return nil, err
	}
	items := make([]store.QueueItem, 0, len(claims))
	for _, c := range claims {
		items = append(items, store.QueueItem{ExecutionID: c.ExecutionID, Payload: c.Payload})
	}
	return items, nil
}

// ClaimBatch claims up to 'limit' visible rows on behalf of workerID.
//
// Two kinds of rows are eligible:
//   - never-claimed PENDING/SCHEDULED rows (visible_after <= NOW());
//   - rows released by a draining worker (RELEASING/PENDING, visible immediately)
//     or rows whose visibility timeout expired while a worker still held them.
//
// Visibility-timeout expiries are counted against the business failure budget
// (the previous owner vanished without releasing); maintenance releases are not.
func (s *Store) ClaimBatch(ctx context.Context, tenantIDs []uuid.UUID, limit int, workerID string) ([]store.Claim, error) {
	if limit <= 0 {
		limit = 1
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	args := []interface{}{limit}
	whereClause := "WHERE visible_after <= NOW()"
	if len(tenantIDs) > 0 {
		whereClause += " AND tenant_id = ANY($2)"
		args = append(args, pq.Array(tenantIDs))
	}

	selectQuery := fmt.Sprintf(`
		SELECT id, execution_id, payload, claim_epoch,
		       COALESCE(claimed_by, ''),
		       COALESCE(last_release_reason, ''),
		       COALESCE(last_claimed_by, '')
		FROM execution_queue
		%s
		ORDER BY priority DESC, created_at ASC
		FOR UPDATE SKIP LOCKED
		LIMIT $1
	`, whereClause)

	rows, err := tx.QueryContext(ctx, selectQuery, args...)
	if err != nil {
		return nil, fmt.Errorf("batch claim query failed: %w", err)
	}

	type row struct {
		queueID   int64
		claim     store.Claim
		prevEpoch int64
		prevOwner string
	}
	var picked []row

	for rows.Next() {
		var r row
		var releaseReason string
		if err := rows.Scan(
			&r.queueID, &r.claim.ExecutionID, &r.claim.Payload, &r.prevEpoch,
			&r.prevOwner, &releaseReason, &r.claim.LastClaimedBy,
		); err != nil {
			rows.Close()
			return nil, fmt.Errorf("batch claim scan failed: %w", err)
		}
		// A stored reason is authoritative. When the row has a previous owner but
		// no explicit maintenance mark, it became visible via visibility timeout.
		if releaseReason == "" && r.prevOwner != "" {
			releaseReason = store.ReleaseReasonVisibilityTimeout
		}
		r.claim.LastReleaseReason = releaseReason
		picked = append(picked, r)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("batch claim rows error: %w", err)
	}

	if len(picked) == 0 {
		return nil, nil
	}

	queueIDs := make([]int64, 0, len(picked))
	claims := make([]store.Claim, 0, len(picked))
	reapedIDs := make([]int64, 0)

	for _, r := range picked {
		queueIDs = append(queueIDs, r.queueID)

		// A row that still records an owner and was not released for maintenance
		// became visible because its visibility timeout expired while the owner
		// was silent: count it against the business failure budget.
		if r.prevOwner != "" &&
			r.claim.LastReleaseReason != store.ReleaseReasonMaintenance {
			reapedIDs = append(reapedIDs, r.queueID)
		}
	}

	// Mark the new ownership. claim_epoch advances on every hand-off so stale
	// workers can be fenced out of heartbeat/result/release calls. The historical
	// release reason is consumed by this claim (it was already captured into the
	// returned Claims), so clear the sticky columns: otherwise a later visibility
	// timeout of this new claim could not be detected and charged correctly.
	_, err = tx.ExecContext(ctx, `
		UPDATE execution_queue
		SET claim_epoch         = claim_epoch + 1,
		    claimed_by          = $2,
		    visible_after       = NOW() + ($3 * INTERVAL '1 second'),
		    last_release_reason = NULL,
		    last_claimed_by     = NULL,
		    released_at         = NULL
		WHERE id = ANY($1)
	`, pq.Array(queueIDs), workerID, VisibilityTimeout.Seconds())
	if err != nil {
		return nil, fmt.Errorf("batch ownership update failed: %w", err)
	}

	if len(reapedIDs) > 0 {
		if _, err := tx.ExecContext(ctx, `
			UPDATE execution_queue
			SET fail_count = fail_count + 1,
			    last_release_reason = $2,
			    released_at = NOW()
			WHERE id = ANY($1)
		`, pq.Array(reapedIDs), store.ReleaseReasonVisibilityTimeout); err != nil {
			return nil, fmt.Errorf("visibility-reap accounting failed: %w", err)
		}
	}

	// Reflect the reclaim reason on every returned claim and move the execution
	// state back to RUNNING. Maintenance-released rows may currently be RELEASING.
	for _, r := range picked {
		r.claim.ClaimEpoch = r.prevEpoch + 1
		r.claim.ClaimedBy = workerID
		// LastReleaseReason is already populated from the SELECT; "" on first claim.
		claims = append(claims, r.claim)

		if _, err := tx.ExecContext(ctx, `
			UPDATE executions e
			SET status = $1,
			    started_at = COALESCE(e.started_at, NOW()),
			    attempt = eq.claim_epoch
			FROM execution_queue eq
			WHERE eq.id = $2 AND e.id = eq.execution_id
		`, store.ExecutionStatusRunning, r.queueID); err != nil {
			return nil, fmt.Errorf("batch status update failed: %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return claims, nil
}

// Complete handles a successful job execution.
//
// Deprecated: prefer CompleteWithFence.
func (s *Store) Complete(ctx context.Context, tx store.DBTransaction, executionID uuid.UUID, exitCode int, result json.RawMessage) error {
	ok, err := s.CompleteWithFence(ctx, tx, executionID, 0, "", exitCode, result)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("complete rejected: execution %s no longer owned", executionID)
	}
	return nil
}

// CompleteWithFence marks a claimed execution SUCCEEDED only when the caller's
// ownership token still matches the queue row.
func (s *Store) CompleteWithFence(ctx context.Context, tx store.DBTransaction, executionID uuid.UUID, claimEpoch int64, workerID string, exitCode int, result json.RawMessage) (bool, error) {
	executor := s.getExecutor(tx)

	res, err := executor.ExecContext(ctx, `
		DELETE FROM execution_queue
		WHERE execution_id = $1 AND claim_epoch = $2 AND COALESCE(claimed_by, '') = COALESCE($3, '')
	`, executionID, claimEpoch, workerID)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	if n == 0 {
		// Fenced out: a newer owner holds this execution. Do not overwrite.
		return false, nil
	}

	_, err = executor.ExecContext(ctx, `
		UPDATE executions
		SET status = $1, exit_code = $2, result = $3, finished_at = NOW()
		WHERE id = $4
	`, store.ExecutionStatusCompleted, exitCode, result, executionID)
	if err != nil {
		return false, err
	}
	return true, nil
}

// Fail handles a failed job execution with retries, keyed on fail_count.
//
// Deprecated: prefer FailWithFence.
func (s *Store) Fail(ctx context.Context, tx store.DBTransaction, executionID uuid.UUID, exitCode *int, errMsg string) error {
	ok, err := s.FailWithFence(ctx, tx, executionID, 0, "", exitCode, errMsg)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("fail rejected: execution %s no longer owned", executionID)
	}
	return nil
}

// FailWithFence records a business failure against the execution's failure
// budget while the caller still owns the row. fail_count is the business retry
// budget; maintenance releases never increment it.
func (s *Store) FailWithFence(ctx context.Context, tx store.DBTransaction, executionID uuid.UUID, claimEpoch int64, workerID string, exitCode *int, errMsg string) (bool, error) {
	executor := s.getExecutor(tx)

	// Increment the business failure budget under the ownership fence.
	res, err := executor.ExecContext(ctx, `
		UPDATE execution_queue
		SET fail_count = fail_count + 1
		WHERE execution_id = $1 AND claim_epoch = $2 AND COALESCE(claimed_by, '') = COALESCE($3, '')
	`, executionID, claimEpoch, workerID)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	if n == 0 {
		return false, nil // fenced out
	}

	var failCount int
	err = executor.QueryRowContext(ctx,
		"SELECT fail_count FROM execution_queue WHERE execution_id = $1", executionID).Scan(&failCount)
	if err != nil {
		return false, err
	}

	if failCount <= MaxRetries {
		// Retry with exponential backoff keyed on the failure count.
		backoff := time.Duration(10*(1<<(failCount-1))) * time.Second
		if _, err := executor.ExecContext(ctx, `
			UPDATE execution_queue
			SET visible_after = NOW() + ($1 * INTERVAL '1 second')
			WHERE execution_id = $2
		`, backoff.Seconds(), executionID); err != nil {
			return false, err
		}
		return true, nil
	}

	// Budget exhausted -> dead letter queue.
	if _, err := executor.ExecContext(ctx,
		`INSERT INTO execution_dlq (execution_id, tenant_id, payload, error_message, attempts, failed_at)
		 SELECT execution_id, tenant_id, payload, $1, fail_count, NOW()
		 FROM execution_queue WHERE execution_id = $2`,
		errMsg, executionID,
	); err != nil {
		return false, fmt.Errorf("failed to move failed job to DLQ: %w", err)
	}

	if _, err := executor.ExecContext(ctx,
		"DELETE FROM execution_queue WHERE execution_id = $1", executionID,
	); err != nil {
		return false, fmt.Errorf("failed to delete failed job from queue: %w", err)
	}

	if _, err := executor.ExecContext(ctx, `
		UPDATE executions
		SET status = $1, exit_code = $2, error_message = $3, finished_at = NOW()
		WHERE id = $4
	`, store.ExecutionStatusFailed, exitCode, errMsg, executionID); err != nil {
		return false, err
	}
	return true, nil
}

// ReleaseForMaintenance makes a draining worker's execution immediately
// reclaimable without touching fail_count.
//
// runtimeConfirmed=true  -> the worker verified the runtime stopped: PENDING.
// runtimeConfirmed=false -> the drain window expired before the runtime was
// confirmed stopped: RELEASING, and the next owner must reclaim stale runtime
// resources before restarting.
func (s *Store) ReleaseForMaintenance(ctx context.Context, executionID uuid.UUID, claimEpoch int64, workerID string, runtimeConfirmed bool) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	res, err := tx.ExecContext(ctx, `
		UPDATE execution_queue
		SET visible_after       = NOW(),
		    last_release_reason = $4,
		    last_claimed_by     = claimed_by,
		    released_at         = NOW()
		WHERE execution_id = $1 AND claim_epoch = $2 AND COALESCE(claimed_by, '') = COALESCE($3, '')
	`, executionID, claimEpoch, workerID, store.ReleaseReasonMaintenance)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	if n == 0 {
		return false, nil // fenced out; a newer owner already holds it
	}

	status := store.ExecutionStatusReleasing
	if runtimeConfirmed {
		status = store.ExecutionStatusPending
	}
	if _, err := tx.ExecContext(ctx,
		"UPDATE executions SET status = $1 WHERE id = $2", status, executionID,
	); err != nil {
		return false, err
	}

	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

// SetVisibleAfter extends the heartbeat.
//
// Deprecated: prefer HeartbeatWithFence.
func (s *Store) SetVisibleAfter(ctx context.Context, tx store.DBTransaction, executionID uuid.UUID, visibleAfter time.Time) error {
	ok, err := s.HeartbeatWithFence(ctx, tx, executionID, 0, "", visibleAfter)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("heartbeat rejected: execution %s no longer owned", executionID)
	}
	return nil
}

// HeartbeatWithFence extends visibility only while the caller still owns the row.
func (s *Store) HeartbeatWithFence(ctx context.Context, tx store.DBTransaction, executionID uuid.UUID, claimEpoch int64, workerID string, visibleAfter time.Time) (bool, error) {
	executor := s.getExecutor(tx)
	res, err := executor.ExecContext(ctx, `
		UPDATE execution_queue
		SET visible_after = $1
		WHERE execution_id = $2 AND claim_epoch = $3 AND COALESCE(claimed_by, '') = COALESCE($4, '')
	`, visibleAfter, executionID, claimEpoch, workerID)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

func (s *Store) Count(ctx context.Context) (int64, error) {
	var count int64
	// Count everything in the queue, including invisible (scheduled/backoff) jobs
	// to see the true backlog size.
	query := "SELECT COUNT(*) FROM execution_queue"
	err := s.db.QueryRowContext(ctx, query).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("failed to count queue: %w", err)
	}
	return count, nil
}

func (s *Store) getExecutor(tx store.DBTransaction) store.DBTransaction {
	if tx != nil {
		return tx
	}
	return s.db
}
