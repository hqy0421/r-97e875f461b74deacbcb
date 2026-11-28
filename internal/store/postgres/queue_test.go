package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/google/uuid"
)

func newMockStore(t *testing.T) (*Store, sqlmock.Sqlmock) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	return &Store{db: db}, mock
}

func TestEnqueue_Success(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()
	executionID := uuid.New()
	payload := json.RawMessage(`{"key": "value"}`)
	visibleAfter := time.Now()

	mock.ExpectQuery(`INSERT INTO execution_queue`).
		WithArgs(executionID, payload, visibleAfter).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(42))

	id, err := store.Enqueue(ctx, nil, executionID, payload, visibleAfter)
	if err != nil {
		t.Fatalf("Enqueue failed: %v", err)
	}
	if id != 42 {
		t.Errorf("got id %d, want 42", id)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestEnqueue_ExecutionNotFound(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()
	executionID := uuid.New()
	payload := json.RawMessage(`{}`)

	mock.ExpectQuery(`INSERT INTO execution_queue`).
		WithArgs(executionID, payload).
		WillReturnError(sql.ErrNoRows)

	if _, err := store.Enqueue(ctx, nil, executionID, payload, time.Now()); err == nil {
		t.Error("expected error, got nil")
	}
}

// expectClaimSelect stubs the SELECT ... FOR UPDATE SKIP LOCKED used by ClaimBatch.
func expectClaimSelect(mock sqlmock.Sqlmock, rows *sqlmock.Rows) {
	mock.ExpectBegin()
	mock.ExpectQuery(`SELECT id, execution_id, payload, claim_epoch`).
		WillReturnRows(rows)
}

// claimColumns is the column list returned by the ClaimBatch SELECT.
func claimColumns() []string {
	return []string{"id", "execution_id", "payload", "claim_epoch",
		"claimed_by", "last_release_reason", "last_claimed_by"}
}

func TestClaimBatch_FirstClaim(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	execID := uuid.New()
	payload := json.RawMessage(`{"task": "test"}`)

	expectClaimSelect(mock, sqlmock.NewRows(claimColumns()).
		AddRow(1, execID, payload, 0, "", "", ""))

	// Ownership update (no visibility reap because there was no previous owner).
	mock.ExpectExec(`UPDATE execution_queue\s+SET claim_epoch`).
		WillReturnResult(sqlmock.NewResult(0, 1))
	// Execution status update.
	mock.ExpectExec(`UPDATE executions`).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	claims, err := store.ClaimBatch(context.Background(), nil, 1, "worker-1")
	if err != nil {
		t.Fatalf("ClaimBatch failed: %v", err)
	}
	if len(claims) != 1 {
		t.Fatalf("expected 1 claim, got %d", len(claims))
	}
	c := claims[0]
	if c.ExecutionID != execID {
		t.Errorf("execution id mismatch")
	}
	if c.ClaimEpoch != 1 {
		t.Errorf("expected epoch 1, got %d", c.ClaimEpoch)
	}
	if c.ClaimedBy != "worker-1" {
		t.Errorf("expected owner worker-1, got %q", c.ClaimedBy)
	}
	if c.LastReleaseReason != "" {
		t.Errorf("first claim must have empty release reason, got %q", c.LastReleaseReason)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestClaimBatch_MaintenanceReleaseDoesNotChargeBudget(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	execID := uuid.New()
	payload := json.RawMessage(`{}`)

	// A previously owned row released for maintenance: it must NOT be counted as
	// a visibility-timeout failure and must surface the reason to the new owner.
	expectClaimSelect(mock, sqlmock.NewRows(claimColumns()).
		AddRow(7, execID, payload, 3, "worker-old", "MAINTENANCE", "worker-old"))

	mock.ExpectExec(`UPDATE execution_queue\s+SET claim_epoch`).
		WillReturnResult(sqlmock.NewResult(0, 1))
	// No fail_count UPDATE expected for maintenance releases.
	mock.ExpectExec(`UPDATE executions`).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	claims, err := store.ClaimBatch(context.Background(), nil, 1, "worker-2")
	if err != nil {
		t.Fatalf("ClaimBatch failed: %v", err)
	}
	if len(claims) != 1 {
		t.Fatalf("expected 1 claim, got %d", len(claims))
	}
	if claims[0].LastReleaseReason != "MAINTENANCE" {
		t.Errorf("expected MAINTENANCE reason, got %q", claims[0].LastReleaseReason)
	}
	if claims[0].LastClaimedBy != "worker-old" {
		t.Errorf("expected previous owner worker-old, got %q", claims[0].LastClaimedBy)
	}
	if claims[0].ClaimEpoch != 4 {
		t.Errorf("expected epoch 4, got %d", claims[0].ClaimEpoch)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestClaimBatch_VisibilityTimeoutChargesBudget(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	execID := uuid.New()
	payload := json.RawMessage(`{}`)

	// A row with an owner but no maintenance mark became visible because its
	// heartbeat lapsed: this IS charged against the failure budget.
	expectClaimSelect(mock, sqlmock.NewRows(claimColumns()).
		AddRow(9, execID, payload, 2, "worker-old", "", ""))

	mock.ExpectExec(`UPDATE execution_queue\s+SET claim_epoch`).
		WillReturnResult(sqlmock.NewResult(0, 1))
	// The visibility-reap accounting statement must run.
	mock.ExpectExec(`UPDATE execution_queue\s+SET fail_count = fail_count \+ 1`).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`UPDATE executions`).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	claims, err := store.ClaimBatch(context.Background(), nil, 1, "worker-3")
	if err != nil {
		t.Fatalf("ClaimBatch failed: %v", err)
	}
	if len(claims) != 1 || claims[0].LastReleaseReason != "VISIBILITY_TIMEOUT" {
		t.Fatalf("expected VISIBILITY_TIMEOUT claim, got %+v", claims)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestClaimBatch_PriorityQueryStructure(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	tenantID := uuid.New()

	expectClaimSelect(mock, sqlmock.NewRows(claimColumns()).
		AddRow(100, uuid.New(), []byte("{}"), 0, "", "", ""))
	mock.ExpectExec(`UPDATE execution_queue\s+SET claim_epoch`).
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec(`UPDATE executions`).
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()

	items, err := store.ClaimBatch(context.Background(), []uuid.UUID{tenantID}, 1, "worker-1")
	if err != nil {
		t.Fatalf("ClaimBatch failed: %v", err)
	}
	if len(items) != 1 {
		t.Errorf("expected 1 item, got %d", len(items))
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestClaimBatch_EmptyQueue(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	mock.ExpectBegin()
	mock.ExpectQuery(`SELECT id, execution_id, payload, claim_epoch`).
		WillReturnRows(sqlmock.NewRows(claimColumns()))
	mock.ExpectRollback()

	items, err := store.ClaimBatch(context.Background(), nil, 5, "worker-1")
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
	if len(items) != 0 {
		t.Errorf("expected 0 items, got %d", len(items))
	}
}

// DequeueBatch remains supported as a thin wrapper over ClaimBatch.
func TestDequeueBatch_WrapsClaimBatch(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	execID := uuid.New()
	expectClaimSelect(mock, sqlmock.NewRows(claimColumns()).
		AddRow(1, execID, []byte("{}"), 0, "", "", ""))
	mock.ExpectExec(`UPDATE execution_queue\s+SET claim_epoch`).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`UPDATE executions`).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	items, err := store.DequeueBatch(context.Background(), nil, 1)
	if err != nil {
		t.Fatalf("DequeueBatch failed: %v", err)
	}
	if len(items) != 1 || items[0].ExecutionID != execID {
		t.Fatalf("unexpected items: %+v", items)
	}
}

func TestCompleteWithFence_Success(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	executionID := uuid.New()

	// Fenced delete matches the owner and epoch.
	mock.ExpectExec(`DELETE FROM execution_queue`).
		WithArgs(executionID, int64(2), "worker-1").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`UPDATE executions`).
		WillReturnResult(sqlmock.NewResult(0, 1))

	ok, err := store.CompleteWithFence(context.Background(), nil, executionID, 2, "worker-1", 0, nil)
	if err != nil {
		t.Fatalf("CompleteWithFence failed: %v", err)
	}
	if !ok {
		t.Error("expected fence to match")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestCompleteWithFence_StaleOwnerRejected(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	executionID := uuid.New()

	// Zero rows deleted means the epoch/owner no longer match.
	mock.ExpectExec(`DELETE FROM execution_queue`).
		WillReturnResult(sqlmock.NewResult(0, 0))

	ok, err := store.CompleteWithFence(context.Background(), nil, executionID, 1, "worker-old", 0, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ok {
		t.Error("expected stale owner to be fenced out")
	}
}

func TestFailWithFence_RetryKeepsBudgetSeparateFromMaintenance(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	executionID := uuid.New()

	// Budget increment under the fence.
	mock.ExpectExec(`UPDATE execution_queue\s+SET fail_count = fail_count \+ 1`).
		WithArgs(executionID, int64(1), "worker-1").
		WillReturnResult(sqlmock.NewResult(0, 1))
	// Read back the new fail count.
	mock.ExpectQuery(`SELECT fail_count FROM execution_queue`).
		WithArgs(executionID).
		WillReturnRows(sqlmock.NewRows([]string{"fail_count"}).AddRow(2))
	// Backoff retry update.
	mock.ExpectExec(`UPDATE execution_queue\s+SET visible_after`).
		WillReturnResult(sqlmock.NewResult(0, 1))

	ok, err := store.FailWithFence(context.Background(), nil, executionID, 1, "worker-1", nil, "boom")
	if err != nil {
		t.Fatalf("FailWithFence failed: %v", err)
	}
	if !ok {
		t.Error("expected fence to match")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestFailWithFence_StaleOwnerRejected(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	mock.ExpectExec(`UPDATE execution_queue\s+SET fail_count = fail_count \+ 1`).
		WillReturnResult(sqlmock.NewResult(0, 0))

	ok, err := store.FailWithFence(context.Background(), nil, uuid.New(), 1, "worker-old", nil, "boom")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ok {
		t.Error("expected stale owner to be fenced out")
	}
}

func TestFailWithFence_BudgetExhaustedMovesToDLQ(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	executionID := uuid.New()
	errMsg := "max failures reached"

	mock.ExpectExec(`UPDATE execution_queue\s+SET fail_count = fail_count \+ 1`).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery(`SELECT fail_count FROM execution_queue`).
		WillReturnRows(sqlmock.NewRows([]string{"fail_count"}).AddRow(MaxRetries + 1))
	// DLQ insert.
	mock.ExpectExec(`INSERT INTO execution_dlq`).
		WillReturnResult(sqlmock.NewResult(1, 1))
	// Queue delete.
	mock.ExpectExec(`DELETE FROM execution_queue`).
		WillReturnResult(sqlmock.NewResult(0, 1))
	// Execution marked FAILED.
	mock.ExpectExec(`UPDATE executions`).
		WillReturnResult(sqlmock.NewResult(0, 1))

	ok, err := store.FailWithFence(context.Background(), nil, executionID, 1, "worker-1", nil, errMsg)
	if err != nil {
		t.Fatalf("FailWithFence failed: %v", err)
	}
	if !ok {
		t.Error("expected fence to match")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestReleaseForMaintenance_ConfirmedGoesPending(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	executionID := uuid.New()

	mock.ExpectBegin()
	// Fenced release update.
	mock.ExpectExec(`UPDATE execution_queue\s+SET visible_after\s+= NOW\(\)`).
		WithArgs(executionID, int64(3), "worker-1", "MAINTENANCE").
		WillReturnResult(sqlmock.NewResult(0, 1))
	// Confirmed stop -> PENDING.
	mock.ExpectExec(`UPDATE executions SET status = \$1`).
		WithArgs("PENDING", executionID).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	ok, err := store.ReleaseForMaintenance(context.Background(), executionID, 3, "worker-1", true)
	if err != nil {
		t.Fatalf("ReleaseForMaintenance failed: %v", err)
	}
	if !ok {
		t.Error("expected release to be accepted")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestReleaseForMaintenance_UnconfirmedGoesReleasing(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	executionID := uuid.New()

	mock.ExpectBegin()
	mock.ExpectExec(`UPDATE execution_queue\s+SET visible_after\s+= NOW\(\)`).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`UPDATE executions SET status = \$1`).
		WithArgs("RELEASING", executionID).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	ok, err := store.ReleaseForMaintenance(context.Background(), executionID, 3, "worker-1", false)
	if err != nil {
		t.Fatalf("ReleaseForMaintenance failed: %v", err)
	}
	if !ok {
		t.Error("expected release to be accepted")
	}
}

func TestReleaseForMaintenance_StaleOwnerRejected(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	mock.ExpectBegin()
	mock.ExpectExec(`UPDATE execution_queue\s+SET visible_after\s+= NOW\(\)`).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectRollback()

	ok, err := store.ReleaseForMaintenance(context.Background(), uuid.New(), 9, "worker-old", true)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ok {
		t.Error("expected stale owner release to be rejected")
	}
}

func TestHeartbeatWithFence_Success(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	executionID := uuid.New()
	visibleAfter := time.Now().Add(10 * time.Minute)

	mock.ExpectExec(`UPDATE execution_queue\s+SET visible_after = \$1`).
		WithArgs(visibleAfter, executionID, int64(4), "worker-1").
		WillReturnResult(sqlmock.NewResult(0, 1))

	ok, err := store.HeartbeatWithFence(context.Background(), nil, executionID, 4, "worker-1", visibleAfter)
	if err != nil {
		t.Fatalf("HeartbeatWithFence failed: %v", err)
	}
	if !ok {
		t.Error("expected heartbeat to be accepted")
	}
}

func TestHeartbeatWithFence_StaleOwnerRejected(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	mock.ExpectExec(`UPDATE execution_queue\s+SET visible_after = \$1`).
		WillReturnResult(sqlmock.NewResult(0, 0))

	ok, err := store.HeartbeatWithFence(context.Background(), nil, uuid.New(), 1, "worker-old", time.Now())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if ok {
		t.Error("expected stale heartbeat to be rejected")
	}
}
