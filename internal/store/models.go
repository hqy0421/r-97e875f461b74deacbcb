// Package store contains the database layer for jobplane.
package store

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// Tenant represents a customer or team using the platform.
// All operations must be scoped by TenantID.
type Tenant struct {
	ID                      uuid.UUID
	Name                    string
	RateLimit               int
	RateLimitBurst          int
	MaxConcurrentExecutions int // 0 = unlimited
	CallbackURL             *string
	CallbackHeaders         json.RawMessage
	CreatedAt               time.Time
}

// Job represents a job definition submitted by a tenant.
type Job struct {
	ID              uuid.UUID
	TenantID        uuid.UUID
	Name            string
	Image           string // Container image to run
	Command         []string
	DefaultTimeout  int
	Priority        int
	CallbackURL     *string
	CallbackHeaders json.RawMessage
	CreatedAt       time.Time
}

// Execution represents a single execution attempt of a job.
// It tracks the lifecycle state (Pending -> Running -> Succeeded/Failed/Cancelled).
type Execution struct {
	ID              uuid.UUID
	JobID           uuid.UUID
	TenantID        uuid.UUID
	Status          ExecutionStatus
	Priority        int
	Attempt         int
	ExitCode        *int
	ErrorMessage    *string
	RetriedFrom     *uuid.UUID
	CallbackURL     *string
	CallbackHeaders json.RawMessage
	CallbackStatus  *string
	Result          json.RawMessage
	ScheduledAt     *time.Time
	CreatedAt       time.Time
	StartedAt       *time.Time
	CompletedAt     *time.Time
}

type LogEntry struct {
	ID          int64
	ExecutionID uuid.UUID
	Content     string
	CreatedAt   time.Time
}

type DLQEntry struct {
	ID           int64
	ExecutionID  uuid.UUID
	TenantID     uuid.UUID
	JobID        string
	JobName      string
	Priority     int
	Payload      []byte
	ErrorMessage *string
	Attempts     int
	FailedAt     *time.Time
}

// ExecutionStatus represents the state of an execution.
type ExecutionStatus string

const (
	ExecutionStatusPending   ExecutionStatus = "PENDING"
	ExecutionStatusScheduled ExecutionStatus = "SCHEDULED"
	ExecutionStatusRunning   ExecutionStatus = "RUNNING"
	// ExecutionStatusReleasing means the previous owner is draining and the
	// runtime may still be terminating. The queue row is already eligible for
	// reclaim, but the new owner must clean up stale runtime resources before
	// starting the job again.
	ExecutionStatusReleasing ExecutionStatus = "RELEASING"
	ExecutionStatusCompleted ExecutionStatus = "SUCCEEDED"
	ExecutionStatusFailed    ExecutionStatus = "FAILED"
	ExecutionStatusCancelled ExecutionStatus = "CANCELLED"
)

// Release reasons recorded on execution_queue.last_release_reason. They let the
// scheduler distinguish a maintenance-induced reclaim from a visibility-timeout
// reclaim on the next dequeue.
const (
	// ReleaseReasonMaintenance: the owning worker received SIGTERM and either
	// stopped the runtime or exceeded its drain window. Does NOT consume the
	// job's business failure budget.
	ReleaseReasonMaintenance = "MAINTENANCE"
	// ReleaseReasonVisibilityTimeout: heartbeats stopped while the worker was
	// still expected to be alive (crash / network partition). Treated as an
	// infrastructure failure and recorded against the failure budget.
	ReleaseReasonVisibilityTimeout = "VISIBILITY_TIMEOUT"
)

const (
	CallbackStatusPending   = "PENDING"
	CallbackStatusDelivered = "DELIVERED"
	CallbackStatusFailed    = "FAILED"
)
