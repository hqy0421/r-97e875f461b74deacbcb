-- Graceful drain, ownership fencing and separate failure budget.
--
-- Context: on worker SIGTERM, in-flight executions must either finish within
-- the drain window or be released so another worker can reclaim them without
-- consuming the job's own retry budget. Ownership (which worker owns a queue
-- row and on which claim epoch) prevents two active workers from driving the
-- same execution concurrently.

-- 1. Queue ownership / release metadata
ALTER TABLE execution_queue ADD COLUMN claimed_by        TEXT;
ALTER TABLE execution_queue ADD COLUMN claim_epoch       BIGINT NOT NULL DEFAULT 0;
ALTER TABLE execution_queue ADD COLUMN fail_count        INT    NOT NULL DEFAULT 0;
ALTER TABLE execution_queue ADD COLUMN last_release_reason TEXT;
ALTER TABLE execution_queue ADD COLUMN last_claimed_by   TEXT;
ALTER TABLE execution_queue ADD COLUMN released_at       TIMESTAMPTZ;

-- 2. RELEASING: a transient execution state meaning "the previous owner is
--    draining and the runtime may still be terminating; the row is already
--    eligible for reclaim, but the new owner must clean up stale runtime
--    resources before starting".
ALTER TABLE executions DROP CONSTRAINT IF EXISTS executions_status_check;
ALTER TABLE executions ADD CONSTRAINT executions_status_check
    CHECK (status IN ('PENDING', 'SCHEDULED', 'RUNNING', 'RELEASING',
                      'SUCCEEDED', 'FAILED', 'CANCELLED'));

-- Reclaim path: RELEASING rows are made immediately visible (visible_after <= NOW()).
-- This partial index lets the scheduler find maintenance-released rows quickly.
CREATE INDEX idx_queue_releasing ON execution_queue (released_at)
WHERE last_release_reason = 'MAINTENANCE';
