DROP INDEX IF EXISTS idx_queue_releasing;

ALTER TABLE executions DROP CONSTRAINT IF EXISTS executions_status_check;
ALTER TABLE executions ADD CONSTRAINT executions_status_check
    CHECK (status IN ('PENDING', 'SCHEDULED', 'RUNNING',
                      'SUCCEEDED', 'FAILED', 'CANCELLED'));

ALTER TABLE execution_queue DROP COLUMN IF EXISTS released_at;
ALTER TABLE execution_queue DROP COLUMN IF EXISTS last_claimed_by;
ALTER TABLE execution_queue DROP COLUMN IF EXISTS last_release_reason;
ALTER TABLE execution_queue DROP COLUMN IF EXISTS fail_count;
ALTER TABLE execution_queue DROP COLUMN IF EXISTS claim_epoch;
ALTER TABLE execution_queue DROP COLUMN IF EXISTS claimed_by;
