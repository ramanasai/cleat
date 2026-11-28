-- Claim reads due rows of one queue in priority, scheduled_at, id order and stops at the limit.
CREATE INDEX cleat_job_due ON cleat_job (queue, priority, scheduled_at, id) WHERE state IN ('available', 'scheduled', 'retryable');

-- Retention finds expired terminal rows of one state and queue without visiting live rows.
CREATE INDEX cleat_job_finalized ON cleat_job (state, queue, finalized_at) WHERE finalized_at IS NOT NULL;
