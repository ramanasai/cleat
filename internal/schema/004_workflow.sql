ALTER TABLE cleat_job
    ADD COLUMN after_failed text[] NOT NULL DEFAULT '{}',
    ADD COLUMN timeout_ns bigint,
    ADD COLUMN deadline_at timestamptz;

CREATE INDEX cleat_job_deadline ON cleat_job (deadline_at)
    WHERE deadline_at IS NOT NULL
      AND state IN ('available', 'scheduled', 'running', 'retryable', 'pending');
