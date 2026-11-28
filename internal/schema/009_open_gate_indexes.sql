-- Claim checks whether an earlier job in the same sequence is still open. Indexing
-- only open sequence rows keeps that probe small no matter how much history remains.
CREATE INDEX cleat_job_sequence_open ON cleat_job (sequence_key, id) WHERE sequence_key IS NOT NULL AND state IN ('available', 'scheduled', 'running', 'retryable', 'pending');

-- Claim checks whether a batch still has a pending member.
CREATE INDEX cleat_job_batch_pending ON cleat_job (batch_id) WHERE batch_id IS NOT NULL AND state = 'pending';
