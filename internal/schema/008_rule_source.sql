-- Where the stored concurrency rule came from: 'api' for SetConcurrency, 'config' for a client's QueueConfig.
ALTER TABLE cleat_queue ADD COLUMN concurrency_source text NOT NULL DEFAULT 'api';

ALTER TABLE cleat_queue ADD CONSTRAINT cleat_queue_concurrency_source CHECK (concurrency_source IN ('api', 'config'));
