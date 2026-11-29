-- A queue may set its own rescue threshold. Null uses the leader's Config.RescueAfter.
ALTER TABLE cleat_queue ADD COLUMN rescue_after_ns bigint;

ALTER TABLE cleat_queue ADD CONSTRAINT cleat_queue_rescue_after_positive CHECK (rescue_after_ns IS NULL OR rescue_after_ns > 0);
