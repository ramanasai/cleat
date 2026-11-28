ALTER TABLE cleat_job ADD COLUMN tags text[] NOT NULL DEFAULT '{}';

ALTER TABLE cleat_job ADD CONSTRAINT cleat_job_tags_count CHECK (cardinality(tags) <= 16);

CREATE INDEX cleat_job_tags ON cleat_job USING gin (tags);
