ALTER TABLE cleat_job
    ADD COLUMN sequence_key bytea,
    ADD COLUMN batch_id text,
    ADD COLUMN workflow_id bigint,
    ADD COLUMN task_name text,
    ADD COLUMN depends_on text[] NOT NULL DEFAULT '{}',
    ADD COLUMN wait_signal text,
    ADD COLUMN job_output jsonb,
    ADD COLUMN checkpoint bytea,
    ADD COLUMN ephemeral boolean NOT NULL DEFAULT false,
    ADD COLUMN dead_letter_of bigint,
    ADD COLUMN partition_args jsonb;

ALTER TABLE cleat_queue
    ADD COLUMN concurrency_set boolean NOT NULL DEFAULT false,
    ADD COLUMN concurrency_global integer,
    ADD COLUMN concurrency_local integer,
    ADD COLUMN concurrency_by_kind boolean NOT NULL DEFAULT false,
    ADD COLUMN concurrency_by_args text[] NOT NULL DEFAULT '{}';

CREATE TABLE cleat_workflow (
    id bigserial PRIMARY KEY,
    created_at timestamptz NOT NULL DEFAULT now(),
    finalized_at timestamptz
);

CREATE TABLE cleat_signal (
    workflow_id bigint NOT NULL,
    name text NOT NULL,
    payload jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workflow_id, name)
);

CREATE TABLE cleat_periodic_schedule (
    name text PRIMARY KEY,
    kind text NOT NULL,
    queue text NOT NULL,
    args jsonb,
    every_ns bigint,
    cron text,
    next_run timestamptz NOT NULL,
    run_on_start_done boolean NOT NULL DEFAULT false,
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT cleat_periodic_schedule_name_len CHECK (char_length(name) > 0 AND char_length(name) < 128),
    CONSTRAINT cleat_periodic_schedule_clock CHECK ((every_ns IS NULL) <> (cron IS NULL))
);

CREATE INDEX cleat_job_sequence ON cleat_job (sequence_key, id) WHERE sequence_key IS NOT NULL;

CREATE INDEX cleat_job_workflow ON cleat_job (workflow_id) WHERE workflow_id IS NOT NULL;

CREATE INDEX cleat_job_batch ON cleat_job (batch_id, id) WHERE batch_id IS NOT NULL;

CREATE INDEX cleat_job_dead_letter ON cleat_job (dead_letter_of) WHERE dead_letter_of IS NOT NULL;
