CREATE TABLE cleat_migration (
    version integer PRIMARY KEY,
    applied_at timestamptz NOT NULL DEFAULT now()
);

CREATE TYPE cleat_job_state AS ENUM (
    'available',
    'cancelled',
    'completed',
    'discarded',
    'pending',
    'retryable',
    'running',
    'scheduled'
);

CREATE TABLE cleat_job (
    id bigserial PRIMARY KEY,
    state cleat_job_state NOT NULL DEFAULT 'available',
    attempt smallint NOT NULL DEFAULT 0,
    max_attempts smallint NOT NULL,
    attempted_at timestamptz,
    attempted_by text[] NOT NULL DEFAULT '{}',
    created_at timestamptz NOT NULL DEFAULT now(),
    finalized_at timestamptz,
    scheduled_at timestamptz NOT NULL,
    priority smallint NOT NULL DEFAULT 1,
    args jsonb,
    errors jsonb NOT NULL DEFAULT '[]'::jsonb,
    kind text NOT NULL,
    queue text NOT NULL DEFAULT 'default',
    CONSTRAINT cleat_job_finalized CHECK (
        (finalized_at IS NULL AND state NOT IN ('cancelled', 'completed', 'discarded'))
        OR
        (finalized_at IS NOT NULL AND state IN ('cancelled', 'completed', 'discarded'))
    ),
    CONSTRAINT cleat_job_max_attempts CHECK (max_attempts > 0),
    CONSTRAINT cleat_job_attempt CHECK (attempt >= 0),
    CONSTRAINT cleat_job_priority CHECK (priority >= 1 AND priority <= 4),
    CONSTRAINT cleat_job_kind_len CHECK (char_length(kind) > 0 AND char_length(kind) < 128),
    CONSTRAINT cleat_job_queue_len CHECK (char_length(queue) > 0 AND char_length(queue) < 128)
);

CREATE INDEX cleat_job_fetch ON cleat_job (state, queue, priority, scheduled_at, id);

CREATE UNLOGGED TABLE cleat_leader (
    name text PRIMARY KEY DEFAULT 'default',
    leader_id text NOT NULL,
    elected_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    CONSTRAINT cleat_leader_name_len CHECK (char_length(name) > 0 AND char_length(name) < 128),
    CONSTRAINT cleat_leader_id_len CHECK (char_length(leader_id) > 0 AND char_length(leader_id) < 128)
);

CREATE TABLE cleat_queue (
    name text PRIMARY KEY,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    paused_at timestamptz,
    CONSTRAINT cleat_queue_name_len CHECK (char_length(name) > 0 AND char_length(name) < 128)
);
