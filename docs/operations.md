# Operations

## Schema

`cleat.Migrate` applies embedded SQL. Applied versions are recorded in `cleat_migration`. Running it again is a no-op. Apply it before any client inserts or works.

| Version | What it adds |
| --- | --- |
| 1 | `cleat_job`, `cleat_queue`, `cleat_leader`, `cleat_migration` |
| 2 | Production envelope columns and `cleat_job_args_profile` |
| 3 | Sequences, batches, workflows, checkpoints, dead-letter rows, concurrency columns, and durable schedules |
| 4 | Workflow failure paths and per-task deadlines |
| 5 | Unique index on workflow task names |
| 6 | `tags` on `cleat_job`, a count check of at most 16, and a GIN index |

| Relation | Role |
| --- | --- |
| `cleat_job` | One row per job. |
| `cleat_queue` | Queue heartbeat, `paused_at`, and stored concurrency limits. |
| `cleat_leader` | Unlogged lease. One row per lease name. |
| `cleat_migration` | Applied schema versions. |
| `cleat_workflow` | One row per workflow, with `finalized_at` once every task is terminal. |
| `cleat_signal` | Named signal for a workflow. |
| `cleat_periodic_schedule` | Next run of a durable periodic job. |

`cleat_job` states are `available`, `scheduled`, `running`, `retryable`, `completed`, `cancelled`, `discarded`, and `pending`. Terminal states (`cancelled`, `completed`, `discarded`) require `finalized_at`. The other states require it to be null. `pending` is used by held batches and by workflow tasks that are still waiting. Fetch skips it, and retention does not delete it.

## Connection

The application creates the pool and passes it to `Migrate` and `New`. The client does not dial, does not close the pool, and does not accept connections of its own. A working client holds one pool connection for `LISTEN cleat_wake` until `Stop`. Count that connection when sizing the pool. An insert-only client does not listen.

pgx v5 is the driver. TLS and authentication are already in that driver. The connection string turns them on. A connection that crosses a network should include:

```
sslmode=verify-full channel_binding=require require_auth=scram-sha-256
```

`sslmode=verify-full` requires TLS, checks the server certificate against `sslrootcert`, and checks that the certificate name matches the host. `channel_binding=require` uses SCRAM-SHA-256-PLUS, so the password exchange is bound to that TLS session. `require_auth=scram-sha-256` refuses a cleartext or MD5 password request. pgx defaults to `sslmode=prefer`, which can fall back to a plaintext connection when the server does not offer TLS.

Examples and the test harness use `sslmode=disable` for PostgreSQL on the same machine. The tests start `postgres:17-alpine` when `CLEAT_TEST_DATABASE_URL` is unset.

Handlers are Go functions registered in-process. Another language can use the same database server. It does not call this module, and a production row is sealed and signed by a Go process.

The fetch index is `cleat_job_fetch` on `(state, queue, priority, scheduled_at, id)`. Active uniqueness keys use a partial unique index, `cleat_job_unique_key`, where `unique_key` is not null. Partial indexes `cleat_job_sequence`, `cleat_job_workflow`, `cleat_job_batch`, `cleat_job_dead_letter`, and `cleat_job_deadline` cover rows that use those features. `cleat_job_task` is unique on `(workflow_id, task_name)` for workflow tasks, so a dependency lookup is one index read.

These columns are stored in the clear in both profiles: `job_output`, `checkpoint`, `partition_args`, signal `payload`, and the `args` of a durable schedule. `sequence_key` is an HMAC-SHA256 keyed by the uniqueness key, not ciphertext. A sequence row written before that change used an unkeyed SHA-256 and does not group with a new row. Production `args` stay null; the sealed bytes live in the envelope columns from version 2.

Kind, queue, and lease name must be shorter than 128 characters. Priority is 1 through 4. `max_attempts` is at least 1.

## Leader

Maintenance runs on one client at a time. The lease row lives in `cleat_leader` under `Config.LeaseName` (`default` when empty). The holder renews `expires_at` by `LeaseFor` (default 10s) after a third of that lease has passed. A client that does not hold the lease tries again at most once a second. When the lease is expired, another working client can take it. Rescue and retention run at most once a second. Deadline checks stay on the poll.

Only the leader rescues stuck jobs, deletes expired rows, and inserts periodic jobs. Insert-only clients do not elect and do not listen. Losing the lease clears that client's in-memory periodic clocks. Durable schedules keep `next_run` in `cleat_periodic_schedule`, so the next leader still sees it.

`cleat_leader` is unlogged. A PostgreSQL crash clears it. `Stop` deletes the lease when this client still holds it, so the next client can lead on its next poll instead of waiting out `LeaseFor`. If the process exits without `Stop` and PostgreSQL stays up, the row remains until `expires_at`.

## Rescue and retention

A job still `running` with `attempted_at` older than `RescueAfter` (default 5 minutes) is taken back by the leader. The attempt already counted when the job was claimed. The error `abandoned` is appended. If attempts remain, the job becomes `retryable` and due immediately. If the attempt limit is exhausted, it is discarded.

Retention deletes terminal rows whose `finalized_at` is older than the horizon:

| State | Default |
| --- | --- |
| `completed` | 24 hours |
| `cancelled` | 7 days |
| `discarded` | 7 days |

`pending` is not deleted. Uniqueness still sees a completed job until its row is deleted, so a short completed horizon is what allows the same unique job to be inserted again.

A positive retention duration on `QueueConfig` replaces the matching client-wide horizon for that queue. A discarded job is copied onto `Config.DeadLetterQueue` when that name is set. The copy has one attempt. A production copy is signed again because the signature includes the new id.

## Defaults

Zero or empty config fields are filled in by `New`.

| Field | Default |
| --- | --- |
| `Profile` | production |
| `Queues`, when the client works jobs | `default` with `MaxWorkers` 100 |
| `PollInterval` | 100ms |
| `SoftStopTimeout` | 10s |
| `RescueAfter` | 5 minutes |
| `LeaseFor` | 10s |
| `LeaseName` | `default` |
| `CompletedRetention` | 24 hours |
| `CancelledRetention` | 7 days |
| `DiscardedRetention` | 7 days |
| `MaxAttempts` on insert | 25 |

`Config.Now` and `Config.Rand` override the clock and the retry jitter. Production code can leave both nil. Times written by the client are UTC, truncated to microseconds.

Each client draws a random 16-byte id. Claimed jobs append that id to `attempted_by`.

## Wake

Workers listen on `cleat_wake`. A transaction that makes a job `available` calls `pg_notify` on that channel, and the notice is delivered on commit. `Resume` notifies as well. Each working client holds one pool connection for the listener until `Stop`. A future `scheduled_at` does not notify. The poll remains the way those jobs become visible, and the way a notice is recovered when it was sent before any client was listening.

## Several processes

Point every worker at the same database and the same `LeaseName`. Give each process the queues it should run and the handlers for those kinds. Give each process that might lead the same `Periodic` list. Give each process that reads production rows the KEM seeds and the signer seeds for every key id still stored on those rows. Load them with `LoadKEMKey` and `LoadSigner`.

Pause is a database flag, so one client's `Pause` stops fetch in the others. `Resume` notifies `cleat_wake`, so the other clients fetch without waiting for the poll. `MaxWorkers` limits only that process. `Concurrency.Local` limits only the process that is counting. `Concurrency.Global` counts `running` rows when a job is claimed. That claim locks the queue row until it commits, so a second client waits and then sees the jobs the first claim started.

## Tests

`go test ./...` from the module root runs the queue tests. They use `CLEAT_TEST_DATABASE_URL` when it is set. Otherwise they start `postgres:17-alpine` through testcontainers, which needs a reachable Docker daemon.

The tests truncate `cleat_job`, `cleat_queue`, `cleat_leader`, `cleat_workflow`, `cleat_signal`, and `cleat_periodic_schedule` between cases. Point `CLEAT_TEST_DATABASE_URL` at a database you can empty.

## Shutdown

`Stop` cancels fetch and waits until producers leave. It then deletes this client's leader lease, so another process can lead without waiting for `LeaseFor`. After that it waits up to `SoftStopTimeout` for handlers and then cancels their contexts. A handler that returns because of that cancellation is requeued as `available` and the attempt is given back. If the context passed to `Stop` is cancelled before producers leave, the lease row stays until `expires_at`. The pool stays open. The caller closes it.
