<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/logo-wordmark-dark.svg">
    <img src="docs/assets/logo-wordmark-light.svg" alt="cleat" width="420">
  </picture>
</p>

# Cleat

Cleat is an in-process PostgreSQL job queue for Go 1.27.4. The application inserts jobs through a [pgx](https://github.com/jackc/pgx) pool or an existing transaction, and workers in the same process fetch them with `FOR UPDATE SKIP LOCKED`. There is no separate queue service and no Redis.

A job is invisible to workers until the inserting transaction commits. That commit notifies running workers on `cleat_wake`, so a due job does not wait for the poll. The poll, default 100ms, still covers a future `scheduled_at` and a notice that arrived before any worker was listening.

```mermaid
sequenceDiagram
    participant App
    participant Postgres
    participant Worker
    App->>Postgres: insert in a transaction
    App->>Postgres: commit
    Postgres-->>Worker: NOTIFY cleat_wake
    Worker->>Postgres: FOR UPDATE SKIP LOCKED
    Worker->>Postgres: complete, retry, or discard
```

The zero-value profile is production. Job arguments are sealed with ML-KEM and AES-256-GCM and signed with ML-DSA-65, using only the Go standard library. `ProfileDev` stores plaintext and must be selected explicitly. Recorded output, checkpoints, signal payloads, and durable schedule arguments stay readable. See [Production protection](docs/protection.md).

The same client also runs sequences, global and local concurrency, batches, workflows, durable schedules, checkpoints, ephemeral jobs, and a dead-letter queue.

```go
import "github.com/ramanasai/cleat"
```

## Requirements

- Go 1.27.4. The client is this module. Handlers, sealing, and signing run in a Go process that imports it. A program in another language can open the same PostgreSQL server with its own driver.
- PostgreSQL. The tests run against PostgreSQL 17.
- A caller-owned `*pgxpool.Pool`. The client does not close it and does not listen for application traffic. A working client holds one extra connection for `LISTEN cleat_wake`.

The application opens the pool. pgx already implements TLS and SCRAM; the connection string selects them. A connection that leaves the machine should set `sslmode=verify-full`, `channel_binding=require`, and `require_auth=scram-sha-256`. See [Operations](docs/operations.md#connection).

## Install

The module path is `github.com/ramanasai/cleat`. Apply the schema once before inserting or working jobs:

```go
if err := cleat.Migrate(ctx, pool); err != nil {
    return err
}
```

`Migrate` is idempotent and safe to run from several processes at once. Versions 1 through 10 each commit in their own transaction. Version 1 is the queue, version 2 is the production envelope, version 3 is orchestration, version 4 is workflow failure paths and deadlines, version 5 indexes workflow task names, version 6 adds tags, version 7 adds indexes for claiming and retention, version 8 records where a stored concurrency rule came from, version 9 adds indexes on open sequence and batch rows, and version 10 adds a per-queue rescue threshold. See [Operations](docs/operations.md#schema) for the full list.

## Dev client

```go
workers := cleat.NewWorkers()
if err := workers.Add("send-email", func(ctx context.Context, job *cleat.Job) error {
    // job.Args is JSON.
    return nil
}); err != nil {
    return err
}

client, err := cleat.New(pool, cleat.Config{
    Profile: cleat.ProfileDev,
    Workers: workers,
})
if err != nil {
    return err
}
if err := client.Start(ctx); err != nil {
    return err
}
defer client.Stop(context.Background())

_, err = client.Insert(ctx, "send-email", []byte(`{"to":"a@example.com"}`), nil)
```

An empty `Queues` map on a working client becomes one queue, `default`, with 100 workers. `Insert` without options uses that queue, priority 1, and 25 attempts. Handlers are copied at `New`. Register them first.

## Production client

Generate the keys once, store the seeds from `Bytes` as secrets, and rebuild them with `LoadKEMKey` and `LoadSigner` in every process that inserts or works those jobs.

```go
kem, err := cleat.NewKEMKey768("kem-1")
if err != nil {
    return err
}
signer, err := cleat.NewSigner("sig-1")
if err != nil {
    return err
}

client, err := cleat.New(pool, cleat.Config{
    Workers:    workers,
    KEMKeys:    []*cleat.KEMKey{kem},
    CurrentKEM: kem.ID,
    Signer:     signer,
})
if err != nil {
    return err
}

seed, err := kem.Bytes()
if err != nil {
    return err
}
loaded, err := cleat.LoadKEMKey(kem.ID, kem.Param, seed)
```

`NewKEMKey1024` selects ML-KEM-1024. `SetCurrentKEM` and `SetCurrentSigner` change which key is used for later inserts. Leave older keys in the ring until those rows are gone. `New` and `Start` both refuse the production profile when the current KEM key or signer is missing.

## What a client does

| Call | Effect |
| --- | --- |
| `Insert` / `InsertTx` | Store a job. `InsertTx` uses the caller's transaction and does not commit it. A due job notifies workers when that transaction commits. |
| `InsertMany` / `InsertManyTx` | Store several jobs in one transaction. |
| `ReleaseBatch` | Make a held batch eligible and notify workers. |
| `InsertWorkflow` / `Signal` | Store a workflow, or record a signal that can release waiting tasks. |
| `SetConcurrency` | Store a queue concurrency rule that every client reads on the next fetch. |
| `SaveCheckpoint` | Write handler progress onto the running job. The next attempt receives it on `Job.Checkpoint`. |
| `Start` | Listen for new work, poll configured queues, and, on the leader, rescue, retain, and insert periodic jobs. |
| `Stop` | Stop fetching, give up the leader lease, wait up to `SoftStopTimeout` (default 10s), then cancel running handlers. |
| `Pause` / `Resume` | Stop or allow fetch. The name `*` covers every queue. `Resume` wakes workers. |
| `Cancel` | Move a non-terminal job to `cancelled` and clear its uniqueness key. |
| `Snooze` | Returned from a handler to run the same job later without consuming an attempt. |
| `Load` | Read one job by id. |
| `List` | Read the newest jobs. Filter by queue, state, kind, and tags. |
| `Counts` | Count jobs by queue and state, including a queue that has no jobs. |
| `Retry` | Put a discarded job back to `available` and clear its attempt count. |
| `Wait` | Block until a job is `completed`, `cancelled`, or `discarded`. |

`Start` while the client is already running does nothing. After `Stop` returns, `Start` launches producers again. `Start` returns an error while `Stop` is still waiting. An `InsertOnly` client enqueues and does not fetch, listen, elect, or insert periodic jobs.

A worker *claims* a job by marking it `running` under a new attempt number, so no other worker takes it. Workers pick due `available`, `scheduled`, and `retryable` jobs in priority order (1 first, 4 last), then by `scheduled_at`, then by `id`. Rows another worker is claiming at that moment are skipped instead of waited on. `pending` is not fetched and is not deleted by retention. A handler error retries with a delay of `attempt^4` seconds, plus or minus 10 percent, until the attempt limit, then the job is `discarded`. Shutdown cancellation requeues the job and gives the attempt back.

A job runs at least once, not exactly once. If a handler runs past `RescueAfter` (5 minutes by default) or its process dies, the leader makes the job runnable again, and the late result from the first worker is dropped. Write handlers that are safe to repeat. The steps are in [How a worker claims a job](docs/flows.md#how-a-worker-claims-a-job).

```mermaid
stateDiagram-v2
    [*] --> available: insert, due
    [*] --> scheduled: insert, future
    [*] --> pending: hold or waiting task
    pending --> available: released and due
    pending --> scheduled: released, still future
    available --> running: claim
    scheduled --> running: claim when due
    retryable --> running: claim when due
    running --> completed: success
    running --> retryable: error or abandoned, attempts left
    running --> discarded: attempts exhausted
    running --> scheduled: snooze
    running --> available: shutdown cancel
    available --> cancelled: cancel
    scheduled --> cancelled: cancel
    retryable --> cancelled: cancel
    pending --> cancelled: cancel
    running --> cancelled: cancel
```

## Orchestration

`InsertOpts.Sequence` runs one job at a time for a key, in insertion order. The key can include the kind and named JSON paths. A workflow task does not take a sequence.

`QueueConfig.Concurrency` adds a global cap, counted from `running` rows, and a local cap, counted in this process. Zero leaves that dimension unlimited. `ByKind` and `ByArgs` count each partition separately. `SetConcurrency` writes the rule onto `cleat_queue`, and that stored rule replaces the in-memory one. A `QueueConfig` rule is stored there too, so every client follows it. A global claim locks that queue row until it commits, so two clients cannot both pass the limit.

`InsertOpts.Hold` leaves a job `pending`. `ReleaseBatch` moves due jobs to `available` and future jobs to `scheduled`. A batch is not fetched while any member is still `pending`.

`InsertWorkflow` stores every task as `pending`. A task becomes eligible when every success dependency is `completed`, every `AfterFailed` dependency is `cancelled` or `discarded`, its schedule has passed, and any named signal has been recorded. A failed success dependency cancels the tasks waiting on it, and a completed `AfterFailed` dependency cancels the fallback that named it. `WorkflowStatus` reports the tasks. `CancelWorkflow` stops the ones that are still open. `Timeout` discards a task that stays eligible too long. Set `Job.Output` to valid JSON before returning nil. Dependents read it from `Job.Inputs`, keyed by task name.

```mermaid
flowchart LR
    insert[InsertWorkflow] --> wait[pending]
    wait -->|dependencies completed, due, signal recorded| ready[eligible]
    ready --> ran[completed]
    ran -->|output available to dependents| wait
```

`Periodic.Durable` stores the next run. A new leader inserts one missed occurrence, then waits for the next boundary. An in-memory schedule can skip a boundary when leadership changes.

`InsertOpts.Ephemeral` deletes the row when it completes. An ephemeral workflow task is deleted when the workflow has no non-terminal tasks left.

`Config.DeadLetterQueue` receives a one-attempt copy when a job is discarded. The copy records the original id and is not copied again. A production copy is signed again because the signature includes the new id.

`QueueConfig` retention fields replace the client-wide horizons for that queue when the duration is positive. Defaults are 24 hours for `completed` and 7 days for `cancelled` and `discarded`.

## Documentation

- [Usage](docs/usage.md): open a pool, migrate, start a worker, insert a job, and stop
- [Flows](docs/flows.md): process, job states, claim order, and the calls that gate a job
- [Using the queue](docs/guide.md): handlers, transactions, priority, retries, queues, listing jobs, uniqueness, wake, periodic jobs, and orchestration
- [Production protection](docs/protection.md): profiles, envelope, verification, key identity, and fields that stay readable
- [Operations](docs/operations.md): schema, connection, leader, rescue, retention, wake, several processes, and tests

Behavior contracts are the OpenSpec documents under `openspec/specs/`. Package commentary is in `doc.go` (`go doc github.com/ramanasai/cleat`).

## Layout

```
AGENTS.md               instructions for coding agents
api.go                  public API
doc.go                  package documentation
internal/core/          client implementation and tests, one file per concern
internal/canon/         canonical JSON
internal/jobstate/      state bitmask used by uniqueness
internal/schema/        SQL migrations
docs/                   usage, flows, guide, protection, and operations
examples/               runnable programs for each use
openspec/specs/         behavior contracts
```

## Outside this version

A web UI, SQLite, and non-Go clients are not implemented. Tags, a custom retry delay, and insert, error, and completion hooks are part of this client.

## Examples

Runnable programs live in [examples](examples/README.md). Set `CLEAT_DATABASE_URL` to a database you can write, then run one:

```
CLEAT_DATABASE_URL=postgres://localhost:5432/cleat?sslmode=disable go run ./examples/dev
```

## Tests

`go test ./...` uses `CLEAT_TEST_DATABASE_URL` when it is set. Otherwise it starts `postgres:17-alpine` through testcontainers, which needs a reachable Docker daemon. The tests truncate the cleat tables between cases.
