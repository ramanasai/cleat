# Usage

A Go process opens a pgx pool, applies the schema, and builds a client. The client inserts jobs, works them, or both. There is no queue service to start. [Flows](flows.md) draws the process, the job states, and what keeps a job waiting.

```
go get github.com/ramanasai/cleat
```

The module needs Go 1.27.4 and PostgreSQL. The tests run against PostgreSQL 17.

## Open the database

The application owns the pool. The client does not close it.

```go
pool, err := pgxpool.New(ctx, os.Getenv("CLEAT_DATABASE_URL"))
if err != nil {
    return err
}
defer pool.Close()

if err := cleat.Migrate(ctx, pool); err != nil {
    return err
}
```

`Migrate` is safe to run again. A working client holds one extra connection for `LISTEN cleat_wake`, so leave one slot free in the pool.

On the same machine the DSN can use `sslmode=disable`. A connection that leaves the machine should set `sslmode=verify-full`, `channel_binding=require`, and `require_auth=scram-sha-256`. Details are in [Operations](operations.md#connection).

## Work a job in this process

Register handlers before `New`. The client copies the registry, so a later `Add` does not change a client that already exists. A kind is 1 to 127 bytes and unique in that registry.

The zero `Profile` is production and refuses to start without keys. Plaintext needs `ProfileDev`.

```go
workers := cleat.NewWorkers()
err := workers.Add("send-email", func(ctx context.Context, job *cleat.Job) error {
    // job.Args is JSON, for example {"to":"a@example.com"}.
    return nil
})
if err != nil {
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

result, err := client.Insert(ctx, "send-email", []byte(`{"to":"a@example.com"}`), nil)
```

An empty `Queues` map becomes one queue, `default`, with 100 workers. `Insert` with nil options uses that queue, priority 1, and 25 attempts. `result.ID` is the stored job.

`Start` listens for `cleat_wake` and polls every 100ms. A due insert notifies listeners when it commits, so the handler usually runs before the next poll. `Stop` stops fetching, gives up the leader lease, waits up to 10s, then cancels handlers still running. The pool stays open until `pool.Close`.

The same program is `examples/dev`:

```
CLEAT_DATABASE_URL=postgres://localhost:5432/cleat?sslmode=disable go run ./examples/dev
```

## What the handler returns

| Return | Result |
| --- | --- |
| `nil` | The job is `completed` and is not fetched again. |
| any other error | The error is stored. While attempts remain, the job waits `attempt^4` seconds, plus or minus 10 percent, then runs again. The last attempt discards it. |
| `cleat.Snooze(d)` | The same job runs after `d`. The attempt counter stays put. `d` must be positive. |

`job.Args` is the JSON you inserted. In the dev profile it is the stored plaintext. In production the worker verifies the signature and opens the envelope before the handler runs. Compare stored JSON as JSON. Postgres reformats it, so `{"n":1}` comes back as `{"n": 1}`.

## Production

Leave `Profile` at its zero value. Generate the keys once, store `Bytes` as secrets, and load those seeds in every process that inserts or works the jobs.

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
```

`NewKEMKey1024` selects the larger encapsulation set. `LoadKEMKey` and `LoadSigner` rebuild a key from its seed. The handler still receives plaintext JSON. Key storage, rotation, and the columns that stay readable are in [Production protection](protection.md). A full program is `examples/production`.

## Insert inside your transaction

`InsertTx` writes the job on the transaction you pass. Workers see it when you commit. A rollback removes it with the rest of that transaction.

```go
tx, err := pool.Begin(ctx)
if err != nil {
    return err
}
defer tx.Rollback(ctx)

if _, err := client.InsertTx(ctx, tx, "charge", []byte(`{"invoice":"inv_1"}`), nil); err != nil {
    return err
}
if err := tx.Commit(ctx); err != nil {
    return err
}
```

## One process inserts, another works

An insert-only client enqueues and does not fetch, listen, or lead. The worker process registers the handlers and calls `Start`. Both use the same database.

```go
producer, err := cleat.New(pool, cleat.Config{
    Profile:    cleat.ProfileDev,
    InsertOnly: true,
})
```

`examples/insertonly` runs both clients in one process. Separate processes use the same `LeaseName` and, in production, the same key seeds. See [Operations](operations.md#several-processes).

## Tags, retry delay, and hooks

`InsertOpts.Tags` stores labels on the job. `QueueConfig.Tags` makes that client fetch only jobs that share a label. `Config.RetryDelay` replaces the default `attempt^4` wait. `Config.Hooks` reports an insert, a handler error, and a successful completion.

## Next

[Using the queue](guide.md) is the reference for each option. [Examples](../examples/README.md) are programs you can run.

| Goal | Call | Example |
| --- | --- | --- |
| Run later | `InsertOpts.ScheduledAt` | `examples/retry` |
| Retry, snooze, or cancel | handler error, `Snooze`, `Cancel` | `examples/retry` |
| One job per arguments | `InsertOpts.Unique` | `examples/unique` |
| Named queue, pause | `Config.Queues`, `Pause`, `Resume` | `examples/queues` |
| See how deep each queue is | `Counts` | [guide](guide.md) |
| One at a time per key | `InsertOpts.Sequence` | `examples/sequence` |
| Cap running jobs | `SetConcurrency` | `examples/concurrency` |
| Hold a group, then release | `InsertMany`, `ReleaseBatch` | `examples/batch` |
| Steps with dependencies | `InsertWorkflow`, `Signal` | `examples/workflow` |
| Repeat on a schedule | `Config.Periodic` | `examples/periodic` |
| Save progress across attempts | `SaveCheckpoint` | `examples/checkpoint` |
| Delete the row on success | `InsertOpts.Ephemeral` | `examples/ephemeral` |
| Keep a copy of a discarded job | `Config.DeadLetterQueue` | `examples/deadletter` |
| Label a job and fetch by that label | `InsertOpts.Tags`, `QueueConfig.Tags` | [guide](guide.md) |
| Choose the retry wait | `Config.RetryDelay` | [guide](guide.md) |
| Observe insert, error, and completion | `Config.Hooks` | [guide](guide.md) |
| Read a job, list jobs, or retry a discarded job | `Load`, `List`, `Retry` | [guide](guide.md) |
| Wait until a job finishes | `Wait` | [guide](guide.md) |
| Decode args into a Go value | `HandleJSON` | [guide](guide.md) |
| Add or remove a schedule while running | `AddPeriodic`, `RemovePeriodic` | [guide](guide.md) |
