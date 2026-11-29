# Using the queue

[Usage](usage.md) walks through a pool, a dev worker, and a production client. [Flows](flows.md) draws the process, the job states, and the gates on fetch. This page is the reference for each option.

A client both inserts and works jobs unless `Config.InsertOnly` is set. Handlers are registered before `New`. The client copies the registry, so later `Add` calls do not affect a client that already exists.

```go
workers := cleat.NewWorkers()
err := workers.Add("resize", func(ctx context.Context, job *cleat.Job) error {
    return nil
})
```

`kind` is 1 to 127 bytes with no control characters, and unique in the registry. A queue name follows the same rule. A client fetches only kinds it has registered. `Job` exposes `ID`, `Kind`, `Args`, `Queue`, `Priority`, `Attempt`, `MaxAttempts`, `ScheduledAt`, `Tags`, `Output`, `Inputs`, `Checkpoint`, `WorkflowID`, and `TaskName`. `Args` is JSON. `Output`, `Inputs`, and `Checkpoint` are empty on a job that is not using them.

`AddComplete` registers the same handler plus a callback that runs in the transaction that marks the job completed. Import `github.com/jackc/pgx/v5` for the transaction argument. If the callback returns an error, that transaction rolls back and the job is failed instead of completed.

## Insert

`Insert` commits its own transaction. `InsertTx` writes on the transaction you pass and leaves commit and rollback to you. Arguments must be valid JSON in UTF-8. Empty arguments are stored as `{}`. An object may not repeat a key, even spelled differently (`"a"` and `"\u0061"`), and only the four JSON whitespace characters may surround the value. Those rules keep one canonical form per argument set, which uniqueness and sealing depend on. Workers cannot see a job until that transaction commits. A rollback removes the job with the rest of the transaction.

```go
tx, err := pool.Begin(ctx)
if err != nil {
    return err
}
defer tx.Rollback(ctx)

result, err := client.InsertTx(ctx, tx, "charge", []byte(`{"invoice":"inv_1"}`), nil)
if err != nil {
    return err
}
if err := tx.Commit(ctx); err != nil {
    return err
}
_ = result.ID
```

Arguments must be JSON. Empty input is stored as `{}`. Object keys are sorted by Unicode code point at every level before sealing or uniqueness. Arrays keep their element order. Scalars keep the encoding you supplied. Two payloads that differ only by object key order are the same arguments.

`InsertOpts` selects the queue, priority, schedule, attempt limit, and uniqueness. Zero values mean:

| Field | Zero value means |
| --- | --- |
| `Queue` | `default` (`cleat.DefaultQueue`) |
| `Priority` | `1` |
| `ScheduledAt` | now |
| `MaxAttempts` | `25`, including the first run |
| `Unique` | duplicates are allowed |
| `Sequence` | the job does not wait on other jobs |
| `BatchID` | the job is not in a batch |
| `Hold` | the job is eligible as soon as it is due |
| `Ephemeral` | the completed row is kept until retention |
| `Tags` | the job has no tags |

Priority is 1 through 4. Fetch order is priority ascending (1 first), then `scheduled_at`, then `id`. A `ScheduledAt` in the future is stored as `scheduled` and is not fetched until that time. Due `available`, `scheduled`, and `retryable` jobs are locked and marked `running`.

## Running and stopping

`Start` launches one producer per configured queue, a listener, and a maintenance loop. The default poll is 100ms. Cancelling the context passed to `Start` stops fetching. A later `Start` first finishes stopping that run, waiting for its handlers as `Stop` does, and then starts again. `Stop` waits for producers, deletes this client's leader lease (a claim already under way finishes first, up to 10 seconds, so the jobs it took are run rather than left running with no worker), then waits up to `SoftStopTimeout` (default 10s) for handlers. When that timer fires, handler contexts are cancelled. A process that exits without `Stop` leaves the lease until it expires.

A job runs at least once, not exactly once, so a handler must be safe to run again. A worker's result is saved only while it still owns the job: the row is still `running` under the attempt number it claimed. A handler that outlives `RescueAfter`, or a job cancelled while it runs, has its result dropped, and its complete callback does not run. [How a worker claims a job](flows.md#how-a-worker-claims-a-job) walks through each step.

A handler that returns `context.Canceled` because cleat cancelled its context is requeued as `available`. That run does not count as a failure: the attempt counter is decremented. Any other error, including a handler that returns a different error during shutdown, consumes an attempt.

## Wake

A row that becomes `available` notifies the channel `cleat_wake` inside the same transaction. Workers listening on that channel fetch without waiting for the next poll. `Insert` does this for a job that is due now. `InsertTx` does it on the transaction you pass, so the notice is delivered when you commit and is dropped when you roll back. `ReleaseBatch`, a workflow promotion, and `Resume` notify the same way.

The listener holds one pool connection for the life of `Start`. Size the pool with that connection in mind. An insert-only client does not listen. A job with `scheduled_at` in the future does not notify. The poll still picks those up, and it also picks up a notice that was sent while no worker was listening. A completion write that fails is retried a few times; a row left `running` stays there until rescue.

`Start` while the client is already running does nothing. After `Stop` returns, `Start` launches producers again. `Start` returns an error if `Stop` is still waiting.

While a queue is at its `MaxWorkers` cap, that client does not fetch another job for it. When a fetch fills every free worker, each worker that finishes triggers the next fetch at once, so a backlog drains at the speed of the handlers rather than one batch per poll. The cap is per client. Two processes configured with 10 workers can run 20 jobs.

## Success, retry, snooze, cancel

A nil handler error marks the job `completed` and sets `finalized_at`. The job is not fetched again.

Any other error appends an entry to the job's `errors` array and, while attempts remain, moves the job to `retryable`. The delay is `attempt^4` seconds, plus or minus 10 percent, unless `Config.RetryDelay` is set. That function receives the attempt that just failed, starting at 1, and the error. A negative duration waits zero. The first failure of the default delay waits about one second. The twenty-fifth attempt of the default limit discards the job. Discarded jobs are not fetched. A handler panic is recorded as an error beginning with `panic:` and follows the same retry rule.

Return `cleat.Snooze(d)` to run the same job after `d` without consuming an attempt. `d` must be positive. The job becomes `scheduled`.

```go
if notReady {
    return cleat.Snooze(time.Hour)
}
```

`Cancel` moves a job that is not `completed`, `discarded`, or already `cancelled` to `cancelled` and clears its active uniqueness key. Cancelling a terminal job returns an error. Cancelling a `running` job does not interrupt its handler. The handler finishes and its result is dropped.

## Queues

Name a queue on insert. A client works only the queues in `Config.Queues`. The name `*` is reserved for pause and resume and cannot be a queue name.

```go
client, err := cleat.New(pool, cleat.Config{
    Profile: cleat.ProfileDev,
    Workers: workers,
    Queues: map[string]cleat.QueueConfig{
        "default": {MaxWorkers: 20},
        "mail":    {MaxWorkers: 5},
    },
})
```

```go
_, err = client.Insert(ctx, "send-email", args, &cleat.InsertOpts{Queue: "mail"})
```

`Pause(ctx, "mail")` stops every client from fetching that queue. Jobs already running continue. `Resume` allows fetch again. `Pause(ctx, "*")` and `Resume(ctx, "*")` apply to every queue row. Producers refresh `cleat_queue.updated_at` when they start and then at most once a second.

## Queue depth

`Counts` reports how many jobs each queue holds in each state. A nil `CountOpts` returns every queue that has a row in `cleat_queue` or a job, ordered by name. A queue that was paused and has no jobs comes back with zeros. A queue that exists only because a job was inserted on it is included. `CountOpts.Queue` returns that queue only. An unknown name returns an empty slice. `Paused` is true while `Pause` holds the queue, so a UI can render its Pause and Resume control from `Counts` alone.

```go
counts, err := client.Counts(ctx, nil)
if err != nil {
    return err
}
for _, row := range counts {
    _ = row.Queue
    _ = row.Available
    _ = row.Running
    _ = row.Paused
}

mail, err := client.Counts(ctx, &cleat.CountOpts{Queue: "mail"})
```

## Tags

`InsertOpts.Tags` stores up to 16 labels on the job, each 1 to 127 characters, with no duplicates. `Job.Tags` shows them to the handler. `QueueConfig.Tags` fetches only jobs that share at least one of those labels. An empty list fetches every job on the queue, including jobs that have no tags. A job with no tags is not fetched by a queue that lists tags. The same labels can be set on a workflow task and on a periodic schedule.

## Hooks

`Config.Hooks` reports three events. `Insert` runs after a job row is written. On `InsertTx` that is before the caller commits, so a later rollback still ran the hook. `Error` runs after a handler failure is stored. `Complete` runs after a successful completion commits. A panic inside a hook is ignored.

## Uniqueness

Set `Unique` to reject a second job that matches the selected identity while a conflicting job still holds the key. With `Unique` nil, inserts are never duplicates.

```go
client, err := cleat.New(pool, cleat.Config{
    Profile:       cleat.ProfileDev,
    Workers:       workers,
    UniquenessKey: uniquenessKey, // at least 16 bytes; required for ByArgs
})

result, err := client.Insert(ctx, "charge", args, &cleat.InsertOpts{
    Unique: &cleat.UniqueOpts{ByArgs: true},
})
if result.Duplicate {
    // result.ID is the existing job.
}
```

The key includes:

| Option | Included when |
| --- | --- |
| kind | always, unless `ExcludeKind` |
| `ByArgs` | HMAC-SHA256 of the canonical JSON, keyed by `Config.UniquenessKey` |
| `ByQueue` | the queue name |
| `ByPeriod` | the time bucket containing the insert time |

`ByPeriod` buckets `Config.Now()` at insert, not `ScheduledAt`. `ExcludeKind` with no other dimension is rejected. The argument digest is not reversible. In production it is computed before encryption, so two sealed jobs with the same canonical arguments still conflict.

The default conflict set is `available`, `completed`, `pending`, `running`, `retryable`, and `scheduled`. `cancelled` and `discarded` do not conflict, so a new insert is stored once the only match has been discarded or cancelled. A completed job keeps conflicting until retention deletes it.

`States` replaces that set. An empty list keeps the default. A custom list must include `pending`, `scheduled`, `available`, and `running`. If `retryable` is omitted and a retry would take a key another job already holds, the job being retried is discarded. Its error text contains `uniqueness conflict on retry`.

`UniquenessKey` is the identity of `ByArgs`, not an encryption key. Rotating it makes later inserts look like different arguments. Keep it stable for as long as existing duplicates should still match. It is independent of the ML-KEM keys.

## Periodic jobs

Schedules live on `Config.Periodic`. Only the leader inserts them. An insert-only client ignores them. Every client that might become leader and should keep a schedule must be given the same list. `Stop` releases the lease, so the next process can lead without waiting for the previous lease to expire. A process that exits without `Stop` leaves the lease until it expires.

Set either `Every` or a five-field cron expression, not both. Cron uses minute, hour, day of month, month, and day of week. There is no seconds field. `RunOnStart` inserts one job when this process acquires leadership, and that acquisition does not also fire the interval.

```go
cleat.Config{
    Profile: cleat.ProfileDev,
    Workers: workers,
    Periodic: []cleat.Periodic{
        {Kind: "sweep", Every: time.Hour, RunOnStart: true},
        {Kind: "report", Cron: "0 * * * *", Queue: "mail"},
    },
}
```

The next run is remembered in the leader process. The first time a leader sees an interval or cron schedule, it arms the clock and does not insert. Losing leadership clears that memory. A boundary that falls during an election can be skipped. Pair the schedule with `ByPeriod` uniqueness when a duplicate occurrence would be worse than a skipped one.

Set `Durable` and a `Name` of 1 to 127 characters to store the next run in `cleat_periodic_schedule`. The first observation arms the clock. A later leader that finds `next_run` in the past inserts one job, then moves `next_run` to the next future boundary. `RunOnStart` and a due boundary on the same tick insert one job. While that next run is still in the future, the leader only reads the row.

`AddPeriodic` starts a named schedule on this client after `New`. `RemovePeriodic` stops it and deletes its durable row. Another process that still has the schedule can write that row again. A name given only in `Config` can be removed the same way when it is 1 to 127 characters.

## Sequences

`InsertOpts.Sequence` admits one running job per key. Later jobs with the same key stay stored until every earlier job in that key is `completed`, `cancelled`, or `discarded`. A job inserted while an earlier job in its key is still open is stored as `pending`, and the transaction that finishes the job ahead of it makes it due. So a long backlog in one key costs the other queues nothing. The leader also checks every second for a waiting job whose predecessor finished before the waiting insert committed. `Counts` and `List` show waiting sequence jobs as `pending`. `Retry` on a discarded sequence job puts it back even if a later job in the key has since run. Order inside a key is insertion order (`id`), and priority does not reorder it: a priority-4 job at the head of a key holds back the priority-1 jobs inserted after it in that key until it runs. `ByKind` includes the kind. `ByArgs` includes the named JSON paths. Each path contributes its exact JSON value: `"1"` and `1` are different keys, a missing path is different from `null`, large integers are compared exactly, and nested objects are compared with their keys sorted. Keys computed before this rule are different, so a job inserted after an upgrade does not wait for an open job with the same values that was inserted before it. The key is an HMAC-SHA256 of those fields, keyed by `UniquenessKey`, which must be at least 16 bytes. A sequence without that key is rejected. Rows stored by an older build used an unkeyed SHA-256 and do not line up with new keys. A workflow task does not take a sequence.

## Reading a job

`Load` reads one job by id. A missing id returns an error. `Record.Errors` is the JSON array of recorded failures, or nil when the job has none. `List` reads jobs, newest `id` first. A nil `ListOpts` returns the newest 100. Set `Limit` from 1 to 1000 to change that. `Queue`, `State`, and `Kind` are optional exact filters. An empty filter matches every value. `Tags` matches a job that shares at least one label. `State` is one of `available`, `scheduled`, `running`, `retryable`, `completed`, `cancelled`, `discarded`, or `pending`.

`Record.Args` is plaintext, or the opened envelope when this client can open it. A sealed row this client cannot open has nil `Args`. Compare the JSON as JSON. Postgres reformats it, so `{"n":1}` comes back as `{"n": 1}`.

```go
jobs, err := client.List(ctx, &cleat.ListOpts{
    Queue: "mail",
    State: cleat.StateDiscarded,
    Kind:  "send-email",
    Tags:  []string{"billing"},
    Limit: 50,
})
if err != nil {
    return err
}
for _, job := range jobs {
    _ = job.ID
    _ = job.Args
}

one, err := client.Load(ctx, jobs[0].ID)
if err != nil {
    return err
}
_ = one.State
```

`Retry` puts a discarded job back to `available`, clears its attempt count, and keeps the error history. It restores a uniqueness key when the available state still holds one. A job that is not discarded returns an error. A workflow task returns an error too: its dependents were already cancelled or released and its workflow may be finalized, so running the task again would not restore the workflow. Insert a new workflow instead. A uniqueness conflict on that restore returns an error and leaves the job discarded.

`Wait` polls until the job is `completed`, `cancelled`, or `discarded`, then returns that state. Cancel the context to stop waiting. A missing id returns an error. An ephemeral job outside a workflow is deleted when it completes, so once `Wait` has seen it, its disappearance returns `completed`.

```go
if err := client.Retry(ctx, one.ID); err != nil {
    return err
}
state, err := client.Wait(ctx, one.ID)
```

`HandleJSON` registers a handler that receives the args decoded into a Go value. Args that do not fit that value are an error and follow the normal retry rule.

```go
err := cleat.HandleJSON(workers, "send-email", func(ctx context.Context, job *cleat.Job, msg struct {
    To string `json:"to"`
}) error {
    return nil
})
```

## Concurrency

`MaxWorkers` is how many jobs this process will fetch for a queue. `QueueConfig.Concurrency` adds a second cap. `Local` counts jobs this process is running. `Global` counts `running` rows in the database, so it is shared by every client. A zero limit leaves that dimension unlimited. `ByKind` and `ByArgs` count each partition separately. Argument paths are read from the plaintext JSON at insert and stored on the row. A later `SetConcurrency` does not rewrite partitions already stored. A full partition does not block the others: when the first rows a claim looks at all belong to full partitions, it looks further down the queue, up to 8 times per claim, skipping those partitions.

`SetConcurrency` writes the rule onto `cleat_queue`. A `QueueConfig.Concurrency` rule is written there too, when the client starts or first inserts, so a client built without the rule, including an insert-only client, still follows it and captures the right partition fields. A rule set with `SetConcurrency` is never replaced by config. A rule that came from config is replaced by the config of whichever client publishes next, so during a rolling deploy with two different configs, the last client to start wins. Once `concurrency_set` is true for that queue, every client uses the stored rule on the next fetch. Inserts read it at most once a second. A claim that applies a global limit locks that queue row, counts `running` jobs, and holds the lock until the claim commits. The next claim sees those running jobs, so two clients cannot both pass the same limit.

## Batches

`InsertMany` and `InsertManyTx` store every item in one transaction: if any item is invalid, none is stored. A duplicate within the same call returns the first item's id with `Duplicate` set. An empty list is an error. `InsertOpts.Hold` leaves the job `pending` and requires a `BatchID`, because only `ReleaseBatch` can release it. `ReleaseBatch` moves due held jobs to `available` and future jobs to `scheduled`. A batch is not fetched while any job in it is still `pending`.

## Workflows

`InsertWorkflow` stores every task as `pending` and returns the workflow id. Task names are 1 to 127 characters and unique inside the workflow. A dependency must name another task in the same call. A cycle is rejected. The insert path does not apply uniqueness or a sequence.

A task becomes eligible when every name in `DependsOn` has a `completed` sibling, every name in `AfterFailed` is `cancelled` or `discarded`, its `ScheduledAt` has passed, and `WaitSignal` is empty or `Signal` has recorded that name. A name cannot be in both lists. A `cancelled` or `discarded` success dependency cancels the tasks that were waiting for it to complete, which lets an `AfterFailed` task run instead. When an `AfterFailed` dependency completes, the fallback can no longer run, so it is cancelled with the error `failure dependency completed`, and so are the tasks that need it to succeed. Cancellation reaches every level of a chain. Tasks that finish at the same moment are resolved one after the other, so a task with two parents is released once both have committed. `Signal` takes a workflow id, a name, and optional JSON. The same signal name on a workflow is stored once. A workflow id that does not exist returns an error. A signal to a finalized workflow is stored and has no effect. A finalized workflow and its signals are deleted by retention once all its task rows are gone and it finalized longer ago than `CompletedRetention`.

`WorkflowTask.Timeout` starts when the task becomes eligible. The leader discards the task after that duration if it is still not terminal, and the error text is `deadline exceeded`. `WorkflowTask.MaxAttempts` overrides the default attempt limit for that task.

`WorkflowStatus` returns whether the workflow is still open and the state of each task. `CancelWorkflow` cancels every task that is not already terminal and finalizes the workflow. Cancelling one task does the same for tasks that were waiting on its success.

Set `Job.Output` to valid JSON before returning nil. Dependent tasks receive those bytes on `Job.Inputs`, keyed by task name. Postgres reformats that JSON, so compare it as JSON rather than as an exact byte string. An ephemeral workflow task is deleted when every task in the workflow is terminal. `job_output`, checkpoints, and signal payloads are stored in the clear. See [Production protection](protection.md).

## Checkpoints, ephemeral jobs, and the dead-letter queue

`SaveCheckpoint` writes `Job.Checkpoint` immediately. The next attempt of that job receives the bytes. Call it from a handler.

`InsertOpts.Ephemeral` deletes a completed job in the completion transaction when the job is not a workflow task.

`Config.DeadLetterQueue` names the queue that receives a copy when a job is discarded, including a uniqueness conflict on retry and a rescue that exhausts the attempt limit. The copy records `dead_letter_of`, has one attempt, and is not itself copied again. In production the copy is sealed and signed again, because the signature includes the new id. A dev copy keeps the plaintext arguments.
