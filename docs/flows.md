# Flows

A process opens a pool, migrates, and builds a client. A job is a row. Workers claim it in priority order, and the other calls only change when that row is eligible.

## Process

```mermaid
flowchart TD
  pool[Open the pgx pool] --> migrate[Migrate]
  migrate --> handlers[Register handlers]
  handlers --> client[New]
  client --> dev[ProfileDev stores plaintext]
  client --> prod[Production seals with ML-KEM and signs with ML-DSA-65]
  dev --> start[Start]
  prod --> start
  start --> listen[LISTEN cleat_wake]
  start --> producers[One producer per queue]
  start --> leader[Leader rescues, retains, and inserts schedules]

  insert[Insert] --> notify[pg_notify cleat_wake]
  insertTx[InsertTx] --> callerCommit[Caller commits]
  callerCommit --> notify
  notify --> claim[FOR UPDATE SKIP LOCKED]
  listen --> claim
  producers --> claim
  claim --> handler[Handler]

  handler --> done[nil: completed]
  handler --> retry[error: retryable, then discarded]
  handler --> snooze[Snooze: scheduled]
  handler --> shutdown[shutdown cancel: available]
  stopNode[Stop] --> lease[Delete this client's lease]
  lease --> poolOpen[Pool stays open]
```

Register handlers before `New`. The zero profile is production: `New` refuses it without an ML-KEM key and an ML-DSA-65 signer. `ProfileDev` stores plaintext and must be set explicitly.

`Start` listens on `cleat_wake`, runs one producer per configured queue, and elects a leader. The leader rescues abandoned jobs, deletes old terminal rows, and inserts periodic jobs. An insert-only client skips `Start`'s work: it enqueues and does not listen, fetch, or lead.

`Insert` commits its own statement. `InsertTx` writes on the caller's transaction, so the job appears when that transaction commits and disappears when it rolls back. A due job notifies `cleat_wake` on that commit. A listening worker claims with `FOR UPDATE SKIP LOCKED` and does not wait for the poll. The poll, default 100ms, still covers a future `scheduled_at` and a notice that arrived before any worker was listening.

The handler's return value is the next state. `nil` completes the job. Any other error retries it, about `attempt^4` seconds apart, until the attempt limit discards it. `Snooze` schedules the same job later without using an attempt. If `Stop` cancels the handler, the job returns to `available` and the attempt is given back.

`Stop` deletes this client's leader lease after producers leave, then waits for handlers. The pool stays open. The caller closes it.

## Job states

```mermaid
stateDiagram-v2
  [*] --> available: insert, due
  [*] --> scheduled: insert, future
  [*] --> pending: hold, or a waiting task
  pending --> available: released and due
  pending --> scheduled: released, still future
  available --> running: claim
  scheduled --> running: claim when due
  retryable --> running: claim when due
  running --> completed: success
  running --> retryable: error, attempts left
  running --> discarded: attempts exhausted
  running --> scheduled: snooze
  running --> available: shutdown cancel
  available --> cancelled: cancel
  scheduled --> cancelled: cancel
  retryable --> cancelled: cancel
  pending --> cancelled: cancel
  running --> cancelled: cancel
```

A due insert is `available`. A future `ScheduledAt` is `scheduled`. `InsertOpts.Hold` and a workflow task start as `pending`. Fetch skips `pending`, and retention does not delete it.

Claim moves a due `available`, `scheduled`, or `retryable` row to `running`. Success sets `completed` and `finalized_at`. A failure with attempts left sets `retryable`. The last failure sets `discarded`. `Cancel` moves any non-terminal job to `cancelled` and clears its uniqueness key.

`completed`, `cancelled`, and `discarded` are terminal. The leader deletes them after their retention horizon. The defaults are 24 hours for `completed` and 7 days for `cancelled` and `discarded`.

## What runs next

```mermaid
flowchart LR
  subgraph claimOrder [Claim order inside one queue]
    p1[priority 1] --> p4[priority 4]
    p4 --> when[scheduled_at]
    when --> id[id]
  end

  subgraph gates [What keeps a due job waiting]
    pause[Pause] --> fetch[Fetch]
    sequence[Earlier sequence sibling still open] --> fetch
    batch[A batch member still pending] --> fetch
    workflow[DependsOn not completed, AfterFailed not failed, or signal missing] --> fetch
    conc[MaxWorkers or concurrency cap] --> fetch
  end

  hold[InsertOpts.Hold] --> release[ReleaseBatch]
  release --> fetch
  signal[Signal] --> fetch
  unique[Unique match still stored] --> dup[Insert returns the existing id]
  periodic[Leader Periodic] --> insertJob[Insert one occurrence]
  checkpoint[SaveCheckpoint] --> nextAttempt[Next attempt reads Job.Checkpoint]
  discard[Discarded] --> dlq[Copy on DeadLetterQueue]
  ephemeral[Ephemeral success] --> delete[Delete the row]
```

Inside one named queue, workers take priority 1 before priority 4, then the earlier `scheduled_at`, then the smaller `id`. Priority does not stop a job that is already running. A named queue such as `mail` is a separate lane with its own worker cap and pause flag.

A due job still waits when its queue is paused, an earlier job in its sequence is open, its batch still has a `pending` member, or a workflow task is missing a completed dependency, a failed dependency, or its signal. `MaxWorkers` caps this process. A concurrency rule caps running jobs for the queue. `ReleaseBatch` and `Signal` are what move a held or waiting row onto the fetch path.

`Unique` does not enqueue a second row while a matching job still holds the key. The insert returns that existing id. Only the leader inserts a periodic occurrence. `SaveCheckpoint` is visible on the next attempt. A discarded job is copied onto `DeadLetterQueue` when that name is set. An ephemeral success deletes the row in the completion transaction.

The calls and the runnable programs are in [Usage](usage.md). Option details are in [Using the queue](guide.md).
