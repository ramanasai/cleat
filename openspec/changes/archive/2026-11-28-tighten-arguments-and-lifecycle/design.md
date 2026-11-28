# Design

## Canonical JSON

`trimJSONSpace` strips only space, tab, newline, and carriage return, so other bytes reach `json.Valid` and fail. `utf8.Valid` rejects invalid UTF-8, which `encoding/json` would otherwise replace with U+FFFD. Objects are read with a token decoder, so a repeated key is an error. Keys are compared after unescaping, so `"a"` and `"a"` are the same key.

## Refetch

`fetchAndRun` records whether it claimed as many jobs as it had free slots. If it did, each worker goroutine pokes the producers after releasing its slot. A partial batch means the queue is drained, so those workers wait for the next poll or notice as before.

## Restart

`Start` checks whether the current run's context is already done. If so, it calls `Stop` with the caller's context, which drains producers, releases the lease, and waits for handlers, and then builds a new run.

## Claim without JIT

The sequence `NOT EXISTS` subquery is costed as a primary-key scan, which puts the plan's total cost above `jit_above_cost`. The query stops after a handful of index rows, so JIT compilation is pure overhead. `beginClaim` opens a transaction with `SET LOCAL jit = off` for both claim paths. A median claim on a 65k-row table went from about 550ms to about 3ms.

## Waiting sequence jobs

`waitInSequence` checks for an open job with the same key at insert, and stores the new job as `pending` if there is one. A pending row with a sequence key and no batch or workflow can only be waiting on its sequence, because `Hold` now needs a batch and workflow tasks cannot have a sequence, so no new column is needed.

`releaseSequence` runs in the transaction that makes a sequenced job terminal: completion, discard, `Cancel`, rescue, and a unique-conflict discard. It takes the first open row of the key and, if that row is waiting, makes it due.

Two inserts can race: the job ahead may finish before the waiting insert commits. Then no transaction releases the waiting job, so the leader's sweep (`releaseWaitingSequences`, once a second) releases any sequence whose first open row is waiting. The claim keeps its `NOT EXISTS` check, so order holds even for rows stored by older versions.

`(earlier.sequence_key, earlier.id) < (cleat_job.sequence_key, cleat_job.id)` cannot be served by the primary key, so the planner uses `cleat_job_sequence_open`. The old `earlier.id < cleat_job.id` let it pick a backward primary-key scan, and that scan reads all older history when no open predecessor exists.

## Claims survive Stop

`fetchAndRun` claims with `context.WithTimeout(context.WithoutCancel(runCtx), 10s)`. Once a claim starts, it commits or fails on its own terms, and the jobs it returns run under `workCtx` like any other job. `Stop` waits for the producer, so it waits for that claim too, at most 10 seconds.

## Not changed

A low-priority job at the head of a sequence key holds back the higher-priority jobs after it. Order inside a key is the contract, so this is documented, not changed.
