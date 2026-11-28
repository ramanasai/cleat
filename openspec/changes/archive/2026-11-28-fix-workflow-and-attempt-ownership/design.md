# Design

## Attempt fence

`attempt` goes up by one on every claim. Snooze and shutdown requeue give one back, but only from the worker that holds the job, so a later claim always holds a higher `attempt` than any earlier worker that was rescued. Every write from a worker therefore matches `id`, `state = 'running'` and its own `attempt`. Zero rows affected means the job belongs to someone else. Completion returns a sentinel so the transaction rolls back without running the callback, and `failJob` returns without hooks, dead-letter copy or reconcile.

No new column is needed. A claim token in `attempted_by` would also work, but `attempt` is already on the stored job.

## Workflow lock

`reconcileWorkflow` starts with `SELECT ... FROM cleat_workflow WHERE id = $1 FOR UPDATE`. Under READ COMMITTED, the second reconcile waits, and its next statements see the first one's committed writes.

Lock order is workflow row, then task rows. Completion and `Cancel` take the workflow lock before they update the task row. Otherwise a reconcile that holds the workflow lock and expires a running task could deadlock against a worker that holds that task row and is waiting for the workflow lock.

## Cascade and fallbacks

Each pass of `cancelBlockedTasks` reads the set of failed tasks at the start of its statement, so one pass cancels one dependency level. The loop now runs until a pass changes nothing. Every change moves a task to a terminal or eligible state, so the loop ends.

A fallback task (`AfterFailed: [a]`) becomes eligible only when `a` is cancelled or discarded. Once `a` completes, that can never happen, so the task is cancelled with the error `failure dependency completed`. Tasks that depend on the fallback's success are then cancelled by the normal cascade.

## Migration

`to_regclass('cleat_migration')` follows `search_path`, the same rule the scripts use when they create tables. Each version's transaction first takes `pg_advisory_xact_lock(hashtext('cleat_migrate'))`, so a second process waits and then sees the version recorded. The lock is per database, so installs in different schemas also run one at a time, which is harmless.
