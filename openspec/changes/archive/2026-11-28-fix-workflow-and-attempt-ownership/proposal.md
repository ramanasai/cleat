# Proposal

## Why

A code review found places where the implementation breaks its own specs. Workflow tasks can stay `pending` forever, a worker that no longer owns a job can still complete it, and `Migrate` fails outside the `public` schema or when several processes start at once. The tests only covered one worker, one reconcile, and one migration at a time, so none of this showed up.

## What Changes

- A terminal write (complete, fail, snooze, requeue, checkpoint) and the leader's rescue apply only while the row is still `running` with the attempt number this worker claimed. A worker that lost the job drops its result and does not run its complete callback.
- A failing complete callback records one failed attempt and stops. It no longer commits the completion or runs the callback again.
- Reconciling a workflow takes a row lock on that workflow, so two tasks finishing at the same time cannot both miss the promotion of a shared dependent.
- Reconcile repeats until nothing changes, instead of stopping after 32 passes, so a failure cancels every task below it in a deep chain.
- A task that names a dependency in `AfterFailed` is cancelled when that dependency completes, because the fallback can no longer run.
- `Migrate` looks up `cleat_migration` through `search_path` and serializes concurrent runs with an advisory lock.

## Capabilities

### New Capabilities

- None.

### Modified Capabilities

- `job-execution`: completion is tied to the attempt that claimed the job.
- `orchestration`: workflow resolution is serialized per workflow, cascades fully, and resolves a fallback whose dependency succeeded.
- `cluster-maintenance`: rescue skips a job that was claimed again, and schema migration is safe under any schema and from several processes.

## Impact

- Code: `internal/core/run.go`, `control.go`, `maintenance.go`, `workflow_flow.go`, `internal/schema/migrate.go`.
- Tests: `internal/core/fixes_test.go`.
- Docs: README, `docs/flows.md`, `docs/guide.md`, `docs/operations.md` (how claiming works).
- No schema change and no public API change. A handler that runs past `RescueAfter` now has its result dropped instead of overwriting the newer attempt.
