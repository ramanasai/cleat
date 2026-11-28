# Proposal

## Why

The last items from the code review are smaller, but each one gives a wrong answer or lets state build up:

- A concurrency rule set only in one client's config was ignored by every other client.
- `Retry` on a workflow task ran it again without restoring its workflow.
- `Wait` reported "not found" for an ephemeral job that had completed.
- The leader lease trusted each machine's clock.
- Workflow and signal rows were never deleted.
- Sequence keys merged `"1"` with `1`, and a missing field with `null`.

## What Changes

- A client stores its `QueueConfig.Concurrency` rule on the queue when it starts or first inserts. Inserts read the stored rule for partition fields. `SetConcurrency` outranks config. Migration 8 records which one set the rule.
- `Retry` refuses a workflow task. `Wait` reports `completed` for an ephemeral job it saw that was then deleted.
- The lease is timed by the database clock. A leader stops acting once `LeaseFor` passes without a renewal.
- Retention deletes a finalized workflow and its signals once its tasks are gone and it is older than `CompletedRetention`. `Signal` to a missing workflow returns an error.
- A sequence key hashes the exact JSON value of each path, with nested object keys sorted. **BREAKING** for open sequences across an upgrade: a job inserted after the upgrade does not wait for an open job inserted before it.

## Capabilities

### New Capabilities

- None.

### Modified Capabilities

- `queue-control`: config rules bind every client.
- `job-execution`: Retry and Wait behavior.
- `cluster-maintenance`: lease clock and step-down, and workflow retention.
- `orchestration`: sequence key values, and signals to missing workflows.

## Impact

- Code: `concurrency.go`, `insert.go`, `client.go`, `query.go`, `maintenance.go`, `periodic.go`, `workflow.go`, `sequence.go`, `internal/schema/008_rule_source.sql`.
- Tests: `concurrency_test.go`, `lifecycle_test.go`, `workflow_test.go`, `workflow_signal_test.go`, `maintain_test.go`, `retention_test.go`, `sequence_test.go`.
- Each insert may read `cleat_queue` once a second per queue.
