# Proposal

## Why

The same review left six problems after the first fix. A database writer could move a newline between `kind` and `queue` and keep a valid signature. Retention deleted parents that open workflows still needed. A crash could leave a discarded job with no dead-letter copy. One busy tenant could block every other tenant on a partitioned queue. The listener never reconnected. Claiming and retention had no index that fit their queries.

## What Changes

- `kind` and `queue` reject control characters at insert, and a worker refuses to open a row that has one. The protection doc lists every column outside the signature.
- Retention keeps the tasks of a workflow that is still open, and deletes in batches of 5000.
- A discard, its dead-letter copy, and its workflow reconcile commit in one transaction, from a worker and from rescue. A rescue error no longer stops the rest of the pass. The copy notifies `cleat_wake`.
- A claim on a partitioned limit looks past rows in full partitions, up to 8 rounds.
- The listener reconnects with backoff, fetches once after it reconnects, and unsubscribes (or closes) its connection before returning it to the pool.
- Migration 7 adds `cleat_job_due` for claiming and `cleat_job_finalized` for retention.

## Capabilities

### New Capabilities

- None.

### Modified Capabilities

- `quantum-job-protection`: the signed fields cannot be shifted between `kind` and `queue`.
- `cluster-maintenance`: retention keeps open workflows' tasks.
- `orchestration`: the dead-letter copy commits with the discard.
- `queue-control`: a full partition does not starve the others.
- `job-execution`: the listener reconnects.

## Impact

- Code: `insert.go`, `run.go`, `maintenance.go`, `deadletter.go`, `claim.go`, `concurrency.go`, `wake.go`, `internal/schema/007_hot_path_indexes.sql`.
- Tests: `signature_test.go`, `retention_test.go`, `deadletter_test.go`, `partition_test.go`, `index_test.go`, `listen_test.go`.
- **BREAKING** for anyone using a `kind` or queue name with a control character. Such inserts now fail, and such stored production rows no longer open.
- Migration 7 builds two indexes without `CONCURRENTLY`, which locks writes to `cleat_job` while they build.
