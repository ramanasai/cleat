# Proposal

## Why

A test session of about 35 minutes covered:

- the race detector;
- 23 million fuzz inputs;
- a multi-client stress run with every feature mixed;
- edge-case API tests.

It found five problems:

1. Canonical JSON accepted input that is not JSON, such as a vertical tab before a value, because it trimmed with `bytes.TrimSpace`.
2. Duplicate keys were silently merged, and invalid UTF-8 was accepted. Either lets two different argument sets share a canonical form.
3. `Hold` without a `BatchID` left a job pending forever.
4. A `Start` whose context was cancelled left the client marked running, so the next `Start` did nothing.
5. A backlog drained at one batch per poll tick: 1000 instant jobs took more than 20 seconds with a one-second poll.
8. A claim that Postgres committed could be lost during `Stop`. Cancelling the client's context interrupted the claim, so the client saw an error while the rows stayed `running`. Rescue later discarded them as abandoned when only one attempt was allowed. The second 15-minute stress run hit this once, and a churn test lost 16–40 jobs per run.
7. In a 15-minute stress run, claims reached 10 seconds. The sequence check scanned the primary key backwards through all finished history, and every claim stepped over each blocked sequence row.
6. Every claim spent about 340ms in JIT compilation, because the planner overestimates the claim query's cost. On a large table the queue fell to a few hundred jobs a minute, and a five-minute stress run never drained.

## What Changes

- **BREAKING:** canonical JSON trims only JSON whitespace and rejects duplicate keys (compared after unescaping) and invalid UTF-8.
- **BREAKING:** `Hold` requires a `BatchID`.
- `Start` finishes stopping a run whose context was cancelled, then starts a new one.
- When a fetch fills every free worker, each finished job triggers the next fetch.
- Claims run in a transaction with `SET LOCAL jit = off`.
- A claim runs on a context detached from `Stop`'s cancellation, with a 10-second timeout.
- A sequenced job inserted behind an open job of its key is stored `pending`. Finishing the job ahead releases it in the same transaction, and the leader sweeps for missed releases. Migration 9 indexes open sequence rows and pending batch members. The sequence check compares `(sequence_key, id)` so it uses that index.
- New checks:
  - fuzz targets for canonical JSON, the signed field encoding, and sequence keys;
  - an opt-in stress test (`CLEAT_STRESS=1`);
  - edge-case tests;
  - production rotation under load.
- The guide notes that priority does not reorder a sequence.

## Capabilities

### New Capabilities

- None.

### Modified Capabilities

- `job-enqueue`: argument encoding rules.
- `orchestration`: a held job needs a batch.
- `queue-control`: refetch after a full batch.
- `job-execution`: restarting after a cancelled start.

## Impact

- Code: `internal/canon/canon.go`, `insert.go`, `client.go`, `control.go`, `claim.go`, `sequence.go`, `harness_test.go`.
- The plain claim now uses a transaction (BEGIN, SET, claim, COMMIT) instead of one autocommit statement.
- Tests:
  - `canon_test.go`, `validation_test.go`, `stress_test.go`;
  - additions to `behavior_test.go`, `unique_test.go`, `lifecycle_test.go`, `protect_test.go`, `signature_test.go`, `sequence_test.go`.
- A caller that sent duplicate keys or non-UTF-8 arguments, or used `Hold` alone, now gets an error at insert.
