# Tasks

## 1. Toolchain

- [x] 1.1 Add `go.mod` with module path `github.com/ramanasai/cleat`, `go 1.27.4`, and `toolchain go1.27.4`. Verify `go version` reports 1.27.4 and `go env GOVERSION` matches.
- [x] 1.2 Add `github.com/jackc/pgx/v5`, `github.com/robfig/cron/v3`, and the testcontainers Postgres module as the only runtime or test dependencies. Verify `go mod tidy` and that `go.sum` contains no post-quantum module other than the standard library.

## 2. Schema

- [x] 2.1 Add versioned SQL migrations for `cleat_job`, `cleat_queue`, `cleat_leader`, and `cleat_migration`, including the eight job states, fetch index, and a check that terminal states are exactly the ones with `finalized_at`. Verify a migration test applies them twice on Postgres without error.
- [x] 2.2 Add columns for the production envelope and signature (`kem_param`, `kem_key_id`, encapsulation ciphertext, nonce, ciphertext, `sig_param`, `sig_key_id`, signature, uniqueness digest) and a check that dev rows have plaintext args while production rows do not. Verify the migration test inserts one of each and rejects a row with both plaintext and ciphertext.

## 3. Enqueue

- [x] 3.1 Implement insert on a caller pgx transaction and insert without one, including schedule, priority, queue, and max attempts. Verify the job-enqueue integration tests for commit visibility, rollback, and standalone insert pass.
- [x] 3.2 Implement an insert-only client that does not start producers. Verify a test enqueues a due job and that client never moves it to running.

## 4. Execution

- [x] 4.1 Implement `SKIP LOCKED` fetch in priority, schedule, then id order, and completion that sets `finalized_at`. Verify tests for future-dated jobs, priority order, and successful completion pass.
- [x] 4.2 Implement quartic backoff with ten percent jitter, default 25 attempts, error retention, and discard on the final attempt. Verify retry and discard tests, including a fixed random source so the delay is asserted within the jitter band.
- [x] 4.3 Implement snooze that does not consume an attempt, cancel, and soft-stop requeue when the worker returns cancellation. Verify those three integration tests pass.

## 5. Queue control

- [x] 5.1 Implement named queues, the `default` queue, and per-queue worker caps. Verify a client configured for `default` ignores another queue, and a cap of 1 does not fetch a second job while the first runs.
- [x] 5.2 Implement pause, resume, and pause-all via `*`, with queue heartbeats. Verify a paused queue is not fetched and a resumed queue is.

## 6. Unique jobs

- [x] 6.1 Implement the uniqueness key, default and custom state bitmasks, period buckets, and `ON CONFLICT` returning the existing job. Verify same-args conflict, different-args allow, period bucket, completed-still-conflicts, and discarded-does-not-conflict tests pass.
- [x] 6.2 Implement discard when a retry collides because `retryable` was removed from the conflict set. Verify that integration test passes.
- [x] 6.3 Document canonical JSON rules (sorted top-level keys, preserved nested order) in the package comment for insert options. Verify the uniqueness tests use two encodings that differ only by top-level key order and still conflict.

## 7. Maintenance and periodic jobs

- [x] 7.1 Implement the leader lease and single-maintainer rule. Verify a test with two clients shows only the lease holder running maintenance, and an expired lease can be acquired.
- [x] 7.2 Implement rescue of jobs stuck in `running` and retention deletes with a 24 hour completed default, separate cancelled and discarded horizons, and no delete of `pending`. Verify rescue and retention tests pass.
- [x] 7.3 Implement interval, five-field cron, and run-on-start schedules executed only by the leader. Verify non-leader and insert-only clients do not insert, and the leader inserts on interval and on start.

## 8. Quantum-ready protection

- [x] 8.1 Implement the dev and production profiles. Production start requires ML-KEM-768 and ML-DSA-65 keys from `crypto/mlkem` and `crypto/mldsa` and fails closed when either is missing. Verify the missing-key test and a dev-profile plaintext insert test pass.
- [x] 8.2 Implement ML-KEM encapsulation, HKDF-SHA256, and AES-256-GCM sealing on insert, plus ML-DSA-65 over the versioned job encoding. Verify a Postgres row contains no plaintext args and a worker with the key recovers them.
- [x] 8.3 Reject tampered ciphertext or signatures before the user worker runs, and fail closed when decapsulation or AEAD open fails. Verify those tests do not call the worker and do record an error.
- [x] 8.4 Support ML-KEM-1024 as a configured parameter set and a key id ring so old rows still open after the current key changes. Verify a rotation test decrypts the old job and seals a new job with the new id.
- [x] 8.5 Compute argument uniqueness as HMAC-SHA256 before encryption. Verify two production jobs with the same canonical args conflict, and a test shows the stored digest is not the plaintext.

## 9. Integration

- [x] 9.1 Add a Postgres test harness using `CLEAT_TEST_DATABASE_URL` when set and testcontainers otherwise. Verify `go test ./...` passes against that database.
- [x] 9.2 Add a short package doc stating Go 1.27.4, the dev versus production profiles, and that in-memory cron may skip a boundary. Verify `go test` still passes and the doc names ML-KEM-768, ML-KEM-1024, and ML-DSA-65.

## Workflow follow-up

- Archive this change with OpenSpec after the tasks above are checked and reviewed.
- Promote the delta specs into `openspec/specs/` only through that archive.
