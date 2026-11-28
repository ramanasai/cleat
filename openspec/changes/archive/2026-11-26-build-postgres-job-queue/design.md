# Design

## Context

See `proposal.md` for why this change exists. The repo has no module yet. Specs under this change are the contract.

Constraints: Go 1.27.4 (latest stable as of 2026-11-10). PostgreSQL only. Post-quantum primitives must come from the standard library that ships in that release: `crypto/mlkem` (FIPS 203) and `crypto/mldsa` (FIPS 204). AES-256-GCM and HKDF-SHA256 stay in `crypto/cipher` and `crypto/hkdf`.

## Goals / Non-Goals

**Goals:**

- One Go module that inserts and works jobs inside the application process.
- Transactional enqueue with `SELECT … FOR UPDATE SKIP LOCKED`.
- Production rows that are useless to an attacker who later has a cryptographically relevant quantum computer, and that fail closed if tampered.
- Integration tests that run the specs against Postgres.

**Non-Goals:**

- Compatibility with an external job-queue schema or wire protocol. Table names are `cleat_*`.
- Workflows, sequences, batching, durable periodic jobs, global concurrency partitions, a web UI, SQLite, and non-Go clients.
- A network listener. Quantum readiness in this change is at rest and at execution, not a TLS service.

## Decisions

### Go 1.27.4 and module path

`go` directive and `toolchain` are `go1.27.4`. Provisional module path is `github.com/ramanasai/cleat` until a remote exists.

Alternative: float to "latest Go" without a patch pin. Rejected because 1.27.4 is the security patch that matches the ML-DSA package we rely on, and CI must be reproducible.

### Postgres via pgx

Use `github.com/jackc/pgx/v5` and its pool. Callers who already hold a pgx transaction pass it to insert. The library does not open its own transaction around a caller-owned one.

Alternative: `database/sql` only. Rejected for the first client because `SKIP LOCKED` batch fetch is clearer in pgx, and one driver is enough until a second client needs it.

### Own schema, eight states

Tables: `cleat_job`, `cleat_queue`, `cleat_leader` (unlogged), `cleat_migration`. States: `available`, `scheduled`, `running`, `retryable`, `completed`, `cancelled`, `discarded`, `pending`. Pending is unused by fetch and is excluded from retention so a later workflow change can stage jobs.

Fetch index: `(state, queue, priority, scheduled_at, id)` with priority 1 as highest. A scheduler promotes `scheduled` and due `retryable` rows to `available`.

Each migration runs in its own transaction. Applied versions live in `cleat_migration`.

### Leader lease

`cleat_leader` holds one row per schema name (`default`). A client renews `expires_at` on a short interval. Maintenance (rescue, retention, periodic insert) runs only while this client holds the lease. Insert-only clients never elect.

Rescue threshold and lease length are configuration, with defaults of 5 minutes stuck-in-running and a 10 second lease renewed every few seconds. Those defaults are tunable without a spec change.

### Queues

Producers heartbeat `cleat_queue.updated_at`. `paused_at` stops fetch. The pause-all name is `*`. Worker cap is per client per queue and is the only concurrency limit in this change.

### Uniqueness

`unique_key bytea` plus a bitmask of conflicting states. Insert is `ON CONFLICT DO NOTHING` followed by a read of the existing row. Top-level JSON object keys are sorted before the digest; nested key order is preserved. Kind is included unless opted out.

The argument digest is HMAC-SHA256 over the canonical JSON, keyed by a dedicated uniqueness key supplied next to the ML-KEM key. A bare hash is rejected because low-entropy arguments would be guessable. Rotating the uniqueness key changes identity, so it is documented as long-lived. Encryption keys may rotate independently.

### Periodic jobs

Schedules live on the client config. The leader evaluates them from the current time. Cron parsing uses `github.com/robfig/cron/v3` (standard five-field cron). A skipped boundary across election is allowed by spec; callers who need a guarantee combine a period uniqueness bucket with run-on-start.

### Quantum-ready envelope

Two profiles:

- `dev`: plaintext `args jsonb`. Allowed only when the caller sets the profile explicitly.
- `production`: start fails closed without an ML-KEM decapsulation key and an ML-DSA-65 private key.

Production insert, inside the same transaction as the row:

1. Canonicalize args.
2. Compute the HMAC digest if argument uniqueness is on.
3. Generate a 32-byte AES data key. Encapsulate it with ML-KEM-768 by default (`crypto/mlkem` 768). ML-KEM-1024 is selected by config.
4. Derive the AES-256-GCM key with HKDF-SHA256, domain separation label `cleat-job-args-v1`.
5. Seal the canonical args. Store `kem_param`, `kem_key_id`, encapsulation ciphertext, nonce, and ciphertext. Leave plaintext args null.
6. After the job id is assigned, sign with ML-DSA-65 (`crypto/mldsa`, parameter set MLDSA65) over a versioned canonical encoding of id, kind, queue, priority, scheduled time, max attempts, uniqueness digest, and ciphertext. Store `sig_param`, `sig_key_id`, and signature.

Workers verify the signature before decapsulating, then decapsulate and open the AEAD. Failure records an error and does not call the user worker. A wrong-length encapsulation returns an error from `Decapsulate`. A plausible but wrong ciphertext is not distinguished beyond a failed AEAD open, which also fails closed.

AES-256-GCM is the bulk cipher because Grover's algorithm leaves it at a 128-bit search cost. RSA and ECDSA are not used for job wrapping or job signatures. X25519 alone is not used as a job key-exchange.

Keys are identified by a caller-supplied string id so a ring can hold the previous ML-KEM key after rotation. New inserts use the current id. Old rows name their own id.

No third-party post-quantum module. `GODEBUG` flags that disable ML-KEM in TLS do not apply here, because this path calls `crypto/mlkem` directly.

### Completion and shutdown

Success sets `completed` and `finalized_at` in one update. Optional completion callback runs in that same transaction when the caller provides one. Retry writes the error, increments the recorded attempt, and sets `retryable` with `scheduled_at = now + n^4 ± 10%`. Snooze sets the schedule and decrements the attempt counter so the limit does not move. Soft stop waits `SoftStopTimeout` (default 10s), then cancels contexts. Cancellation errors requeue.

### Tests

`testing` plus `github.com/testcontainers/testcontainers-go` with the Postgres image, or a `CLEAT_TEST_DATABASE_URL` override when Docker is unavailable. Each spec scenario that needs a database gets an integration test. Crypto round-trip, tamper, and missing-key tests run without Postgres where they only cover the envelope, and with Postgres for the stored-row scenarios.

## Risks / Trade-offs

- [Poll latency] → Producers poll on a short interval (default 100ms) instead of `LISTEN/NOTIFY`. Correctness does not depend on notify. Idle load is accepted until measured.
- [ML-DSA signatures are about 3.3 KB and ML-KEM-768 ciphertexts about 1 KB] → Stored on every production job. Acceptable next to JSON args. Not used in the dev profile.
- [In-memory cron can skip a tick] → Spec allows it. Durable schedules are a later change. Document the unique-period mitigation.
- [HMAC uniqueness key is long-lived] → Losing it changes duplicate identity. It is not the encryption key, so encryption rotation does not rewrite history.
- [Pending state is unused] → Included so retention rules do not have to change when workflows arrive.
- [pgx coupling] → First release speaks pgx. A `database/sql` adapter is a later change, not a hidden interface layer now.

## Migration Plan

Greenfield. There is no production schema to migrate. Shipping steps when implementation starts:

1. Pin Go 1.27.4 in CI.
2. Apply `cleat` migrations before any worker process starts.
3. Dev profile is the default only for tests. Production binaries must set the production profile.
4. Rollback of a failed first deploy is drop the `cleat_*` tables. No dual-write.

## Open Questions

None that change the specs or the task breakdown. Lease length, poll interval, and rescue threshold have defaults above and stay configuration.
