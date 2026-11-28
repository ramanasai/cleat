# Proposal

## Why

Applications that already use PostgreSQL need durable background work that commits in the same transaction as the business write, without a separate broker. Job arguments also need to stay confidential against harvest-now-decrypt-later attacks, using the post-quantum primitives in Go 1.27.

## What Changes

- Add an in-process Go job queue library on PostgreSQL: transactional enqueue, prioritized multi-queue execution, retries, snooze, uniqueness, pause and resume, leader maintenance, and in-memory periodic jobs.
- Add a quantum-ready production profile: job arguments encrypted with ML-KEM key encapsulation (FIPS 203) and AES-256-GCM, and job integrity signed with ML-DSA (FIPS 204), with algorithm identifiers so parameters can move up without a schema break.
- Pin the module to Go 1.27.4. Post-quantum operations use the Go standard library only.
- Explicit dev profile may store plaintext arguments. Production refuses to start without the post-quantum wrapping and signing keys.
- Schema and client API are owned by this module. Table names are `cleat_*`.

## Capabilities

### New Capabilities

- `job-enqueue`: Insert a job in its own statement or inside the caller's transaction, invisible to workers until commit.
- `job-execution`: Fetch, run, complete, retry, discard, snooze, and cancel jobs.
- `queue-control`: Named queues, priority, per-queue worker limits, and pause and resume.
- `unique-jobs`: Reject a duplicate insert for a chosen uniqueness key and state set.
- `periodic-jobs`: Leader-inserted jobs on an interval or cron schedule held in process memory.
- `cluster-maintenance`: Leader lease, rescue of abandoned running jobs, and retention deletes.
- `quantum-job-protection`: Post-quantum encryption, integrity signatures, key identity, and the production versus dev profile.

### Modified Capabilities

- None. There is no existing spec inventory.

## Impact

- New Go module, migration SQL, and a PostgreSQL integration test database. No Redis or other broker.
- Callers pass an open transaction when the job must commit with their own writes.
- Production deployments must supply ML-KEM-768 and ML-DSA-65 private keys and must not rely on RSA or elliptic-curve-only wrapping for job data.
- Workflows, sequences, batching, durable cron, a web UI, global concurrency partitions, SQLite, and non-Go clients are later changes.
