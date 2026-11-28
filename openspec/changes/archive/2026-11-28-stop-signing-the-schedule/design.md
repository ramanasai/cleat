# Design

## Drop the schedule, do not re-sign

The other option was to sign again whenever `scheduled_at` moves. Retry, snooze, requeue, and rescue run on workers and on the leader, so every one of them would need the signing key. A stolen worker could then sign any schedule it liked, and every reschedule would cost an ML-DSA signature. The schedule decides when a job runs, not which handler runs or with what arguments. That puts it with `state`, `attempt`, and the workflow columns, which the signature already left out for the same reason.

## Version 2 encoding

`cleat-job-v2` is followed by seven fields. Each is a uvarint length and then the bytes: decimal id, kind, queue, decimal priority, decimal max attempts, digest, and ciphertext. With length prefixes, a field boundary cannot be moved even if a field contained a newline. The control-character rule stays, because version 1 rows are still accepted.

## Version 1 rows

`materialize` verifies the version 2 payload first. If that fails, it builds the version 1 payload from the row, including its current `scheduled_at`, and verifies that. A version 1 row opens only while its schedule is unchanged, which is exactly the set of rows the old code could still open. Nothing in the database marks which version signed a row, and verifying twice costs one extra ML-DSA check only on rows that fail version 2.

The ML-DSA context string stays `cleat-job-v1`. The payload prefix carries the version.
