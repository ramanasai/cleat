// Package cleat is an in-process PostgreSQL job queue built with Go 1.27.4.
//
// Jobs are inserted in the caller's database transaction when one is supplied,
// and workers cannot see them until that transaction commits. The caller owns
// the pool. TLS and SCRAM are selected by that pool's connection string. A
// client can insert work, run it, or both. In-memory periodic schedules are
// inserted only by the leader; a leadership change can skip a cron boundary.
// An available job notifies running workers on commit. The listener holds one
// pool connection.
// A schedule marked Durable
// stores its next run, so the next leader inserts one missed occurrence.
//
// Sequences, concurrency partitions, batches, workflows, checkpoints, and a
// dead-letter queue are part of the same client. Workflow tasks stay pending
// until their dependencies have completed. Tags label a job, and a queue can
// fetch only jobs that share one of its tags. A retry delay replaces the
// default backoff. Hooks observe insert, error, and completion.
//
// ProfileDev stores plaintext arguments and must be selected explicitly.
// ProfileProduction refuses to start without an ML-KEM decapsulation key and an
// ML-DSA-65 signing key. Argument envelopes use ML-KEM-768 by default and can
// use ML-KEM-1024. Bulk encryption is AES-256-GCM. Integrity signatures use
// ML-DSA-65. Both parameter sets and the signature scheme come from the Go
// standard library.
package cleat
