# Production protection

The production profile is the zero value of `Config.Profile`. `New` and `Start` refuse it unless the config has a current ML-KEM decapsulation key and an ML-DSA-65 signer. A client that cannot start also cannot insert. `ProfileDev` stores plaintext jsonb and must be set explicitly.

```go
kem, err := cleat.NewKEMKey768("kem-1")
if err != nil {
    return err
}
signer, err := cleat.NewSigner("sig-1")
if err != nil {
    return err
}

client, err := cleat.New(pool, cleat.Config{
    Workers:    workers,
    KEMKeys:    []*cleat.KEMKey{kem},
    CurrentKEM: kem.ID,
    Signer:     signer,
})
```

`NewKEMKey1024` selects ML-KEM-1024 (FIPS 203) instead of the default ML-KEM-768. `NewSigner` always uses ML-DSA-65 (FIPS 204). Parameter sets come from `crypto/mlkem` and `crypto/mldsa`. Job wrapping does not use RSA or an elliptic-curve algorithm.

## Keys across processes

`NewKEMKey768`, `NewKEMKey1024`, and `NewSigner` generate a new key each call. `Bytes` returns the private seed. An ML-KEM seed is 64 bytes, `d || z`, for both parameter sets. An ML-DSA-65 seed is 32 bytes. Store that seed as a secret. `LoadKEMKey` and `LoadSigner` rebuild the same key in another process. A process that does not have the seed cannot open or verify the jobs that name that key.

Pass every key that should still open old rows in `KEMKeys`. `CurrentKEM` is the id used for new inserts. Pass every signer that should still verify old rows in `Signers`. `Signer` is the current signer when `CurrentSigner` is empty. `SetCurrentSigner` changes which key signs later inserts. A row whose `sig_key_id` is missing from the ring fails verification.

## What is stored

A production insert, in the same transaction as the row:

1. Canonicalize the JSON arguments.
2. If argument uniqueness is on, compute the HMAC-SHA256 digest.
3. Encapsulate a fresh shared secret to the current ML-KEM key.
4. Derive a 32-byte AES-256-GCM key with HKDF-SHA256, info `cleat-job-args-v1`.
5. Seal the canonical arguments. The row stores `kem_param`, `kem_key_id`, the encapsulation ciphertext, the nonce, and the ciphertext. `args` is null.
6. After the job id exists, sign the version 2 payload with ML-DSA-65 under the context string `cleat-job-v1`, then store `sig_param`, `sig_key_id`, and the signature.

The version 2 payload starts with `cleat-job-v2`, followed by the job id, kind, queue, priority, max attempts, uniqueness digest, and ciphertext. Each field is length-prefixed, so no boundary between fields can move. It covers only fields that never change after insert.

Version 1, used before this release, also covered the scheduled time and joined its fields with newlines. Retry, snooze, shutdown requeue, rescue, and `Retry` all move `scheduled_at`, so under version 1 every production job that did not succeed on its first attempt failed verification on every later one. A worker still accepts a version 1 signature, so rows signed before the upgrade open while their `scheduled_at` is unchanged. A version 1 row that was already rescheduled cannot be verified; insert it again.

`kind` and `queue` may not contain a newline or any other control character. Insert rejects them, and a worker refuses to open a row that has one, which keeps a version 1 row from having a newline moved from `kind` into `queue`.

Every other column is outside the signature, and a change to it is not a verification failure:

- State, attempt, `scheduled_at`, `attempted_at`, `attempted_by`, `errors`, `job_output`, `checkpoint`, and the uniqueness columns, which change while the job runs.
- The nonce and the ML-KEM columns (`kem_param`, `kem_key_id`, the encapsulation ciphertext). Changing them cannot produce chosen plaintext, because the signed ciphertext would have to open under a different key. It only makes the job fail to open.
- Workflow and routing columns: `workflow_id`, `task_name`, `depends_on`, `after_failed`, `wait_signal`, `timeout_ns`, `deadline_at`, `sequence_key`, `batch_id`, `tags`, `dead_letter_of`, and `partition_args`. `partition_args` is a readable copy of the argument fields named in `ByArgs`.

So the signature stops a database writer from changing which handler runs or what arguments it receives. It does not stop them from changing when a job runs, its place in a workflow, or which concurrency partition it counts against.

The database check `cleat_job_args_profile` allows either a plaintext row or a complete sealed row, not a mix.

## What a worker does

The worker verifies the ML-DSA-65 signature before it decapsulates. The configured signer id must equal `sig_key_id`, and `sig_param` must be ML-DSA-65. The KEM key named by `kem_key_id` must be in the ring, and its parameter set must match the row. Then it decapsulates and opens the AES-256-GCM payload.

Any failure is stored on the job and the handler is not called. The recorded error starts with `verification failed`. A short encapsulation ciphertext fails in decapsulation. A wrong ciphertext of a legal length fails when the AEAD tag does not match. Both leave the job unworked. The failure follows the normal retry and discard rules.

## Rotation

`SetCurrentKEM` changes which ring member seals inserts made after the call. Rows already stored keep their `kem_key_id` and still open with that member. Leave the previous key in `KEMKeys` until those rows are gone.

```go
next, err := cleat.NewKEMKey1024("kem-2")
if err != nil {
    return err
}
// Include next in KEMKeys at New, then:
if err := client.SetCurrentKEM(next.ID); err != nil {
    return err
}
```

Keep every signer that signed a row you still need to run in `Signers`. `SetCurrentSigner` does not remove the previous signer from the ring. A client built with only the new signer fails verification of rows signed by the previous one.

The uniqueness key is not an encryption key. Rotating ML-KEM does not change duplicate identity. Rotating `UniquenessKey` does.

## What stays readable

The envelope covers job arguments. These values are stored in the clear in production as well as in dev:

| Value | Where |
| --- | --- |
| Handler result | `cleat_job.job_output` |
| Checkpoint bytes | `cleat_job.checkpoint` |
| Signal payload | `cleat_signal.payload` |
| Durable schedule arguments | `cleat_periodic_schedule.args` |
| Concurrency partition | `cleat_job.partition_args` |

`sequence_key` is an HMAC-SHA256 of the sequence fields, keyed by `UniquenessKey`. The uniqueness digest is HMAC-SHA256. Neither is an ML-DSA signature.

A discarded job copied to `DeadLetterQueue` is a new row. Production copies are encapsulated and signed again under the current keys, because the signature includes the new id. The original row is unchanged. A job discarded because verification failed is not copied. That avoids signing a fresh row over an envelope this client could not verify.
