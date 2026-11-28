# Proposal

## Why

In the production profile, the signature covered `scheduled_at`, and retry, snooze, shutdown requeue, rescue, and `Retry` all change that column without signing again. So every production job that did not succeed on its first attempt failed verification on every later one. A verification failure is itself retried, which moves `scheduled_at` again, so the job used up all of its attempts and was discarded with no dead-letter copy. Every production test either succeeded first time or allowed one attempt, and the stress test ran only in the dev profile, so nothing caught it.

## What Changes

- New rows are signed with a version 2 payload: `cleat-job-v2`, then the job id, kind, queue, priority, max attempts, uniqueness digest, and ciphertext, each length-prefixed. The schedule is no longer signed.
- A worker verifies version 2 first and falls back to version 1, so rows signed before the upgrade still open while their `scheduled_at` is unchanged.
- The stress test gains a production mode, `CLEAT_STRESS_PROFILE=production`, and fails on any verification failure.
- **BREAKING:** a version 1 row that was already rescheduled before the upgrade still cannot be verified and has to be inserted again.

## Capabilities

### New Capabilities

- None.

### Modified Capabilities

- `quantum-job-protection`: the signature covers only fields that never change after insert.

## Impact

- Code: `internal/core/insert.go` (`signingPayload`, `signingPayloadV1`), `internal/core/run.go` (`materialize`).
- Tests: `protect_test.go`, `signature_test.go`, `stress_test.go`.
- Docs: `docs/protection.md`, AGENTS.md.
