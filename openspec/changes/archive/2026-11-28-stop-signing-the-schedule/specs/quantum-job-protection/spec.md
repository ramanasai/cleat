# Spec Delta

## MODIFIED Requirements

### Requirement: Integrity signature
In production the system SHALL sign the job identity and ciphertext with ML-DSA-65. The signed fields MUST be ones that never change after insert: the job id, kind, queue, priority, max attempts, uniqueness digest, and ciphertext. The signature MUST NOT cover the schedule, state, or attempt, which change while a job is retried, snoozed, requeued, or rescued. A worker MUST NOT execute a job whose signature fails verification. A job kind or queue name MUST NOT contain a control character, so the signed fields cannot be split differently. A worker MUST NOT execute a stored row whose kind or queue contains one.

#### Scenario: Tampered ciphertext is rejected
- **WHEN** the stored ciphertext or signature is altered after insert
- **THEN** the worker does not run the job and records a verification failure

#### Scenario: Shifted field boundary is rejected
- **WHEN** a stored row's kind and queue were rewritten so that a newline moved from one to the other
- **THEN** the worker does not open the job, even though the signed bytes are unchanged

#### Scenario: Rescheduled job still verifies
- **WHEN** a production job is retried after an error, snoozed, rescued, or retried with Retry
- **THEN** the later attempt verifies and runs

#### Scenario: Row signed before the upgrade
- **WHEN** a row signed with the earlier payload, which covered the schedule, has not been rescheduled
- **THEN** the worker verifies and runs it
