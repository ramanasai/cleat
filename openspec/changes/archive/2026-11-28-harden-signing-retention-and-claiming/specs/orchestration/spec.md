# Spec Delta

## MODIFIED Requirements

### Requirement: Dead-letter copy
When a dead-letter queue is configured, discarding a job SHALL insert a copy on that queue with one attempt. The copy MUST commit in the same transaction as the discard, so a discard is never stored without its copy. The copy MUST record the original id and MUST NOT itself be copied when discarded. A job discarded because its signature or envelope failed verification MUST NOT be copied.

#### Scenario: Discarded job is copied
- **WHEN** a job is discarded and a dead-letter queue is configured
- **THEN** a new job exists on that queue and names the discarded job

#### Scenario: Verification failure is not copied
- **WHEN** a job is discarded because verification failed and a dead-letter queue is configured
- **THEN** no copy is inserted

#### Scenario: Copy fails
- **WHEN** writing the dead-letter copy fails
- **THEN** the discard does not commit either
