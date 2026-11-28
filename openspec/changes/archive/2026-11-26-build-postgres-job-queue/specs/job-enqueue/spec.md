# Spec Delta

## Purpose

Puts a job into PostgreSQL so it becomes visible to workers only when the caller's transaction commits.

## ADDED Requirements

### Requirement: Transactional enqueue
The system SHALL insert a job on the database transaction the caller supplies. Workers MUST NOT observe that job until the transaction commits. A rollback MUST remove the job with the caller's other changes.

#### Scenario: Commit publishes the job
- **WHEN** a caller inserts a job inside a transaction and commits
- **THEN** a worker can fetch that job

#### Scenario: Rollback drops the job
- **WHEN** a caller inserts a job inside a transaction and rolls it back
- **THEN** no worker can fetch that job and the job is not stored

### Requirement: Standalone insert
The system SHALL insert a job when the caller does not supply a transaction, and that job SHALL be visible once the insert completes.

#### Scenario: Insert without a caller transaction
- **WHEN** a caller inserts a job without a transaction
- **THEN** the job is stored and becomes eligible according to its schedule

### Requirement: Insert-only client
A client configured only to insert SHALL enqueue jobs and MUST NOT fetch or execute them.

#### Scenario: Insert-only client does not work jobs
- **WHEN** an insert-only client enqueues a job
- **THEN** that client leaves the job unworked
