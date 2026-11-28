# job-enqueue Specification

## Purpose

Puts a job into PostgreSQL so it becomes visible to workers only when the caller's transaction commits.

## Requirements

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

### Requirement: Job tags
The system SHALL store up to 16 tags on a job. Each tag MUST be 1 to 127 characters, and the tags on one job MUST be unique. The stored tags MUST be visible to the handler that runs the job.

#### Scenario: Tags are stored
- **WHEN** a caller inserts a job with tags
- **THEN** the handler receives those tags

### Requirement: Insert-only client
A client configured only to insert SHALL enqueue jobs and MUST NOT fetch or execute them.

#### Scenario: Insert-only client does not work jobs
- **WHEN** an insert-only client enqueues a job
- **THEN** that client leaves the job unworked

### Requirement: Argument encoding
Job arguments MUST be valid JSON encoded as UTF-8. Empty arguments SHALL be stored as an empty object. Only JSON whitespace MAY surround the value. An object MUST NOT repeat a key, where keys are compared after unescaping. An insert that breaks these rules MUST be rejected.

#### Scenario: Repeated key is rejected
- **WHEN** a caller inserts arguments whose object repeats a key
- **THEN** the insert fails and no row is stored

#### Scenario: Non-JSON whitespace is rejected
- **WHEN** a caller inserts arguments preceded by a vertical tab or a non-breaking space
- **THEN** the insert fails
