# unique-jobs Specification

## Purpose

Stops a second job from being stored when an existing job already matches the caller's uniqueness rule.

## Requirements

### Requirement: Uniqueness key
The system SHALL include job kind in the uniqueness key unless the caller excludes it. Argument identity, schedule-period bucket, and queue name SHALL be included only when the caller selects them. With no uniqueness options the system MUST NOT reject duplicates.

#### Scenario: Same arguments conflict
- **WHEN** argument uniqueness is set and a second job of the same kind repeats the canonical arguments while the first job still conflicts
- **THEN** the insert creates no new job and returns the existing job

#### Scenario: Different arguments are allowed
- **WHEN** argument uniqueness is set and the canonical arguments differ
- **THEN** both jobs are stored

#### Scenario: Period bucket
- **WHEN** a uniqueness period is set and a second insert falls in the same time bucket
- **THEN** the second insert does not create a new job

### Requirement: Conflicting states
The default conflict set MUST be available, completed, pending, running, retryable, and scheduled, and MUST exclude cancelled and discarded. A custom set MUST include pending, scheduled, available, and running.

#### Scenario: Completed job still conflicts
- **WHEN** a matching job is completed and the default conflict set is in use
- **THEN** a second insert is rejected while that completed job remains stored

#### Scenario: Discarded job does not conflict
- **WHEN** the only matching job is discarded and the default conflict set is in use
- **THEN** a new insert is stored

### Requirement: Retry conflict discard
If the caller removes retryable from the conflict set and a retry would collide with an existing job, the system SHALL discard the job that is being retried.

#### Scenario: Retry hits a duplicate
- **WHEN** a failed job moves to retry and another job already holds its uniqueness key
- **THEN** the retrying job is discarded
