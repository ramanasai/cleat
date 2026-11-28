# Spec Delta

## Purpose

Runs a stored job to completion, retry, discard, snooze, or cancel without losing work on shutdown.

## ADDED Requirements

### Requirement: Eligible fetch
The system SHALL fetch only due jobs that are available on a queue the client works. Order MUST be priority from 1 (highest) through 4 (lowest), then scheduled time, then insertion order.

#### Scenario: Higher priority runs first
- **WHEN** two due jobs are available on the same queue and one has a higher priority
- **THEN** the higher-priority job is fetched first

#### Scenario: Future job is not fetched
- **WHEN** a job's scheduled time is in the future
- **THEN** workers do not fetch it until that time has passed

### Requirement: Successful completion
The system SHALL mark a job completed only after the worker reports success, and SHALL record when it reached that terminal state.

#### Scenario: Worker succeeds
- **WHEN** a worker finishes a job without error
- **THEN** the job is completed and is not fetched again

### Requirement: Retry then discard
The system SHALL retry a failed job until its attempt limit, waiting attempts-to-the-fourth seconds plus or minus ten percent. The default limit MUST be 25 attempts including the first run. The system SHALL discard the job when the limit is exhausted and SHALL keep each error.

#### Scenario: Error schedules a retry
- **WHEN** a job fails and attempts remain
- **THEN** the job is scheduled after the backoff delay and the error is retained

#### Scenario: Exhausted job is discarded
- **WHEN** a job fails on its final allowed attempt
- **THEN** the job is discarded and is not fetched again

### Requirement: Snooze
The system SHALL let a worker run the same job later without counting that attempt as a failure and without consuming an attempt.

#### Scenario: Snooze preserves attempts
- **WHEN** a worker snoozes a job for a duration
- **THEN** the job becomes eligible after that duration and its remaining attempts are unchanged

### Requirement: Cancel
The system SHALL cancel a job that is not yet in a terminal state. A cancelled job MUST NOT be fetched or retried.

#### Scenario: Cancelled job stays stopped
- **WHEN** a caller cancels a job that is not completed, discarded, or already cancelled
- **THEN** the job is cancelled and workers do not run it

### Requirement: Shutdown requeue
On shutdown the system SHALL stop fetching, wait the configured grace period, then cancel remaining work contexts. A job whose worker stops because of that cancellation MUST become eligible again and MUST NOT be completed.

#### Scenario: Cancelled in-flight job is retried
- **WHEN** shutdown cancels a running worker and the worker returns a cancellation error
- **THEN** the job is eligible to run again
