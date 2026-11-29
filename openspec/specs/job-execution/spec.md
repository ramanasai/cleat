# job-execution Specification

## Purpose

Runs a stored job to completion, retry, discard, snooze, or cancel without losing work on shutdown.

## Requirements

### Requirement: Eligible fetch
The system SHALL fetch only due jobs in `available`, `scheduled`, or `retryable` on a queue the client works. It MUST NOT fetch `pending` jobs. It MUST NOT fetch a job whose sequence has an earlier non-terminal sibling, or a batch that still has a `pending` member. Order MUST be priority from 1 (highest) through 4 (lowest), then scheduled time, then insertion order.

#### Scenario: Higher priority runs first
- **WHEN** two due jobs are available on the same queue and one has a higher priority
- **THEN** the higher-priority job is fetched first

#### Scenario: Future job is not fetched
- **WHEN** a job's scheduled time is in the future
- **THEN** workers do not fetch it until that time has passed

#### Scenario: Tag filter
- **WHEN** a queue is configured with tags
- **THEN** that client fetches only jobs on that queue that share at least one of those tags

#### Scenario: Empty tag filter
- **WHEN** a queue is configured with no tags
- **THEN** that client fetches tagged and untagged jobs on that queue

### Requirement: Successful completion
The system SHALL mark a job completed only after the worker reports success, and SHALL record when it reached that terminal state. A worker's completion, failure, snooze, requeue, and checkpoint writes SHALL apply only while the job is still `running` under the attempt that worker claimed. A worker that no longer holds the job MUST NOT change it and MUST NOT run its complete callback. When the complete callback fails, the system SHALL record one failed attempt and MUST NOT commit the completion.

#### Scenario: Worker succeeds
- **WHEN** a worker finishes a job without error
- **THEN** the job is completed and is not fetched again

#### Scenario: Rescued worker finishes late
- **WHEN** a job was rescued and claimed again, and the earlier worker then reports success or failure
- **THEN** the job keeps the newer attempt's state and the earlier worker's complete callback does not run

#### Scenario: Complete callback fails
- **WHEN** a worker succeeds and its complete callback returns an error
- **THEN** the job records one failed attempt, is not completed, and the callback is not run again for that attempt

### Requirement: Retry then discard
The system SHALL retry a failed job until its attempt limit. The default wait is attempts-to-the-fourth seconds plus or minus ten percent. A configured retry delay replaces that wait. The default limit MUST be 25 attempts including the first run. The system SHALL discard the job when the limit is exhausted and SHALL keep each error.

#### Scenario: Error schedules a retry
- **WHEN** a job fails and attempts remain
- **THEN** the job is scheduled after the backoff delay and the error is retained

#### Scenario: Exhausted job is discarded
- **WHEN** a job fails on its final allowed attempt
- **THEN** the job is discarded and is not fetched again

#### Scenario: Custom retry delay
- **WHEN** the client has a retry delay and a job fails with attempts remaining
- **THEN** the job is scheduled after the duration that delay returns for the failed attempt and error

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

### Requirement: Wake on commit
A transaction that stores a due job as `available` SHALL notify listening workers on commit. A worker that is already listening MUST be able to fetch that job without waiting for the poll interval. A job scheduled in the future MUST still wait for the poll. A working client SHALL hold the listen connection until it stops, and SHALL reconnect when that connection fails. A connection returned to the pool MUST NOT still be subscribed.

#### Scenario: Listening worker fetches before the poll
- **WHEN** a job is committed as available and another client is already listening
- **THEN** that client can fetch the job before its poll interval elapses

#### Scenario: Listener connection drops
- **WHEN** the server ends the listen connection while the client is running
- **THEN** the client listens again on a new connection and still wakes on the next commit

### Requirement: Read and retry
The system SHALL load one job by id and list jobs filtered by queue, state, kind, and tags. A job with no recorded errors SHALL report no errors rather than an empty list. Retry SHALL move a discarded job to `available`, clear its attempt count, and keep its error history. Retry MUST reject a workflow task. Wait SHALL block until the job is completed, cancelled, or discarded. When Wait has seen an ephemeral job outside a workflow and that row is then deleted, Wait SHALL report it completed.

#### Scenario: Discarded job runs again
- **WHEN** a caller retries a discarded job
- **THEN** the job is available with an attempt count of zero

#### Scenario: Workflow task is not retried
- **WHEN** a caller retries a discarded workflow task
- **THEN** the call fails and the task stays discarded

#### Scenario: Waiting on an ephemeral job
- **WHEN** a caller waits on an ephemeral job and the job completes and is deleted
- **THEN** Wait returns completed

#### Scenario: Job without errors
- **WHEN** a caller loads a job that has never failed
- **THEN** its errors are empty, not an empty JSON array

### Requirement: Queue counts
The system SHALL count jobs by queue and state, and SHALL report whether each queue is paused. A queue named only on `cleat_queue` SHALL appear with zero jobs. A queue that has jobs and no queue row SHALL appear. An empty filter SHALL return every such queue, ordered by name. A queue filter SHALL return that queue only.

#### Scenario: Empty queue is listed
- **WHEN** a queue row exists and no job uses that queue
- **THEN** the count for that queue is zero in every state

#### Scenario: Filter one queue
- **WHEN** the caller counts one queue
- **THEN** other queues are omitted

#### Scenario: Paused queue is reported
- **WHEN** a queue is paused
- **THEN** its count says it is paused, and says so no longer after it is resumed

### Requirement: Activity hooks
The system SHALL invoke a configured insert hook after a job row is written, an error hook after a handler failure is stored, and a completion hook after a successful completion commits. A panic in a hook MUST NOT change the job's stored outcome.

#### Scenario: Completion hook panics
- **WHEN** a job succeeds and the completion hook panics
- **THEN** the job stays completed

### Requirement: Restart after a cancelled start
When the context given to Start is cancelled, the client SHALL stop fetching. A later Start SHALL finish stopping that run and then fetch again.

#### Scenario: Stop during a claim
- **WHEN** a client is stopped while a claim is in progress
- **THEN** every job that claim took is run or returned, and none is left running without a worker

#### Scenario: Start again after the context ends
- **WHEN** the context given to Start was cancelled and the caller calls Start again
- **THEN** the client runs newly inserted jobs
