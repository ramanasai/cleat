# Spec Delta

## MODIFIED Requirements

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
