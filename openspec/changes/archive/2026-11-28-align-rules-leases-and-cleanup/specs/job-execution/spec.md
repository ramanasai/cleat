# Spec Delta

## MODIFIED Requirements

### Requirement: Read and retry
The system SHALL load one job by id and list jobs filtered by queue, state, kind, and tags. Retry SHALL move a discarded job to `available`, clear its attempt count, and keep its error history. Retry MUST reject a workflow task. Wait SHALL block until the job is completed, cancelled, or discarded. When Wait has seen an ephemeral job outside a workflow and that row is then deleted, Wait SHALL report it completed.

#### Scenario: Discarded job runs again
- **WHEN** a caller retries a discarded job
- **THEN** the job is available with an attempt count of zero

#### Scenario: Workflow task is not retried
- **WHEN** a caller retries a discarded workflow task
- **THEN** the call fails and the task stays discarded

#### Scenario: Waiting on an ephemeral job
- **WHEN** a caller waits on an ephemeral job and the job completes and is deleted
- **THEN** Wait returns completed
