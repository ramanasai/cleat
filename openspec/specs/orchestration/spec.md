# orchestration Specification

## Purpose

Stages jobs until a sequence, batch, or workflow says they may run, and keeps a record of output, progress, and discarded work.

## Requirements

### Requirement: Sequences
A job with a sequence key SHALL be fetched only when no earlier job with that key is `available`, `scheduled`, `running`, `retryable`, or `pending`. Order inside a key MUST be insertion order. The key MUST be an HMAC-SHA256 of the selected fields, keyed by a uniqueness key of at least 16 bytes. A sequence without that key MUST be rejected. A workflow task MUST NOT carry a sequence key.

#### Scenario: Second job waits
- **WHEN** two jobs share a sequence key and the earlier one is not terminal
- **THEN** a worker fetches only the earlier job

### Requirement: Batches
Jobs inserted together MAY stay `pending` until the batch is released. A batch that still has a `pending` member MUST NOT be fetched. Release SHALL make due members `available` and future members `scheduled`.

#### Scenario: Held batch is invisible
- **WHEN** a batch has at least one pending job
- **THEN** workers do not fetch the other jobs in that batch

### Requirement: Workflows
A workflow SHALL insert its tasks as `pending`. A task SHALL become eligible only when every success dependency is `completed`, every failure dependency is `cancelled` or `discarded`, its scheduled time has passed, and any required signal has been recorded. A cancelled or discarded success dependency SHALL cancel tasks that require that success and SHALL release tasks that name it as a failure dependency. Task names MUST be unique, dependencies MUST name tasks in the same workflow, a task MUST NOT name the same dependency as both success and failure, and a cycle MUST be rejected.

#### Scenario: Child waits for the parent
- **WHEN** a task depends on another task that is not completed
- **THEN** workers do not fetch the dependent task

#### Scenario: Signal releases a waiting task
- **WHEN** a pending task has no unfinished dependencies and its named signal is recorded
- **THEN** the task becomes eligible

#### Scenario: Failure releases the other path
- **WHEN** a task is discarded and another task names it as a failure dependency
- **THEN** the success dependents are cancelled and the failure-path task becomes eligible

### Requirement: Workflow control
The system SHALL report whether a workflow is open and the state of each task. Cancelling a workflow SHALL cancel every task that is not already terminal and SHALL finalize the workflow. A task timeout SHALL discard that task after it has been eligible for the configured duration.

#### Scenario: Cancel finalizes the workflow
- **WHEN** a caller cancels an open workflow
- **THEN** its non-terminal tasks are cancelled and the workflow is no longer open

#### Scenario: Deadline discards the task
- **WHEN** an eligible task stays non-terminal past its timeout
- **THEN** the leader discards that task

### Requirement: Recorded output and checkpoints
A successful handler MAY store JSON output on the job. Dependent tasks SHALL receive completed dependency output keyed by task name. A handler MAY store a checkpoint before the job finishes, and a later attempt SHALL see that checkpoint.

#### Scenario: Child reads parent output
- **WHEN** a completed workflow task stored JSON output and a dependent task runs
- **THEN** the dependent task receives that output under the parent task name

### Requirement: Ephemeral jobs
An ephemeral job that is not a workflow task SHALL be deleted in the transaction that completes it. An ephemeral workflow task SHALL be deleted when every task in the workflow is terminal.

#### Scenario: Completed ephemeral row is gone
- **WHEN** an ephemeral job that is not part of a workflow completes
- **THEN** the job row is deleted

### Requirement: Dead-letter copy
When a dead-letter queue is configured, discarding a job SHALL insert a copy on that queue with one attempt. The copy MUST record the original id and MUST NOT itself be copied when discarded. A job discarded because its signature or envelope failed verification MUST NOT be copied.

#### Scenario: Discarded job is copied
- **WHEN** a job is discarded and a dead-letter queue is configured
- **THEN** a new job exists on that queue and names the discarded job

#### Scenario: Verification failure is not copied
- **WHEN** a job is discarded because verification failed and a dead-letter queue is configured
- **THEN** no copy is inserted
