# orchestration Specification

## Purpose

Stages jobs until a sequence, batch, or workflow says they may run, and keeps a record of output, progress, and discarded work.

## Requirements

### Requirement: Sequences
A job with a sequence key SHALL be fetched only when no earlier job with that key is `available`, `scheduled`, `running`, `retryable`, or `pending`. Order inside a key MUST be insertion order. The key MUST be an HMAC-SHA256 of the selected fields, keyed by a uniqueness key of at least 16 bytes. Each selected field MUST contribute its exact JSON value, so values that differ in type or precision, or a missing field and `null`, give different keys. A sequence without that key MUST be rejected. A workflow task MUST NOT carry a sequence key. A job inserted behind an open job of its key SHALL wait as `pending` and SHALL become due when the jobs ahead of it are terminal.

#### Scenario: Second job waits
- **WHEN** two jobs share a sequence key and the earlier one is not terminal
- **THEN** a worker fetches only the earlier job

#### Scenario: String and number differ
- **WHEN** one job's sequence field is the string `"1"` and another's is the number `1`
- **THEN** the two jobs get different sequence keys

#### Scenario: Next job is released
- **WHEN** the first open job of a sequence completes, is cancelled, or is discarded
- **THEN** the next job in that sequence becomes due

### Requirement: Batches
Jobs inserted together MAY stay `pending` until the batch is released. A held job MUST name a batch. A batch that still has a `pending` member MUST NOT be fetched. Release SHALL make due members `available` and future members `scheduled`.

#### Scenario: Held batch is invisible
- **WHEN** a batch has at least one pending job
- **THEN** workers do not fetch the other jobs in that batch

#### Scenario: Hold without a batch
- **WHEN** a caller asks to hold a job and names no batch
- **THEN** the insert fails

### Requirement: Workflows
A workflow SHALL insert its tasks as `pending`. A task SHALL become eligible only when every success dependency is `completed`, every failure dependency is `cancelled` or `discarded`, its scheduled time has passed, and any required signal has been recorded. A cancelled or discarded success dependency SHALL cancel tasks that require that success and SHALL release tasks that name it as a failure dependency. A completed failure dependency SHALL cancel the tasks that name it, because they can no longer run. Cancellation SHALL cascade through every dependency level. Resolving a workflow SHALL be serialized per workflow, so tasks that finish at the same time still release their dependents. Task names MUST be unique, dependencies MUST name tasks in the same workflow, a task MUST NOT name the same dependency as both success and failure, and a cycle MUST be rejected.

#### Scenario: Child waits for the parent
- **WHEN** a task depends on another task that is not completed
- **THEN** workers do not fetch the dependent task

#### Scenario: Signal releases a waiting task
- **WHEN** a pending task has no unfinished dependencies and its named signal is recorded
- **THEN** the task becomes eligible

#### Scenario: Failure releases the other path
- **WHEN** a task is discarded and another task names it as a failure dependency
- **THEN** the success dependents are cancelled and the failure-path task becomes eligible

#### Scenario: Success cancels the fallback
- **WHEN** a task completes and another task names it as a failure dependency
- **THEN** that fallback task is cancelled, and so are the tasks that need it to succeed

#### Scenario: Parents finish together
- **WHEN** two parents of the same task complete in overlapping transactions
- **THEN** the task becomes eligible once both have committed

#### Scenario: Deep chain fails
- **WHEN** the first task of a long dependency chain is discarded
- **THEN** every later task in the chain is cancelled and the workflow is finalized

### Requirement: Workflow control
The system SHALL report whether a workflow is open and the state of each task. Cancelling a workflow SHALL cancel every task that is not already terminal and SHALL finalize the workflow. A task timeout SHALL discard that task after it has been eligible for the configured duration. A signal to a workflow that does not exist MUST be rejected.

#### Scenario: Cancel finalizes the workflow
- **WHEN** a caller cancels an open workflow
- **THEN** its non-terminal tasks are cancelled and the workflow is no longer open

#### Scenario: Deadline discards the task
- **WHEN** an eligible task stays non-terminal past its timeout
- **THEN** the leader discards that task

#### Scenario: Signal to a missing workflow
- **WHEN** a caller signals a workflow id that does not exist
- **THEN** the call fails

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
