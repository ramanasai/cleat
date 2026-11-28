# Spec Delta

## MODIFIED Requirements

### Requirement: Sequences
A job with a sequence key SHALL be fetched only when no earlier job with that key is `available`, `scheduled`, `running`, `retryable`, or `pending`. Order inside a key MUST be insertion order. The key MUST be an HMAC-SHA256 of the selected fields, keyed by a uniqueness key of at least 16 bytes. Each selected field MUST contribute its exact JSON value, so values that differ in type or precision, or a missing field and `null`, give different keys. A sequence without that key MUST be rejected. A workflow task MUST NOT carry a sequence key.

#### Scenario: Second job waits
- **WHEN** two jobs share a sequence key and the earlier one is not terminal
- **THEN** a worker fetches only the earlier job

#### Scenario: String and number differ
- **WHEN** one job's sequence field is the string `"1"` and another's is the number `1`
- **THEN** the two jobs get different sequence keys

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
