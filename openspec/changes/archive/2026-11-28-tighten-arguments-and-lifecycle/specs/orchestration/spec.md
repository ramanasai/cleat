# Spec Delta

## MODIFIED Requirements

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
