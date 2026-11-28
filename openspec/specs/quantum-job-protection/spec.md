# quantum-job-protection Specification

## Purpose

Protects stored job arguments from harvest-now-decrypt-later attacks and rejects tampered rows before a worker runs them.

## Requirements

### Requirement: Production profile
The production profile MUST refuse to start unless an ML-KEM decapsulation key (FIPS 203, parameter set 768 or 1024) and an ML-DSA-65 signing key (FIPS 204) are configured. Job arguments MUST NOT be wrapped or signed by RSA, or by an elliptic-curve algorithm as the sole algorithm.

#### Scenario: Missing post-quantum key
- **WHEN** the production profile is selected and either required key is absent
- **THEN** the client fails to start and does not insert jobs

#### Scenario: Dev profile allows plaintext
- **WHEN** the dev profile is explicitly selected
- **THEN** a job may be stored with plaintext arguments

### Requirement: Argument confidentiality
In production the system SHALL encrypt arguments before insert with a fresh AES-256-GCM key encapsulated to the configured ML-KEM key. The row MUST store algorithm identifiers, encapsulation ciphertext, and authenticated ciphertext, and MUST NOT store plaintext arguments.

#### Scenario: Stored row hides arguments
- **WHEN** a job is inserted in the production profile
- **THEN** the database row has no plaintext arguments and a holder of the decapsulation key can recover the original arguments

#### Scenario: Undecapsulatable job does not run
- **WHEN** a worker cannot decapsulate a job's data key
- **THEN** the worker does not execute the job and the failure is recorded

### Requirement: Integrity signature
In production the system SHALL sign the job identity and ciphertext with ML-DSA-65. The signed fields MUST be ones that never change after insert: the job id, kind, queue, priority, max attempts, uniqueness digest, and ciphertext. The signature MUST NOT cover the schedule, state, or attempt, which change while a job is retried, snoozed, requeued, or rescued. A worker MUST NOT execute a job whose signature fails verification. A job kind or queue name MUST NOT contain a control character, so the signed fields cannot be split differently. A worker MUST NOT execute a stored row whose kind or queue contains one.

#### Scenario: Tampered ciphertext is rejected
- **WHEN** the stored ciphertext or signature is altered after insert
- **THEN** the worker does not run the job and records a verification failure

#### Scenario: Shifted field boundary is rejected
- **WHEN** a stored row's kind and queue were rewritten so that a newline moved from one to the other
- **THEN** the worker does not open the job, even though the signed bytes are unchanged

#### Scenario: Rescheduled job still verifies
- **WHEN** a production job is retried after an error, snoozed, rescued, or retried with Retry
- **THEN** the later attempt verifies and runs

#### Scenario: Row signed before the upgrade
- **WHEN** a row signed with the earlier payload, which covered the schedule, has not been rescheduled
- **THEN** the worker verifies and runs it

### Requirement: Algorithm agility
Each protected job MUST record the encapsulation and signature parameter sets and key identifiers used at insert. Jobs already stored MUST keep verifying under those recorded keys. New inserts MUST use the current configured sets. ML-KEM-1024 MUST be a selectable encapsulation parameter set.

#### Scenario: Rotation does not strand old jobs
- **WHEN** the current encapsulation parameter set changes after a job was stored
- **THEN** that job still decrypts with its recorded key and newer jobs use the new set

### Requirement: Uniqueness without plaintext
When uniqueness includes arguments, the system SHALL compare a keyed digest of the canonical arguments computed before encryption. Canonical JSON sorts object keys at every level. The digest MUST NOT be reversible to the arguments.

#### Scenario: Encrypted duplicates still conflict
- **WHEN** two production jobs share a kind and canonical arguments under argument uniqueness
- **THEN** the second insert conflicts even though the arguments are encrypted

### Requirement: Fields outside the envelope
Recorded job output, checkpoints, signal payloads, durable schedule arguments, and concurrency partition values SHALL remain stored in the clear. A dead-letter copy in production SHALL be encapsulated and signed as a new row. A verification failure SHALL NOT produce that copy.

#### Scenario: Output is readable without the KEM key
- **WHEN** a production job stores handler output
- **THEN** that output is present on the row without decapsulation
