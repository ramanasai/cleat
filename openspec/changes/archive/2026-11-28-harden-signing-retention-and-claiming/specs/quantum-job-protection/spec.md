# Spec Delta

## MODIFIED Requirements

### Requirement: Integrity signature
In production the system SHALL sign the job identity and ciphertext with ML-DSA-65. A worker MUST NOT execute a job whose signature fails verification. A job kind or queue name MUST NOT contain a control character, so the signed fields cannot be split differently. A worker MUST NOT execute a stored row whose kind or queue contains one.

#### Scenario: Tampered ciphertext is rejected
- **WHEN** the stored ciphertext or signature is altered after insert
- **THEN** the worker does not run the job and records a verification failure

#### Scenario: Shifted field boundary is rejected
- **WHEN** a stored row's kind and queue were rewritten so that a newline moved from one to the other
- **THEN** the worker does not open the job, even though the signed bytes are unchanged
