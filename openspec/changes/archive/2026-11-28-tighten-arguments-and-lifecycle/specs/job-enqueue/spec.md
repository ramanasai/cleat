# Spec Delta

## ADDED Requirements

### Requirement: Argument encoding
Job arguments MUST be valid JSON encoded as UTF-8. Empty arguments SHALL be stored as an empty object. Only JSON whitespace MAY surround the value. An object MUST NOT repeat a key, where keys are compared after unescaping. An insert that breaks these rules MUST be rejected.

#### Scenario: Repeated key is rejected
- **WHEN** a caller inserts arguments whose object repeats a key
- **THEN** the insert fails and no row is stored

#### Scenario: Non-JSON whitespace is rejected
- **WHEN** a caller inserts arguments preceded by a vertical tab or a non-breaking space
- **THEN** the insert fails
