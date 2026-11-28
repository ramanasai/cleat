# Spec Delta

## MODIFIED Requirements

### Requirement: Retention
The system SHALL delete completed jobs after the completed retention horizon, which defaults to 24 hours. Cancelled and discarded jobs SHALL use their own configured horizons. The system MUST NOT delete pending jobs by retention. The system MUST NOT delete a task of a workflow that is still open.

#### Scenario: Old completed job is removed
- **WHEN** a job has been completed longer than the completed retention horizon
- **THEN** maintenance deletes it

#### Scenario: Pending job is kept
- **WHEN** a job is pending
- **THEN** retention does not delete it

#### Scenario: Parent of an open workflow is kept
- **WHEN** a workflow task completed longer ago than the horizon and its workflow is still open
- **THEN** retention keeps that task until the workflow finalizes
