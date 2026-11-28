# Spec Delta

## MODIFIED Requirements

### Requirement: Rescue abandoned jobs
The system SHALL make a job that stays running past the rescue threshold eligible to run again. The abandoned attempt MUST be recorded as an error and MUST count toward the attempt limit. Rescue MUST NOT change a job that finished or was claimed again after the leader found it.

#### Scenario: Dead worker loses the job
- **WHEN** a job stays running longer than the rescue threshold because its worker is gone
- **THEN** the leader makes that job eligible to run again

#### Scenario: Job moved on before rescue
- **WHEN** the leader finds a stuck job, and that job completes or is claimed again before the rescue write
- **THEN** the rescue leaves the job unchanged

## ADDED Requirements

### Requirement: Schema migration
Migration SHALL apply each version once, in the first schema on the connection's search path. Running it again MUST be a no-op. Several processes running it at the same time MUST all succeed, with each version applied once.

#### Scenario: Install outside public
- **WHEN** the search path names a schema other than `public` and migration runs twice
- **THEN** both runs succeed and that schema records every version once

#### Scenario: Processes start together
- **WHEN** several processes run migration against the same empty schema at the same time
- **THEN** every run succeeds
