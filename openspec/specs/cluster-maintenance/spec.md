# cluster-maintenance Specification

## Purpose

Keeps a single maintainer per database schema so abandoned jobs are retried and finished jobs are deleted on a horizon.

## Requirements

### Requirement: Single leader
The system SHALL elect one leader per database schema with a renewable lease. While the lease is unexpired, no other client SHALL run rescue, retention, or periodic insert.

#### Scenario: Lease holder is the only maintainer
- **WHEN** one client holds an unexpired lease
- **THEN** only that client rescues jobs, deletes expired rows, and inserts periodic jobs

#### Scenario: Expired lease can be taken
- **WHEN** a leader lease is expired
- **THEN** another client can acquire it and run maintenance

#### Scenario: Clean stop frees the lease
- **WHEN** the leader's `Stop` returns
- **THEN** another client can acquire the lease without waiting for it to expire

### Requirement: Rescue abandoned jobs
The system SHALL make a job that stays running past the rescue threshold eligible to run again. The abandoned attempt MUST be recorded as an error and MUST count toward the attempt limit.

#### Scenario: Dead worker loses the job
- **WHEN** a job stays running longer than the rescue threshold because its worker is gone
- **THEN** the leader makes that job eligible to run again

### Requirement: Retention
The system SHALL delete completed jobs after the completed retention horizon, which defaults to 24 hours. Cancelled and discarded jobs SHALL use their own configured horizons. The system MUST NOT delete pending jobs by retention.

#### Scenario: Old completed job is removed
- **WHEN** a job has been completed longer than the completed retention horizon
- **THEN** maintenance deletes it

#### Scenario: Pending job is kept
- **WHEN** a job is pending
- **THEN** retention does not delete it
