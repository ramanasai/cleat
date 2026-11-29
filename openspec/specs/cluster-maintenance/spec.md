# cluster-maintenance Specification

## Purpose

Keeps a single maintainer per database schema so abandoned jobs are retried and finished jobs are deleted on a horizon.

## Requirements

### Requirement: Single leader
The system SHALL elect one leader per database schema with a renewable lease. While the lease is unexpired, no other client SHALL run rescue, retention, or periodic insert. Lease expiry SHALL be judged by the database clock, not by a client's clock. A leader that has not renewed within the lease duration SHALL stop running maintenance.

#### Scenario: Lease holder is the only maintainer
- **WHEN** one client holds an unexpired lease
- **THEN** only that client rescues jobs, deletes expired rows, and inserts periodic jobs

#### Scenario: Expired lease can be taken
- **WHEN** a leader lease is expired
- **THEN** another client can acquire it and run maintenance

#### Scenario: Clean stop frees the lease
- **WHEN** the leader's `Stop` returns
- **THEN** another client can acquire the lease without waiting for it to expire

#### Scenario: Skewed client clock
- **WHEN** a client whose clock runs ahead tries to take a lease the database clock says is unexpired
- **THEN** it does not get the lease

#### Scenario: Lapsed leader steps down
- **WHEN** a leader has not renewed its lease for longer than the lease duration
- **THEN** it no longer runs maintenance

### Requirement: Rescue abandoned jobs
The system SHALL make a job that stays running past the rescue threshold eligible to run again. A queue MAY set its own threshold, stored with the queue, and that threshold SHALL apply to jobs on that queue whichever client leads. A queue without one SHALL use the leader's configured threshold. The abandoned attempt MUST be recorded as an error and MUST count toward the attempt limit. Rescue MUST NOT change a job that finished or was claimed again after the leader found it.

#### Scenario: Dead worker loses the job
- **WHEN** a job stays running longer than the rescue threshold because its worker is gone
- **THEN** the leader makes that job eligible to run again

#### Scenario: Job moved on before rescue
- **WHEN** the leader finds a stuck job, and that job completes or is claimed again before the rescue write
- **THEN** the rescue leaves the job unchanged

#### Scenario: Queue with its own threshold
- **WHEN** one queue sets a shorter threshold than the leader and another queue sets a longer one
- **THEN** a job on each queue is rescued after its own queue's threshold

### Requirement: Retention
The system SHALL delete completed jobs after the completed retention horizon, which defaults to 24 hours. Cancelled and discarded jobs SHALL use their own configured horizons. The system MUST NOT delete pending jobs by retention. The system MUST NOT delete a task of a workflow that is still open. A finalized workflow with no remaining tasks SHALL be deleted with its signals after the completed retention horizon.

#### Scenario: Old completed job is removed
- **WHEN** a job has been completed longer than the completed retention horizon
- **THEN** maintenance deletes it

#### Scenario: Pending job is kept
- **WHEN** a job is pending
- **THEN** retention does not delete it

#### Scenario: Parent of an open workflow is kept
- **WHEN** a workflow task completed longer ago than the horizon and its workflow is still open
- **THEN** retention keeps that task until the workflow finalizes

#### Scenario: Finished workflow is removed
- **WHEN** a workflow finalized longer ago than the completed horizon and none of its tasks remain
- **THEN** maintenance deletes the workflow and its signals

### Requirement: Schema migration
Migration SHALL apply each version once, in the first schema on the connection's search path. Running it again MUST be a no-op. Several processes running it at the same time MUST all succeed, with each version applied once.

#### Scenario: Install outside public
- **WHEN** the search path names a schema other than `public` and migration runs twice
- **THEN** both runs succeed and that schema records every version once

#### Scenario: Processes start together
- **WHEN** several processes run migration against the same empty schema at the same time
- **THEN** every run succeeds
