# Spec Delta

## MODIFIED Requirements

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
