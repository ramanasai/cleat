# Spec Delta

## MODIFIED Requirements

### Requirement: Worker cap
The system SHALL run at most the configured number of jobs concurrently per queue on each client. When a fetch filled every free worker, a worker that finishes SHALL let the client fetch again without waiting for the poll interval.

#### Scenario: Cap blocks extra fetch
- **WHEN** a client already runs as many jobs as that queue's cap
- **THEN** the client does not fetch another job for that queue

#### Scenario: Claim cost does not grow with the table
- **WHEN** a queue holds tens of thousands of rows
- **THEN** one claim still completes in milliseconds

#### Scenario: Backlog drains faster than the poll
- **WHEN** a queue has a backlog larger than the cap and handlers finish quickly
- **THEN** the client fetches again as workers finish, not once per poll interval
