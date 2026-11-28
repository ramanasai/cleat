# queue-control Specification

## Purpose

Separates work into named queues so a client runs only the queues it is given, within a concurrency cap, and can pause them.

## Requirements

### Requirement: Named queues
The system SHALL store each job on a named queue and SHALL fetch it only from a client configured for that queue. The default queue name MUST be `default`.

#### Scenario: Other queue is ignored
- **WHEN** a client is configured only for the default queue
- **THEN** it does not fetch jobs inserted on a different queue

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

### Requirement: Pause and resume
The system SHALL NOT fetch jobs from a paused queue, and SHALL fetch them again after the queue is resumed. One request MUST be able to pause or resume every queue.

#### Scenario: Paused queue is idle
- **WHEN** a queue is paused and a due job is waiting on it
- **THEN** no client fetches that job until the queue is resumed

#### Scenario: Resume allows fetch
- **WHEN** a paused queue with a due job is resumed
- **THEN** a client configured for that queue can fetch the job

### Requirement: Concurrency partitions
A queue MAY set a global limit, counted from `running` rows at claim time, and a local limit, counted inside one client. Zero MUST leave that dimension unlimited. Limits MAY be split by kind and by argument paths captured at insert. A rule in a client's queue configuration SHALL be stored on the queue, so clients without that configuration follow it, and inserts SHALL capture partition fields from the stored rule. A rule set through the API MUST NOT be replaced by configuration. A concurrency rule stored on the queue SHALL replace the in-memory rule for later fetches. A claim that applies a global limit SHALL lock that queue row until the claim commits, so two claims cannot both pass the same limit. A full partition MUST NOT stop a claim from starting a due job in another partition of the same queue.

#### Scenario: Global limit is shared
- **WHEN** the number of running jobs in a queue is already at its global limit when a client claims
- **THEN** that client does not start an additional job for that queue

#### Scenario: Concurrent claims share one slot
- **WHEN** two clients claim the same queue while one more running job would reach the global limit
- **THEN** only one of those claims starts a job

#### Scenario: Busy partition does not starve another
- **WHEN** one partition is full and has a large backlog ahead of a due job in another partition
- **THEN** the claim starts the job in the other partition

#### Scenario: Client without the rule
- **WHEN** one client configures a limit and another client, built without it, inserts and claims on that queue
- **THEN** the other client's rows carry their partition and its claims respect the limit

#### Scenario: API rule outranks configuration
- **WHEN** a rule was set through the API and a client with a different configured rule starts
- **THEN** the stored rule stays the API rule
