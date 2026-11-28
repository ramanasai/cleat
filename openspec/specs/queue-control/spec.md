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
The system SHALL run at most the configured number of jobs concurrently per queue on each client.

#### Scenario: Cap blocks extra fetch
- **WHEN** a client already runs as many jobs as that queue's cap
- **THEN** the client does not fetch another job for that queue

### Requirement: Pause and resume
The system SHALL NOT fetch jobs from a paused queue, and SHALL fetch them again after the queue is resumed. One request MUST be able to pause or resume every queue.

#### Scenario: Paused queue is idle
- **WHEN** a queue is paused and a due job is waiting on it
- **THEN** no client fetches that job until the queue is resumed

#### Scenario: Resume allows fetch
- **WHEN** a paused queue with a due job is resumed
- **THEN** a client configured for that queue can fetch the job

### Requirement: Concurrency partitions
A queue MAY set a global limit, counted from `running` rows at claim time, and a local limit, counted inside one client. Zero MUST leave that dimension unlimited. Limits MAY be split by kind and by argument paths captured at insert. A concurrency rule stored on the queue SHALL replace the in-memory rule for later fetches. A claim that applies a global limit SHALL lock that queue row until the claim commits, so two claims cannot both pass the same limit.

#### Scenario: Global limit is shared
- **WHEN** the number of running jobs in a queue is already at its global limit when a client claims
- **THEN** that client does not start an additional job for that queue

#### Scenario: Concurrent claims share one slot
- **WHEN** two clients claim the same queue while one more running job would reach the global limit
- **THEN** only one of those claims starts a job
