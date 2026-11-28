# Spec Delta

## MODIFIED Requirements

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
