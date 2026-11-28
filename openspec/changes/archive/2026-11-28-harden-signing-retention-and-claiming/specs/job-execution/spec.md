# Spec Delta

## MODIFIED Requirements

### Requirement: Wake on commit
A transaction that stores a due job as `available` SHALL notify listening workers on commit. A worker that is already listening MUST be able to fetch that job without waiting for the poll interval. A job scheduled in the future MUST still wait for the poll. A working client SHALL hold the listen connection until it stops, and SHALL reconnect when that connection fails. A connection returned to the pool MUST NOT still be subscribed.

#### Scenario: Listening worker fetches before the poll
- **WHEN** a job is committed as available and another client is already listening
- **THEN** that client can fetch the job before its poll interval elapses

#### Scenario: Listener connection drops
- **WHEN** the server ends the listen connection while the client is running
- **THEN** the client listens again on a new connection and still wakes on the next commit
