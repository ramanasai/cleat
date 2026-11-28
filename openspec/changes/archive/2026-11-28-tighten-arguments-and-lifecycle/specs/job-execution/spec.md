# Spec Delta

## ADDED Requirements

### Requirement: Restart after a cancelled start
When the context given to Start is cancelled, the client SHALL stop fetching. A later Start SHALL finish stopping that run and then fetch again.

#### Scenario: Stop during a claim
- **WHEN** a client is stopped while a claim is in progress
- **THEN** every job that claim took is run or returned, and none is left running without a worker

#### Scenario: Start again after the context ends
- **WHEN** the context given to Start was cancelled and the caller calls Start again
- **THEN** the client runs newly inserted jobs
