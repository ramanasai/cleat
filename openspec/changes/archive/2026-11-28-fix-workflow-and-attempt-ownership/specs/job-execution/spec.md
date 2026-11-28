# Spec Delta

## MODIFIED Requirements

### Requirement: Successful completion
The system SHALL mark a job completed only after the worker reports success, and SHALL record when it reached that terminal state. A worker's completion, failure, snooze, requeue, and checkpoint writes SHALL apply only while the job is still `running` under the attempt that worker claimed. A worker that no longer holds the job MUST NOT change it and MUST NOT run its complete callback. When the complete callback fails, the system SHALL record one failed attempt and MUST NOT commit the completion.

#### Scenario: Worker succeeds
- **WHEN** a worker finishes a job without error
- **THEN** the job is completed and is not fetched again

#### Scenario: Rescued worker finishes late
- **WHEN** a job was rescued and claimed again, and the earlier worker then reports success or failure
- **THEN** the job keeps the newer attempt's state and the earlier worker's complete callback does not run

#### Scenario: Complete callback fails
- **WHEN** a worker succeeds and its complete callback returns an error
- **THEN** the job records one failed attempt, is not completed, and the callback is not run again for that attempt
