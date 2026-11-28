# Spec Delta

## MODIFIED Requirements

### Requirement: Workflows
A workflow SHALL insert its tasks as `pending`. A task SHALL become eligible only when every success dependency is `completed`, every failure dependency is `cancelled` or `discarded`, its scheduled time has passed, and any required signal has been recorded. A cancelled or discarded success dependency SHALL cancel tasks that require that success and SHALL release tasks that name it as a failure dependency. A completed failure dependency SHALL cancel the tasks that name it, because they can no longer run. Cancellation SHALL cascade through every dependency level. Resolving a workflow SHALL be serialized per workflow, so tasks that finish at the same time still release their dependents. Task names MUST be unique, dependencies MUST name tasks in the same workflow, a task MUST NOT name the same dependency as both success and failure, and a cycle MUST be rejected.

#### Scenario: Child waits for the parent
- **WHEN** a task depends on another task that is not completed
- **THEN** workers do not fetch the dependent task

#### Scenario: Signal releases a waiting task
- **WHEN** a pending task has no unfinished dependencies and its named signal is recorded
- **THEN** the task becomes eligible

#### Scenario: Failure releases the other path
- **WHEN** a task is discarded and another task names it as a failure dependency
- **THEN** the success dependents are cancelled and the failure-path task becomes eligible

#### Scenario: Success cancels the fallback
- **WHEN** a task completes and another task names it as a failure dependency
- **THEN** that fallback task is cancelled, and so are the tasks that need it to succeed

#### Scenario: Parents finish together
- **WHEN** two parents of the same task complete in overlapping transactions
- **THEN** the task becomes eligible once both have committed

#### Scenario: Deep chain fails
- **WHEN** the first task of a long dependency chain is discarded
- **THEN** every later task in the chain is cancelled and the workflow is finalized
