# periodic-jobs Specification

## Purpose

Inserts recurring jobs from the leader's in-memory schedule so only one client in the schema enqueues each occurrence.

## Requirements

### Requirement: Leader inserts periodic jobs
Only the current leader SHALL insert jobs for configured periodic schedules. An insert-only client MUST NOT insert them. Every client that may become leader and that should keep a schedule MUST be given that same schedule.

#### Scenario: Non-leader does not insert the schedule
- **WHEN** a client is not the leader and a periodic schedule is due
- **THEN** that client does not insert the periodic job

#### Scenario: Insert-only client skips schedules
- **WHEN** an insert-only client is given a periodic schedule
- **THEN** it does not insert a job for that schedule

### Requirement: In-memory schedules
The leader SHALL support a fixed interval, a cron expression, and a run-on-start option. Without the durable option, the next run MUST live in process memory, not in the database. A leadership change MAY skip an occurrence that falls in the gap.

#### Scenario: Interval insert
- **WHEN** the leader holds an interval schedule and the interval elapses
- **THEN** it inserts one job for that schedule

#### Scenario: Run on start
- **WHEN** a schedule is marked run-on-start and a client becomes leader
- **THEN** the leader inserts that job once as it takes leadership

#### Scenario: Boundary skip is allowed
- **WHEN** leadership changes across a schedule instant before the new leader evaluates it and the schedule is not durable
- **THEN** that occurrence may be absent

### Requirement: Runtime schedules
A running client SHALL accept a named schedule after it is built and SHALL remove that schedule by name. Removing a durable schedule SHALL delete its stored row on this client. Another process that still has the schedule MAY insert the row again.

#### Scenario: Added schedule inserts
- **WHEN** the leader is given a new run-on-start schedule
- **THEN** it inserts one job for that schedule

#### Scenario: Removed schedule stops
- **WHEN** a client removes a schedule by name
- **THEN** that client no longer inserts it

### Requirement: Durable schedules
A periodic schedule marked durable SHALL store its next run in the database under a name of 1 to 127 characters. The first observation SHALL arm the clock without inserting, unless run-on-start is set. A later leader that finds the next run in the past SHALL insert one job and then move the next run to the following future boundary. Run-on-start and a due boundary on the same observation SHALL insert one job.

#### Scenario: Missed boundary inserts once
- **WHEN** a durable schedule's stored next run is in the past and a new leader evaluates it
- **THEN** one job is inserted and the stored next run is in the future
