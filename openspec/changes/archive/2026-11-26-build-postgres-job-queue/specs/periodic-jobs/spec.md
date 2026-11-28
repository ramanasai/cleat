# Spec Delta

## Purpose

Inserts recurring jobs from the leader's in-memory schedule so only one client in the schema enqueues each occurrence.

## ADDED Requirements

### Requirement: Leader inserts periodic jobs
Only the current leader SHALL insert jobs for configured periodic schedules. An insert-only client MUST NOT insert them. Every client that may become leader and that should keep a schedule MUST be given that same schedule.

#### Scenario: Non-leader does not insert the schedule
- **WHEN** a client is not the leader and a periodic schedule is due
- **THEN** that client does not insert the periodic job

#### Scenario: Insert-only client skips schedules
- **WHEN** an insert-only client is given a periodic schedule
- **THEN** it does not insert a job for that schedule

### Requirement: In-memory schedules
The leader SHALL support a fixed interval, a cron expression, and a run-on-start option. The next run MUST live in process memory, not in the database. A leadership change MAY skip an occurrence that falls in the gap.

#### Scenario: Interval insert
- **WHEN** the leader holds an interval schedule and the interval elapses
- **THEN** it inserts one job for that schedule

#### Scenario: Run on start
- **WHEN** a schedule is marked run-on-start and a client becomes leader
- **THEN** the leader inserts that job once as it takes leadership

#### Scenario: Boundary skip is allowed
- **WHEN** leadership changes across a schedule instant before the new leader evaluates it
- **THEN** that occurrence may be absent
