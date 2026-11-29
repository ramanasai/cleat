# Proposal

## Why

An application built on cleat (Koma) asked for three things:

- **Per-queue rescue threshold.** Koma sets a 20-minute `RescueAfter` because one full-resolution chapter download can take that long. That same 20 minutes then applies to its scan and index jobs, so a genuinely stuck scan waits 20 minutes for rescue.
- **Pause state in `Counts`.** `Counts` does not say whether a queue is paused, so Koma reads `cleat_queue.paused_at` directly to render its Pause and Resume control.
- **Empty `Record.Errors`.** `Record.Errors` comes back as `[]` for a job with no errors, which renders as a fake error unless every caller filters it.

## What Changes

- `QueueConfig.RescueAfter` and `SetRescueAfter(ctx, queue, d)` set a queue's own rescue threshold. It is stored on `cleat_queue` (migration 10), and the leader uses it in place of `Config.RescueAfter`. Zero in `SetRescueAfter` clears it.
- `QueueCount.Paused` reports whether a queue is paused.
- `Record.Errors` is nil when the job has no errors.

## Capabilities

### New Capabilities

- None.

### Modified Capabilities

- `cluster-maintenance`: the rescue threshold can be set per queue.
- `job-execution`: queue counts report pause state, and a record with no errors reports none.

## Impact

- Code: `client.go` (`QueueConfig.RescueAfter`, validation), `concurrency.go` (`SetRescueAfter`, publishing on start), `maintenance.go` (the stuck scan joins `cleat_queue`), `query.go` (`Paused`, `Errors`), `internal/schema/010_queue_rescue_after.sql`.
- Tests: `maintain_test.go`, `counts_test.go`.
- A caller that compared `Record.Errors` to `[]` now sees nil.
