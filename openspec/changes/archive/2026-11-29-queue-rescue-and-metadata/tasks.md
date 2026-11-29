# Tasks

## 1. Rescue threshold

- [x] 1.1 Add `QueueConfig.RescueAfter`, `SetRescueAfter`, and migration 10, publish the value on start, and join it in the stuck scan. Document it in `docs/operations.md`, `docs/flows.md`, and README. Verify `TestPerQueueRescueAfter` (`maintain_test.go`) passes and fails when the scan ignores the stored value.

## 2. Reading queues and jobs

- [x] 2.1 Add `QueueCount.Paused`. Document it in `docs/guide.md`. Verify `TestCountsReportPaused` (`counts_test.go`) passes, and update `TestCountsByQueue`, whose queue exists only because it was paused.
- [x] 2.2 Return nil `Record.Errors` for a job with no errors. Document it in `docs/guide.md`. Verify `TestRecordErrorsNilWhenEmpty` (`counts_test.go`) passes.

## 3. Integration

- [x] 3.1 Run `gofmt -l`, `go vet ./...`, `go test -race ./...`, and a 2-minute stress run in each profile. Verify all succeed.

## Workflow follow-up

- Archive with `openspec archive queue-rescue-and-metadata --yes`.
