# Tasks

## 1. Concurrency rules

- [x] 1.1 Store `QueueConfig.Concurrency` on the queue at start and first insert, read the stored rule for insert partitions, and keep `SetConcurrency` on top with migration 8. Document it in README, `docs/guide.md`, and `docs/operations.md`. Verify `TestConfigRuleBindsClientsWithoutIt` and `TestSetConcurrencyOutranksConfig` (`concurrency_test.go`) pass and fail with publishing removed, with inserts using their own config, and with either source rule removed.

## 2. Reading jobs

- [x] 2.1 Reject `Retry` for workflow tasks. Document it in `docs/guide.md`. Verify `TestRetryRejectsWorkflowTask` (`workflow_test.go`) passes and fails without the check.
- [x] 2.2 Report `completed` from `Wait` when a seen ephemeral job is deleted. Document it in `docs/guide.md`. Verify `TestWaitReportsEphemeralCompletion` (`lifecycle_test.go`) passes and fails without the rule.

## 3. Leader lease

- [x] 3.1 Time the lease with the database clock and step down when `LeaseFor` passes without renewal. Document it in `docs/operations.md`. Verify `TestLeaseIgnoresSkewedClientClock` and `TestLeaderStepsDownWhenLeaseLapses` (`maintain_test.go`) pass and fail with the client clock and without the local deadline.

## 4. Workflow cleanup

- [x] 4.1 Delete finalized workflows and their signals in retention, and reject a signal to a missing workflow. Document it in `docs/guide.md`. Verify `TestRetentionPrunesFinishedWorkflows` (`retention_test.go`) and `TestSignalToUnknownWorkflowFails` (`workflow_signal_test.go`) pass and fail without each change.

## 5. Sequence keys

- [x] 5.1 Hash the exact JSON value of each sequence path. Document the rule and the upgrade effect in `docs/guide.md`. Verify `TestSequenceKeyKeepsValueTypes` (`sequence_test.go`) passes and fails with the old lookup.

## 6. Integration

- [x] 6.1 Run `gofmt -l`, `go vet ./...`, and `go test -count=3 ./...` against `postgres:17-alpine`. Verify all succeed.

## Workflow follow-up

- Archive with `openspec archive align-rules-leases-and-cleanup --yes`.
