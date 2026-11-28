# Tasks

## 1. Attempt ownership

- [x] 1.1 Fence completion, failure, snooze, requeue, and checkpoint writes on `state = 'running' AND attempt = <claimed attempt>`, and drop the result, callback, and hooks when no row matches. Verify `TestStaleAttemptCannotWriteTheJob` passes and fails with the fence removed.
- [x] 1.2 Stop `completeJob` after a failing complete callback has recorded the failed attempt. Verify `TestFailingCallbackRecordsOneFailure` passes and fails when the callback path returns nil.
- [x] 1.3 Fence the leader's rescue on the attempt it found, and skip the dead-letter copy and reconcile when the row moved on. Verify the existing rescue test in `TestLeaderLeaseRescueAndRetention` still passes.
- [x] 1.4 Explain claiming, ownership, and at-least-once runs in `docs/flows.md`, with pointers from README, `docs/guide.md`, and `docs/operations.md`. Verify each link target heading exists in `docs/flows.md`.

## 2. Workflow resolution

- [x] 2.1 Lock the workflow row at the start of `reconcileWorkflow`, and take it before the task row in completion, `Cancel`, and `CancelWorkflow`. Verify `TestConcurrentParentsPromoteTheJoin` passes and fails with the lock removed.
- [x] 2.2 Repeat reconcile until a pass changes nothing. Verify `TestFailureCascadesThroughALongChain` (60 levels) passes and fails with the old 32-pass cap.
- [x] 2.3 Cancel an `AfterFailed` task when its dependency completes. Verify `TestAfterFailedIsCancelledWhenTheDependencySucceeds` passes and fails without the rule, and document it in README and `docs/guide.md`.

## 3. Migration

- [x] 3.1 Look up `cleat_migration` through `search_path` and take an advisory lock per version. Verify `TestMigrateIntoAnotherSchemaConcurrently` passes, fails with either change reverted, and document it in `docs/operations.md`.

## 4. Integration

- [x] 4.1 Run `go vet ./...` and `go test -count=1 ./...` against `postgres:17-alpine`. Verify both succeed.

## Workflow follow-up

- Archive this change with `openspec archive fix-workflow-and-attempt-ownership --yes` once the tasks above are checked.
