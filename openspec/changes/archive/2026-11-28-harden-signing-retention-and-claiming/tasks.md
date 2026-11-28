# Tasks

## 1. Signature fields

- [x] 1.1 Reject control characters in `kind` and queue names at insert, and refuse to open a stored row that has one. List every unsigned column in `docs/protection.md`. Verify `TestControlCharactersCannotShiftTheSignature` (`signature_test.go`) passes and fails without the worker check.

## 2. Maintenance

- [x] 2.1 Keep tasks of open workflows in retention and delete in batches of 5000. Document it in `docs/operations.md`. Verify `TestRetentionKeepsTasksOfAnOpenWorkflow` (`retention_test.go`) passes and fails without the workflow clause.
- [x] 2.2 Commit discard, dead-letter copy, and workflow reconcile in one transaction from `failJob` and rescue, keep rescuing after an error, and notify on the copy. Document it in `docs/operations.md`. Verify `TestDiscardAndDeadLetterCommitTogether` (`deadletter_test.go`) passes and fails when the discard commits first.

## 3. Claiming

- [x] 3.1 Look past full partitions for up to 8 rounds per claim. Document it in `docs/guide.md` and `docs/flows.md`. Verify `TestFullPartitionDoesNotStarveOthers` (`partition_test.go`) passes and fails with one round.
- [x] 3.2 Add migration 7 with `cleat_job_due` and `cleat_job_finalized`. Document it in README and `docs/operations.md`. Verify `TestHotPathIndexesAreUsable` (`index_test.go`) passes and fails without the migration.

## 4. Listener

- [x] 4.1 Reconnect the listener with backoff and unsubscribe before release. Document it in `docs/operations.md`. Verify `TestListenerReconnectsAndUnsubscribes` (`listen_test.go`) passes and fails both without reconnect and without `UNLISTEN`.

## 5. Integration

- [x] 5.1 Run `gofmt -l`, `go vet ./...`, and `go test -count=1 ./...` against `postgres:17-alpine`. Verify all succeed.

## Workflow follow-up

- Archive with `openspec archive harden-signing-retention-and-claiming --yes`.
