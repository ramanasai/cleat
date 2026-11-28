# Tasks

## 1. Arguments

- [x] 1.1 Trim only JSON whitespace, and reject invalid UTF-8 and repeated keys in `internal/canon`. Document it in `docs/guide.md`. Verify `TestJSONRejectsAmbiguousInput` passes, and `FuzzJSON` runs 3 minutes (17M inputs) without failure, including the saved input `testdata/fuzz/FuzzJSON/74dab856e6d09ef4`.
- [x] 1.2 Reject `Hold` without `BatchID`. Document it in `docs/guide.md`. Verify the `hold without batch` case in `TestInsertValidationEdges` passes and failed before the change.

## 2. Lifecycle and throughput

- [x] 2.1 Restart a run whose `Start` context was cancelled. Document it in `docs/guide.md`. Verify `TestStartAfterItsContextWasCancelled` passes and failed before the change.
- [x] 2.2 Fetch again when a worker from a full batch finishes. Document it in `docs/guide.md`. Verify `TestBacklogDrainsFasterThanThePoll` passes (0.8s) and failed before the change (more than 20s).

- [x] 2.3 Run claims with JIT off. Document it in `docs/operations.md`. Verify `TestClaimStaysFastOnALargeTable` (`index_test.go`) passes and fails with `jit = on`.

- [x] 2.4 Store sequence followers as pending, release them on finish, sweep for missed releases, and add migration 9. Document it in `docs/guide.md`, `docs/operations.md`, and `docs/flows.md`. Verify `TestSequenceHandsOffOneAtATime` and `TestSweepReleasesAMissedSequence` (`sequence_test.go`) pass and fail without each part, and `TestClaimStaysFastOnALargeTable` passes with 180k history rows and 10k waiting sequence rows.

- [x] 2.5 Detach claims from `Stop`'s cancellation. Document it in `docs/guide.md`. Verify `TestStopDuringClaimLosesNoJobs` (`lifecycle_test.go`) passes six runs in a row, and lost 16 and 40 jobs in two of three runs before the change.

## 3. Coverage

- [x] 3.1 Add `FuzzSigningFieldsAreUnambiguous` and `FuzzSequenceKey` behind `CLEAT_NO_DB=1`. Verify each runs 2 minutes without failure.
- [x] 3.2 Add edge-case tests (`validation_test.go`), unique insert race, pause under load, checkpoints across attempts, and production rotation under load. Verify they pass twice in a row.
- [x] 3.3 Add `TestStressInvariants` behind `CLEAT_STRESS=1`, and document the long checks in AGENTS.md. Verify a 15-minute run passes every invariant (215,222 jobs, 14,641 workflows, 1,721 cancels, client restarted every 7s).

## 4. Integration

- [x] 4.1 Run `gofmt -l`, `go vet ./...`, `go test -race ./...`, and `go test -count=2 ./...`. Verify all succeed.

## Workflow follow-up

- Archive with `openspec archive tighten-arguments-and-lifecycle --yes`.
