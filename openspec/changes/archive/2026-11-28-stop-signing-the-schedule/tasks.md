# Tasks

## 1. Signature

- [x] 1.1 Sign new rows with the version 2 payload, which leaves out the schedule and length-prefixes each field. Verify `TestProductionJobSurvivesReschedule` (`protect_test.go`) passes for retry, snooze, rescue, and `Retry`, and fails when the schedule is signed again.
- [x] 1.2 Verify version 2 and fall back to version 1. Verify `TestVersion1SignatureStillVerifies` (`signature_test.go`) passes, and an old row fails once its schedule moves.
- [x] 1.3 Keep the shifted-boundary rejection for version 1 rows. Verify `TestControlCharactersCannotShiftTheSignature` passes, and that version 2 signs the two splits differently.
- [x] 1.4 Document the payload and the upgrade effect in `docs/protection.md` and AGENTS.md. Verify the unsigned-column list includes `scheduled_at`.

## 2. Coverage

- [x] 2.1 Add `CLEAT_STRESS_PROFILE=production` to `TestStressInvariants` and fail on any verification failure. Verify a 2-minute production run passes, and a 30-second run with the schedule signed fails (1,326 verification failures).
- [x] 2.2 Run `gofmt -l`, `go vet ./...`, `go test -race ./...`, and `go test -count=2 ./...`. Verify all succeed.

## Workflow follow-up

- Archive with `openspec archive stop-signing-the-schedule --yes`.
