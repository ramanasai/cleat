# AGENTS.md

Instructions for coding agents working in this repository.

## What this is

`github.com/ramanasai/cleat` is an in-process PostgreSQL job queue for Go 1.27.4. The public package is the module root. Implementation lives in `internal/core`. Read `README.md` before changing behavior, then `docs/guide.md`, `docs/protection.md`, and `docs/operations.md`. Live behavior contracts are `openspec/specs/`.

`research/` is gitignored. Do not copy names, schemas, SQL, or protocols from that folder into any file that can be committed.

## Layout

| Path | Role |
| --- | --- |
| `api.go` | Public types and function wrappers. Methods on aliased types are already promoted. A new exported function needs a wrapper here. |
| `doc.go` | Package comment. Keep the algorithm names accurate. |
| `internal/core` | Client, SQL, and tests. One file per concern: insert, control, claim, run, query, periodic, sequence, concurrency, batch, workflow, dead letter, checkpoint, maintenance, wake, and crypto. |
| `internal/canon` | Canonical JSON for sealing and uniqueness. |
| `internal/jobstate` | Uniqueness state bitmask. |
| `internal/schema` | Embedded SQL migrations, applied in order by `cleat.Migrate`. |
| `openspec/specs` | Current contracts. Leave `openspec/changes/archive/` as history. |
| `examples` | Runnable programs. They delete rows of the kinds they use. |

Schema objects use the `cleat_` prefix. Do not add a second database driver, a web UI, or a non-Go client unless the task asks for it.

## Crypto

The zero `Profile` is production and must fail closed without a current ML-KEM key and an ML-DSA-65 signer. `ProfileDev` is plaintext and must be set explicitly.

The signature (`signingPayload`, version 2) covers only columns that never change after insert. Do not add a column that any code path updates, such as `scheduled_at`, `state`, or `attempt`, or every job that passes through that path will fail verification. A production test of a new path must take a job past its first attempt.

Use only the Go standard library: `crypto/mlkem`, `crypto/mldsa`, AES-256-GCM, and HKDF-SHA256. Do not add a third-party post-quantum module. Job arguments are the sealed field. `job_output`, checkpoints, signal payloads, durable schedule arguments, and partition values stay readable.

## Postgres

The caller owns the pool. The client must not close it. A working client holds one connection on `LISTEN cleat_wake`.

`Migrate` resolves `cleat_migration` through `search_path` and takes `pg_advisory_xact_lock(hashtext('cleat_migrate'))` per version. Never hard-code `public.`. The splitter in `internal/schema/migrate.go` ends a statement at a line ending in `;`, so a migration must not use `DO` blocks or function bodies.

`pgx` `Exec` runs one statement. Split multi-statement SQL. Cast enum and `timestamptz` values that appear inside `jsonb_build_object`. Times written by the client are UTC, truncated to microseconds.

Fetch uses `FOR UPDATE SKIP LOCKED`. `pending` is not fetched and retention does not delete it. A due insert notifies `cleat_wake` inside the same transaction. A future `scheduled_at` relies on the poll.

## Ownership and locking rules

These rules fix real races. Keep them when you touch the paths below.

- **Attempt fence.** Every write a worker makes after claiming (complete, fail, snooze, requeue, checkpoint), and the leader's rescue, must match `id`, `state = 'running'`, and the claimed `attempt`. Zero rows affected means the job belongs to someone else. Return without side effects: no complete callback, hooks, dead-letter copy, or reconcile. In `run.go` this is `errClaimLost`.
- **Workflow lock.** `reconcileWorkflow` starts with `lockWorkflow`, a `FOR UPDATE` on the `cleat_workflow` row. A transaction that writes a workflow task row and then reconciles must call `lockWorkflow` before the task write. The lock order is the workflow row, then task rows.
- **Reconcile until stable.** Reconcile loops until a pass changes nothing. Do not add a pass cap.
- **Claiming** is explained for users in `docs/flows.md#how-a-worker-claims-a-job`. Update that section when the claim path, the fence, or rescue changes.

## Tests

`go test ./...` from the module root. Tests use `CLEAT_TEST_DATABASE_URL` when set. Otherwise they start `postgres:17-alpine` with testcontainers, which needs a reachable Docker daemon. The suite shares one pool and truncates cleat tables between tests. Do not run those tests in parallel.

On this machine Docker runs under colima, which testcontainers does not find by default. Set:

```sh
export DOCKER_HOST=unix://$HOME/.colima/default/docker.sock
export TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE=/var/run/docker.sock
```

Without a daemon, `TestMain` in `internal/core` panics and the package reports `FAIL`, but a piped command can still exit 0. Read the output for `FAIL`. Do not report a pass because the exit code was 0 or because only `internal/canon` ran.

A test for a concurrency rule must overlap two transactions, for example by holding one open while a goroutine runs the other, and must fail when the rule is removed. Sequential tests did not catch the races fixed in `openspec/changes/archive/*-fix-workflow-and-attempt-ownership`. Use `-count=1` so results are not cached.

Longer checks, run before calling a change done:

- `go test -race -count=2 ./...`
- `CLEAT_STRESS=1 CLEAT_STRESS_FOR=2m go test -run TestStressInvariants -v ./internal/core/` runs three clients with every feature mixed and checks the invariants at the end. Add `CLEAT_STRESS_TRACE=1` to log what is still open while it drains. Run it once more with `CLEAT_STRESS_PROFILE=production`, which seals and signs every job: the dev profile never verifies a signature, so a bug in the production path is invisible there.
- Fuzz the pure functions with `go test -fuzz FuzzJSON -fuzztime 2m ./internal/canon/`, and in `internal/core` with `CLEAT_NO_DB=1` so fuzz workers do not each start a database: `FuzzSigningFieldsAreUnambiguous`, `FuzzSequenceKey`. Keep any failing input the fuzzer writes under `testdata/fuzz/`.

When you check a test by temporarily reverting a fix, back up each file first and restore it after every run, and give each run a `-timeout`. In zsh, `for f in $LIST` does not split a variable, so loop over literal names. Confirm the fixed code is back before you report.

Name a test file after the concern it covers, matching the source file where there is one: `deadletter_test.go`, `retention_test.go`, `listen_test.go`, `workflow_reconcile_test.go`. Add to an existing file when it already covers that concern. Do not create catch-all files like `fixes_test.go` or `new_test.go`.

A test that depends on the query planner needs realistic data and `ANALYZE`. On an empty table every index costs the same, so the plan proves nothing.

`go.mod` stays `go 1.27.4`. Do not add a `toolchain` line. `go mod tidy` removes one that only repeats that version.

After a behavior change, run the package tests and update the guide, operations or protection doc, and the matching spec.

## OpenSpec

Change a contract through an OpenSpec change. Do not edit `openspec/specs/` directly.

1. `openspec new change <kebab-name>`.
2. Write `proposal.md`, `design.md`, delta specs under `specs/<capability>/spec.md`, and `tasks.md` in that change folder. A `MODIFIED` requirement repeats the full requirement, including its scenarios. Each task states how it is verified.
3. `openspec validate <name>`.
4. Check a task only after its verification has actually run.
5. `openspec archive <name> --yes` once every task is checked. That folds the deltas into `openspec/specs/`.

`openspec list` shows open changes. `openspec validate --all` checks every spec.

## Assets

The logo in `docs/assets/` is generated by `docs/assets/build.py`. Run `python3 docs/assets/build.py docs/assets` after changing a colour or the shape. Do not hand-edit the SVGs. The README header picks the light or dark wordmark with `<picture>`.

## Commits

Commit only when the user asks. Never push to GitHub or any remote, and do not open pull requests. Do not commit `research/` or secret seeds. Do not put an agent co-author trailer on a commit.
