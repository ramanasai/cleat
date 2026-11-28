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

Use only the Go standard library: `crypto/mlkem`, `crypto/mldsa`, AES-256-GCM, and HKDF-SHA256. Do not add a third-party post-quantum module. Job arguments are the sealed field. `job_output`, checkpoints, signal payloads, durable schedule arguments, and partition values stay readable.

## Postgres

The caller owns the pool. The client must not close it. A working client holds one connection on `LISTEN cleat_wake`.

`pgx` `Exec` runs one statement. Split multi-statement SQL. Cast enum and `timestamptz` values that appear inside `jsonb_build_object`. Times written by the client are UTC, truncated to microseconds.

Fetch uses `FOR UPDATE SKIP LOCKED`. `pending` is not fetched and retention does not delete it. A due insert notifies `cleat_wake` inside the same transaction. A future `scheduled_at` relies on the poll.

## Tests

`go test ./...` from the module root. Tests use `CLEAT_TEST_DATABASE_URL` when set. Otherwise they start `postgres:17-alpine` with testcontainers, which needs a reachable Docker daemon. The suite shares one pool and truncates cleat tables between tests. Do not run those tests in parallel.

`go.mod` stays `go 1.27.4`. Do not add a `toolchain` line. `go mod tidy` removes one that only repeats that version.

After a behavior change, run the package tests and update the guide, operations or protection doc, and the matching file under `openspec/specs/` when the contract changed.

## Commits

Commit only when the user asks. Do not commit `research/` or secret seeds. Do not put an agent co-author trailer on a commit.
