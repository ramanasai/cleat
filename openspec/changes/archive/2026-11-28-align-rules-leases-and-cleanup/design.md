# Design

## Config rules

`publishRules` upserts each configured rule with `concurrency_source = 'config'`. It only replaces a row that has no rule or one from config, so `SetConcurrency` (`'api'`) always wins. It runs once per client, in `Start` and on the first insert. Inserts call `insertRule`, which reads the stored rule through the pool and caches it for one second, and falls back to the client's config when nothing is stored.

## Lease clock

`elect` passes NULL for the time when `Config.Now` is unset, and the SQL uses `clock_timestamp()` for `elected_at`, `expires_at`, and the expiry comparison. On success the client records `leaseUntil = started + LeaseFor`, taken on the monotonic clock before the request, and `isLeader` requires `time.Now()` to be before it. A test that sets `Config.Now` keeps its fake clock for both.

## Wait and Retry

`jobState` also returns `ephemeral AND workflow_id IS NULL`. Once `Wait` has seen such a row, a missing row means it completed. That is the only path that deletes a non-terminal row. An ephemeral workflow task is deleted when its workflow finalizes, when its outcome is unknown, so a missing workflow task still returns an error. `Retry` checks `workflow_id` first.

## Workflow retention

A data-modifying CTE deletes up to 5000 finalized workflows that have no task rows and finalized before the completed horizon, deletes their signals, and returns the count.

## Sequence keys

Each path writes the marker `value`, then the raw canonical JSON text, or the marker `missing`. Object and array values are decoded with `UseNumber` and re-encoded with sorted keys. The HMAC label changed from `arg` to `arg2`, so old and new keys never coincide.
