# Design

## Where the threshold lives

The leader rescues every queue, including queues it does not work, so a threshold kept only in one client's `QueueConfig` would apply only when that client led. It is stored on the `cleat_queue` row, the same place a concurrency rule lives, and published by `publishRules` when the client starts or first inserts. A configured zero does not clear the stored value, so a client that works the queue without caring about the threshold does not undo another client's setting. `SetRescueAfter` is the way to change or clear it.

The stuck scan joins `cleat_queue` and compares `attempted_at` with `now - COALESCE(q.rescue_after_ns, leader default)`. It still reads only `running` rows, which the existing fetch index covers by state.

## Paused

`Counts` reads `paused_at IS NOT NULL` from the queue row in the same query. A queue with jobs and no queue row is never paused.

## Errors

The column defaults to `'[]'`. `scanRecord` turns an empty array into nil, so `len(rec.Errors) == 0` means there is nothing to show. A non-empty array is returned unchanged.
