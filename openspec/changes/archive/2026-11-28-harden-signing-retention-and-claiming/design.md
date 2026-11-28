# Design

## Signature fields

The payload joins fields with `\n`. Length-prefixing them would change the signature format and need a version marker on every row. Rejecting control characters in `kind` and `queue` closes the same gap without a format change: a shifted row always has a newline in one of the two fields, and the worker now refuses that row before it verifies. The other unsigned columns are documented rather than signed. Signing them would mean re-signing on every state change, and the worker does not hold signing keys in every deployment.

## Retention

The delete selects at most 5000 ids per statement and skips a row whose `cleat_workflow` is still open. A workflow finalizes when every task is terminal, so its rows become eligible then.

## One transaction per discard

`failJob` and `rescueOne` open a transaction, take the workflow lock when the job is a workflow task being discarded, apply the fenced update, write the dead-letter copy, reconcile, and commit. Hooks run after commit.

## Partition-aware claim

`lockCandidates` takes the ids already seen and the (kind, partition) pairs found full. Each round excludes both. The rounds stop when nothing new is found, nothing was refused, the rule is not partitioned, or after 8 rounds. Rows locked in earlier rounds stay locked until the claim commits, as before.

## Listener

`listen` loops over `listenOnce` until the epoch ends, with backoff from 50ms to 5s that resets after a successful subscription. The connection stays a pool connection, so pool sizing does not change. On release it runs `UNLISTEN *` and closes the connection if that fails.
