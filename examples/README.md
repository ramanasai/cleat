# Examples

[Usage](../docs/usage.md) shows the same steps in a program you can copy. Each program here is a `main` you can run against your own database:

```
CLEAT_DATABASE_URL=postgres://localhost:5432/cleat?sslmode=disable go run ./examples/dev
```

`examples/internal/run` opens that DSN and applies `cleat.Migrate`. An example deletes rows of the kinds it uses so a second run does not work leftovers. Point it at a database you can write. `sslmode=disable` fits PostgreSQL on the same machine. A connection that leaves the machine uses the parameters in [Operations](../docs/operations.md#connection). These programs are Go.

| Program | Use |
| --- | --- |
| `dev` | Plaintext insert and an in-process worker. |
| `production` | ML-KEM seal, ML-DSA signature, and loading seeds with `LoadKEMKey` and `LoadSigner`. |
| `transaction` | `InsertTx` in the invoice transaction, and a completion callback that marks it paid. |
| `insertonly` | One client enqueues. Another client works. |
| `queues` | Named queue, priority order, pause, and resume. |
| `retry` | Failure and retry, snooze, and cancel. |
| `unique` | One job per canonical arguments. |
| `periodic` | Durable schedule that inserts on leadership. |
| `sequence` | One running job per tenant, in insertion order. |
| `concurrency` | Global and local cap stored with `SetConcurrency`. |
| `batch` | `InsertMany` held until `ReleaseBatch`. |
| `workflow` | Dependency, recorded output, and a signal. |
| `workflowfail` | Failure path, status, and cancel. |
| `checkpoint` | `SaveCheckpoint` resumed on the next attempt. |
| `ephemeral` | Row deleted when the job completes. |
| `deadletter` | Discarded job copied onto another queue. |
