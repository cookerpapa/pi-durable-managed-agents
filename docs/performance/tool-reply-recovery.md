# Tool replies across Worker handoff

This experiment uses Pi Durable 1.10.0 and the storage adapters at `ff3fdac`. Its [SQL](../../test/tool-replies/trial.sql) lives only in a disposable test database. The deployed Worker, scheduler, schema and Kafka protocol are unchanged.

## Delivery

The simulated tool gives the operation a stable UUID in a native Task memo before dispatch. It returns a sleep with a deadline and one signal key equal to that UUID. Pi reports no runnable work while the generation waits on the tool. The host can close and reopen the Harness in this state.

The test receiver synchronously stores the first result under `(session_id, task_id, operation_id)`. A retry with a different value reports a conflict. The receiver and terminal trigger share the Session lock so a late reply sees the committed terminal state. A reply may precede even the first projection of the Task. At a fence, a trigger discards unmatched replies while retaining replies for accepted operations. The test assumes a trusted sender supplies the original epoch, deadline and operation identity.

The replacement checks the Task memo before delivering a boolean `harness.signal()`. The signal wakes Pi. The tool reads the body from PostgreSQL when it resumes. Only projection of the terminal Task clears the pending result. A signal acknowledgment alone cannot prove that the Projector admitted this writer.

| Controlled order | Observed result |
|---|---|
| Result before sleep and before the first Task projection | First signal delivered, retry duplicate, one Tool Result |
| Harness closed when reply arrives | Replacement accepts the saved reply |
| Old signal before fence | Replacement sees a duplicate and completes |
| Old signal after fence | Old Harness reports delivery, Projector skips it, replacement accepts the saved reply |
| Timely result with a late wake | Native signal is closed. Using expiry alone reports a timeout. Looking up the accepted result returns the original answer |
| Result reaches admission after the deadline, or no result arrives | Timeout |
| Immediate PostgreSQL stop loses the asynchronous tail | Pending result and running Turn reappear together. Replaying Kafka restores one Tool Result, clears the pending row and completes the Turn |

For this trial the deadline applies when the database checks the clock under the Session lock. Tool finish time and Worker wake time can both differ from this time. The expired path acquires the same lock before looking for a saved reply. An early local timer relative to the database clock raises a test error. A production host would need to rearm it.

Each scenario made one simulated dispatch. The [recovery probe](../../test/tool-replies/recovery.ts) uses a real three-replica Kafka topic, the normal Kafka storage adapter and the batch projection code with controlled replay boundaries. It explicitly closes the Harness and forces a lease handoff. It supplies the same deadline to both Harness instances in a single test process. Model responses and tool execution are simulated. The probe does not implement automatic slot release, authorization of external effects, or recovery of a crash during dispatch.

## Receipt benchmark

Measured on Debian 13 on 2026-12-13, with Node.js 24.12.0, a local PostgreSQL 17.12 instance, `fsync=on` and synchronous receipt commits. Each round used 16 occupied connections for 4,096 independent Session receipts. Three quarters of bodies were 256 bytes and one quarter were 16 KiB. The same keys and payloads were reused across policies. The [benchmark](../../test/tool-replies/benchmark.ts) warmed each policy, rotated their order and measured four rounds per policy. Values below are medians across rounds.

| Notification policy | Receipts/s | Commit response p95 | Listener receipt p95 |
|---|---:|---:|---:|
| In the receipt transaction | 490 | 37.00 ms | 37.03 ms |
| Separate connection every 5 ms | 3,914 | 4.52 ms | 9.35 ms |
| Separate connection every 25 ms | 3,934 | 4.37 ms | 28.16 ms |
| Disabled | 3,928 | 4.35 ms | — |

Both timings start just before the client sends the receipt SQL. The listener measures delivery of the relevant Session ID. The separate publisher sends at most 96 IDs per notification. Throughput ends at the last commit response. The benchmark excludes connection checkout, Kafka projection, trigger cleanup, routing from the listener, Worker scheduling and the subsequent read of the result. These rates measure receipt admission only.

During inline notification, one connection held an exclusive object lock and 15 waited for it. PostgreSQL [serializes notification writers through commit](https://github.com/postgres/postgres/blob/REL_17_12/src/backend/commands/async.c#L852-L868). The separate publisher allows concurrent receipt commits. Its hint can be lost between commit and publication, so a real owner would need to recover outstanding rows on claim and periodically reconcile missed hints.

## Reproduce

Use a disposable PostgreSQL cluster with permission to create databases. The recovery probe also needs three test brokers and topic creation and deletion permissions. Each command creates and removes its own database.

```sh
export PMA_TEST_DATABASE_URL=postgresql://localhost/postgres
node test/tool-replies/benchmark.ts
export PMA_TEST_KAFKA_BROKERS=localhost:19092,localhost:29092,localhost:39092
node test/tool-replies/recovery.ts
```

The optional crash case uses the existing `PMA_TEST_RESTART_POSTGRES` helper contract. Set it only against an isolated cluster with no other clients. The executable immediately stops and restarts the entire cluster. The run above used a 10 s WAL writer delay and a large flush threshold. The test checks that the asynchronous tail was actually lost.
