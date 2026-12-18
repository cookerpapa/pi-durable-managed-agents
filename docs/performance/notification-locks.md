# Notification locks and partition retry

The [continuation run](sustained-mixed-load.md) had a 15-second interval of severe IO waits, lock timeouts and consumer restarts. Lock tracing started after that event. A later sample identified a transaction in WalSync blocking a waiter on class 1262, object 0. The evidence supports a blocking mechanism but cannot identify the first holder during the long stall.

PostgreSQL [serializes notification writers](https://github.com/postgres/postgres/blob/REL_17_12/src/backend/commands/async.c#L852-L868) across channels. A transaction may acquire the notification lock during COMMIT and retain it while flushing WAL. An unrelated asynchronous projection that needs to emit a hint can then exceed its lock timeout. The owner of a queued Turn, the new lease, and the web refresh were previously committed together.

## Measurement

We traced the roles separately using PostgreSQL 17.12, three local Kafka 4.1.1 brokers and the [mixed-load driver](../../test/mixed-load/README.md). Each sender used its role as application_name and PG options enabling trace_notify and debug1 server logging in a disposable database. We matched Async_Notify and PreCommit_Notify by backend and virtual transaction and checked for AtCommit_Notify. The table counts transactions with an assigned XID at PreCommit_Notify. This distinguishes the business writes here from a separate notification query. It does not measure the number of WAL flushes.

| Measurement | Before, 877243f | After |
|---|---:|---:|
| Kafka records in the measurement | 78,243 | 78,232 |
| API notification transactions already holding an XID | 583 | 6 |
| Worker notification transactions already holding an XID | 270 | 0 |
| All notification calls, all roles | 4,219 | 4,206 |
| All notification transactions, all roles | 3,151 | 2,985 |
| Projector transactions with notifications | 1,136 / 11,150 | 1,101 / 11,116 |

The six remaining API transactions also carried Stop hints. The final run delivered all 108,957 publications including warmup and drain. All 8,789 tool proposals had results. No duplicate Guest keys, runtime errors or local lock retries were observed. The aim was to remove contention from admission. This short trace cannot establish an improvement to long-run throughput or tail latency.

```sh
node test/mixed-load/run.mjs --sessions 256 --slots 256 --workers 1 --projectors 2 \
  --seed baseline --history growing --late-replies --warmup 20 --seconds 75 --out /tmp/pma-notify
node test/mixed-load/report.mjs /tmp/pma-notify
```

## Failure checks

A separate test delayed a synchronous transaction using an intentionally unavailable synchronous replica in a disposable PG cluster. The ordinary benchmark uses no synchronous replica. Separate Sessions exercised claims, idle and busy mail, renewal and Stop while the same seven kinds of batches entered the actual projection adapter. Ordinary entries and ordinary tool results could proceed. Before the change, a delayed claim or idle admission also held the notification lock, causing two-second timeouts for mail adoption, Turn completion, platform commands, fences and a batch that combined unrelated text with a receipt. The new claim and admission paths let all seven commit. Stop still provides a controlled way to exercise a notification lock timeout.

In a two-partition Kafka test the first partition receives a batch with a receipt and another Session's text. The second receives 188 ordinary entries, one every 20 ms. Delay the other Session's synchronous commit for about 2.9 seconds. Check the batch, offsets, notifications and the longest interval between successive commits on the ordinary partition. All runs finished with 190 entries and the input adopted.

| Held transaction | Longest gaps in three trials, ms | Local retries per trial | Consumer reconnects per trial |
|---|---|---:|---:|
| Old claim | 482.50, 478.68, 428.91 | 0 | 1 |
| New claim | 69.58, 73.42, 69.26 | 0 | 0 |
| Stop after the change | 71.99, 72.14, 73.30 | 1 | 0 |

The normal path still shares the consumer's memory and input limits. An extended partition outage can fill that queue and slow other reads. The change addresses assignment restarts from confirmed PG lock timeouts. A lost commit response still requires full recovery.

## Which notifications stay in projection?

Keep placement, settlement, handoff and platform command notifications in their PG transactions for now. The placement receipt includes the entry ID expected by a live reader. Repair of pending mail alone cannot reconstruct every missed event. Owner checks and periodic command scans already cover some other lost hints, but critical state transitions often share a batch with another notification. Moving just one of those hints would leave the same lock in that transaction. Keep Stop and access revocation on their immediate paths. No additional durable queue is introduced.

See [decision 11](../adr/0011-post-commit-session-hints.md) for the cutover and [the Kafka integration test](../../test/kafka-projector.test.ts) for inducing a real PG lock timeout while the other partition progresses.
