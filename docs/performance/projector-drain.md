# Back-to-back projection and tool settlement

Measured on 2026-12-17 against [3c2507f](https://github.com/cookerpapa/pi-durable-managed-agents/tree/3c2507fabde6e1c9e81b26bccf494566a31c6649). The earlier polling loop checked partition eligibility on the next Kafka read cycle. In a separate pre-change sample, 96% of successive batches were eligible at the previous commit. Their median wait for the loop was 9.25 ms.

After a successful commit the Projector checks that the assignment is current, the process is still running, and the next batch is ready. One asynchronous drain per partition handles successive batches until any of those checks fails. This keeps the existing 128-record limit, 8 MiB target and 50 ms window. A failed transaction exits the drain. The next assignment resumes from the PG cursor.

## Matched replay

Forty producer processes replayed 250 Sessions each from a Pi Durable 1.10.0 trace. Three Projectors shared 12 partitions with three local Kafka replicas, all in-sync replicas acknowledging, minimum ISR 2 and zero producer linger. PG 17 used 128 MiB shared buffers, max_wal_size of 12 GiB and asynchronous projection. The driver used the regular renewal schedule, real tool admission SQL and 100 additional messages per second. Model and Guest responses were simulated. The host was a Ryzen 9 7945HX with 32 GiB of memory running Debian 13.

Each 30-second sample used the same Session IDs and trace of 228 native commits with 11 tool results per Session. The full runs including warmup and drain matched 2,280,000 records by partition and offset, verified 110,000 results, finished all 10,000 original Turns and queued 3,000 successors. Publish-to-PG includes the Kafka path through the return of the projection transaction. It measures visibility on the primary, with the usual recovery rules for unflushed WAL.

| Revision and Kafka log location | Kafka ACK p95 | Publish-to-PG p95 | Worst partition p95 | PG cores |
|---|---:|---:|---:|---:|
| 3c2507f, same NVMe as PG | 45.6 ms | 422.0 ms | 562.7 ms | 5.01 |
| New, same NVMe as PG | 48.0 ms | 110.5 ms | 116.2 ms | 5.27 |
| New, temporary RAM filesystem | 48.2 ms | 118.2 ms | 123.7 ms | 5.26 |

The new revision includes both immediate continuation and the [row lock change](../adr/0009-sandbox-delivery.md). The earlier scheduling-only experiment also reduced latency. This comparison gives no independent percentage for the lock change.

## Longer storage comparison

We held the new code fixed and used a second trace of 506 commits and 25 tool results per Session. The 90-second window is defined by scheduled send times. The full run includes initial submissions and the burst of terminal writes after the measurement window. The elapsed times below run from the Producer call until PG returns. The two samples ran in sequence, first with volatile test Kafka logs and then with both stores on the NVMe.

| Kafka storage | 90 s p95 | Full p95 | Full p99 | Peak sampled lag | Last ACK to caught up |
|---|---:|---:|---:|---:|---:|
| Temporary RAM filesystem | 104.8 ms | 120.3 ms | 1.10 s | 35,583 | 1.07 s |
| Same NVMe as PG | 109.3 ms | 7.04 s | 9.32 s | 355,728 | 7.88 s |

Both runs matched all 5,060,000 records across the twelve partition cursors, 250,000 tool results, 10,000 completed Turns and 9,000 queued successors. Neither had a checkpoint during replay. Neither had a PG lock timeout in the server log. The same-disk stall overlapped a vacuum on tasks and a surge in WAL write waits. PG WAL synchronization time averaged 60 ms in one approximately two-second sample, compared with around 2.5 ms early in that run.

Putting test Broker logs on tmpfs removes physical write traffic and also changes memory pressure and persistence. The three volatile replicas would all be lost on host failure. This is a diagnostic comparison on one host. It does not establish the sustained capacity or tail latency achievable with separate durable devices. The 90-second figure alone misses the worst stall.

## Verification

The scheduling tests hold a Kafka read open while the current transaction completes, exercise expired and young partial batches, and interrupt a drain on rollback, revocation and shutdown. The database tests cover late replies on commit and rollback, concurrent renewals and the Stop/settlement interleaving that previously deadlocked with two shared readers. Run the following with a disposable PG instance and three test brokers.

```sh
npm test -- test/projector-drain.test.ts test/scheduling-liveness.test.ts test/kafka-projector.test.ts test/kafka-recovery.test.ts
```

See the [follow-up with two physical NVMe devices](projector-two-nvme.md) for persistent storage comparisons and the effect of concurrent database maintenance.
