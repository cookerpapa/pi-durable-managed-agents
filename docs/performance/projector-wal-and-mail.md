# Projection stalls and notification contention

Measured 2026-12-18 on [902be62](https://github.com/cookerpapa/pi-durable-managed-agents/tree/902be62b25962d1d58279db05687748900de9d9e), following the [two-disk comparison](projector-two-nvme.md). All changes were confined to disposable clusters. The measurements support two distinct paths for latency. Projectors can wait for WAL writes even with asynchronous commit. Concurrent mail submissions can also queue behind the transaction sending a notification.

## Replay

The same 10,000 Session IDs replayed one new Pi Durable 1.10.0 trace of 505 commits and 25 tool results per Session. Forty producers, three local Kafka 4.1.1 brokers, three Projectors and 12 partitions ran on the same Debian 13 machine. Kafka used replication factor 3, minimum ISR 2, acks=all and zero linger. The driver ran renewals, sandbox admission queries and 100 extra active-Session mail submissions per second for 90 seconds. The model, running Harnesses and Guests were simulated by the trace.

Each run started with a fresh database from the same template. Prior replay databases were removed. PostgreSQL 17.12 used 128 MiB shared buffers, 4 MiB WAL buffers, max_wal_size of 12 GiB and checkpoint_timeout of 300 s unless noted. The local service has a different max_wal_size. Projection used asynchronous commit, mail and renewal used synchronous commit. Full-page writes and fsync remained enabled. PG data, Kafka and WAL shared the primary NVMe unless specified. This host has a Ryzen 9 7945HX and 32 GiB RAM. The CPU frequency policy ceiling read 3.6 GHz during testing.

Times below are milliseconds. Each successful replay checked all 5,050,000 partition positions, 250,000 tool results, 10,000 settled original Turns, 9,000 queued successors and zero open drafts. ACK ends at the Kafka delivery callback. PG ends when the projection transaction returns. Both start at the Producer call, excluding the generator's own queue. Full timing includes warmup and drain. Peak lag is sampled approximately once per second.

| Run order | Change from baseline | ACK p95 | PG p95 | PG p99 | Peak lag | Last ACK to caught up |
|---|---|---:|---:|---:|---:|---:|
| 1 | Baseline | 59.02 | 4,046.40 | 5,872.36 | 162,856 | 4,311.19 |
| 2 | Autovacuum off for this replay | 57.45 | 487.33 | 1,142.48 | 41,137 | 1,201.29 |
| 3 | 2 GiB shared buffers | 49.51 | 1,264.74 | 1,668.00 | 81,440 | 58.71 |
| 4 | Repeat baseline | 59.70 | 1,297.59 | 7,838.27 | 91,961 | 7,530.11 |
| 5 | WAL alone on the second NVMe | 48.25 | 55,462.21 | 58,535.96 | 1,819,476 | 39,404.16 |

Run 5 exceeded the simulated renewal horizon. The driver stops renewing just before the end of its send schedule, and no fence publisher ran. A sample during drain found 3,381 expired leases. The [real Worker](../../src/session-worker.ts) keeps tracking renewal while checking settlement. This run measures storage overload. It cannot establish handoff behavior or sustainable concurrency.

Two additional runs used 2 GiB shared buffers and a 60 s checkpoint timeout. Both stopped at the unchanged **5 s mail pool acquisition timeout**. With everything on one drive the first timed checkpoint started at +18.6 s and the last sample at +66.4 s showed 181,309 outstanding records. With Kafka alone on the second drive it started at +15.9 s and the last sample at +34.2 s showed 95,582 outstanding. The first backlog in each case predated the checkpoint. Neither run has complete latency percentiles. The timing implicates concurrent write pressure but does not isolate checkpointing as the sole cause.

## What stalled

- In the second baseline, transaction completions from +100 to +105 s covered 13,056 records, or 2,611/s. There was a 1.57 s gap between successive returns. Of 206 active backend samples in the bulk projection SQL, 180 waited on `LWLock:WALWrite`. A vacuum of `pi_durable.tasks` overlapped this period. In 17 samples an autovacuum backend observed in `IO:WalSync` was also seen in the Linux [request queue throttle](https://github.com/torvalds/linux/blob/v6.12/block/blk-rq-qos.c#L215-L265). There were no notification lock waits in that interval.
- The first baseline showed substantial lag before a vacuum of Tasks. With autovacuum paused the run still reached 41,137 outstanding records. Disabling maintenance for a short diagnostic run cannot replace [routine vacuuming](https://www.postgresql.org/docs/17/routine-vacuuming.html).
- In the two baselines, client backends averaged 67,083 and 60,992 normal-context page writes/s. With 2 GiB they averaged 770/s, and evictions fell from 88,770 and 80,886/s to 878/s. An explicit checkpoint after the 2 GiB run still wrote 219,292 buffers in 3.48 s. No checkpoint ran during the five complete replays. Some work was deferred.
- An async commit permits the transaction to return before WAL flush. It still needs WAL space, and [flushing permanent dirty buffers](https://github.com/postgres/postgres/blob/REL_17_STABLE/src/backend/storage/buffer/bufmgr.c#L3651-L3681) can force WAL first. PG wait samples distinguish a backend waiting for the write lock from one waiting for an I/O operation. See [WAL configuration](https://www.postgresql.org/docs/17/wal-configuration.html) and [PG statistics](https://www.postgresql.org/docs/17/monitoring-stats.html). Samples are approximate, counters refresh with a delay, and kernel wait channels were read just after each PG sample.

Moving WAL alone produced a mean WAL sync time of 7.10 ms over the replay, versus 3.98 and 3.58 ms in the baselines. In the 90 s window the second drive placement sustained 29,891 projected records/s against 49,059 incoming. Device identity changed with placement. Independent temporary file tests on both filesystems gave a median fdatasync near 1.94 ms for 8 KiB writes. After the test services stopped, both drives sustained 50 MiB/s in two paced trials. Each trial wrote 512 MiB per drive concurrently with a sync per 256 KiB. The p95 sync times were 2.61–2.64 ms on the first drive and 2.32–2.61 ms on the second. These controls do not reproduce the database workload or explain the full difference.

## Active mail and NOTIFY

In runs with a distinct application name for mail, the object waits at commit were associated with mail. The observed lock was AccessExclusiveLock on class 1262, object 0. This matches [PostgreSQL's pre-commit notification serialization](https://github.com/postgres/postgres/blob/REL_17_STABLE/src/backend/commands/async.c#L849-L868). For example, during run 3 one mail transaction sampled in WAL sync blocked nine others. In the same interval the insert-to-write gap stayed close to the 4 MiB WAL buffer size.

We isolated the [active mail transaction](../../src/tenant-control.ts) with 1,200 already claimed Sessions, ten concurrent clients and a separate PG listener. Each round wrote 1,200 distinct letters, in forward and reverse variant order. The control and experimental paths all retained synchronous submission, access checks, idempotency and Worker wake hints. Only the timing of `pma_session_changed` varied. The alternatives queued it on a separate connection after commit. All expected rows and distinct listener payloads were verified.

| Session refresh hint | Mail p95, ms | Listener p95, ms | Hint statements or inline invocations per round |
|---|---:|---:|---:|
| Inside mail transaction | 21.99–24.28 | 22.03–24.26 | 1,200 inline |
| After commit, individual | 5.02–7.05 | 6.05–7.59 | 1,200 |
| After commit, 10 ms batches | 4.66–4.96 | 13.59–14.34 | 45–48 |

Both measurements start at submission. Listener timing excludes SSE and rendering. With one sender and 25 ms spacing the three mail p95s were 4.42, 4.37 and 4.29 ms respectively. The batched listener p95 rose to 14.09 ms. This isolated control does not prove the mixed-load timeouts would disappear.

## First hint and burst coalescing

Follow-up measurement on the implementation of [the post-commit notifier](../../src/session-wake-notifier.ts), compared with 0086c2e. Each arm sent 1,200 distinct letters to already claimed Sessions at concurrency ten. We ran the two arms in both orders and verified each committed letter and matching PG listener payload. This control exercised the actual notifier, including the independent Worker wakes on its single connection.

| Variant | Submission p95, ms | Listener p95, ms | Web hint SQL per 1,200 letters |
|---|---:|---:|---:|
| Previous inline notification | 25.04–26.01 | 25.05–26.05 | 1,200 inline calls |
| First hint promptly, then coalesce for 10 ms | 5.91–5.92 | 13.89–14.27 | 50 statements |

Each Session ID remained a separate PG notification. A single sender with 25 ms spacing had submission p95 of 4.49 ms before and 4.46 ms after. Listener p95 was 4.53 and 5.97 ms respectively. This isolates submission and listener performance. It does not measure browser rendering or the end-to-end overload cases above.

A second test connected two SSE viewers through independent API processes. The sender was killed just after the database commit and before queuing either hint. The other connection received the pending letter on its original SSE stream after 14.1 seconds. Retrying with the same request key returned the existing letter. The [heartbeat repair](../../src/session-events.ts) also handles an active Session without an assigned Worker.

With 240,000 historical mailbox rows and 7,120 pending letters, a warm metadata pass over 1,200 Sessions used five queries and read 4,234 pending rows. Across 40 measured passes, the median was 9.05 ms and p95 was 10.07 ms. The plan used the existing partial index on pending and sending mail. This measurement covered fetching and grouping metadata. It excluded transcript reads and SSE delivery.

The [WAL source study](wal-sources.md) measures renewal batches, Task upserts, per-index WAL and buffer sizes with the post-commit mail path.
