# Projector replay with two physical NVMe devices

Measured 2026-12-18 on the Ryzen 9 7945HX Debian 13 host with 32 GiB RAM. A [previous run](projector-drain.md#longer-storage-comparison) compared shared storage with temporary Kafka logs in RAM. This time both placements used persistent ext4 filesystems. PG data and WAL stayed on nvme1n1. Kafka used the same disk or an existing test partition on nvme0n1. Only the active test cluster received the replay.

## Load and timing

Each run used the same 10,000 Session IDs and a new Pi Durable 1.10.0 trace with 495 commits and 24 tool results per Session. The previous study used 506 and 25. Forty producers each replayed 250 Sessions to three local brokers with 12 partitions, replication factor 3, acks=all, minimum ISR 2 and zero linger. Three Projectors projected batches of up to 128 records into PG 17 with asynchronous commit, fsync and full-page writes on, 128 MiB shared buffers and max_wal_size of 12 GiB. The driver also ran Worker renewals, sandbox admission SQL and 100 additional mailbox submissions per second during the window.

The model, Guest and 10,000 Harnesses were simulated by replay. This measures the Session write path. Platform command execution was exercised separately by the integration suite. The first two pairs used the same sandbox path before the last platform validation changes. Each run verified all 4,950,000 partition positions, 240,000 results, 10,000 completed original Turns and 9,000 queued successors. No checkpoint ran during replay.

Times below are milliseconds. ACK measures Producer call to Kafka delivery report. PG measures the same start until the corresponding projection transaction returned on the primary. It includes Kafka latency and excludes waiting in the load generator before invoking the Producer. The 90-second window groups records by scheduled send time. Full timing includes warmup and the trailing burst of 361,402 records. Backlog is the sampled maximum across all partitions.

| Run order | Kafka disk | Full ACK p95 | 90 s PG p95 | Full PG p95 | Full PG p99 | Peak backlog | Final ACK to caught up |
|---|---|---:|---:|---:|---:|---:|---:|
| A1 | Separate | 41.6 | 93.5 | 95.2 | 123.8 | 7,046 | 59.9 |
| A2 | Shared | 45.9 | 100.6 | 101.2 | 126.9 | 5,074 | 60.5 |
| B1 | Shared | 46.6 | 100.7 | 101.1 | 125.5 | 4,468 | 61.5 |
| B2 | Separate | 53.3 | 4,769.3 | 4,687.9 | 5,285.2 | 252,969 | 56.9 |
| C1 | Shared | 47.5 | 102.1 | 5,107.4 | 7,154.3 | 260,802 | 4,461.4 |
| C2 | Separate | 44.9 | 98.6 | 99.3 | 127.4 | 5,030 | 61.4 |

## Interpretation

The first two pairs reversed run order. Old replay databases were still present. In B2 a previous database was under automatic vacuum while the primary device slowed. In the worst roughly two-second sample its average write time reached 157 ms. The backlog peaked about 24 s into the window and drained well before the end. This is evidence of a storage stall even with separate devices. The contribution of the previous vacuum is uncertain.

Before each run in C we dropped all previous replay databases, checkpointed the test cluster, flushed both filesystems and let the machine settle. Autovacuum remained enabled on the current database. C1 slowed around the tail while vacuum scanned tasks. The worst sampled mean WAL sync was 78.5 ms and PG-device write time peaked at 92.6 ms. C2's worst mean WAL sync was 3.0 ms. In C1 the trailing PG p95 was 7,395 ms, in C2 it was 111 ms. With generator queueing included the two full PG p95s were 5,614 and 230 ms.

Device counters across the C observation periods recorded 27.7 GiB written on the PG disk in C1 and 18.7 GiB in C2, with another 9.6 GiB on the Kafka disk in C2. These are host counters and include background writes. Splitting storage moves real pressure off the PG device. It does not rule out PG-side stalls or establish a fixed speedup. All brokers remained on one host. This comparison gives no multi-host durability or sustained production capacity guarantee.

A [subsequent study](projector-wal-and-mail.md) separates WAL waits, buffer eviction, timed checkpoints and the effect of sending refresh notifications in the mail transaction.
