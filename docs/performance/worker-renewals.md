# Worker lease renewals under load

On 2026-12-17 we replayed one Pi Durable 1.10.0 trace against three configurations on a Debian 13 host with a Ryzen 9 7945HX, 32 GiB of RAM, PostgreSQL 17 and Kafka 4.1.1. The baseline was [6795827](https://github.com/cookerpapa/pi-durable-managed-agents/commit/67958274f98634ae742f789e34488509a476c917).

Each run used 10,000 Sessions, 40 Producer processes, 12 partitions replicated on three brokers, three Projectors, 100 incoming messages per second and the real tool admission SQL. A driver used 40 independent renewal pools of two connections each. The first two runs staggered these pools by 250 ms, renewing each pool's 250 leases together every 10 seconds. The last two used the Worker renewal timer from claim time, with a separate starting phase per group of 250. All runs used the same 30-second leases, synchronous renewals, a 16-lease batch limit and a 12 GiB PG max_wal_size.

| Configuration | Renewal p95 | Renewal p99 | PG connections, sampled peak | Incoming records/s | Projected records/s | Lag at window end |
|---|---:|---:|---:|---:|---:|---:|
| Baseline | 1,984 ms | 2,163 ms | 114 | 49,132 | 16,159 | 1,025,168 |
| Restrict Turn scans to the requested Session IDs | 93.5 ms | 134.8 ms | 120 | 49,029 | 48,762 | 12,859 |
| Also spread batches within each Worker | 11.1 ms | 19.3 ms | 77 | 49,058 | 48,752 | 12,492 |
| Repeat | 11.2 ms | 19.7 ms | 77 | 49,046 | 48,796 | 9,841 |

Each 30-second window included 30,000 renewals. Timings start at the renewal callback and include pool waits, lock retries and PG commit. A sample of the original lock query immediately after bulk claims showed 10,000 Turn rows read and 159,984 combinations removed by the join filter. The revised plan read 16 Turn rows. Check plans before statistics catch up with a bulk transition from queued to running. The two staggered runs issued 1,922 and 1,921 renewal queries during the window. Each included 1,800 full batches.

All four runs drained 2,120,000 records across all partitions. We verified 100,000 tool results, 10,000 completed Turns, 3,000 queued successors, no active leases and no outstanding mail reservations. The run simulated model and Guest execution. It measured a short replay with shared CPU and storage. Sustained capacity with 10,000 live Harnesses remains unverified.

A separate Worker ran 256 Pi Harnesses with a simulated model and Guest, two Projectors and a real Kafka and PG path. All 1,104 lease renewals succeeded in 69 calls of 16. The median gap between calls was 625 ms, ranging from 621 to 629 ms.

Run `npm test -- test/worker-renewals.test.ts test/scheduling-liveness.test.ts` against a disposable database using `PMA_TEST_DATABASE_URL` to check scheduling, upgrades, contention, rollback and lease loss.
