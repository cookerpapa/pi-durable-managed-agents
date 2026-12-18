# WAL sources, Task indexes and lease batching

Study of [b1ac66a](https://github.com/cookerpapa/pi-durable-managed-agents/tree/b1ac66a4de468347511c56111f2bae610ba6e187) on 2026-12-18. This follows the [WAL wait and active mail investigation](projector-wal-and-mail.md). Measurements used the shipped post-commit web hints in disposable databases. Production settings and indexes were left in place.

**Start with Task index costs.** In the four complete runs with the standard schema, Task upserts generated 51.2–51.7% of the WAL position advance. The whole renewal function accounted for 1.00–1.04%. Reducing Task write amplification merits testing under sustained load. The mixed runs do not establish an improvement at 10,000 concurrent Sessions.

## Comparable replays

One Pi Durable 1.10.0 recording had 496 commits and 24 tool results. Each run replayed that same recording for the same 10,000 Sessions. Forty producers, three Projectors and three Kafka 4.1.1 brokers shared one host with PostgreSQL 17.12. The host ran Debian 13 on a Ryzen 9 7945HX with a 3.6 GHz policy ceiling, 32 GiB RAM and a shared NVMe. Kafka used 12 partitions, replication factor 3, minimum ISR 2, acks=all and zero linger. PG used 128 MiB shared buffers, max_wal_size of 12 GiB, autovacuum on, fsync on and full-page writes on. The first six trials varied only wal_buffers in ascending then descending order. Worker renewal phases, background maintenance and device latency varied between runs. The isolated server retained WAL for inspection.

The driver used real projection, active user mail at 100/s, sandbox admission queries and the Worker renewal code with a 30 s lease, 10 s cadence and up to 16 renewals per group. Renewals continued through drain until settlement, unlike the earlier fixed send deadline. Model and sandbox execution were simulated. This tests the storage path without 10,000 live Harnesses.

The 90 s window excludes warmup and final writes. Timings in ms start at the Producer call. ACK ends at the Kafka callback. PG ends at the successful projection transaction return. The full PG percentiles include warmup and drain. A sampled wait share is the fraction of active bulk projection backend observations waiting on LWLock:WALWrite. The [WAL buffer counter](https://www.postgresql.org/docs/17/monitoring-stats.html#MONITORING-PG-STAT-WAL-VIEW) counts writes caused by full buffers.

| WAL buffers | Full-buffer events | ACK p95 | Window PG p95 | Full PG p95 | Full PG p99 | Peak observed lag | WAL write lock share |
|---|---:|---:|---:|---:|---:|---:|---:|
| 4 | 1,090 | 61.1 | 1,313.7 | 1,303.5 | 1,550.8 | 78,550 | 21.0% |
| 16 | 0 | 61.6 | 3,765.0 | 3,720.4 | 4,226.2 | 199,519 | 20.5% |
| 64 | 0 | — | — | Stopped | — | 260,060 | — |
| 64 | 0 | 60.1 | 546.6 | 3,773.0 | 4,333.2 | 200,136 | 19.0% |
| 16 | 0 | 64.9 | 2,099.7 | 2,166.9 | 2,600.4 | 106,082 | 18.9% |
| 4 | 647 | — | — | Stopped | — | 256,707 | — |

The 64 MiB first trial and the 4 MiB repeat stopped when the mail pool's five-second connection wait expired. Last progress samples were at +91.7 s and +21.6 s respectively. Their counts only cover the observed prefix. In each completed trial we matched all 4,960,000 offsets to projection returns across 12 partitions, 240,000 tool results, 10,000 settled original Turns, 9,000 queued successors and no outstanding drafts or sampled expired leases. No checkpoint ran during the complete replays.

16 MiB avoided full-buffer writes in both trials. WAL write lock waits and second-scale tails remained. The completed 4 MiB run had the lowest full p95. Its repeat stopped early. These few runs cannot rank settings by reliable throughput. A larger [WAL buffer](https://www.postgresql.org/docs/17/runtime-config-wal.html#GUC-WAL-BUFFERS) changes when a writer must make space. It does not remove the logged changes or synchronous flushes.

## SQL and relation attribution

Immediately after setup and before publishing the first record, the driver reset [pg_stat_statements](https://www.postgresql.org/docs/17/pgstatstatements.html) for the test database. It took per-statement deltas from that point through projection catch-up. The first run advanced the insert position by 5,597.5 MiB. The following statements have separate scopes. The outer bulk projection call includes its nested SQL and is omitted from this table. Some WAL belongs to commits, other operations and maintenance. Position differences also include alignment and WAL page overhead.

| First 4 MiB replay | WAL MiB |
|---|---:|
| Task upserts | 2,891.8 |
| Entry appends | 864.8 |
| Document revision inserts | 609.4 |
| Revision resets | 66.9 |
| Native Session counters | 379.1 |
| Draft replay locations | 328.1 |
| Record identity registration | 267.6 |
| Renewals including lock and deadline changes | 56.8 |
| Submission upserts | 18.4 |

An independent [pg_waldump](https://www.postgresql.org/docs/17/pgwaldump.html) scan of the same range counted 5,542.6 MiB of WAL records, including 445.9 MiB of full-page images. Relation filters gave the following breakdown. Relation totals include maintenance and can differ slightly from statement attribution.

| Relation | Record MiB including full-page images |
|---|---:|
| tasks | 1,319.2 |
| tasks_by_abort_requested | 253.3 |
| tasks_by_background | 253.3 |
| tasks_by_conversation | 253.3 |
| tasks_by_kind | 288.3 |
| tasks_by_status | 294.4 |
| tasks_pkey | 231.4 |

The [projector](../../src/native-projection.ts) already coalesces multiple updates of the same Task in a PG batch. Across the recording the 49 native Tasks had 268 writes. After initial creation 146 changed status and 73 changed content while retaining status. No pair of consecutive versions of the same Task had identical serialized content. Dropping those 73 on status alone would discard native state.

In the first run, 490,000 Task inserts and 2,013,633 updates remained after batching. Only 4.85% of the updates were [heap-only tuple updates](https://www.postgresql.org/docs/17/storage-hot.html). Changing indexed status, or lacking space on the page, can cause new index entries even for unchanged keys.

## Fixed Task work

Each isolated run passed all 268 Task versions for 256 synthetic Sessions through the same upsert field set and conflict action. We checked the 12,544 final serialized records after 68,608 writes. These fresh tables excluded platform triggers, used no autovacuum during the control and generated zero recorded full-page images for the measured SQL. They isolate index and layout costs. The layouts at 70% leave more space for same-page updates on newly written pages.

| Layout, primary key retained | SQL WAL MiB | HOT share of updates |
|---|---:|---:|
| All six indexes | 75.84 | 1.46% |
| Primary and full status | 49.37 | 1.46% |
| Primary and unfinished status | 47.63 | 1.46% |
| Unfinished and selective | 47.63 | 1.46% |
| Primary only | 41.52 | 7.66% |
| All six, 70% fill | 65.61 | 21.80% |
| Primary and unfinished, 70% fill | 41.79 | 21.80% |
| Primary only, 70% fill | 34.67 | 70.59% |

The active index covered `(session_id, status, id)` with `WHERE status <> 'terminal'`. The full conversation, kind, abort and background indexes were omitted in this variant. A selective variant also indexed true abort requests, true background flags and kinds outside `pi.tool` and `pi.generation`. Those extra indexes were empty on the original trace. In a separate synthetic control one task per Session carried both flags by completion and a second had an uncommon kind. The full layout generated 75.93 MiB, selective indexes generated 48.01 MiB, and selective indexes at 70% fill generated 42.02 MiB. These short controls do not measure steady-state space usage.

For a read check, one Session had 50,000 synthetic Task records, two unfinished. The table shows median server execution in ms over 20 warm EXPLAIN ANALYZE runs after four warmups. The last three lookups had no matching rows. These are query timings, excluding transfer and Harness restoration.

| Index layout | Unfinished Tasks | Three exact IDs | Recent tools | Rare kind | Abort requested | Background |
|---|---:|---:|---:|---:|---:|---:|
| All six indexes | 0.018 | 0.021 | 0.028 | 0.015 | 0.015 | 0.015 |
| Primary and full status | 0.019 | 0.020 | 0.034 | 4.336 | 3.185 | 3.299 |
| Primary and unfinished status | 0.017 | 0.020 | 0.034 | 4.123 | 3.214 | 3.282 |
| Unfinished and selective | 0.015 | 0.019 | 0.034 | 0.013 | 0.013 | 0.013 |
| Primary only | 6.359 | 0.020 | 0.032 | 3.420 | 2.581 | 2.621 |

[Cold load](../../src/kafka-storage-view.ts) needs the unfinished set. [Historical scans](../../src/storage.ts) can also filter by kind, conversation and flags. The key-only layout inspected 2,778 buffers for the unfinished query versus two with the active index. Selective indexes covered misses in this fixture. A [partial index](https://www.postgresql.org/docs/17/indexes-partial.html) requires a predicate the planner can prove. Different data distributions, prepared plans and multi-Conversation filtering still need verification before a schema change.

## Renewal control

One client invoked the real [lease function](../../src/worker-queries.sql) over the same 2,048 claims. Each group used its own synchronous transaction. After warmup, group sizes ran in both orders. The 64-claim case only changed the lab request size. The shipped limit remains 16.

| Claims per transaction | Calls per pass | SQL WAL MiB | WAL position advance MiB | Wall time s | Per-call p95 ms |
|---|---:|---:|---:|---:|---:|
| 1 | 2048 | 1.028–1.033 | 1.133–1.138 | 5.347–8.093 | 3.081–7.787 |
| 16 | 128 | 1.020–1.055 | 1.052–1.087 | 0.413–0.429 | 4.011–4.040 |
| 64 | 32 | 1.023–1.051 | 1.051–1.078 | 0.232 | 8.094–8.939 |

Grouping reduces round trips and commit records. The lease checks, locks and deadline changes still happen per Session. The single-client elapsed time excludes competition and group commit across Workers. Larger groups increased individual call latency. Keep the current deadline, ownership checks and synchronous commit. See also the [Worker scheduling study](worker-renewals.md).

## Mixed load with candidate indexes

The baseline schema uses all six indexes. Two 4 MiB trials retaining only the primary key and an unfinished status index both stopped. The first driver reported a sandbox admission failure without the underlying reason. The second hit the mail pool deadline. A third trial used 16 MiB WAL buffers, the selective indexes and 70% fill. Sandbox admission hit the five-second pool timeout. These were all single-host tests on a shared NVMe. The three candidate trials were later in the run order. These failures do not prove an index change caused a slowdown, and none supplies complete latency percentiles.

| 10,000 Session trial | Last sample in seconds | Last lag | Projection count |
|---|---:|---:|---:|
| Unfinished only, first | 44.88 | 132,194 | 2,112,318 |
| Unfinished only, repeat | 14.19 | 254,431 | 569,805 |
| Selective with 70% fill | 16.47 | 117,749 | 769,532 |

We also replayed the same trace at 2,000 Sessions with eight producer processes and 20 extra messages/s. The current layout and two selective layouts kept 16 MiB WAL buffers, three Projectors and the same admission deadlines. The index-only follow-up used a fresh test Kafka cluster on the same disk. Each completed replay verified 992,000 offsets, 48,000 tool results, 2,000 original Turns and 1,800 queued successors.

| Task layout | Task upserts | Task WAL MiB | Bytes per upsert | Total LSN delta MiB | Task table with indexes MiB | Full PG p95 ms | Full PG p99 ms | Peak lag |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Current | 251,284 | 310.1 | 1,294.2 | 801.7 | 199.9 | 70.0 | 74.9 | 529 |
| Selective, 70% fill | 253,411 | 165.2 | 683.7 | 654.7 | 137.8 | 70.3 | 138.6 | 1,632 |
| Selective, default fill | 250,940 | 168.4 | 703.7 | 656.3 | 120.9 | 68.3 | 72.1 | 549 |

Comparing the current layout with selective indexes at 70% fill, Task WAL per upsert fell by 47.2% and total log advance fell by 18.3%. PG batch coalescing changes the number of physical upserts. These are single runs and table sizes depend on maintenance timing. The measured p95 was nearly unchanged, while p99 and peak lag were higher in the candidate run. No latency improvement was demonstrated.

Relation-filtered WAL confirms where most savings came from. Task heap records fell from 127.6 to 124.6 MiB. Task index records fell from 185.5 to 42.2 MiB. The Task relation on disk grew from 103.0 to 119.3 MiB while index space fell from 96.9 to 18.4 MiB. The HOT share rose from 1.91% to only 3.18% here, much less than in the isolated upsert control.

The index-only follow-up preserved almost all the reduction at lower space cost. Task WAL fell 45.7% and total WAL position advance fell 18.1% from the current layout. Task heap WAL was 127.8 MiB and index WAL was 42.1 MiB. That result favors testing the selective indexes at default fill first. Workloads with many uncommon types, aborts or background tasks can have different costs. The index-only follow-up used a fresh broker cluster, so its small latency difference cannot be attributed solely to indexes.

Keep the 16-lease cap and measure WAL waits under sustained I/O independently. Do not interpret a zero buffer-full count as evidence that a writer never waited for a WAL flush.

The [Task index audit](task-index-audit.md) traces managed and embedded reads, compares actual admission and settlement plans and measures the impact of removing secondary indexes.
