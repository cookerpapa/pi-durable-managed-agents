# Pi Durable write-path capacity on Debian 13

Measured on 2026-12-11 against prototype revision `1823a703e5581959ddf7dc1cf4b3343fb3d0094d`.

**Kafka with asynchronous PostgreSQL projection sustained 4,608 active Pi loops and 27,343 confirmed batches/s. Synchronous PostgreSQL writes sustained 1,792 loops and 10,639 batches/s under the same latency criteria.** The observed difference was about 2.6× in both active loops and batch throughput.

## Test setup

- One Debian 13 machine with an AMD Ryzen 9 7945HX, 16 physical cores, 32 logical CPUs, 31 GiB of RAM, and NVMe storage on ext4. Worker, broker, Projector, and PostgreSQL processes shared the host. The OS imposed no CPU or memory quotas. Local clients used loopback.
- Pi Durable 1.0.0 and Node.js 24.12.0. Eight independent Worker processes ran real Pi Harnesses. A simulated model generated one complete tool call and a final answer per iteration. The loop completed in roughly 4.5 seconds at low load and produced about six native commit batches per second. A quarter of the simulated tool results included about 16 KiB of base64 text. Each run warmed up for 10 seconds before measurement.
- PostgreSQL 17.12 ran as a single instance with `shared_buffers=128MB`. In the direct path, Workers used `PostgresStorage` for runtime reads and committed each Pi batch in its own transaction with `synchronous_commit=on` and `fsync=on`. The capacity sweep used pools of 16 or 24 connections per Worker.
- Kafka 4.1.1 ran three brokers with 512 MiB of JVM heap each. The topic had 12 partitions, replication factor 3, and `min.insync.replicas=2`. Each Worker owned one idempotent librdkafka producer with `acks=all` and `linger.ms=2`. Worker socket samples showed three broker connections per producer.
- The experimental Kafka Worker kept native runtime state in memory and continued after Kafka acknowledged the batch. A separate Projector applied the records to the native PostgreSQL tables with `synchronous_commit=off`. It grouped up to 128 records per partition per transaction and used an 8 ms timer for partial batches. The Kafka-only control used the same producer workload with projection disabled.

One reported batch is one Pi Durable commit. Kafka confirmation measures encoding and sending through the producer ACK. Direct confirmation measures the storage call through the PostgreSQL COMMIT response. Tool startup uses the same timing points in both paths, from Pi receiving the complete model tool call to the simulated tool reaching execution after persisting its operation memo.

## Low-latency capacity

The comparison uses confirmation P95 at or below 20 ms and tool startup P95 at or below 100 ms. The Kafka path with projection also requires the Projector to keep pace over the measurement window.

| Write path | Active loops | Window | Confirmed batches/s | PG projected batches/s | Confirm P95 | Tool start P95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Direct PG, pool of 24 per Worker | 1,792 | 50 s | 10,639 | — | 12 ms | 60 ms |
| Kafka and Projector | 4,096 | 50 s | 24,500 | 24,497 | 15 ms | 60 ms |
| Kafka and Projector | 4,608 | 50 s | 27,343 | 27,344 | 20 ms | 72 ms |
| Kafka only, fresh broker storage | 6,144 | 45 s | 36,615 | — | 16 ms | 56 ms |

At 4,608 loops the Projector's pending count moved from 752 to 629, and Kafka ACK to PG visibility was 39 ms at P95. Tools in this experiment continued from Kafka ACK, so the projection delay was outside the tool startup path.

## Beyond the low-latency range

| Write path | Active loops | Window | Confirmed batches/s | PG projected batches/s | Confirm P95 | Tool start P95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Direct PG, pool of 24 per Worker | 2,048 | 25 s | 10,978 | — | 34 ms | 295 ms |
| Direct PG, pool of 16 per Worker | 3,072 | 25 s | 12,833 | — | 48 ms | 440 ms |
| Direct PG, pool of 16 per Worker | 4,096 | 25 s | 12,655 | — | 86 ms | 896 ms |
| Kafka and Projector | 5,120 | 25 s | 30,501 | 30,513 | 15 ms | 52 ms |
| Kafka and Projector, repeat | 5,120 | 45 s | 25,367 | 21,850 | 77 ms | 325 ms |
| Kafka and Projector | 6,144 | 25 s | 34,627 | 34,447 | 62 ms | 212 ms |
| Kafka and Projector | 7,168 | 25 s | 37,292 | 37,316 | 93 ms | 315 ms |
| Kafka only | 7,168 | 25 s | 42,081 | — | 25 ms | 74 ms |

At 2,048 direct-write loops, raising the pool from 16 to 24 connections per Worker improved throughput from 10,368 to 10,978 batches/s and tool startup P95 from 373 to 295 ms. At 3,072 loops, the same change reduced throughput from 12,833 to 12,481 batches/s and increased tool startup P95 from 440 to 556 ms. The sweep kept CPU and memory settings fixed.

The 5,120-loop Kafka repeat ended with 158,976 unprojected batches after the first 30 seconds ran near 30,000 batches/s. A 6,144-loop Kafka-only run after the extended sweep also fluctuated, reaching just 28,677 batches/s with ACK P95 of 142 ms. Host I/O wait rose and all three brokers logged heartbeat RPC timeouts during that run. The fresh-storage repeat in the first table recovered the faster result.

## Implications for deployment

The measured gain applies to the combined design. Kafka absorbs writes while the Worker advances from producer ACK, and the Projector amortizes PostgreSQL transaction overhead across multiple Pi commits. The comparison also includes memory-backed runtime reads in the Kafka experiment and database-backed reads in the direct path. Each result reflects all of those changes together.

Dedicated Kafka hosts would move broker replication and log I/O off the Worker and PostgreSQL host, reducing competition for CPU, the page cache, and the NVMe device. The production network would add a different cost to producer and replica acknowledgements. The net effect on ACK latency and sustained projection throughput requires a cross-node measurement. The 4,608-loop result is the observed low-latency capacity of the complete single-host path. The 6,144-loop Kafka-only result measures ingestion, and the higher short-run rates describe the tested workload under pressure.

## Formal Projector with bulk SQL

The follow-up used the production Worker storage and Projector on the same host, with eight Worker processes, 12 Kafka partitions, three Kafka replicas, and at most 12 PostgreSQL projection connections across all replicas. The Projector committed with `synchronous_commit=off`. The model and tool were simulated as above, with text streaming disabled and approximately 15 native commits per loop. The prototype measurements above persisted text progress and produced about 27 commits per loop.

| Active loops | Projectors | Window | Kafka confirmed batches/s | PG projected batches/s | Kafka ACK P95 | Pending start → end |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 3,072 | 1 | 35 s | 10,323 | 10,322 | 5 ms | 552 → 641 |
| 3,072 | 2 | 35 s | 10,303 | 10,302 | 5 ms | 525 → 704 |
| 4,608 | 1 | 45 s | 15,419 | 15,361 | 8 ms | 606 → 3,196 |
| 4,608 | 2 | 45 s | 15,458 | 15,452 | 6 ms | 566 → 858 |

Before bulk SQL, one Projector applied 5,721 batches/s at 3,072 loops while Kafka confirmed 10,286 batches/s. With bulk SQL it kept pace in the same load shape. At 4,608 loops the single Projector fell slightly behind and two approximately kept pace over the measured window. All four runs drained completely and verified the native commit and tool result counts.

## Pi Durable 1.10.0 upgrade check, 2026-12-12

This run checks the two storage paths under the same simulated load. It uses eight Node 24.12.0 load processes, a real Harness per Session and a single claimed Turn per loop. The model generates four characters per simulated token at 12 tokens/s, calls an echo tool, and returns a 196-character answer. One in four tool results contains 16 KiB of base64 text. The driver continues through `onYield`, so the measured loop excludes mailbox admission, scheduling, and cold start. Automatic compaction is off. The adapter delivers complete tool calls and streams text. On 1.10.0, `progress.persistWithinMs=0` keeps text checkpoints in the write stream.

PostgreSQL 17 used 128 MiB shared buffers and fsync. Direct writes used 24 connections per pool at most. Each Kafka process used one producer with 2 ms linger and all ISR acknowledgements. Three brokers, 12 partitions, replication factor 3, minimum ISR 2 and two Projectors shared the host. Each Projector used a pool of six and the native bulk projection with asynchronous PG commit. Pure draft deltas stayed in Kafka. PostgreSQL recorded the reference needed to replay them.

After 10 seconds of warmup, the driver counted accepted native batches and timed each storage call through completion. Tool start spans the model response hook through the operation memo commit. Backlog estimates subtract the sum of sampled partition positions from confirmed records. Startup may already have built up a queue. Every run drained and matched the native sequence totals, completed Turn counts and tool result counts in PostgreSQL.

| SDK | Path | Loops | Window | Batches/s | Commit P95 | Tool start P95 | Backlog at start → end |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1.0.0 at `2bdda99` | PG | 768 | 45 s | 3,705 | 83 ms | 505 ms | — |
| 1.0.0 at `2bdda99` | Kafka | 768 | 45 s | 4,474 | 4 ms | 17 ms | 2,797 → 760 |
| 1.10.0 | PG | 768 | 45 s | 4,560 | 19 ms | 112 ms | — |
| 1.10.0 | Kafka | 768 | 45 s | 4,646 | 5 ms | 22 ms | 5,784 → 857 |
| 1.10.0 | PG | 1,792 | 45 s | 9,158 | 370 ms | 2,196 ms | — |
| 1.10.0 | Kafka | 1,792 | 45 s | 9,449 | 75 ms | 356 ms | 86,614 → 1,406 |

The earlier 25-second samples at 1,792 loops returned 5,387 batches/s for direct PG and 10,242 for Kafka, with commit P95 of 408 and 57 ms. At 4,608 loops, Kafka reached 18,121 batches/s over 25 seconds with 476 ms commit P95 and 2,433 ms tool startup P95. The driver waits for each loop to complete work before issuing more. Slower loops therefore reduce offered load. Short windows, different starting backlogs and host contention limit capacity comparisons. The older capacity sweep used a different workload. The 768-loop Kafka sample met both latency targets in this run. Neither 1,792-loop sample did.

A separate Worker test used PostgreSQL, a simulated Kafka acknowledgement and delayed projection. One hundred sequential echo calls produced 906 native commits, four Harness inspections and nine local submission scans through settlement. The next Turn reused the Harness. The first tool boundary adopted the steer and the answer boundary adopted the follow-up. These are in-memory API counts, independent of PostgreSQL query counts.

For a separate cold start, the harness created 2,000 one-KiB user entries followed by two exchanges and a native compaction. A fresh Kafka-backed storage instance loaded 2,006 entry rows (2,281,092 encoded bytes) in ten SQL statements total for the snapshot, including transaction setup. The reopened Harness read one latest entry and four entries in its context range from memory. The resulting context contained the summary and excluded the old body. This was the baseline before on-demand Entry reads.

## On-demand Entry reads, 2026-12-12

A same-host comparison against `29a1a68` alternated the two storage implementations over the same projected Session. It used real PostgreSQL, simulated Kafka acknowledgements and a simulated provider. After two exchanges and native compaction the context retained four entries. Each timing starts at storage open and ends when `root.context()` returns. The database cache may be warm. The median excludes the first sample of each version.

| 20,006 historical Entries, seven samples each | Baseline | On demand |
| --- | ---: | ---: |
| Entry rows fetched through first context | 20,006 | 7 |
| Encoded Entry bytes | 22,819,314 | 2,371 |
| SQL statements including transaction setup | 10 | 12 |
| Median elapsed | 84.5 ms | 2.1 ms |

The seven rows include a two-row tail probe, one head marker and four entries in the selected range. Without a head marker the model can still need the whole Conversation, with additional page queries. Remote PostgreSQL latency will affect the tradeoff.

A separate Worker test used 2,006 historical Entries, a fresh input and 100 sequential tools with projection paused. The first model request needed two Entry queries totaling five rows (1,605 bytes). The next 100 requests and an immediate warm continuation added zero Entry queries. The counts exclude control and non-Entry queries.

## On-demand Task and Submission reads, 2026-12-12

Compared with `eb82bc2`, alternating the two implementations on the same projected Session. Each sample opened fresh Kafka-backed storage and a Pi Harness, inspected live work and submitted an input with a new request ID. The median covers 21 samples per version after two warmups, from storage open to the simulated provider receiving the first request. PostgreSQL 17 ran locally. Kafka acknowledgements and the provider were simulated. The driver bypassed platform reservations, so the new path includes a historical request lookup. These timings exclude scheduling and model generation.

| Previous activity | Tasks | Submissions | Baseline | On demand |
| --- | ---: | ---: | ---: | ---: |
| 1 tool, 1 input | 4 | 2 | 2.79 ms | 2.76 ms |
| 100 tools, 2 inputs | 203 | 3 | 3.08 ms | 2.50 ms |
| 1,000 tools, 20 inputs | 2,030 | 30 | 10.10 ms | 2.64 ms |
| 1,000 inputs without tools | 1,010 | 1,010 | 6.36 ms | 2.43 ms |

Each longer sample included ten native compactions. All previous work was settled. The 1,000-tool snapshot went from 619,422 encoded Task and Submission bytes to zero for those two tables. Other snapshot data and context reads still apply. The Worker still retains records created during the current Harness lifetime.

In a separate delayed-projection test, the Worker delivered an opening input, a steer and a follow-up without additional receipt lookups, both on a cold open with 100 tools and on a warm continuation. A retry of an older settled input used one indexed lookup, no new commit and no model request. A takeover with twelve completed parallel tools used two Task queries, one for live work and one for all twelve results. The same counts held just before and just after the parent woke.

## Running Harness memory, 2026-12-12

Compared with `ff3cc0d` on the same host. Three processes per version each ran one Worker, one Session and one Turn against an isolated PostgreSQL database. Each Turn made 600 sequential echo calls with a 60 ms delay and 64 KiB of synthetic output per call before Pi's output limits. The tests used the real scheduler, mailbox, lease renewals and partition projection, with an in-memory Kafka transport and simulated model. Projected records were removed from the test transport. The default 30-second lease renewed every 10 seconds.

The table shows medians across the three runs, measured inside call 600 before its result. MB uses decimal bytes. The process heap includes the test driver and model. It was measured with Node 24.12.0 after forced garbage collection. Local Entry bytes are the sum of serialized Entry records in the active view.

| Metric | Baseline | Background refresh |
| --- | ---: | ---: |
| Local Entries | 1,439 | 328 |
| Local Entry bodies | 31.50 MB | 7.20 MB |
| Local Tasks | 1,319 | 303 |
| Node heap used | 55.60 MB | 29.94 MB |
| Harness opens | 1 | 1 |

Each run produced 119 summaries and completed with 600 projected tool results, no outstanding tasks and no unsettled submissions. The new runs refreshed 1, 1 and 3 times. Their heap samples at call 600 ranged from 29.92 to 38.53 MB. The median of the highest samples taken every 100 calls was 38.53 MB after the change and 55.60 MB before it. Sampling misses short-lived peaks, including overlap while building a candidate. The result depends on projection keeping up and the availability of quiet intervals. It does not establish a per-Session memory limit.
