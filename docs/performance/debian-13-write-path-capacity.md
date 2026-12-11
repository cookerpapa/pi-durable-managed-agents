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
