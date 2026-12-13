# Admission and projection under continuous Pi load

This experiment exercises the runtime at `3d8978d` on Debian 13 with Pi Durable 1.10.0. Both paths use the same Worker, tool admission transaction, reply store and signal. Direct PG waits for synchronous native storage. Kafka waits for producer acknowledgment and serves recent state from the Worker. Two Projectors materialize the log with asynchronous PostgreSQL commits. The comparison includes both write and read behavior.

Across 16 runs on 2026-12-13, the highest tested concurrency that met both latency targets twice was **512 active Sessions for Kafka with projection** and **384 for direct PG**. Kafka passed at 640 in a 22-second measurement and missed both targets over 50 seconds. These results describe this host and workload. They are unsuitable for a production capacity guarantee.

The 16 runs included 3,439,387 native batches and 103,822 dispatches including ramp, warmup and drain. Every run ended with as many projected tool results as dispatches, settled submissions and no pending operations. All requested Sessions issued calls inside each measurement window.

## Load

Eight Worker processes share a scheduler. Each has exactly one eighth of the requested slots and a PG pool of up to 24 connections. Every Session starts via the platform mailbox and opens a real Harness. The Worker renews 30-second leases. Each Kafka Worker has one idempotent producer. The test runs the normal fence publisher and two Projectors with six PG connections apiece.

The simulated provider produces one complete echo call followed by a streamed answer of about 196 characters at 12 simulated tokens/s. Text progress is enabled. Every fourth result has 16 KiB of base64 text. At dispatch the independent execution process puts a follow-up in that Session's mailbox, waits 50 ms and saves the simulated result through ToolReplies. Pi wakes through the usual signal path. The next follow-up goes through onYield. This closed workload slows its own request rate when latency rises. It does not measure physical Guest startup, a live model, cross-host traffic, or browser fan-out.

All processes shared one Ryzen 9 7945HX host with 32 logical CPUs, 31 GiB RAM and NVMe-backed ext4 storage. PostgreSQL 17.12 used fsync, 128 MiB shared buffers and up to 300 connections. Kafka 4.1.1 used three brokers, 512 MiB heaps, 12 partitions, replication factor three, min ISR two, acks all and 2 ms linger. The independent loopback HTTP execution service used a 16-connection PG pool.

The initial submissions are spread over 4.8 seconds. The measurement starts after all Turns are running and ten more seconds of warmup. Each lane keeps one Session working throughout the window. Drain stops sending follow-ups and waits for completion. The driver verifies accepted native sequence counts, projected positions including park markers, tool result counts, receipt settlement and no outstanding operations.

## Measurements

Use the earlier targets of commit P95 at most 20 ms and tool startup P95 at most 100 ms. Projection also needs to keep up. Commit time includes the entire Pi storage call. Tool startup runs from the model response hook to admission at the remote execution service. The gate column covers reception through synchronous authorization and dispatch. Percentiles of these spans are measured independently.

| Path | Active Sessions | Seconds | Pi batches/s | Dispatches/s | Commit P95 ms | Tool start P95 ms | Gate P95 ms | Backlog start → end |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Direct PG | 384 | 20.0 | 2778 | 84.2 | 7.44 | 35.63 | 4.84 | — |
| Direct PG | 384 | 22.1 | 2688 | 81.1 | 13.98 | 76.28 | 5.15 | — |
| Direct PG | 512 | 25.1 | 3562 | 108.2 | 25.6 | 140.83 | 5.86 | — |
| Direct PG | 640 | 25.1 | 4225 | 127.6 | 87.27 | 492.66 | 7.2 | — |
| Direct PG | 768 | 22.2 | 3865 | 108.2 | 170.46 | 951.99 | 8.33 | — |
| Direct PG | 768 | 28.0 | 3955 | 121.5 | 146.99 | 657.16 | 8.73 | — |
| Kafka | 512 | 22.1 | 3698 | 112.5 | 6.73 | 37.58 | 5.52 | 548 → 443 |
| Kafka | 512 | 42.2 | 3687 | 111.8 | 6.39 | 35.6 | 5.3 | 710 → 439 |
| Kafka | 640 | 22.1 | 4528 | 136.9 | 11.99 | 61.86 | 6.45 | 631 → 715 |
| Kafka | 640 | 50.0 | 4518 | 137.1 | 25.2 | 143.51 | 7.8 | 241 → 553 |
| Kafka | 768 | 22.1 | 5486 | 167 | 21.36 | 122.27 | 6.99 | 540 → 958 |
| Kafka | 768 | 35.1 | 5070 | 152.1 | 39.73 | 187.46 | 9.39 | 4472 → 834 |
| Kafka | 768 | 28.0 | 5214 | 157.9 | 33.89 | 171.04 | 8.37 | 3309 → 795 |
| Kafka | 1024 | 28.1 | 6507 | 198.2 | 57.49 | 273.56 | 10.27 | 8649 → 950 |
| Kafka | 1024 | 28.1 | 6138 | 186.5 | 73.37 | 358.25 | 13.15 | 24914 → 1059 |
| Kafka | 1536 | 22.1 | 7061 | 212.2 | 105 | 449.82 | 26.19 | 52284 → 15368 |

In the 512-session trials each tool cycle accounted for about 33 Pi batches. Both modes synchronously admit one operation and save one reply, alongside control writes for mail and leases. In direct mode each native commit waits for PG. In Kafka mode those calls return after Kafka acknowledgment, and the Projector groups writes across Sessions. In the first matched 512 comparison, the P95 from the model hook to sending the request after the operation memo was 32.16 ms with Kafka and 134.87 ms with direct PG. The P95 from sending that request through admission was 6.62 and 7.14 ms respectively.

At 1,536 Sessions the projection queue shrank as the loops themselves slowed down. The system drained successfully but tool P95 exceeded 400 ms. Draining alone does not establish responsive capacity. This full workload also includes more steps than the [earlier storage benchmarks](debian-13-write-path-capacity.md), which omitted remote admission, durable reply delivery and repeated platform mail.

Repeated rows are independent runs. The host had concurrent desktop activity, including bursts of unrelated CPU use around the first 768-session trials. Reported CPU frequency changed substantially with load. During both the direct 640-session run and the longer Kafka 640-session run it dropped from around 4.4 GHz to around 1 GHz. The 28-second 768-session pair ran at about 1.1 GHz. These observations do not identify a single cause of the latency variation. The 35-second Kafka trial also included two Worker handoff markers. Its initial batch-only count check flagged the two extra offsets. The saved Worker counters verified both parks, and the driver now counts them explicitly.

## Reproduction

Use Node 24, dependencies from `npm ci`, and disposable PostgreSQL and Kafka services. Set `PMA_TEST_DATABASE_URL` to an administrative test database and `PMA_TEST_KAFKA_BROKERS` to the comma-separated test broker addresses. The test needs permission to create and drop a temporary database and topic. Run one case at a time on a host with no other load if possible.

```sh
node test/tool-replies/capacity.mjs pg 512 30
node test/tool-replies/capacity.mjs kafka 512 30
```

The last two arguments specify the number of Sessions, a multiple of eight, and the measurement duration in seconds. Optional settings are `PMA_TEST_RAMP_MS`, `PMA_TEST_WARM_SECONDS` and `PMA_TEST_REPORT`, a path for a JSON summary and progress samples. Timings are in milliseconds and list P50, P95 and P99. The `unique` count shows how many Sessions actually issued tools during the window. The `lag` array estimates initial, final and peak outstanding records. It compares Worker confirmation timestamps with samples of the PG partition cursors every 250 ms. A final consistency check runs after draining.

The driver records all Harness storage calls in its disposable Worker processes. The command, HTTP and result payloads are synthetic. The test creates and then drops a database and a Kafka topic for each run. The test HTTP listener binds to loopback only.
