# Admission and projection under continuous Pi load

This experiment exercises the runtime at `3d8978d` on Debian 13 with Pi Durable 1.10.0. Both paths use the same Worker, tool admission transaction, reply store and signal. Direct PG waits for synchronous native storage. Kafka waits for producer acknowledgment and serves recent state from the Worker. Two Projectors materialize the log with asynchronous PostgreSQL commits. The comparison includes both write and read behavior.

Across 16 runs on 2026-12-13, the highest tested concurrency that met both latency targets twice was **512 active Sessions for Kafka with projection** and **384 for direct PG**. Kafka passed at 640 in a 22-second measurement and missed both targets over 50 seconds. These results describe this host and workload. They are unsuitable for a production capacity guarantee. A [later power-mode comparison](#performance-mode-follow-up-2026-12-13) reached 768 on both paths in single short runs.

The 16 runs included 3,439,387 native batches and 103,822 dispatches including ramp, warmup and drain. Every run ended with as many projected tool results as dispatches, settled submissions and no pending operations. All requested Sessions issued calls inside each measurement window.

For a breakdown by runtime version, mailbox, tool admission and signal delivery, see the [staged comparison](staged-loop-comparison.md).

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

## Performance-mode follow-up, 2026-12-13

After the operator switched the laptop to performance mode, the same 768-Session workload at `3d947c1` passed both P95 targets once on both paths. Both runs had 768 live Turns throughout and 768 distinct Sessions issuing calls. Each drained with matching commit and result counts and no unfinished operation. No application settings changed between these comparisons.

| Path | Window, s | CPU GHz | Pi batches/s | Calls/s | Commit P95, ms | Tool start P95, ms | Gate P95, ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Kafka, previous | 28 | 1.08 | 5,214 | 157.9 | 33.89 | 171.04 | 8.37 |
| Kafka, performance | 28 | 4.74 | 5,487 | 165.6 | 12.54 | 85.02 | 7.98 |
| Direct PG, previous | 28 | 1.06 | 3,955 | 121.5 | 146.99 | 657.16 | 8.73 |
| Direct PG, performance | 24 | 4.73 | 5,519 | 167.4 | 7.83 | 37.24 | 4.44 |

GHz is the median of once-per-second averages of the 32 Linux `scaling_cur_freq` readings. The laptop mode was operator-reported. Other processes briefly used about 24 logical CPUs near the end of the Kafka run. No comparable spike appeared during the PG run. The Kafka admission gate reached 359 ms at P99. The data cannot attribute that spike to a specific cause or establish which backend wins at saturation.

The Kafka Projectors applied 5,493 batches/s as estimated backlog fell from 670 to 493. Measured CPU seconds per second were about 4.3 for the brokers, 2.8 for Workers, 1.2 for PG and 0.6 for both Projectors together. Direct PG used about 4.3 for PG and 3.4 for Workers. These averages include CPU time of the measured roles, excluding unrelated processes.

We ended the high-load sweep after high sensor readings, including a Tctl peak of 102.25 °C and a Tccd1 sample of 105.5 °C. [Linux k10temp](https://docs.kernel.org/hwmon/k10temp.html) distinguishes cooling control values and chiplet sensors from a direct Tdie measurement. [AMD lists a Tjmax of 100 °C](https://www.amd.com/en/products/processors/laptop/ryzen/7000-series/amd-ryzen-9-7945hx.html). The readings do not independently establish thermal throttling. No sustained maximum was measured in this mode.

### Critical path before admission

A separate small trial timed commits between Pi's afterResponse hook and the outbound tool request. It used one Worker and five seconds of warmup. Diagnostic Node processes shared four logical CPUs. PG and the three brokers ran on the same host. The 16-Session paired measurements covered 49 starts each.

1. Pi appends the tool-calling answer and creates the tool Task in the [tool round commit](https://github.com/earendil-works/pi/blob/v1.10.0/packages/durable/src/harness/generation.ts#L1123).
2. The Task starts its call phase.
3. Pi records the execute checkpoint after validating the arguments.
4. A separate progress commit updates the running slot in pi.live. [Pi records this progress independently of the checkpoint](https://github.com/earendil-works/pi/blob/v1.10.0/packages/durable/src/harness/tool.ts#L380), so the order and number of writes completed before dispatch can vary.
5. The platform commits the [operation memo](../../src/tool-replies.ts) before submitting the request.

The 16-Session direct PG trace saw five commits and 57 client query calls per tool start, including transaction control. Mean elapsed time before sending was 18.28 ms. COMMIT responses accounted for 12.01 ms and pool acquisition for 0.14 ms. The Kafka trace at 2 ms linger averaged 14.33 ms before sending, including 13.47 ms in five sequential [writer publications](../../src/kafka-storage.ts). These measurements cover low load only.

### Producer delay experiment

In a temporary copy we changed the Worker count in [the test driver](../../test/tool-replies/capacity.mjs) to one. We changed only the producer's `linger.ms` in [the Kafka adapter](../../src/kafka-writer.ts) for the comparison. Replication, acknowledgments, projection, text progress and tool authorization were unchanged. We counted each Session's commits and timed writer publication between the model response hook and the start of submission. The 64-Session trials ran for 17 seconds after warmup with the Node processes on logical CPUs 16, 18, 20 and 22.

| Run | Linger ms | Pi batches/s | Commit P95 ms | Before submission P95 ms | Gate P95 ms | Tool start P95 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A | 2 | 463 | 3.41 | 15.66 | 3.90 | 19.34 |
| B | 0 | 466 | 0.92 | 4.58 | 4.14 | 8.57 |
| C | 0 | 466 | 0.85 | 4.81 | 4.25 | 8.41 |
| D | 2 | 465 | 3.43 | 16.73 | 4.11 | 20.28 |

All 480 timed pre-submission traces with 2 ms linger recorded five publications each. With zero linger, 373 recorded five and 105 recorded four. The independent progress write could complete after dispatch. The average sum of publication waits per trace fell from 13.6–13.8 ms to 2.7–2.8 ms. In a smaller 16-Session comparison, zero linger improved pre-submission P95 but a few slow admissions pushed overall tool P95 to 32.71 ms versus 18.03 ms at 2 ms linger.

Sampling long admissions with `pg_stat_activity` and `pg_blocking_pids` found waits on Projector transactions during warmup. The [initial partition binding](../../src/postgres-projector.ts) and [admission](../../src/tool-operations.sql) both lock the Session fencing row. We did not observe a Projector blocker during the 64-Session measurement windows. These samples identify a possible startup delay. The cause of the 768-Session tail remains unverified.

The [96-Session follow-up](tool-commit-path.md) compared producer delay, progress persistence and two alternatives to the operation memo. The shared writer now uses zero linger. The earlier runs above used the settings shown for each experiment. Sustained multi-Worker throughput, broker CPU, tool P95/P99 and backlog with the new default still need measurement on a host with adequate cooling.

## Reproduction

Use Node 24, dependencies from `npm ci`, and disposable PostgreSQL and Kafka services. Set `PMA_TEST_DATABASE_URL` to an administrative test database and `PMA_TEST_KAFKA_BROKERS` to the comma-separated test broker addresses. The test needs permission to create and drop a temporary database and topic. Run one case at a time on a host with no other load if possible.

```sh
node test/tool-replies/capacity.mjs pg 512 30
node test/tool-replies/capacity.mjs kafka 512 30
```

The last two arguments specify the number of Sessions, a multiple of eight, and the measurement duration in seconds. Optional settings are `PMA_TEST_RAMP_MS`, `PMA_TEST_WARM_SECONDS` and `PMA_TEST_REPORT`, a path for a JSON summary and progress samples. Timings are in milliseconds and list P50, P95 and P99. The `unique` count shows how many Sessions actually issued tools during the window. The `lag` array estimates initial, final and peak outstanding records. It compares Worker confirmation timestamps with samples of the PG partition cursors every 250 ms. A final consistency check runs after draining.

The driver records all Harness storage calls in its disposable Worker processes. The command, HTTP and result payloads are synthetic. The test creates and then drops a database and a Kafka topic for each run. The test HTTP listener binds to loopback only.
