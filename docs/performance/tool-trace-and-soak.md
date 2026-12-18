# Tool accounting and sustained write-path checks

Runtime [11e2c3f](https://github.com/cookerpapa/pi-durable-managed-agents/tree/11e2c3f62ced0f3673159204141baf7ffe4a0741) includes [post-commit hints and local partition retry](notification-locks.md). All runs used a single Debian 13 host with 16 physical cores, 32 threads, 32 GiB of RAM, Node 24.18, Pi Durable 1.10.0, PostgreSQL 17.12 and Kafka 4.1.1. Workload changes were confined to the test processes.

## Stop boundaries

The [original eight-Worker run](sustained-mixed-load.md#worker-scaling-on-one-host) recorded 56,638 proposals and 56,637 terminal tool results. Reading the original trace again reproduced the count failure and all three Stop timelines. That archive lacks per-Task and per-call identities, so it remains unverified.

The [identity checks](../../test/mixed-load/README.md#tool-acceptance) follow the synthetic proposal through the assistant Entry, pending Task, terminal Task and result Entry. The simulated Guest records the operation's unique fixture key. The counts include warmup and accelerated drain. The two eight-Worker measurements each used 2,048 parents, 256 fixed slots per process, two Projectors, a 12-second ramp, 15-second warmup and 60-second measurement. The simulated model and Guest share the host with the application.

| Trial | Proposed | Task created | Formal results | Platform tasks | Guest starts | Outcome |
|---|---:|---:|---:|---:|---:|---|
| Controlled Stop | 51 | 38 | 38 | 0 | 29 | Passed |
| Eight Workers, first retest | 56,463 | 56,463 | 56,463 | 408 | 56,054 | Failed, one unexplained dispatch |
| Eight Workers, dispatch instrumentation | 56,601 | 56,601 | 56,601 | 408 | 56,193 | Passed |
| 30-minute continuations | 152,184 | 152,184 | 152,184 | 52 | 152,132 | Passed |

In the controlled experiment, the synthetic driver sent real Stop requests to eight of ten inspection Sessions. Four received Stop while the simulated model held completion of a response with proposed calls for 800 ms. For another four, the benchmark held return of the confirmed pending-Task write to Pi for 800 ms. Thirteen proposals never became Tasks. Nine Tasks ended with errors before reaching the Guest. The remaining 29 had a single Guest start each. No timing data from this experiment contributes to the throughput comparisons.

The first eight-Worker retest caught an edit for which Stop was requested about 19 ms after the model finished. Pi created Task 77 for assistant Entry 76. It returned error Entry 78 with a completed Task and the run was interrupted. There was no Guest record. Completion of a tool function permits an error result, including a refusal before execution. The initial trace had no independent evidence of that decision. The report still fails it.

The final instrumented run added a dispatch observer in the benchmark. It saw no pre-Guest cancellations, so it cannot retroactively identify the missing decision. Automated tests exercise both refusal paths with SessionJobs. The two runs saw 8,063 and 8,067 publications/s respectively, with Guest start p95 of 231 and 225 ms. These short samples cannot establish a performance difference.

## 30-minute continuations

Use the [sustained command](../../test/mixed-load/README.md#sustained-continuations). Both runs used one Worker with 256 slots, identical seeded profiles and history order, late-reply injection, three Kafka replicas, two Projectors and the same device for PG and Kafka. The rerun tracked locks and WAL timing from startup. The write path depends on the actual disk conditions. The rates below exclude warmup and accelerated drain.

| Measurement | Prior run at 5426d55 | Retest |
|---|---:|---:|
| Publications/s | 1,028.9 | 1,031.3 |
| Pi commit p95 | 4.71 ms | 4.58 ms |
| Simulated Guest start p95 | 32.96 ms | 32.34 ms |
| Publication to PG return p95 | 62.65 ms | 62.49 ms |
| Publication to PG return p99.9 | 6,118.85 ms | 68.29 ms |
| Maximum publication to PG return | 11,180.42 ms | 385.26 ms |
| Sampled peak Kafka lag | 4,099 | 110 |
| PG lock timeout errors | 25 | 0 |
| Projector runtime error reports | 6 | 0 |
| Mean Worker CPU, logical cores | 0.839 | 0.843 |
| Peak Worker RSS | 2,992 MiB | 2,998 MiB |

The retest crossed six checkpoint starts and five completions. It recorded 2,088 compaction Entries. Across the whole run 282 Sessions completed 14,550 Turns. All 1,887,054 published positions matched, with no duplicate Guest keys, refused commits, local projection lock retries, unexpected handoffs or outstanding work after drain. Of 143 tool error results, 142 coincided with deliberately delayed Bash responses at the timeout boundary and one coincided with Stop. Timing alone cannot establish causality.

The original 15-second disturbance did not recur. The isolated [notification lock experiment](notification-locks.md) demonstrates the change in failure behavior under a controlled delay. One retest cannot establish an improvement of the same magnitude in production.

## Fifteen minutes of scheduled writes for 10,000 Sessions

**The host did not sustain the requested rate.** The first five minutes were close to the target. A backlog of almost three million records remained at the last sample inside the 900-second measurement. A further 3.8 million scheduled records had yet to be confirmed by Kafka. All writes eventually reached PG.

The isolated replay retained the initial native tables and the first 902 seconds after warmup from the 256 parents in the continuation run. It copied histories, changed the destination Session and first mail identity, and replayed 958,154 source records across 10,000 new Sessions. A stagger of up to two seconds separated copies. The steady interval covered seconds 2 through 902. Each of 40 sender processes owned a separate idempotent Kafka producer and serialized its own 250 timelines per Session, awaiting the preceding ACK. The two ordinary Projectors consumed 12 partitions. The brokers had replication factor three and minimum ISR two. The sender measured schedule slippage before issuing each write.

The test pinned senders to logical CPUs 16–31. Projectors used 12–13 and 14–15, on separate physical cores. PG and the brokers shared 0–11. The 32 GiB test machine hosted other processes. The two NVMe devices held the temporary PG data and Kafka data separately. PG used 128 MiB of shared buffers, 12 GiB max WAL, five-minute checkpoint timeout, fsync and autovacuum. Six checkpoints began during measurement.

Count each write by its scheduled time, observed delivery callback or PG transaction return for the respective rate. The lag column is a separate sampling of the broker and PG partition positions near the end of each interval.

| Minutes | Due/s | Kafka ACK/s | PG projected/s | Last sampled lag |
|---|---:|---:|---:|---:|
| 0–5 | 40,500 | 40,493 | 40,478 | 4,198 |
| 5–10 | 40,230 | 38,251 | 33,896 | 1,304,940 |
| 10–15 | 40,290 | 29,608 | 24,005 | 2,973,531 |
| Full 15 minutes | 40,340 | 36,117 | 32,793 | 2,973,531 |

The steady window scheduled 36,305,834 writes, about 65.7 MB/s. Kafka confirmed 32,505,432 and PG projected 29,513,541 during those 900 seconds. Latencies below include late completions for the whole scheduled cohort. Percentiles are calculated separately and do not add.

| Interval | p50 | p95 |
|---|---:|---:|
| Scheduled to actual publication | 324 ms | 143.83 s |
| Publication to producer callback | 42 ms | 626 ms |
| Publication to PG return | 42.78 s | 138.59 s |
| Scheduled to PG return | 47.79 s | 238.62 s |

Two host-level effects coincided with the slow periods.

- Between approximately seconds 310 and 391, the brokers received about 39,748 records/s while projection averaged 12,076/s. A spot check during this interval showed all logical CPUs near 1 GHz. Continuous frequency logging began around second 387. It recorded recovery to 3.56 GHz around second 391 and further periods below 2 GHz around seconds 641–739 and 858–930. In the recovery interval around seconds 391–517, PG projected about 45,699/s with 40,903/s arriving.
- Average device write time computed from the Kafka NVMe's cumulative counters rose from roughly 2 ms in the first five minutes to 183 ms in the last five. On the PG device it was roughly 2 ms in both periods. These counters include other host activity. Neither the reason for the clock changes nor the source of all device latency was established. There were no projection lock retries or Projector errors.

The final Kafka confirmation arrived 177.36 seconds after the window closed. It took a further 47.60 seconds to catch up. Lag peaked at 3,423,443 after the window. Including ramp and warmup, all 37,426,522 Kafka positions were matched individually to 311,661 projected batches. The final sequence, fence, partition and initial mail checks passed for all 10,000 Sessions. Recorded counts matched 5,755,504 new Entries, including 3,014,244 tool results.

This is a write-path test. Child timelines, ongoing lease renewal, later user mail admission, model inference, platform command execution and Guest work were outside the replay. The numbers characterize this shared host. They cannot set independent service limits or establish a safe production concurrency target.
