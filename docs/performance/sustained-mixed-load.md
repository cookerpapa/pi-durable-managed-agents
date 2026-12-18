# Sustained mixed workload and projection delays

The [tested runtime](https://github.com/cookerpapa/pi-durable-managed-agents/tree/5426d5503961facee0a19cf0f4c16ecc46fc8e0f) finished all work in a 30-minute continuation trial. **The trial failed its zero-error check.** A stall lasting about 15 seconds caused six Projector error reports. Both Projectors resumed from PG. The aggregate projection p95 of 62.65 ms hides a p99.9 of 6.12 seconds and a maximum of 11.18 seconds.

## Continuations

The [reproduction command](../../test/mixed-load/README.md#sustained-continuations) uses the [baseline](mixed-load.md) seed and extends the measurement to 1,800 seconds. A Worker with 256 fixed slots served 256 initial parents. Follow-on work reused the same Sessions. Team parents could be reactivated by child mail. This closed workload can slow its own arrival rate when the service slows down. It cannot establish sustainable independent arrivals per second.

On one Debian 13 host, the real Pi loop, API, scheduler, three Kafka brokers and two Projectors shared the machine with PostgreSQL 17.12. PG used 128 MiB of shared buffers, a five-minute checkpoint timeout, 12 GiB max WAL, fsync and autovacuum. Kafka and PG shared the same physical NVMe. Model responses and Guest work were simulated. The driver retained its thermal and memory guards. An auxiliary reader sampled PG statistics and database size every ten seconds. After the first incident, the test cluster logged lock waits over 250 ms and enabled WAL I/O timing. A read-only sampler inspected active waits roughly four times per second for the rest of the trial.

Each row covers a non-overlapping interval. Timings are p95 in milliseconds computed directly from calls in the interval. Guest start uses Guest arrival time. The last column is a sampled maximum across the sum of all partition gaps.

| Minutes | Published/s | Guest/s | Pi commit | Guest start | Visible in PG | Renewal | Peak lag |
|---|---:|---:|---:|---:|---:|---:|---:|
| 0–5 | 1,021 | 82.2 | 5.23 | 36.46 | 64.16 | 248.35 | 4,099 |
| 5–10 | 1,031 | 82.9 | 4.34 | 30.99 | 62.41 | 10.02 | 81 |
| 10–15 | 1,030 | 83.3 | 4.48 | 31.50 | 62.46 | 9.83 | 83 |
| 15–20 | 1,024 | 82.4 | 4.71 | 32.19 | 62.38 | 10.35 | 86 |
| 20–25 | 1,040 | 84.4 | 4.80 | 34.21 | 62.42 | 10.20 | 83 |
| 25–30 | 1,026 | 82.7 | 4.78 | 33.35 | 62.46 | 11.24 | 97 |

The measurement included 1,851,936 publications, 2,081 compaction Entries and 30,596 tool sleep state updates. Mean Worker utilization was 241.4 occupied slots and 0.839 CPU cores. The Worker reported 48 parks across the whole trial including warmup and drain. An active sleep can retain its slot when capacity is available.

| Minutes | Mean RSS MiB | V8 heap p05 MiB | GC ms/s | Compactions | Online refreshes | Peak operation rows | WAL MiB/s |
|---|---:|---:|---:|---:|---:|---:|---:|
| 0–5 | 1,649 | 453 | 21.4 | 285 | 67 | 552 | 1.10 |
| 5–10 | 2,095 | 628 | 23.0 | 345 | 171 | 755 | 1.13 |
| 10–15 | 2,245 | 699 | 23.6 | 354 | 167 | 1,018 | 1.16 |
| 15–20 | 2,379 | 722 | 23.8 | 350 | 133 | 1,189 | 1.24 |
| 20–25 | 2,487 | 731 | 24.6 | 379 | 199 | 1,214 | 1.22 |
| 25–30 | 2,463 | 717 | 24.4 | 368 | 182 | 1,063 | 1.25 |

The lower tail of the sampled heap estimates retained memory between collections. No GC was forced. The maximum process RSS was 2,992 MiB. No sample showed memory-blocked admission. The Worker used a 4 GiB memory budget for its admission checks, with no container memory cap in this run. The final two windows are consistent with leveling off. A single half-hour observation does not establish an upper bound for longer sessions.

Six timed checkpoints began during the window, five finished in it. The last PG size sample was 1,035 MiB. The Tasks table had 14 autovacuum cycles. The first long delay preceded the first checkpoint by about 55 seconds.

## Failure and recovery

At about 190 seconds, sampled WAL write waits rose, followed by lock waits and a Kafka backlog. The host NVMe's mean write time rose from roughly 0.9 to 29 ms across successive ten-second samples. The Kafka test cluster also saw a controller transition. The PG log contained 25 lock timeouts on COMMIT. Concurrent failed partition transactions can lead to a single assignment restart. The two consumers each reported three uncertain commit errors, at approximately 194.5, 197.5 and 202.5 seconds. The sampled backlog reached 4,099 and returned to 59 by second 205.

| Seconds | Producer p95 ms | Pi commit p95 ms | Guest start p95 ms | Visible p95 ms |
|---|---:|---:|---:|---:|
| 190–195 | 217 | 220 | 718 | 8,477 |
| 195–200 | 144 | 145 | 402 | 8,745 |
| 200–205 | 77 | 78 | 361 | 4,158 |

The initial incident has no lock graph. A later sample during the trial showed a process in COMMIT waiting for WalSync while another connection waited for its exclusive object lock on class 1262, object 0. [PostgreSQL's notification commit code](https://github.com/postgres/postgres/blob/REL_17_12/src/backend/commands/async.c#L852-L868) takes that lock until transaction end. The application can issue notifications from [mail and Turn triggers](../../src/turn-settlement.sql). An asynchronous projection transaction can therefore wait on a synchronous notification sender even if it writes unrelated rows.

A separate PostgreSQL 17.12 cluster held a synchronous transaction at SyncRep using a deliberately absent synchronous replica. With notifications from both transactions on different channels and writes to different tables, the second transaction hit its two-second lock timeout on that same object. The controls omitting either notification completed in under 1 ms. The timed-out write was absent. Repeating it after the first transaction finished succeeded. The real workload had no synchronous replica. The probe demonstrates a possible blocking mechanism. It cannot identify the exact first blocker or the origin of the disk stall.

## Settlement checks

Including warmup and the accelerated drain, the driver settled 282 Sessions and 14,501 Turns. All 1,882,665 published positions matched projected positions. The independent position check found no repeated or missing positions. The 151,823 model calls to tools matched the count of tool-result Entries, including 52 platform calls. Each of the 151,771 Guest keys was unique. The 141 tool-error entries all matched the deliberately late Bash profile near its 180-second deadline. There were no refused Storage commits, sampled lease expiries or unexpected epoch changes. Remaining operations, pending input, nonterminal Tasks and partition lag were zero after drain.

The driver and the report both returned nonzero because of the Projector errors. Preserve that outcome when using the data. The accelerated drain does not measure natural completion time.

## Worker scaling on one host

Each short trial fixed the number of slots per Worker at 256. It used 12 seconds of ramp, 15 seconds of warmup, then 60 seconds of continuations with shuffled prior histories and ordinary tool deadlines. Each point ran once. Profile proportions were fixed. Individual work and UUIDs varied with population. Multiply the process count by 256 for the initial parent count. Averages below use the measurement window. Efficiency divides the observed publication rate by the one-Worker rate times the Worker count. Timings are p95 in milliseconds.

| Workers | Mean occupied | Published/s | Efficiency | Guest/s | Commit | Tool start | Visible | Worker CPU total |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 235.6 | 1,059 | 100% | 85.6 | 3.31 | 24.10 | 62.83 | 0.84 |
| 2 | 471.0 | 2,110 | 99.6% | 170.4 | 4.73 | 35.39 | 63.72 | 1.82 |
| 4 | 947.1 | 4,182 | 98.7% | 338.2 | 8.01 | 65.03 | 66.86 | 4.09 |
| 8, count check failed | 1,900.7 | 8,065 | 95.2% | 647.9 | 23.99 | 221.20 | 80.54 | 9.58 |

The 1, 2 and 4 Worker reports passed. Throughput scaled better than latency. At eight Workers the single model simulator averaged 1.01 CPU cores and the execution service 0.43. The eight Workers used 8,664 MiB mean aggregate RSS. Producer completion p95 reached 23.13 ms. Guest startup spans multiple commits as well as host scheduling and dispatch. These measurements cannot attribute the increase to broker latency alone.

The eight-Worker runtime settled 2,252 Sessions and drained its partitions. The strict report failed because the simulator proposed 56,638 tools while the trace recorded 56,637 pending and 56,637 terminal tool Task updates and 56,637 formal results. Of the 56,230 proposed workspace calls, 56,226 reached the simulated Guest. All four differences overlapped Stop requests.

| Model response time, seconds | Proposed | Stop HTTP start relative to model completion | HTTP return relative to completion | Nearby pending / terminal / error results |
|---|---|---:|---:|---|
| 17.727 | read | −5.55 ms | +5.39 ms | 0 / 0 / 0 |
| 17.782 | bash | +61.51 ms | +71.55 ms | 1 / 1 / 1 |
| 19.489 | two reads | −4.03 ms | +6.81 ms | 2 / 2 / 2 |

Each row refers to a different Session. The first also had the only per-Session discrepancy between proposals and results. The evidence is consistent with Stop interrupting a model response before creation of the Task, and three later interruptions before Guest admission. The trace contains state labels and Session IDs but lacks per-Task identities. This correlation does not prove which result belongs to each individual call. Keep the failed count check visible.

```sh
for workers in 1 2 4 8; do
    target="/tmp/pma-workers-$workers"
    node test/mixed-load/run.mjs --sessions "$((workers * 256))" --workers "$workers" \
        --slots 256 --projectors 2 --seed scale-5426d55 --history mixed \
        --ramp 12 --warmup 15 --seconds 60 --out "$target"
    node test/mixed-load/report.mjs "$target"
done
```

## Replay of the Kafka write path

For this experiment the one-Worker driver retained its test topic and a copy of the initial native tables. A separate test harness joined recorded publishing times to Kafka records using partition and offset. The 256 parents contributed 88,449 records before accelerated drain. Initial depths were 0, 4, 14, 30 and 74 prior tool results. Child traffic was excluded from the replay.

The harness cloned those histories across new Session IDs, rekeyed opening mail, claimed the initial Turns and bound a new 12-partition topic for each arm. The two trials ran sequentially in the same disposable database with distinct Sessions. A 12-Session accelerated pilot verified the matching logic first. Each sender process used its own ordinary idempotent Kafka producer with 250 concurrent timelines. Each timeline kept the original relative publication times plus a stagger of up to two seconds, awaiting the previous ACK before publishing again. Two ordinary Projectors consumed the new topic with the shipped schema, batch logic and triggers. No model inference, sandbox work, platform command execution, ongoing lease renewal, new user inputs or subsequent Turn claims ran during replay. These are equivalent source timelines for the write path only.

The latency cohort covers sends due in seconds 2–60 after warmup. Actual throughput uses changes in the sum of the 12 partition positions between the first and last samples within that interval. Received messages and messages projected during that interval can be from earlier scheduled sends.

| Source timelines | Processes | Due/s | Received/s | Projected/s | Peak lag | Final ACK to caught up |
|---|---:|---:|---:|---:|---:|---:|
| 10,000 | 40 | 41,184 | 41,214 | 42,172 | 77,302 | 49 ms |
| 20,000 | 80 | 82,368 | 59,263 | 11,098 | 5,148,077 | 112.02 s |

| Timelines | Due to actual send p95 | Send to ACK p95 | Send to PG p95 | Send to PG p95 for last 10 s due |
|---|---:|---:|---:|---:|
| 10,000 | 132.58 ms | 31.89 ms | 1.00 s | 106.36 ms |
| 20,000 | 47.98 s | 444.16 ms | 107.93 s | 112.50 s |

With 10,000 sources the sample gap fell from 56,772 to 2,139 during the measurement. Projection caught up with an initial backlog while publication continued. That recovery is included in the 1.00 s p95. The observation was short and crossed no checkpoints.

At 20,000 the gap grew from 1,026,269 to 3,776,463 during the same interval and continued rising afterwards. Source saturation delayed actual sends. Between seconds 35 and 58, sender processes consumed about 25.6 logical cores, while the two Projectors together received about 0.64. The host had 32 logical CPUs. A WAL-driven checkpoint started during ramp and another during drain. From seconds 104 to 180 after warmup, once the senders had exited, projection averaged about 48,860 records/s. The shared host could not sustain the offered rate. The samples do not isolate a PostgreSQL, Kafka or Projector ceiling.

After draining, the 10,000 and 20,000 runs matched all 3,455,209 and 6,908,911 published positions respectively. Both verified the final native sequence, epoch, partition assignment and first mail adoption for every Session. New Entry counts were 545,459 and 1,090,567, including 279,346 and 558,452 tool results. All three replicas shared the host and device. A useful next comparison would separate the load generator from the brokers and database while keeping the same source timelines and rate.
