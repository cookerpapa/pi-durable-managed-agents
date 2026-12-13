# Short waits for durable tool replies

Study based on `64da00f`, 2026-12-13. The original experiments used isolated copies of the Worker. The baseline requests Pi Task sleep on admission. This alone does not release a Worker slot. Both versions retain synchronous admission, the operation memo, the reply store and the original deadline.

## Delivery rules

1. Before calling the execution service, the current lease owner observes the committed operation memo. A fresh `execute` checkpoint with `replay: "safe"` enables a local waiter for this Task and operation UUID. This catches a completion that beats the admission response.
2. The receiver commits the first valid reply to PG. Its existing directed hint wakes the Worker. The query for ready operations returns the result body for local waiters. Other operations keep the ordinary signal path.
3. After acceptance, wait for up to 500 ms, bounded by the original deadline. Resolve a matching waiter directly with the committed body. Pi writes the canonical result through its normal tool completion. Suppress repeat delivery until the Task finishes.
4. If the wait expires or the scheduler needs capacity, stop accepting local delivery synchronously and return the usual Pi sleep request. On observing the sleep commit, remove the waiter and recheck ready operations once. This covers a lost hint and a result saved during the transition. A late result for a closed Task cannot reopen it.
5. Stop interrupts the local wait, and abort cleanup checks PG for an already saved result. The projected terminal Task still retires the operation. On loss of the lease the local waiter is disposable. The replacement can read a saved result or use the same operation identity with the existing admission check.

The experiment used a replay-safe Pi wrapper backed by the deduplicating executor. An arbitrary non-idempotent external action remains subject to the execution service's single dispatch decision. A replay-unsafe Pi tool still requests immediate sleep.

## Measured cost

The [continuous driver](../../test/tool-replies/capacity.mjs) ran with one Worker, 16 real Pi Harnesses, a separate HTTP execution process, direct PostgreSQL storage and a 50 ms simulated service time. Each 14-second measurement followed five seconds of warmup. Each trial completed 100 dispatches including ramp, warmup and drain. The interval below starts when the Worker submits the command and ends at the native afterTools hook. It includes execution, callback and tool settlement.

| Variant | Batches/call | Median ms | P95 ms |
| --- | ---: | ---: | ---: |
| Immediate sleep | 33.16 | 88.24 | 93.22 |
| 150 ms local wait | 28.16 | 72.11 | 75.09 |
| 500 ms interruptible wait | 28.16 | 72.13 | 75.03 |

The fast path removed five Pi batches per call. The paced workload completed about 3.5 calls/s in each case. The measurements do not establish higher maximum concurrency. Kafka latency runs were interrupted by the benchmark's temperature guard and excluded. The separate process-loss tests below ran with real Kafka.

In a second PG trial, each Session ran eight sequential calls with a fixed delay. At 50 ms both windows handled all eight replies directly. At 250 ms the 150 ms window parked all eight, while the 500 ms window parked none. At 600 ms both parked all eight. The wait covers durable delivery. In a separate near-boundary trace, five of eight 130 ms calls missed a 150 ms window as the reply save finished late. The slowest of those saves returned about 230 ms after callback entry. Its cause remains unverified.

## Integrated Kafka comparison

On Debian 13 the unchanged continuous driver compared the baseline at `7a9d3d3` and the integrated Worker in both orders. The test used 128 active Sessions, eight Worker processes, two Projectors, three local Kafka brokers, PostgreSQL 17.12 and a separate HTTP executor simulating a 50 ms job. The driver and its children ran on logical CPUs 16, 20, 24 and 28. Run `PMA_TEST_WARM_SECONDS=5 node test/tool-replies/capacity.mjs kafka 128 14` with a disposable PG database and the three broker addresses. Each window covered all 128 Sessions.

| Order | Version | Dispatches including drain | Pi batches/call | Commit P95 ms | Tool start P95 ms | Request to afterTools P95 ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Immediate sleep | 795 | 33.16 | 2.88 | 18.60 | 87.89 |
| 2 | Interruptible wait | 796 | 28.16 | 2.64 | 15.96 | 71.70 |
| 3 | Interruptible wait | 797 | 28.16 | 2.49 | 16.52 | 73.53 |
| 4 | Immediate sleep | 795 | 33.16 | 2.83 | 18.23 | 85.20 |

Tool start spans model response to admission. Request to afterTools spans the HTTP request through Pi processing the result. The two intervals overlap. Both integrated runs wrote about 15% fewer batches per call. At 28.5–28.6 dispatches/s, all four runs drained with matching native sequence and projection counts, one result per dispatch and zero outstanding operations. These fixed-load runs measure latency and write volume. The [concurrency sweep](#concurrency-on-debian-13-with-restricted-cpu-affinity) below increases that load.

## Concurrency on Debian 13 with restricted CPU affinity

On 2026-12-13 we ran the [continuous driver](../../test/tool-replies/capacity.mjs) against `cac53cf` with 8 Worker processes, 2 Projectors and all other components on one host. The highest count to pass twice with the shared logical CPU placement below was **320 Sessions**. At 328 both latency targets were exceeded. Each Session opened a Pi Durable 1.10.0 Harness. Each iteration issued a simulated 50 ms HTTP job, received a durable result and streamed the model reply at 12 simulated tokens/s. The executor sent a follow-up on dispatch, so the same Session stayed active. Every fourth tool result contained 16 KiB of base64 text. The load slows down as latency rises.

The [earlier criteria](loop-capacity.md#measurements) require P95 ≤ 20 ms for the entire native storage commit, P95 ≤ 100 ms from the model response hook to remote admission, and projection keeping up. We also checked that every Session issued a call in the timed interval and that all acknowledged batches, results and mail agreed after drain. The backlog column compares the mean outstanding record counts over the first and last five seconds. The final drain is outside that interval.

The Ryzen 9 7945HX laptop triggered the test temperature guard during unrestricted startup. Other attempts stopped during ramp, warmup or measurement, including a run with separate cores for Kafka and Node. We discarded interrupted runs. The completed sweep used the same affinity as the 128-Session comparison above. Node processes and all three Kafka brokers shared logical CPUs 16, 20, 24 and 28, one thread on each of four physical cores. PG used 18, 22, 26 and 30. CPU frequency settings were unchanged. These results cannot establish whole-host capacity or a regression relative to previous unrestricted runs.

| Sessions | Seconds | Batches/s | Calls/s | Commit P95 ms | Tool start P95 ms | Tool start P99 ms | Request to afterTools P95 ms | Backlog first → last |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 192 | 24.1 | 1186 | 42.3 | 5.18 | 26.7 | 38.28 | 78.32 | 520 → 512 |
| 256 | 25.1 | 1569 | 56 | 10.39 | 52.04 | 73.8 | 88.54 | 513 → 517 |
| 320 | 28.1 | 1944 | 69.3 | 15.94 | 76.55 | 118.27 | 101.5 | 529 → 535 |
| 320 | 62.0 | 1940 | 69.3 | 18.58 | 86.02 | 131.82 | 105.31 | 580 → 517 |
| 328 | 50.2 | 1985 | 71.3 | 23.63 | 123.87 | 238.91 | 122.29 | 547 → 476 |
| 336 | 35.2 | 2030 | 73 | 24.09 | 114.46 | 165.81 | 118.64 | 558 → 559 |
| 352 | 36.2 | 2126 | 76.4 | 25.07 | 120.58 | 177.78 | 119.4 | 578 → 585 |
| 384 | 28.2 | 2299 | 82 | 28.63 | 134.7 | 204.81 | 126.23 | 544 → 576 |

Across these eight runs, 843,570 acknowledged batches were projected and 30,038 dispatches produced 30,038 results, including ramp and drain. No operation or submission remained outstanding.

At 320 Sessions for 62 s the brokers consumed about 2.33 CPU seconds per second and the Node processes about 1.50 of their shared four. PG used 0.34 of its separate four. At 352 Sessions the time before HTTP submission alone reached 115.56 ms P95. The synchronous admission gate was 5.79 ms P95. These spans are measured independently.

Reproduce on a disposable cluster with Node 24.12, PG 17.12 (fsync enabled, 300 connections) and Kafka 4.1.1 (three 512 MiB JVMs with `-XX:ActiveProcessorCount=4 -XX:TieredStopAtLevel=1`). The topic has 12 partitions, three replicas and minimum ISR two. The Worker uses zero linger and all-ISR acknowledgments. We staggered Worker module startup by 420 ms per process before admitting mail. The driver spread admissions over 4.8 s and waited 10 s after all Sessions became active before starting measurement. With the CPU placement above and the two test service variables set, run `node test/tool-replies/capacity.mjs kafka 320 62`. Use `PMA_TEST_REPORT` to retain samples.

### Hardware thread comparison

Keeping Node and PostgreSQL in place and moving the brokers to CPUs 17, 21, 25 and 29 used both hardware threads on the same four physical cores shared by Node and Kafka. **384 Sessions passed once** in a 30.1 s window. Commit P95 was 9.42 ms, tool start P95 was 45.18 ms and request to afterTools P95 was 85.22 ms. Throughput reached 2,360 batches/s and 84.2 dispatches/s. Average backlog went from 564 to 556. All 116,220 batches and 4,137 results were accounted for at drain.

The test guard stopped the attempted 60 s repeat about 23 s into measurement. Its readings were 94.75 °C for Tctl and 98.375 °C for Tccd2. The guard samples every 300 ms and stops a trial above 95.5 °C Tctl or 98 °C on either chiplet. A separate 500 ms monitor also sampled a brief 98.375 °C Tccd2 during the completed run. This comparison shows the effect of CPU placement on latency. Sustained capacity with both hardware threads remains open.

## Slot pressure

A single-slot Worker ran Session A on a signal-only operation. We admitted B immediately after A's dispatch and measured time to B's first model invocation. The Worker then handled the original reply for A on the same Turn. Values are medians of three trials each.

| Window | Fixed wait, ms | Interruptible wait, ms |
| --- | ---: | ---: |
| 0 ms | 63 | 60 |
| 150 ms | 185 | 67 |
| 500 ms | 539 | 41 |

The interruptible prototype advertised candidates through the existing reclamation mechanism and preferred sessions already safe to unload. A request can cut the remaining wait short. Pi must still commit the sleep and the Worker must recheck the entire Harness before releasing a slot. Only genuinely free capacity can claim new work. The small sample shows the fixed delay can be avoided. The ordering of the three interruptible medians is not evidence that a larger window makes scheduling faster.

## Failure and race checks

With a three-broker Kafka cluster, a real Projector, PG and a simulated executor we killed a separate Worker in four cases. All four had one external dispatch and one canonical result.

| Cut point | Replacement behavior |
| --- | --- |
| During the wait, no result yet | Same operation, duplicate admission, original reply consumed |
| Result already read by A, before its terminal commit | Saved result recovered without another submission |
| Same cut followed by Stop | Saved output retained, no further model call |
| Reply saved while no Worker owned delivery | Replacement found the result on startup |

All four process-loss checks passed on both the first prototype and the integrated Worker. The [parking suite](../../test/turn-parking.test.ts) also exercises early and duplicate results, unsafe replay policy, a silent reply saved during the sleep transition, parallel calls, Stop, pressure, lease expiry and handoff with delayed Kafka projection.

## Tradeoffs

There is no new durable table or transport. Each waiting call uses a local waiter and a bounded timer. Slow calls need an additional readiness check and full Workers can send additional reclamation offers. The 500 ms upper bound does not extend operation deadlines. Revisit it against representative tool durations, contention and reply sizes.
