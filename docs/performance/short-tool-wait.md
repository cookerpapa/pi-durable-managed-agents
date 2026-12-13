# Short waits for durable tool replies

Study based on `64da00f`, 2026-12-13. The experiments used isolated copies of the Worker. In the maintained runtime, SessionJobs.wait still requests Pi Task sleep on admission. This alone does not release a Worker slot. The candidate retains synchronous admission, the operation memo, the reply store and the original deadline.

## Proposed delivery rules

1. Before calling the execution service, the current lease owner registers a local waiter for the Task and operation UUID. This catches a completion that beats the admission response.
2. The receiver still commits the first valid reply to PG. Its existing directed hint wakes the Worker. Extend the Worker's current query for ready operations to return the result body for local waiters. Keep the ordinary signal path for other operations.
3. After acceptance, wait for up to 500 ms, bounded by the original deadline. Resolve a matching waiter directly with the committed body. Pi writes the canonical result through its normal tool completion. Suppress repeat delivery until the Task finishes.
4. If the wait expires or the scheduler needs capacity, remove the waiter synchronously and return the usual Pi sleep request. Recheck ready operations once at this transition to cover a missed notification. A signal racing the sleep commit remains available to the sleeping Task. A late result for a closed Task cannot reopen it.
5. Stop interrupts the local wait, and abort cleanup checks PG for an already saved result. The projected terminal Task still retires the operation. On loss of the lease the local waiter is disposable. The replacement can read a saved result or use the same operation identity with the existing admission check.

The experiment used a replay-safe Pi wrapper backed by the deduplicating executor. An arbitrary non-idempotent external action remains subject to the execution service's single dispatch decision. A replay-unsafe Pi tool can have different recovery behavior before parking and needs its own review.

## Measured cost

The [continuous driver](../../test/tool-replies/capacity.mjs) ran with one Worker, 16 real Pi Harnesses, a separate HTTP execution process, direct PostgreSQL storage and a 50 ms simulated service time. Each 14-second measurement followed five seconds of warmup. Each trial completed 100 dispatches including ramp, warmup and drain. The interval below starts when the Worker submits the command and ends at the native afterTools hook. It includes execution, callback and tool settlement.

| Variant | Batches/call | Median ms | P95 ms |
| --- | ---: | ---: | ---: |
| Immediate sleep | 33.16 | 88.24 | 93.22 |
| 150 ms local wait | 28.16 | 72.11 | 75.09 |
| 500 ms interruptible wait | 28.16 | 72.13 | 75.03 |

The fast path removed five Pi batches per call. The paced workload completed about 3.5 calls/s in each case. The measurements do not establish higher maximum concurrency. Kafka latency runs were interrupted by the benchmark's temperature guard and excluded. The separate process-loss tests below ran with real Kafka.

In a second PG trial, each Session ran eight sequential calls with a fixed delay. At 50 ms both windows handled all eight replies directly. At 250 ms the 150 ms window parked all eight, while the 500 ms window parked none. At 600 ms both parked all eight. The wait covers durable delivery. In a separate near-boundary trace, five of eight 130 ms calls missed a 150 ms window as the reply save finished late. The slowest of those saves returned about 230 ms after callback entry. Its cause remains unverified.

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

These process-loss checks used the first local-wait prototype. The pressure-aware variant was separately exercised with PG and the parking regression suite. The PG checks covered an early and duplicate result, a reply between waiter removal and the sleep commit, a deliberately omitted notification, mixed parallel calls, a deadline shorter than the wait, and Stop. A three-second test wait was interrupted by Stop in about 28 ms. The pressure-aware prototype passed 29 regression tests with three Kafka tests skipped. It needs a combined Kafka handoff and load test before rollout.

## Tradeoffs

There is no new durable table or transport. Local waiters, one bounded timer per waiting call, an extra readiness check for slow calls and possible scheduler traffic on full Workers are the costs to measure. The 500 ms value is a candidate upper bound. It does not extend operation deadlines. Choose the deployment default against representative tool durations, contention and reply sizes.
