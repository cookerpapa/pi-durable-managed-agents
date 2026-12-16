# Which commits delay a remote tool?

On 2026-12-13, we tested temporary copies of `9368158`. The largest low-load latency reduction came from lowering the Kafka producer linger. Both experiments to remove the [operation memo](../../src/tool-replies.ts) changed deadline behavior. Keep the memo for now.

## Workload

We used the [continuous Pi driver](../../test/tool-replies/capacity.mjs) with 96 Sessions on one Worker and one producer, matching the number of Sessions per Worker in the [768-Session run](loop-capacity.md#performance-mode-follow-up-2026-12-13). The other seven Workers and their traffic were absent. The scheduler, HTTP admission, three brokers, two Projectors, PostgreSQL, simulated model and result delivery were active. The Worker continued to publish complete tool calls and stream text. Each trial had a five-second warmup after reaching 96 active Turns, a 17-second measurement and a full drain. All ten completed runs drained. Across ramp, warmup, measurement and drain, 209,496 native batches matched PG sequence totals and 6,558 dispatches matched the final number of tool results. Each window included calls from all 96 Sessions.

For thermal headroom the Node processes shared four logical CPUs and the brokers shared four others. A startup was stopped by the temperature guard. We staggered launches and allowed cooldowns. One chiplet sensor sample reached 102 °C even in this smaller experiment. These are short latency comparisons under a variable host clock. No full-host saturation test was attempted.

## Configuration comparison

All timings below are P95 in milliseconds. The pre-submit span begins at the full tool call in Pi's model response hook. Tool start ends at the execution service after durable admission. It excludes Guest startup and execution. The spans have independent percentiles.

| Linger (ms) | Pi progress window (ms) | Operation metadata | Pi batches/s | Calls/s | Commit | Pre-submit | Tool start | Gate |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | 0 | Memo | 696 | 21.1 | 4.72 | 21.28 | 24.90 | 4.23 |
| 0 | 0 | Memo | 700 | 21.1 | 1.28 | 7.15 | 10.89 | 4.34 |
| 2 | 50 | Memo | 652 | 20.9 | 3.88 | 14.42 | 18.09 | 4.28 |
| 0 | 50 | Memo | 657 | 21.1 | 1.19 | 5.45 | 9.12 | 4.15 |
| 2 | 0 | Task start | 673 | 21 | 3.72 | 14.64 | 18.16 | 3.89 |
| 0 | 50 | Task start | 635 | 21.1 | 1.19 | 3.77 | 7.60 | 4.03 |
| 2 | 0 | First admission | 674 | 21 | 3.65 | 11.99 | 15.53 | 3.98 |
| 0 | 50 | First admission | 636 | 21.1 | 1.20 | 3.62 | 7.88 | 4.22 |
| 0 | 0 | Memo, repeat | 699 | 21.1 | 1.16 | 5.94 | 9.95 | 4.33 |
| 2 | 0 | Memo, repeat | 693 | 20.9 | 3.66 | 17.44 | 20.86 | 4.13 |

To reproduce the first four configurations, use a disposable checkout and the [test cluster setup](loop-capacity.md#reproduction). Set the driver's Worker count to one, set `PMA_TEST_WARM_SECONDS=5`, change only `linger.ms` in [the producer](../../src/kafka-writer.ts) and `progress.persistWithinMs` in [the Worker](../../src/session-worker.ts), and run `node test/tool-replies/capacity.mjs kafka 96 17`. Keep idempotence, all ISR acknowledgments and synchronous admission enabled. Additional measurements in the trial copies tracked Session storage calls and publication durations between the response hook and the outbound request.

The baseline showed five publications in all 359 measured traces. These carry the assistant and Task creation, the running Task, its execute intent, the live slot update and the platform operation memo. [Pi defers the live update independently of intent](https://github.com/earendil-works/pi/blob/v1.10.0/packages/durable/src/harness/tool.ts#L380). A live publication can overlap submission. Counting publications alone can overstate the number of waits.

A 50 ms progress window kept the live status change out of all 357 pre-submit traces at 2 ms linger. It also changes persistence timing of streamed text. [Pi's deferred document policy](https://github.com/earendil-works/pi/blob/v1.10.0/packages/durable/README.md) allows recent progress to be lost on a crash. Execution intent was still committed before dispatch. Similar calls per second across trials reflect the paced model.

## Can Session and Task replace the extra memo?

Both experimental variants derived an operation UUID from the immutable Session UUID and native tool Task ID. They retained synchronous ownership checks, request hashing, a unique reservation per Session and Task, and terminal Task rejection. The current lease authorizes admission. A duplicate can attach to an existing reservation without dispatching. The experiments used disposable databases. Neither variant changes the maintained wire format or SQL on main.

- **Task start** used the [first running timestamp](https://github.com/earendil-works/pi/blob/v1.10.0/packages/durable/src/types.ts#L728) plus the tool timeout. This stable anchor includes time waiting for a gate. In a 650 ms beforeTool sleep with a 300 ms execution budget the command timed out before dispatch. The current memo path dispatched it successfully after approval.
- **First admission** proposed the deadline after approval. The PG admission transaction saved that first accepted deadline and returned it on retries. The tool carried it in its native sleep checkpoint. This restored the approval behavior. Until an executor accepts, a new Worker can still propose a later deadline.

We killed the Worker process before the first admission, immediately after admission but before the native park, after an early result, and with Stop and a saved result. With a 60-second deadline both prototypes produced exactly one simulated dispatch and one result in each of those cases. The admission service rejected the expired Worker lease. A Stop preserved the result and prevented further model work. This checks those failure windows only.

A shorter deadline exposed the difference. With 300 ms allowed and takeover after more than two seconds, the current memo prevented a never-admitted request from starting. First admission instead granted a new deadline 2,560 ms later and dispatched it. When the executor had already accepted, retries recovered the original deadline and did not dispatch again. Preserving the original pre-admission cutoff requires durable evidence before the failure.

## Selected setting

This experiment selected `linger.ms=0`, retained `persistWithinMs=0` and kept the pre-dispatch operation memo. Idempotence, all-ISR acknowledgments, Session partitioning and the wait for the delivery offset remain in place. A [later multi-Worker experiment](workspace-progress.md) adjusted the progress window during workspace tool rounds.

A post-change smoke run used the maintained runtime with one Worker, 96 Sessions and a 17-second measurement. Commit P95 was 2.20 ms and tool start P95 was 12.30 ms. Across ramp, warmup, measurement and drain, 21,711 native batches matched the projection cursor and 655 dispatches produced 655 tool results. A separate process-kill check recovered the same operation metadata under a new lease. A previously admitted request returned duplicate. A never-admitted request whose deadline had passed produced no dispatch.
