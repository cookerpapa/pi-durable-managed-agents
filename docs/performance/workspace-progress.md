# Workspace progress and time to tool execution

Measured on 2026-12-16 with Pi Durable 1.10.0. The Worker retains a 250 ms text interval and a zero deferred persistence window during generation. A pure workspace tool round with no nested tool or compaction gets a 100 ms window for deferred presentation updates. The callback uses the current Session owner, including after a cached Harness is claimed again. Until a committed live document identifies such a round the default is zero.

## What a Bash call waits for

In a single-call round the [generation](https://github.com/earendil-works/pi/blob/v1.10.0/packages/durable/src/harness/generation.ts#L1123) and [scheduler](https://github.com/earendil-works/pi/blob/v1.10.0/packages/durable/src/harness/scheduler.ts#L1953) save the assistant response with a pending tool Task, then start the Task. The [tool handler](https://github.com/earendil-works/pi/blob/v1.10.0/packages/durable/src/harness/tool.ts#L375-L398) saves the execution checkpoint. The [Worker](../../src/tool-replies.ts) saves the operation memo before calling the transport. All four commits still wait for Kafka.

The timing of the separate `pi.live` running update varies. With the previous zero window, 354 of 1,487 later calls in a 256-Session trial received its acknowledgment before dispatch. Another 1,124 received it between dispatch and Guest entry, and nine after entry. A global 100 ms window raised the median time from the first model text delta to its first Kafka acknowledgment from 252 to 351 ms. Using [dynamic Harness settings](https://github.com/earendil-works/pi/blob/v1.10.0/packages/durable/src/harness/types.ts#L799-L800) only in workspace rounds kept that median at 252 ms. The final tool update can subsume the pending progress before the timer fires. A long call can still write running progress separately.

In controlled process-kill tests, a replacement could send for the first time after an execution checkpoint without a memo. With a durable memo but no HTTP send, the replacement reported an unknown outcome and made zero dispatches. The transient running update did not decide either outcome. Both the execution checkpoint and memo remain necessary under the current dispatch contract.

## Sustained load

A single Debian 13 host with a Ryzen 9 7945HX and 32 GiB RAM ran three Kafka 4.1.1 brokers and PG 17.12 on logical CPUs 0–13. Node 24.18.0 used CPUs 16–31 for eight Worker processes, two Projectors, one execution service and the HTTP model simulator. Each Worker used one idempotent Producer, all-ISR acknowledgments, no linger. The topic had 12 partitions, replication factor three and minimum ISR two. PG projection used asynchronous commit.

Sessions started with 67 Entries from 32 earlier tool calls and ran real Pi loops. Each simulated model response emitted 20 text chunks of 16 ASCII bytes, one per 200 ms, then one complete Bash call. The execution service used the real HTTP, PG authorization and one-use number paths. A simulated Guest waited 50 ms and returned about 880 bytes. Sessions were evenly assigned to 32 workspaces. Each first response started at a random time in a 16-second window. Sampling began 3.3 seconds after the last Session had issued its first call and lasted 32–37 seconds.

| Sessions | Pi commit p95 ms | First tool p95 ms | Later tool p95 ms | Tool starts/s | Kafka records/s | Projected offsets/s |
|---:|---:|---:|---:|---:|---:|---:|
| 2,048 | 7.92 | 53.43 | 38.75 | 498.89 | 9,985 | 9,983 |
| 2,304 | 15.51 | 80.33 | 88.25 | 555.72 | 11,145 | 11,144 |
| 2,560 (a) | 18.61 | 144.86 | 96.56 | 613.53 | 12,293 | 12,290 |
| 2,560 (b) | 23.22 | 135.81 | 130.19 | 611.19 | 12,296 | 12,295 |
| 3,072 | 48.85 | 396.64 | 263.90 | 693.64 | 14,401 | 14,403 |

The latency targets used in the [earlier measurements](projector-polling.md) are 20 ms for Pi commit and 100 ms for later tool starts. Tool latency starts when the simulator emits the complete response and ends on simulated Guest entry, before the 50 ms execution. The first call includes preparation. The workload is closed loop and slows its request rate as latency rises. Each load level is a short observation on one host.

At 2,048 Sessions, every five-second window met both targets. At 2,304 the full sample passed but one five-second interval reached 151.5 ms for tool starts. At 2,560 one sample passed both targets and a repeat missed both. Plan for about 2,048 on this host with this workload until a longer test establishes more headroom.

At 3,072, Kafka and PG each handled about 14,400 records/s. The slowest 5% of later tool starts averaged 317 ms, including 201 ms in Worker Kafka publication calls. This includes callback scheduling. The PG cursor lag fell from 439 to 366 records during that sample. Neither a broker-only limit nor a production cluster limit can be inferred.

## First-use contention

Here 2,048 Sessions issued their first calls in a 3.5-second window. All trials kept a single ten-connection pool on the execution service. The first use prepares a route and a set of operation numbers. Each dispatch also requests a connection to authorize the command. The subsequent sample lasted about 22 seconds.

| Workspaces | Preparation policy | Peak observed pool waiters | First tool p95 ms | Later tool p95 ms |
|---:|---|---:|---:|---:|
| 1 | Current | 1,292 | 3,322 | 311 |
| 1 | Cap concurrent preparations at three | 10 | 2,911 | 65 |
| 32 | Current | 224 | 429 | 78 |
| 32 | Cap concurrent preparations at three | 26 | 374 | 53 |
| 1 | Shared locks on ready allocations | 22 | 256 | 58 |

The cap and shared locks were experiments confined to scratch databases. On one workspace, the cap shifted most of the queue outside the pool. Among the slowest 5% of first uses, waiting for preparation capacity averaged 2,944 ms of 2,981 ms total.

The shared-lock trial acquired `FOR SHARE` on both the live workspace and its ready allocation when adding a Turn use. Creation still followed the original exclusive path. Separate transactions could register concurrent uses while expiry skipped the locked allocation. If retirement or deletion took the lock first, the waiting binder could not reuse the retiring target. Contention results should be repeated across workload mixes before changing the binding policy.

All reported trials checked request identities, dispatch counts, persisted tool results, completed Turns, pending replies and final partition catch-up. They exclude real model inference, VM creation, multi-host networking and browser activity.
