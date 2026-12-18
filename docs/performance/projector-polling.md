# Projector polling and end-to-end latency

Measured on Debian 13 on 2026-12-16. The comparison uses [752b27c](https://github.com/cookerpapa/pi-durable-managed-agents/tree/752b27ca3edd4990782a32552d395fbf9ca036a9) and the bounded polling change in this release.

## Why latency grew under moderate load

The installed binding applies its default consume timeout to each record in a multi-record read. With a steady trickle less than 25 ms apart, a request for 256 records can take hundreds of milliseconds to return. Until it returns the Projector cannot check its pending queues. In the 256-Session control, nonempty reads averaged 256 records and took 575 ms at P95.

The Projector now blocks for at most 100 ms when waiting for one record on an empty queue. It drains up to 256 ready records with timeout zero. A partition's first queued record starts a 50 ms monotonic clock. Subsequent arrivals keep that deadline. When data runs out with work pending, the loop waits up to 10 ms or the next deadline, whichever comes first. Full reads can continue immediately. The 128-record and 8 MiB transaction limits, backpressure and PG recovery positions remain unchanged. The window bounds intentional batching. Scheduling delays, reads in flight, earlier writes and PG can add time.

## Latency and cost

Each Worker ran a dedicated idempotent producer with all in-sync replica acknowledgments. Two Projectors shared 12 partitions on three local Kafka 4.1.1 brokers. PostgreSQL 17 used asynchronous WAL flush for projection. Each of four Workers held one quarter of the active Sessions. PG and Kafka shared logical CPUs 0–3 and 8–11. Node processes shared CPUs 16–25 on a Ryzen 9 7945HX.

| Sessions | Policy | Records/s projected | ACK to PG P95 | Pi commit P95 | Tool start P95 | PG cores |
|---:|---|---:|---:|---:|---:|---:|
| 256 | Previous | 1,315 | 778 ms | 1.27 ms | 8.79 ms | 0.10 |
| 256 | Bounded | 1,316 | 62 ms | 1.27 ms | 9.42 ms | 0.32 |
| 1,024 | Previous, earlier run | 5,241 | 202 ms | 7.30 ms | 37.53 ms | 0.50 |
| 1,024 | Bounded, first run | 5,249 | 66 ms | 9.39 ms | 47.96 ms | 1.21 |
| 1,024 | Bounded, repeat | 5,240 | 66 ms | 9.72 ms | 49.98 ms | 1.19 |

The gain is faster publication of projected state. Smaller batches raised PG CPU usage. The higher commit and tool latencies at 1,024 Sessions stayed within the previous 20 ms and 100 ms targets. The older 1,024 sample came from a separate test series. In a separate 8.5 s idle check per policy on an empty topic, read calls fell from about 40/s to 10/s while process CPU stayed near 0.02 cores. Six sparse records per policy each reached the measured PG cursor in 52–58 ms, including the polling observer.

## Higher concurrency

The larger trials used eight Worker processes. The wider CPU allocation used CPUs 0–13 for Kafka and PG and CPUs 16–31 for Node. Each row below represents one run. These are load probes, without repeatability claims.

| Sessions | Allocation | Sample | Kafka records/s | PG records/s | Tool starts/s | Pi commit P95 | Tool start P95 | ACK to PG P95 |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 1,536 | Original | 39.7 s | 7,652 | 7,651 | 363 | 30.35 ms | 235 ms | 72 ms |
| 1,536 | Wider | 39.9 s | 7,836 | 7,833 | 374 | 11.91 ms | 106 ms | 68 ms |
| 2,048 | Wider | 40.8 s | 10,156 | 10,152 | 478 | 35.67 ms | 291 ms | 68 ms |
| 3,072 | Wider | 51.1 s | 13,829 | 13,819 | 682 | 103.29 ms | 5,240 ms | 61 ms |

The high rates include substantial queueing. At 3,072 Sessions the measured tool sample includes 1,981 delayed first calls. Excluding each Session's first call, tool start P95 was still 734 ms. The tool execution service and one shared workspace saw a synchronized initial burst. At 2,048 Sessions the slowest 5% of tool starts averaged 373 ms, including about 266 ms inside the Worker Kafka publication calls. These measurements include callback scheduling and do not isolate broker time.

## Method and limitations

Each Session started with 67 native Entries from 32 previous tool calls. An HTTP model simulator streamed 16 ASCII bytes every 200 ms for 20 chunks and sent a complete Bash call. The real Pi Durable 1.10.0 Worker committed progress at a 250 ms interval. The private HTTP execution service ran the normal one-use number and read-only authorization path. A simulated Guest waited 50 ms and returned about 880 bytes. No real inference, client viewing, multi-host networking or VM compute was included.

Sampling began after every Session had emitted a tool call and a further 3.3 s had passed. The 256-Session samples were about 26 s, and the two new 1,024-Session samples ran for 46 and 50 s. Tool latency spans sending the complete simulated model response to entering the Guest adapter. Publication delay pairs the Worker acknowledgment with the PG transaction completion for that partition and offset. This measures visibility before guaranteed WAL flush. PG throughput counts Kafka positions, including draft progress. At drain, model tool IDs matched Guest calls, PG tool-result counts matched those calls, every Turn completed, operations were cleared and PG offsets reached the end.

Use `npm test -- test/kafka-projector.test.ts test/kafka-recovery.test.ts test/image-read.test.ts` with a disposable PG instance and three test brokers to check partial batches, concurrent partitions, reassignment, crash recovery and byte limits. The [test setup](https://github.com/cookerpapa/pi-managed-agents/blob/main/docs/testing.md) describes the environment. The earlier [continuous benchmark](loop-capacity.md) exercises a different remote tool path.
