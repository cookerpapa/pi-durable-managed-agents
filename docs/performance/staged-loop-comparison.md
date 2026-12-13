# Where the cost of a tool cycle changed

On 2026-12-13 we reran the retained Debian driver, the matched SDK upgrade pair and the [current Worker driver](../../test/tool-replies/capacity.mjs) at `8d93b70`. The largest increase in Kafka records came from durable tool sleep and result delivery. The Pi upgrade independently increased Worker CPU use. The data do not establish a sixfold drop in maximum concurrency.

## Comparable live runs

The [4,608-Session result](debian-13-write-path-capacity.md) came from the Debian 13 prototype on Pi Durable 1.0.0. Its eight Workers already saved an operation UUID via `api.memo()`. A tool was counted as started as soon as that write completed. The older 6,144-Session ingestion result excluded projection. The [later performance-mode run](loop-capacity.md#performance-mode-follow-up-2026-12-13) stopped at 768 for thermal reasons and timed through remote admission.

The comparison below kept 64 real Harnesses active in one Worker on the same Debian host. Each trial used Node 24.12, PostgreSQL 17.12 on NVMe with fsync, and three Kafka 4.1.1 brokers, 12 partitions, replication factor three, min ISR two, all-ISR acknowledgments and idempotence. Separate desktop processes were present. Client processes shared four logical CPUs. The brokers shared four others. Each measurement lasted 15 seconds after a 10-second warmup. Interrupted runs were excluded. There was no full-host saturation test.

The simulated model streamed about 196 characters at 12 simulated tokens/s after one complete echo call per cycle. One quarter of replies carried 16 KiB of base64 content. All runs kept text progress enabled. The first two rows used the archived memory adapter with its original experimental projection and repeated input submissions. For 1.10.0 the driver adapted the storage and tool signatures and enabled immediate progress persistence. The next three used the matched upgrade driver with preclaimed leases, native continuation at yield and two formal Projectors. Compare within each group. The change in driver also changes how the next input enters Pi.

| Driver or change | SDK | Batches/call | Publish P95 ms | Tool start P95 ms | Worker CPU cores |
| --- | --- | ---: | ---: | ---: | ---: |
| Original prototype | 1.0.0 | 27.18 | 3.80 | 15 | 0.111 |
| Same prototype, updated SDK | 1.10.0 | 28.18 | 4.14 | 21 | 0.140 |
| Preclaimed at `2bdda99` | 1.0.0 | 26.36 | 3.89 | 16 | 0.120 |
| Preclaimed at `29a1a68` | 1.10.0 | 27.36 | 3.70 | 18 | 0.141 |
| Preclaimed at `8d93b70` with 2 ms linger | 1.10.0 | 27.36 | 3.96 | 19 | 0.141 |
| Worker and scheduler, local echo, native continuation | 1.10.0 | 27.30 | 3.87 | 18.69 | 0.141 |
| Add a 50 ms tool delay | 1.10.0 | 27.30 | 4.02 | 19.84 | 0.137 |
| Feed follow-ups through the platform mailbox | 1.10.0 | 28.13 | 3.89 | 19.05 | 0.164 |
| Add loopback HTTP and synchronous admission, return inline | 1.10.0 | 28.13 | 3.98 | 24.32 | 0.173 |
| Save reply, park tool and wake through signal | 1.10.0 | 33.13 | 4.06 | 23.09 | 0.203 |
| Same full path, current zero linger | 1.10.0 | 33.13 | 1.58 | 11.53 | 0.197 |

All rows except the last used 2 ms linger. Batches/call divides the drained native batch count by the number of tool results, including initial setup and final settlement. Small fractional differences reflect the finite run. Publish timing includes the client wait through delivery confirmation. The original driver timed producer send, while the other drivers also timed record encoding. Tool start runs from the complete model response to the operation memo for local calls, and through admission for remote calls. The 50 ms execution delay starts after this boundary. Worker CPU excludes the brokers, database, execution service and Projectors. All six Worker trials observed 64 distinct tool-issuing Sessions, drained and matched native sequences, projected offsets and tool result counts.

## What the extra writes contain

- Both runs of the archived driver finished 358 calls. Native batch counts rose from 9,730 to 10,088. The older SDK committed the execute checkpoint and live slot update together. With the newer SDK and immediate progress persistence, the slot change was a separate write. Both paths then memoized the operation ID.
- Native continuation can adopt the next input with the answer. The platform mailbox admits it separately. HTTP admission adds a synchronous transaction and network delay without adding a native batch.
- The five additional records in the sleep/signal trial were the park, signal receipt, wake into the parked phase, execute checkpoint on wake, and another live slot change. In that measurement window 211 tools parked and 212 woke. The additional execute phase consumed the reply without starting another external operation.
- The inline and signal paths both averaged about 14 calls/s. Their measured publication volumes were about 18.1 and 22.0 kB/call. P95 from initiating submission through the post-tool hook rose from 65.76 to 90.63 ms, including the 50 ms delay. This isolates cost after admission that a tool-start metric misses. Zero linger brought this interval to 77.47 ms.

The [short-wait study](short-tool-wait.md) tests how to avoid these five extra commits for fast replies while preserving recovery.

## Worker-only control

The original 4,608-loop experiment had 576 Sessions per Worker. We repeated that per-process density with one Worker, native in-memory storage, record preparation, JSON encoding and a requested 2 ms timer in place of Kafka. Timer callbacks can run late under load. No network, PG, projection or remote authorization is included. We used a 14-second window after 10 seconds of warmup, ran the SDKs in both orders and divided process CPU time by measured tool starts.

| SDK and progress policy | CPU ms/call, two runs | Tool start P95 ms | Full cycle P95 ms |
| --- | --- | --- | --- |
| 1.0.0 | 2.86 / 2.97 | 12 / 12 | 4,464 / 4,463 |
| 1.10.0, immediate | 4.40 / 4.49 | 19 / 19 | 4,480 / 4,476 |
| 1.10.0, 50 ms | 4.46 / 4.53 | 15 / 16 | 4,471 / 4,472 |

Both SDKs sustained about 129 simulated calls/s. The newer SDK stack consumed about 52% more CPU per tool cycle. Deferring live persistence reduced the count by one batch per call and reduced tool latency, with no measured CPU saving. Node CPU profiles implicated scheduler and Session bookkeeping as candidates. The experiment does not isolate a single function or separate the SDK from its matched dependencies.

One more isolated comparison used 288 Sessions with the same SDK, 50 ms simulated service time and operation memo. The inline variant returned after a timer. The other parked and received the signal through the native Harness. Both recorded 892 tool starts in 14 seconds. CPU time rose from 4.75 to 5.36 ms per start. Encoded volume rose from 17.2 to 20.8 kB per start. The full-cycle P95 moved from 4,512 to 4,524 ms. The signal test therefore reproduced the write increase without HTTP, a database or a broker. This pair has only one sample per variant.

## Interpretation and limits

At a fixed tool rate the maintained path emits about 22% more records than the old prototype. Holding the historical 27,343 batches/s constant would give around 825 calls/s at 33.13 batches/call instead of around 1,006 at 27.18. That calculation isolates record count. It cannot predict capacity from messages alone, since payload sizes, CPU, reads and competing services changed as well.

The older 4,608 result and the later 768 check used different endpoints, power conditions and stopping criteria. The archived benchmark's 4,608 number describes a measured 50-second run. The later 768 number describes a short success before the sweep stopped. No measured maximum for the current code follows from subtracting those numbers. The 64-Session table measures cost per operation and latency away from saturation. The 576-Session controls only isolate the per-process SDK workload.

The lab used temporary copies of the old and current drivers. Earlier attempts hit the thermal guard, including a remote 192-Session trial and a 576-Session signal trial. Those partial measurements are excluded. The host power and cooling settings were left unchanged. A controlled full-scale comparison requires a host with enough thermal headroom. Compare the SDK pair and the inline versus signal path at equal offered call rates and fixed timing points before changing the recovery design.
