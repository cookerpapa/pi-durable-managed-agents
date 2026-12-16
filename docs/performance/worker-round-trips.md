# Worker database calls and workspace delivery

Compared with [df50583](https://github.com/cookerpapa/pi-durable-managed-agents/commit/df505832ddf461a95c16241c3620918652b7a612) on 2026-12-16. The [delivery decision](../adr/0009-sandbox-delivery.md) changes the failure contract for workspace tools. Read the dispatch counts alongside the Worker savings.

## One cold Turn

Count calls to the Worker pool's PG clients, including BEGIN, session settings and COMMIT. Count a stored function call once. Its internal SQL, trigger work, locks and WAL still have a cost. The scheduler, Projector, resource manager and sandbox use separate connections. The comparison covers the requests in each fixed scenario.

| Scripted workload | Before | After |
|---|---:|---:|
| One local tool, no further inputs | 29 | 17 |
| One local tool, two steer inputs and one follow-up | 35 | 19 |
| Ten sequential workspace calls with 12 ms replies | 39 | 17 |
| Four sequential workspace calls with 720 ms replies | 57 | 29 |

The harness used Pi Durable 1.10.0, Node 24 and PostgreSQL 17 on Debian. A local model fixture emitted complete tool calls. A controlled writer applied records to the real PG Projector in order. For the workspace rows the Worker called the private HTTP sandbox service, with a simulated provider and a local test volume. Each case ran twice with the same Session to check warm reuse. The table covers the first Turn. Model request counts, ordered adopted inputs and native commit counts matched across versions.

Ten fast calls previously required ten admission calls and ten result saves at the execution service. The new service made one preparation call, ten PG authorization calls and zero result saves. Four slow calls used one preparation, four authorizations and four saved completions. This count excludes provisioning and lifecycle SQL. Each successful slow reply used one Worker query to read its value after the signal. A missing or disputed result still uses the Session lock and a fresh read.

## Contention and recovery

- A batch of 256 due renewals on 64 Sessions previously took 256 synchronous transactions. Groups of four and sixteen took 64 and 16 transactions respectively. In three runs issuing one group at a time the median total elapsed times were 1,046 ms, 291 ms and 70 ms. The same number of Turn rows changed. The running Worker sends due renewals immediately and can have less than a full batch.
- Holding the final Stop records for 32.1 seconds while using a 30-second cleanup timeout previously caused premature retirement. In the revised Worker the Harness drained, the Worker waited for 22 offset checks, and projection completed the Turn. The earlier run made 590 checks. The Worker retains its slot while waiting.
- In an isolated crash experiment an actual Worker subprocess was killed before or after memo publication, dispatch, parking, wake or result persistence. The parent controlled publication and applied the records through the Projector. With a simulated Guest the original operation dispatched at most once. A committed memo followed by a crash before send produced zero dispatches and an unknown outcome. A stored reply survived takeover. Removing the insertion trigger in a negative control left a parked Turn asleep.

For repeatable correctness checks run the [sandbox acceptance tests](../sandboxes.md#acceptance) and the scheduling, parking and Kafka recovery suites. The real BoxLite tests exercise execution, files and model-visible tool results separately from the simulated timings. No external API latency or production throughput is inferred from these numbers.
