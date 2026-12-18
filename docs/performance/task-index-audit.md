# Task index audit for managed Sessions

Read-path audit on 2026-12-18 against [65fe914](https://github.com/cookerpapa/pi-durable-managed-agents/tree/65fe914b2027f1002d9a1c67c1f3a204eea43549). The audit used an isolated PG 17.12 cluster. The [matched upgrade](https://github.com/cookerpapa/pi-managed-agents/blob/main/docs/runtime.md#matched-upgrade) now installs the primary-key-plus-live-index layout.

**Implemented hosted baseline** — retain the primary key on `(session_id,id)` and a live Task index on `(session_id,status,id)` restricted to `status <> 'terminal'`. Keep the stored columns and all query filters. Treat each additional historical index as a separate decision about scan latency.

| Previous secondary index | Consumer | Treatment |
|---|---|---|
| `tasks_by_status` | Kafka bootstrap, direct PG scans of unfinished Tasks, Turn admission, settlement, Stop and sleep | Restrict to nonterminal rows. Keep the key order. |
| `tasks_by_conversation` | Historical per-Conversation scans and a root filter during history collection | Remove full coverage. Hosted subagents have their own Sessions. Embedded Pi can still have multiple Conversations. |
| `tasks_by_kind` | Live generation check, tool cleanup and explicit historical kind scans | Use the live index for generation checks and the primary key for exact calls. Retire the full index. |
| `tasks_by_abort_requested` | Explicit storage scans by flag | Retire full coverage. Stopping a Session uses the Turn, live tasks and native abort processing. |
| `tasks_by_background` | Explicit storage scans by flag | Retire full coverage. Waiting for background work to finish checks live status across the Session. |

The five original secondary indexes mirrored Pi Durable 1.10.0 SQLite's storage indexes, scoped by physical Session. None of the five enforced identity or uniqueness. The four removed non-status indexes together accounted for 1,048 MiB of relation-attributed WAL in the [earlier 4 MiB replay](wal-sources.md). That is historical attribution. The precise savings of the proposed baseline under sustained load remain unverified.

## Where reads go

The installed Pi scheduler and Task graph each call `scanTasks({status})` for pending, running, waiting, sleeping and completing. [Kafka bootstrap](../../src/kafka-storage-view.ts) loads these from PG in one query and retrieves terminal dependencies by exact ID. Subsequent [Kafka-backed status scans](../../src/kafka-storage.ts) for live Tasks use memory. [Direct storage and the historical part of a merged scan](../../src/storage.ts) can bind all five filters. The latter limits PG to terminal records below the local ID boundary and excludes restored IDs.

In a traced run of 341 tests outside the dedicated storage suite, 1,045 Kafka-backed status scans ran in memory and 725 direct scans used PG. Two unfiltered scans per path also reached PG. The browser acceptance run added 50 in-memory status scans. No kind, Conversation or flag filters appeared in those `scanTasks` calls. The separate storage suite did exercise kind and flag filters. These counts describe the recorded runs. They exclude control SQL, bootstrap reads and lookups by ID.

[Turn admission](../../src/turn-admission.sql) and [wake checks](../../src/turn-stop.sql) need to know whether a live generation exists. [Settlement](../../src/turn-settlement.sql) checks all unfinished Tasks and relates tool replies by exact Task ID. [History collection](../../src/history-gc.ts) can scan old terminal Tasks with root, kind and JSON conditions. No layout demonstrated a cheap general solution for that maintenance query.

## Query and function measurements

The fixture had 320,000 Tasks across 10,004 Sessions. Four had 50,000 Tasks each. One had two unfinished rows, one had none, one had rare historical matches near the beginning, and one had 2,500 waiting rows. The other 10,000 Sessions had 12 Tasks each. The synthetic rows included padding. There were 7,502 live Tasks in total.

In the audit tables, “current” refers to the six-index layout at the audited commit. All six layouts returned the same results for 26 query shapes. Historical SQL was captured from `PostgresWork.scan` with its actual bounds. Times are warm server execution medians in ms from nine EXPLAIN ANALYZE runs after three warmups, with JIT and parallel gathering disabled. The cold-load row measures the SQL used when opening a Session on warm database pages. It excludes network, decoding and Pi initialization.

| Query | Current | Primary key only | Primary key + live index | Live + selective historical indexes |
|---|---:|---:|---:|---:|
| Load two unfinished Tasks | 0.021 | 13.545 | 0.018 | 0.018 |
| Load three terminal dependencies by ID | 0.024 | 0.024 | 0.023 | 0.023 |
| Page through root Conversation | 0.031 | 0.030 | 0.031 | 0.030 |
| Find an old non-root Conversation | 0.019 | 8.929 | 9.608 | 0.017 |
| Find an old compaction | 0.019 | 9.628 | 10.048 | 0.017 |
| Find an old abort request | 0.019 | 9.010 | 9.294 | 0.017 |
| Find an old background Task | 0.019 | 9.025 | 10.366 | 0.017 |
| Page recent tool Tasks | 0.036 | 0.037 | 0.038 | 0.036 |

With 2,500 waiting Tasks and no sleeping Task, the session-only partial index required 531 buffer accesses for the sleep check. The three-column partial index required two. A 257-row waiting page took 0.714 vs 0.064 ms respectively.

We separately called the real PG functions in rollback-only transactions on the 50,000-terminal-Task Session. Median local client times in ms cover each statement, excluding the outer commit or rollback. Each layout used a fresh connection, five warmups, 20 measured submissions, ten stops and ten settlements. We then sampled the nested plans with auto_explain.

| Function path | Current | Primary key + live index | Current rebuilt |
|---|---:|---:|---:|
| Submit mail and open a Turn | 5.51 | 0.75 | 5.05 |
| Stop a queued Turn | 4.04 | 0.35 | 3.91 |
| Settle a running Turn, including checking for successor work | 5.72 | 0.59 | 5.18 |

On both current-schema runs, the nested opening plan used the kind index and filtered out 25,000 finished generations. The queued Stop check used the full status index and filtered out 50,000 finished Tasks. Both checks used the live partial index in the candidate. A standalone generation predicate sometimes produced a sequential scan instead. The function timings above come from the actual function calls.

## Scope and tradeoffs

For a service that promises fast historical filters, the selective alternative adds separate partial indexes for non-root Conversations, kinds outside `pi.tool` and `pi.generation`, and each true flag. Combining those four predicates into one OR index caused the search for an old abort request to touch 2,143 buffers after 25,000 newer background Tasks were marked. A dedicated true-flag index still touched three. These controls measured the rare positive cases, with no guarantee for skewed common values.

[PostgreSQL must recognize an index predicate](https://www.postgresql.org/docs/17/indexes-partial.html) at planning time. Forced generic plans for parameterized direct status and historical filters sometimes missed the partial indexes. The fixed live-set query remained fast. The current [SessionQueries](../../src/postgres.ts) uses unnamed parameterized queries. Recheck plans before adopting named prepared statements, especially for direct PG mode.

The primary-key-plus-live-index fixture passed all 448 tests, the browser acceptance including a real Guest, and six Kafka recovery tests with two immediate restarts of the isolated PG instance. Index-only experiments do not establish stable latency for 10,000 simultaneous loops. The migration changes only the Task indexes and preserves the public Storage contract.

## Upgrade check

Both [fresh install](../../src/schema.sql) and [upgrade](../../src/postgres.ts) install `tasks_active`. On an isolated copy of the previous schema with 320,000 synthetic Tasks including 7,502 unfinished rows, an injected failure after dropping the old indexes rolled back the entire change. Four concurrent migration calls followed by a repeat left the original primary key and one valid partial index. The ordered digest of every column and the table file identity matched the pre-upgrade values. The [regression test](../../test/session-scheduler.test.ts) also checks historical filters after reopening the store.
