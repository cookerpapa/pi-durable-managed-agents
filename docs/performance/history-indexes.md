# History indexes and idle Session checks

Measured against [d5a5552](https://github.com/cookerpapa/pi-durable-managed-agents/tree/d5a5552476752af2146919eb6d0e5f1264e5ad2b) on PostgreSQL 17.12 with Pi Durable 1.10.0. The [migration](../../src/history-indexes.sql) replaces six full indexes in a single transaction. New and upgraded databases use the same definitions.

## Read paths

| Table | Indexed rows | Remaining reads |
|---|---|---|
| Entries and Submissions | Non-root Conversations | Each managed agent has its own Session. Root pages can follow the primary key in either direction. The head-marker and request lookup indexes stay in place. |
| Submissions by status | All except done | Cold loads need queued and placed receipts. Keeping unanswered rows also protects sparse historical lookups. |
| Conversations | Each owner index includes only rows with a value for that owner | The root has no owner. Embedded SDK children can still be located by owning Conversation or Task. |
| Document revisions | Base revisions | Direct storage and branch creation find the last base before a cutoff. The primary key supplies subsequent deltas and full revision scans. |

The cost depends on history shape. With one child Entry among 50,000 records, a descending page took 0.014 ms before and 0.012 ms with the new layout. Inverting the distribution to one root Entry and 49,999 child Entries raised the root lookup from 0.015 to 5.623 ms. Generic plans that cannot prove a parameter matches a [partial index](https://www.postgresql.org/docs/17/indexes-partial.html) can also scan more history. The managed Worker uses unnamed queries and independent Session histories. Embedded callers retain the same Storage filters and results.

## Idle checks

The active Turn index covers queued, running and sleeping. Keep the Turn state constraint, index and explicit state lists in sync when introducing another state. An outstanding lease also blocks a history edit or collection. GC checks leases separately so the planner can use each unique index independently.

| Warm SQL median | Previous | Upgraded |
|---|---:|---:|
| Fork idle check | 9.862 ms | 0.009 ms |
| Check one member before a history edit | 14.186 ms | 0.082 ms |
| Select one due source for GC | 13.812 ms | 1.357 ms |

The isolated fixture contained 190,000 completed Turns, 8,000 running, 1,000 queued and 1,000 sleeping. Measurements cover the individual queries with JIT and parallel gathering disabled. Each used two warmups followed by five or seven EXPLAIN ANALYZE samples. The upgraded Fork query touched two shared buffers. The upgrade test interrupted the migration after dropping the old indexes, verified rollback, then checked row fingerprints, index identities and projection positions after concurrent and repeated migrations.

## Projection cost

A simulated model drove a real Pi Harness through 24 echo calls. Each recording was replayed for 128 Sessions through the production partition projection code in batches of 128, once in each layout order. We compared WAL insert position deltas, all nine native tables, Turn completion and the final partition cursor.

| Recording | Previous WAL | Six partial indexes | Reduction |
|---|---:|---:|---:|
| 246 commits per Session without draft updates | 41.00 MiB | 39.73 MiB | 3.10% |
| 271 commits including 25 draft updates per Session | 46.02 MiB | 44.75 MiB | 2.77% |

These are isolated replay measurements. They exclude broker latency and live model requests. The draft locator remains indexed for retention and the document scope indexes still cover direct Storage pagination. All eight Turn indexes are unchanged.

## Follow-up on draft writes

The [provisional draft policy](../adr/0001-session-leases-and-directed-wakes.md#recovery-and-retention) removes the draft pointer and its index. A new isolated comparison used edb24b6 as the baseline with all six partial indexes already installed. One Pi 1.10.0 recording contained 271 commits, including 25 drafts and 24 echo calls. We replayed it for 128 Sessions in batches of 128, in both layout orders. The two baseline runs averaged 44.76 MiB of WAL. Omitting the pointer updates averaged 40.56 MiB, a 9.4% reduction. Updates to the documents table fell from 6,400 to zero in this workload. Final row counts and fingerprints across the nine native tables matched after excluding the retired field. All 128 Turns completed and the partition cursor reached 34,688 in each replay. The experiment measured projection write volume only.

With a real three-broker Kafka cluster, a simulated model and a completed echo tool, we killed the first Worker after its second projected draft. The replacement received the original input and the tool result, retried generation and completed the same Turn. The tool ran once. Stop on the original live Worker retained an interrupted Entry. Stop after the process died prevented a retry and left no partial answer.
