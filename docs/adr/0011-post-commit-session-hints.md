# 11. Publish web hints after mail admission and claims

Accepted 2026-12-18. Amends [decision 1](0001-session-leases-and-directed-wakes.md).

PostgreSQL [serializes transactions that issue notifications](https://github.com/postgres/postgres/blob/REL_17_12/src/backend/commands/async.c#L852-L868) across channels until commit. In an isolated test a slow synchronous Turn claim delayed an unrelated asynchronous projection. A single partition lock timeout then restarted the consumer for all its partitions.

Keep the mailbox, Turn, lease, fencing, execution intents and Kafka position in their existing transactions. After a user message opens a Turn or a Worker acquires leases, the caller batches Session refreshes on the existing notification connection. Reuse the root-aware family payload. The scheduler wake for a new Turn retains its existing batching policy. Timing of UI hints conveys no authority. A committed change can outlive its sender.

Use the SSE heartbeat for bounded, batched reconciliation of watched Sessions, internal lease changes and the active members of watched families. Do not read a transcript on every heartbeat. A hint can be duplicated, missed or arrive after the corresponding work finishes. Web clients read the current authorized view. Stop and revocation retain their existing transactional delivery. Schedules, child creation, handoff and continuation have separate callers and keep their notifications.

A PostgreSQL lock timeout with a confirmed rollback may retry the original batch on its partition after backoff. Read the durable position again, discard speculative state, and recheck assignment before retry. The transaction still locks and checks the offset. Ambiguous commits, disconnects and unexpected positions keep the full recovery path.

Upgrade the API, Worker, Projector and database functions together after draining. No new table, column, channel or external service is required. To roll back, drain again and reinstall the previous mail admission and Turn trigger functions with the previous binaries.
