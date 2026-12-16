# 9. Route before dispatch and limit workspace commands to one submission

Accepted 2026-12-16

A Worker only needs its existing private sandbox endpoint. On first use under a lease, a command-free prepare request uses PostgreSQL's existing workspace reservation and Turn use. Only the backend that owns the ready allocation issues a bounded batch of expiring UUIDs. Commands carry a fixed backend, boot, allocation and operation. Forwarding may reach only that intended backend via a configured peer. A replacement process cannot spend the old numbers. Each backend ID must route to a unique serving process. No additional directory or service is required.

We tested plain HTTP, ordered WebSocket frames and receiver-issued numbers. An ordered connection refused duplicate frames but the same operation wrapped in two new sequence numbers still ran twice. With one-use numbers, ten copies sent via two endpoints produced one simulated dispatch. The existing private HTTP channel, Pi Durable 1.10.0 [Task memo](https://github.com/earendil-works/pi/blob/v1.10.0/packages/durable/README.md#L373) and PG ownership rows cover this boundary. The sender and execution services are trusted. A new Task initiated by the model is a separate operation.

The first invocation consumes a local number and persists it as pma.operation before sending. A recovered invocation with an existing memo must only retrieve results. The receiver consumes the number before asynchronous admission. The first binding and resource transitions require synchronous transactions.

Fast replies go straight to Pi. A slow completion inserts the first result under the Session lock, wakes a parked Turn and survives takeover until terminal projection. There is no placeholder for a workspace command. A crash between memo and send can yield zero executions. Unconfirmed delivery or losing a fast result can yield an unknown outcome. Never resend an uncertain command, including on a different route. MCP, Skill and platform operations keep synchronous admission.

Batch due Worker renewals with per-lease outcomes and monotonic expiry. Keep the original mail boundaries, moving the checks and reservation into one PG call. Slow projection must not retire a Worker after Pi has drained. Preserve the projection barrier and the separate cleanup timeout for genuine local stalls.

## Amendment, 2026-12-16, cooperative Stop and read-only admission

For workspace commands, Stop takes effect when the Worker observes it. Check the current claim, cancellation and monotonic deadline before preparing and again after the operation memo, immediately before sending. An in-flight command or a send during notification delay can still run. An HTTP timeout means an unknown outcome. Closing a Pi Task ends result collection and does not withdraw a command already sent.

Consume the one-use number and authorize each command in one fresh READ COMMITTED statement on the primary. Require the exact live lease, unreserved epoch, membership, frozen workspace, ready allocation and deadline. Check projected operation identity and conflicts when available. A concurrent revocation can commit after the statement snapshot. Previously accepted work can finish. Keep the reply and hosted tool paths unchanged.

Cached authorization allowed stale commands after a same-epoch handoff and required a revocation protocol for membership and workspace deletion. A prepared read removes dispatch row locks and keeps these changes visible to the next statement. No new grant store or queue is needed.

Drain active work and apply the schema, sandbox and Worker changes together. To roll back, drain again and restore the preceding admission function and matched application roles. No new business table or persistent route identity is introduced.
