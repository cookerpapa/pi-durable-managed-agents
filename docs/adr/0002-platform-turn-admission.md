# ADR-0002. One independently scheduled Session per agent

Each managed agent has a physical Session, root Conversation, Kafka writer epoch and at most one active Turn. A Turn freezes that agent's workspace. Each new Pi run applies its Conversation's settings with the input. An interrupted run resumes with the committed settings. A steer keeps the current run's settings.

Delegation and send_message return a submission acknowledgment. Only a successful, admitted native Tool Result can create a child or deliver mail. An ordered projection applies both in the sender transaction, including the partition cursor. PostgreSQL queues the recipient independently. A sender never waits for a child slot, final answer or delivery confirmation. Business failures send a system steer to the origin. Infrastructure failures roll back the transaction.

The management parent and the optional immutable branch cutoff live in agent_links. Branches share visible ancestor Entries through that cutoff. Each child's new objects start above the inherited range, while its native commits start at one. The child takes the source agent configuration at the cutoff and starts fresh execution and provider state. Fresh children have no inherited Entries. Protect referenced history for the lifetime of the branch.

The existing deferred PostgreSQL triggers settle a Turn when all native Tasks and mail reservations are finished, or requeue the same Turn after a projected writer fence.

A sleeping Turn retains its sole active position and frozen configuration without holding a lease. Stop is durable on its target Turn. It requeues a sleeping Turn for native cancellation and pauses automatic mail activation for this Session until explicit user continuation. Children remain independent.

Explicit continuation targets the most recent settled Stop. Under the Session lock, pending mail takes the normal admission path. With an unanswered root run and no mail, the new Turn records the stopped Turn it continues. Its Worker submits a native continue once with a stable request ID. Stop settles the original Turn. Parking and fault recovery still reuse a Turn.

## Agent configuration

The accounts service offers an operator-selected subset of the Worker's Pi model catalog. Deployments choose IDs available on the configured proxy. Only the Worker needs the model credential. The browser receives model names, IDs and supported thinking levels. Changing a setting updates the assigned Session's desired agent under its existing lock. This neither schedules work nor writes native history. The next fresh Pi run applies the selection in the input commit, including a follow-up in the same Turn. A running generation keeps its committed configuration during steering and takeover. Child creation takes its existing as-of snapshot. A subsequent change belongs only to the selected Session. The subagent role remains runtime-owned.

## Session and history boundaries

A managed address selects the Session root. Native Conversations still belong to the SDK. Before a park changes the Turn, the same projection transaction runs earlier deferred agent deliveries. A tool that rewrites text must carry the effective value with its receipt. A continuation requires an abort of an adopted root submission in the targeted Turn, or waiting mail. Session claims bind their storage path before any native writes. A branch retains a read-only source prefix independently of management membership. A user fork starts a separate family.
