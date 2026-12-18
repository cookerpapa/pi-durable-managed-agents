# ADR-0002. One independently scheduled Session per agent

See [decision 10](0010-platform-commands.md) for the current command path replacing direct mutations and branch polling.

Each managed agent has a physical Session, root Conversation, Kafka writer epoch and at most one active Turn. A Turn freezes that agent's workspace. Each new Pi run applies its Conversation's settings with the input. An interrupted run resumes with the committed settings. A steer keeps the current run's settings.

## Agent addresses and discovery

A Session UUID identifies an agent. The parent links define its address. Names are immutable and unique among siblings, including retired siblings until family collection. Reserve main, parent, IDs, dot segments and slash. Bare names select direct children. An absolute path starts at the sender's root. Resolve an explicit UUID only within that family. A manual fork starts a new tree. An ambiguous send during creation fails even with an absolute address.

Return the current address with the claim and render it in a Pi system section. Read the current family on demand with list_agents. Delivery keeps the original sender UUID and address in the adopted entry. Only a visible member of the same family can be a navigation target. Retain historical text after retirement or fork.

Use the open Session's authenticated live stream for coalesced family invalidations. Reload the assigned family on subscription, reconnect or change. Only the selected Session streams content. Creation and delivery receipts confirm their own operations independently of subsequent work.

## Order within a model response

All schedule operations, including list, run in model order. Direct messages form a second independent ordered group across all recipients. Each tool consults the current Pi tool slots and waits for earlier unfinished tasks of its own kind before reading plans or starting an operation. An earlier failure settles that position. Reject name-based changes to a plan after an attempt to create that name in the same response. Use the returned ID in a later response. This also protects a pre-existing plan after a name conflict.

The groups share no cursor or lock for ordering. Keep independent sandbox calls, delegation and directory reads parallel. Pi's sequential mode would serialize the whole batch. Waiting on a sleeping branch would also prevent the Worker from yielding its slot. Existing admission, replay and mailbox adoption rules apply.

## Agent tools and branch waits

The [agent tools](https://github.com/cookerpapa/pi-managed-agents/blob/main/docs/agents.md#subagents) execute independently of history projection. Replaying Tool Results cannot create children or deliver mail.

After Pi records the operation ID, the Worker's trusted agent tool adapter calls a restricted PostgreSQL function. The function checks the lease, fencing, Stop, deadline and permissions, then commits the change and its receipt together with synchronous commit enabled. Retries use the original operation ID and deadline with the current lease. A completed operation returns its stored result.

`subagent` succeeds once the child, initial mail and queued Turn commit. Its execution proceeds independently. `send_message` confirms mailbox delivery. Adoption is a later event. Return name conflicts and unavailable recipients as tool errors without a second failure letter.

Try creation immediately. Only a `branch` whose history has yet to reach PostgreSQL waits. End the transaction without reserving a name or creating a child. Pi parks the tool Task with the model request's cutoff Entry ID, its Session commit sequence, operation ID and original deadline.

Every second the adapter checks `pi_durable.sessions.next_seq` in one query per Worker for the distinct parent Sessions with waiting tasks. Skip empty batches and overlapping queries. When `next_seq > cutoff_commit_seq`, signal each matching wait once, even if Pi republishes the sleeping Task. Keep the original 120-second operation deadline across all attempts. The control function rechecks authority and exact Entry visibility on retry. The original cutoff stays fixed even if projection advances further.

Rebuild waits from native Tasks on takeover. Discard local waits on cancellation, expiry or loss of ownership. When projecting an ordered `work_parked`, the existing park check requeues the original Turn if its history dependency is met. This requires no Projector subscription, per-batch progress trigger, new wait table, column or index.

## Scheduled delivery

A schedule belongs to one Session. Its unique name, message, timing and next occurrence live in PostgreSQL. Agent changes use the current claim and tool receipt. Resolve a relative time once in the Pi operation memo. Users manage their own schedules through the Session API. Neither delegation nor a manual fork copies schedules.

The existing timer host runs an independent due scan. Lock each due plan and Session, send through accept_mail and advance the plan in one synchronous transaction. The occurrence key is the planned UTC instant. The most recent mailbox row and native Submission determine whether work is unfinished. Skip an overlapping recurrence and coalesce downtime to the latest due occurrence. Stop holds deliveries for explicit continuation. A plan pause affects future sends only. Retiring a Session deletes its plans. Adopted mail retains its original schedule label and time.

Use [cron-parser 5.10.7](https://github.com/harrisiirak/cron-parser/releases/tag/v5.10.7) (MIT) for timezone-aware forward and reverse calendar arithmetic. Its [iterator](https://github.com/harrisiirak/cron-parser/blob/v5.10.7/src/CronExpression.ts) bounds date searches and exposes minute fields for interval validation. [Croner](https://github.com/Hexagon/croner) (MIT) also provides in-process scheduling. We need only calendar evaluation and keep ownership, retry and crash recovery with PG. Export schedules as rows. Drain timers before downgrading and retain the rows and mail keys together.

## History and scheduling

`agent_links` records parentage. `history_links` records the visible Entry ranges. Branches share visible ancestor Entries through the parent model request's cutoff. Each child's new objects start above the inherited range, while its native commits start at one. The child takes the source agent configuration at the cutoff and starts fresh execution and provider state. Fresh children have no inherited Entries. Protect referenced history for the lifetime of the branch.

The existing deferred PostgreSQL triggers settle a Turn when all native Tasks and mail reservations are finished, or requeue the same Turn after a projected writer fence.

A sleeping Turn retains its sole active position and frozen configuration without holding a lease. Stop is durable on its target Turn. It requeues a sleeping Turn for native cancellation and pauses automatic mail activation for this Session until explicit user continuation. Children remain independent.

Explicit continuation targets the most recent settled Stop. Under the Session lock, pending mail takes the normal admission path. With an unanswered root run and no mail, the new Turn records the stopped Turn it continues. Its Worker submits a native continue once with a stable request ID. Stop settles the original Turn. Parking and fault recovery still reuse a Turn.

## Agent configuration

The accounts service offers an operator-selected subset of the Worker's Pi model catalog. Deployments choose IDs available on the configured proxy. Only the Worker needs the model credential. The browser receives model names, IDs and supported thinking levels. Changing a setting updates the assigned Session's desired agent under its existing lock. This neither schedules work nor writes native history. The next fresh Pi run applies the selection in the input commit, including a follow-up in the same Turn. A running generation keeps its committed configuration during steering and takeover. Child creation takes its existing as-of snapshot. A subsequent change belongs only to the selected Session. The subagent role remains runtime-owned.

## Session and history boundaries

A managed address selects the Session root. Native Conversations still belong to the SDK. A tool that rewrites text must carry the effective value with its receipt. A continuation requires an abort of an adopted root submission in the targeted Turn, or waiting mail. Session claims bind their storage path before any native writes. A branch retains a read-only source prefix independently of management membership. A user fork starts a separate family.
