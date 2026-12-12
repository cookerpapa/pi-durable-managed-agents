# ADR-0003. Skip empty steer checks at tool boundaries

A committed steer or a user's promotion to steer sends a hint for its Conversation through the existing coalesced scheduler wake. The scheduler forwards it over the management socket to the physical Session's current Worker. The Worker scopes hints to the local lease epoch. The hint carries identities only. PostgreSQL retains queue order, lease validation and the authoritative reservation.

`afterTools` returns from memory when it has no hint. A hinted boundary tries the indexed mailbox once and adopts at most one message. An empty result, or a successful adoption of the last eligible message, clears only the hint observed before selection. At `onYield`, reserve the oldest waiting message of either mode. Submit it when that Conversation's run clears, even if another Conversation or background compaction is still active. Later arrivals remain pending.

A Worker loads outstanding reservations once per claim. During execution it selects only pending mail and uses Pi commit notifications to retire local reservations. PostgreSQL can still show several reservations while projection catches up. A queued receipt keeps the Turn open until Pi places or terminates that submission. A replacement resumes outstanding reservations after the previous writer's ordered prefix is projected.

The Worker loads outstanding steers at claim and batches repair across its owned Sessions on reconnect and at the lease renewal cadence. A notification too large to carry individual destinations prompts the owners to repair. The prototype's mail delivery and read receipts remain backed by PostgreSQL and native Pi placement.
