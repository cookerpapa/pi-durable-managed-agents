# ADR-0003. Skip empty steer checks at tool boundaries

A committed steer or a user's promotion to steer sends a hint for its Conversation through the existing coalesced scheduler wake. The scheduler forwards it over the management socket to the physical Session's current Worker. The Worker scopes hints to the local lease epoch. The hint carries identities only. PostgreSQL retains queue order, lease validation and the authoritative reservation.

`afterTools` returns from memory when it has no hint. A hinted boundary tries the indexed mailbox once and adopts at most one message. An empty result, or a successful adoption of the last eligible message, clears only the hint observed before selection. The `onYield` follow-up boundary keeps its PostgreSQL check.

The Worker loads outstanding steers at claim and batches repair across its owned Sessions on reconnect and at the lease renewal cadence. A notification too large to carry individual destinations prompts the owners to repair. The prototype's mail delivery and read receipts remain backed by PostgreSQL and native Pi placement.
