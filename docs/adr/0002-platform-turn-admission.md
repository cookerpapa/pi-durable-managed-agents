# ADR-0002. Admit one platform Turn per physical Session

The platform mailbox acknowledges delivery independently of Worker capacity. A physical Session has at most one active platform Turn, with frozen Session settings for the root Conversation. The Worker opens the Harness and reserves the next waiting message. The mailbox identifies the target Conversation and its native request ID. A replacement retries existing reservations using the same request ID.

A platform Turn can contain multiple consecutive native runs. An idle Harness starts from a mailbox reservation. Active Conversations take steers after tools and follow-ups at Pi's yield boundary. Native subagents keep their Pi Conversation and Task identities within the same Harness.

A deferred PostgreSQL trigger observes native mail receipts and records handoff. After all native Tasks, including background compaction, and mail reservations finish, PostgreSQL settles the Turn and admits any successor. A final assistant Entry can be read as soon as it is committed. Ordinary tool Tasks finish under their owning generation Task, so their terminal writes skip the Turn settlement trigger. Kafka projection uses the same triggers. A separate deferred trigger requeues the original Turn when its replacement Kafka epoch projects.
