# ADR-0002. One platform Turn per physical Session

One physical Session has one writer, one Harness and at most one active Turn. The Turn freezes the shared workspace, sandbox type and working directory. Each Conversation chooses its desired model, thinking level and instructions at the start of its own Pi run. Pi commits the applied configuration with the input. An interrupted run resumes from its committed state. A steer within that run keeps the same configuration.

Subagents are independent ownerless Conversations. Their pma.agent documents record the management parent, name and creating Tool Task. A branch inherits the model request's visible history. A fresh child inherits the agent configuration. A delegation acknowledges creation and delivery of the assignment. Only explicit send_message calls pass subsequent information between agents. The child can outlive the parent's run and receive more mail.

A deferred PostgreSQL trigger observes native mail receipts and records handoff. When every Task including background work has ended and no delivery is reserved, PostgreSQL settles the Turn, clears its lease, and admits a successor if needed. A separate deferred trigger requeues the original Turn on projected epoch change. The scheduler allocates physical Sessions. Workers handle idle recipients in the already leased Harness.
