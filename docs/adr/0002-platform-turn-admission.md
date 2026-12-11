# ADR-0002. Admit platform Turns with a fixed opening message

The platform mailbox acknowledges delivery independently of Worker capacity. The scheduler selects an opening message and freezes the Conversation's desired model and logical Workspace in a single PostgreSQL transaction. A Worker claims the resulting Turn under a physical Pi Session lease and submits only its fixed opening message.

Mail admission selects an opening message and freezes the desired configuration in the same transaction when the Conversation is idle. On a committed wake, the scheduler discovers claimable Sessions and signals Workers over the management socket. Workers claim through the existing lease transaction.

A platform Turn can include multiple consecutive native Pi runs. The platform delivery hooks keep steering and follow-up adoption at Pi's native boundaries. Pi can settle one answer and start its follow-up in one commit while the platform Turn continues with the same settings. A deferred PostgreSQL trigger settles a started Turn from its opening receipt and the committed live state, then admits any successor. The same trigger runs after Kafka projection. A separate deferred trigger requeues the original Turn when its replacement Kafka epoch projects.

Managed Conversations receive external inputs through the platform mailbox. Native task-owned children can exchange messages directly inside their Harness; a message to a managed Conversation passes through platform admission.
