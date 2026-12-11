# ADR-0002. Admit platform Turns with a fixed opening message

The platform mailbox acknowledges delivery independently of Worker capacity. The scheduler selects an opening message and freezes the Conversation's desired model and logical Workspace in a single PostgreSQL transaction. A Worker claims the resulting Turn under a physical Pi Session lease and submits only its fixed opening message.

The scheduler finds eligible Sessions in PostgreSQL after a coalesced wake or a periodic reconciliation. It admits up to 32 Sessions in one synchronous transaction and continues to the next page while discovery is full. It uses the existing Session row and mailbox locks and inserts every eligible Turn with one SQL statement. A busy lock defers its own Session or Conversation to a later check. Workers are notified over the management socket after commit and claim the Turns through the existing lease transaction.

A platform Turn can include multiple consecutive native Pi runs. The platform delivery hooks keep steering and follow-up adoption at Pi's native boundaries. Pi can settle one answer and start its follow-up in one commit while the platform Turn continues with the same settings. The scheduler settles a started Turn from its durable opening receipt and the committed live state of its Conversation. Losing a Worker changes the Session lease and retains the Turn.

Managed Conversations receive external inputs through the platform mailbox. Native task-owned children can exchange messages directly inside their Harness; a message to a managed Conversation passes through platform admission.
