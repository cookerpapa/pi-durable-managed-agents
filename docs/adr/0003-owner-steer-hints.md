# ADR-0003. Directed mail and Pi input boundaries

The platform mailbox owns order, edits, withdrawal and reservations for user, schedule, agent and system inputs. The committed mailbox wakes an idle Session or hints its current owner. Independent senders share the recipient mailbox order. Claims, reconnects and periodic repair cover missed hints. A hint authorizes no write.

At the end of a tool batch reserve all pending steers in mailbox order, skipping the query without a hint. At yield reserve all remaining steers and the earliest follow-up, in position order. Pi commits the current answer first. The Worker starts the next run with exactly the reserved batch. Each input keeps its own Entry, request ID and Submission. A replacement reuses held IDs and queued receipts. Later mail stays eligible for its next boundary.

The Session row serializes delivery, reservation, reordering and withdrawal. A request key binds the original input under its sender and source. Mode and queue position are editable. The original input remains available for retries for the lifetime of the mailbox record.

The first projected platform user Submission with an Entry marks that message read. The existing handoff trigger notifies Session API replicas in the same transaction. A shared listener delivers these IDs to authorized viewers. Session lifecycle hints cause a coalesced read of current state. Streams start listening before reading the snapshot and reconcile outstanding message IDs on reconnect. Notifications carry no content and have no durable cursor.
