# ADR-0003. Directed mail and Pi input boundaries

The platform mailbox owns order, edits, withdrawal and reservations for user, schedule and agent inputs. A sender in the same Harness marks the recipient locally after commit. External senders coalesce directed hints to the owning Worker. Claims, reconnects and periodic repair cover missed hints. A hint authorizes no write.

At the end of a tool batch reserve all pending steers in mailbox order, skipping the query without a hint. At yield reserve all remaining steers and the earliest follow-up, in position order. Pi commits the current answer first. The Worker starts the next run with exactly the reserved batch. Each input keeps its own Entry, request ID and Submission. A replacement reuses held IDs and queued receipts. Later mail stays eligible for its next boundary. An idle recipient can start on its oldest mail while a sibling runs.
