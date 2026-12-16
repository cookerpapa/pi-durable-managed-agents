# 8. Authorize model requests under the current Turn lease

Accepted 2026-12-16

Checking PostgreSQL on every generation and compaction costs one round trip on the model path and still leaves a gap between checking and sending. Use the existing Worker grant, directed Stop notification and renewal. No new permission cache, timer or persistence is needed.

The claim transaction reads the managed Session's immutable assignment and verifies availability. The internal TurnClaim.managed value now carries tenant_id and assigned_user_id instead of a boolean. Kafka claims lock both the fencing row and queued Turn with SKIP LOCKED. If another claim commits after the scan starts, PostgreSQL can recheck the changed Turn and continue to the next candidate. Reuse the existing lease renewal to check continuing access and Stop. Disabled membership already requests Stop. Deleting a workspace requests Stop for unfinished Turns using it. An unavailable recovery claim must drain canceled work, not start a new model call. A successful renewal can keep the lease for cleanup even after model admission has closed.

Check the current local owner, Stop, cleanup, abort signal and monotonic deadline at the Pi Models port and before every actual HTTP send, including SDK retries. A warm Harness takes a fresh grant on each claim. A previously prepared HTTP request remains tied to the old owner. The scope passed to CLIProxyAPI comes from that grant.

A request may still leave between a control-plane change and its observation. An in-flight request or a retry inside the proxy can cost tokens. Under healthy conditions a missed notification is caught on the next renewal, normally a third of the lease duration. A stalled renewal cannot extend the local deadline. Tool admission keeps its transactional checks. Projector fencing still controls accepted history. Neither proves that an external request was canceled.
