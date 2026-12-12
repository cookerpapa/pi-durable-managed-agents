# Pi Durable managed agents

This prototype runs Pi Durable 1.10.0 with direct PostgreSQL and Kafka-backed implementations of its public `Storage` interface. The PostgreSQL schema follows Pi's SQLite model. Entries are appended, task and submission records hold their latest values, and documents retain bases and deltas according to Pi's document policy. A fork keeps its parent's entry IDs and cutoff.

## Open a Session

Use Node.js 22.19 or later and an existing PostgreSQL database. Use a persistent UUID for each physical Pi Session.

```ts
import { Pool } from "pg";
import { Harness } from "@earendil-works/pi-durable";
import { BACKGROUND_CONTEXT as context } from "@earendil-works/chord/context";
import { migratePostgres, PostgresStorage } from "./src/index.ts";

const pool = new Pool({ connectionString: process.env.DATABASE_URL });
await migratePostgres(pool);
const storage = await PostgresStorage.open(pool, sessionId);
const harness = await Harness.open(storage, { models, registry }, context);
harness.resume();
```

Supply the model collection and tool registry when opening the Harness, including after a restart. Call `harness.close(context)` before ending the application-owned connection pool.

Pi can submit multiple batches together. Each accepted batch receives its own sequence. Direct PostgreSQL writes lock the Session once per group, stop at the first validation refusal and acknowledge the accepted prefix after synchronous commit. Kafka writes keep one record per batch. An uncertain send retires the writer and preserves receipts for previously confirmed batches. The adapter expects one driving Harness per Session. Different Sessions can commit concurrently.

When a commit contains just one document delta, the adapter calls a PostgreSQL function to validate the document, append the revision and advance the Session counters in one round trip after acquiring the lease lock.

The Worker streams text and thinking to Pi and forwards tool calls with the successful final model response. It sets `progress.persistWithinMs` to zero to avoid extra buffering after Pi's progress throttle. A live snapshot may still precede the durable commit. Only confirmed progress is recoverable.

## Subagents

The Worker installs `createSubagentExtension(storage, post)` with a lease-bound platform mailbox sender. The tool takes a task, an optional Session-wide name and a context mode.

- `branch` forks the parent Conversation at the cutoff of the model request that produced the call. The tool saves that cutoff in the generation Task's native memo before the tool round starts.
- `fresh` creates a child with its own empty transcript and the parent's agent configuration.

Each child is an independent ownerless Pi Conversation in the same Harness. The native `pma.agent` document stores its management parent, name and creating Task ID. Branch ancestry controls visible history independently of that relationship. The tool returns the child ID, name and assignment message ID after mailbox acceptance. The parent can finish immediately. Each agent keeps its own final answers and can delegate again.

`send_message` accepts a Conversation ID, an agent name, `"main"` or `"parent"`, plus a message and either `"steer"` or `"followUp"`. An unnamed child gets `agent-<conversation ID>`. Use `listAgents(storage, context)` to list the child identities.

```json
{"target":"parent","mode":"steer","message":"The tests passed."}
```

Assignments and replies use the same platform mailbox. The sending Tool Task supplies the stable request key. Replaying a creation or delivery after a lost acknowledgment resolves the same child and mail. Local delivery wakes the owning Worker after the mailbox commit. A previously idle recipient can start while another agent runs in the same Turn.

## Platform mailbox

Use `PlatformMailbox.accept()` at the platform ingress. PostgreSQL acknowledges the message before any Worker needs to open the Session. A message names the physical Session and its recipient Conversation. Use the reserved root Conversation ID when the root has not been created yet. A scheduled producer uses `source: "schedule"`, the plan ID as `senderId`, and the scheduled occurrence as `requestKey`.

```ts
import { ROOT_CONVERSATION_ID } from "@earendil-works/pi-durable";
import { PlatformMailbox, PlatformTurns, SessionWakeNotifier } from "./src/index.ts";

// Create once in the API process and share across requests.
const wake = new SessionWakeNotifier(pool.options);
const mail = new PlatformMailbox(pool, wake);
const target = { sessionId, conversationId: ROOT_CONVERSATION_ID };
await new PlatformTurns(pool, wake).configure(target, {
    model: { provider, modelId },
    workspace: { workspaceId, sandboxType, cwd },
});
const accepted = await mail.accept(target, {
    source: "user", senderId: userId, requestKey, mode: "followUp", content: "Check the new result",
});
```

User, Agent, and schedule mail choose `steer` or `followUp`. The choice is stored when the mail arrives.

Admission uses one PostgreSQL function call with synchronous commit. A Session with pending mail can have one queued or running Turn, with its shared Workspace, sandbox type and working directory frozen when the Turn is created. The delivery receipt identifies the mail. After claiming a Turn and opening the Harness, the Worker recovers outstanding reservations for all Conversations. If the Harness has no active Tasks and no reservations, the Worker reserves the oldest pending mail in the Session. Pending mail remains editable until reserved.

Each Conversation takes at most one platform message per boundary.

- At `afterTools`, a local hint lets the Worker skip empty checks. One reservation takes all pending steers. Pi adopts them together from its native Inbox.
- At `onYield`, one reservation takes all pending steers and the earliest follow-up in mailbox order. Once Pi commits the answer and clears the run, the Worker starts the next run with this batch. Later mail waits for its next boundary or Turn.

Each input keeps a separate request ID, Submission and Entry. The Worker tracks reservations through `harness.observeCommits`. A replacement reuses the projected receipts and outstanding reservations. If a failed run left inputs queued, one Pi transaction places those inputs and starts their generation.

Use `PlatformTurns.configure` with the recipient's Conversation ID to set the desired model, thinking level and instructions. Only the root can set the shared Workspace. Each new run applies its Conversation's settings to `pi.agent` in the input commit. A steer during a run and a resumed generation retain the settings already in use. See [the delivery decision](docs/adr/0003-owner-steer-hints.md).

Native `Submission.entry` determines whether a message has been placed in history. `status()` returns the platform message ID and the native receipt and Entry ID if available. `pendingUser()` omits messages once Pi has placed them. A combined history loader can pass its PostgreSQL snapshot client to `pendingUser()` so both parts of the page use the same snapshot.

## Scheduler and Worker

Run one wake scheduler and any number of Worker replicas. A shared notifier merges wake requests for 25 ms per sender process and publishes them on a separate PostgreSQL connection. Close it with `await wake.close()` on API shutdown. A committed queued Turn can wake an available Worker. Hints for both mail modes go to the current owner. The scheduler also checks PostgreSQL once a second for reconciliation. The selected Worker changes a Turn from `queued` to `running`. A PostgreSQL trigger creates a fresh lease ID and sets its deadline on that Turn in the same transaction.

A deferred PostgreSQL trigger keeps the reservation in `sending` while a native input is `queued`. Placement or terminal disposition moves it to `handed_off` in the projection transaction. Only a receipt with an Entry counts as read. Terminal receipts also trigger a Turn settlement check. The deferred triggers settle the Session Turn after all native tasks, including background compaction, and outstanding mail reservations have finished. Ordinary tool completions skip the Turn settlement check. A final assistant Entry is available as soon as it is committed. The same transaction can open a successor for waiting mail. The Turn states are `queued`, `running`, and `completed`. Pi's submission retains its native outcome. The scheduler reacts to the commit notification and also checks for available work periodically.

Build the Worker image with `docker build -t pma-session-worker .`. The image starts a Worker by default. Pass `scheduler` as the container argument to start the wake scheduler with the same image. The scheduler initializes the PostgreSQL schema on startup. Both roles use `PMA_DATABASE_URL` and a mounted `PMA_WORKER_SECRET_FILE`.

The scheduler listens at `PMA_SCHEDULER_HOST` and `PMA_SCHEDULER_PORT`, defaulting to `127.0.0.1:8318`. For separate containers, bind it on the private network. Set the Worker’s `PMA_SCHEDULER_URL` to its `/worker` WebSocket address, and configure `PMA_PROXY_BASE_URL`, `PMA_PROXY_API_KEY_FILE` and `PMA_MODEL_ID` for the model provider. The Worker defaults to four Harness slots and thirty seconds each for `PMA_LEASE_SECONDS` and `PMA_DRAIN_SECONDS`.

Each wake can claim up to `PMA_WORKER_CLAIM_BATCH` Sessions, eight by default, bounded by the Worker's free Harness slots. A physical Session can hold one Turn lease. The Session's Kafka writer epoch lives in `pma_platform.session_fencing`. The Worker reports the claimed Sessions and its new available capacity after each claim.

The scheduler and Worker read the pending queue in `(created_at, session_id)` order. The partial index `platform_turns_queued` covers only queued Turns. A Worker with a preferred Session first tries to lock that Session, then fills any remaining slots from the queue in the same transaction. Both steps skip locked Sessions and exclude those already held locally. The transaction rechecks eligibility under the Session locks before granting leases. Direct PostgreSQL mode also considers abandoned running Turns in creation order. Kafka recovery waits for the projected fence.

The scheduler discounts a wake's advertised capacity for one second. If the reply is late it checks PG again and can wake another Worker. Each claim transaction has a ten-second statement timeout and a ten-second idle timeout so a paused claimant cannot keep a Session locked indefinitely. The scheduler pings management sockets every 15 seconds and drops connections still missing a pong at the next check. During same-epoch reconnects, hints can briefly reach both sockets reporting a Session. PG still validates the lease on reservation.

In direct PostgreSQL mode, Workers retain recently read and committed Entry bodies in a 64 MiB memory cache. PostgreSQL still selects the visible Entry IDs and their commit sequence, including Fork cutoffs and compaction boundaries. A Worker that releases a settled Session can advertise its cached history for five minutes. The scheduler prefers that Worker when it has a free slot, and its claim tries the named Session before filling the rest of the batch.

On shutdown the Worker stops offering new slots and continues renewing leases during drain. If the drain deadline arrives, it stops the local Harness and makes the unfinished Session eligible for recovery. Workers automatically reconnect to a restarted wake scheduler; active leases continue while the management connection is down.

When a Session loses its lease, the Worker interrupts that Harness and keeps its slot occupied during cleanup. If cleanup stalls for `PMA_CLEANUP_SECONDS` (default 30), the Worker stops taking new claims. Healthy Sessions continue renewing and receiving hints for up to `PMA_RETIRE_DRAIN_SECONDS` (default 60). As soon as they finish, or the drain deadline arrives, the Worker entrypoint exits with code 1. Hosts embedding `startSessionWorker` must replace the process when its `retired` promise resolves. Active work has no runtime limit from these timers.

Configure a supervisor to replace failed processes and restart containers on failed liveness checks. The image probes the local event loop on `127.0.0.1:8319` (`PMA_LIVENESS_PORT`). The probe runs every 15 seconds with a three-second timeout and three retries. The Docker health status alone does not restart a hung container.

## Kafka-backed Worker and Projector

For the 1.10.0 upgrade, check `PMA_MODEL_ID` and saved model settings against the pinned provider catalog. For example, the new default OpenAI catalog omits `gpt-4`. Drain old writers and run `migratePostgres` before starting the new roles together. The migration updates the Task status constraint, document delta checks and Turn settlement function. A sleeping retry holds its Worker slot and lease until Pi's timer resumes the Task. A quiet Harness can have sleeping work. Keep old binaries out of the upgraded deployment once it starts writing the new task and document versions.

Set `PMA_KAFKA_BROKERS` (comma-separated broker addresses) and `PMA_KAFKA_TOPIC` on the Worker, Projector, and fence publisher. The scheduler only needs the topic name. Create the topic with a fixed partition count, replication factor 3, and `min.insync.replicas=2`. The Projector and fence publisher run as separate roles with the same `PMA_DATABASE_URL`.

```sh
node src/main.ts projector
node src/main.ts fences
```

A managed Session starts at epoch 1. Its first Turn is claimable as soon as it is queued. The first lease transaction initializes the native storage row, and the first projected Kafka record establishes the Session's partition.

The fence publisher checks for expired leases in batches of 128. The PG function `pma_platform.expire_turn_leases(integer)` locks each Session, rechecks its deadline, and durably reserves a new epoch. The effective epoch stays unchanged. The publisher scans reservations by ascending Session ID across pages, sends the effective epoch plus one to each Session's Kafka partition, and waits one second between scans. Up to 128 deliveries may await acknowledgement at once. A slow acknowledgement holds one slot. At 30 seconds without an acknowledgement the publisher exits for replacement. The next process scans from the beginning and retries the same pending epochs.

When the fence is projected, the Projector advances the effective epoch and clears its reservation. A deferred PostgreSQL trigger in the same transaction clears the previous lease, requeues the original Turn if it is still running, and wakes the scheduler. A completed Turn remains completed. The scheduler wakes Workers for claimable Turns. After a recovery fence becomes visible, a Worker can claim the requeued Turn and open its Harness.

On normal completion, the transaction projecting the final native batch settles the Turn, clears its lease, and admits any successor. The next Worker reuses the Kafka epoch with a fresh PG lease ID. A Worker can keep the settled Harness idle in memory for five minutes and return its active slot immediately. Each Worker keeps at most 32 idle Harnesses under a separate 64 MiB estimated cache budget. If the scheduler sends the next Turn to that Worker, the Worker reuses the Harness when the claimed Session epoch and projected sequence still match. It binds the new Turn lease and configuration before submitting input. Idle Harnesses have no write permission. A miss opens the projected snapshot as usual. For a Turn with no remaining work at startup, the Worker waits for any startup writes to be projected before asking PostgreSQL to settle it.

On a cold open, the Kafka Worker reads Conversations, live Tasks, queued and placed Submissions, documents, draft references and Session counters in one short snapshot. It preloads terminal results named by waiting Tasks and recent task wakes in one batched query. Other completed Tasks and settled Submissions stay in PostgreSQL until requested. IDs restored at open stay local when their status changes. Historical scans merge both sources in ID order, including across warm reuse.

Pi checks request IDs before admission. The Worker always checks local receipts, even when projection lags. For a platform letter reserved under the current lease it can skip looking for a historical settlement during that delivery, since projection would already have removed the letter from the deliverable set. Other retries, including child submissions, can recover the original receipt by Conversation and request ID.

Pi requests older Entries from PostgreSQL by ID, head marker or page, using the existing indexes. Each local storage view uses its snapshot's `next_id` to bound those queries. A new Fork uses the local parent links and their inclusive cutoffs even while projection lags. Pi selects the active context from the latest visible head marker. A Conversation without a marker can still need its entire history.

Each Worker opens one idempotent Kafka producer. A single Storage adapter owns each Session's lease, epoch, ID allocator and ordered commits. Its replaceable view retains new records after Kafka acknowledgement and charges each distinct historical record fetched from PostgreSQL once against the idle budget.

After an estimated 8 MiB of new writes in a view, a regular synchronous lease renewal also returns the projected Session sequence. The estimate uses three times the encoded bytes, including updates. When projection has caught up, the Worker can build a smaller view from a fresh PG snapshot and any retained Kafka drafts. It installs the candidate only if the lease, counters and local activity checks still pass. A concurrent read, allocation, write, delivery or owner transition invalidates the attempt. The Harness and active tasks continue on the same adapter. The Worker reports successful switches in `stats.storageRefreshes`. If a rebuild fails or projection stays behind, the current view remains usable. This is opportunistic reclamation with no hard limit on active Session memory.

The model adapter forwards streaming text and thinking and delivers tool calls with the complete response. Pi's draft checkpoints go to Kafka. The Projector keeps their first offset per active draft in PG and projects complete entries and execution state. A replacement Worker reads the retained Kafka draft from its stored start through the partition cursor in the same PostgreSQL snapshot as Pi's native state. The cursor identifies the first offset outside the replay range. The online Harness runs tools after ACK. Both Turn triggers run in the projection transaction when native state arrives via Kafka.

For each partition, PG commits the native rows, draft references, effective writer epoch, and next Kafka offset together with `synchronous_commit=off`. The Projector applies consecutive accepted commits with bulk SQL. Document creation, copying and retirement follow the native storage path at their original positions in the same transaction. After a disconnect or a partition reassignment, the Projector rereads PG's committed position and resumes there. After a PG process crash, PostgreSQL first recovers its data from WAL, then the Projector reapplies any lost asynchronous tail from Kafka. Retain the Kafka prefix required by both partition positions and active drafts. For recovery experiments, disable time and size expiry on the test topic.

Drain outstanding delegations and previous writers before upgrading the scheduler, Workers and Projectors together. Start the fence publisher. The migration moves `conversation_settings.desired_model` into `desired_agent.model` and drops `turns.model_snapshot`. Existing queued work takes the desired model at run admission. Existing historical tool-owned Conversations retain their original history. Only children created by the new extension get a `pma.agent` identity. The queue migration builds `platform_turns_queued` and drops `platform_turns_claimable` in one transaction. Allow time for the index build on large Turn tables. The mailbox migration removes the single-reservation index and restores outstanding queued platform submissions to `sending`. It admits a Turn for any of those Sessions that already settled and can run. The scheduler and Workers must agree on the Kafka topic and lease admission rules. If the previous deployment registered a pg_cron job, remove its `pma-turn-lease-expiry:<application database>` job in the cron metadata database under the role that registered it.

The Kafka recovery suite uses a disposable PostgreSQL instance and a three-broker Kafka test cluster. Set `PMA_TEST_DATABASE_URL` and `PMA_TEST_KAFKA_BROKERS` and run `npm test -- test/kafka-recovery.test.ts`. The suite tests lease expiration through the fence publisher. For the PG crash case, set `PMA_TEST_RESTART_POSTGRES` to a test-only executable that stops this isolated database in immediate mode and starts it again. The test instance needs a sufficiently delayed asynchronous WAL flush to exercise loss of the acknowledged tail.

## Native user mailbox

The host opens the writable Harness and authorizes the user and Conversation. Create a mailbox with that Harness, its storage, and the authenticated user's ID.

```ts
import { createUserMailbox } from "./src/index.ts";

const mailbox = createUserMailbox({ harness, storage, conversation, userId });
const submission = await mailbox.submit({ requestId, mode: "steer", content: "Check the new result" }, context);
const queued = await mailbox.pending(context);
```

Reuse a request ID when retrying the same submission and use a fresh one to send a withdrawn draft again. `pending()` returns the user's queued items in inbox order. Use `move({ id, relativeTo, position }, context)` to place an item before or after another of that user's queued inputs, and `changeMode(id, mode, context)` to switch a waiting input between `steer` and `followUp`. Both changes update the native Inbox inside a Conversation commit. `withdraw(id, context)` uses Pi's native abort and returns the draft on success. An input that Pi has placed is part of the conversation history.

This lower-level interface is available for inputs that already belong to an open, writable Harness. Platform-facing user admission uses the platform mailbox above.

## Verification

The [tool reply experiment](docs/performance/tool-reply-recovery.md) exercises delayed delivery, Kafka fencing and PostgreSQL rollback in an isolated database.

```sh
npm ci
npm run typecheck
PMA_TEST_DATABASE_URL=postgresql://user:password@localhost:5432/test_db npm test
```

Use a disposable database for testing. The suite creates the `pi_durable` and `pma_platform` schemas and leaves randomly named test Sessions in it. The scheduler tests also create and remove temporary databases so their Workers claim only that test's mail. The PostgreSQL test role needs permission to create those databases. With no `PMA_TEST_DATABASE_URL`, the suite runs the SQLite reference checks. The PostgreSQL suite covers the SDK contract, directed wakes, mailbox admission, per-run agent settings, shared Turn workspaces, lease races and takeover with separate Worker processes.

The live subagent smoke test uses an OpenAI Responses-compatible proxy and a real model. It sends a synthetic marker and verifies that a branch can read it, a fresh child cannot, and the parent sees only the assignment acknowledgment. Supply a loopback proxy base URL ending in `/v1`, a file containing the proxy's client key, a model ID from the pinned Pi catalog, and a test PG connection.

```sh
PMA_PROXY_BASE_URL=http://127.0.0.1:8317/v1 \
PMA_PROXY_API_KEY_FILE=/path/to/local-proxy-key \
PMA_MODEL_ID=gpt-5.6-luna \
PMA_TEST_DATABASE_URL=postgresql://user:password@localhost:5432/test_db \
npm run test:subagent:live
```

The storage implementation is adapted from [Pi Durable 1.0.0's SQLite backend](https://github.com/earendil-works/pi/blob/a13d35a742c6ef8462812a28fbe1d8c8b7431c32/packages/durable/src/storage/sqlite/storage.ts). The upstream MIT notice is in [LICENSE-PI-DURABLE](LICENSE-PI-DURABLE).
