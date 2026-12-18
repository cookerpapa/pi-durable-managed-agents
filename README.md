# Pi Durable managed agents

This prototype runs Pi Durable 1.10.0 with direct PostgreSQL and Kafka-backed implementations of its public `Storage` interface. The PostgreSQL schema follows Pi's SQLite model. Entries are appended, task and submission records hold their latest values, and documents retain bases and deltas according to Pi's document policy. A fork keeps its parent's entry IDs and cutoff.

## Managed sandbox tools

Use the [sandbox runbook](docs/sandboxes.md) to start the private execution service and enable Bash, read, write and edit on Workers. [Workspace ownership](docs/adr/0004-workspace-sandboxes.md) covers shared compute, persistence, handoff and idle expiry. Pure conversation does not allocate a VM.

### Read images

Paste a screenshot, drop files on the composer or use the paperclip. Ask the Agent to read the attached image. For existing workspace files, use **文件** and **引用**. A remote `read` of a supported image returns the pixels to a vision-capable model. The Guest preserves originals that meet the model limits and otherwise prepares a smaller image. Expand the confirmed tool result to see the version the Agent read. Click the preview to open it at its stored size.

The existing Pi tool result retains this version even if the file changes. Forks share visible history. After compaction, images outside the kept range no longer accompany model requests. This does not delete the underlying Entry. The workspace remains the place to keep the source file. [Read limits and image deployment](docs/sandboxes.md#reading-images) · [Decision 6](docs/adr/0006-read-images.md)

## Skills and public development networking

New managed sandboxes have outbound public IPv4 access with private ingress. Read the [sandbox network and image requirements](docs/sandboxes.md#public-ipv4-and-private-ingress) before upgrading. A program in the Guest can transmit workspace data to a public server. Only run trusted projects and install packages from trusted authors.

**管理 Skill** in the workspace header lists and manages folders. The default scope is the current workspace. Choosing `user` intentionally shares a Skill with all that member's workspaces in the selected space. The Agent can select this scope directly. Each Skill folder needs a UTF-8 [SKILL.md](https://agentskills.io/specification) with YAML name and description. Keep the name lowercase, up to 64 letters or digits with single hyphens between words. Include scripts and reference files in the directory.

| Location | Visibility |
|---|---|
| `/workspace/.agents/skills/review/SKILL.md` | Writable by agents using that workspace, including children |
| `/skills/pdf/SKILL.md` | Read-only Guest mount for this tenant and user |

The Worker discovers direct subdirectories on the first model request of each claim, including a warm claim, and after successful tool changes. A cached Pi section contains metadata and absolute paths. Both scopes remain visible when names coincide. The model is instructed to prefer the workspace copy and call `read` for the relevant instructions. A branch or user fork discovers the catalog at its own workspace. Deleting a Session leaves files alone.

The following examples show individual tool calls.

```jsonl
{"action":"install","source":"anthropics/skills/skills/pdf","scope":"user","ref":"main"}
{"action":"install","source":"/workspace/my-packages/review"}
{"action":"list"}
{"action":"refresh"}
{"action":"remove","name":"review","scope":"workspace"}
```

The `skill` tool accepts one object per call. For GitHub, supply owner/repository plus an optional directory and ref, or paste a public GitHub tree link. For refs containing a slash, use the separate ref field. No GitHub credentials are sent. A successful remote installation reports the selected commit. Same-scope name collisions are refused. Remove deletes the entire named folder. Old Guest paths can remain cached for several seconds after removal or replacement. Historical prompts and previous tool reads remain in history. They cannot restore a deleted package.

Agents can also clone into a temporary directory with Bash and copy a complete package into the workspace Skill directory. Call `skill` with `action: "refresh"` after manual edits, or after web changes that need to be visible in the current Turn. The next fresh claim picks them up automatically. The manager never runs package scripts. All Agent shell activity stays in Guest.

## Workspace MCP access

A signed-in member can open **管理 MCP** on a workspace, choose **添加连接**, supply a short name such as `gitlab`, an HTTPS Streamable HTTP endpoint and an optional bearer token. Saving connects to the server and reads its tool catalog. **Every workspace starts disabled.** Inspect the tools and choose **授权此工作区** separately in each workspace. This gives its existing and future agents, children and scheduled work the same access. Other members, including space administrators, cannot grant or use your connections. Only grant a trusted server the permissions you want the Agent to exercise. Its tools may change external data.

New grants and catalog changes become visible on the next Worker claim. Pi offers `tool_search` for discovery and loads selected tools on the next model request. Revoke blocks new dispatches, including calls from an already running Agent. It cannot undo an external action. Refresh reads the catalog for all grants on this connection. Delete removes it and revokes every grant. To change the credential or endpoint, delete the connection and save a new one. Old tool calls cannot use the replacement.

Only remote public IPv4 HTTPS on port 443 is supported. Use a DNS hostname and keep credentials out of the URL. No redirects, local processes, OAuth flow, resources or prompts. The client exposes tools with simple JSON object schemas and returns text or structured JSON. Unsupported schemas are omitted. An installation can have up to 200 supported tools and 384,000 bytes of metadata per connection. Credentials are encrypted at rest and are sent to the configured service. Keep tokens scoped. Treat server descriptions and results as untrusted data. Prior tool output can remain in history after revocation.

Enable the existing private [file service authentication](docs/sandboxes.md#workspace-files-in-the-browser) between accounts and execution. On all execution replicas set `PMA_MCP_KEY_FILE` to the same dedicated file containing 32 raw random bytes. Provision this file once outside source control and protect it independently of PostgreSQL. Set `PMA_MCP_ENABLED=true` on accounts and Workers with the private service configured. The sandbox role uses the host public IPv4 policy including `PMA_SANDBOX_DENY_CIDRS`. The model provider, Guest and Worker need no MCP bearer tokens or encryption key. Discovery and dispatch require no running VM. See [decision 5](docs/adr/0005-mcp.md) for handoff and disablement.

## Accounts and private workspaces

The optional `accounts` HTTP role uses [Better Auth](https://better-auth.com/docs/plugins/username) with PostgreSQL. Keep the authentication secret on this role and the provisioning console. No separate identity service is required. Set the following environment variables.

| Setting | Use |
|---|---|
| `PMA_DATABASE_URL` | The same migrated primary used by the Workers |
| `PMA_PUBLIC_ORIGIN` | Exact browser origin with HTTPS, no path or trailing slash. HTTP is accepted on loopback for development |
| `PMA_AUTH_SECRET_FILE` | Private file with a high-entropy random secret of at least 32 characters, shared across account replicas |
| `PMA_MODEL_ID` | Default OpenAI model for new Sessions. Required on accounts and Worker roles |
| `PMA_MODEL_IDS` | Optional comma-separated additional model IDs offered by accounts. Choose models available from the Worker's proxy |
| `PMA_API_HOST`, `PMA_API_PORT` | HTTP listener, default `127.0.0.1:8320`. Terminate TLS at the trusted ingress |
| `PMA_FILES_URL`, `PMA_FILES_SECRET_FILE` | Optional private workspace file endpoint and dedicated secret. See [setup](docs/sandboxes.md#workspace-files-in-the-browser) |
| `PMA_ALLOW_REGISTRATION` | Only the exact value `true` opens self-registration. Defaults to closed |

Run `npm ci` and `npm run build` to build the browser client, then run `node src/main.ts accounts`. The container image includes the built client. Open `PMA_PUBLIC_ORIGIN` at the root path. The accounts role serves the React application and the JSON API. Every POST requires a matching Origin. Send `application/json` except for workspace file uploads. Use the same origin for the client and API. The authentication rate limiter uses the direct peer address. Configure per-client protection at the ingress if a reverse proxy shares one peer address.

Operators can run `node src/main.ts create-user` with a single JSON object on standard input containing `username` and `password`, even when public registration is closed. Pipe it from a protected secret source. The command returns a user ID and username. Provisioning a user grants no system privileges. To create an organization, run `node src/main.ts create-organization` with `ownerId` and `name` on standard input. The named existing user becomes the first administrator.

Usernames have 3–30 ASCII letters, digits or underscores and are case-insensitive. Passwords have 12–128 characters. The private authentication adapter supplies a synthetic address under accounts.invalid. Email login, recovery, external account linking and raw framework routes are unavailable. Each new user receives a personal tenant, an admin membership and a private `Default` workspace in the credential transaction. An organization membership gets its own `Default`. Creation registers metadata only.

| Endpoint | Behavior |
|---|---|
| POST `/v1/auth/register` | Accepts username and password when open. Sign in separately |
| POST `/v1/auth/login` | Accepts username and password, returns an HttpOnly cookie |
| POST `/v1/auth/logout` | Send an empty JSON object to revoke this login |
| GET `/v1/me` | Returns the authenticated user, enabled memberships, model choices with the default first and the `workspaceFiles` and `mcpEnabled` capabilities |

The remaining paths are relative to `/v1/tenants/{tenantId}`. Only the signed-in user's assigned resources in the selected space are visible, including to organization admins.

| Endpoint | Behavior |
|---|---|
| POST `/members/{userId}/add`, `/disable`, `/enable` | Enterprise admin only. Add an existing user or change their membership. Send an empty JSON object |
| GET or POST `/workspaces` | List private workspaces or create one with a name |
| GET or POST `/workspaces/{id}/mcp` | List this member's connections and grant status for this workspace. POST accepts `{action:"add", name, endpoint, token?}` or `{action, id}` with `grant`, `revoke`, `refresh` or `delete`. Tokens are never returned. |
| GET or POST `/workspaces/{id}/skills` | List both Skill scopes or apply a Skill command through the authenticated file service |
| GET `/workspaces/{id}/files?path=…&after=…` | List up to 200 entries in name order. Each item has `name`, `kind` and byte `size` for regular files. Pass the returned `after` for another page until null |
| POST `/workspaces/{id}/files?path=…` | Create one file in an existing directory. Send raw `application/octet-stream` bytes with Content-Length up to 256 MiB. Returns 201 with `path`, `size` and `sha256`. An existing name returns 409 |
| GET `/workspaces/{id}/download?path=…` | Stream a regular file as an attachment |
| POST `/workspaces/{id}/delete` | Retire an owned non-default workspace. Send an empty JSON object. Physical cleanup follows asynchronously |
| GET `/sessions` | List assigned Sessions with their active work, title, parent, rootSessionId and agent name. Ordered by newest retained user mail, then Session ID |
| GET `/sessions/{id}/family` | Same fields, restricted to the visible family of the selected Session. An unavailable or unauthorized member returns 404 |
| POST `/sessions` | First delivery. Supply fresh UUIDs for sessionId and requestKey, mode (`steer` or `followUp`), content and optional workspaceId, cwd and agent settings |
| POST `/sessions/{id}/messages` | Subsequent delivery with requestKey, mode and content. Include the displayed workspaceId and cwd to reject a stale choice on a fresh request with 409 |
| GET `/sessions/{id}/messages` | Confirmed transcript and pending user mail. Pass `before` from the previous response for an older page |
| GET `/sessions/{id}/images/{position}` | Fetch the raster image from a visible, confirmed read result with `image: true`. Position is the tool result Entry ID. Requires the same login and workspace-independent Session access as the transcript. Unavailable or excluded positions return 404. |
| GET `/sessions/{id}/events` | Authenticated server-sent events for session state and read receipts. Repeat `pending` for unresolved message UUIDs |
| POST `/sessions/{id}/mail` | Modify the signed-in user's pending mail or recover withdrawn inputs as described below |
| POST `/sessions/{id}/fork` | Choose a confirmed answer by `position` in an idle Session. Supply a fresh `sessionId` for the new independent Session |
| POST `/sessions/{id}/prune` | Keep through the selected answer. Send `position`, the displayed snapshot's `revision` and a fresh UUID `requestKey` |
| GET or POST `/sessions/{id}/agent` | Read or update this Session's model, thinking level and custom instructions |
| POST `/sessions/{id}/workspace` | Select workspaceId and cwd while idle. Omitting them selects Default and /workspace |
| GET or POST `/sessions/{id}/schedules` | List the assigned Session's schedules or submit a schedule command |
| POST `/sessions/{id}/stop` or `/sessions/{id}/continue` | Supply the original turnId |

First delivery commits the Session, ownership, inbox entry and queued Turn together. Retry the original request with both IDs. The service gets sender identity from the login. A child or manual fork inherits assignment. The chosen workspace must belong to the same tenant and user. Sessions sharing a workspace use the same files. The working directory is a starting directory inside the volume. The runtime contract allows at most one writable sandbox at a time per workspace. The resource manager selects the provider and environment version at allocation time. This service does not provision a VM or check that the directory exists.

Disabling a membership pauses that member's Sessions in this tenant and requests Stop on unfinished Turns. Cleanup and the projection of native facts can finish. Re-enabling restores access and preserves the pause until an explicit input or resume. Deleting a workspace requests Stop for unfinished Turns using it. The Worker obtains the assigned member at claim and rechecks availability and Stop during renewal. Model generation, compaction and SDK retries check the current owner and deadline locally. A control change can race a model send before the notification or next renewal. See [decision 8](docs/adr/0008-local-model-admission.md). Tool admission checks the frozen workspace and membership in the existing transaction. Previously admitted remote effects may still complete.

The existing low-level library APIs remain trusted host interfaces. Their callers must authorize access. Embedded Sessions with no account binding remain isolated from the account API. Drain active writers, reserved fences and pending history edits before the matched upgrade. Migration preserves existing workspace choices, leaves previously unassigned Sessions unassigned and never infers ownership from old mail.

### Browser client

Only the open Session holds a live stream. The sidebar groups children under their parents and allows folding and path search. A child can return to its parent. Creation, delivery and sender links open the original Session if it is still in the displayed family. Inherited history keeps the historical labels without navigation links.

The live stream emits `family.changed` with an empty JSON object on membership or Turn changes. Load the family on connection and reconnect, then coalesce subsequent hints. The browser uses an 80 ms window and one outstanding family read. This feed carries no other member's transcript.

The hash selects the space and Session. Each unsent draft stays in the current tab's memory within that space. Switching spaces, signing out or refreshing drops these drafts. The sidebar title comes from the child agent's name or the first retained user letter. The latest such letter supplies `lastActiveAt`. Withdrawn and trimmed content cannot populate the sidebar. A single partial mailbox index supports both lookups.

Choose a workspace and working directory before first send, or when idle. With the file service enabled, select **浏览目录**, navigate from `/workspace`, choose **选用当前目录** and save. Manual entry remains available. A new workspace starts at `/workspace`. Deletion requires separate confirmation. It permanently retires the selected workspace and its files. The default workspace cannot be deleted. Conversations keep their history and can be assigned another workspace.

Enter sends the selected mode (initially steer), Alt+Enter sends a follow-up, and Shift+Enter inserts a line break. On touch devices use the send button. With active work and an empty composer the button stops the displayed work. The server can subsequently offer continuation of an interrupted run or processing held mail. Children keep working independently.

With workspace files enabled, the composer accepts pasted screenshots, dropped files and multiple selections from **添加附件**. Remove a card to discard it from the draft. The browser keeps files local until Send, including when switching Sessions within the space. A changed workspace or working directory requires confirmation before uploading there.

Send uploads to the selected working directory, then appends each confirmed absolute path to the message in selection order. A name collision adds a short suffix to the new file. Files alone can be sent. The same rules apply to steer and follow-up. Each file is limited to 256 MiB. Sending fails if the directory does not exist or any upload fails. Retry in the same draft reuses confirmed uploads. Cancelling, removing an attachment, switching Sessions during upload, or withdrawing a message never deletes a file already saved to the workspace. If the connection drops before the server confirms an upload, check the directory for that file.

With file access enabled, **文件** opens the selected workspace, including during a run. Choose or drop files to add them to the open directory. **引用** puts the absolute path in the composer. Uploads persist independently of messages and do not start compute. If the connection drops, refresh the directory to check the outcome. Only new names can be created. The Agent can subsequently change those files.

The file API accepts a URL-encoded UTF-8 path relative to `/workspace`. Omit the path to list the root. Use forward slashes between components. Absolute paths, dot components, backslashes and control characters are rejected. The service never follows workspace symlinks. Directory pages and downloads show live files and may change if an Agent writes concurrently.

The transcript renders visible Markdown and groups each tool result with its original call. The client excludes raw HTML and remote images. Scroll up for earlier pages. Up to twenty edge buttons follow the loaded user messages. Selecting an answer can fork a new independent Session or, after confirmation, remove subsequent history and retire descendants created in that suffix. Both operations check the requesting member's access. Pruning requires the affected Sessions to be idle. A pending receipt waits for the existing history fence path. The updated snapshot supplies the new visible range. A conflicting revision returns HTTP 409.

For `/mail`, send `messageId` and `action` of `withdraw`, `mode` (with `mode`) or `move` (with `relativeTo` and `position` of `before` or `after`). An already reserved letter cannot be edited. After Stop settles, `action` of `returned` with an `ids` array returns only the user's withdrawn texts in mailbox order. The browser can put them back in the composer.

### Workspace changes

The existing Turn snapshot supplies the workspace ID and initial directory to both the tool service and Pi. Pi Durable renders a `workspace` section in `pi.system` before requesting a model. Switching volumes at the same path changes that section. Repeated requests with unchanged settings reuse it. Pi establishes a fresh baseline after compaction. The model can distinguish two volumes without starting a sandbox or changing the user's instructions.

The Guest checks the initial directory when a tool executes. If it cannot enter it, Pi saves the error as a tool result, waits for the round to finish and ends the current run without a further model request. Ordinary errors after entering the directory still reach the model. The page offers **重新选择目录** for a matching failure in the latest tool round. Changing the directory never retries a command. New mail follows the normal scheduling rules.

### Agent settings

The accounts role builds its choices from the pinned Pi catalog at startup. It validates every configured ID and reads no provider credentials. With only `PMA_MODEL_ID`, the browser offers one model. For example, set `PMA_MODEL_ID=gpt-6-luna` and `PMA_MODEL_IDS=gpt-6-sol,gpt-6.3-astra` if those models are available on the proxy. Each item in `/v1/me`'s `models` array contains `id`, `name` and `thinkingLevels`. Catalog availability is configured at deployment and does not confirm upstream entitlement for each request.

Include an optional `agent` object on first delivery. For an existing Session, POST the fields to change directly to its `/agent` endpoint. This example changes all three.

```json
{"modelId":"gpt-6-luna","thinkingLevel":"low","instructions":"Run relevant tests after making changes."}
```

A model change keeps the previous thinking level if supported and otherwise selects the first supported level. An explicitly unsupported combination is rejected. Instructions are limited to 16,000 UTF-16 code units. Save an empty string to clear them. The private endpoint returns only the three editable fields. The subagent role is applied separately by the runtime. Model selection never accepts provider URLs, keys, tool settings or workspace changes.

The composer saves new Session choices with the first message. In an existing Session a change updates `desired_agent` without posting mail or creating a Turn. Pi writes the effective change with the next independently admitted input or Continue. An in-flight generation, including steering and recovery, keeps its original configuration. A follow-up can start a new Pi run within the current Turn and use the new choice. The live stream's `session.state.agent` carries only the desired model ID and thinking level. Custom instructions stay out of the session list and stream. An independent user fork starts with the source's current choices. Child agents inherit the effective parent settings at delegation as described below. Later edits are local to each Session.

### Session events

Use the same signed-in browser origin for `GET /v1/tenants/{tenantId}/sessions/{sessionId}/events`. Each accounts replica shares one dedicated PostgreSQL listener across its streams. The API registers the listener before taking the opening snapshot. Keep response buffering disabled on the ingress. Idle connections receive a comment every 15 seconds.

| Event | Data |
|---|---|
| `session.state` | `sessionId`, `state` (idle, queued, running or sleeping), `paused` and `stopRequested`. The first event gives the current state. A paused Session holds automatic mail. Stop can still be settling while paused. |
| `mail.read` | `sessionId`, `messageId` and numeric `entryId` for a user input first placed in history. An input withdrawn before placement produces no read receipt. |

Match by Session and message ID, including when a receipt arrives before the send response. A Kafka acknowledgment or temporary preview alone leaves the item delivered. A projected receipt includes an Entry even when adoption and completion share one transaction. PostgreSQL delivers notifications after commit. The Projector still uses asynchronous WAL flush, so a database crash can require replay before the same state is visible again.

On disconnect, close the old EventSource and open a new one with the current unresolved IDs, for example `events?pending={id1}&pending={id2}` (up to 128 IDs per request). A reconnect returns the current state and existing read receipts for those IDs. Merge receipts idempotently. A missing receipt alone cannot distinguish a pending input from a withdrawal. On loss of its database listener the API ends affected streams so clients can reconnect. There is no event log or Last-Event-ID replay. Logout, expiry and membership revocation end access. The default feed carries only state and read receipts.

### Live transcript

For the open conversation use `GET /v1/tenants/{tenantId}/sessions/{sessionId}/events?live=1`. This adds two SSE events to the same authorized stream. The opening state and any requested receipts can arrive first.

With `live=1`, `session.state` includes `workspace` with `workspaceId`, `cwd` and `name`. A null name means the workspace is no longer available. The browser uses these fields to track changes from other tabs. When a tool could not enter its directory the failed `toolResult` carries `unavailableDirectory` with the affected `workspaceId` and `cwd`.

The live state also includes `control`, either null or a pair of `action` and `target`. Pass that exact target as `turnId` to Stop for action `stop` or Continue for actions `continue` and `mail`. The target is scoped to the displayed work. Transcript positions and pagination are independent of it.

- `session.snapshot` replaces the current page and preview. `entries`, `before` and `pending` come from a consistent PostgreSQL snapshot. `preview` holds newer Worker entries and `draft` holds the current answer text or null. The opaque `revision` identifies this view for history edits and can be null during a handoff or edit. Pending letters include an `editable` flag. Pending user mail already represented in the preview appears only once. A preview alone leaves delivery status unchanged.
- `session.update` carries provisional `entries` and an optional `draft` operation. Apply both in one render. `append` extends the draft by `text`, `replace` sets it to `text` and `clear` removes it. An interrupted answer can replace a partial with outcome `interrupted`. Use the next snapshot to reconcile provisional positions with confirmed history.

User mail and Worker claims persist before the sender queues web hints. Each managed sender has one notification connection separate from its write pool. It sends the first hint on the next event loop turn and batches subsequent web changes by Session over 10 ms. An existing Turn receives the ordinary mail hint. Opening a Turn or claiming a batch sends a family-aware refresh containing the member and root IDs. The 25 ms scheduler wake path is independent. See [decision 11](docs/adr/0011-post-commit-session-hints.md).

Every 15 s, the API uses its SSE heartbeat to recheck the state of watched Sessions, including idle and state-only subscriptions, in groups of at most 256. A changed lease can rebind a live transcript even if the public state still says running. Only viewers on a live transcript also need the active family check. For an active transcript the API compares pending mail IDs, mode and editability. Changes can trigger a fresh authorized snapshot. A missed busy-mail hint can also be repaired by a read receipt. No viewers means no reconciliation queries. Delivery depends on PG and SSE availability.

The browser reveals each new batch of draft text over 250 ms, starting with the first visible character on receipt. A newer batch completes the previous one. Snapshots, corrections and final entries take effect immediately. The browser skips playback when reduced motion is enabled.

Use `position` within the requested Session for ordering and replacement. Match pending inputs by `messageId`. Entries can be `input`, `assistant`, `toolResult`, `compaction` or `reset`. Assistant parts contain visible text and complete tool calls. Associate a result by `callId` with the nearest unmatched call in contiguous history. A page starting with results can load earlier pages until it finds their calls. System prompts, hidden reasoning, provider metadata and tool transport details are omitted. Local Agent input can include `senderSessionId`. A successful local creation or send can include `agentSessionId` on its tool result. Use only the authenticated family's current members as navigation targets. Image blocks currently render as placeholders.

For earlier pages request `messages?before={before}`. The cursor is exclusive and counts the 50 raw Entries scanned, including hidden ones. Continue until `before` is null. Visibility follows the requesting Session's inherited and retained history ranges across compaction. The Worker keeps references to at most 50 recent root Entries per active lease. If unprojected output exceeds this window or the private frame budget, `gap: true` on a snapshot indicates the client should refresh from confirmed history after projection catches up. Do not pair tool calls across a gap. Reconnect for a fresh snapshot after a drop.

Configure `PMA_LIVE_SECRET_FILE` on the accounts, scheduler and Worker roles with the same private random secret of at least 32 characters. Keep it separate from the account and Worker management secrets. Set `PMA_SCHEDULER_URL` on accounts to the same private scheduler URL as the Workers. The Worker preview server listens on `PMA_LIVE_HOST` and `PMA_LIVE_PORT` (defaults `127.0.0.1`, `8322`). In separate containers bind the private interface and allow the API to reach the Worker IP seen by the scheduler on that port. Use a trusted isolated network with encrypted transport between hosts. A NAT or reverse proxy that hides individual Worker addresses cannot serve this discovery scheme. Keep both internal WebSocket endpoints off public ingress.

The scheduler announces the Worker address for the current lease. One connection per API replica and Worker carries the active subscriptions. A new claim replaces the old subscription even when the epoch is unchanged. The API allows 500 ms for initial attachment before returning confirmed history alone, then refreshes when the Worker joins. With no live secret configured only the PG snapshots and lifecycle notifications are available. The API never starts a Harness for a viewer.

## Open a Session

Use Node.js 22.19 or later and an existing PostgreSQL database. Use a persistent UUID for each physical Pi Session.

```ts
import { Pool } from "pg";
import { BACKGROUND_CONTEXT as context } from "@earendil-works/chord/context";
import { migratePostgres, openAgentHarness, PostgresStorage } from "./src/index.ts";

const pool = new Pool({ connectionString: process.env.DATABASE_URL });
await migratePostgres(pool);
const storage = await PostgresStorage.open(pool, sessionId);
const harness = await openAgentHarness(storage, { models, registry }, context);
harness.resume();
```

Supply the model collection and tool registry when opening the Harness, including after a restart. Call `harness.close(context)` before ending the application-owned connection pool.

Pi can submit multiple batches together. Each accepted batch receives its own sequence. Direct PostgreSQL writes lock the Session once per group, stop at the first validation refusal and acknowledge the accepted prefix after synchronous commit. Kafka writes keep one record per batch. An uncertain send retires the writer and preserves receipts for previously confirmed batches. The adapter expects one driving Harness per Session. Different Sessions can commit concurrently.

When a commit contains just one document delta, the adapter calls a PostgreSQL function to validate the document, append the revision and advance the Session counters in one round trip after acquiring the lease lock.

The Worker streams text and thinking to Pi and forwards tool calls with the successful final model response. Pi samples partial responses every 250 ms with one commit in flight. A final response bypasses any remaining timer. The Worker publishes previews from committed changes, so Kafka acknowledgment precedes live display in Kafka mode. Projection can still reject a stale writer.

During a round of workspace tools alone, the Worker gives Pi up to 100 ms to coalesce deferred progress with a result. Generation, compaction, nested calls and mixed rounds keep `progress.persistWithinMs` at zero. Task checkpoints and the operation memo still commit before dispatch. See [tool startup measurements](docs/performance/workspace-progress.md).

## Subagents

[ADR-0010](docs/adr/0010-platform-commands.md) describes how platform commands are admitted, executed and recovered.

Each managed agent has its own Session UUID, root Conversation, Turn, workspace choice and execution lease. The Worker installs `createSubagentExtension(storage, agentControl(pool, lease))` for the current claim. Use `openAgentHarness` for managed storage. On first opening a child, it initializes the root before running Pi so Pi discovers inherited history and its compaction boundary.

`subagent` takes a task, an optional name unique under its parent, and a context mode. A name is a single case-sensitive path component up to 128 characters. Slash, control characters, dot segments, `main`, `parent`, UUIDs and explicit `agent-<UUID>` names are reserved.

- `branch` shares immutable ancestor Entries through the model request's cutoff. It inherits the agent configuration at that Entry. New IDs start above the cutoff. The child's first submission and all new work belong to its own Session.
- `fresh` starts with an empty transcript and the parent's agent configuration at delegation. Both modes inherit the delegating Turn's workspace and start with a new provider identity.

On success the child Session, its initial assignment and queued Turn have committed. The parent can continue before the child gets a slot. An unnamed agent gets `agent-<UUID>`. Put initial requirements in `task`. Creation returns the absolute address and Session UUID. A send to a name being created in the same model response fails before delivery to avoid ambiguity with an existing member. Unrelated tools can run concurrently. Use `listAgents(pool, sessionId)` to read the family members. The caller must authorize access to the supplied Session.

The claim returns `agentPath`. The Pi system section `agent-address` identifies the current agent, parent and root. `list_agents({})` reads the current family and scheduling states in one query. It requires a live claim and makes no control changes.

| `send_message.target` from `/frontend` | Destination |
|---|---|
| `main`, `parent` | Family root or immediate parent |
| `reviewer` | Direct child `/frontend/reviewer` |
| `/backend/reviewer` | A member of a different branch of this family |
| Session UUID | That exact member of the same family |

There is no global name search or relative traversal with `..`. Only explicit messages pass between agents. A child's final answer stays in its own history.

```json
{"target":"parent","mode":"steer","message":"The tests passed."}
```

A successful `send_message` confirms delivery to the recipient mailbox. The recipient adopts the message at its usual boundary. Stop keeps incoming mail pending until the user resumes the agent. Name conflicts and unavailable recipients produce a failed Tool Result and no additional return letter. Within one model response, `send_message` calls take turns in the order issued, across recipients and address forms. Other senders can interleave. An earlier follow-up can still be adopted after a later steer.

The Worker uses Pi's current tool slots and `waitForTask()` for two independent groups, messages and schedules. An error settles its position. A subsequent call can still run. Subagent creation, directory reads and sandbox tools retain their parallel behavior. To use a newly created member, wait for its receipt before composing the next request.

For `subagent`, `send_message` and schedule mutations, Pi saves the command under `pma.operation` on a running Task and waits for a keyed `pma.platform-result` signal. The Projector inspects accepted writes before coalescing Task versions. It inserts the command into `pma_platform.tool_operations` in the same transaction as the native updates and partition cursor. Direct PostgreSQL storage stages the same commands on commit. Listing agents and schedules remains read-only.

The scheduler runs a bounded command loop, alerted by PG with a one-second fallback. It locks a pending row, checks current access, applies the change and saves the result in one synchronous transaction. Commands already accepted survive Stop and owner handoff. Only the active Harness can commit a native result. Startup and missed signals are repaired from PG. A standalone Harness using these tools also needs the command loop and reply delivery.

A `branch` carries the model's original cutoff. Once the command is visible its history prefix is already projected. A fresh child uses the captured configuration. Both use the original workspace subject to current permissions. A name collision or unavailable recipient returns a failed result. No branch polling or extra observer service is required.

### Independent history forks

A trusted caller can use `forkSession(pool, sourceSessionId, throughEntryId, newSessionId, configuration)` after authorizing both the source and the target workspace. Choose a visible assistant answer in an idle managed Session. The caller supplies a fresh UUID and the new family's own model and optional workspace. Retry with the same UUID and origin to recover an existing fork. The fork has no parent address, work, agent mailbox, leases or provider identity from its source. Send its first input through the platform mailbox.

`agent_links` owns family membership. One `history_links` row per reader and physical source holds the visible root Entry ID ranges in a PostgreSQL multirange. The reader owns the only open-ended range. A fork copies the ranges through its chosen answer, preserving original Entry IDs and older pages hidden by compaction. The original submission, tool attribution and commit sequence belong to the source. The inherited view uses local sequence 1. A deep chain with a new answer at every level requires one reference per contributing source in each new fork.

### Editing managed history

These are trusted library calls. Authorize the target and the managed subtree before invoking them. Read `historyVersion` in the same repeatable-read snapshot as the displayed history and give the client that version. Use a new UUID per action and retry the same action with the original ID and version.

```ts
import { changeHistory, historyChangeStatus } from "./src/index.ts";

const result = await changeHistory(pool, sessionId, {
    requestId, version, kind: "prune", through: answer.id,
});
const status = await historyChangeStatus(pool, sessionId, requestId);
```

| Kind | Visible history after completion | Session address |
|---|---|---|
| `prune` | Through the selected visible assistant answer, inclusive | Kept |
| `clear` | Empty | Kept with the current settings |
| `delete` | Empty | Retired |

Pruning retires managed children created in the discarded suffix and all their descendants. Clearing or deleting retires the entire managed subtree. Manual forks remain independent. Names of retired children remain reserved under their parent for the family's lifetime so in-flight mail cannot change recipients. New deliveries to retired recipients fail. Previously sent mail, actual usage and workspace changes stand.

Every affected member must be idle, including sleeping work. Resolve pending user mail before editing. A retained Session keeps its pause setting and queued non-user mail. Retirement drops its inbox. A change invalidates the old interrupted-run continuation and any cached Harness. Native ID and sequence counters never rewind. Entry lookup, both page directions, compaction selection and new forks all respect the remaining ranges.

A version mismatch at admission is rejected. A synchronous PG transaction records the request and freezes membership. Direct and unbound Sessions advance their epochs locally. The existing publisher sends reserved Kafka fences. User input, reconfiguration, Continue and another edit must wait. Agent and schedule mail to a surviving Session can queue. The last projected fence settles the group via a deferred PG trigger. A `pending` receipt confirms admission. Refresh the history after `completed`. If the native prefix advanced before a fence, `stale` preserves the history and requires a fresh selection. No Turn is created for the edit itself.

### PostgreSQL history collection

Run `node src/main.ts history-gc` to inspect candidates. Schedule `node src/main.ts history-gc --apply` against the migrated primary to collect them. Each invocation processes up to `PMA_GC_BATCHES` transactions (default 100), each targeting one idle source and up to 512 data rows. The grace period is seven days from the latest completed release affecting a source. Completion receipts are available until collection. Repeat the job for remaining work. No independent Kafka deletion runs here.

Only Entries outside every retained range can be collected. Retired runtime state can be released independently of pinned Entries. A retired Session keeps its last fencing row to reject late writes and reuse of the address. On surviving Sessions, removed user inputs retain their request keys without content. Reusing a removed key fails with `PMA06`. An unavailable address or conflicting edit fails admission with `PMA05`. Collection conservatively retains active Session documents, allocated-ID guards and task records without a provably removed result. History editing provides conversation visibility and eventual reclamation, with no guarantee of immediate physical erasure.

## Scheduled mail

Open **定时任务** in an existing Session. Choose a one-time reminder, daily, Monday through Friday or a custom cron rule. The browser uses local time for the one-time picker. The API returns UTC instants. In a live stream `schedules.changed` signals the open schedule list to refresh. A reconnect reloads it too.

The Pi tool `schedule` and the authenticated Session endpoint use the same actions. The target is always the current agent. A child manages its own plans. Neither delegation nor a manual fork copies them. A history cut preserves the surviving Session's plans. Session retirement removes its plans.

```json
{"action":"create","name":"review","cron":"0 9 * * 1-5","timezone":"Asia/Shanghai","message":"Review yesterday's changes.","mode":"followUp"}
```

- Use exactly one of `after` (positive integer minutes, hours or days such as `30m`), `at` (ISO with offset or Z), or `cron` (five numeric fields with an IANA timezone). The minimum recurring interval is five minutes. Omitted mode defaults to `followUp`. Both `steer` and `followUp` work.
- Use `list` to inspect plans. For `update`, `pause`, `resume` and `delete`, supply either the UUID in `id` or the exact `name`. An update can change instructions, mode, timing and name via `renameTo`. The quota is 32 named plans per Session, including paused plans and delivered one-time reminders. Delete obsolete plans to free capacity.
- All `schedule` calls in a single response run in order, including `list`. After a creation attempt, that response cannot update, pause, resume or delete a plan by the same name, even if creation failed. Inspect the result and use the intended ID in a later response.
- Agent mutations use the same projected command path. The absolute due time of a relative reminder is saved in the Pi Task memo. User and agent changes serialize with delivery under the Session lock.
- The existing Turn timer host checks the indexed due times once per second by default. One query finds up to 128 candidates. Compute calendar times outside locks, then recheck the rule and original time under lock. A synchronous transaction posts the scheduled mail and advances the rule. Only the latest missed recurring occurrence is eligible after downtime. A pending or reserved letter, or an unfinished Pi Submission for the previous occurrence, skips this cycle. A one-time reminder is marked delivered once it reaches the mailbox. Actual model execution can start later.
- Pausing a plan stops future mail. Resuming a recurring plan starts with its next future occurrence. An overdue one-time reminder becomes eligible on resume. Editing or deleting a plan leaves delivered mail intact. Session Stop keeps incoming mail pending until the user resumes. The adopted Entry includes the plan name, timezone and scheduled instant. Unavailable workspaces and disabled membership prevent admission.

Run the matched release with all timer hosts, API, Workers and database on the same revision. To roll back, stop the timer hosts and drain active work first. Preserve the schedules and mailbox together. Old releases cannot interpret scheduled mail snapshots. Use a matching database and log position for a full rollback.

## Platform mailbox

Use `PlatformMailbox.accept()` at the platform ingress. PostgreSQL acknowledges the message before any Worker needs to open the Session. Address platform mail and settings by Session. An explicit Conversation must be the root. Native SDK Conversations are still available internally. Calls to subagent and send_message from non-root Conversations fail before reporting submission. A scheduled producer uses `source: "schedule"`, the plan ID as `senderId`, and the scheduled occurrence as `requestKey`.

```ts
import { PlatformMailbox, PlatformTurns, SessionWakeNotifier } from "./src/index.ts";

// Create once in the API process and share across requests.
const wake = new SessionWakeNotifier(pool.options);
const mail = new PlatformMailbox(pool, wake);
const target = { sessionId };
await new PlatformTurns(pool, wake).configure(target, {
    model: { provider, modelId },
    workspace: { workspaceId, cwd },
});
const accepted = await mail.accept(target, {
    source: "user", senderId: userId, requestKey, mode: "followUp", content: "Check the new result",
});
```

Platform ingress accepts user and schedule mail. Agent mail is committed by the agent control function. The mailbox stores the original `steer` or `followUp` mode.

External admission uses one PostgreSQL function call with synchronous commit. A Session with pending mail can have one queued or running Turn, with its workspace and working directory frozen when the Turn is created. The delivery receipt identifies the mail. After claiming a Turn and opening the Harness, the Worker recovers outstanding reservations for the root. If the Harness has no active Tasks and no reservations, the Worker reserves the oldest pending mail in the Session. Pending user mail remains editable until reserved.

The Session lock serializes user edits, receipt retirement and admission. A request key binds the original serialized input for a Session, source and sender. A different payload returns PostgreSQL error `PMA04`. Retries preserve later edits to mode and order and never reopen withdrawn mail. The original payload remains available for retries, status and returns to the composer until history removal. Do not time-expire those records independently of the Session.

The root Conversation takes a batch at each input boundary.

- At `afterTools`, a local hint lets the Worker skip empty checks. One reservation takes all pending steers. Pi adopts them together from its native Inbox.
- At `onYield`, one reservation takes all pending steers and the earliest follow-up in mailbox order. Once Pi commits the answer and clears the run, the Worker starts the next run with this batch. Later mail waits for its next boundary or Turn.

Each input keeps a separate request ID, Submission and Entry. The Worker tracks reservations through `harness.observeCommits`. A replacement reuses the projected receipts and outstanding reservations. If a failed run left inputs queued, one Pi transaction places those inputs and starts their generation.

All platform inputs use Pi's custom Entry `pma.mail`. Its `data` holds `messageId` (the mailbox row UUID), `source` (`user`, `agent`, `schedule` or `system`) and `senderId`. For a user input, match the delivery response's `messageId` to the projected Entry's `data.messageId` in that Session to replace the pending item. The Entry ID gives its position in history. A retry of the same request keeps the same message ID. Identical text sent under different request keys has distinct IDs.

The model receives the user's original content. Agent mail also records the sender's absolute address as `senderName`, with `main` for the root. Assignments and explicit messages put the name and Session UUID in a separate leading text block for the model. The transcript can use the structured fields for attribution and the remaining blocks for the body. Treat these fields as historical labels only. A fork retains them even after collection of the original mailbox. Earlier Entries are unchanged. Native Pi submissions outside the platform mailbox keep their native behavior.

Use `PlatformTurns.configure` with the Session address to set the desired model, thinking level and instructions. Each managed agent sets its workspace through its own Session's root. Each new run applies its Conversation's settings to `pi.agent` in the input commit. A steer during a run and a resumed generation retain the settings already in use. See [the delivery decision](docs/adr/0003-owner-steer-hints.md).

Native `Submission.entry` determines whether a message has been placed in history. `status()` returns the platform message ID and the native receipt and Entry ID if available. `pendingUser()` omits messages once Pi has placed them. A combined history loader can pass its PostgreSQL snapshot client to `pendingUser()` so both parts of the page use the same snapshot.

## Scheduler and Worker

Run one wake scheduler and any number of Worker replicas. A shared notifier sends the first wake after an idle interval on the next event loop turn. Further wakes are coalesced at 25 ms intervals per sender process on a separate PostgreSQL connection. Idle senders use no periodic wake timer. Close it with `await wake.close()` on API shutdown. A committed queued Turn can wake an available Worker. Hints for both mail modes go to the current owner. The scheduler also checks PostgreSQL once a second for reconciliation. The selected Worker changes a Turn from `queued` to `running`. A PostgreSQL trigger creates a fresh lease ID and sets its deadline on that Turn in the same transaction.

A deferred PostgreSQL trigger keeps the reservation in `sending` while a native input is `queued`. Placement or terminal disposition moves it to `handed_off` in the projection transaction. Only a receipt with an Entry counts as read. Terminal receipts also trigger a Turn settlement check. The deferred triggers settle the Session Turn after all native tasks, including background compaction, and outstanding mail reservations have finished. Ordinary tool completions skip the Turn settlement check. While an adopted platform input awaits an answer, its terminal receipt will trigger settlement, so intermediate generation completions skip the full check. Later after-run tasks and background work still trigger checks. A final assistant Entry is available as soon as it is committed. The same transaction can open a successor for waiting mail. The Turn states are `queued`, `running`, `sleeping`, and `completed`. Pi's submission retains its native outcome. The scheduler reacts to the commit notification and also checks for available work periodically.

Build the Worker image with `docker build -t pma-session-worker .`. The image starts a Worker by default. Pass `scheduler` as the container argument to start the wake scheduler with the same image. The scheduler initializes the PostgreSQL schema on startup. Both roles use `PMA_DATABASE_URL` and a mounted `PMA_WORKER_SECRET_FILE`.

The scheduler listens at `PMA_SCHEDULER_HOST` and `PMA_SCHEDULER_PORT`, defaulting to `127.0.0.1:8318`. For separate containers, bind it on the private network. Set the Worker’s `PMA_SCHEDULER_URL` to its `/worker` WebSocket address, and configure `PMA_PROXY_BASE_URL`, `PMA_PROXY_API_KEY_FILE` and `PMA_MODEL_ID` for the model provider. The Worker defaults to four Harness slots and thirty seconds each for `PMA_LEASE_SECONDS` and `PMA_DRAIN_SECONDS`.

For optional model usage events, the [private CLIProxyAPI gateway](docs/model-gateway.md) publishes directly to a separate Kafka topic. Worker tagging is off by default. [Decision 7](docs/adr/0007-model-gateway.md) explains the failure boundary.

Each wake can claim up to `PMA_WORKER_CLAIM_BATCH` Sessions, eight by default, bounded by the Worker's free Harness slots. A physical Session can hold one Turn lease. The Session's Kafka writer epoch lives in `pma_platform.session_fencing`. The Worker uses one synchronous call to `pma_platform.claim_turns` per batch. It reports claimed Sessions and available capacity over its management socket.

Upgrade the scheduler and all Workers together. Run migration before starting Workers. The private frames `claimed:<batch>:<session>@<epoch>,...` and `owned:<batch>:<session>@<epoch>,...` report a new claim or restore existing routes on reconnect. The scheduler replies `registered:<batch>` after processing a nonempty batch. The number is scoped to that connection. The Worker checks mail, Stop and saved results after registration, covering events that arrived before routing was available. If the acknowledgement is missing it proceeds with the same check after at most 550 ms or one heartbeat interval, whichever is shorter. Late acknowledgements and reconnects can prompt an additional repair. The lease remains the authority throughout. Model configuration is still read separately when Pi adopts input for a new run.

The scheduler and Worker read the pending queue in `(created_at, session_id)` order. The partial index `platform_turns_queued` covers only queued Turns. A Worker with a preferred Session first tries to lock that Session, then fills any remaining slots from the queue in the same transaction. Both steps skip locked Sessions and exclude those already held locally. The transaction rechecks eligibility under the Session locks before granting leases. Direct PostgreSQL mode also considers abandoned running Turns in creation order. Kafka recovery waits for the projected fence.

The scheduler discounts a wake's advertised capacity for one second. If the reply is late it checks PG again and can wake another Worker. The Worker role sets a ten-second PostgreSQL statement timeout on its pool. The claim function has a ten-second lock timeout and finishes in the single statement's implicit transaction. A lost response grants no local execution rights. The normal lease expiry path handles an unconfirmed claim. The scheduler pings management sockets every 15 seconds and drops connections still missing a pong at the next check. During same-epoch reconnects, hints can briefly reach both sockets reporting a Session. PG still validates the lease on reservation.

In direct PostgreSQL mode, Workers retain recently read and committed Entry bodies in a 64 MiB memory cache. PostgreSQL still selects the visible Entry IDs and their commit sequence, including Fork cutoffs and compaction boundaries. A Worker that releases a settled Session can advertise its cached history for five minutes. The scheduler prefers that Worker when it has a free slot, and its claim tries the named Session before filling the rest of the batch.

On shutdown the Worker stops offering new slots and continues renewing leases during drain. If the drain deadline arrives, it stops the local Harness and makes the unfinished Session eligible for recovery. Workers automatically reconnect to a restarted wake scheduler; active leases continue while the management connection is down.

When a Session loses its lease, the Worker interrupts that Harness and keeps its slot occupied during cleanup. If cleanup stalls for `PMA_CLEANUP_SECONDS` (default 30), the Worker stops taking new claims. Healthy Sessions continue renewing and receiving hints for up to `PMA_RETIRE_DRAIN_SECONDS` (default 60). As soon as they finish, or the drain deadline arrives, the Worker entrypoint exits with code 1. Hosts embedding `startSessionWorker` must replace the process when its `retired` promise resolves. Active work has no runtime limit from these timers.

Configure a supervisor to replace failed processes and restart containers on failed liveness checks. The image probes the local event loop on `127.0.0.1:8319` (`PMA_LIVENESS_PORT`). The probe runs every 15 seconds with a three-second timeout and three retries. The Docker health status alone does not restart a hung container.

### Worker capacity

`PMA_WORKER_HARNESSES` is the hard limit per process (default 4). Fixed capacity is the default. For the [adaptive admission experiment](docs/performance/worker-capacity.md), set `PMA_WORKER_INITIAL_HARNESSES` to a positive integer below the hard limit. It sets both the starting target and the floor. For example, a Worker can start at 128 and grow to at most 512. Choose the limits from a measured workload and a budget for simultaneous responses.

Once per second the Worker samples main-thread event loop utilization, p99 event loop delay and memory usage. Three consecutive samples near the current limit with utilization below 65%, delay below 20 ms and memory below 70% add 16 slots, up to the hard limit. Three consecutive samples with utilization at least 80%, delay at least 30 ms or memory at least 85% reduce the target by 10%, rounded down to a whole slot and bounded by the floor. A lower target gates future claims. A previously reserved claim may complete. Existing work continues to renew its leases. Each process runs its own controller. No scheduler or database migration is needed.

### Releasing capacity while Pi waits

A quiet Harness stays resident while capacity is available. Pi reports runnable work and the next deadline through `onWake` and `wake()`. The Worker runs the local timer. A full Worker advertises `reclaimable:N` separately from `ready:N`. While accumulating samples for a possible increase it prioritizes growth over ordinary reclamation. After accounting for real capacity and outstanding claims, the scheduler can request `reclaim:N`. Only a subsequent free-slot offer permits a claim.

The Worker rechecks the entire Harness. It prefers fixed timers more than 30 seconds away, then the oldest waits for durable replies, then nearer timers. This is a ranking rule. No idle duration forces an unload. Active work, blocked tasks, undelivered local reservations and unsupported signal waits prevent handoff. On drain it hands back eligible waits. Set `PMA_WORKER_WAIT_RESIDENCY_MS` to delay ordinary reclamation of newly sleeping work. The default is zero. When positive, the Worker also lets the inline tool wait finish before it starts the residency timer. A fixed wake more than 30 seconds away is immediately eligible. Memory pressure and shutdown bypass the timer.

The Worker clears idle caches at 80% of the V8 heap limit or the RSS budget. `PMA_WORKER_MEMORY_MIB` can lower the RSS budget below the process constraint. At 85% it withdraws capacity and releases one eligible wait per check after clearing caches. It resumes offering below 80%. These checks also apply in fixed mode.

The Worker freezes local deliveries, drains and closes the Harness, and sends `work_parked` with the Session UUID, epoch, lease ID and optional earliest wake time. It can reuse its slot after Kafka ACK. Projection releases only the matching live lease. The same Turn sleeps without a lease until a reply, a due deadline, Stop, or mail for an idle Conversation requeues it. Mail for a generation waiting on a tool remains pending for its normal boundary. Repeated markers cannot clear a newer lease. A reserved fault fence takes precedence. Direct PostgreSQL mode performs the transition under the same lock after close.

The Kafka fence publisher runs an independent deadline sweep every second. In direct PostgreSQL mode this timer runs alongside the scheduler. Scheduled deadlines use a partial index. Missed receipt and control hints are repaired with the Worker's normal mailbox reconciliation.

### Trusted job results and Stop

**Managed workspace tools** use [single-use delivery](docs/sandboxes.md#workspace-command-delivery). Give `sandboxTools(jobs, client)` the object from `sandboxClient(url, secret)`. The Worker lazily prepares a route for its current lease. It commits one number per Task before a single send. After the memo commit the Worker rechecks the local owner, cancellation and lease deadline immediately before sending. The execution service consumes the number and checks authorization on every command using a single read-only statement on the PG primary. It verifies the original lease and generation, current resource access, ready allocation, deadline and any projected operation identity. See [ADR 9](docs/adr/0009-sandbox-delivery.md). Short results return inline. A pending reply inserts a completed result into `tool_operations` and wakes the Task or its parked Turn. An existing memo on recovery allows retrieval only. Pi can safely re-enter this adapter even when repeating the command would be unsafe.

**Tools with durable admission** use `client.submit` for Skill and MCP, or a trusted dispatch callback for embedded jobs. Embedded Workers register trusted tools through `sessionExtensions(jobs)`. Return the result of `jobs.wait(api, context, timeoutMs, command, submit)` unchanged. The command contains a tool name and JSON arguments. Pi commits the operation UUID, original epoch, deadline and command digest in its Task memo. Submit the resulting request to the trusted execution service over an authenticated connection. A replacement sends the same memo with its own current lease. The service must authenticate the caller and enforce its tool and resource policy.

```ts
// In the execution service, with its own pool
const executor = new ToolExecutor(pool, async ({ address, command, workspace }) => {
    await guest.dispatchOnce(address, command, workspace);
});
const decision = await executor.submit(request);
```

A live Pi Task keeps the first committed value for each `api.memo()` key. On retry, `pma.operation` returns the same operation ID, original deadline, issuing epoch and command hash. The replacement presents its own current lease separately. Once the Task becomes terminal, its native record drops the memo. The tool result remains in history.

For tools with durable admission, the execution service returns the admission decision to the Worker. PG checks the Session epoch, pending fence, live Turn lease, Stop and deadline under the same lock used by handoff. It synchronously reserves one operation per Task and returns the Turn's frozen workspace only to the winner. No Session-log projection wait is needed. The dispatch callback runs after commit and should return on Guest admission. A duplicate waits for the original result. A lost response may mean the effect already happened. Never retry a non-idempotent downstream action after an uncertain send. A crash after reservation can also leave an operation undispatched. Use a finite deadline and bound transport waits. A null deadline is only suitable for signal-only jobs that have another completion or cancellation path.

The trusted callback receiver uses `new ToolReplies(pool)`, passes the original address and result text to `accept()`, and calls `close()` on shutdown. The first valid reply fills `tool_operations.content` under the `result` key synchronously and sends the first hint promptly on a separate connection, coalescing further hints at 5 ms intervals. Only a result can signal the sleeping tool. PG admission time decides timeliness even when the Worker starts after the deadline. A terminal Task rejects late replies. Turn settlement deletes finished rows together, retaining pending commands and replies without a confirmed terminal Task. The library supplies the admission and callback logic. The sandbox role supplies this transport for hosted MCP and Skill operations. Embedders can supply their own trusted dispatch callbacks.

For a remote wrapper with `replay: "safe"`, the Worker observes the committed Task memo before submission. After admission, `jobs.wait` allows up to 500 ms for a saved result to reach the current invocation, bounded by the original deadline. Fast replies skip Pi sleep and signal commits. Use this replay policy only when resubmitting the same operation to the execution service is safe. Other wrappers request Pi sleep immediately.

Under slot or memory pressure the Worker prefers Sessions already safe to unload. It can then interrupt local waits, including all parallel waits in a selected Session. On timeout or interruption, Pi stores the sleep and the Worker rechecks saved results once to cover missed notifications. Only a full Harness check can authorize handoff. Stop uses Pi cancellation and preserves a result already saved in PG. See the [short-wait measurements](docs/performance/short-tool-wait.md).

Before switching workspace delivery, drain all Turns, operations, pending fences and history edits. Confirm projection has caught up, stop the old writers, then deploy the sandbox service and Worker together. The migration removes the former locking workspace dispatch function. Use the same release for every execution endpoint and the Workers. See [ADR 9](docs/adr/0009-sandbox-delivery.md) and [measurements](docs/performance/worker-round-trips.md).

**Stop and continuation**

After authorizing the caller, use `PlatformTurns.active(sessionId)` and `requestStop(sessionId, turnId)` for the intended Turn. The stop intent survives handoff and does not cascade into child Sessions. Repeating a stop for an older Turn cannot stop its successor. Acceptance and completion are separate. The Worker processes a pending stop before resuming recovered work. A saved result survives cancellation. Unknown external outcomes stay unknown. Stopping an Agent does not guarantee that an external process has exited.

Stop is cooperative. Once PG accepts Stop, a Worker can still start a command before it receives the notification or discovers the Stop through reconciliation. Once observed, Stop blocks new model and workspace sends. A workspace command already sent can arrive after Stop or an HTTP timeout, even after its Pi Task has ended. The execution service still requires the original lease and current permissions. An ended Task cannot be reopened by a late reply. Hosted MCP, Skill and platform mutations retain their transactional Stop checks.

A queued Stop with no live Task or mail reservation settles immediately under the Session lock. Other Stops retain native cancellation and recovery. Unadopted user inputs become withdrawn. New user input is rejected during cancellation. Agent, schedule and system mail wait until the next explicit user input or `resumeMail(sessionId)`. Resuming mail with an empty mailbox creates no work.

For a one-click continuation, use `continuationOffer(sessionId)` after Stop settles. Enable Continue when there is an offer. Pass its stopped Turn ID to `continueAfterStop(sessionId, stoppedTurnId)` as an opaque target. A repeated request returns `already_requested`. A stale target cannot resume a later Stop. The new Turn records `continued_from` and takes the current workspace. Waiting mail takes priority. With no mail, only an adopted root input or native continue actually aborted under the stopped Turn authorizes continuation. The Worker uses the successor Turn’s stable request ID. Original submissions keep their outcomes. No user message is synthesized.

## Kafka-backed Worker and Projector

For the 1.10.0 upgrade, check `PMA_MODEL_ID` and saved model settings against the pinned provider catalog. For example, the new default OpenAI catalog omits `gpt-4`. Drain old writers and run `migratePostgres` before starting the new roles together. The migration updates the Task status constraint, document delta checks and Turn settlement function. A resident sleeping Task keeps its lease until it resumes or the Worker hands off the Turn. Drain old writers and upgrade all readers before enabling the new `work_parked` Kafka record. Keep old binaries out of the upgraded deployment once it starts writing the new task and document versions.

Set `PMA_KAFKA_BROKERS` (comma-separated broker addresses) and `PMA_KAFKA_TOPIC` on the Worker, Projector, and fence publisher. The scheduler only needs the topic name. Create the topic with a fixed partition count, replication factor 3, `min.insync.replicas=2` and `max.message.bytes` of at least 6291456. Before enabling image reads, raise a smaller existing limit on this topic. Preserve higher limits. The Projector and fence publisher run as separate roles with the same `PMA_DATABASE_URL`.

```sh
node src/main.ts projector
node src/main.ts fences
```

A managed Session starts at epoch 1. Its first claim binds the Session to either direct PostgreSQL or a particular Kafka topic in the lease transaction. All roles must agree on the database and topic. Normal direct and Kafka successors keep the epoch and receive a fresh lease. Its first Turn is claimable as soon as it is queued. The first lease transaction initializes the native storage row, and the first projected Kafka record establishes the Session's partition.

Each Worker spreads its [lease renewals](docs/performance/worker-renewals.md) over one third of the lease duration (normally 10 seconds). A random starting phase separates Workers started together. One timer schedules groups of up to 16, with at most two synchronous renewal batches in flight per Worker, including retries. The renewal query restricts Turn lookups to the supplied Session IDs even when statistics predate a large group of claims. Contended leases retry independently under their old monotonic deadline. Only a committed renewal extends it. Renewal and Stop can run alongside terminal tool cleanup. Admission and late reply storage still serialize against that cleanup under the [Session row locking rules](docs/adr/0009-sandbox-delivery.md). Mail reservation at startup, recovery, tool and answer boundaries takes one PG call per check. Existing notification hints and reservation order still apply.

Once Pi has drained during Stop, the Worker waits for projection progress independently of the local cleanup timeout. A Session event prompts an immediate offset check. Missed events fall back to checks from 100 ms up to 2 seconds apart. The local timeout still protects abort and Harness close.

The fence publisher checks for expired leases in batches of 128. The PG function `pma_platform.expire_turn_leases(integer)` locks each Session, rechecks its deadline, and durably reserves a new epoch. The effective epoch stays unchanged. The publisher scans reservations by ascending Session ID across pages, sends the effective epoch plus one to each Session's Kafka partition, and waits one second between scans. Up to 128 deliveries may await acknowledgement at once. A slow acknowledgement holds one slot. At 30 seconds without an acknowledgement the publisher exits for replacement. The next process scans from the beginning and retries the same pending epochs.

When the fence is projected, the Projector advances the effective epoch and clears its reservation. A deferred PostgreSQL trigger in the same transaction clears the previous lease, requeues the original Turn if it is still running, and wakes the scheduler. A completed Turn remains completed. The scheduler wakes Workers for claimable Turns. After a recovery fence becomes visible, a Worker can claim the requeued Turn and open its Harness.

On normal completion, the transaction projecting the final native batch settles the Turn, clears its lease, and admits any successor. When Pi becomes idle the Worker uses the Session hint to check the original Turn and epoch in PG. A missed hint triggers a check after 100 ms. While projection is behind, timed checks back off to at most two seconds apart. Notifications can prompt an earlier check. The next Worker reuses the Kafka epoch with a fresh PG lease ID. A Worker can keep the settled Harness idle in memory for five minutes and return its active slot immediately. Each Worker keeps at most 32 idle Harnesses under a separate 64 MiB estimated cache budget. If the scheduler sends the next Turn to that Worker, the Worker reuses the Harness when the claimed Session epoch and projected sequence still match. It binds the new Turn lease and configuration before submitting input. Idle Harnesses have no write permission. A miss opens the projected snapshot as usual. For a Turn with no remaining work at startup, the Worker waits for any startup writes to be projected before asking PostgreSQL to settle it.

On a cold open, the Kafka Worker reads Conversations, live Tasks, queued and placed Submissions, documents and Session counters in one short snapshot. It preloads terminal results named by waiting Tasks and recent task wakes in one batched query. Other completed Tasks and settled Submissions stay in PostgreSQL until requested. IDs restored at open stay local when their status changes. Historical scans merge both sources in ID order, including across warm reuse.

Pi checks request IDs before admission. The Worker always checks local receipts, even when projection lags. For a platform letter reserved under the current lease it can skip looking for a historical settlement during that delivery, since projection would already have removed the letter from the deliverable set. Other retries can recover the original receipt by Conversation and request ID.

Pi requests older Entries from PostgreSQL by ID, head marker or page, using the existing indexes. Each local storage view uses its snapshot's `next_id` to bound those queries. Native same-Session forks use local parent links during projection lag. An independent branch becomes claimable only after projection has accepted its source and cutoff. Its storage reads ancestor ranges together, excluding later writes by every ancestor. Pi selects the active context from the latest visible head marker. A Conversation without a marker can still need its entire history.

Each Worker opens one idempotent Kafka producer. Workers and the fence publisher use `linger.ms=0` with `acks=all`. Records ready together can still share a send. Each publication waits for its delivery report. A single Storage adapter owns each Session's lease, epoch, ID allocator and ordered commits. Its replaceable view retains new records after Kafka acknowledgement and charges each distinct historical record fetched from PostgreSQL once against the idle budget.

After an estimated 8 MiB of new writes in a view, a regular synchronous lease renewal also returns the projected Session sequence. The estimate uses three times the encoded bytes, including updates. When projection has caught up, the Worker can build a smaller view from a fresh PG snapshot. It carries over the current owner's active, latest-only Conversation `pi.live` documents so subsequent appends still have their original prefixes. It installs the candidate only if the lease, counters and local activity checks still pass. A concurrent read, allocation, write, delivery or owner transition invalidates the attempt. The Harness and active tasks continue on the same adapter. The Worker reports successful switches in `stats.storageRefreshes`. If a rebuild fails or projection stays behind, the current view remains usable. At `PMA_VIEW_GROWTH_MIB` (default 32, minimum 8) a Worker pauses before the next generation request until the view refreshes. It releases the pause for a pending native allocation that needs further progress. The same renewal drives retries, with no polling loop per request. Stop and lease loss can interrupt this wait. The growth estimate covers the appended suffix. An in-flight model response, loaded documents and model context can exceed it. Track `storagePauses`, `storageWaiting`, `refreshSkips`, `refreshFailures` and `storageRefreshes`. While under memory pressure a Worker withdraws available capacity and resumes offering it after pressure clears.

The model adapter forwards streaming text and thinking and delivers tool calls with the complete response. The Worker publishes Pi's original commits to Kafka. After acknowledgement it can preview partial text. The Projector advances both cursors while omitting provisional `generation.message` changes from the latest-only `pi.live` document. Entries, Task state, Submissions and unrelated document changes in the same commit are still projected.

An online Stop can save the interrupted answer as a Pi Entry. A replacement Worker starts from the committed execution state in PG and follows Pi's retry policy. An incomplete preview can disappear even if the user pressed Stop while the original Worker was unavailable. Already committed answers, interruptions and tool results remain in history. The online Harness runs tools after ACK. Both Turn triggers run in the projection transaction when native state arrives via Kafka.

An idle Projector waits up to 100 ms for one Kafka record and wakes on arrival. It then reads up to 256 available records at a time without waiting for more. Each partition starts a 50 ms batching window with its first queued record. Reaching 128 records or 8 MiB allows an earlier write. After a successful PG commit, a partition immediately starts its next eligible batch while the assignment remains current. A partial batch keeps its original deadline. A confirmed PG lock timeout retries the original batch on the affected partition after a backoff of 100 ms up to one second. It verifies the same assignment and durable offset before retrying with a fresh projection view. Disconnects, uncertain commits and cursor mismatches use full recovery. Revocation or shutdown cancels pending retries. A sustained backlog can still apply backpressure through the shared queue limits. Each partition has at most one PG transaction in flight. A full read immediately requests more when the local queue has capacity. A partial read with work pending waits at most 10 ms before checking again. PG contention and resource pressure can extend the time until a batch commits. See the [polling measurements](docs/performance/projector-polling.md) and the [back-to-back projection comparison](docs/performance/projector-drain.md).

For each partition, PG commits the native rows, effective writer epoch, and next Kafka offset together with `synchronous_commit=off`. The Projector applies consecutive accepted commits with bulk SQL. Document creation, copying and retirement follow the native storage path at their original positions in the same transaction. After a disconnect or a partition reassignment, the Projector rereads PG's committed position and resumes there. After a PG process crash, PostgreSQL first recovers its data from WAL, then the Projector reapplies any lost asynchronous tail from Kafka. Retain all records from each partition’s confirmed next offset onwards. For recovery experiments, disable time and size expiry on the test topic.

### Session log retention

Use a dedicated topic with fixed partitions, `cleanup.policy=delete`, `retention.ms=-1` and `retention.bytes=-1`. Disable independent expiration and log compaction before accepting traffic. External deletion, topic recreation or failover to a lagging PG replica can invalidate recovery. Monitor disk headroom and stalled projection. Recovery needs a healthy WAL-backed primary with fsync enabled.

Use the same image and PG, broker and topic configuration for a one-shot retention job. Run `node src/main.ts retention` to preview. Schedule `node src/main.ts retention --apply` only with the correct dedicated topic, cluster and delete-record permissions. Stop scheduling the job to suspend cleanup. No automatic deletion runs in other roles.

For each projected partition the first retained offset is its PG `next_offset`. A streaming Session never holds this boundary back. Partitions without a PG cursor are left untouched. A single PG snapshot selects all boundaries. In apply mode a synchronous logged update to an existing cursor flushes the preceding WAL before the admin call. An uncertain commit prevents deletion. [PostgreSQL commit ordering](https://www.postgresql.org/docs/17/wal-async-commit.html) protects the observed prefix. [Kafka DeleteRecords](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/admin/Admin.html) removes only earlier records. Running the job again recomputes the boundary after a partial failure. DeleteRecords cannot be undone. A backup restore needs matching Kafka history. The job never deletes PG history.

### Matched upgrade

For [provisional drafts](docs/adr/0001-session-leases-and-directed-wakes.md#recovery-and-retention), pause retention and ingress, drain the old writers and verify that projection has reached the last acknowledged offsets. Stop the old roles and run `migratePostgres(pool)`. This removes `documents.kafka_draft_start` and its dependent index. Deploy the new Workers, Projectors and retention job together before resuming traffic and retention. The Kafka record format is unchanged. Returning to an older reader requires a drained cluster and restoring its column and index. A preview already discarded cannot be recovered.

The [history indexes](docs/performance/history-indexes.md) cover non-root Entries and Submissions, unfinished and unanswered receipts, Conversation owners and document bases. Drain writers and let the Projector catch up before upgrading. Run `migratePostgres(pool)` once before reopening traffic. Allow time for six index builds and exclusive table locks on existing databases. The transaction preserves records, primary keys and partition positions. No Turn or draft index changes are required.

The [Task index migration](docs/performance/task-index-audit.md) keeps the primary key on `(session_id, id)` and builds `tasks_active` on `(session_id, status, id)` for rows where `status <> 'terminal'`. It drops the five former full secondary indexes in the same transaction. Drain writers and allow a maintenance window for the index build and table locks on large installations. Run `migratePostgres(pool)` before reopening traffic. No Task records, fields, lease state or partition offsets need conversion. All Storage filters remain available. Scanning a long history for a rare kind, non-root Conversation or true flag can take longer.

For the agent tree cutover, drain the same work described below. Migration replaces the family name key with sibling uniqueness and keeps a root index. No paths are stored in the membership table. Existing names containing slash, control characters or dot segments require resolution before upgrading. A rollback to family-wide uniqueness requires reconciling duplicate names across branches first.

For the [platform command upgrade](docs/adr/0010-platform-commands.md), suspend ingress and drain all queued, running and sleeping Turns, outstanding operations, history edits and fences. Check each projection cursor against the old writers’ final offsets. Stop the old roles and migrate before restarting them together. The migration replaces the empty operation table. With separate database roles, grant the scheduler command execution and result access, and allow the Projector to stage commands. Remove the previous direct Worker mutation grant.

Drain writers, pending fences and edits before migrating the workspace contract. Upgrade all roles together. Migration removes the old backend field from Session defaults and saved Turn snapshots in one transaction, preserving workspace IDs and directories. The sandbox role owns physical allocation. Drain existing tools before upgrading the admission function.

History ranges require PostgreSQL 14 or newer. Drain writers and pending fences before migrating. The migration expands existing inheritance chains and checks their endpoints in one transaction. Upgrade readers and writers together. Rolling back after editing requires a matching backup taken before cutover.

Drain the old writers, jobs and pending fences and project every acknowledged record before upgrading all roles together. Take a consistent backup for rollback before enabling new writes or trimming Kafka. The migration refuses live leases, reserved fences, non-root platform settings or mail and ambiguous legacy Kafka topic mappings. Resolve these explicitly before retrying. It preserves native Conversations, moves branch references from agent links, removes duplicated cwd settings and converts platform mail and settings to one address per Session. Old Stops without evidence of an interrupted submission still allow new mail but do not authorize replay of an older run. Previously unbound Sessions need the intended Worker mode on first claim.

The queue migration builds `platform_turns_queued` and drops `platform_turns_claimable` in one transaction. Allow time for the index build on large Turn tables. The mailbox migration removes the single-reservation index and restores outstanding queued platform submissions to `sending`. It admits a Turn for any of those Sessions that already settled and can run. The scheduler and Workers must agree on the Kafka topic and lease admission rules. If the previous deployment registered a pg_cron job, remove its `pma-turn-lease-expiry:<application database>` job in the cron metadata database under the role that registered it.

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

The [mixed load driver](test/mixed-load/README.md) runs real Pi loops against local model and Guest simulators. The [slot and admission study](docs/performance/mixed-load.md) compares steady continuations with independently scheduled new sessions and reports queue age, Worker resources, tool start and projection latency. The [30-minute stability and scaling study](docs/performance/sustained-mixed-load.md) includes a recovered projection stall, Stop races and separate write-path replays. The [notification lock experiment](docs/performance/notification-locks.md) measures the effect of moving wakeups and narrowing rollback recovery. See the [tool identity checks and sustained retest](docs/performance/tool-trace-and-soak.md) for the Stop boundaries, 30-minute retest and a 15-minute write-path replay.

The [continuous loop benchmark](docs/performance/loop-capacity.md) compares direct PG and Kafka with independent tool admission, durable replies and active projection. The [remote admission experiment](docs/performance/tool-admission.md) measures Kafka ACK through dispatch with projection stopped. The [tool reply experiment](docs/performance/tool-reply-recovery.md) exercises delayed delivery, Kafka fencing and PostgreSQL rollback in an isolated database.

```sh
npm ci
npm run typecheck
PMA_TEST_DATABASE_URL=postgresql://user:password@localhost:5432/test_db npm test
```

Run `npm run test:web` with `PMA_TEST_DATABASE_URL` and Chromium (`PMA_CHROMIUM` defaults to `/usr/bin/chromium`). This builds the client and exercises a real browser with a disposable database, the scheduler, a Worker and a deterministic model. Set `PMA_TEST_KAFKA_BROKERS` for the three-replica projection path and `PMA_TEST_BOXLITE_IMAGE` for the optional [Guest](docs/sandboxes.md) round trip.

Use a disposable database for testing. The suite creates the `pi_durable`, `pma_platform` and `pma_auth` schemas and leaves randomly named test Sessions in it. The scheduler tests also create and remove temporary databases so their Workers claim only that test's mail. The PostgreSQL test role needs permission to create those databases. With no `PMA_TEST_DATABASE_URL`, the suite runs the SQLite reference checks. The PostgreSQL suite covers the SDK contract, directed wakes, mailbox admission, per-run agent settings, shared Turn workspaces, lease races and takeover with separate Worker processes.

The live subagent smoke test uses an OpenAI Responses-compatible proxy and a real model. It sends a synthetic marker and verifies that a branch can read it, a fresh child cannot, and the parent sees the creation confirmation and no private child answer. Supply a loopback proxy base URL ending in `/v1`, a file containing the proxy's client key, a model ID from the pinned Pi catalog, and a test PG connection.

```sh
PMA_PROXY_BASE_URL=http://127.0.0.1:8317/v1 \
PMA_PROXY_API_KEY_FILE=/path/to/local-proxy-key \
PMA_MODEL_ID=gpt-6-luna \
PMA_TEST_DATABASE_URL=postgresql://user:password@localhost:5432/test_db \
npm run test:subagent:live
```

The storage implementation is adapted from [Pi Durable 1.0.0's SQLite backend](https://github.com/earendil-works/pi/blob/a13d35a742c6ef8462812a28fbe1d8c8b7431c32/packages/durable/src/storage/sqlite/storage.ts). The upstream MIT notice is in [LICENSE-PI-DURABLE](LICENSE-PI-DURABLE).
