import { LiveSessions } from "../src/live-session.ts";
import { SessionWakeNotifier } from "../src/session-wake-notifier.ts";
import { executeNextCommand } from "../src/platform-executor.ts";
import { commandHash, ToolExecutor } from "../src/tool-executor.ts";
import { defineExtension, defineTool, ROOT_CONVERSATION_ID, type EntryId, type Seq, type SubmissionId, type TaskId } from "@earendil-works/pi-durable";
import { createModels } from "@earendil-works/pi-ai/models";
import {
    fauxProvider,
    fauxAssistantMessage as message,
    fauxToolCall as tool,
} from "@earendil-works/pi-ai/providers/faux";
import { withCompleteToolCalls } from "../src/complete-tool-calls.ts";
import { randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import type { AddressInfo } from "node:net";
import { Pool } from "pg";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { openaiDefaults } from "../src/agent-settings.ts";
import { createAccountServer } from "../src/account-api.ts";
import { provisionUser, accountAuthentication } from "../src/authentication.ts";
import { createOrganization } from "../src/tenant-control.ts";
import { PartitionProjection, type ProjectionRecord } from "../src/postgres-projector.ts";
import { KafkaSessionStorage } from "../src/kafka-storage.ts";
import { context, openHarness } from "./fixtures/harness.ts";
import {
    createPlatformMailDelivery,
    startWakeScheduler,
    startSessionWorker,
    forkSession,
    listAgents,
    migratePostgres,
    PlatformTurns,
    SessionLeases,
    PlatformMailbox,
} from "../src/index.ts";

const origin = "https://chat.example";
const defaults = { agent: { model: { provider: "pma-test", modelId: "faux-1" } } };
const credentials = (username: string) => ({ username, password: randomBytes(24).toString("hex") });
const letter = (content: string) => ({ sessionId: randomUUID(), requestKey: randomUUID(), content, mode: "followUp" });
const base = process.env.PMA_TEST_DATABASE_URL;

it("selects the deployment's Pi models and their supported thinking levels without provider details", () => {
    const { models } = openaiDefaults("gpt-6-luna", "gpt-6.3-astra, gpt-6-luna");
    expect(models?.map(m => m.id)).toEqual(["gpt-6-luna", "gpt-6.3-astra"]);
    expect(models?.[0].thinkingLevels).toContain("off");
    expect(models?.[1].thinkingLevels).not.toContain("off");
    expect(Object.keys(models![0]).sort()).toEqual(["id", "name", "thinkingLevels"]);
    expect(() => openaiDefaults("gpt-6-luna", "unlisted")).toThrow("Unknown OpenAI model");
});

describe.skipIf(!base)("account and tenant boundaries", () => {
    let databaseUrl: string;
    let admin: Pool,
        pool: Pool,
        db: string,
        secret: string,
        service: ReturnType<typeof createAccountServer>,
        url: string;
    const settings = () => ({ pool, origin, secret, defaults });
    async function listen(open?: boolean, configuration: Parameters<typeof createAccountServer>[0]["defaults"] = defaults) {
        service = createAccountServer({ ...settings(), defaults: configuration, allowRegistration: open });
        service.server.listen(0, "127.0.0.1");
        await once(service.server, "listening");
        url = "http://127.0.0.1:" + (service.server.address() as AddressInfo).port;
    }
    beforeEach(async () => {
        secret = randomBytes(32).toString("hex");
        const source = new URL(base!);
        admin = new Pool({ connectionString: source.href });
        db = "accounts_" + randomUUID().replaceAll("-", "");
        await admin.query("CREATE DATABASE " + db);
        source.pathname = "/" + db;
        databaseUrl = source.href;
        pool = new Pool({ connectionString: databaseUrl });
        await migratePostgres(pool);
        await migratePostgres(pool);
    });
    afterEach(async () => {
        await service?.close();
        await pool.end();
        await admin.query("DROP DATABASE " + db);
        await admin.end();
    });
    function call(path: string, cookie = "", body?: object, site = origin) {
        return fetch(url + "/v1/" + path, {
            method: body ? "POST" : "GET",
            headers: { "content-type": "application/json", origin: site, cookie },
            body: body ? JSON.stringify(body) : undefined,
        });
    }
    async function login(values: ReturnType<typeof credentials>) {
        const response = await call("auth/login", "", values);
        expect(response.status).toBe(204);
        expect(await response.text()).toBe("");
        const cookie = response.headers.get("set-cookie")!;
        expect(cookie).toMatch(/HttpOnly/i);
        expect(cookie).toMatch(/Secure/i);
        return cookie.split(";")[0];
    }
    async function account(username: string) {
        const values = credentials(username);
        const { userId } = await provisionUser(settings(), values);
        const cookie = await login(values);
        const me = await (await call("me", cookie)).json();
        expect(me.userId).toBe(userId);
        expect(me.spaces).toHaveLength(1);
        return { cookie, userId, tenant: me.spaces[0].tenantId };
    }
    async function stream(path: string, cookie: string) {
        const response = await call(path, cookie);
        expect(response.status).toBe(200);
        expect(response.headers.get("content-type")).toContain("text/event-stream");
        const reader = response.body!.pipeThrough(new TextDecoderStream()).getReader();
        let buffer = "";
        return {
            async next() {
                while (true) {
                    const end = buffer.indexOf("\n\n");
                    if (end < 0) {
                        const chunk = await reader.read();
                        if (chunk.done) return;
                        buffer += chunk.value;
                        continue;
                    }
                    const frame = buffer.slice(0, end);
                    buffer = buffer.slice(end + 2);
                    if (frame.startsWith(":")) continue;
                    const [event, data] = frame.split("\n");
                    return { event: event.slice(7), data: JSON.parse(data.slice(6)) };
                }
            },
            close: () => reader.cancel(),
        };
    }

    it("repairs missing admission, claim and lease changes on open streams without leaking the lease", async () => {
        vi.useFakeTimers({ toFake: ["setInterval", "clearInterval"] });
        const marks = vi.spyOn(SessionWakeNotifier.prototype, "markMembers").mockImplementation(() => {});
        const wake = new SessionWakeNotifier(pool.options);
        try {
            await listen();
            const a = await account("missed_open");
            const root = "tenants/" + a.tenant + "/sessions";
            const { sessionId } = await (await call(root, a.cookie, letter("first"))).json();
            const turns = new PlatformTurns(pool);
            await turns.requestStop(sessionId, (await turns.active(sessionId))!.id);
            const path = root + "/" + sessionId;
            const viewer = await stream(path + "/events?live=1", a.cookie);
            const status = await stream(path + "/events", a.cookie);
            expect((await status.next())?.data.state).toBe("idle");
            expect((await viewer.next())?.data.state).toBe("idle");
            expect((await viewer.next())?.event).toBe("session.snapshot");
            marks.mockClear();
            const request = letter("second");
            const sent = await (await call(path + "/messages", a.cookie, request)).json();
            expect(await (await call(path + "/messages", a.cookie, request)).json()).toEqual(sent);
            expect(marks).toHaveBeenCalledExactlyOnceWith([sessionId]);
            await vi.advanceTimersByTimeAsync(15_000);
            expect((await status.next())?.data.state).toBe("queued");
            expect((await viewer.next())?.data.state).toBe("queued");
            expect((await viewer.next())?.data.pending).toMatchObject([{ messageId: sent.messageId }]);
            const claim = await new SessionLeases(pool, 60_000, wake, randomUUID()).claimNext();
            await wake.close();
            expect(marks).toHaveBeenCalledTimes(2);
            await vi.advanceTimersByTimeAsync(15_000);
            expect((await status.next())?.data.state).toBe("running");
            const state = await viewer.next();
            expect(state?.data.state).toBe("running");
            expect(JSON.stringify(state)).not.toContain(claim!.leaseId);
            expect((await viewer.next())?.event).toBe("session.snapshot");
            // The public state and Turn ID can be identical across a missed takeover.
            await pool.query("UPDATE pma_platform.turns SET lease_id=gen_random_uuid() WHERE id=$1", [claim!.turn.id]);
            await vi.advanceTimersByTimeAsync(15_000);
            expect((await viewer.next())?.event).toBe("session.snapshot");
            await Promise.all([viewer.close(), status.close()]);
        } finally {
            await wake.close();
            await service.close();
            vi.restoreAllMocks();
            vi.useRealTimers();
        }
    }, 10_000);

    it("repairs a missed child claim for a viewer watching only the parent", async () => {
        vi.useFakeTimers({ toFake: ["setInterval", "clearInterval"] });
        vi.spyOn(SessionWakeNotifier.prototype, "markMembers").mockImplementation(() => {});
        const mail = vi.spyOn(LiveSessions.prototype, "reconcileMail");
        const wake = new SessionWakeNotifier(pool.options);
        try {
            await listen();
            const a = await account("missed_child");
            const path = "tenants/" + a.tenant + "/sessions";
            const root = (await (await call(path, a.cookie, letter("parent"))).json()).sessionId;
            const child = (await (await call(path, a.cookie, letter("child"))).json()).sessionId;
            await pool.query("INSERT INTO pma_platform.agent_links VALUES ($1,$2,$2,1,'helper')", [child, root]);
            const viewer = await stream(path + "/" + root + "/events?live=1", a.cookie);
            expect((await viewer.next())?.event).toBe("session.state");
            expect((await viewer.next())?.event).toBe("session.snapshot");
            await vi.advanceTimersByTimeAsync(15_000);
            expect((await viewer.next())?.event).toBe("family.changed");
            await mail.mock.results[0].value;
            const [lease] = await new SessionLeases(pool, 60_000, wake, randomUUID()).claimBatch(1, [], child);
            expect(lease.sessionId).toBe(child);
            await vi.advanceTimersByTimeAsync(15_000);
            expect(await viewer.next()).toEqual({ event: "family.changed", data: {} });
            await viewer.close();
        } finally {
            await wake.close();
            await service.close();
            vi.restoreAllMocks();
            vi.useRealTimers();
        }
    }, 10_000);

    it("sends directed web hints only for new mail on an existing Turn and repairs a missed hint on another API", async () => {
        vi.useFakeTimers({ toFake: ["setInterval", "clearInterval"] });
        const hints = vi.spyOn(SessionWakeNotifier.prototype, "markUserMail");
        const repairs = vi.spyOn(LiveSessions.prototype, "reconcileMail");
        const refreshes = vi.spyOn(LiveSessions.prototype, "changed");
        const peerPool = new Pool({ connectionString: databaseUrl });
        const peer = createAccountServer({ ...settings(), pool: peerPool });
        try {
            await listen();
            peer.server.listen(0, "127.0.0.1");
            await once(peer.server, "listening");
            const a = await account("other_replica");
            const root = "tenants/" + a.tenant + "/sessions";
            const first = letter("opening");
            const id = first.sessionId;
            const second = letter("state only");
            await call(root, a.cookie, first);
            await call(root, a.cookie, second);
            expect(hints).not.toHaveBeenCalled();
            const path = root + "/" + id;
            const send = (body: object) => fetch(
                "http://127.0.0.1:" + (peer.server.address() as AddressInfo).port + "/v1/" + path + "/messages",
                { method: "POST", headers: { "content-type": "application/json", origin, cookie: a.cookie }, body: JSON.stringify(body) },
            );
            const stateOnly = await stream(root + "/" + second.sessionId + "/events", a.cookie);
            const view = await stream(path + "/events?live=1", a.cookie);
            expect((await view.next())?.data.state).toBe("queued");
            expect((await view.next())?.data.pending).toHaveLength(1);
            const injected = { ...letter("steer now"), mode: "steer" };
            const receipt = await (await send(injected)).json();
            expect((await view.next())?.data.pending).toMatchObject([{}, { messageId: receipt.messageId, mode: "steer" }]);
            expect(await (await send(injected)).json()).toEqual(receipt);
            expect((await send({ ...injected, content: "changed" })).status).toBe(409);
            expect(hints).toHaveBeenCalledExactlyOnceWith(id);

            // Simulate losing both post-commit hints. The second API still has the original SSE connection.
            hints.mockImplementationOnce(() => {});
            refreshes.mockClear();
            const saved = await (await send(letter("still waiting"))).json();
            await peer.close();
            const snapshot = (await (await call(path + "/messages", a.cookie)).json()).pending;
            expect(snapshot).toHaveLength(3);
            expect(snapshot.at(-1)).toMatchObject({ messageId: saved.messageId, text: "still waiting" });
            expect(refreshes).not.toHaveBeenCalled();
            await vi.advanceTimersByTimeAsync(15_000);
            expect(repairs).toHaveBeenCalledExactlyOnceWith([[id, a.userId]]);
            expect((await view.next())?.data.pending).toEqual(snapshot);
            const reads = vi.spyOn(PlatformMailbox.prototype, "pendingUser");
            await vi.advanceTimersByTimeAsync(15_000);
            await repairs.mock.results.at(-1)!.value;
            expect(reads).not.toHaveBeenCalled();
            await view.close();
            await stateOnly.close();
        } finally {
            await peer.close();
            await peerPool.end();
            await service.close();
            vi.restoreAllMocks();
            vi.useRealTimers();
        }
    }, 12_000);

    it("recovers a user entry placed before the first mailbox check, without a preview or refresh hint", async () => {
        await listen();
        const a = await account("quick_adoption");
        const root = "tenants/" + a.tenant + "/sessions";
        const { sessionId } = await (await call(root, a.cookie, letter("start"))).json();
        const path = root + "/" + sessionId;
        await new SessionLeases(pool, 30_000).claimNext();
        const viewer = await stream(path + "/events?live=1", a.cookie);
        const hints = vi.spyOn(SessionWakeNotifier.prototype, "markUserMail").mockImplementation(() => {});
        try {
            expect((await viewer.next())?.data.state).toBe("running");
            expect((await viewer.next())?.data.pending).toHaveLength(1);
            const { messageId } = await (await call(path + "/messages", a.cookie, letter("adopted"))).json();
            const entry = { id: 7, kind: "pma.mail", conversationId: 1, data: { messageId, source: "user", senderId: a.userId },
                model: [{ role: "user", content: "adopted" }] };
            await pool.query(`
                WITH entry AS (
                    INSERT INTO pi_durable.entries(session_id,id,conversation_id,commit_seq,record)
                    VALUES ($1,7,1,1,$2)
                )
                INSERT INTO pi_durable.submissions(session_id,id,conversation_id,request_id,status,record)
                VALUES ($1,8,1,$3,'placed','{"entry":7}')
            `, [sessionId, JSON.stringify(entry), JSON.stringify("platform-mail:" + messageId)]);
            expect(await viewer.next()).toEqual({ event: "mail.read", data: { sessionId, messageId, entryId: 7 } });
            const snapshot = await viewer.next();
            expect(snapshot?.event).toBe("session.snapshot");
            expect(snapshot?.data.entries).toMatchObject([{ type: "input", messageId, text: "adopted" }]);
            expect(snapshot?.data.pending).toHaveLength(1);
        } finally {
            hints.mockRestore();
            await viewer.close();
        }
    }, 10_000);

    it("shares a listener and reconciles only the viewer's own missed read receipts", async () => {
        await listen();
        const a = await account("reader1"),
            b = await account("reader2");
        const prefix = "tenants/" + a.tenant + "/sessions";
        const input = letter("private");
        const { sessionId } = input;
        const { messageId } = await (await call(prefix, a.cookie, input)).json();
        const path = prefix + "/" + sessionId + "/events";
        expect((await call(path)).status).toBe(401);
        expect((await call(path, b.cookie)).status).toBe(404);
        expect((await call(path + "?live=1", b.cookie)).status).toBe(404);
        expect((await call(prefix + "/" + sessionId + "/messages", b.cookie)).status).toBe(404);
        expect((await call(path.replace(a.tenant, b.tenant), b.cookie)).status).toBe(404);
        expect((await call(path, a.cookie, undefined, "https://foreign.example")).status).toBe(403);
        expect((await call(path + "?pending=invalid", a.cookie)).status).toBe(400);
        const watchers = await Promise.all([stream(path, a.cookie), stream(path, a.cookie)]);
        const state = (state: string) => ({
            event: "session.state",
            data: { sessionId, state, paused: false, stopRequested: false },
        });
        for (const watcher of watchers) expect(await watcher.next()).toEqual(state("queued"));
        const listeners = async () =>
            (
                await pool.query(`
            SELECT pid FROM pg_stat_activity WHERE datname=current_database() AND application_name='pma-session-events'
        `)
            ).rows;
        const clients = await listeners();
        expect(clients).toHaveLength(1);
        const leases = new SessionLeases(pool, 30_000);
        const lease = (await leases.claimNext())!;
        for (const watcher of watchers) expect(await watcher.next()).toEqual(state("running"));
        await leases.renew(lease);
        const mailbox = new PlatformMailbox(pool);
        await mailbox.reserveSession(sessionId, lease, false);
        const receipt = async (id: string, object: number, record: Record<string, unknown>) => {
            await pool.query(
                `
                INSERT INTO pi_durable.submissions(session_id,id,conversation_id,request_id,status,record)
                VALUES ($1,$2,1,$3,$4,$5)
                ON CONFLICT (session_id,id) DO UPDATE SET status=excluded.status,record=excluded.record
            `,
                [sessionId, object, JSON.stringify("platform-mail:" + id), record.status, JSON.stringify(record)],
            );
        };
        await receipt(messageId, 8, { status: "queued" });
        const before = await pool.connect();
        try {
            await before.query("BEGIN");
            await before.query(`UPDATE pi_durable.submissions SET status='placed',record='{"entry":77}' WHERE id=8`);
            await before.query("SET CONSTRAINTS ALL IMMEDIATE");
            expect((await before.query("SELECT state FROM pma_platform.user_or_agent_messages")).rows[0].state).toBe(
                "handed_off",
            );
            await before.query("ROLLBACK");
        } finally {
            before.release();
        }
        await receipt(messageId, 8, { status: "placed", entry: 7 });
        const read = { event: "mail.read", data: { sessionId, messageId, entryId: 7 } };
        for (const watcher of watchers) expect(await watcher.next()).toEqual(read);
        await receipt(messageId, 8, { status: "done", entry: 7, answer: 11 });
        for (const watcher of watchers) expect(await watcher.next()).toEqual(state("idle"));
        await pool.query("SELECT pg_terminate_backend($1)", [clients[0].pid]);
        for (const watcher of watchers) expect(await watcher.next()).toBeUndefined();
        const url = prefix + "/" + sessionId + "/messages";
        const second = await (await call(url, a.cookie, letter("missed"))).json();
        await receipt(second.messageId, 15, { status: "unanswered", entry: 14, detail: "error\u0000text" });
        const missing = randomUUID();
        const resumed = await stream(
            path + "?pending=" + [second.messageId, missing, second.messageId].join("&pending="),
            a.cookie,
        );
        expect(await resumed.next()).toEqual(state("queued"));
        expect(await resumed.next()).toEqual({ event: "mail.read", data: { ...second, entryId: 14 } });
        expect(await listeners()).toHaveLength(1);
        const other = createAccountServer(settings());
        try {
            other.server.listen(0, "127.0.0.1");
            await once(other.server, "listening");
            const port = (other.server.address() as AddressInfo).port;
            const result = await fetch("http://127.0.0.1:" + port + "/v1/auth/logout", {
                method: "POST",
                headers: { origin, cookie: a.cookie, "content-type": "application/json" },
                body: "{}",
            });
            expect(result.ok).toBe(true);
            expect(await resumed.next()).toBeUndefined();
        } finally {
            await other.close();
        }
    }, 12_000);

    it("rechecks membership when an accepted platform command runs", async () => {
        await listen();
        const member = await account("revoke_schedule");
        const { sessionId } = await (await call("tenants/" + member.tenant + "/sessions", member.cookie, letter("start"))).json();
        const command = { name: "schedule", arguments: { action: "create", name: "test", message: "report", after: "1h" } };
        const id = randomUUID();
        await pool.query("INSERT INTO pma_platform.tool_operations VALUES ($1,7,$2,'pending',$3)", [
            sessionId, id, { kind: "platform", id, tool: command.name, arguments: command.arguments, commandHash: commandHash(command) },
        ]);
        await pool.query("UPDATE pma_platform.tenant_members SET disabled_at=clock_timestamp() WHERE tenant_id=$1",
            [member.tenant]);
        expect(await executeNextCommand(pool)).toBe(true);
        const { rows: [saved] } = await pool.query("SELECT state,content FROM pma_platform.tool_operations WHERE operation_id=$1", [id]);
        expect(saved.state).toBe("completed");
        expect(JSON.parse(saved.content.result)).toMatchObject({ text: "Schedules unavailable.", isError: true });
        expect((await pool.query("SELECT FROM pma_platform.schedules WHERE session_id=$1", [sessionId])).rowCount).toBe(0);
    });

    it("keeps the first state ahead of racing receipts and skips withdrawn and scheduled inputs", async () => {
        await listen();
        const a = await account("race");
        const prefix = "tenants/" + a.tenant + "/sessions";
        const { sessionId, messageId } = await (await call(prefix, a.cookie, letter("race"))).json();
        const withdrawn = await (
            await call(prefix + "/" + sessionId + "/messages", a.cookie, letter("cancelled"))
        ).json();
        const plan = await new PlatformMailbox(pool).accept(
            { sessionId },
            {
                source: "schedule",
                senderId: "daily",
                requestKey: "today",
                mode: "steer",
                content: "report",
            },
        );
        const lock = await pool.connect();
        const path =
            prefix + "/" + sessionId + "/events?pending=" + [messageId, withdrawn.messageId, plan.id].join("&pending=");
        try {
            await lock.query("BEGIN");
            await lock.query("LOCK TABLE pi_durable.submissions IN ACCESS EXCLUSIVE MODE");
            const opening = stream(path, a.cookie);
            await expect
                .poll(
                    async () =>
                        (
                            await pool.query(`
                SELECT FROM pg_locks WHERE relation='pi_durable.submissions'::regclass
                  AND database=(SELECT oid FROM pg_database WHERE datname=current_database())
                  AND NOT granted`)
                        ).rowCount,
                )
                .toBeGreaterThan(0);
            await lock.query(
                `
                INSERT INTO pi_durable.submissions(session_id,id,conversation_id,request_id,status,record)
                VALUES ($1,8,1,$2,'placed','{"entry":7}'),
                       ($1,10,1,$3,'unanswered','{"reason":"aborted","detail":{"entry":999}}'),
                       ($1,12,1,$4,'placed','{"entry":11}')
            `,
                [
                    sessionId,
                    ...[messageId, withdrawn.messageId, plan.id].map((id) => JSON.stringify("platform-mail:" + id)),
                ],
            );
            await lock.query("COMMIT");
            const viewer = await opening;
            expect((await viewer.next())?.data.state).toBe("queued");
            expect(await viewer.next()).toEqual({ event: "mail.read", data: { sessionId, messageId, entryId: 7 } });
            await new SessionLeases(pool, 30000).claimNext();
            expect((await viewer.next())?.data.state).toBe("running");
            await service.close();
            expect(await viewer.next()).toBeUndefined();
        } finally {
            await lock.query("ROLLBACK");
            lock.release();
        }
    }, 12_000);

    it("publishes one read after projection, including when Pi placed and answered in the same batch", async () => {
        await listen();
        const a = await account("projected");
        const prefix = "tenants/" + a.tenant + "/sessions";
        const { sessionId, messageId } = await (await call(prefix, a.cookie, letter("question"))).json();
        const viewer = await stream(prefix + "/" + sessionId + "/events", a.cookie);
        expect((await viewer.next())?.data.state).toBe("queued");
        const topic = randomUUID();
        const log: ProjectionRecord[] = [];
        const writer = {
            topic,
            async disconnect() {},
            async publish(record: ProjectionRecord["record"]) {
                const offset = BigInt(log.length);
                log.push({ record, offset });
                return { partition: 0, offset };
            },
        };
        const lease = (await new SessionLeases(pool, 30_000, undefined, topic).claimNext())!;
        expect((await viewer.next())?.data.state).toBe("running");
        const mailbox = new PlatformMailbox(pool);
        const storage = await KafkaSessionStorage.open(pool, writer, lease, new AbortController().signal);
        const delivery = createPlatformMailDelivery(mailbox, sessionId, () => harness, lease);
        const { harness, faux } = await openHarness(storage, { extensions: [delivery.extension] });
        harness.observeCommits({ advance: delivery.observe, end() {} });
        try {
            faux.setResponses([message(tool("echo", { text: "test" }), { stopReason: "toolUse" }), message("answer")]);
            await delivery.start(context, false);
            await harness.waitForIdle(context);
            expect(await mailbox.status({ sessionId }, messageId)).toMatchObject({
                state: "sending",
                entryId: undefined,
            });
            const projector = new PartitionProjection(pool, topic, 0, 0n);
            await projector.apply(log);
            const receipt = await mailbox.status({ sessionId }, messageId);
            expect(receipt?.submissionStatus).toBe("done");
            expect(await viewer.next()).toEqual({
                event: "mail.read",
                data: { sessionId, messageId, entryId: receipt?.entryId },
            });
            expect((await viewer.next())?.data.state).toBe("idle");
            expect(
                (
                    await pool.query(
                        "SELECT record::json#>>'{data,messageId}' AS id FROM pi_durable.entries WHERE session_id=$1 AND id=$2",
                        [sessionId, receipt!.entryId],
                    )
                ).rows,
            ).toEqual([{ id: messageId }]);
        } finally {
            await harness.close(context);
            await viewer.close();
        }
    }, 12_000);

    it("follows lease recovery, parking, stop and resumption, and ends access on disable", async () => {
        await listen();
        const owner = await account("teamowner"),
            a = await account("teamreader");
        const { tenantId } = await createOrganization(pool, owner.userId, "team");
        const prefix = "tenants/" + tenantId + "/";
        const membership = prefix + "members/" + a.userId;
        await call(membership + "/add", owner.cookie, {});
        const { sessionId, messageId } = await (await call(prefix + "sessions", a.cookie, letter("job"))).json();
        const path = prefix + "sessions/" + sessionId;
        expect((await call(path + "/events", owner.cookie)).status).toBe(404);
        const viewer = await stream(path + "/events", a.cookie);
        const state = async (state: string, paused = false, stopRequested = false) => {
            expect(await viewer.next()).toEqual({
                event: "session.state",
                data: { sessionId, state, paused, stopRequested },
            });
        };
        await state("queued");
        const topic = randomUUID(),
            leases = new SessionLeases(pool, 30000, undefined, topic);
        const a1 = (await leases.claimNext())!;
        await state("running");
        await leases.expire(a1);
        await pool.query("SELECT pma_platform.expire_turn_leases(1)");
        const projector = new PartitionProjection(pool, topic, 0, 0n);
        await projector.apply([
            { offset: 0n, record: { sessionId, kind: "fence", epoch: "2" } },
            {
                offset: 1n,
                record: {
                    sessionId,
                    kind: "commit",
                    epoch: "1",
                    seq: 1 as Seq,
                    nextId: 9,
                    writes: [
                        {
                            type: "submission",
                            value: {
                                type: "input",
                                id: 8 as SubmissionId,
                                conversationId: ROOT_CONVERSATION_ID,
                                requestId: "platform-mail:" + messageId,
                                status: "placed",
                                entry: 7 as EntryId,
                            },
                        },
                    ],
                },
            },
        ]);
        await state("queued");
        const a2 = (await leases.claimNext())!;
        await state("running");
        const turns = new PlatformTurns(pool);
        const mailbox = new PlatformMailbox(pool);
        await mailbox.reserveSession(sessionId, a2, false);
        await pool.query(
            `
            INSERT INTO pi_durable.tasks(session_id,id,conversation_id,kind,status,abort_requested,background,record)
            VALUES($1,9,1,'"pi.generation"','sleeping',false,false,'{}')
        `,
            [sessionId],
        );
        expect(await turns.park(a2, Date.now() + 30000)).toBe(true);
        await state("sleeping");
        await call(path + "/stop", a.cookie, { turnId: a2.turn.id });
        await state("queued", true, true);
        const a3 = (await leases.claimNext())!;
        await state("running", true, true);
        await pool.query("DELETE FROM pi_durable.tasks WHERE session_id=$1", [sessionId]);
        expect(await turns.finishEmpty(a3, a3.turn.id)).toBe(true);
        await state("idle", true);
        expect(await turns.resumeMail(sessionId)).toBe(false);
        await state("idle");
        expect((await call(membership + "/disable", owner.cookie, {})).status).toBe(200);
        expect(await viewer.next()).toBeUndefined();
        expect((await call(path + "/events", a.cookie)).status).toBe(404);
    }, 12_000);

    it("keeps registration closed by default and provisions a personal space with the operator command", async () => {
        await accountAuthentication(settings()).checkSchema();
        await listen();
        expect((await call("auth/register", "", credentials("first"))).status).toBe(403);
        expect((await fetch(url + "/api/auth/sign-up/email", { method: "POST", headers: { origin } })).status).toBe(
            404,
        );
        const { cookie, tenant } = await account("First");
        const workspaces = await (await call("tenants/" + tenant + "/workspaces", cookie)).json();
        expect(workspaces).toEqual([{ name: "Default", workspaceId: expect.any(String) }]);
        expect((await call("auth/logout", cookie, {}, "https://other.example")).status).toBe(403);
        expect((await call("auth/logout", cookie, {})).status).toBe(204);
        expect((await call("me", cookie)).status).toBe(401);
        expect((await pool.query("SELECT FROM pma_platform.sessions")).rowCount).toBe(0);
    });
    it("scopes the sidebar, live control targets, mail edits and history changes to the assigned member", async () => {
        await listen();
        const a = await account("owner"), b = await account("member");
        const { tenantId } = await createOrganization(pool, a.userId, "Work");
        const org = "tenants/" + tenantId + "/";
        expect((await call(org + "members/" + b.userId + "/add", a.cookie, {})).ok).toBe(true);
        const list = org + "sessions";
        const one = letter("first\n  question");
        const second = letter("second question");
        const { messageId } = await (await call(list, b.cookie, one)).json();
        await call(list, b.cookie, second);
        const url = list + "/" + one.sessionId;
        const extra = await (await call(url + "/messages", b.cookie, letter("later"))).json();
        const rows = await (await call(list, b.cookie)).json();
        expect(rows.map((s: {title:string})=>s.title)).toEqual(["first question", "second question"]);
        expect(rows[0].lastActiveAt).toBeTruthy();
        expect(await (await call(list, a.cookie)).json()).toEqual([]);
        const live = await stream(url + "/events?live=1", b.cookie);
        const target = rows[0].turnId;
        expect((await live.next())?.data.control).toEqual({action:"stop",target});
        expect((await live.next())?.data.pending).toMatchObject([{messageId,editable:true},{messageId:extra.messageId}]);
        await live.close();
        const mode = { action: "mode", messageId, mode:"steer" };
        expect((await call(url + "/mail", a.cookie, mode)).status).toBe(404);
        expect((await call(url + "/mail", b.cookie, mode)).ok).toBe(true);
        expect((await call(url + "/mail", b.cookie, { ...mode, mode:"input" })).status).toBe(400);
        expect((await call(url + "/stop", b.cookie, {turnId:target})).ok).toBe(true);
        const query = {action:"returned", ids:[messageId,extra.messageId]};
        expect((await call(url + "/mail", a.cookie, query)).status).toBe(404);
        expect(await (await call(url + "/mail", b.cookie, query)).json()).toEqual({returned:[one.content,"later"]});
        await call(url + "/messages", b.cookie, letter("start again"));
        await call(url + "/stop", b.cookie, {turnId:target});
        expect((await new PlatformTurns(pool).active(one.sessionId))?.stopRequested).toBeFalsy();
        const fork = {sessionId:randomUUID(),position:10};
        const prune = {requestKey:randomUUID(),revision:"1/1",position:10};
        expect((await call(url + "/fork", a.cookie, fork)).status).toBe(404);
        expect((await call(url + "/prune", a.cookie, prune)).status).toBe(404);
        expect((await call(url + "/fork", b.cookie, fork)).status).toBe(409);
        expect((await call(url + "/prune", b.cookie, prune)).status).toBe(409);
        expect((await pool.query("SELECT FROM pma_platform.history_edits")).rowCount).toBe(0);
        expect((await pool.query("SELECT FROM pma_platform.sessions")).rowCount).toBe(2);
    }, 15000);

    it("authorizes agent settings, validates first delivery and keeps metadata out of history", async () => {
        await listen(false, openaiDefaults("gpt-6-luna", "gpt-6.3-astra"));
        const a = await account("planner"), b = await account("writer");
        const { tenantId } = await createOrganization(pool, a.userId, "Project");
        const org = "tenants/" + tenantId + "/";
        await call(org + "members/" + b.userId + "/add", a.cookie, {});
        const list = org + "sessions";
        const msg = letter("check");
        const path = list + "/" + msg.sessionId;
        const agent = path + "/agent";
        for (const invalid of [{ modelId:"unlisted" }, { modelId:"gpt-6.3-astra", thinkingLevel:"off" },
            { tools:["bash"] }, { provider:"openai" }, { instructions:1 }, { instructions:"bad\0input" }, {}]) {
            expect((await call(list, b.cookie, { ...msg, agent: invalid })).status).toBe(400);
        }
        expect((await pool.query("SELECT FROM pma_platform.sessions")).rowCount).toBe(0);
        const original = { modelId:"gpt-6-luna", thinkingLevel:"off", instructions:"PRIVATE INSTRUCTIONS" };
        expect((await call(list, b.cookie, { ...msg, agent: original })).ok).toBe(true);
        expect((await call(agent, a.cookie)).status).toBe(404);
        expect((await call(agent, a.cookie, { instructions:"change" })).status).toBe(404);
        expect(await (await call(agent, b.cookie)).json()).toEqual(original);
        expect(await (await call(list, b.cookie)).text()).not.toContain(original.instructions);
        const viewer = await stream(path + "/events?live=1", b.cookie);
        try {
            const current = await viewer.next();
            expect(current?.data.agent).toEqual({ modelId:"gpt-6-luna", thinkingLevel:"off" });
            expect(JSON.stringify(current)).not.toContain(original.instructions);
            expect((await viewer.next())?.event).toBe("session.snapshot");
            expect((await call(agent, b.cookie, { modelId:"not-allowed" })).status).toBe(400);
            const switched = await (await call(agent, b.cookie, { modelId:"gpt-6.3-astra" })).json();
            expect(switched).toEqual({ ...original, modelId:"gpt-6.3-astra", thinkingLevel:"low" });
            const one = await viewer.next();
            const event = one?.event === "session.state" ? one : await viewer.next();
            expect(event?.data.agent).toEqual({ modelId:"gpt-6.3-astra", thinkingLevel:"low" });
            expect((await call(agent, b.cookie, { thinkingLevel:"off" })).status).toBe(400);
            expect((await call(agent, b.cookie, { instructions:"" })).ok).toBe(true);
            await call(list, b.cookie, { ...msg, agent:original });
            expect(await (await call(agent, b.cookie)).json()).toEqual({ ...switched, instructions:"" });
            expect((await pool.query("SELECT FROM pma_platform.turns")).rowCount).toBe(1);
            expect((await pool.query("SELECT FROM pi_durable.entries")).rowCount).toBe(0);
            expect((await pool.query("SELECT FROM pi_durable.documents")).rowCount).toBe(0);
        } finally { await viewer.close(); }
    }, 12000);

    it("announces the chosen directory to other tabs and rejects stale new mail without losing receipts", async () => {
        await listen();
        const user=await account("directories");
        const prefix="tenants/"+user.tenant+"/";
        const [home]=await (await call(prefix+"workspaces",user.cookie)).json();
        const choice={workspaceId: home.workspaceId, cwd:"/workspace"};
        const next=await (await call(prefix+"workspaces",user.cookie,{name:"Next"})).json();
        const first=letter("first");
        await call(prefix+"sessions",user.cookie,first);
        const path=prefix+"sessions/"+first.sessionId+"/";
        const original={...letter("second"),...choice};
        const receipt=await (await call(path+"messages",user.cookie,original)).json();
        const turn=await new PlatformTurns(pool).active(first.sessionId);
        await call(path+"stop",user.cookie,{turnId:turn!.id});
        const view=await stream(path+"events?live=1",user.cookie);
        async function selection() {
            let frame;
            while ((frame=await view.next())) if(frame.event==="session.state") return frame.data.workspace;
            throw Error("Session stream closed");
        }
        try {
            expect(await selection()).toEqual({...choice,name:"Default"});
            const target={workspaceId:next.workspaceId,cwd:"/workspace/new"};
            expect((await call(path+"workspace",user.cookie,target)).ok).toBe(true);
            expect(await selection()).toEqual({...target,name:"Next"});
            expect((await call(path+"messages",user.cookie,{...letter("wrong"),...choice})).status).toBe(409);
            expect((await call(path+"messages",user.cookie,{...letter("wrong"),...target,cwd:"/workspace"})).status).toBe(409);
            expect(await (await call(path+"messages",user.cookie,original)).json()).toEqual(receipt);
            expect(await new PlatformTurns(pool).active(first.sessionId)).toBeUndefined();
            expect((await call(prefix+"workspaces/"+next.workspaceId+"/delete",user.cookie,{})).ok).toBe(true);
            expect(await selection()).toEqual({...target,name:null});
            expect((await call(path+"workspace",user.cookie,choice)).ok).toBe(true);
            expect(await selection()).toEqual({...choice,name:"Default"});
            expect((await call(prefix+"workspaces/"+home.workspaceId+"/delete",user.cookie,{})).status).toBe(404);
        } finally { await view.close(); }
    },12000);

    it("uses one atomic sign-up for user, password, membership and workspace", async () => {
        await listen(true);
        const details = credentials("test_user");
        await pool.query(`CREATE FUNCTION fail_credentials() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'Reject credential insertion'; END $$;
            CREATE TRIGGER fail_credentials BEFORE INSERT ON pma_auth.account FOR EACH ROW EXECUTE FUNCTION fail_credentials()`);
        expect((await call("auth/register", "", details)).ok).toBe(false);
        for (const table of [
            'pma_auth."user"',
            "pma_auth.account",
            "pma_platform.tenant_members",
            "pma_platform.tenants",
            "pma_platform.workspaces",
        ]) {
            expect((await pool.query("SELECT FROM " + table)).rowCount).toBe(0);
        }
        await pool.query("DROP TRIGGER fail_credentials ON pma_auth.account");
        const statuses = await Promise.all([1, 2].map(async () => (await call("auth/register", "", details)).status));
        expect(statuses.filter((x) => x === 201)).toHaveLength(1);
        expect((await pool.query("SELECT FROM pma_platform.workspaces")).rowCount).toBe(1);
        await login(details);
        expect((await call("auth/login", "", credentials("test_user"))).status).toBe(401);
    });
    it("allocates the first Turn exactly once with the authenticated member's Default and stops only their organization work", async () => {
        await listen();
        const a = await account("admin1"),
            b = await account("worker1");
        const { tenantId } = await createOrganization(pool, a.userId, "Acme");
        const org = "tenants/" + tenantId + "/";
        const member = org + "members/" + b.userId + "/";
        const personal = "tenants/" + b.tenant + "/";
        expect((await call(org + "sessions", b.cookie)).status).toBe(404);
        expect((await call(member + "add", a.cookie, {})).status).toBe(200);
        const [w1] = await (await call(org + "workspaces", a.cookie)).json();
        const [w2] = await (await call(org + "workspaces", b.cookie)).json();
        const [w3] = await (await call(personal + "workspaces", b.cookie)).json();
        for (const workspaceId of [w1.workspaceId, w3.workspaceId]) {
            expect((await call(org + "sessions", b.cookie, { ...letter("no"), workspaceId })).status).toBe(404);
        }
        expect((await pool.query("SELECT FROM pma_platform.session_fencing")).rowCount).toBe(0);
        const msg = letter("one");
        const endpoint = org + "sessions/" + msg.sessionId + "/";
        const posted = await Promise.all(
            [1, 2].map(() => call(org + "sessions", b.cookie, { ...msg, senderId: a.userId })),
        );
        expect(posted.map((r) => r.status)).toEqual([200, 200]);
        expect(await posted[0].json()).toEqual(await posted[1].json());
        expect((await pool.query("SELECT sender_id FROM pma_platform.user_or_agent_messages")).rows).toEqual([
            { sender_id: b.userId },
        ]);
        expect(
            (await pool.query("SELECT workspace_snapshot->>'workspaceId' AS w FROM pma_platform.turns")).rows,
        ).toEqual([{ w: w2.workspaceId }]);
        expect(await (await call(org + "sessions", a.cookie)).json()).toEqual([]);
        expect((await call(endpoint + "messages", a.cookie, letter("hidden"))).status).toBe(404);
        expect((await call(endpoint + "workspace", b.cookie, { workspaceId: w1.workspaceId })).status).toBe(404);
        expect((await call(endpoint + "workspace", b.cookie, { cwd: "/workspace/../etc" })).status).toBe(400);
        expect((await call(endpoint + "workspace", b.cookie, { cwd: "/workspace/new" })).status).toBe(409);
        expect((await call(member + "disable", b.cookie, {})).status).toBe(403);
        const own = letter("own");
        expect((await call(personal + "sessions", b.cookie, own)).status).toBe(200);
        expect((await call(member + "disable", a.cookie, {})).status).toBe(200);
        const turns = new PlatformTurns(pool);
        expect(await turns.active(msg.sessionId)).toBeUndefined();
        expect((await turns.active(own.sessionId))?.state).toBe("queued");
        expect((await call(endpoint + "messages", b.cookie, letter("disabled"))).status).toBe(404);
        expect((await call(member + "enable", a.cookie, {})).status).toBe(200);
        await new PlatformMailbox(pool).accept(
            { sessionId: msg.sessionId },
            { source: "schedule", senderId: "daily", requestKey: "date", content: "later", mode: "steer" },
        );
        expect(await turns.active(msg.sessionId)).toBeUndefined();
        expect((await call(endpoint + "messages", b.cookie, letter("new"))).status).toBe(200);
        const [active] = await new SessionLeases(pool, 30000).claimBatch(1, [], msg.sessionId);
        expect(active.sessionId).toBe(msg.sessionId);
        await call(member + "disable", a.cookie, {});
        expect((await turns.active(msg.sessionId))?.stopRequested).toBe(true);
        expect((await new SessionLeases(pool, 30000).renewWorker(active, false))?.stop).toBe(true);
        const command = { name: "echo", arguments: { text: "late" } };
        const executor = new ToolExecutor(pool, async () => {
            throw new Error("Disabled work must not dispatch");
        });
        const address = {
            sessionId: msg.sessionId,
            id: randomUUID(),
            taskId: 42 as TaskId,
            epoch: active.epoch,
            deadline: Date.now() + 30000,
            commandHash: commandHash(command),
        };
        expect(await executor.submit({ address, command, epoch: active.epoch, leaseId: active.leaseId })).toBe(
            "stopped",
        );
        await expect(
            new PlatformMailbox(pool).accept(
                { sessionId: msg.sessionId },
                { source: "schedule", senderId: "daily", requestKey: "tomorrow", content: "late", mode: "steer" },
            ),
        ).rejects.toMatchObject({ code: "PMA07" });
    });

    it("upgrades shared workspace snapshots without changing each Turn's directory or authorization", async () => {
        await listen();
        const { cookie, tenant } = await account("workspace_owner");
        const prefix = "tenants/" + tenant + "/";
        const [shared] = await (await call(prefix + "workspaces", cookie)).json();
        const jobs = ["api", "ui", "docs"].map((folder) => ({ ...letter(folder), cwd: "/workspace/" + folder }));
        for (const job of jobs) expect((await call(prefix + "sessions", cookie, job)).status).toBe(200);
        await pool.query(`
            UPDATE pma_platform.user_or_agent_messages SET state='handed_off';
            UPDATE pma_platform.turns SET state='sleeping',wake_at=now()+interval '1 hour'
                WHERE workspace_snapshot->>'cwd'='/workspace/ui';
            UPDATE pma_platform.turns SET state='completed',finished_at=now()
                WHERE workspace_snapshot->>'cwd'='/workspace/docs'
        `);
        const readTurns = async () => (await pool.query(`
            SELECT session_id,id,state,workspace_snapshot,wake_at,finished_at
            FROM pma_platform.turns ORDER BY session_id
        `)).rows;
        const before = await readTurns();
        expect(before.map(t => t.state).sort()).toEqual(["completed", "queued", "sleeping"]);
        await pool.query(`
            ALTER TABLE pma_platform.sessions DROP CONSTRAINT assigned_workspace_required, ADD COLUMN sandbox_type text;
            UPDATE pma_platform.sessions SET sandbox_type=CASE WHEN cwd='/workspace/ui' THEN 'boxlite' ELSE 'cube' END;
            ALTER TABLE pma_platform.sessions ADD CHECK
                (tenant_id IS NULL OR (workspace_id IS NOT NULL AND cwd IS NOT NULL AND sandbox_type IS NOT NULL));
            UPDATE pma_platform.turns t SET workspace_snapshot=t.workspace_snapshot||jsonb_build_object('sandboxType',s.sandbox_type)
                FROM pma_platform.sessions s WHERE s.session_id=t.session_id;
            UPDATE pma_platform.session_fencing SET epoch_reserved=true
        `);
        await expect(migratePostgres(pool)).rejects.toThrow("Drain writers");
        expect((await readTurns()).every(t => t.workspace_snapshot.sandboxType)).toBe(true);
        await pool.query("UPDATE pma_platform.session_fencing SET epoch_reserved=false");
        await migratePostgres(pool);
        await migratePostgres(pool);
        expect(await readTurns()).toEqual(before);
        expect((await pool.query(`SELECT FROM information_schema.columns WHERE table_schema='pma_platform'
            AND table_name='sessions' AND column_name='sandbox_type'`)).rowCount).toBe(0);
        const lease = (await new SessionLeases(pool, 30000).claimNext())!;
        const workspace = { workspaceId: shared.workspaceId, cwd: jobs[0].cwd };
        expect(lease.turn.workspace).toEqual(workspace);
        const command = { name: "echo", arguments: { text: "test" } };
        const dispatch: unknown[] = [];
        const executor = new ToolExecutor(pool, async job => { dispatch.push(job.workspace); });
        const address = { sessionId: lease.sessionId, id: randomUUID(), taskId: 42 as TaskId, epoch: lease.epoch,
            deadline: Date.now()+30000, commandHash: commandHash(command) };
        const request = { address, command, epoch: lease.epoch, leaseId: lease.leaseId };
        expect(await executor.submit(request)).toBe("accepted");
        expect(await executor.submit(request)).toBe("duplicate");
        expect(dispatch).toEqual([workspace]);
    });

    it("runs the initial message and keeps delegated agents and forks with their assigned member", async () => {
        await listen();
        const a = await account("one"),
            b = await account("two");
        const prefix = "tenants/" + a.tenant + "/";
        const [own] = await (await call(prefix + "workspaces", a.cookie)).json();
        const [other] = await (await call("tenants/" + b.tenant + "/workspaces", b.cookie)).json();
        const source = { ...letter("review"), agent: { instructions: "Family preference" } };
        const errors: unknown[] = [];
        const scheduler = await startWakeScheduler({ databaseUrl, secret });
        const models = createModels();
        const faux = fauxProvider({ api: "pma-test-model", provider: "pma-test", tokensPerSecond: 1_000_000 });
        models.setProvider(faux.provider);
        faux.setResponses([
            message(tool("subagent", { name: "helper", context: "branch", task: "review" }), { stopReason: "toolUse" }),
            message("done"),
            message("done"),
        ]);
        const worker = startSessionWorker({
            pool,
            models,
            agent: defaults.agent,
            secret,
            maxSessions: 2,
            leaseMs: 30000,
            schedulerUrl: `ws://127.0.0.1:${scheduler.port}/worker`,
            onError: (e) => errors.push(e),
        });
        try {
            const spoofedId = randomUUID();
            const response = await call(prefix + "sessions", a.cookie, { ...source, senderId: b.userId, messageId: spoofedId });
            expect(response.status).toBe(200);
            const accepted = await response.json();
            expect(accepted).toEqual({ sessionId: source.sessionId, messageId: expect.any(String) });
            expect(accepted.messageId).not.toBe(spoofedId);
            expect(await (await call(prefix + "sessions", a.cookie, source)).json()).toEqual(accepted);
            await expect
                .poll(
                    async () => (await pool.query("SELECT FROM pma_platform.turns WHERE state='completed'")).rowCount,
                    { timeout: 5000 },
                )
                .toBe(2);
            const { rows: inputs } = await pool.query(`
                SELECT record::json->'data' AS mail FROM pi_durable.entries
                WHERE session_id=$1 AND record::json->>'kind'='pma.mail'
            `, [source.sessionId]);
            expect(inputs).toEqual([{ mail: { source: "user", senderId: a.userId, messageId: accepted.messageId } }]);
            const [child] = await listAgents(pool, source.sessionId);
            expect(child.parentSessionId).toBe(source.sessionId);
            const childPath = prefix + "sessions/" + child.sessionId + "/agent";
            const parentPath = prefix + "sessions/" + source.sessionId + "/agent";
            expect((await (await call(childPath, a.cookie)).json()).instructions).toBe("Family preference");
            await call(parentPath, a.cookie, { instructions:"Parent only" });
            expect((await (await call(childPath, a.cookie)).json()).instructions).toBe("Family preference");
            await call(childPath, a.cookie, { instructions:"" });
            expect((await (await call(childPath, a.cookie)).json()).instructions).toBe("");
            expect((await new PlatformTurns(pool).settings({sessionId:child.sessionId}))?.instructions).toContain("You are a subagent");
            expect((await (await call(parentPath, a.cookie)).json()).instructions).toBe("Parent only");
            const answer = Number(
                (
                    await pool.query("SELECT max(id) AS last FROM pi_durable.entries WHERE session_id=$1", [
                        source.sessionId,
                    ])
                ).rows[0].last,
            );
            const fork = randomUUID();
            await forkSession(
                pool,
                source.sessionId,
                answer as import("@earendil-works/pi-durable").EntryId,
                fork,
                defaults.agent,
            );
            const schedulePath = (id: string) => prefix + "sessions/" + id + "/schedules";
            const scheduled = {
                action: "create",
                name: "日报",
                mode: "steer",
                message: "汇报进展",
                cron: "0 12 * * *",
                timezone: "Asia/Shanghai",
            };
            expect((await call(schedulePath(source.sessionId), b.cookie, scheduled)).status).toBe(404);
            expect(
                (
                    await call(schedulePath(source.sessionId), a.cookie, {
                        ...scheduled,
                        target: child.sessionId,
                    })
                ).status,
            ).toBe(400);
            const made = await (await call(schedulePath(source.sessionId), a.cookie, scheduled)).json();
            expect(made.schedule).toMatchObject({ name: "日报", mode: "steer", paused: false });
            expect((await call(schedulePath(source.sessionId), a.cookie, scheduled)).status).toBe(409);
            expect((await call(schedulePath(source.sessionId), b.cookie)).status).toBe(404);
            for (const id of [fork, child.sessionId]) {
                expect((await (await call(schedulePath(id), a.cookie)).json()).schedules).toEqual([]);
                expect(
                    (await call(schedulePath(id), a.cookie, { action: "pause", id: made.schedule.id })).status,
                ).toBe(404);
            }
            const loadFamily = (id: string, cookie = a.cookie) =>
                call(prefix + "sessions/" + id + "/family", cookie);
            expect((await loadFamily(child.sessionId, b.cookie)).status).toBe(404);
            expect((await loadFamily(randomUUID())).status).toBe(404);
            const branch = await (await loadFamily(child.sessionId)).json();
            expect(branch).toHaveLength(2);
            expect(branch[0]).toMatchObject({ sessionId: source.sessionId, rootSessionId: source.sessionId });
            expect(branch[1]).toMatchObject({
                sessionId: child.sessionId,
                rootSessionId: source.sessionId,
                agentName: "helper",
            });
            expect(await (await loadFamily(source.sessionId)).json()).toEqual(branch);
            expect(await (await loadFamily(fork)).json()).toMatchObject([
                { sessionId: fork, rootSessionId: fork },
            ]);
            const transcript = async (id: string) =>
                (await (await call(prefix + "sessions/" + id + "/messages", a.cookie)).json()).entries;
            const creation = async (id: string) =>
                (await transcript(id)).find((e: { type: string }) => e.type === "toolResult");
            expect(await creation(source.sessionId)).toMatchObject({ agentSessionId: child.sessionId });
            expect(await creation(fork)).not.toHaveProperty("agentSessionId");
            expect(
                (await transcript(child.sessionId)).find((e: { source: string }) => e.source === "agent"),
            ).toMatchObject({ senderSessionId: source.sessionId, senderName: "main" });
            const rows = await (await call(prefix + "sessions", a.cookie)).json();
            expect(rows.map((s: { workspaceId: string }) => s.workspaceId)).toEqual(Array(3).fill(own.workspaceId));
            await expect(
                forkSession(
                    pool,
                    source.sessionId,
                    answer as import("@earendil-works/pi-durable").EntryId,
                    randomUUID(),
                    {
                        ...defaults.agent,
                        workspace: { workspaceId: other.workspaceId, cwd: "/workspace" },
                    },
                ),
            ).rejects.toMatchObject({ code: "PMA07" });
            expect(errors).toEqual([]);
        } finally {
            await worker.stop(1500);
            await scheduler.close();
        }
    });
    it("grants each warm claim separately and runs repeated generations without a per-request PG check", async () => {
        await listen();
        const user = await account("local_grant"), input = letter("first");
        const prefix = "tenants/" + user.tenant + "/sessions";
        const topic = randomUUID(), scheduler = await startWakeScheduler({ databaseUrl, secret, kafkaTopic: topic, pollMs: 40 });
        const projection = new PartitionProjection(pool, topic, 0, 0n);
        let offset = 0n;
        const errors: unknown[] = [], requests: string[][] = [];
        const baseModels = createModels();
        const faux = fauxProvider({ api: "pma-test-model", provider: "pma-test", tokensPerSecond: 1_000_000 });
        baseModels.setProvider(faux.provider);
        const proxy = "https://model.test/v1", endpoint = proxy + "/responses";
        const send = globalThis.fetch;
        const transport = vi.spyOn(globalThis, "fetch").mockImplementation(async (uri, options) => {
            if (uri !== endpoint) return send(uri, options);
            requests.push(new Headers(options?.headers).get("x-pma-request")!.split(" "));
            return new Response();
        });
        const sends: (typeof fetch)[] = [];
        const models = new Proxy(baseModels, {
            get(target, key) {
                const fn = Reflect.get(target, key, target);
                if (key !== "streamSimple") return typeof fn === "function" ? fn.bind(target) : fn;
                return (...args: unknown[]) => {
                    const send = (args[2] as { fetch: typeof fetch }).fetch;
                    sends.push(send);
                    if (sends.length === 1) {
                        // A suspended event loop has crossed the deadline before its timer can run.
                        const clock = vi.spyOn(performance, "now").mockReturnValue(performance.now() + 31_000);
                        try { expect(() => send(endpoint)).toThrow("grant ended"); }
                        finally { clock.mockRestore(); }
                    }
                    if (sends.length === 3) expect(() => sends[0](endpoint)).toThrow("grant ended");
                    void send(endpoint);
                    return Reflect.apply(fn, target, args);
                };
            },
        });
        faux.setResponses([message(tool("echo", {}), { stopReason: "toolUse" }), message("answer"), message("warm")]);
        const query = vi.spyOn(pool, "query");
        const worker = startSessionWorker({
            pool, models, secret, agent: defaults.agent, maxSessions: 1, leaseMs: 30000, usageProxy: proxy,
            schedulerUrl: `ws://127.0.0.1:${scheduler.port}/worker`, onError: e => errors.push(e),
            extensions: [defineExtension({ name: "test-echo", tools: [defineTool({
                name: "echo", description: "echo", parameters: { type: "object", properties: {} }, replay: "safe",
                async execute() { return { output: [{ type: "text", text: "ok" }] }; },
            })] })],
            kafka: {
                topic, async disconnect() {},
                async publish(record) {
                    const i = offset++;
                    await projection.apply([{ offset: i, record }]);
                    return { partition: 0, offset: i, bytes: 100 };
                },
            },
        });
        try {
            expect((await call(prefix, user.cookie, input)).ok).toBe(true);
            await expect.poll(() => sends.length === 2 && !worker.activeSessions).toBe(true);
            expect(() => sends[0](endpoint)).toThrow("grant ended");
            expect((await call(prefix + "/" + input.sessionId + "/messages", user.cookie, letter("again"))).ok).toBe(true);
            await expect.poll(() => sends.length === 3 && !worker.activeSessions).toBe(true);
            expect(worker.stats.warmHarnessHits).toBe(1);
            expect(requests.map(x => x.slice(1))).toEqual(Array(3).fill([input.sessionId, user.tenant, user.userId, "generation"]));
            expect(query.mock.calls.filter(([sql]) => /pma_platform\.available\(/.test(String(sql)))).toHaveLength(0);
            expect(errors).toEqual([]);
        } finally {
            await worker.stop(1500);
            await scheduler.close();
            query.mockRestore();
            transport.mockRestore();
        }
    }, 12000);

    it("stops work on workspace deletion and rechecks unavailable work at claim and renewal", async () => {
        await listen();
        const user = await account("revoke_grants"), prefix = "tenants/" + user.tenant + "/";
        const leases = new SessionLeases(pool, 30000), turns = new PlatformTurns(pool);
        for (const path of ["api", "claim", "renew"]) {
            const { workspaceId } = await (await call(prefix + "workspaces", user.cookie, { name: path })).json();
            const mail = { ...letter(path), workspaceId };
            expect((await call(prefix + "sessions", user.cookie, mail)).ok).toBe(true);
            const first = path === "claim" ? undefined : await leases.claimNext();
            if (first) {
                expect(first.managed).toEqual({ tenant_id: user.tenant, assigned_user_id: user.userId });
                expect((await leases.renewWorker(first, false))?.stop).toBe(false);
            }
            if (path === "api") {
                expect((await call(prefix + "workspaces/" + workspaceId + "/delete", user.cookie, {})).ok).toBe(true);
                expect((await turns.active(mail.sessionId))?.stopRequested).toBe(true);
            } else {
                // A recovery owner or missed hint still observes the persistent access change.
                await pool.query("UPDATE pma_platform.workspaces SET deleted_at=now() WHERE workspace_id=$1", [workspaceId]);
            }
            const claimed = first ?? (await leases.claimNext())!;
            if (!first) expect(claimed.turn.stopRequested).toBe(true);
            expect((await leases.renewWorker(claimed, false))?.stop).toBe(true);
            expect(await turns.finishEmpty(claimed, claimed.turn.id)).toBe(true);
            expect(await leases.renewWorker(claimed, false)).toBeUndefined();
        }
    });

    it("refuses generation and compaction at the model port before reaching the provider", async () => {
        const models = createModels();
        const faux = fauxProvider();
        models.setProvider(faux.provider);
        const gated = withCompleteToolCalls(models, true, () => undefined);
        const ctx = { messages: [] };
        const stream = gated.streamSimple(faux.getModel(), ctx);
        expect((await stream.result()).stopReason).toBe("aborted");
        expect((await gated.completeSimple(faux.getModel(), ctx)).stopReason).toBe("aborted");
        expect(faux.state.callCount).toBe(0);
    });
});
