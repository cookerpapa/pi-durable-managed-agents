import { randomUUID as uuid } from "node:crypto";
import { once } from "node:events";
import type { AddressInfo } from "node:net";
import { setTimeout as delay } from "node:timers/promises";
import { Pool } from "pg";
import { WebSocket } from "ws";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { createModels } from "@earendil-works/pi-ai/models";
import { fauxProvider, fauxAssistantMessage as answer } from "@earendil-works/pi-ai/providers/faux";
import { type EntryId, type EntryRecord, type Seq, ROOT_CONVERSATION_ID } from "@earendil-works/pi-durable";
import { createAccountServer } from "../src/account-api.ts";
import { provisionUser } from "../src/authentication.ts";
import {
    migratePostgres,
    startSessionWorker,
    startWakeScheduler,
    SessionLeases,
    forkSession,
    changeHistory,
    historyVersion,
} from "../src/index.ts";
import { PartitionProjection, type ProjectionRecord } from "../src/postgres-projector.ts";
import { displayEntry, type TranscriptEntry } from "../src/transcript.ts";
import { WorkerPreviews } from "../src/worker-preview.ts";
import type { KafkaWriter } from "../src/kafka-writer.ts";
import { draftChange } from "../src/kafka-drafts.ts";

const origin = "https://chat.example",
    base = process.env.PMA_TEST_DATABASE_URL;
const model = { provider: "live-test", modelId: "faux-1" };
const post = (text: string) => ({ sessionId: uuid(), requestKey: uuid(), content: text, mode: "followUp" });

function capture(response: Response) {
    expect(response.status).toBe(200);
    const reader = response.body!.pipeThrough(new TextDecoderStream()).getReader();
    const events: { event: string; data: any }[] = [];
    const closed = (async () => {
        let buffer = "";
        for (;;) {
            const next = await reader.read();
            if (next.done) return;
            buffer += next.value;
            let i;
            while ((i = buffer.indexOf("\n\n")) >= 0) {
                const frame = buffer.slice(0, i);
                buffer = buffer.slice(i + 2);
                if (frame.startsWith(":")) continue;
                const [event, data] = frame.split("\n");
                events.push({ event: event.slice(7), data: JSON.parse(data.slice(6)) });
            }
        }
    })();
    return {
        events,
        closed,
        close: () => reader.cancel(),
        snapshots: () => events.filter((e) => e.event === "session.snapshot").map((e) => e.data),
    };
}

it("keeps private model and tool metadata out of both views", () => {
    const item = (kind: string, message: unknown) =>
        displayEntry({ id: 1 as EntryId, conversationId: ROOT_CONVERSATION_ID, kind, model: [message] } as EntryRecord);
    expect(item("pi.system", { role: "system", content: "SECRET" })).toBeUndefined();
    expect(
        item("pi.assistant", {
            role: "assistant",
            stopReason: "toolUse",
            apiKey: "SECRET",
            content: [
                { type: "thinking", thinking: "SECRET" },
                { type: "text", text: "plan", textSignature: "SECRET" },
                { type: "toolCall", name: "echo", id: "c", arguments: { text: "ok" }, thoughtSignature: "SECRET" },
            ],
        }),
    ).toEqual({
        position: 1,
        type: "assistant",
        outcome: "tools",
        parts: [
            { type: "text", text: "plan" },
            { type: "toolCall", callId: "c", name: "echo", arguments: { text: "ok" } },
        ],
    });
    expect(
        item("pi.tool-result", {
            role: "toolResult",
            toolName: "echo",
            toolCallId: "c",
            details: { secret: "SECRET" },
            content: [{ type: "text", text: "ok" }],
            isError: false,
        }),
    ).toEqual({ position: 1, type: "toolResult", name: "echo", callId: "c", text: "ok", failed: false });
    expect(item("pi.compaction", { role: "user", content: "SECRET" })).toEqual({ position: 1, type: "compaction" });
});

describe.skipIf(!base)("live transcript", () => {
    let db: string, admin: Pool, pool: Pool, scheduler: Awaited<ReturnType<typeof startWakeScheduler>>;
    let api: ReturnType<typeof createAccountServer>, cookie: string, url: string, path: string;
    let secret: string, liveSecret: string, schedulerUrl: string, topic: string;
    const call = (route: string, body?: object, auth = cookie) =>
        fetch(url + route, {
            method: body ? "POST" : "GET",
            headers: { origin, cookie: auth, "Content-Type": "application/json" },
            body: body && JSON.stringify(body),
        });
    beforeEach(async () => {
        const location = new URL(base!);
        db = "live_" + uuid().replaceAll("-", "");
        admin = new Pool({ connectionString: base });
        await admin.query("CREATE DATABASE " + db);
        location.pathname = "/" + db;
        const databaseUrl = location.href;
        pool = new Pool({ connectionString: databaseUrl });
        await migratePostgres(pool);
        secret = uuid();
        liveSecret = uuid();
        topic = uuid();
        scheduler = await startWakeScheduler({ databaseUrl, secret, kafkaTopic: topic, liveSecret });
        schedulerUrl = "ws://127.0.0.1:" + scheduler.port + "/worker";
        const settings = { pool, secret: uuid(), origin, defaults: { agent: { model } } };
        const user = { username: "alice", password: uuid() };
        await provisionUser(settings, user);
        api = createAccountServer({ ...settings, live: { schedulerUrl, secret: liveSecret } });
        api.server.listen(0, "127.0.0.1");
        await once(api.server, "listening");
        url = "http://127.0.0.1:" + (api.server.address() as AddressInfo).port + "/v1/";
        cookie = (await call("auth/login", user, "")).headers.get("set-cookie")!.split(";")[0];
        path = "tenants/" + (await (await call("me")).json()).spaces[0].tenantId + "/sessions";
    });
    afterEach(async () => {
        await api.close();
        await scheduler.close();
        await pool.end();
        await admin.query("DROP DATABASE " + db);
        await admin.end();
    });

    it("coalesces family hints, isolates other roots and keeps ordinary state streams unchanged", async () => {
        const a = (await (await call(path, post("one"))).json()).sessionId;
        const b = (await (await call(path, post("two"))).json()).sessionId;
        const first = capture(await call(path + "/" + a + "/events?live=1"));
        const ordinary = capture(await call(path + "/" + a + "/events"));
        const other = capture(await call(path + "/" + b + "/events?live=1"));
        const hints = (viewer: ReturnType<typeof capture>) =>
            viewer.events.filter((e) => e.event === "family.changed");
        try {
            await expect.poll(() => first.snapshots().length).toBeGreaterThan(0);
            await pool.query("SELECT pma_platform.notify_member($1) FROM generate_series(1, 5)", [a]);
            await expect.poll(() => hints(first)).toEqual([{ event: "family.changed", data: {} }]);
            expect(hints(ordinary)).toEqual([]);
            expect(hints(other)).toEqual([]);
        } finally {
            await Promise.all([first.close(), ordinary.close(), other.close()]);
        }
    });

    it("streams only acknowledged drafts, restores a late viewer and replaces the tail after projection", async () => {
        const { sessionId, messageId } = await (await call(path, post("check"))).json();
        const s = path + "/" + sessionId,
            watch = s + "/events?live=1";
        const a = capture(await call(watch));
        await expect.poll(() => a.snapshots().at(-1)?.pending[0]?.messageId).toBe(messageId);
        const log: ProjectionRecord[] = [];
        let release!: () => void,
            held = false;
        const gate = new Promise<void>((r) => {
            release = r;
        });
        const kafka: KafkaWriter = {
            topic,
            async disconnect() {},
            async *readSession() {
                throw Error("no replay");
            },
            async publish(record) {
                const draft = record.kind === "commit" && draftChange(record.writes);
                if (draft && !held) {
                    held = true;
                    await gate;
                }
                const offset = BigInt(log.length);
                log.push({ record, offset });
                return { partition: 0, offset };
            },
        };
        const models = createModels(),
            faux = fauxProvider({
                provider: model.provider,
                api: "live-api",
                tokensPerSecond: 22,
                tokenSize: { min: 3, max: 3 },
            });
        models.setProvider(faux.provider);
        const full = "This is a long enough answer to stream in multiple pieces. The final word is DONE.";
        faux.setResponses([answer(full)]);
        const worker = startSessionWorker({
            pool,
            secret,
            schedulerUrl,
            live: { secret: liveSecret },
            kafka,
            maxSessions: 1,
            leaseMs: 30000,
            models,
            agent: { model },
        });
        try {
            await expect.poll(() => held).toBe(true);
            await delay(80);
            expect(a.events.some((e) => e.data.draft?.text || typeof e.data.draft === "string")).toBe(false);
            release();
            await expect.poll(() => a.events.some((e) => e.data.draft?.text)).toBe(true);
            const b = capture(await call(watch));
            await expect.poll(() => b.snapshots().length).toBeGreaterThan(0);
            expect(b.snapshots()[0].draft).toBeTruthy();
            expect(full.startsWith(b.snapshots()[0].draft)).toBe(true);
            await expect
                .poll(() => a.events.some((e) => e.data.entries?.some((r: TranscriptEntry) => r.type === "assistant")))
                .toBe(true);
            const final = a.events.find(
                (e) =>
                    e.event === "session.update" &&
                    e.data.entries?.some((r: TranscriptEntry) => r.type === "assistant"),
            )!;
            expect(final.data.draft).toEqual({ op: "clear" });
            expect(final.data.entries[0].parts[0].text).toBe(full);
            await b.close();
            const late = capture(await call(watch));
            await expect.poll(() => late.snapshots().length).toBeGreaterThan(0);
            expect(late.snapshots()[0]).toMatchObject({
                entries: [],
                pending: [],
                draft: null,
                preview: [
                    { type: "input", messageId },
                    { type: "assistant", parts: [{ text: full }] },
                ],
            });
            expect(JSON.stringify(a.events)).not.toMatch(/leaseId|turnId|mail.read|pi\.live|pi\.system|live-test/);
            expect((await (await call(s + "/messages")).json()).entries).toEqual([]);
            await new PartitionProjection(pool, topic, 0, 0n).apply(log);
            await expect.poll(() => late.snapshots().at(-1)?.entries.length).toBe(2);
            expect(late.snapshots().at(-1).preview).toEqual([]);
            expect(late.events.filter((e) => e.event === "mail.read")).toMatchObject([{ data: { messageId } }]);
            expect((await (await call(s + "/messages")).json()).entries).toEqual(late.snapshots().at(-1).entries);
            await late.close();
        } finally {
            release();
            await a.close();
            await worker.stop(1000);
        }
    }, 15000);

    it("keeps the aborted answer in the preview until the stop commit is projected", async () => {
        const { sessionId } = await (await call(path, post("slow"))).json();
        const route = path + "/" + sessionId;
        const viewer = capture(await call(route + "/events?live=1"));
        const log: ProjectionRecord[] = [];
        const kafka: KafkaWriter = {
            topic,
            async disconnect() {},
            async *readSession() {
                throw Error("unexpected replay");
            },
            async publish(record) {
                const offset = BigInt(log.length);
                log.push({ record, offset });
                return { partition: 0, offset };
            },
        };
        const models = createModels(),
            faux = fauxProvider({
                provider: model.provider,
                api: "live-api",
                tokensPerSecond: 20,
                tokenSize: { min: 2, max: 2 },
            });
        models.setProvider(faux.provider);
        const full = "unfinished text ".repeat(80);
        faux.setResponses([answer(full)]);
        const worker = startSessionWorker({
            pool,
            secret,
            schedulerUrl,
            live: { secret: liveSecret },
            kafka,
            maxSessions: 1,
            leaseMs: 30000,
            models,
            agent: { model },
        });
        try {
            await expect.poll(() => viewer.events.some((e) => e.data.draft?.text)).toBe(true);
            const projector = new PartitionProjection(pool, topic, 0, 0n);
            const through = log.length;
            await projector.apply(log.slice(0, through));
            const result = await pool.query("SELECT id FROM pma_platform.turns WHERE session_id=$1", [sessionId]);
            expect((await call(route + "/stop", { turnId: result.rows[0].id })).ok).toBe(true);
            const aborted = () => {
                for (const { event, data } of viewer.events) {
                    if (event !== "session.update" && event !== "session.snapshot") continue;
                    const snapshot = event === "session.snapshot";
                    const row = (snapshot ? data.preview : data.entries).find(
                        (r: TranscriptEntry) => r.type === "assistant" && r.outcome === "interrupted",
                    );
                    if (row) return { row, cleared: snapshot ? data.draft === null : data.draft?.op === "clear" };
                }
            };
            await expect.poll(aborted).toMatchObject({ cleared: true });
            const { row } = aborted()!;
            expect(row.parts[0].text.length).toBeGreaterThan(0);
            expect(row.parts[0].text.length).toBeLessThan(full.length);
            expect(full.startsWith(row.parts[0].text)).toBe(true);
            const late = capture(await call(route + "/events?live=1"));
            await expect.poll(() => late.snapshots().at(-1)?.preview).toEqual([row]);
            await projector.apply(log.slice(through));
            await expect.poll(() => late.snapshots().at(-1)?.entries.at(-1)).toEqual(row);
            expect(late.snapshots().at(-1).preview).toEqual([]);
            await late.close();
        } finally {
            await viewer.close();
            await worker.stop(1200);
        }
    }, 12000);

    it("revokes old streams even on a new lease with the same epoch", async () => {
        const { sessionId } = await (await call(path, post("lease"))).json();
        const leases = new SessionLeases(pool, 30000, undefined, topic);
        const first = (await leases.claimNext())!;
        const socket = new WebSocket(schedulerUrl, { headers: { Authorization: "Bearer " + secret } });
        await once(socket, "open");
        const announced = new Map<string, number>();
        const publisher = new WorkerPreviews({ secret: liveSecret }, (lease, port) => {
            announced.set(lease, port);
            if (socket.readyState === WebSocket.OPEN) socket.send("live:" + lease + ":" + port);
        });
        const abort = new AbortController();
        const start = (leaseId: string, text: string) => {
            const { api, provider, model, usage, timestamp } = answer(text);
            return publisher.attach(sessionId, leaseId, abort.signal, () => true, {
                generation: {
                    attempt: 1,
                    message: {
                        role: "assistant",
                        api,
                        provider,
                        model,
                        usage,
                        timestamp,
                        stopReason: "stop",
                        content: [{ type: "text", text }],
                    },
                },
            });
        };
        const old = start(first.leaseId, "first attempt");
        for (let i = 1; i <= 60; i++)
            old.advance({
                seq: i as Seq,
                changes: [
                    {
                        type: "entry",
                        value: {
                            id: (i + 10) as EntryId,
                            conversationId: ROOT_CONVERSATION_ID,
                            kind: "pi.assistant",
                            model: [answer("line " + i)],
                        },
                    },
                ],
            });
        const viewer = capture(await call(path + "/" + sessionId + "/events?live=1"));
        try {
            await expect.poll(() => viewer.snapshots().at(-1)?.draft).toBe("first attempt");
            const late = viewer.snapshots().at(-1);
            expect(late.gap).toBe(true);
            expect(late.preview).toHaveLength(50);
            expect(late.preview[0].position).toBe(21);
            await pool.query("INSERT INTO pi_durable.entries VALUES($1,71,1,NULL,61,$2)", [
                sessionId,
                JSON.stringify({
                    id: 71,
                    conversationId: 1,
                    kind: "pi.assistant",
                    model: [answer("PG already has the answer")],
                }),
            ]);
            await pool.query("UPDATE pi_durable.sessions SET next_seq=62,next_id=72 WHERE session_id=$1", [sessionId]);
            const joined = capture(await call(path + "/" + sessionId + "/events?live=1"));
            await expect
                .poll(() => joined.snapshots().at(-1))
                .toMatchObject({
                    draft: null,
                    preview: [],
                    gap: false,
                    entries: [{ position: 71, type: "assistant" }],
                });
            await joined.close();
            expect((await fetch("http://127.0.0.1:" + announced.get(first.leaseId) + "/live")).status).toBe(404);
            const forbidden = new WebSocket("ws://127.0.0.1:" + announced.get(first.leaseId) + "/live", {
                headers: { Authorization: "Bearer " + secret },
            });
            const failure = await new Promise<string>((resolve) => forbidden.once("error", (e) => resolve(e.message)));
            expect(failure).toContain("401");
            await pool.query(
                "UPDATE pma_platform.turns SET state='queued',lease_id=NULL,lease_until=NULL WHERE session_id=$1",
                [sessionId],
            );
            const next = (await leases.claimNext())!;
            expect(next.epoch).toBe(first.epoch);
            expect(next.leaseId).not.toBe(first.leaseId);
            const current = start(next.leaseId, "new attempt");
            await expect.poll(() => viewer.snapshots().at(-1)?.draft).toBe("new attempt");
            expect(viewer.snapshots().at(-1)).toMatchObject({ preview: [], gap: false });
            const inject = (source: typeof old, text: string) =>
                source.advance({
                    seq: 62 as Seq,
                    changes: [
                        {
                            type: "entry",
                            value: {
                                id: 72 as EntryId,
                                conversationId: ROOT_CONVERSATION_ID,
                                kind: "pi.assistant",
                                model: [answer(text)],
                            },
                        },
                    ],
                });
            inject(old, "STALE");
            inject(current, "FRESH");
            await expect.poll(() => JSON.stringify(viewer.events)).toContain("FRESH");
            expect(JSON.stringify(viewer.events)).not.toContain("STALE");
        } finally {
            abort.abort();
            publisher.close();
            socket.terminate();
            await viewer.close();
        }
    }, 10000);

    it("pages by raw position within inherited history and refreshes a cleared view", async () => {
        const { sessionId } = await (await call(path, post("question"))).json();
        const sid = path + "/" + sessionId;
        const [turn] = (await pool.query("SELECT id FROM pma_platform.turns WHERE session_id=$1", [sessionId])).rows;
        await call(sid + "/stop", { turnId: turn.id });
        const seed = Array.from({ length: 67 }, (_, i) => {
            const id = i + 5;
            if (id === 67 || id === 70) return {
                id, conversationId: 1, kind: "pi.tool-result",
                model: [{ role: "toolResult", toolName: "read", toolCallId: "img"+id, isError:false,
                    content:[{type:"image",mimeType:"image/gif",data:"R0lGODlhAQABAIAAAAAAAP///ywAAAAAAQABAAACAUwAOw=="}] }],
            };
            return {
                id,
                conversationId: 1,
                kind: id === 65 ? "pi.system" : "pi.assistant",
                model: [answer("visible-" + id)],
            };
        });
        await pool.query("INSERT INTO pi_durable.sessions(session_id,next_id,next_seq) VALUES($1,72,2)", [sessionId]);
        await pool.query(
            `INSERT INTO pi_durable.entries(session_id,id,conversation_id,commit_seq,record)
            SELECT $1,(v->>'id')::bigint,1,1,v::text FROM jsonb_array_elements($2) v`,
            [sessionId, JSON.stringify(seed)],
        );
        const child = uuid();
        await forkSession(pool, sessionId, 68 as EntryId, child, { model });
        const childPath = path + "/" + child;
        expect((await call(childPath + "/messages?before=-1")).status).toBe(400);
        expect((await call(childPath + "/messages", undefined, "")).status).toBe(401);
        const page = await (await call(childPath + "/messages")).json();
        expect(page.entries).toHaveLength(49);
        expect(page.before).toBe(19);
        expect(page.entries.at(-1).position).toBe(68);
        expect(page.entries.at(-2)).toMatchObject({position:67,image:true});
        expect(JSON.stringify(page)).not.toContain("R0lGODlh");
        expect((await call(sid+"/images/70")).status).toBe(200);
        expect((await call(childPath+"/images/70")).status).toBe(404);
        expect((await call(childPath+"/images/67")).status).toBe(200);
        const earlier = await (await call(childPath + "/messages?before=" + page.before)).json();
        expect(earlier.before).toBeNull();
        expect(earlier.entries.at(-1).position).toBe(18);
        const viewer = capture(await call(childPath + "/events?live=1"));
        await expect.poll(() => viewer.snapshots()[0]?.entries).toEqual(page.entries);
        await changeHistory(pool, child, {
            kind: "clear",
            version: (await historyVersion(pool, child))!,
            requestId: uuid(),
        });
        await expect.poll(() => viewer.snapshots().at(-1)?.entries).toEqual([]);
        expect((await call(childPath+"/images/67")).status).toBe(404);
        expect((await (await call(sid + "/messages")).json()).entries.at(-1).position).toBe(71);
        await viewer.close();
    }, 10000);
});
