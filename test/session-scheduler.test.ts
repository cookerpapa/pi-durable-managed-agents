import { commitWrites } from "@earendil-works/pi-durable/testing";
import { fork, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { BACKGROUND_CONTEXT as context } from "@earendil-works/chord/context";
import type { AssistantMessage } from "@earendil-works/pi-ai";
import { createModels } from "@earendil-works/pi-ai/models";
import { fauxAssistantMessage, fauxProvider, fauxToolCall, type FauxResponseFactory } from "@earendil-works/pi-ai/providers/faux";
import { createRegistry, defineExtension, defineTool, Harness, LiveDoc, ROOT_CONVERSATION_ID } from "@earendil-works/pi-durable";
import { Client, Pool } from "pg";
import { Type } from "typebox";
import { WebSocket } from "ws";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
    createPlatformMailDelivery,
    migratePostgres,
    PlatformMailbox,
    PlatformTurns,
    platformMailRequestId,
    PostgresStorage,
    SessionLeaseLost,
    SessionLeases,
    SessionWakeNotifier,
    startSessionWorker,
    startWakeScheduler,
} from "../src/index.ts";
import { SessionQueries } from "../src/postgres.ts";
import { KafkaStorageView } from "../src/kafka-storage-view.ts";
import { PartitionProjection } from "../src/postgres-projector.ts";
import { readConversationDocument } from "../src/storage.ts";
import { SESSION_WAKE_CHANNEL } from "../src/session-wake-notifier.ts";
import { MailHints } from "../src/mail-hints.ts";
import { openHarness } from "./fixtures/harness.ts";

const connectionString = process.env.PMA_TEST_DATABASE_URL;
const fixture = fileURLToPath(new URL("./fixtures/session-worker-process.ts", import.meta.url));
const target = () => ({ sessionId: randomUUID(), conversationId: ROOT_CONVERSATION_ID });
const input = { source: "user" as const, senderId: "test-user", requestKey: "message", mode: "steer" as const, content: "a message" };
const defaultConfiguration = { model: { provider: "faux", modelId: "faux-1" } };

describe.skipIf(!connectionString)("Session scheduler and fencing", () => {
    let admin: Pool;
    let pool: Pool;
    let database: string;
    let databaseUrl: string;
    let mailbox: PlatformMailbox;
    let turns: PlatformTurns;
    let wake: SessionWakeNotifier;

    async function admit(address: ReturnType<typeof target>) {
        await turns.configure(address, defaultConfiguration);
        return mailbox.accept(address, input);
    }

    async function activeTurnId(sessionId: string): Promise<string | undefined> {
        return (await pool.query<{ id: string }>(
            "SELECT id FROM pma_platform.turns WHERE session_id=$1 AND state IN ('queued','running')", [sessionId],
        )).rows[0]?.id;
    }

    beforeEach(async () => {
        // Other suites exercise the unfenced SDK adapter and must not share the claim queue.
        admin = new Pool({ connectionString });
        database = "pma_scheduler_" + randomUUID().replaceAll("-", "");
        await admin.query("CREATE DATABASE " + database);
        const url = new URL(connectionString!);
        url.pathname = "/" + database;
        databaseUrl = url.href;
        pool = new Pool({ connectionString: databaseUrl });
        await migratePostgres(pool);
        wake = new SessionWakeNotifier(pool.options);
        mailbox = new PlatformMailbox(pool, wake);
        turns = new PlatformTurns(pool, wake);
    });
    afterEach(async () => {
        await wake.close();
        await pool.end();
        await admin.query("DROP DATABASE " + database);
        await admin.end();
    });

    it("serializes claims and rejects an expired and superseded writer before its replacement writes", async () => {
        const address = target();
        await admit(address);
        const turnId = await activeTurnId(address.sessionId);
        const leases = new SessionLeases(pool, 30_000);
        const claims = await Promise.all(Array.from({ length: 5 }, () => leases.claimNext()));
        const winners = claims.filter((claim) => claim !== undefined);
        expect(winners).toHaveLength(1);
        expect(winners[0]).toMatchObject({ sessionId: address.sessionId, epoch: "1", turn: { id: turnId } });
        const a = winners[0];
        const old = await PostgresStorage.open(pool, address.sessionId, a);
        const rootWrite = [{ type: "conversation" as const, value: { id: ROOT_CONVERSATION_ID } }];
        await expect(PostgresStorage.open(pool, address.sessionId)).rejects.toBeInstanceOf(SessionLeaseLost);
        await pool.query("UPDATE pma_platform.turns SET lease_until=clock_timestamp()-interval '1 second' WHERE session_id=$1 AND lease_id IS NOT NULL",
            [address.sessionId]);
        await expect(commitWrites(old, rootWrite, context)).rejects.toBeInstanceOf(SessionLeaseLost);
        expect(await leases.renew(a)).toBe(false);
        const b = (await leases.claimNext())!;
        expect(b).toMatchObject({ sessionId: address.sessionId, epoch: "2", turn: { id: a.turn.id } });
        await expect(commitWrites(old, rootWrite, context)).rejects.toBeInstanceOf(SessionLeaseLost);
        await expect(mailbox.reserveSession(address.sessionId, a, false)).rejects.toBeInstanceOf(SessionLeaseLost);
        await expect(mailbox.reserveBatch(address, "idle", a)).rejects.toBeInstanceOf(SessionLeaseLost);
        await expect(mailbox.accept(address, { ...input, requestKey: "stale-owner" }, a)).rejects.toBeInstanceOf(SessionLeaseLost);
        expect(await leases.expire(a)).toBe(false);
        const fresh = await PostgresStorage.open(pool, address.sessionId, b);
        expect(await commitWrites(fresh, rootWrite, context)).toBe(1);
        await old.close(context);
        await fresh.close(context);
        expect(await leases.expire(b)).toBe(true);
    });

    it("uses a committed wake to notify just one Worker for one new Turn", async () => {
        const scheduler = await startWakeScheduler({ databaseUrl, secret: "test", pollMs: 60_000 });
        const sockets: WebSocket[] = [];
        try {
            const wakes: string[] = [];
            for (let i = 0; i < 5; i++) {
                const ws = new WebSocket(`ws://127.0.0.1:${scheduler.port}/worker`, {
                    headers: { Authorization: "Bearer test" },
                });
                sockets.push(ws);
                ws.on("message", (frame) => wakes.push(frame.toString()));
                await once(ws, "open");
                ws.send("ready:1");
            }
            await expect.poll(() => [scheduler.listening, scheduler.waitingWorkers]).toEqual([true, 5]);
            await delay(100);
            expect(wakes).toEqual([]);
            const address = target();
            await turns.configure(address, defaultConfiguration);
            await mailbox.accept(address, input);
            await expect.poll(() => wakes).toEqual(["wake"]);
            await delay(100);
            expect(wakes).toEqual(["wake"]);
            expect(scheduler.waitingWorkers).toBe(4);
        } finally {
            for (const ws of sockets) ws.terminate();
            await scheduler.close();
        }
    });

    it("prefers the Worker with cached history and hands off to another Worker when it disconnects", async () => {
        const address = target();
        const scheduler = await startWakeScheduler({ databaseUrl, secret: "test" });
        const errors: unknown[] = [];
        const messagesA: string[] = [];
        const messagesB: string[] = [];
        let release!: (answer: AssistantMessage) => void;
        const initialAnswer = new Promise<AssistantMessage>((resolve) => { release = resolve; });
        const start = (messages: string[], replies: readonly (AssistantMessage | Promise<AssistantMessage>)[]) => {
            const faux = fauxProvider({ tokensPerSecond: 1_000_000 });
            const models = createModels();
            models.setProvider(faux.provider);
            faux.setResponses(replies.map((answer) => ({ messages: history }) => {
                messages.push(JSON.stringify(history));
                return answer;
            }));
            return startSessionWorker({
                pool, models, agent: defaultConfiguration, secret: "test", maxSessions: 1, leaseMs: 30_000,
                schedulerUrl: `ws://127.0.0.1:${scheduler.port}/worker`, onError: (error) => errors.push(error),
            });
        };
        const workerA = start(messagesA, [initialAnswer, fauxAssistantMessage("Warm answer")]);
        let workerB: ReturnType<typeof startSessionWorker> | undefined;
        try {
            await turns.configure(address, defaultConfiguration);
            const first = await mailbox.accept(address, { ...input, content: "Original history" });
            await expect.poll(() => messagesA.length).toBe(1);
            workerB = start(messagesB, [fauxAssistantMessage("Cold answer")]);
            await expect.poll(() => scheduler.waitingWorkers).toBe(1);

            release(fauxAssistantMessage("First answer"));
            await expect.poll(async () => (await mailbox.status(address, first.id))?.submissionStatus).toBe("done");
            await expect.poll(() => [workerA.activeSessions, scheduler.waitingWorkers]).toEqual([0, 2]);
            const second = await mailbox.accept(address, { ...input, requestKey: "warm" });
            await expect.poll(async () => (await mailbox.status(address, second.id))?.submissionStatus).toBe("done");
            expect(messagesA).toHaveLength(2);
            expect(messagesA[1]).toContain("Original history");
            expect(messagesB).toEqual([]);

            expect(await workerA.stop(1_000)).toBe(true);
            await expect.poll(() => scheduler.waitingWorkers).toBe(1);
            const third = await mailbox.accept(address, { ...input, requestKey: "cold" });
            await expect.poll(async () => (await mailbox.status(address, third.id))?.submissionStatus).toBe("done");
            expect(messagesB).toHaveLength(1);
            expect(messagesB[0]).toContain("Warm answer");
            expect(errors).toEqual([]);
        } finally {
            release(fauxAssistantMessage("Released"));
            await workerA.stop(1_000);
            await workerB?.stop(1_000);
            await scheduler.close();
        }
    });

    it("coalesces 384 marks into one notice", async () => {
        const scheduler = await startWakeScheduler({ databaseUrl, secret: "test", pollMs: 60_000 });
        const listener = new Client({ connectionString: databaseUrl });
        let notices = 0;
        try {
            await listener.connect();
            await listener.query("LISTEN " + SESSION_WAKE_CHANNEL);
            listener.on("notification", () => { notices++; });
            await expect.poll(() => scheduler.listening).toBe(true);
            for (let index = 0; index < 384; index++) wake.markDirty();
            await expect.poll(() => notices).toBe(1);
            await delay(50);
            expect(notices).toBe(1);
        } finally {
            await listener.end();
            await scheduler.close();
        }
    });

    it("consolidates incoming notifications while a scheduler check is in flight", async () => {
        const listener = new Client({ connectionString: databaseUrl });
        let began = false;
        let pause = false;
        let received = 0;
        let release!: () => void;
        const gate = new Promise<void>((resolve) => { release = resolve; });
        const original = PlatformTurns.prototype.pollSessions;
        const scan = vi.spyOn(PlatformTurns.prototype, "pollSessions").mockImplementation(async function (this: PlatformTurns, ...args) {
            if (pause && !began) {
                began = true;
                await gate;
            }
            return original.apply(this, args);
        });
        const scheduler = await startWakeScheduler({ databaseUrl, secret: "test", pollMs: 60_000 });
        try {
            await listener.connect();
            await listener.query("LISTEN " + SESSION_WAKE_CHANNEL);
            listener.on("notification", () => { received++; });
            await expect.poll(() => scheduler.listening).toBe(true);
            await delay(50);
            scan.mockClear();
            pause = true;
            await pool.query("SELECT pg_notify($1, '')", [SESSION_WAKE_CHANNEL]);
            await expect.poll(() => began).toBe(true);
            await pool.query("SELECT pg_notify($1, i::text) FROM generate_series(1,100) i", [SESSION_WAKE_CHANNEL]);
            await expect.poll(() => received).toBe(101);
            await delay(50);
            expect(scan).toHaveBeenCalledTimes(1);
            release();
            await expect.poll(() => scan.mock.calls.length).toBe(2);
            await delay(50);
            expect(scan).toHaveBeenCalledTimes(2);
        } finally {
            release();
            await listener.end();
            await scheduler.close();
            scan.mockRestore();
        }
    });

    it("wakes a Worker for an admitted Turn when the sender exits before notifying", async () => {
        const scheduler = await startWakeScheduler({ databaseUrl, secret: "test", pollMs: 100 });
        const stoppedSender = new SessionWakeNotifier(pool.options);
        const socket = new WebSocket(`ws://127.0.0.1:${scheduler.port}/worker`, {
            headers: { Authorization: "Bearer test" },
        });
        try {
            await once(socket, "open");
            socket.send("ready:1");
            await expect.poll(() => scheduler.waitingWorkers).toBe(1);
            await delay(100);
            const address = target();
            await turns.configure(address, defaultConfiguration);
            const signal = once(socket, "message", { signal: AbortSignal.timeout(2_000) });
            await new PlatformMailbox(pool, stoppedSender).accept(address, input);
            await stoppedSender.close();
            expect(await activeTurnId(address.sessionId)).toBeTruthy();
            expect(String((await signal)[0])).toBe("wake");
        } finally {
            socket.terminate();
            await stoppedSender.close();
            await scheduler.close();
        }
    });

    it("opens a single Turn when a Session with pending mail is configured", async () => {
        const address = target();
        await mailbox.accept(address, input);
        await mailbox.accept(address, { ...input, requestKey: "second", mode: "followUp" });
        expect(await activeTurnId(address.sessionId)).toBeUndefined();
        await turns.configure(address, defaultConfiguration);
        const first = await activeTurnId(address.sessionId);
        expect(first).toBeTruthy();
        await turns.configure(address, defaultConfiguration);
        expect(await activeTurnId(address.sessionId)).toBe(first);
    });

    it("upgrades both the Task constraint and the existing settlement function for sleeping tasks", async () => {
        await pool.query(`
            ALTER TABLE pi_durable.tasks DROP CONSTRAINT tasks_status_check,
                ADD CONSTRAINT tasks_status_check CHECK (status IN ('pending','running','waiting','completing','terminal'));
            CREATE OR REPLACE FUNCTION pma_platform.settle_session_turn(target_session uuid, empty_only boolean)
            RETURNS boolean LANGUAGE sql AS 'SELECT true'
        `);
        await migratePostgres(pool);
        await migratePostgres(pool);
        const address = target();
        const { sessionId } = address;
        await admit(address);
        const lease = await new SessionLeases(pool, 30_000).claimNext();
        expect(lease?.sessionId).toBe(sessionId);
        await pool.query(`
            INSERT INTO pi_durable.tasks(session_id,id,conversation_id,kind,status,abort_requested,background,record)
            VALUES ($1,42,1,'"pi.generation"','sleeping',false,false,'{}')
        `, [sessionId]);
        const { rows } = await pool.query("SELECT pma_platform.settle_session_turn($1,false) AS settled", [sessionId]);
        expect(rows[0].settled).toBe(false);
    });

    it("migrates strict inputs into follow-ups and keeps their existing Turn", async () => {
        const address = target();
        const opening = await admit(address);
        const turnId = await activeTurnId(address.sessionId);
        await pool.query(`
            ALTER TABLE pma_platform.user_or_agent_messages
                DROP CONSTRAINT user_or_agent_messages_mode_check,
                ADD CONSTRAINT user_or_agent_messages_mode_check
                    CHECK (mode IN ('steer','followUp') OR (source='user' AND mode='input'))
        `);
        await pool.query("UPDATE pma_platform.user_or_agent_messages SET mode='input' WHERE id=$1", [opening.id]);
        await migratePostgres(pool);
        await migratePostgres(pool);
        expect(await mailbox.status(address, opening.id)).toMatchObject({ mode: "followUp" });
        expect(await activeTurnId(address.sessionId)).toBe(turnId);
        await expect(pool.query("UPDATE pma_platform.user_or_agent_messages SET mode='input' WHERE id=$1", [opening.id]))
            .rejects.toMatchObject({ code: "23514" });
    });

    it("accepts both concurrent messages in their original modes and opens one Turn", async () => {
        const address = target();
        await turns.configure(address, defaultConfiguration);
        const drafts = [
            { ...input, requestKey: "steer", mode: "steer" as const, content: "First direction" },
            { ...input, requestKey: "follow", mode: "followUp" as const, content: "Second direction" },
        ];
        const receipts = await Promise.all(drafts.map((draft) => mailbox.accept(address, draft)));
        expect(receipts.map((receipt) => receipt.mode)).toEqual(["steer", "followUp"]);
        expect(await Promise.all(drafts.map((draft) => mailbox.accept(address, draft)))).toEqual(receipts);
        const saved = await pool.query<{ id: string; state: string; same_transaction: boolean }>(`
            SELECT t.id,t.state,EXISTS (
                SELECT 1 FROM pma_platform.user_or_agent_messages m WHERE m.session_id=t.session_id AND m.xmin=t.xmin
            ) AS same_transaction FROM pma_platform.turns t
        `);
        expect(saved.rows).toEqual([{ id: expect.any(String), state: "queued", same_transaction: true }]);
        expect((await pool.query("SELECT id FROM pma_platform.user_or_agent_messages")).rowCount).toBe(2);
        await turns.configure(address, { model: { provider: "faux", modelId: "later-choice" } });
        expect((await new SessionLeases(pool, 30_000).claimNext())?.turn).toMatchObject({
            id: saved.rows[0].id,
        });
    });

    it.each(["agent", "schedule"] as const)("allows %s mail to open an idle Conversation", async (source) => {
        const address = target();
        await turns.configure(address, defaultConfiguration);
        const opened = await mailbox.accept(address, {
            source, senderId: "source", requestKey: "first", mode: "followUp", content: "First message",
        });
        expect(await activeTurnId(address.sessionId)).toBeTruthy();
        expect(opened.mode).toBe("followUp");
    });

    it.each(["base", "delta"] as const)("opens a successor after reading a warm idle %s", async (lastRevision) => {
        const address = target();
        await turns.configure(address, defaultConfiguration);
        const connects = vi.spyOn(pool, "connect");
        const leases = new SessionLeases(pool, 30_000);
        const opening = await mailbox.accept(address, input);
        expect(connects).toHaveBeenCalledTimes(1);
        const lease = (await leases.claimNext())!;
        const storage = await PostgresStorage.open(pool, address.sessionId, lease);
        const { harness, root, faux } = await openHarness(storage);
        try {
            faux.setResponses([fauxAssistantMessage("Answered the first input")]);
            await root.submit({ type: "input", content: opening.content, requestId: platformMailRequestId(opening.id) }, context);
            await root.waitForIdle(context);
            if (lastRevision === "delta") {
                await pool.query(`
                    SELECT pi_durable.append_document_delta(s.session_id,s.next_seq,s.next_id,d.id,$3,'[]')
                    FROM pi_durable.sessions s JOIN pi_durable.documents d USING (session_id)
                    WHERE s.session_id=$1 AND d.kind=$2
                `, [address.sessionId, JSON.stringify(LiveDoc.definition.kind), LiveDoc.definition.version]);
            }
            connects.mockClear();
            const next = await mailbox.accept(address, { ...input, mode: "followUp", requestKey: "next" });
            expect(connects).toHaveBeenCalledTimes(1);
            expect(await activeTurnId(address.sessionId)).toBeTruthy();
            expect(await activeTurnId(address.sessionId)).not.toBe(lease.turn.id);
            expect(await mailbox.status(address, next.id)).toMatchObject({ mode: "followUp", state: "pending" });
        } finally {
            connects.mockRestore();
            await harness.close(context);
        }
    });

    it("replaces the previous claim index on upgrade without changing active Turns", async () => {
        await admit(target());
        await admit(target());
        const leases = new SessionLeases(pool, 30_000, undefined, "topic");
        const held = (await leases.claimNext())!;
        const before = (await pool.query("SELECT * FROM pma_platform.turns ORDER BY id")).rows;
        await pool.query(`
            DROP INDEX pma_platform.platform_turns_queued;
            CREATE INDEX platform_turns_claimable ON pma_platform.turns (session_id,created_at,id)
                WHERE state IN ('queued','running')
        `);
        await migratePostgres(pool);
        await migratePostgres(pool);
        const { rows } = await pool.query(`
            SELECT to_regclass('pma_platform.platform_turns_claimable') AS old_index,
                to_regclass('pma_platform.session_leases') AS old_table,
                pg_get_indexdef('pma_platform.platform_turns_queued'::regclass) AS queue_index
        `);
        expect(rows[0]).toMatchObject({ old_index: null, old_table: null });
        expect(rows[0].queue_index).toContain("(created_at, session_id) WHERE (state = 'queued'");
        expect((await pool.query("SELECT * FROM pma_platform.turns ORDER BY id")).rows).toEqual(before);
        expect(await leases.renew(held)).toBe(true);
        expect((await leases.claimBatch(8)).map((row) => row.turn.id))
            .toEqual(before.filter((row) => row.state === "queued").map((row) => row.id));
    });

    it.each(["kafka", "direct"])("fills a %s batch in queue order around a warm preference", async (mode) => {
        const topic = mode === "kafka" ? "topic" : undefined;
        const leases = new SessionLeases(pool, 30_000, undefined, topic);
        const ids = Array.from({ length: 8 }, () => randomUUID()).sort();
        for (const sessionId of ids) await admit({ sessionId, conversationId: ROOT_CONVERSATION_ID });
        const [warm, blocked, excluded, first, second, third, fourth, fifth] = ids;
        const order = [blocked, excluded, first, second, third, fourth, fifth, warm];
        await pool.query(`
            UPDATE pma_platform.turns SET created_at=now() + array_position($1::uuid[],session_id) * interval '1 second'
        `, [order]);
        await pool.query("UPDATE pma_platform.turns SET created_at=(SELECT created_at FROM pma_platform.turns WHERE session_id=$1) WHERE session_id=$2",
            [first, second]);
        expect((await turns.pollSessions(4, true, topic)).claimable).toEqual(order.slice(0, 4));
        const lock = await pool.connect();
        try {
            await lock.query("BEGIN");
            await lock.query("SELECT 1 FROM pma_platform.session_fencing WHERE session_id=$1 FOR UPDATE", [blocked]);
            const take = async (limit: number, preferred: string) =>
                (await leases.claimBatch(limit, [excluded], preferred)).map((row) => row.sessionId);
            expect(await take(3, warm)).toEqual([warm, first, second]);
            expect(await take(1, warm)).toEqual([third]);
            expect(await take(1, blocked)).toEqual([fourth]);
            expect(await take(1, excluded)).toEqual([fifth]);
            expect(await take(2, blocked)).toEqual([]);
        } finally {
            await lock.query("ROLLBACK");
            lock.release();
        }
        expect((await leases.claimBatch(2, [], blocked)).map((row) => row.sessionId)).toEqual([blocked, excluded]);
    });

    it("shares a contended warm queue between Workers and skips reserved Kafka epochs", async () => {
        const ids = Array.from({ length: 9 }, () => randomUUID());
        for (const sessionId of ids) await admit({ sessionId, conversationId: ROOT_CONVERSATION_ID });
        const [pending, warm] = ids;
        await pool.query("UPDATE pma_platform.session_fencing SET epoch_reserved=true WHERE session_id=$1", [pending]);
        await pool.query("INSERT INTO pi_durable.sessions(session_id,next_seq) VALUES ($1,17)", [warm]);
        const leases = new SessionLeases(pool, 30_000, undefined, "topic");
        expect((await turns.pollSessions(128, true, "topic")).claimable).not.toContain(pending);
        const batches = await Promise.all([leases.claimBatch(4, [], warm), leases.claimBatch(4, [], warm)]);
        expect(batches.map((b) => b.length)).toEqual([4, 4]);
        expect(new Set(batches.flat().map((row) => row.sessionId))).toEqual(new Set(ids.slice(1)));
        expect(batches.flat().find((row) => row.sessionId === warm)?.projectedNextSeq).toBe("17");
        expect(await leases.claimBatch(1, [], pending)).toEqual([]);
        expect((await pool.query("SELECT session_id FROM pi_durable.sessions WHERE session_id=$1", [pending])).rows).toEqual([]);
    });

    it("merges expired direct leases with queued work and keeps Kafka recovery behind its fence", async () => {
        for (let i = 0; i < 3; i++) await admit(target());
        const direct = new SessionLeases(pool, 30_000);
        const [expired, healthy] = await direct.claimBatch(2);
        await direct.expire(expired);
        const [queued] = (await turns.pollSessions(3, true, "topic")).claimable;
        expect((await turns.pollSessions(3, true)).claimable).toEqual([expired.sessionId, queued]);
        const recovered = await direct.claimBatch(2, [], healthy.sessionId);
        expect(recovered.map(({ sessionId }) => sessionId)).toEqual([expired.sessionId, queued]);
        expect(recovered[0]).toMatchObject({ turn: { id: expired.turn.id }, epoch: "2" });
        expect(recovered[0].leaseId).not.toBe(expired.leaseId);
        expect(await direct.renew(healthy)).toBe(true);
        expect(await direct.renew(expired)).toBe(false);
    });

    it("grants disjoint batches and leaves work available after a smaller claim", async () => {
        for (let i = 0; i < 7; i++) await admit(target());
        const leases = new SessionLeases(pool, 30_000);
        const [a, b] = await Promise.all([leases.claimBatch(2), leases.claimBatch(3)]);
        expect(a).toHaveLength(2);
        expect(b).toHaveLength(3);
        const remaining = await leases.claimBatch(4);
        expect(remaining).toHaveLength(2);
        const all = [...a, ...b, ...remaining];
        expect(new Set(all.map((lease) => lease.sessionId)).size).toBe(7);
        expect(all.every((lease) => lease.epoch === "1")).toBe(true);
        expect(await leases.claimBatch(8)).toEqual([]);
    });

    it("wakes a Worker to claim a previously admitted batch", async () => {
        const scheduler = await startWakeScheduler({ databaseUrl, secret: "test" });
        let socket: WebSocket | undefined;
        try {
            for (let i = 0; i < 8; i++) {
                const address = target();
                await turns.configure(address, defaultConfiguration);
                await mailbox.accept(address, input);
            }
            await expect.poll(async () => (await pool.query("SELECT count(*)::int AS turns FROM pma_platform.turns")).rows[0].turns)
                .toBe(8);
            socket = new WebSocket(`ws://127.0.0.1:${scheduler.port}/worker`, {
                headers: { Authorization: "Bearer test" },
            });
            await once(socket, "open");
            const wake = once(socket, "message");
            socket.send("ready:8");
            expect(String((await wake)[0])).toBe("wake");
            const claimed = await new SessionLeases(pool, 30_000).claimBatch(8);
            expect(claimed).toHaveLength(8);
            socket.send("claimed:" + claimed.map((lease) => lease.sessionId + "@" + lease.epoch).join(","));
            socket.send("ready:8");
            await expect.poll(() => scheduler.waitingWorkers).toBe(1);
        } finally {
            socket?.terminate();
            await scheduler.close();
        }
    });

    it("lets a write already admitted under the lease finish before a successor takes over", async () => {
        const address = target();
        await admit(address);
        const leases = new SessionLeases(pool, 1_200);
        const a = (await leases.claimNext())!;
        const old = await PostgresStorage.open(pool, address.sessionId, a);
        const hold = await pool.connect();
        let pending: Promise<unknown> | undefined;
        try {
            await hold.query("BEGIN");
            await hold.query("SELECT 1 FROM pi_durable.sessions WHERE session_id=$1 FOR UPDATE", [address.sessionId]);
            pending = commitWrites(old, [{ type: "conversation", value: { id: ROOT_CONVERSATION_ID } }], context);
            void pending.catch(() => {});
            await expect.poll(async () => {
                try {
                    await pool.query("SELECT 1 FROM pma_platform.session_fencing WHERE session_id=$1 FOR UPDATE NOWAIT", [address.sessionId]);
                    return false;
                } catch (error) {
                    return (error as { code?: string }).code === "55P03";
                }
            }).toBe(true);
            await expect.poll(async () => (await pool.query<{ expired: boolean }>(`
                SELECT lease_until<=clock_timestamp() AS expired FROM pma_platform.turns WHERE session_id=$1 AND lease_id IS NOT NULL
            `, [address.sessionId])).rows[0].expired, { timeout: 4_000 }).toBe(true);
            expect(await leases.claimNext()).toBeUndefined();
            await hold.query("COMMIT");
            expect(await pending).toBe(1);
            const next = (await leases.claimNext())!;
            expect(next.epoch).toBe("2");
            const replacement = await PostgresStorage.open(pool, address.sessionId, next);
            expect(await replacement.conversation(ROOT_CONVERSATION_ID, context)).toEqual({ id: ROOT_CONVERSATION_ID });
            await replacement.close(context);
            await leases.expire(next);
        } finally {
            await hold.query("ROLLBACK");
            hold.release();
            await pending?.catch(() => {});
            await old.close(context);
        }
    }, 8_000);

    it("adds Worker capacity and recovers unfinished Sessions even after their mail has been handed off", async () => {
        const scheduler = await startWakeScheduler({ databaseUrl, secret: "test" });
        const workers: ChildProcess[] = [];
        function start(name: string): ChildProcess {
            const child = fork(fixture, [name], {
                execArgv: [],
                env: {
                    ...process.env,
                    PMA_TEST_WORKER_DATABASE: databaseUrl,
                    PMA_TEST_WORKER_SCHEDULER: `ws://127.0.0.1:${scheduler.port}/worker`,
                    PMA_TEST_WORKER_SECRET: "test",
                },
                stdio: ["ignore", "ignore", "inherit", "ipc"],
            });
            workers.push(child);
            return child;
        }

        try {
            // The scheduler can admit Turns while the Workers are offline.
            const addresses = [target(), target(), target()];
            const mail: { id: string }[] = [];
            for (const address of addresses) {
                await turns.configure(address, defaultConfiguration);
                mail.push(await mailbox.accept(address, input));
            }
            const a = start("holding-worker");
            const states = () => Promise.all(addresses.map(async (address, i) =>
                (await mailbox.status(address, mail[i].id))?.state));
            await expect.poll(async () => (await states()).filter((state) => state === "handed_off").length,
                { timeout: 8_000 }).toBe(2);
            const remaining = (await states()).indexOf("pending");
            const held = [0, 1, 2].filter((index) => index !== remaining);
            start("replacement-worker");
            await expect.poll(async () => (await mailbox.status(addresses[remaining], mail[remaining].id))?.submissionStatus,
                { timeout: 8_000 }).toBe("done");
            const before = await Promise.all(held.map(async (index) => (await turns.running(addresses[index].sessionId))[0].id));

            const exited = once(a, "exit");
            a.kill("SIGKILL");
            await exited;
            await expect.poll(async () => Promise.all(held.map(async (index) =>
                (await mailbox.status(addresses[index], mail[index].id))?.submissionStatus)), { timeout: 8_000 }).toEqual(["done", "done"]);
            const { rows } = await pool.query<{ epoch: string }>(`
                SELECT epoch FROM pma_platform.session_fencing WHERE session_id=ANY($1::uuid[]) ORDER BY epoch
            `, [addresses.map((address) => address.sessionId)]);
            expect(rows.map((row) => row.epoch)).toEqual(["1", "2", "2"]);
            await expect.poll(async () => (await pool.query(`
                SELECT id FROM pma_platform.turns WHERE id=ANY($1::uuid[]) AND state='completed' ORDER BY id
            `, [before])).rows.map(({ id }) => id)).toEqual([...before].sort());
            const { rowCount } = await pool.query(`
                SELECT 1 FROM pi_durable.submissions WHERE session_id=ANY($1::uuid[]) AND request_id LIKE '"platform-mail:%'
            `, [addresses.map((address) => address.sessionId)]);
            expect(rowCount).toBe(3);
        } finally {
            await Promise.all(workers.map(async (child) => {
                if (child.exitCode !== null || child.signalCode !== null) return;
                const done = once(child, "exit");
                child.send("stop");
                const kill = setTimeout(() => child.kill("SIGKILL"), 3_000);
                await done;
                clearTimeout(kill);
            }));
            await scheduler.close();
        }
    }, 24_000);

    it.each(["promoted mail", "lost notice"] as const)("adopts a steer on a full Worker after %s", async (scenario) => {
        const address = target();
        const scheduler = await startWakeScheduler({ databaseUrl, secret: "test" });
        const faux = fauxProvider({ tokensPerSecond: 1_000_000 });
        const models = createModels();
        models.setProvider(faux.provider);
        let answer!: (message: AssistantMessage) => void;
        const pendingModel = new Promise<AssistantMessage>((resolve) => { answer = resolve; });
        let generating = false;
        faux.setResponses([
            () => { generating = true; return pendingModel; },
            fauxAssistantMessage("Done"),
        ]);
        const marks = vi.spyOn(MailHints.prototype, "mark");
        const errors: unknown[] = [];
        const worker = startSessionWorker({
            pool, models, agent: defaultConfiguration, secret: "test", maxSessions: 1,
            leaseMs: scenario === "lost notice" ? 1_800 : 30_000,
            schedulerUrl: `ws://127.0.0.1:${scheduler.port}/worker`, onError: (error) => errors.push(error),
            extensions: [defineExtension({
                name: "steer-test",
                tools: [defineTool({
                    name: "echo", description: "Give Pi a tool boundary", parameters: Type.Object({}),
                    async execute() { return { output: [{ type: "text", text: "Tool completed" }] }; },
                })],
            })],
        });
        try {
            await turns.configure(address, defaultConfiguration);
            await mailbox.accept(address, { ...input, mode: "followUp" });
            await expect.poll(() => generating).toBe(true);
            expect(worker.activeSessions).toBe(1);
            const sender = scenario === "lost notice" ? new PlatformMailbox(pool) : mailbox;
            const steer = await sender.accept(address, {
                ...input, requestKey: "interrupt", content: "TAKE_STEER",
                mode: scenario === "lost notice" ? "steer" : "followUp",
            });
            if (scenario === "promoted mail") {
                expect(await mailbox.changeUserMode(address, input.senderId, steer.id, "steer")).toBe("updated");
            }
            await expect.poll(() => marks.mock.calls, { timeout: 5_000 }).toContainEqual([address.conversationId]);
            answer(fauxAssistantMessage(fauxToolCall("echo", {}), { stopReason: "toolUse" }));
            await expect.poll(async () => (await mailbox.status(address, steer.id))?.submissionStatus).toBe("done");
            expect((await pool.query("SELECT 1 FROM pma_platform.turns")).rowCount).toBe(1);
            expect(errors).toEqual([]);
        } finally {
            answer(fauxAssistantMessage("Released"));
            await worker.stop(1_000);
            await scheduler.close();
            marks.mockRestore();
        }
    });

    it("freezes the workspace while queued mail remains editable until reserved", async () => {
        const address = target();
        const first = await mailbox.accept(address, input);
        const second = await mailbox.accept(address, { ...input, requestKey: "second" });
        const leases = new SessionLeases(pool, 30_000);
        expect(await leases.claimNext()).toBeUndefined();
        const workspace = { workspaceId: "workspace-a", cwd: "/workspace/a", sandboxType: "boxlite" };
        await turns.configure(address, { ...defaultConfiguration, workspace });
        expect(await mailbox.status(address, second.id)).toMatchObject({ state: "pending" });
        expect(await mailbox.changeUserMode(address, input.senderId, second.id, "followUp")).toBe("updated");
        expect(await mailbox.moveUser(address, input.senderId, { id: second.id, relativeTo: first.id, position: "before" }))
            .toBe("updated");
        expect(await mailbox.withdrawUser(address, input.senderId, first.id)).toMatchObject({ status: "withdrawn" });
        await turns.configure(address, { model: { provider: "faux", modelId: "next" } });
        expect((await pool.query("SELECT 1 FROM pi_durable.sessions")).rowCount).toBe(0);
        expect((await pool.query("SELECT 1 FROM pma_platform.turns")).rowCount).toBe(1);
        const lease = (await leases.claimNext())!;
        expect(lease.turn).toMatchObject({ workspace, state: "running" });
        expect(await turns.settings(address)).toEqual({ model: { provider: "faux", modelId: "next" } });
        expect((await mailbox.reserveBatch(address, "idle", lease))[0]).toMatchObject({ id: second.id, mode: "followUp" });
        expect(await mailbox.withdrawUser(address, input.senderId, second.id)).toEqual({ status: "not_pending" });
    });

    it("prevents a withdrawn Turn from taking mail for its successor", async () => {
        const address = target();
        const first = await admit(address);
        const lease = (await new SessionLeases(pool, 30_000).claimNext())!;
        expect(await mailbox.withdrawUser(address, input.senderId, first.id)).toMatchObject({ status: "withdrawn" });
        expect(await activeTurnId(address.sessionId)).toBe(lease.turn.id);
        expect(await turns.finishEmpty(lease, lease.turn.id)).toBe(true);
        const next = await mailbox.accept(address, { ...input, requestKey: "next" });
        expect(await activeTurnId(address.sessionId)).not.toBe(lease.turn.id);
        await expect(mailbox.reserveBatch(address, "idle", lease)).rejects.toBeInstanceOf(SessionLeaseLost);
        const leases = new SessionLeases(pool, 30_000);
        const successor = (await leases.claimNext())!;
        expect((await mailbox.reserveBatch(address, "idle", successor))[0]).toMatchObject({ id: next.id });
    });

    it("resumes a reserved child message under the same Session Turn before taking root mail", async () => {
        const address = target();
        const boot = await openHarness(await PostgresStorage.open(pool, address.sessionId));
        const child = await boot.harness.createConversation({ ownership: { kind: "ownerless" } }, context);
        const childAddress = { ...address, conversationId: child.id };
        const model = boot.faux.getModel();
        const agent = { model: { provider: model.provider, modelId: model.id } };
        await child.configure(agent, context);
        await boot.harness.close(context);

        await turns.configure(address, agent);
        const first = await mailbox.accept(childAddress, { ...input, content: "CHILD_MAIL" });
        const leases = new SessionLeases(pool, 30_000);
        const previous = (await leases.claimNext())!;
        expect((await mailbox.reserveBatch(childAddress, "idle", previous))[0]).toMatchObject({ id: first.id, state: "sending" });
        const next = await mailbox.accept(address, { ...input, content: "ROOT_MAIL" });
        expect((await pool.query("SELECT id FROM pma_platform.turns WHERE state IN ('queued','running')")).rows)
            .toEqual([{ id: previous.turn.id }]);
        await pool.query("UPDATE pma_platform.turns SET lease_until=clock_timestamp() WHERE session_id=$1 AND lease_id IS NOT NULL", [address.sessionId]);

        const scheduler = await startWakeScheduler({ databaseUrl, secret: "test" });
        const models = createModels();
        models.setProvider(boot.faux.provider);
        boot.faux.setResponses([fauxAssistantMessage("Child answered"), fauxAssistantMessage("Root answered")]);
        const worker = startSessionWorker({ pool, models, agent, secret: "test", maxSessions: 1, leaseMs: 3_000,
            schedulerUrl: `ws://127.0.0.1:${scheduler.port}/worker` });
        try {
            await expect.poll(async () => (await mailbox.status(address, next.id))?.submissionStatus).toBe("done");
            expect(await mailbox.status(childAddress, first.id)).toMatchObject({ state: "handed_off", submissionStatus: "done" });
            expect((await pool.query(`
                SELECT conversation_id,request_id FROM pi_durable.submissions
                WHERE session_id=$1 AND request_id IS NOT NULL ORDER BY id
            `, [address.sessionId])).rows).toEqual([
                { conversation_id: String(child.id), request_id: JSON.stringify(platformMailRequestId(first.id)) },
                { conversation_id: String(address.conversationId), request_id: JSON.stringify(platformMailRequestId(next.id)) },
            ]);
            const { rows } = await pool.query("SELECT id,state FROM pma_platform.turns ORDER BY created_at");
            expect(rows).toEqual([{ id: previous.turn.id, state: "completed" }]);
        } finally {
            await worker.stop(1_000);
            await scheduler.close();
        }
    });

    it("recovers reservations for two idle Conversations even when the other one is now busy", async () => {
        const address = target();
        const seed = await openHarness(await PostgresStorage.open(pool, address.sessionId));
        const child = await seed.harness.createConversation({ ownership: { kind: "ownerless" } }, context);
        const childAddress = { ...address, conversationId: child.id };
        const model = seed.faux.getModel();
        const agent = { model: { provider: model.provider, modelId: model.id } };
        await child.configure(agent, context);
        await seed.harness.close(context);
        await turns.configure(address, agent);
        const first = await mailbox.accept(address, { ...input, content: "ROOT" });
        const second = await mailbox.accept(childAddress, { ...input, content: "CHILD" });
        const leases = new SessionLeases(pool, 30_000);
        const a = (await leases.claimNext())!;
        await mailbox.reserveBatch(address, "idle", a);
        await mailbox.reserveBatch(childAddress, "idle", a);
        await leases.expire(a);

        const scheduler = await startWakeScheduler({ databaseUrl, secret: "test" });
        const models = createModels();
        models.setProvider(seed.faux.provider);
        let release!: (answer: AssistantMessage) => void;
        const hold = new Promise<AssistantMessage>((resolve) => { release = resolve; });
        const respond: FauxResponseFactory = ({ messages }) =>
            messages.some((m) => m.content === "ROOT") ? hold : fauxAssistantMessage("Child answered");
        seed.faux.setResponses([respond, respond]);
        const worker = startSessionWorker({ pool, models, agent, secret: "test", maxSessions: 1, leaseMs: 3_000,
            schedulerUrl: `ws://127.0.0.1:${scheduler.port}/worker` });
        try {
            await expect.poll(async () => (await mailbox.status(childAddress, second.id))?.submissionStatus).toBe("done");
            expect(await mailbox.status(address, first.id)).toMatchObject({ submissionStatus: "placed" });
            expect(await activeTurnId(address.sessionId)).toBe(a.turn.id);
            release(fauxAssistantMessage("Root answered"));
            await expect.poll(() => worker.activeSessions).toBe(0);
            expect((await pool.query("SELECT id,state FROM pma_platform.turns")).rows)
                .toEqual([{ id: a.turn.id, state: "completed" }]);
        } finally {
            release(fauxAssistantMessage("Released"));
            await worker.stop(1_000);
            await scheduler.close();
        }
    });

    it("places an orphaned queued input after upgrade without requiring another letter", async () => {
        const address = target();
        const storage = await PostgresStorage.open(pool, address.sessionId);
        const seed = await openHarness(storage);
        const model = seed.faux.getModel();
        const agent = { model: { provider: model.provider, modelId: model.id } };
        const mail = await mailbox.accept(address, { ...input, content: "QUEUED" });
        await mailbox.reserveBatch(address, "idle");
        let release!: (answer: AssistantMessage) => void;
        const delayed = new Promise<AssistantMessage>((resolve) => { release = resolve; });
        seed.faux.setResponses([() => delayed]);
        const first = await seed.root.submit({ type: "input", content: "First" }, context);
        const queued = await seed.root.submit({
            type: "input", content: mail.content, whenBusy: "steer", requestId: platformMailRequestId(mail.id),
        }, context);
        release(fauxAssistantMessage("Failure", { stopReason: "error", errorMessage: "Invalid input" }));
        expect((await first.wait(context)).status).toBe("unanswered");
        expect(await mailbox.status(address, mail.id)).toMatchObject({ state: "sending", submissionStatus: "queued" });
        await seed.harness.close(context);

        await pool.query(`
            UPDATE pma_platform.user_or_agent_messages SET state='handed_off';
            CREATE UNIQUE INDEX platform_messages_one_sending
            ON pma_platform.user_or_agent_messages (session_id, conversation_id) WHERE state='sending'
        `);
        await turns.configure(address, agent);
        expect(await activeTurnId(address.sessionId)).toBeUndefined();
        await migratePostgres(pool);
        await migratePostgres(pool);
        const turn = await activeTurnId(address.sessionId);
        expect(turn).toBeDefined();
        const scheduler = await startWakeScheduler({ databaseUrl, secret: "test" });
        const models = createModels();
        models.setProvider(seed.faux.provider);
        seed.faux.setResponses([fauxAssistantMessage("Recovered")]);
        const errors: unknown[] = [];
        const worker = startSessionWorker({ pool, models, agent, secret: "test", maxSessions: 1, leaseMs: 3_000,
            schedulerUrl: `ws://127.0.0.1:${scheduler.port}/worker`, onError: (error) => errors.push(error) });
        try {
            await expect.poll(async () => (await mailbox.status(address, mail.id))?.submissionStatus).toBe("done");
            expect(await mailbox.status(address, mail.id)).toMatchObject({ submissionId: queued.id, entryId: expect.any(Number) });
            expect((await pool.query("SELECT id,state FROM pma_platform.turns")).rows)
                .toEqual([{ id: turn, state: "completed" }]);
            expect(errors).toEqual([]);
        } finally {
            await worker.stop(1_000);
            await scheduler.close();
        }
    });

    it("keeps renewing the same Turn through a failed refresh and switches views on the next renewal", async () => {
        const address = target();
        const mail = await admit(address);
        const topic = randomUUID();
        const scheduler = await startWakeScheduler({ databaseUrl, secret: "test", pollMs: 50, kafkaTopic: topic });
        const projection = new PartitionProjection(pool, topic, 0, 0n);
        const faux = fauxProvider({ tokensPerSecond: 1_000_000 });
        const models = createModels();
        models.setProvider(faux.provider);
        let release!: () => void;
        const hold = new Promise<void>(resolve => { release = resolve; });
        const respond = vi.fn(async () => {
            await hold;
            return fauxAssistantMessage("completed after refresh");
        });
        faux.setResponses([respond]);
        let offset = 0n;
        const errors: unknown[] = [];
        const failure = new Error("optional snapshot failed");
        const load = KafkaStorageView.load;
        let injected = false;
        const loader = vi.spyOn(KafkaStorageView, "load").mockImplementation(async (...args) => {
            if (args[4] && !injected) {
                injected = true;
                throw failure;
            }
            return load(...args);
        });
        const worker = startSessionWorker({
            pool, models, agent: defaultConfiguration, secret: "test", maxSessions: 1, leaseMs: 1_500,
            schedulerUrl: `ws://127.0.0.1:${scheduler.port}/worker`, onError: error => errors.push(error),
            kafka: {
                topic, async disconnect() {}, async *readSession() { throw new Error("Unexpected draft"); },
                async publish(record) {
                    const current = offset++;
                    await projection.apply([{ offset: current, record }]);
                    return { partition: 0, offset: current, bytes: 3 * 1024 * 1024 };
                },
            },
        });
        try {
            await expect.poll(() => respond.mock.calls.length).toBe(1);
            const identity = async () => (await pool.query("SELECT id,lease_id FROM pma_platform.turns WHERE state='running'")).rows[0];
            const original = await identity();
            expect(original?.lease_id).toBeTruthy();
            await expect.poll(() => worker.stats.storageRefreshes, { timeout: 5_000 }).toBe(1);
            expect(errors).toEqual([failure]);
            expect(await identity()).toEqual(original);
            expect(worker.stats).toMatchObject({ claims: 1, harnessOpens: 1 });
            release();
            await expect.poll(async () => (await mailbox.status(address, mail.id))?.submissionStatus).toBe("done");
            await expect.poll(() => worker.activeSessions).toBe(0);
            expect(respond).toHaveBeenCalledTimes(1);
        } finally {
            release();
            loader.mockRestore();
            await worker.stop(1_000);
            await scheduler.close();
        }
    }, 10_000);

    it("reclaims the Turn if the Worker loses PG confirmation of a yield reservation", async () => {
        const address = target();
        await admit(address);
        const later = await mailbox.accept(address, { ...input, requestKey: "later", mode: "followUp" });
        const turn = await activeTurnId(address.sessionId);
        const scheduler = await startWakeScheduler({ databaseUrl, secret: "test", pollMs: 50 });
        const faux = fauxProvider({ tokensPerSecond: 1_000_000 });
        const models = createModels();
        models.setProvider(faux.provider);
        faux.setResponses(Array.from({ length: 3 }, () => fauxAssistantMessage("Answer")));
        const lost = new Error("Lost reservation confirmation");
        const original = PlatformMailbox.prototype.reserveBatch;
        const reserve = vi.spyOn(PlatformMailbox.prototype, "reserveBatch").mockImplementationOnce(
            async function (this: PlatformMailbox, ...args) {
                const held = await original.apply(this, args);
                if (held[0]?.id === later.id) throw lost;
                return held;
            },
        );
        const errors: unknown[] = [];
        const worker = startSessionWorker({ pool, models, agent: defaultConfiguration, secret: "test",
            maxSessions: 1, leaseMs: 1_500, schedulerUrl: `ws://127.0.0.1:${scheduler.port}/worker`,
            onError: (error) => errors.push(error) });
        try {
            await expect.poll(async () => (await mailbox.status(address, later.id))?.submissionStatus,
                { timeout: 5_000 }).toBe("done");
            expect(errors).toContain(lost);
            expect(worker.stats.harnessOpens).toBe(2);
            expect((await pool.query("SELECT id,state FROM pma_platform.turns")).rows)
                .toEqual([{ id: turn, state: "completed" }]);
        } finally {
            reserve.mockRestore();
            await worker.stop(1_000);
            await scheduler.close();
        }
    });

    it("settles a Turn and opens its successor in the native commit of the last follow-up", async () => {
        const address = target();
        const opening = await admit(address);
        const lease = (await new SessionLeases(pool, 30_000).claimNext())!;
        const storage = await PostgresStorage.open(pool, address.sessionId, lease);
        let harness: Harness;
        const delivery = createPlatformMailDelivery(mailbox, address.sessionId, () => harness, lease);
        const opened = await openHarness(storage, { extensions: [delivery.extension] });
        harness = opened.harness;
        harness.observeCommits({ advance: delivery.observe, end() {} });
        let answerFirst!: (answer: AssistantMessage) => void;
        let answerLast!: (answer: AssistantMessage) => void;
        const firstAnswer = new Promise<AssistantMessage>((resolve) => { answerFirst = resolve; });
        const lastAnswer = new Promise<AssistantMessage>((resolve) => { answerLast = resolve; });
        let requests = 0;
        opened.faux.setResponses([
            fauxAssistantMessage(fauxToolCall("echo", { text: "One round of tools" }), { stopReason: "toolUse" }),
            () => { requests++; return firstAnswer; },
            () => { requests++; return lastAnswer; },
        ]);
        let late: Awaited<ReturnType<PlatformMailbox["accept"]>> | undefined;
        const original = mailbox.reserveBatch.bind(mailbox);
        const reserve = vi.spyOn(mailbox, "reserveBatch").mockImplementation(async (...args) => {
            const selected = await original(...args);
            if (args[1] === "yield" && requests === 2 && !selected.length && !late) {
                late = await mailbox.accept(address, { ...input, requestKey: "late", mode: "followUp" });
            }
            return selected;
        });
        try {
            await opened.root.submit({ type: "input", content: opening.content, requestId: platformMailRequestId(opening.id) }, context);
            await expect.poll(() => requests).toBe(1);
            expect(await mailbox.status(address, opening.id)).toMatchObject({ submissionStatus: "placed" });
            expect((await turns.running(address.sessionId))[0]?.id).toBe(lease.turn.id);
            const followUp = await mailbox.accept(address, { ...input, requestKey: "follow-up", mode: "followUp" });
            answerFirst(fauxAssistantMessage("Answered the opener"));
            await opened.root.waitForIdle(context);
            expect(await mailbox.status(address, followUp.id)).toMatchObject({ state: "sending", submissionId: undefined });
            expect(await activeTurnId(address.sessionId)).toBe(lease.turn.id);
            await delivery.deliverReserved(context);
            await expect.poll(() => requests).toBe(2);
            expect(await mailbox.status(address, opening.id)).toMatchObject({ submissionStatus: "done" });
            expect((await turns.running(address.sessionId))[0]?.id).toBe(lease.turn.id);
            answerLast(fauxAssistantMessage("Answered the follow-up"));
            await opened.root.waitForIdle(context);

            expect(late?.state).toBe("pending");
            const { rows } = await pool.query(`
                SELECT t.state AS previous_state, n.state AS next_state, s.status AS submission_status,
                    t.xmin=s.xmin AND n.xmin=s.xmin AS same_transaction
                FROM pma_platform.turns t
                JOIN pma_platform.turns n ON n.session_id=t.session_id AND n.id<>t.id
                JOIN pi_durable.submissions s ON s.session_id=t.session_id AND s.request_id=$2
                WHERE t.id=$1
            `, [lease.turn.id, JSON.stringify(platformMailRequestId(followUp.id))]);
            expect(rows).toEqual([{
                previous_state: "completed", next_state: "queued", submission_status: "done", same_transaction: true,
            }]);
        } finally {
            answerFirst(fauxAssistantMessage("Released"));
            answerLast(fauxAssistantMessage("Released"));
            reserve.mockRestore();
            await harness.close(context);
        }
    });

    it("settles the Turn when background compaction finishes after the final answer", async () => {
        const address = target();
        const faux = fauxProvider({ models: [{ id: "test", contextWindow: 512, maxTokens: 256 }], tokensPerSecond: 1_000_000 });
        const models = createModels();
        models.setProvider(faux.provider);
        const registry = createRegistry();
        const model = { provider: faux.getModel().provider, modelId: faux.getModel().id };
        const seed = await Harness.open(await PostgresStorage.open(pool, address.sessionId), {
            models, registry, settings: { compaction: { enabled: false } },
        }, context);
        try {
            faux.setResponses([fauxAssistantMessage("Earlier answer")]);
            const root = await seed.root(context, { agent: { model } });
            const history = await root.submit({ type: "input", content: "Previous facts. ".repeat(55) }, context);
            expect((await history.wait(context)).status).toBe("done");
        } finally {
            await seed.close(context);
        }

        await turns.configure(address, { model });
        const first = await mailbox.accept(address, { ...input, mode: "followUp" });
        const leases = new SessionLeases(pool, 30_000);
        const lease = (await leases.claimNext())!;
        expect((await mailbox.reserveBatch(address, "idle", lease))[0]).toMatchObject({ id: first.id });
        const harness = await Harness.open(await PostgresStorage.open(pool, address.sessionId, lease), {
            models, registry, settings: { compaction: { reserveTokens: 64, keepRecentTokens: 4, backgroundTokens: 440 } },
        }, context);
        let finishSummary!: (answer: AssistantMessage) => void;
        const summary = new Promise<AssistantMessage>((resolve) => { finishSummary = resolve; });
        const respond: FauxResponseFactory = (request) =>
            JSON.stringify(request.messages).includes("context checkpoint summary")
                ? summary : fauxAssistantMessage("Final answer");
        faux.setResponses([respond, respond]);
        const savedTurns = async () => (await pool.query(
            "SELECT id,state FROM pma_platform.turns WHERE session_id=$1 ORDER BY created_at", [address.sessionId],
        )).rows;
        try {
            const root = await harness.root(context);
            const submission = await root.submit({
                type: "input", requestId: platformMailRequestId(first.id), content: first.content,
            }, context);
            expect((await submission.wait(context)).status).toBe("done");
            const live = (await harness.inspect(context)).tasks;
            expect(live.map(({ record }) => record.kind)).toEqual(["pi.compaction"]);

            const next = await mailbox.accept(address, { ...input, requestKey: "after-answer", mode: "followUp" });
            expect(await savedTurns()).toEqual([{ id: lease.turn.id, state: "running" }]);
            expect(await mailbox.status(address, next.id)).toMatchObject({ state: "pending" });
            expect(await leases.claimNext()).toBeUndefined();

            finishSummary(fauxAssistantMessage("Late compaction summary"));
            expect((await harness.waitForTask(live[0].record.id, context)).state.status).toBe("terminal");
            expect(await savedTurns()).toEqual([
                { id: lease.turn.id, state: "completed" }, { id: expect.any(String), state: "queued" },
            ]);
            expect(await leases.claimNext()).toMatchObject({ turn: { state: "running" } });
        } finally {
            finishSummary(fauxAssistantMessage("Released"));
            await harness.close(context);
        }
    });

    it("recovers a lost assignment receipt under the original model without creating a second child", async () => {
        const address = target();
        const model = (modelId: string) => ({ provider: "faux", modelId });
        const faux = fauxProvider({ models: [{ id: "one" }, { id: "two" }], tokensPerSecond: 1_000_000 });
        const models = createModels();
        models.setProvider(faux.provider);
        await turns.configure(address, { model: model("one") });
        const first = await mailbox.accept(address, input);
        const lost = new Error("Lost agent mail acknowledgement");
        const original = PlatformMailbox.prototype.accept;
        const attempts: string[] = [];
        const accept = vi.spyOn(PlatformMailbox.prototype, "accept").mockImplementation(
            async function (this: PlatformMailbox, ...args) {
                const result = await original.apply(this, args);
                if (args[1].source === "agent") {
                    attempts.push(result.id);
                    if (attempts.length === 1) {
                        await turns.configure(address, { model: model("two") });
                        throw lost;
                    }
                }
                return result;
            },
        );
        const after: string[] = [];
        const respond: FauxResponseFactory = ({ messages }, _options, _state, selected) => {
            after.push(selected.id);
            return fauxAssistantMessage(messages.some(m => m.role === "toolResult") ? "parent" : "child");
        };
        faux.setResponses([
            fauxAssistantMessage(fauxToolCall("subagent", { context: "fresh", task: "work" }), { stopReason: "toolUse" }),
            respond, respond, respond,
        ]);
        const errors: unknown[] = [];
        const scheduler = await startWakeScheduler({ databaseUrl, secret: "test", pollMs: 50 });
        const worker = startSessionWorker({
            pool, models, agent: { model: model("one") }, secret: "test", maxSessions: 1, leaseMs: 2_000,
            schedulerUrl: `ws://127.0.0.1:${scheduler.port}/worker`, onError: error => errors.push(error),
        });
        try {
            await expect.poll(() => mailbox.status(address, first.id), { timeout: 5_000 }).toMatchObject({ submissionStatus: "done" });
            await expect.poll(() => worker.activeSessions).toBe(0);
            expect(errors).toContain(lost);
            expect(attempts).toEqual([expect.any(String), attempts[0]]);
            expect(after).toEqual(["one", "one"]);
            expect((await pool.query("SELECT id FROM pi_durable.conversations")).rowCount).toBe(2);
            expect((await pool.query("SELECT state FROM pma_platform.user_or_agent_messages WHERE source='agent'")).rows)
                .toEqual([{ state: "handed_off" }]);
            expect((await pool.query("SELECT state FROM pma_platform.turns")).rows).toEqual([{ state: "completed" }]);
        } finally {
            accept.mockRestore();
            await worker.stop(1_000);
            await scheduler.close();
        }
    }, 10_000);

    it("migrates desired models and keeps an already queued Turn's workspace", async () => {
        const address = target();
        const workspace = { workspaceId: "w", cwd: "/workspace/src", sandboxType: "cube" };
        await turns.configure(address, { ...defaultConfiguration, workspace });
        await mailbox.accept(address, input);
        const id = await activeTurnId(address.sessionId);
        await pool.query(`
            ALTER TABLE pma_platform.conversation_settings RENAME COLUMN desired_agent TO desired_model;
            UPDATE pma_platform.conversation_settings SET desired_model=desired_model->'model';
            ALTER TABLE pma_platform.turns ADD COLUMN model_snapshot jsonb;
            UPDATE pma_platform.turns SET model_snapshot='{"provider":"old","modelId":"previous"}';
        `);
        await migratePostgres(pool);
        await migratePostgres(pool);
        expect(await turns.settings(address)).toEqual(defaultConfiguration);
        expect((await new SessionLeases(pool, 30_000).claimNext())?.turn).toEqual({
            sessionId: address.sessionId, id, state: "running", workspace,
        });
    });

    it.each(["branch", "fresh"])("wakes an idle parent and later reuses its independent %s child", async mode => {
        const address = target();
        const workspace = { workspaceId: "w", cwd: "/workspace/w", sandboxType: "cube" };
        const model = (modelId: string) => ({ provider: "faux", modelId });
        const faux = fauxProvider({ models: ["one", "two", "three"].map(id => ({ id })), tokensPerSecond: 1_000_000 });
        const models = createModels();
        models.setProvider(faux.provider);
        const gate = () => {
            let release!: (value: AssistantMessage) => void;
            return { promise: new Promise<AssistantMessage>(resolve => { release = resolve; }), release };
        };
        const child = gate(), finish = gate();
        const rootRequests: string[] = [];
        const childRequests: string[] = [];
        const respond: FauxResponseFactory = ({ messages }, _options, _state, selected) => {
            const inputs = JSON.stringify(messages.filter(m => m.role === "user"));
            if (inputs.includes("CHILD_TASK")) {
                childRequests.push(selected.id);
                if (inputs.includes("AGAIN")) return fauxAssistantMessage("SECOND_CHILD_FINAL");
                return childRequests.length === 1 ? child.promise : finish.promise;
            }
            rootRequests.push(selected.id);
            return fauxAssistantMessage(inputs.includes("EXPLICIT") ? "got it" : "assigned");
        };
        faux.setResponses([
            fauxAssistantMessage(fauxToolCall("subagent", {
                context: mode, name: "helper", task: "CHILD_TASK",
            }), { stopReason: "toolUse" }), ...Array<FauxResponseFactory>(8).fill(respond),
        ]);
        const topic = randomUUID();
        let offset = 0n;
        const projection = new PartitionProjection(pool, topic, 0, 0n);
        const scheduler = await startWakeScheduler({ databaseUrl, secret: "test", kafkaTopic: topic });
        const errors: unknown[] = [];
        const worker = startSessionWorker({
            pool, models, agent: { model: model("one") }, secret: "test", maxSessions: 1, leaseMs: 5_000,
            schedulerUrl: `ws://127.0.0.1:${scheduler.port}/worker`, onError: e => errors.push(e),
            kafka: {
                topic, async disconnect() {}, async *readSession() { throw new Error("Unexpected draft"); },
                async publish(record) {
                    const current = offset++;
                    await projection.apply([{ offset: current, record }]);
                    return { partition: 0, offset: current };
                },
            },
        });
        try {
            await turns.configure(address, { model: model("one"), workspace });
            const root = await mailbox.accept(address, input);
            await expect.poll(() => childRequests).toEqual(["one"]);
            await expect.poll(() => mailbox.status(address, root.id)).toMatchObject({ submissionStatus: "done" });
            const getTurn = async () => (await pool.query("SELECT id,state,lease_id FROM pma_platform.turns")).rows;
            const running = await getTurn();
            expect(running).toEqual([{ id: expect.any(String), state: "running", lease_id: expect.any(String) }]);
            const agents = await pool.query("SELECT conversation_id FROM pma_platform.user_or_agent_messages WHERE source='agent'");
            const recipient = { ...address, conversationId: Number(agents.rows[0].conversation_id) as typeof ROOT_CONVERSATION_ID };
            expect(recipient.conversationId).toBeGreaterThan(1);
            await expect(turns.configure(recipient, { model: model("three"), workspace })).rejects.toThrow("physical Session");
            await turns.configure(recipient, { model: model("three"), instructions: "Run as helper" });
            await turns.configure(address, { model: model("two"), thinkingLevel: "low" });
            child.release(fauxAssistantMessage(fauxToolCall("send_message", {
                target: "parent", mode: "followUp", message: "EXPLICIT",
            }), { stopReason: "toolUse" }));
            await expect.poll(() => rootRequests).toEqual(["one", "two"]);
            await expect.poll(() => childRequests).toEqual(["one", "one"]);
            expect(await getTurn()).toEqual(running);
            expect(worker.stats.claims).toBe(1);
            finish.release(fauxAssistantMessage("PRIVATE_FINAL"));
            await expect.poll(() => worker.activeSessions).toBe(0);
            const again = await mailbox.accept(recipient, { ...input, mode: "followUp", requestKey: "again", content: "AGAIN" });
            await expect.poll(() => mailbox.status(recipient, again.id)).toMatchObject({ submissionStatus: "done" });
            await expect.poll(() => worker.activeSessions).toBe(0);
            expect(worker.stats.warmHarnessHits).toBe(1);
            expect(rootRequests).toEqual(["one", "two"]);
            expect(childRequests).toEqual(["one", "one", "three"]);
            const q = new SessionQueries(pool, address.sessionId);
            expect((await readConversationDocument(q, recipient.conversationId, "pi.agent"))?.value)
                .toMatchObject({ model: model("three"), cwd: workspace.cwd, instructions: "Run as helper" });
            expect((await readConversationDocument(q, recipient.conversationId, "pma.agent"))?.value)
                .toMatchObject({ name: "helper", parentConversationId: ROOT_CONVERSATION_ID });
            expect((await readConversationDocument(q, address.conversationId, "pi.agent"))?.value)
                .toMatchObject({ model: model("two"), thinkingLevel: "low" });
            expect((await pool.query("SELECT source,state FROM pma_platform.user_or_agent_messages ORDER BY position")).rows)
                .toEqual(["user","agent","agent","user"].map(source => ({ source, state: "handed_off" })));
            expect(errors).toEqual([]);
        } finally {
            child.release(fauxAssistantMessage("released"));
            finish.release(fauxAssistantMessage("released"));
            await worker.stop(1_000);
            await scheduler.close();
        }
    }, 10_000);

    it("applies the model per run and keeps the workspace until the next Turn", async () => {
        const address = target();
        const workspaceA = { workspaceId: "workspace-a", cwd: "/workspace/a", sandboxType: "cube" };
        const workspaceB = { workspaceId: "workspace-b", cwd: "/workspace/b", sandboxType: "boxlite" };
        const modelA = { provider: "faux", modelId: "model-a" };
        const modelB = { provider: "faux", modelId: "model-b" };
        const faux = fauxProvider({ models: [{ id: modelA.modelId }, { id: modelB.modelId }], tokensPerSecond: 1_000_000 });
        const models = createModels();
        models.setProvider(faux.provider);
        const seenModels: string[] = [];
        let firstAnswer!: (answer: AssistantMessage) => void;
        let followUpAnswer!: (answer: AssistantMessage) => void;
        const firstGate = new Promise<AssistantMessage>((resolve) => { firstAnswer = resolve; });
        const followUpGate = new Promise<AssistantMessage>((resolve) => { followUpAnswer = resolve; });
        faux.setResponses([firstGate, followUpGate, Promise.resolve(fauxAssistantMessage("Steer done")),
            Promise.resolve(fauxAssistantMessage("Next Turn"))]
            .map((reply) => (_request, _options, _state, model) => { seenModels.push(model.id); return reply; }));

        const scheduler = await startWakeScheduler({ databaseUrl, secret: "test" });
        const errors: unknown[] = [];
        const worker = startSessionWorker({
            pool, models, agent: { model: modelA }, secret: "test", maxSessions: 1, leaseMs: 3_000,
            schedulerUrl: `ws://127.0.0.1:${scheduler.port}/worker`, onError: (error) => errors.push(error),
        });
        const savedTurns = async () => (await pool.query(`
            SELECT id,state,workspace_snapshot FROM pma_platform.turns ORDER BY created_at
        `)).rows;
        const cwd = async () => (await readConversationDocument(
            new SessionQueries(pool, address.sessionId), address.conversationId, "pi.agent",
        ))?.value.cwd;
        try {
            await turns.configure(address, { model: modelA, workspace: workspaceA });
            const opening = await mailbox.accept(address, input);
            await expect.poll(() => seenModels).toEqual([modelA.modelId]);
            const [original] = await savedTurns();
            expect(original).toMatchObject({ state: "running", workspace_snapshot: workspaceA });
            await turns.configure(address, { model: modelB, workspace: workspaceB });
            const followUp = await mailbox.accept(address, { ...input, requestKey: "follow", mode: "followUp" });
            firstAnswer(fauxAssistantMessage("First native run"));
            await expect.poll(() => seenModels).toEqual([modelA.modelId, modelB.modelId]);
            expect(await cwd()).toBe(workspaceA.cwd);
            const next = await mailbox.accept(address, { ...input, requestKey: "next", mode: "steer" });
            expect(await mailbox.status(address, opening.id)).toMatchObject({ submissionStatus: "done" });
            expect(await mailbox.status(address, followUp.id)).toMatchObject({ submissionStatus: "placed" });
            expect(await savedTurns()).toEqual([original]);
            followUpAnswer(fauxAssistantMessage("Follow-up done"));
            await expect.poll(() => worker.activeSessions).toBe(0);
            expect(seenModels).toEqual([modelA.modelId, modelB.modelId, modelB.modelId]);
            expect(await savedTurns()).toEqual([{ ...original, state: "completed" }]);
            await mailbox.accept(address, { ...input, requestKey: "later" });
            await expect.poll(() => seenModels).toEqual([modelA.modelId, modelB.modelId, modelB.modelId, modelB.modelId]);
            expect(await cwd()).toBe(workspaceB.cwd);
            await expect.poll(async () => (await savedTurns()).map(({ state, workspace_snapshot }) =>
                [state, workspace_snapshot])).toEqual([
                ["completed", workspaceA], ["completed", workspaceB],
            ]);
            expect(await mailbox.status(address, next.id)).toMatchObject({ submissionStatus: "done" });
            await expect.poll(() => worker.activeSessions).toBe(0);
            expect(errors).toEqual([]);
        } finally {
            firstAnswer(fauxAssistantMessage("Released"));
            followUpAnswer(fauxAssistantMessage("Released"));
            await worker.stop(1_000);
            await scheduler.close();
        }
    });
});
