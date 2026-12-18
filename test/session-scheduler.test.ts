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
import { type ConversationId, type TaskId, createRegistry, defineExtension, defineTool, Harness, LiveDoc, ROOT_CONVERSATION_ID } from "@earendil-works/pi-durable";
import { Client, Pool } from "pg";
import { Type } from "typebox";
import { WebSocket } from "ws";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
    createPlatformMailDelivery,
    listAgents,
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
import { echoAgentOperation, openHarness } from "./fixtures/harness.ts";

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

    it("sends member hints after admission and claim on the separate notifier connection", async () => {
        const listener = new Client({ connectionString: databaseUrl });
        const hint = new SessionWakeNotifier({ connectionString: databaseUrl, application_name: "member-hints" });
        const box = new PlatformMailbox(pool, hint);
        const leases = new SessionLeases(pool, 30_000, hint, "members");
        const root = target(), child = target();
        const received: number[] = [];
        try {
            await turns.configure(root, defaultConfiguration);
            await turns.configure(child, defaultConfiguration);
            await pool.query("INSERT INTO pma_platform.agent_links VALUES ($1,$2,$2,1,'child')", [child.sessionId, root.sessionId]);
            await listener.connect();
            listener.on("notification", ({ payload, processId }) => {
                if (payload === child.sessionId + ":" + root.sessionId) received.push(processId);
            });
            await listener.query("LISTEN pma_session_changed");
            await box.accept(child, input);
            await expect.poll(() => received.length).toBe(1);
            const { rows: [sender] } = await pool.query(
                "SELECT pid FROM pg_stat_activity WHERE datname=current_database() AND application_name='member-hints'",
            );
            await box.accept(child, input);
            expect((await leases.claimNext())?.sessionId).toBe(child.sessionId);
            await hint.close();
            await expect.poll(() => received).toEqual([sender.pid, sender.pid]);
        } finally {
            await hint.close();
            await listener.end();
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

    it("allows scheduled mail to open an idle Conversation", async () => {
        const address = target();
        await turns.configure(address, defaultConfiguration);
        const opened = await mailbox.accept(address, {
            source: "schedule", senderId: "source", requestKey: "first", mode: "followUp", content: "First message",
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

    it("retires legacy draft pointers without changing document identity or projection progress", async () => {
        const schema = async () => (await pool.query(`
            SELECT to_regclass('pi_durable.documents_with_live_drafts') AS idx,
                EXISTS (SELECT FROM pg_attribute WHERE attrelid='pi_durable.documents'::regclass
                    AND attname='kafka_draft_start' AND NOT attisdropped) AS pointer
        `)).rows[0];
        expect(await schema()).toEqual({ idx: null, pointer: false });
        const sessionId = randomUUID(), topic = randomUUID();
        await pool.query(`
            ALTER TABLE pi_durable.documents ADD COLUMN kafka_draft_start jsonb;
            CREATE INDEX documents_with_live_drafts ON pi_durable.documents(session_id) WHERE kafka_draft_start IS NOT NULL;
        `);
        await pool.query(`
            INSERT INTO pi_durable.documents
              (session_id,id,kind,family,key_value,scope_kind,owner_id,created_at,record,kafka_draft_start)
            VALUES ($1,2,'"pi.live"',false,'""','conversation',1,1,'{"id":2}','{"offset":"10","epoch":"1","seq":7}')
        `, [sessionId]);
        await pool.query("INSERT INTO pi_durable.projection_offsets VALUES ($1,0,20)", [topic]);
        await migratePostgres(pool);
        await migratePostgres(pool);
        expect(await schema()).toEqual({ idx: null, pointer: false });
        expect((await pool.query("SELECT record FROM pi_durable.documents WHERE session_id=$1 AND id=2", [sessionId])).rows)
            .toEqual([{ record: '{"id":2}' }]);
        expect((await pool.query("SELECT next_offset FROM pi_durable.projection_offsets WHERE topic=$1", [topic])).rows)
            .toEqual([{ next_offset: "20" }]);
    });

    it("installs the same partial history indexes on clean and upgraded databases only once", async () => {
        const keys = {
            conversations_by_owner_conversation: "(session_id, owner_conversation_id, id) WHERE (owner_conversation_id IS NOT NULL)",
            conversations_by_owner_task: "(session_id, owner_task_id, id) WHERE (owner_task_id IS NOT NULL)",
            entries_by_conversation: "(session_id, conversation_id, id DESC) WHERE (conversation_id <> 1)",
            submissions_by_conversation: "(session_id, conversation_id, id) WHERE (conversation_id <> 1)",
            submissions_by_status: "(session_id, status, id) WHERE (status <> 'done'::text)",
            document_revisions_by_kind: "(session_id, document_id, seq DESC) WHERE (kind = 'base'::text)",
        };
        const indexes = async () => (await pool.query<{ name: keyof typeof keys; oid: number; definition: string }>(`
            SELECT c.relname AS name, c.oid, pg_get_indexdef(c.oid) AS definition
            FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid
            WHERE c.relnamespace='pi_durable'::regnamespace AND i.indisvalid
              AND c.relname=ANY($1) ORDER BY c.relname
        `, [Object.keys(keys)])).rows;
        const fresh = await indexes();
        expect(fresh).toHaveLength(6);
        for (const row of fresh) expect(row.definition).toContain(keys[row.name]);

        await pool.query(`
            DROP INDEX pi_durable.conversations_by_owner_conversation, pi_durable.conversations_by_owner_task,
                pi_durable.entries_by_conversation, pi_durable.submissions_by_conversation,
                pi_durable.submissions_by_status, pi_durable.document_revisions_by_kind;
            CREATE INDEX conversations_by_owner_conversation ON pi_durable.conversations(session_id,owner_conversation_id,id);
            CREATE INDEX conversations_by_owner_task ON pi_durable.conversations(session_id,owner_task_id,id);
            CREATE INDEX entries_by_conversation ON pi_durable.entries(session_id,conversation_id,id DESC);
            CREATE INDEX submissions_by_conversation ON pi_durable.submissions(session_id,conversation_id,id);
            CREATE INDEX submissions_by_status ON pi_durable.submissions(session_id,status,id);
            CREATE INDEX document_revisions_by_kind ON pi_durable.document_revisions(session_id,document_id,kind,seq DESC);
        `);
        await migratePostgres(pool);
        const upgraded = await indexes();
        expect(upgraded.map(row => row.definition)).toEqual(fresh.map(row => row.definition));
        await Promise.all([migratePostgres(pool), migratePostgres(pool)]);
        expect(await indexes()).toEqual(upgraded);
    });

    it("keeps only the active Task index on fresh and upgraded databases without losing history", async () => {
        const indexes = async () => (await pool.query(`
            SELECT c.relname, c.oid, i.indisprimary, i.indisvalid, pg_get_indexdef(c.oid) AS definition
            FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid
            WHERE i.indrelid='pi_durable.tasks'::regclass ORDER BY c.relname
        `)).rows;
        const fresh = await indexes();
        expect(fresh).toMatchObject([
            { relname: "tasks_active", indisprimary: false, indisvalid: true },
            { relname: "tasks_pkey", indisprimary: true, indisvalid: true },
        ]);
        expect(fresh[0].definition).toContain("(session_id, status, id) WHERE (status <> 'terminal'");
        expect(fresh[1].definition).toContain("(session_id, id)");

        await pool.query(`
            DROP INDEX pi_durable.tasks_active;
            CREATE INDEX tasks_by_status ON pi_durable.tasks(session_id, status, id);
            CREATE INDEX tasks_by_conversation ON pi_durable.tasks(session_id, conversation_id, id);
            CREATE INDEX tasks_by_kind ON pi_durable.tasks(session_id, kind, id);
            CREATE INDEX tasks_by_abort_requested ON pi_durable.tasks(session_id, abort_requested, id);
            CREATE INDEX tasks_by_background ON pi_durable.tasks(session_id, background, id);
        `);
        const session = randomUUID();
        const other = 2 as ConversationId;
        const storage = await PostgresStorage.open(pool, session);
        const job = { kind: "test.job", version: 1, input: {}, background: false, abortRequested: false };
        const live = { ...job, id: 3 as TaskId<null>, conversationId: ROOT_CONVERSATION_ID };
        const done = { ...job, id: 4 as TaskId<null>, conversationId: other, background: true, abortRequested: true };
        await commitWrites(storage, [
            { type: "conversation", value: { id: ROOT_CONVERSATION_ID } },
            { type: "conversation", value: { id: other } },
            { type: "task", value: { ...live, state: { status: "pending", checkpoint: {} } } },
            { type: "task", value: { ...done, state: { status: "terminal", outcome: { status: "completed", result: null } } } },
        ], context);
        await storage.close(context);
        const tasks = async () => (await pool.query("SELECT * FROM pi_durable.tasks ORDER BY id")).rows;
        const before = await tasks();
        expect(before).toHaveLength(2);
        await migratePostgres(pool);
        const upgraded = await indexes();
        expect(upgraded.map(i => i.definition)).toEqual(fresh.map(i => i.definition));
        expect(upgraded[1].oid).toBe(fresh[1].oid);

        await pool.query("CREATE INDEX tasks_by_kind ON pi_durable.tasks(session_id, kind, id)");
        await Promise.all([migratePostgres(pool), migratePostgres(pool)]);
        expect(await indexes()).toEqual(upgraded);
        expect(await tasks()).toEqual(before);
        const reopened = await PostgresStorage.open(pool, session);
        try {
            expect((await reopened.scanTasks({ status: "pending" }, 10, undefined, context)).items).toMatchObject([live]);
            expect((await reopened.scanTasks({
                status: "terminal", conversationId: other, kind: "test.job", abortRequested: true, background: true,
            }, 10, undefined, context)).items).toMatchObject([done]);
        } finally {
            await reopened.close(context);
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

    it.each(["topic", undefined])("keeps scanning after a competing claim with Kafka topic %s", async topic => {
        for (let i = 0; i < 8; i++) await admit(target());
        const slow = new Pool({ connectionString: databaseUrl, max: 1, application_name: "delayed-claim" });
        const gate = await pool.connect();
        const key = Math.floor(Math.random() * 1_000_000_000);
        // Pause the scan inside its snapshot, before locking the first candidate.
        const { rows: [fn] } = await pool.query(`
            SELECT pg_get_functiondef('pma_platform.claim_turns(integer,uuid[],uuid,text,bigint)'::regprocedure) AS sql
        `);
        const limit = "SKIP LOCKED LIMIT capacity-cardinality(chosen)";
        await pool.query(fn.sql.replace(limit, () => limit + ` OFFSET CASE WHEN current_setting('application_name')='delayed-claim'
            THEN (SELECT 0 FROM pg_advisory_xact_lock(${key})) ELSE 0 END`));
        try {
            await gate.query("SELECT pg_advisory_lock($1)", [key]);
            const delayed = new SessionLeases(slow, 30000, undefined, topic).claimBatch(4);
            let first;
            try {
                await expect.poll(async () => (await pool.query(
                    "SELECT FROM pg_locks WHERE locktype='advisory' AND objid=$1 AND NOT granted", [key],
                )).rowCount).toBe(1);
                first = await new SessionLeases(pool, 30000, undefined, topic).claimBatch(4);
            } finally {
                await gate.query("SELECT pg_advisory_unlock($1)", [key]);
            }
            const second = await delayed;
            expect(new Set([...first, ...second].map(c => c.sessionId)).size).toBe(8);
        } finally {
            gate.release();
            await slow.end();
        }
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
            socket.send("claimed:1:" + claimed.map((lease) => lease.sessionId + "@" + lease.epoch).join(","));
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
        const workspace = { workspaceId: "workspace-a", cwd: "/workspace/a" };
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

    it("keeps SDK Conversations usable but refuses non-root mail, settings and platform tools", async () => {
        const address = target();
        const boot = await openHarness(await PostgresStorage.open(pool, address.sessionId), { subagents: echoAgentOperation });
        const model = boot.faux.getModel();
        const agent = { model: { provider: model.provider, modelId: model.id } };
        const child = await boot.harness.createConversation({ ownership: { kind: "ownerless" }, agent }, context);
        const other = { ...address, conversationId: child.id };
        try {
            await expect(turns.configure(other, agent)).rejects.toThrow("Session root");
            await expect(mailbox.accept(other, input)).rejects.toThrow("Session root");
            await expect(mailbox.status(other, randomUUID())).rejects.toThrow("Session root");
            const results: boolean[] = [];
            boot.faux.setResponses([
                fauxAssistantMessage([
                    fauxToolCall("subagent", { task: "test", context: "fresh" }),
                    fauxToolCall("send_message", { target: "main", mode: "steer", message: "x" }),
                ], { stopReason: "toolUse" }),
                ({ messages }) => {
                    for (const m of messages) if (m.role === "toolResult") results.push(m.isError);
                    return fauxAssistantMessage("done");
                },
            ]);
            const submitted = await child.submit({ type: "input", content: "native only" }, context);
            expect((await submitted.wait(context)).status).toBe("done");
            expect(results).toEqual([true, true]);
            expect((await pool.query("SELECT FROM pma_platform.user_or_agent_messages")).rowCount).toBe(0);
        } finally {
            await boot.harness.close(context);
        }
    });

    it("isolates a reserved child assignment from its parent even across takeover", async () => {
        const parent = target(), child = target();
        const first = await admit(child);
        const leases = new SessionLeases(pool, 30_000);
        const prior = (await leases.claimNext())!;
        await mailbox.reserveSession(child.sessionId, prior, false);
        const next = await admit(parent);
        expect(await leases.expire(prior)).toBe(true);
        const claims = await leases.claimBatch(2, [], parent.sessionId);
        expect(claims.map(c => c.sessionId)).toEqual([parent.sessionId, child.sessionId]);
        expect(claims[1].turn.id).toBe(prior.turn.id);
        expect((await mailbox.reserveSession(child.sessionId, claims[1], false)).map(m => m.id)).toEqual([first.id]);
        expect((await mailbox.reserveSession(parent.sessionId, claims[0], false)).map(m => m.id)).toEqual([next.id]);
    });

    it("excludes direct and wrong-topic claimants before the first projection", async () => {
        const a = target();
        await admit(a);
        const kafka = new SessionLeases(pool, 30_000, wake, "primary");
        const first = (await kafka.claimNext())!;
        await expect(PostgresStorage.open(pool, a.sessionId, {
            sessionId: a.sessionId, epoch: first.epoch, leaseId: first.leaseId,
        })).rejects.toThrow("Kafka Projector");
        await kafka.expire(first);
        expect(await new SessionLeases(pool, 30_000).claimNext()).toBeUndefined();
        await pool.query("SELECT pma_platform.expire_turn_leases(128)");
        await new PartitionProjection(pool, "primary", 0, 0n).apply([
            { offset: 0n, record: { kind: "fence", sessionId: a.sessionId, epoch: "2" } },
        ]);
        expect(await new SessionLeases(pool, 30_000, wake, "other").claimNext()).toBeUndefined();
        expect(await kafka.claimNext()).toMatchObject({ epoch: "2", turn: { id: first.turn.id } });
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
            ON pma_platform.user_or_agent_messages (session_id) WHERE state='sending'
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

    it.each(["catch up", "stop"])("pauses before a model request on unprojected growth and can %s", async action => {
        const address = target();
        const mail = await admit(address);
        const topic = randomUUID();
        const scheduler = await startWakeScheduler({ databaseUrl, secret: "test", pollMs: 50, kafkaTopic: topic });
        const projection = new PartitionProjection(pool, topic, 0, 0n);
        const models = createModels();
        const faux = fauxProvider({ tokensPerSecond: 1_000_000 });
        const respond = vi.fn(() => fauxAssistantMessage("answer"));
        faux.setResponses([respond]);
        models.setProvider(faux.provider);
        const records: import("../src/postgres-projector.ts").ProjectionRecord[] = [];
        let projected = false, chain = Promise.resolve();
        const errors: unknown[] = [];
        const worker = startSessionWorker({
            pool, models, agent: defaultConfiguration, secret: "test", maxSessions: 1, leaseMs: 1500,
            viewGrowthLimitBytes: 8 * 1024 * 1024,
            schedulerUrl: `ws://127.0.0.1:${scheduler.port}/worker`, onError: e => errors.push(e),
            kafka: {
                topic, async disconnect() {},
                async publish(record) {
                    const offset = BigInt(records.length);
                    const r = {record, offset};
                    records.push(r);
                    if (projected) await (chain = chain.then(() => projection.apply([r])));
                    return { offset, partition: 0, bytes: 3 * 1024 * 1024 };
                },
            },
        });
        try {
            await expect.poll(() => worker.stats.storageWaiting).toBe(1);
            const identity = async () => (await pool.query("SELECT id,lease_id FROM pma_platform.turns WHERE state='running'")).rows[0];
            const original = await identity();
            await expect.poll(() => worker.stats.refreshSkips, {timeout:4000}).toBeGreaterThan(0);
            expect(respond).not.toHaveBeenCalled();
            expect(await identity()).toEqual(original);
            if (action === "stop") {
                expect(await turns.requestStop(address.sessionId,original.id)).toBe("requested");
                await expect.poll(() => worker.stats.storageWaiting).toBe(0);
            }
            const prefix = records.slice();
            chain = chain.then(() => projection.apply(prefix));
            projected = true;
            await chain;
            await expect.poll(() => worker.activeSessions, {timeout: 5500}).toBe(0);
            expect(respond).toHaveBeenCalledTimes(action === "stop" ? 0 : 1);
            expect(worker.stats.storageWaiting).toBe(0);
            if (action !== "stop") expect(worker.stats.storageRefreshes).toBeGreaterThan(0);
            expect((await mailbox.status(address, mail.id))?.submissionStatus).toBe(action === "stop" ? "unanswered" : "done");
            expect(errors).toEqual([]);
        } finally {
            await worker.stop(500);
            await scheduler.close();
        }
    }, 12_000);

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
            viewGrowthLimitBytes: 128 * 1024 * 1024,
            schedulerUrl: `ws://127.0.0.1:${scheduler.port}/worker`, onError: error => errors.push(error),
            kafka: {
                topic, async disconnect() {},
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

    it("migrates desired models and keeps an already queued Turn's workspace", async () => {
        const address = target();
        const workspace = { workspaceId: "w", cwd: "/workspace/src" };
        await turns.configure(address, { ...defaultConfiguration, workspace });
        await mailbox.accept(address, input);
        const id = await activeTurnId(address.sessionId);
        await pool.query(`
            ALTER TABLE pma_platform.sessions RENAME COLUMN desired_agent TO desired_model;
            UPDATE pma_platform.sessions SET desired_model=desired_model->'model';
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

    it.each(["branch", "fresh"])("runs A, its %s child and A again using only one Worker slot", async mode => {
        const a = target();
        const workspace = { workspaceId: "w", cwd: "/workspace/test" };
        const faux = fauxProvider({ tokensPerSecond: 1_000_000 });
        const models = createModels();
        models.setProvider(faux.provider);
        const requests: string[] = [];
        const respond = (next: AssistantMessage): FauxResponseFactory => ({ messages }) => {
            requests.push(JSON.stringify(messages));
            return next;
        };
        faux.setResponses([
            respond(fauxAssistantMessage(fauxToolCall("subagent", {
                context: mode, name: "helper", task: "CHILD_JOB",
            }), { stopReason: "toolUse" })),
            respond(fauxAssistantMessage(fauxToolCall("send_message", {
                target: "helper", mode: "steer", message: "EXTRA_INPUT",
            }), { stopReason: "toolUse" })),
            respond(fauxAssistantMessage("PARENT_FINISHED")),
            respond(fauxAssistantMessage(fauxToolCall("send_message", {
                target: "parent", mode: "followUp", message: "EXPLICIT_REPLY",
            }), { stopReason: "toolUse" })),
            respond(fauxAssistantMessage("PRIVATE_FINAL")),
            respond(fauxAssistantMessage("ACK")),
        ]);
        const scheduler = await startWakeScheduler({ databaseUrl, secret: "test", pollMs: 100 });
        const errors: unknown[] = [];
        const worker = startSessionWorker({
            pool, models, agent: defaultConfiguration, secret: "test", maxSessions: 1, leaseMs: 10_000,
            schedulerUrl: `ws://127.0.0.1:${scheduler.port}/worker`, onError: e => errors.push(e),
        });
        try {
            await turns.configure(a, { ...defaultConfiguration, workspace, thinkingLevel: "low" });
            await mailbox.accept(a, { ...input, content: "PARENT_INPUT" });
            await expect.poll(() => requests.length, { timeout: 6_000 }).toBe(6);
            await expect.poll(() => worker.activeSessions).toBe(0);
            expect(errors).toEqual([]);
            const agents = await listAgents(pool, a.sessionId);
            expect(agents).toHaveLength(1);
            const [b] = agents;
            expect(b.sessionId).not.toBe(a.sessionId);
            expect(b.forkEntryId !== null).toBe(mode === "branch");
            expect(requests[1]).toContain("Created helper");
            expect(requests[2]).toContain("Message delivered to the mailbox of helper");
            expect(requests[3].includes("PARENT_INPUT")).toBe(mode === "branch");
            expect(requests[3]).toContain("CHILD_JOB");
            expect(requests[3]).not.toContain("PARENT_FINISHED");
            expect(requests[3]).not.toContain("EXTRA_INPUT");
            expect(requests[4]).toContain("EXTRA_INPUT");
            expect(requests[5]).toContain("EXPLICIT_REPLY");
            expect(requests[5]).not.toContain("PRIVATE_FINAL");
            const rows = (await pool.query("SELECT session_id,state,workspace_snapshot FROM pma_platform.turns ORDER BY created_at")).rows;
            expect(rows).toEqual([a.sessionId,b.sessionId,a.sessionId].map(session_id =>
                ({ session_id, state: "completed", workspace_snapshot: workspace })));
            const doc = await readConversationDocument(new SessionQueries(pool,b.sessionId),ROOT_CONVERSATION_ID,"pi.agent");
            expect(doc?.value).toMatchObject({ cwd: workspace.cwd, thinkingLevel: "low", instructions: expect.stringContaining("subagent") });
            expect((await pool.query("SELECT DISTINCT conversation_id FROM pi_durable.submissions")).rows).toEqual([{conversation_id:"1"}]);
        } finally {
            await worker.stop(1_000);
            await scheduler.close();
        }
    }, 10_000);

    it("applies the model per run and keeps the workspace until the next Turn", async () => {
        const address = target();
        const workspaceA = { workspaceId: "workspace-a", cwd: "/workspace/a" };
        const workspaceB = { workspaceId: "workspace-b", cwd: "/workspace/b" };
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
