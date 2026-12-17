import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { setTimeout as delay } from "node:timers/promises";
import { createModels } from "@earendil-works/pi-ai/models";
import { fauxAssistantMessage, fauxProvider, fauxToolCall } from "@earendil-works/pi-ai/providers/faux";
import { defineExtension, defineTool, ROOT_CONVERSATION_ID } from "@earendil-works/pi-durable";
import { Pool } from "pg";
import { Type } from "typebox";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { WebSocket, WebSocketServer } from "ws";
import { migratePostgres, PlatformMailbox, PlatformTurns, SessionLeases, startSessionWorker, startWakeScheduler } from "../src/index.ts";
import { pendingKafkaFences } from "../src/session-leases.ts";
import { startFencePublisher } from "../src/fence-publisher.ts";
import type { KafkaWriter } from "../src/kafka-writer.ts";
import { PartitionProjection, type ProjectionRecord } from "../src/postgres-projector.ts";

const connectionString = process.env.PMA_TEST_DATABASE_URL;
const target = () => ({ sessionId: randomUUID(), conversationId: ROOT_CONVERSATION_ID });
const agent = { model: { provider: "faux", modelId: "faux-1" } };
const secret = "test";

describe.skipIf(!connectionString)("scheduling progress", () => {
    let admin: Pool, pool: Pool, database: string, databaseUrl: string;
    async function admit(address: ReturnType<typeof target>) {
        await new PlatformTurns(pool).configure(address, agent);
        return new PlatformMailbox(pool).accept(address, {
            source: "user", senderId: "alice", requestKey: "first", mode: "followUp", content: address.sessionId,
        });
    }
    beforeEach(async () => {
        admin = new Pool({ connectionString });
        database = "pma_liveness_" + randomUUID().replaceAll("-", "");
        await admin.query("CREATE DATABASE " + database);
        const url = new URL(connectionString!);
        url.pathname = "/" + database;
        databaseUrl = url.href;
        pool = new Pool({ connectionString: databaseUrl });
        await migratePostgres(pool);
    });
    afterEach(async () => {
        await pool.end();
        await admin.query("DROP DATABASE " + database);
        await admin.end();
    });

    function connect(port: number, autoPong = true) {
        return new WebSocket("ws://127.0.0.1:" + port + "/worker", {
            headers: { Authorization: "Bearer " + secret }, autoPong,
        });
    }

    it.each(["stop", "lost settlement hint"])("checks after registration and handles %s", async scenario => {
        const address = target();
        await admit(address);
        const server = new WebSocketServer({ host: "127.0.0.1", port: 0 });
        await once(server, "listening");
        const info = server.address();
        if (!info || typeof info === "string") throw Error("Expected TCP port");
        const joined = once(server, "connection");
        const scan = vi.spyOn(PlatformMailbox.prototype, "pendingWork");
        const state = vi.spyOn(PlatformTurns.prototype, "leaseState");
        const claims = vi.spyOn(pool, "query");
        const models = createModels(), faux = fauxProvider({ tokensPerSecond: 100000 });
        models.setProvider(faux.provider);
        faux.setResponses([fauxAssistantMessage("done")]);
        const errors: unknown[] = [];
        const worker = startSessionWorker({
            pool, models, agent, secret, maxSessions: 1, leaseMs: 30_000,
            schedulerUrl: "ws://127.0.0.1:" + info.port + "/worker", onError: error => errors.push(error),
        });
        try {
            const [peer] = await joined as [WebSocket];
            expect(String((await once(peer, "message"))[0])).toBe("ready:1");
            peer.send("wake");
            const claim = String((await once(peer, "message"))[0]);
            expect(claim).toBe("claimed:1:" + address.sessionId + "@1");
            expect(claims.mock.calls.map(([stmt]) => String(stmt))).toEqual([
                "SELECT * FROM pma_platform.claim_turns($1,$2,$3,$4,$5)",
            ]);
            peer.send("registered:2");
            const turns = new PlatformTurns(pool);
            if (scenario === "stop") {
                const turn = (await turns.active(address.sessionId))!;
                await turns.requestStop(address.sessionId, turn.id);
            }
            await delay(15);
            expect(scan).not.toHaveBeenCalled();
            expect(faux.state.callCount).toBe(0);
            peer.send("registered:1");
            await expect.poll(() => worker.activeSessions, { timeout: 2500 }).toBe(0);
            expect(scan).toHaveBeenCalledOnce();
            expect(state).toHaveBeenCalledOnce();
            expect(faux.state.callCount).toBe(scenario === "stop" ? 0 : 1);
            expect(await turns.active(address.sessionId)).toBeUndefined();
            expect(errors).toEqual([]);
        } finally {
            vi.restoreAllMocks();
            await worker.stop(500);
            await new Promise<void>(resolve => server.close(() => resolve()));
        }
    });

    it("expires only the wake estimate even when A keeps answering pings", async () => {
        await admit(target());
        const scheduler = await startWakeScheduler({ databaseUrl, secret, pollMs: 60_000, claimTimeoutMs: 120, heartbeatMs: 40 });
        const a = connect(scheduler.port), b = connect(scheduler.port);
        try {
            await Promise.all([once(a, "open"), once(b, "open")]);
            a.send("ready:8");
            expect(String((await once(a, "message"))[0])).toBe("wake");
            const wakes: string[] = [];
            b.on("message", (frame) => wakes.push(frame.toString()));
            b.send("ready:8");
            await delay(40);
            expect(wakes).toEqual([]);
            await expect.poll(() => wakes).toEqual(["wake"]);
            expect(a.readyState).toBe(WebSocket.OPEN);
            const leases = new SessionLeases(pool, 30_000);
            const winner = await leases.claimNext();
            expect(winner).toBeDefined();
            expect(await leases.claimNext()).toBeUndefined();
            a.send("claimed:1:");
            b.send("claimed:1:" + winner!.sessionId + "@" + winner!.epoch);
        } finally {
            a.terminate();
            b.terminate();
            await scheduler.close();
        }
    });

    it("rolls back a stalled single-statement claim and releases its locks", async () => {
        const address = target();
        await admit(address);
        const slow = new Pool({ connectionString: databaseUrl, statement_timeout: 250, application_name: "stalled" });
        const gate = await pool.connect();
        const key = Math.floor(Math.random() * 1_000_000_000);
        await pool.query(`
            CREATE FUNCTION block_claim() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN PERFORM pg_advisory_xact_lock(${key}); RETURN NEW; END $$;
            CREATE TRIGGER stall BEFORE UPDATE OF state ON pma_platform.turns
            FOR EACH ROW WHEN (current_setting('application_name')='stalled') EXECUTE FUNCTION block_claim()
        `);
        try {
            await gate.query("SELECT pg_advisory_lock($1)", [key]);
            const failed = expect(new SessionLeases(slow, 30000, undefined, "topic").claimNext())
                .rejects.toMatchObject({ code: "57014" });
            await expect.poll(async () => (await pool.query(
                "SELECT FROM pg_locks WHERE locktype='advisory' AND objid=$1 AND NOT granted", [key],
            )).rowCount).toBe(1);
            const leases = new SessionLeases(pool, 30_000, undefined, "topic");
            expect(await leases.claimNext()).toBeUndefined();
            await failed;
            expect((await pool.query("SELECT FROM pi_durable.sessions")).rowCount).toBe(0);
            expect((await leases.claimNext())?.sessionId).toBe(address.sessionId);
        } finally {
            await gate.query("SELECT pg_advisory_unlock($1)", [key]);
            gate.release();
            await slow.end();
        }
    });

    it("removes a silent socket and keeps same-epoch hints routed during reconnect", async () => {
        const scheduler = await startWakeScheduler({ databaseUrl, secret, heartbeatMs: 60 });
        const silent = connect(scheduler.port, false), current = connect(scheduler.port), old = connect(scheduler.port);
        const id = randomUUID();
        try {
            await Promise.all([once(silent, "open"), once(current, "open"), once(old, "open")]);
            const closed = once(silent, "close");
            silent.send("ready:1");
            await expect.poll(() => scheduler.listening).toBe(true);
            for (const socket of [current, old]) {
                socket.send("owned:42:" + id + "@7");
                expect(String((await once(socket, "message"))[0])).toBe("registered:42");
            }
            const hint = once(current, "message");
            await pool.query("SELECT pg_notify('pma_turn_ready',$1)", [JSON.stringify([[id, 1]])]);
            expect(String((await hint)[0])).toBe("mail:" + id + ":7:1");
            await closed;
            await expect.poll(() => scheduler.waitingWorkers).toBe(0);
            expect(current.readyState).toBe(WebSocket.OPEN);
        } finally {
            silent.terminate();
            current.terminate();
            old.terminate();
            await scheduler.close();
        }
    });

    it("scans past 128 reservations while the first ACK is delayed and retries the same epoch", async () => {
        await pool.query(`INSERT INTO pma_platform.session_fencing(session_id, epoch, epoch_reserved, storage_binding)
            SELECT gen_random_uuid(),7,true,'kafka:test' FROM generate_series(1,140)`);
        let unblock!: () => void;
        const blocked = new Promise<void>((resolve) => { unblock = resolve; });
        let active = 0, peak = 0;
        const attempts = new Map<string, string[]>();
        const publisher = startFencePublisher({ pool, refreshMs: 40, kafka: { topic: "test",
            async publish(record) {
                const first = attempts.size === 0;
                const epochs = attempts.get(record.sessionId) ?? [];
                epochs.push(record.epoch);
                attempts.set(record.sessionId, epochs);
                peak = Math.max(peak, ++active);
                if (first) await blocked;
                else await delay(5);
                active--;
                return { partition: 0, offset: 0n };
            },
        } });
        try {
            await expect.poll(() => attempts.size).toBe(140);
            await expect.poll(() => [...attempts.values()].at(-1)!.length).toBeGreaterThan(1);
            expect([...attempts.values()][0]).toEqual(["8"]);
            expect(new Set([...attempts.values()].flat())).toEqual(new Set(["8"]));
            expect(peak).toBeLessThanOrEqual(128);
        } finally {
            unblock();
            await publisher.close();
        }
    });

    it("retires a hung publisher and leaves the same fence available after restart", async () => {
        const sessionId = randomUUID();
        await pool.query("INSERT INTO pma_platform.session_fencing(session_id,epoch_reserved,storage_binding) VALUES ($1,true,'kafka:test')", [sessionId]);
        const onTimeout = vi.fn();
        const send = vi.fn(async () => new Promise<never>(() => {}));
        const hung = startFencePublisher({ pool, kafka: { topic: "test", publish: send }, refreshMs: 10, ackTimeoutMs: 60, onTimeout });
        try {
            await expect.poll(() => onTimeout.mock.calls.length).toBe(1);
            expect(send).toHaveBeenCalledTimes(1);
        } finally { await hung.close(); }
        const retry = vi.fn(async () => ({ partition: 0, offset: 1n }));
        const next = startFencePublisher({ pool, kafka: { topic: "test", publish: retry } });
        try {
            await expect.poll(() => retry.mock.calls.length).toBe(1);
            expect(retry).toHaveBeenCalledWith({ kind: "fence", sessionId, epoch: "2" });
        } finally { await next.close(); }
    });

    it("updates an existing renewal function without replacing a live lease", async () => {
        await admit(target());
        const leases = new SessionLeases(pool, 30_000);
        const [claim] = await leases.claimBatch(1);
        await pool.query(`
            CREATE OR REPLACE FUNCTION pma_platform.renew_worker_leases(
                ids uuid[], owners uuid[], generations bigint[], refresh boolean[], managed boolean[], binding text, ms bigint
            ) RETURNS TABLE(slot bigint, must_stop boolean, next_seq bigint, busy boolean)
            LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'old renewal'; END $$;
        `);
        await migratePostgres(pool);
        expect(await leases.renewWorker(claim, false)).toMatchObject({ busy: false, stop: false });
    });

    it("renews the unblocked leases together without extending a busy, stale or expired owner", async () => {
        const topic = randomUUID();
        const leases = new SessionLeases(pool, 30_000, undefined, topic);
        for (let i = 0; i < 6; i++) await admit(target());
        const [a,b,c,d,e,f] = await leases.claimBatch(6);
        const lock = await pool.connect();
        const before = async () => (await pool.query("SELECT lease_until FROM pma_platform.turns WHERE id=$1", [a.turn.id])).rows[0].lease_until;
        const previous = await before();
        try {
            await lock.query("BEGIN");
            await lock.query("SELECT FROM pma_platform.session_fencing WHERE session_id=$1 FOR UPDATE", [a.sessionId]);
            await pool.query("UPDATE pma_platform.session_fencing SET epoch_reserved=true WHERE session_id=$1", [c.sessionId]);
            await pool.query("UPDATE pma_platform.turns SET lease_until=now() WHERE id=$1", [d.turn.id]);
            await new PlatformTurns(pool).requestStop(e.sessionId, e.turn.id);
            const spy = vi.spyOn(pool, "query");
            const results = await Promise.all([a,b,c,d,e,{ ...f, leaseId: randomUUID() },{ ...b, epoch: "19" }].map(l => leases.renewWorker(l, true)));
            expect(spy.mock.calls.filter(([q]) => String(q).includes("renew_worker_leases"))).toHaveLength(1);
            spy.mockRestore();
            expect(results).toMatchObject([
                { busy: true, projection: undefined }, { busy: false, stop: false, projection: { lease: b } },
                undefined, undefined, { busy: false, stop: true }, undefined, undefined,
            ]);
            expect(await before()).toEqual(previous);
        } finally {
            await lock.query("ROLLBACK");
            lock.release();
        }
        expect(await leases.renewWorker(a, false)).toMatchObject({ busy: false, stop: false, projection: undefined });
        expect((await before()).getTime()).toBeGreaterThan(previous.getTime());
    });

    async function toolRace() {
        await admit(target());
        const leases = new SessionLeases(pool, 30_000, undefined, randomUUID());
        const [claim] = await leases.claimBatch(1);
        const { sessionId, turn, leaseId, epoch } = claim;
        const writer = await pool.connect(), other = await pool.connect();
        const begin = async () => {
            await writer.query("BEGIN;SET LOCAL lock_timeout='2s';SET LOCAL synchronous_commit=off");
            await other.query("BEGIN;SET LOCAL lock_timeout='2s'");
        };
        const finishTool = async () => {
            await writer.query(`
                INSERT INTO pi_durable.tasks(session_id,id,conversation_id,kind,status,abort_requested,background,record)
                VALUES ($1,71,1,'"pi.tool"','terminal',false,false,'{}')`, [sessionId]);
            await writer.query("SET CONSTRAINTS ALL IMMEDIATE");
        };
        const op = [sessionId, randomUUID(), epoch, new Date(Date.now() + 60_000), Buffer.alloc(32), leaseId];
        const save = () => other.query("SELECT pma_platform.save_sandbox_reply($1,71,$2,$3,$4,$5,$6,'{}') AS decision", op);
        const close = async () => {
            await Promise.all([writer, other].map(async c => {
                try { await c.query("ROLLBACK"); } finally { c.release(); }
            }));
        };
        return { claim, leases, turn, sessionId, writer, other, begin, finishTool, save, close };
    }

    it("allows tool retirement during renewal and a subsequent Stop while settlement waits", async () => {
        const { sessionId, turn, claim, leases, writer, other, begin, finishTool, close } = await toolRace();
        try {
            await begin();
            const { rows: [renewed] } = await other.query(`
                SELECT busy FROM pma_platform.renew_worker_leases(
                  ARRAY[$1::uuid],ARRAY[$2::uuid],ARRAY[$3::bigint],ARRAY[false],ARRAY[false],
                  (SELECT storage_binding FROM pma_platform.session_fencing WHERE session_id=$1),30000)`,
                [sessionId, claim.leaseId, claim.epoch]);
            expect(renewed.busy).toBe(false);
            await finishTool();
            expect((await leases.renewWorker(claim, false))?.busy).toBe(true);
            const { rows: [backend] } = await other.query("SELECT pg_backend_pid() AS id");
            const settling = writer.query("SELECT pma_platform.settle_session_turn($1,false) AS settled", [sessionId])
                .then(result => result.rows[0], (error: unknown) => error);
            await expect.poll(async () => (await pool.query(
                "SELECT EXISTS(SELECT FROM pg_locks WHERE NOT granted AND $1=ANY(pg_blocking_pids(pid))) AS waiting",
                [backend.id])).rows[0].waiting).toBe(true);
            const stopped = await other.query("SELECT pma_platform.request_turn_stop($1,$2) AS result", [sessionId,turn.id]);
            expect(stopped.rows[0].result).toBe("requested");
            await other.query("COMMIT");
            expect(await settling).toEqual({ settled: true });
            await writer.query("COMMIT");
            expect((await pool.query("SELECT state,stop_requested,lease_id FROM pma_platform.turns WHERE id=$1", [turn.id])).rows)
                .toEqual([{ state: "completed", stop_requested: true, lease_id: null }]);
        } finally { await close(); }
    });

    it.each(["COMMIT", "ROLLBACK"])("guards a missing reply until terminal projection ends with %s", async outcome => {
        const { claim, leases, writer, other, begin, finishTool, save, close } = await toolRace();
        try {
            await begin();
            await finishTool();
            expect(await leases.renewWorker(claim, false)).toMatchObject({ busy: false, stop: false });
            await other.query("SET LOCAL lock_timeout='100ms'");
            await expect(save()).rejects.toMatchObject({ code: "55P03" });
            await other.query("ROLLBACK");
            await writer.query(outcome);
            expect((await save()).rows[0].decision).toBe(outcome === "COMMIT" ? "closed" : "saved");
        } finally { await close(); }
    });

    it("retires the reply if the insert wins the race with terminal projection", async () => {
        const { sessionId, writer, other, begin, finishTool, save, close } = await toolRace();
        try {
            await begin();
            expect((await save()).rows[0].decision).toBe("saved");
            await writer.query("SET LOCAL lock_timeout='100ms'");
            await expect(finishTool()).rejects.toMatchObject({ code: "55P03" });
            await writer.query("ROLLBACK");
            await other.query("COMMIT");
            await writer.query("BEGIN");
            await finishTool();
            await writer.query("COMMIT");
            expect((await pool.query("SELECT FROM pma_platform.tool_operations WHERE session_id=$1", [sessionId])).rowCount).toBe(0);
        } finally { await close(); }
    });

    it("reports no successful renewals if a batched write rolls back", async () => {
        const leases = new SessionLeases(pool, 30_000);
        await admit(target());
        await admit(target());
        const claims = await leases.claimBatch(2);
        const times = async () => (await pool.query("SELECT lease_until FROM pma_platform.turns ORDER BY id")).rows;
        const before = await times();
        await pool.query(`
            CREATE FUNCTION test_reject() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'renewal failed'; END $$;
            CREATE CONSTRAINT TRIGGER reject_renewal AFTER UPDATE OF lease_until ON pma_platform.turns
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION test_reject()
        `);
        const results = await Promise.allSettled(claims.map(claim => leases.renewWorker(claim, false)));
        expect(results.map(result => result.status)).toEqual(["rejected", "rejected"]);
        expect(await times()).toEqual(before);
    });

    it("does not retire a drained Worker when the Stop projection outlasts cleanup", async () => {
        const a = target(), topic = randomUUID();
        const projection = new PartitionProjection(pool, topic, 0, 0n);
        const queue: ProjectionRecord[] = [];
        let offset = 0n, hold = false;
        const kafka: KafkaWriter = {
            topic,
            async disconnect() {},
            async *readSession() { throw Error("Unexpected draft"); },
            async publish(record) {
                const entry = { record, offset: offset++ };
                if (hold) queue.push(entry);
                else await projection.apply([entry]);
                return { partition: 0, offset: entry.offset };
            },
        };
        const models = createModels(), faux = fauxProvider({ tokensPerSecond: 40, tokenSize: { min: 1, max: 1 } });
        models.setProvider(faux.provider);
        faux.setResponses([() => { hold = true; return fauxAssistantMessage("wait ".repeat(100)); }]);
        const scheduler = await startWakeScheduler({ databaseUrl, secret, kafkaTopic: topic, pollMs: 40 });
        const errors: unknown[] = [];
        const worker = startSessionWorker({
            pool, kafka, models, agent, secret, maxSessions: 1, leaseMs: 1500, cleanupTimeoutMs: 250,
            schedulerUrl: "ws://127.0.0.1:" + scheduler.port + "/worker", onError: e => errors.push(e),
        });
        try {
            await admit(a);
            await expect.poll(() => hold).toBe(true);
            const turns = new PlatformTurns(pool);
            const turn = (await turns.active(a.sessionId))!;
            expect(await turns.requestStop(a.sessionId, turn.id)).toBe("requested");
            await expect.poll(() => queue.some(({record}) => record.kind === "commit" &&
                record.writes.some(w => w.type === "task" && w.value.state.status === "terminal")), { timeout: 2000 }).toBe(true);
            await delay(750);
            expect(worker.retiring).toBe(false);
            expect((await turns.active(a.sessionId))?.state).toBe("running");
            hold = false;
            await projection.apply(queue);
            await expect.poll(() => worker.activeSessions, { timeout: 4000 }).toBe(0);
            expect(await turns.active(a.sessionId)).toBeUndefined();
            expect(worker.retiring).toBe(false);
            expect(errors).toEqual([]);
        } finally {
            await worker.stop(500);
            await scheduler.close();
        }
    });

    it.each(["closes", "drains", "times out"])("handles a lost lease when cleanup %s", async (scenario) => {
        const stuck = target(), healthy = target(), later = target();
        const topic = randomUUID();
        const projection = new PartitionProjection(pool, topic, 0, 0n);
        let offset = 0n;
        let chain = Promise.resolve();
        const kafka: KafkaWriter = {
            topic,
            async publish(record) {
                const position = offset++;
                chain = chain.then(() => projection.apply([{ offset: position, record }]));
                await chain;
                return { partition: 0, offset: position };
            },
            async disconnect() {},
            async *readSession() { throw new Error("Unexpected draft"); },
        };
        let releaseTool!: () => void, answer!: () => void;
        const tool = new Promise<void>((resolve) => { releaseTool = resolve; });
        const gate = new Promise<void>((resolve) => { answer = resolve; });
        let executing = false, cancelled = false, generating = false, retired = false;
        const models = createModels();
        const faux = fauxProvider({ tokensPerSecond: 1_000_000 });
        models.setProvider(faux.provider);
        faux.setResponses([
            fauxAssistantMessage(fauxToolCall("hold", {}), { stopReason: "toolUse" }),
            async () => { generating = true; await gate; return fauxAssistantMessage("Finished"); },
        ]);
        const scheduler = await startWakeScheduler({ databaseUrl, secret, pollMs: 40, kafkaTopic: topic });
        const errors: unknown[] = [];
        const worker = startSessionWorker({
            pool, kafka, models, agent, secret, maxSessions: 3, leaseMs: 600, cleanupTimeoutMs: 160,
            retireDrainMs: scenario === "times out" ? 400 : 2_000,
            schedulerUrl: "ws://127.0.0.1:" + scheduler.port + "/worker", onError: (error) => errors.push(error),
            extensions: [defineExtension({ name: "test", tools: [defineTool({
                name: "hold", description: "Hold cleanup", parameters: Type.Object({}), replay: "unsafe",
                async execute(_args, _api, context) {
                    executing = true;
                    context.abortSignal?.addEventListener("abort", () => {
                        cancelled = true;
                        if (scenario === "closes") releaseTool();
                    });
                    await tool;
                    return { output: [{ type: "text", text: "closed" }] };
                },
            })] })],
        });
        void worker.retired.then(() => { retired = true; });
        const state = async (sessionId: string) => (await pool.query(
            "SELECT state,lease_id,lease_until FROM pma_platform.turns WHERE session_id=$1", [sessionId],
        )).rows[0];
        try {
            await admit(stuck);
            await expect.poll(() => executing).toBe(true);
            await admit(healthy);
            await expect.poll(() => generating).toBe(true);
            await delay(230);
            expect(worker.retiring).toBe(false);
            await pool.query("UPDATE pma_platform.turns SET lease_until=clock_timestamp() WHERE session_id=$1", [stuck.sessionId]);
            // A concurrent heartbeat can make SKIP LOCKED miss the first expiry sweep.
            const fence = { kind: "fence" as const, sessionId: stuck.sessionId, epoch: "2" };
            await expect.poll(async () => {
                await pool.query("SELECT pma_platform.expire_turn_leases(128)");
                return pendingKafkaFences(pool, 128, topic);
            }).toEqual([fence]);
            await kafka.publish(fence);
            await expect.poll(() => cancelled).toBe(true);
            if (scenario === "closes") {
                await delay(240);
                expect(worker.retiring).toBe(false);
                expect(retired).toBe(false);
                return;
            }
            await expect.poll(() => worker.retiring).toBe(true);
            await expect.poll(() => scheduler.waitingWorkers).toBe(0);
            expect(worker.activeSessions).toBe(2);
            expect(await state(stuck.sessionId)).toMatchObject({ state: "queued", lease_id: null });
            expect(errors.map(String)).toContain("Error: Session cleanup exceeded its deadline: " + stuck.sessionId);
            const lease = await state(healthy.sessionId);
            await admit(later);
            if (scenario === "drains") {
                await expect.poll(async () => (await state(healthy.sessionId)).lease_until.getTime())
                    .toBeGreaterThan(lease.lease_until.getTime());
                expect(retired).toBe(false);
                answer();
                await expect.poll(() => retired, { timeout: 1_000 }).toBe(true);
                expect(await state(healthy.sessionId)).toMatchObject({ state: "completed", lease_id: null });
            } else {
                await expect.poll(() => retired, { timeout: 1_000 }).toBe(true);
                expect((await state(healthy.sessionId)).state).toBe("running");
            }
            expect((await state(later.sessionId)).state).toBe("queued");
        } finally {
            releaseTool();
            answer();
            await worker.stop(500);
            await scheduler.close();
        }
    }, 8_000);
});
