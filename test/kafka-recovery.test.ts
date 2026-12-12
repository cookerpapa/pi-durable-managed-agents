import { execFile, fork, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { setTimeout as delay } from "node:timers/promises";
import { promisify } from "node:util";
import { KafkaJS } from "@confluentinc/kafka-javascript";
import { createModels } from "@earendil-works/pi-ai/models";
import { fauxAssistantMessage, fauxProvider, fauxToolCall } from "@earendil-works/pi-ai/providers/faux";
import { defineExtension, defineTool, ROOT_CONVERSATION_ID, type ConversationId, type DocumentId, type EntryId, type Seq, type TaskId, type StorageWrite } from "@earendil-works/pi-durable";
import { Pool } from "pg";
import { expect, it, vi } from "vitest";
import { KafkaSessionStorage } from "../src/kafka-storage.ts";
import { IdleHarnessCache, type IdleHarness } from "../src/idle-harness-cache.ts";
import { connectKafkaWriter, waitForProjection } from "../src/kafka-writer.ts";
import { PartitionProjection, projectionOffset } from "../src/postgres-projector.ts";
import { migratePostgres } from "../src/postgres.ts";
import { PlatformMailbox } from "../src/platform-mailbox.ts";
import { PlatformTurns } from "../src/platform-turns.ts";
import { startSessionWorker } from "../src/session-worker.ts";
import { startFencePublisher } from "../src/fence-publisher.ts";
import { pendingKafkaFences, SessionLeases, type SessionLease } from "../src/session-leases.ts";
import { startWakeScheduler } from "../src/wake-scheduler.ts";
import { Type } from "typebox";
import { context, openHarness } from "./fixtures/harness.ts";

const databaseUrl = process.env.PMA_TEST_DATABASE_URL;
const brokers = process.env.PMA_TEST_KAFKA_BROKERS;
const crashPostgres = process.env.PMA_TEST_RESTART_POSTGRES;

it("closes a cached Harness after five idle minutes", async () => {
    vi.useFakeTimers();
    const close = vi.fn(async () => {});
    const hint = vi.fn();
    const cache = new IdleHarnessCache(hint);
    try {
        expect(cache.put("s", { harness: { close }, storage: { estimatedBytes: 1024 } } as unknown as IdleHarness)).toBe(true);
        expect(hint).toHaveBeenLastCalledWith("s", 300_000);
        await vi.advanceTimersByTimeAsync(299_999);
        expect(close).not.toHaveBeenCalled();
        await vi.advanceTimersByTimeAsync(1);
        expect(close).toHaveBeenCalledOnce();
        expect(hint).toHaveBeenLastCalledWith("s", 0);
    } finally {
        await cache.close();
        vi.useRealTimers();
    }
});

it.skipIf(!databaseUrl || !brokers)("replays a Kafka partition after loss of Projector and PostgreSQL, preserving its writer boundary", async () => {
    const pool = new Pool({ connectionString: databaseUrl, connectionTimeoutMillis: 1500 });
    pool.on("error", () => {});
    const topic = "pma-recovery-" + randomUUID();
    const projectorUrl = new URL(databaseUrl!);
    projectorUrl.searchParams.set("application_name", topic);
    const kafka = new KafkaJS.Kafka({ kafkaJS: { brokers: brokers!.split(",") } });
    const admin = kafka.admin();
    await admin.connect();
    await admin.createTopics({
        topics: [{ topic, numPartitions: 3, replicationFactor: 3,
            configEntries: [{ name: "min.insync.replicas", value: "2" }] }],
    });
    const writer = await connectKafkaWriter(brokers!, topic);
    const deadline = AbortSignal.timeout(65_000);
    let projector: ChildProcess | undefined;
    let logs = "";
    function startProjector() {
        projector = fork(new URL("../src/main.ts", import.meta.url), ["projector"], {
            execArgv: [],
            env: { ...process.env, PMA_DATABASE_URL: projectorUrl.toString(), PMA_KAFKA_BROKERS: brokers, PMA_KAFKA_TOPIC: topic },
            stdio: ["ignore", "ignore", "pipe", "ipc"],
        });
        projector.stderr!.on("data", (data: Buffer) => { logs += data.toString(); });
    }
    async function stopProjector() {
        if (!projector || projector.exitCode !== null || projector.signalCode !== null) return;
        const exited = once(projector, "exit");
        projector.kill("SIGKILL");
        await exited;
    }
    const sessionId = randomUUID();
    function epoch(value: string) {
        return grantTestLease(pool, sessionId, value);
    }
    async function snapshot() {
        const { rows: [state] } = await pool.query(
            `SELECT projected_epoch, projected_open, next_seq, next_id,
                (SELECT jsonb_agg(e.record::jsonb ORDER BY e.id) FROM pi_durable.entries e WHERE e.session_id=$1) AS entries,
                (SELECT jsonb_agg(t.record::jsonb ORDER BY t.id) FROM pi_durable.tasks t WHERE t.session_id=$1) AS tasks,
                (SELECT jsonb_agg(s.record::jsonb ORDER BY s.id) FROM pi_durable.submissions s WHERE s.session_id=$1) AS submissions,
                (SELECT jsonb_agg(d.record::jsonb ORDER BY d.id) FROM pi_durable.documents d WHERE d.session_id=$1) AS documents,
                (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.document_id,r.seq)
                    FROM pi_durable.document_revisions r WHERE r.session_id=$1) AS revisions
             FROM pi_durable.sessions WHERE session_id=$1`, [sessionId],
        );
        return state;
    }

    try {
        await migratePostgres(pool);
        const a = await epoch("1");
        startProjector();
        const storage = await openProjectedTestSession(pool, writer, a, deadline);
        let executions = 0;
        const first = await openHarness(storage, { execute: async () => { executions++; return "RECOVERED_TOOL_RESULT"; } });
        try {
            await storage.waitUntilProjected(deadline);
            const stored = await snapshot();
            await stopProjector();
            first.faux.setResponses([
                fauxAssistantMessage(fauxToolCall("echo", { text: "test" }), { stopReason: "toolUse" }),
                fauxAssistantMessage("Final answer"),
            ]);
            await first.root.submit({ type: "input", content: "test input" }, context);
            await first.root.waitForIdle(context);
            expect(executions).toBe(1);
            expect(await snapshot()).toEqual(stored);
            // Control can issue epoch 2 while historical epoch 1 records still await projection.
            await pool.query("UPDATE pma_platform.session_fencing SET epoch=2 WHERE session_id=$1", [sessionId]);
            startProjector();
            await storage.waitUntilProjected(deadline);
            const accepted = await snapshot();
            expect(JSON.stringify(accepted.entries)).toContain("RECOVERED_TOOL_RESULT");
            expect(accepted.projected_epoch).toBe("1");
            await first.harness.close(context);

            const b = await epoch("2");
            const replacement = await openProjectedTestSession(pool, writer, b, deadline);
            const reopened = await openHarness(replacement);
            expect(JSON.stringify(await reopened.root.context(context))).toContain("Final answer");
            await replacement.waitUntilProjected(deadline);
            const fenced = await snapshot();
            const stale = await writer.publish({
                kind: "commit", ...a, seq: Number(fenced.next_seq) as Seq, nextId: Number(fenced.next_id), writes: [],
            });
            await waitForProjection(pool, topic, stale, deadline);
            expect(await snapshot()).toEqual(fenced);
            const tailStart = await projectionOffset(pool, topic, stale.partition);

            if (crashPostgres) {
                // The synchronous control commit flushes the prefix before the test's asynchronous tail.
                await pool.query("UPDATE pma_platform.session_fencing SET epoch=epoch WHERE session_id=$1", [sessionId]);
                const tailId = Number(fenced.next_id) as EntryId;
                await writer.publish({
                    kind: "commit", ...b, seq: Number(fenced.next_seq) as Seq, nextId: tailId + 1,
                    writes: [{ type: "entry", value: { id: tailId, conversationId: ROOT_CONVERSATION_ID,
                        kind: "test.replayed", data: "ASYNC_TAIL" } }],
                });
                const seal = await writer.publish({ kind: "seal", ...b });
                await waitForProjection(pool, topic, seal, deadline);
                const afterSeal = await snapshot();
                expect(afterSeal.projected_open).toBe(false);
                expect(JSON.stringify(afterSeal.entries)).toContain("ASYNC_TAIL");
                const child = projector!;
                child.kill("SIGSTOP");
                try {
                    await promisify(execFile)(crashPostgres, []);
                    expect(await snapshot()).toEqual(fenced);
                    expect(await projectionOffset(pool, topic, seal.partition)).toBe(tailStart);
                } finally {
                    child.kill("SIGCONT");
                }
                await waitForProjection(pool, topic, seal, deadline);
                expect(child.exitCode).toBeNull();
                expect(await snapshot()).toEqual(afterSeal);
                await writer.publish({ kind: "fence", ...b });
                const late = await writer.publish({
                    kind: "commit", ...b, seq: Number(afterSeal.next_seq) as Seq, nextId: Number(afterSeal.next_id), writes: [],
                });
                await waitForProjection(pool, topic, late, deadline);
                expect(await snapshot()).toEqual(afterSeal);
            }
            await reopened.harness.close(context);
            expect(executions).toBe(1);
            await runDraftHandoff(pool, writer, topic, deadline);
            await runManagedTurn(pool, writer, deadline, stopProjector, startProjector);
        } finally {
            if (!deadline.aborted) await first.harness.close(context);
        }
    } catch (cause) {
        throw new Error("Kafka recovery failed" + (logs ? "\n" + logs : ""), { cause });
    } finally {
        await stopProjector();
        await writer.disconnect();
        await admin.deleteTopics({ topics: [topic] });
        await admin.disconnect();
        await pool.end();
    }
}, 75_000);

async function grantTestLease(pool: Pool, sessionId: string, epoch: string): Promise<SessionLease> {
    const leaseId = randomUUID();
    await pool.query(`
        INSERT INTO pma_platform.session_fencing (session_id,epoch)
        VALUES ($1,$2) ON CONFLICT (session_id) DO UPDATE SET epoch=$2
    `, [sessionId, epoch]);
    await pool.query(`
        INSERT INTO pma_platform.turns (id,session_id,model_snapshot,state,lease_id,lease_until)
        VALUES (gen_random_uuid(),$1,'{}','running',$2,clock_timestamp()+interval '1 hour')
        ON CONFLICT (session_id) WHERE lease_id IS NOT NULL
        DO UPDATE SET lease_id=$2, lease_until=excluded.lease_until
    `, [sessionId, leaseId]);
    return { sessionId, epoch, leaseId };
}

async function openProjectedTestSession(pool: Pool, writer: Awaited<ReturnType<typeof connectKafkaWriter>>,
    lease: SessionLease, signal: AbortSignal) {
    const position = await writer.publish({ kind: "fence", sessionId: lease.sessionId, epoch: lease.epoch });
    await waitForProjection(pool, writer.topic, position, signal);
    return KafkaSessionStorage.open(pool, writer, lease, signal);
}

async function runDraftHandoff(pool: Pool, writer: Awaited<ReturnType<typeof connectKafkaWriter>>, applicationName: string, signal: AbortSignal) {
    const sessionId = randomUUID();
    async function open(epoch: string) {
        return openProjectedTestSession(pool, writer, await grantTestLease(pool, sessionId, epoch), signal);
    }
    const firstLease = await grantTestLease(pool, sessionId, "1");
    const first = await openProjectedTestSession(pool, writer, firstLease, signal);
    const docId = await first.mintId<DocumentId>();
    const textPath = ["generation", "message", "content", 0, "text"] as const;
    const base = { kind: "base", version: 1, value: {} } as const;
    const readDraft = async () => (await pool.query<{ start: { seq: number } | null; count: number }>(
        `SELECT d.kafka_draft_start AS start,
                (SELECT count(*)::int FROM pi_durable.document_revisions r
                 WHERE (r.session_id,r.document_id)=(d.session_id,d.id)) AS count
         FROM pi_durable.documents d WHERE d.session_id=$1 AND d.id=$2`, [sessionId, docId],
    )).rows[0];
    const readPostmaster = async () => (await pool.query<{ started: string }>(
        "SELECT pg_postmaster_start_time()::text AS started",
    )).rows[0].started;
    try {
        await first.commit([
            { type: "conversation", value: { id: ROOT_CONVERSATION_ID } },
            { type: "document.create", record: { id: docId, kind: "pi.live", history: "latest", fork: "initial",
                scope: { kind: "conversation", conversationId: ROOT_CONVERSATION_ID } },
            content: { ...base, value: { generation: { attempt: 1 } } } },
        ], context);
        const draftSeq = await first.commit([{ type: "document.change", id: docId, content: { kind: "delta", version: 1,
            ops: [["s", ["generation", "message"], { content: [{ type: "text", text: "first" }] }]] } }], context);
        await first.waitUntilProjected(signal);
        const anchor = await readDraft();
        expect(anchor).toMatchObject({ start: { seq: draftSeq }, count: 1 });

        const started = await readPostmaster();
        const { rows: disconnected } = await pool.query<{ closed: boolean }>(
            "SELECT pg_terminate_backend(pid) AS closed FROM pg_stat_activity WHERE application_name=$1 AND datname=current_database()",
            [applicationName],
        );
        expect(disconnected.some(row => row.closed)).toBe(true);
        await first.commit([{ type: "document.change", id: docId, content: { kind: "delta", version: 1,
            ops: [["a", textPath, " second"]] } }], context);
        await first.waitUntilProjected(signal);
        expect(await readPostmaster()).toBe(started);
        expect(await readDraft()).toEqual(anchor);

        expect(await first.park(firstLease)).toBe(true);
        await expect(first.commit([], context)).rejects.toThrow("no active Turn lease");
        await first.close(context);
        const reopened = await KafkaSessionStorage.open(pool, writer, firstLease, signal);
        try {
            expect((await reopened.document(docId, "current", context))?.value).toMatchObject({
                generation: { message: { content: [{ text: "first second" }] } },
            });
        } finally {
            await reopened.close(context);
        }

        const second = await open("2");
        try {
            expect((await second.document(docId, "current", context))?.value).toMatchObject({
                generation: { message: { content: [{ text: "first second" }] } },
            });
            const thirdDraft: StorageWrite = { type: "document.change", id: docId, content: { kind: "delta", version: 1,
                ops: [["a", textPath, " third"]] } };
            const stale = { ...thirdDraft, content: { kind: "delta", version: 1, ops: [["a", textPath, " stale"]] } } as const;
            await writer.publish({ kind: "commit", sessionId, epoch: "1", nextId: docId+1,
                seq: (draftSeq+2) as Seq, writes: [stale] });
            await second.commit([thirdDraft], context);
            await second.waitUntilProjected(signal);
            expect(await readDraft()).toEqual(anchor);

            const third = await open("3");
            try {
                expect((await third.document(docId, "current", context))?.value).toMatchObject({
                    generation: { message: { content: [{ text: "first second third" }] } },
                });
                await third.commit([{ type: "document.change", id: docId, content: base }], context);
                await third.waitUntilProjected(signal);
                expect(await readDraft()).toEqual({ start: null, count: 1 });
            } finally { await third.close(context); }
        } finally { await second.close(context); }
    } finally { await first.close(context); }
}

async function runManagedTurn(pool: Pool, writer: Awaited<ReturnType<typeof connectKafkaWriter>>, signal: AbortSignal,
    stopProjection: () => Promise<void>, resumeProjection: () => void) {
    const sessionId = randomUUID();
    let finalAcknowledged = false;
    let firstCommit: { epoch: string; seq: number; partition: number; partitionBeforeProjection: number | null } | undefined;
    const workerWriter: typeof writer = {
        ...writer,
        async publish(record) {
            const final = !finalAcknowledged && record.sessionId === sessionId && record.kind === "commit"
                && record.writes.some((write) => write.type === "submission" && write.value.type === "input"
                    && write.value.status === "done");
            if (!firstCommit && record.sessionId === sessionId && record.kind === "commit") {
                const { rows: [state] } = await pool.query<{ kafka_partition: number | null }>(
                    "SELECT kafka_partition FROM pma_platform.session_fencing WHERE session_id=$1", [sessionId],
                );
                const position = await writer.publish(record);
                firstCommit = { epoch: record.epoch, seq: record.seq, partition: position.partition,
                    partitionBeforeProjection: state.kafka_partition };
                return position;
            }
            if (final) await stopProjection();
            const position = await writer.publish(record);
            if (final) finalAcknowledged = true;
            return position;
        },
    };
    const secret = randomUUID();
    const scheduler = await startWakeScheduler({
        databaseUrl: databaseUrl!, secret, host: "127.0.0.1", port: 0, pollMs: 50, kafkaTopic: writer.topic,
    });
    const faux = fauxProvider({ api: "pma-control-test", provider: "pma-test", tokensPerSecond: 100_000 });
    const models = createModels();
    models.setProvider(faux.provider);
    const model = faux.getModel();
    faux.setResponses([
        fauxAssistantMessage(fauxToolCall("echo", { text: "test" }), { stopReason: "toolUse" }),
        fauxAssistantMessage("MANAGED_FINAL"),
    ]);
    let executions = 0;
    const worker = startSessionWorker({
        pool, kafka: workerWriter, models, agent: { model: { provider: model.provider, modelId: model.id } },
        schedulerUrl: "ws://127.0.0.1:" + scheduler.port + "/worker",
        secret, maxSessions: 1, leaseMs: 10_000,
        extensions: [defineExtension({
            name: "Kafka recovery test",
            tools: [defineTool({
                name: "echo", description: "Echo a test value", parameters: Type.Object({ text: Type.String() }),
                replay: "safe",
                execute: async () => {
                    executions++;
                    return { content: [{ type: "text", text: "MANAGED_TOOL" }] };
                },
            })],
        })],
    });
    try {
        const input = { sessionId, conversationId: ROOT_CONVERSATION_ID };
        const mailbox = new PlatformMailbox(pool);
        await new PlatformTurns(pool).configure(input, { model: { provider: model.provider, modelId: model.id } });
        const mail = await mailbox.accept(input, {
            source: "user", senderId: "test", requestKey: "managed", mode: "followUp", content: "test managed turn",
        });
        await expect.poll(() => finalAcknowledged, { timeout: 10_000 }).toBe(true);
        expect(firstCommit).toMatchObject({ epoch: "1", seq: 1, partitionBeforeProjection: null });
        const projectedPartition = () => pool.query("SELECT kafka_partition FROM pma_platform.session_fencing WHERE session_id=$1", [sessionId]);
        const turns = async () => (await pool.query<{ state: string; lease_id: string | null }>(
            "SELECT state,lease_id FROM pma_platform.turns WHERE session_id=$1 ORDER BY created_at", [sessionId],
        )).rows;
        expect(await turns()).toEqual([{ state: "running", lease_id: expect.any(String) }]);
        faux.setResponses([fauxAssistantMessage("SECOND_TURN")]);
        const next = await mailbox.accept(input, {
            source: "user", senderId: "test", requestKey: "next", mode: "followUp", content: "another turn",
        });
        expect(await mailbox.status(input, next.id)).toMatchObject({ state: "pending" });
        expect(await new SessionLeases(pool, 30_000, undefined, writer.topic).claimNext()).toBeUndefined();
        resumeProjection();
        for (;;) {
            signal.throwIfAborted();
            const { rows: [state] } = await pool.query<{ state: string; mail_state: string }>(
                `SELECT t.state,m.state AS mail_state FROM pma_platform.turns t JOIN pma_platform.user_or_agent_messages m
                   ON m.session_id=t.session_id WHERE t.session_id=$1 AND m.id=$2`, [sessionId, mail.id],
            );
            if (state?.state === "completed") {
                expect(state.mail_state).toBe("handed_off");
                break;
            }
            await delay(25, undefined, { signal });
        }
        expect(executions).toBe(1);
        const { rows } = await pool.query("SELECT record FROM pi_durable.entries WHERE session_id=$1", [sessionId]);
        expect(JSON.stringify(rows)).toContain("MANAGED_FINAL");
        const lease = async () => (await pool.query<{ epoch: string; lease_id: string | null }>(
            `SELECT f.epoch,t.lease_id FROM pma_platform.session_fencing f
             LEFT JOIN pma_platform.turns t ON t.session_id=f.session_id AND t.lease_id IS NOT NULL WHERE f.session_id=$1`, [sessionId],
        )).rows[0];
        await expect.poll(lease).toMatchObject({ epoch: "1", lease_id: null });
        await expect.poll(turns, { timeout: 10_000 }).toEqual([
            { state: "completed", lease_id: null }, { state: "completed", lease_id: null },
        ]);
        expect(await mailbox.status(input, next.id)).toMatchObject({ submissionStatus: "done" });
        expect(await projectedPartition()).toMatchObject({ rows: [{ kafka_partition: firstCommit!.partition }] });
        expect((await lease()).epoch).toBe("1");
        expect(worker.stats).toMatchObject({ harnessOpens: 1, warmHarnessHits: 1 });
        await expect.poll(() => worker.activeSessions).toBe(0);

        const blocker = { sessionId: randomUUID(), conversationId: ROOT_CONVERSATION_ID };
        let unblock!: () => void;
        const blocked = new Promise<void>((resolve) => { unblock = resolve; });
        const entered = vi.fn();
        faux.setResponses([async () => {
            entered();
            await blocked;
            return fauxAssistantMessage("BLOCKER_FINISHED");
        }]);
        const send = (target: typeof input, key: string) => mailbox.accept(target, {
            source: "user", senderId: "test", requestKey: key, mode: "followUp", content: key,
        });
        await new PlatformTurns(pool).configure(blocker, { model: { provider: model.provider, modelId: model.id } });
        const blockerMail = await send(blocker, "block worker A");
        let replacement: ReturnType<typeof startSessionWorker> | undefined;
        let replacementWriter: Awaited<ReturnType<typeof connectKafkaWriter>> | undefined;
        try {
            await expect.poll(() => entered.mock.calls.length, { timeout: 10_000 }).toBe(1);
            expect(worker.activeSessions).toBe(1);
            const replacementFaux = fauxProvider({ api: "pma-control-test", provider: "pma-test", tokensPerSecond: 100_000 });
            const replacementModels = createModels();
            replacementModels.setProvider(replacementFaux.provider);
            replacementFaux.setResponses([fauxAssistantMessage("ANSWER_FROM_B")]);
            replacementWriter = await connectKafkaWriter(brokers!, writer.topic);
            replacement = startSessionWorker({
                pool, kafka: replacementWriter, models: replacementModels, agent: { model: { provider: model.provider, modelId: model.id } },
                schedulerUrl: "ws://127.0.0.1:" + scheduler.port + "/worker",
                secret, maxSessions: 1, leaseMs: 10_000,
            });
            const third = await send(input, "worker B turn");
            await expect.poll(() => mailbox.status(input, third.id), { timeout: 10_000 }).toMatchObject({ submissionStatus: "done" });
            expect(replacement.stats).toMatchObject({ harnessOpens: 1, warmHarnessHits: 0 });
            await replacement.stop(3_000);
            replacement = undefined;

            const followsB = vi.fn((request: unknown) => {
                expect(JSON.stringify(request)).toContain("ANSWER_FROM_B");
                return fauxAssistantMessage("A_RELOADED");
            });
            faux.setResponses([followsB]);
            unblock();
            await expect.poll(() => mailbox.status(blocker, blockerMail.id), { timeout: 10_000 }).toMatchObject({ submissionStatus: "done" });
            await expect.poll(() => worker.activeSessions).toBe(0);
            const fourth = await send(input, "worker A returns");
            await expect.poll(() => mailbox.status(input, fourth.id), { timeout: 10_000 }).toMatchObject({ submissionStatus: "done" });
            expect(followsB).toHaveBeenCalledOnce();
            expect(worker.stats).toMatchObject({ harnessOpens: 3, warmHarnessHits: 1 });
            expect((await lease()).epoch).toBe("1");
        } finally {
            unblock();
            await replacement?.stop(3_000);
            await replacementWriter?.disconnect();
        }

    } finally {
        await worker.stop(3_000);
        await scheduler.close();
    }
}

it.skipIf(!databaseUrl)("recovers the committed position after losing the COMMIT response", async () => {
    const pool = new Pool({ connectionString: databaseUrl });
    const topic = "pma-uncertain-" + randomUUID();
    const sessionId = randomUUID();
    try {
        await migratePostgres(pool);
        await pool.query("INSERT INTO pma_platform.session_fencing(session_id,epoch) VALUES($1,1)", [sessionId]);
        const a = { sessionId, epoch: "1" };
        const connect = pool.connect.bind(pool);
        const spy = vi.spyOn(pool, "connect");
        spy.mockImplementationOnce((async () => {
            const client = await connect();
            const query = client.query;
            client.query = new Proxy(query, {
                apply(target, receiver, args) {
                    const result = Reflect.apply(target, receiver, args);
                    if (args[0] !== "COMMIT") return result;
                    client.query = query;
                    return Promise.resolve(result).then(() => { throw new Error("injected lost COMMIT response"); });
                },
            });
            return client;
        }) as typeof pool.connect);
        const old = new PartitionProjection(pool, topic, 0, 0n);
        const prefix = [
            { offset: 0n, record: { kind: "fence" as const, ...a } },
            { offset: 1n, record: { kind: "commit" as const, ...a, seq: 1 as Seq, nextId: 2,
                writes: [{ type: "conversation" as const, value: { id: ROOT_CONVERSATION_ID } }] } },
        ];
        await expect(old.apply(prefix)).rejects.toThrow("commit outcome is uncertain");
        spy.mockRestore();
        expect(await projectionOffset(pool, topic, 0)).toBe(2n);
        const replacement = new PartitionProjection(pool, topic, 0, 2n);
        await replacement.apply([{ offset: 2n, record: { kind: "seal", ...a } }]);
        await expect(old.apply(prefix)).rejects.toThrow("projection position changed");
        expect(await projectionOffset(pool, topic, 0)).toBe(3n);
        const { rows } = await pool.query(
            "SELECT projected_epoch, projected_open, next_seq FROM pi_durable.sessions WHERE session_id=$1", [sessionId],
        );
        expect(rows).toEqual([{ projected_epoch: "1", projected_open: false, next_seq: "2" }]);
    } finally {
        await pool.end();
    }
});

it.skipIf(!databaseUrl)("batches native revisions without changing history or accepting a partial partition batch", async () => {
    const pool = new Pool({ connectionString: databaseUrl });
    const topic = "pma-batch-" + randomUUID();
    const sessionId = randomUUID();
    const owner = { sessionId, epoch: "1" };
    const liveId = 2 as DocumentId;
    const rewindableId = 3 as DocumentId;
    const copyId = 4 as DocumentId;
    const branch = 5 as ConversationId;
    const history = { kind: "test.history", history: "rewindable", fork: "asOf" } as const;
    const base = (version: number, text: string) => ({ kind: "base", version, value: { text } } as const);
    const delta = (id: DocumentId, version: number, text: string): StorageWrite => ({
        type: "document.change", id, content: { kind: "delta", version, ops: [["s", ["text"], text]] },
    });
    const commit = (seq: number, ...writes: StorageWrite[]) => ({
        offset: BigInt(seq), record: { ...owner, kind: "commit" as const, seq: seq as Seq, nextId: 2, writes },
    });
    try {
        await migratePostgres(pool);
        await pool.query("INSERT INTO pma_platform.session_fencing(session_id,epoch) VALUES($1,1)", [sessionId]);
        const projector = new PartitionProjection(pool, topic, 0, 0n);
        await projector.apply([{ offset: 0n, record: { ...owner, kind: "fence" } }, commit(1,
            { type: "conversation", value: { id: ROOT_CONVERSATION_ID } },
            { type: "document.create", record: { id: liveId, kind: "test.live\u0000", scope: { kind: "session" } },
                content: base(1, "initial") },
            { type: "document.create", record: { ...history, id: rewindableId,
                scope: { kind: "conversation", conversationId: ROOT_CONVERSATION_ID } }, content: base(1, "initial") },
        )]);
        const draft = commit(2, delta(liveId, 1, "first"), delta(rewindableId, 1, "first"));
        const replace = commit(3,
            { type: "document.change", id: liveId, content: base(2, "base") },
            { type: "document.change", id: rewindableId, content: base(2, "base") },
        );
        const invalid = commit(4, delta(liveId, 1, "invalid"));
        await expect(projector.apply([draft, replace, invalid])).rejects.toThrow("version transition requires a base");
        expect(await projectionOffset(pool, topic, 0)).toBe(2n);

        const existingId = { type: "entry", value: { id: liveId as number as EntryId,
            conversationId: ROOT_CONVERSATION_ID, kind: "test.conflict" } } as const;
        await expect(projector.apply([draft, replace, commit(4, existingId)])).rejects.toThrow("Conflicting native record ID");
        expect(await projectionOffset(pool, topic, 0)).toBe(2n);

        await projector.apply([draft, replace, commit(4, delta(liveId, 2, "last\u0000"), delta(rewindableId, 2, "last")),
            commit(5, { type: "conversation", value: { id: branch } }, {
                type: "document.copy", record: { ...history, id: copyId, scope: { kind: "conversation", conversationId: branch } },
                source: { id: rewindableId, at: 2 as Seq },
            }), { offset: 6n, record: { ...owner, kind: "seal" } }]);
        expect(await projectionOffset(pool, topic, 0)).toBe(7n);
        const { rows } = await pool.query<{ document_id: string; seq: string; content: string }>(
            "SELECT document_id, seq, content FROM pi_durable.document_revisions WHERE session_id=$1 ORDER BY document_id,seq",
            [sessionId],
        );
        expect(rows.map((row) => [Number(row.document_id), Number(row.seq)])).toEqual([
            [2, 3], [2, 4], [3, 1], [3, 2], [3, 3], [3, 4], [4, 5],
        ]);
        expect(JSON.parse(rows[1].content)).toEqual([["s", ["text"], "last\u0000"]]);
        expect(JSON.parse(rows.at(-1)!.content)).toEqual({ text: "first" });
    } finally {
        await pool.end();
    }
});


it.skipIf(!databaseUrl)("requeues the original Turn when a reserved Kafka epoch commits", async () => {
    const pool = new Pool({ connectionString: databaseUrl });
    const topic = "pma-trigger-" + randomUUID();
    const sessionId = randomUUID();
    try {
        await migratePostgres(pool);
        const target = { sessionId, conversationId: ROOT_CONVERSATION_ID };
        await new PlatformTurns(pool).configure(target, { model: { provider: "faux", modelId: "faux" } });
        await new PlatformMailbox(pool).accept(target, {
            source: "user", senderId: "test", requestKey: "first", mode: "followUp", content: "first",
        });
        const leases = new SessionLeases(pool, 30_000, undefined, topic);
        const turnId = (await pool.query<{ id: string }>("SELECT id FROM pma_platform.turns WHERE session_id=$1", [sessionId])).rows[0].id;
        const turnState = async () => (await pool.query("SELECT state FROM pma_platform.turns WHERE id=$1", [turnId])).rows[0].state;
        const reserve = async (epoch: string) => {
            const fences = await pendingKafkaFences(pool, 128);
            expect(fences).toContainEqual({ kind: "fence", sessionId, epoch });
            return { kind: "fence", sessionId, epoch } as const;
        };
        const projector = new PartitionProjection(pool, topic, 0, 0n);
        expect(await pendingKafkaFences(pool, 128)).not.toContainEqual({ kind: "fence", sessionId, epoch: "1" });
        expect(await pool.query("SELECT epoch,kafka_partition FROM pma_platform.session_fencing WHERE session_id=$1", [sessionId]))
            .toMatchObject({ rows: [{ epoch: "1", kafka_partition: null }] });
        expect(await new PlatformTurns(pool).pollSessions(128, true, topic)).toMatchObject({ claimable: expect.arrayContaining([sessionId]) });
        const first = (await leases.claimNext())!;
        expect(first).toMatchObject({ epoch: "1", turn: { id: turnId } });
        expect(await turnState()).toBe("running");

        const expired = () => pool.query(
            "UPDATE pma_platform.turns SET lease_until=clock_timestamp() WHERE session_id=$1 AND lease_id IS NOT NULL", [sessionId],
        );
        const reservation = async () => (await pool.query<{ epoch_reserved: boolean }>(
            "SELECT epoch_reserved FROM pma_platform.session_fencing WHERE session_id=$1", [sessionId],
        )).rows[0].epoch_reserved;
        const checkExpiry = () => pool.query("SELECT pma_platform.expire_turn_leases(128)");

        // The deadline can pass while an already started renewal has the Session lock.
        const renewing = await pool.connect();
        try {
            await renewing.query("BEGIN");
            await renewing.query("SELECT session_id FROM pma_platform.session_fencing WHERE session_id=$1 FOR UPDATE", [sessionId]);
            await expired();
            await renewing.query(
                "UPDATE pma_platform.turns SET lease_until=clock_timestamp()+interval '30 seconds' WHERE id=$1", [turnId],
            );
            await checkExpiry();
            expect(await reservation()).toBe(false);
            await renewing.query("COMMIT");
        } catch (error) {
            await renewing.query("ROLLBACK");
            throw error;
        } finally {
            renewing.release();
        }
        await checkExpiry();
        expect(await reservation()).toBe(false);
        expect(await leases.renew(first)).toBe(true);

        await expired();
        const recovery = { kind: "fence", sessionId, epoch: "2" } as const;
        const unavailable = new Error("Kafka unavailable");
        const failedPublish = vi.fn(async () => { throw unavailable; });
        const onError = vi.fn();
        const firstPublisher = startFencePublisher({
            pool, kafka: { publish: failedPublish }, onError,
        });
        try {
            await expect.poll(() => onError.mock.calls).toContainEqual([unavailable]);
            expect(failedPublish).toHaveBeenCalledWith(recovery);
            expect(await reservation()).toBe(true);
            expect(await turnState()).toBe("running");
            expect(await leases.claimNext()).toBeUndefined();
        } finally {
            await firstPublisher.close();
        }

        const publish = vi.fn(async () => ({ partition: 0, offset: 0n }));
        const replacementPublisher = startFencePublisher({ pool, kafka: { publish } });
        try {
            await expect.poll(() => publish.mock.calls).toContainEqual([recovery]);
        } finally {
            await replacementPublisher.close();
        }
        // The recovery fence is the first Kafka record when the first Worker never wrote.
        await projector.apply([{ offset: 0n, record: recovery }]);
        expect(await turnState()).toBe("queued");
        expect(await pool.query("SELECT kafka_partition FROM pma_platform.session_fencing WHERE session_id=$1", [sessionId]))
            .toMatchObject({ rows: [{ kafka_partition: 0 }] });
        const recovered = (await leases.claimNext())!;
        expect(recovered).toMatchObject({ epoch: "2", turn: { id: turnId } });
        expect(await turnState()).toBe("running");
        expect(await leases.renew(first)).toBe(false);
        await projector.apply([{ offset: 2n, record: recovery }]);
        expect(await turnState()).toBe("running");

        await pool.query("UPDATE pma_platform.turns SET state='completed' WHERE id=$1", [turnId]);
        await new PlatformMailbox(pool).accept(target, {
            source: "user", senderId: "test", requestKey: "next", mode: "followUp", content: "next",
        });
        expect(await leases.claimNext()).toBeUndefined();
        await expired();
        await checkExpiry();
        const afterCompletion = await reserve("3");
        await projector.apply([{ offset: 3n, record: afterCompletion }]);
        expect(await turnState()).toBe("completed");
        expect(await pool.query("SELECT 1 FROM pma_platform.turns WHERE id=$1 AND lease_id IS NOT NULL", [turnId]))
            .toMatchObject({ rowCount: 0 });
        const successor = (await leases.claimNext())!;
        expect(successor.turn.id).not.toBe(turnId);
        expect(successor.epoch).toBe("3");


        await new PlatformMailbox(pool).accept(target, {
            source: "user", senderId: "test", requestKey: "after-handoff", mode: "followUp", content: "one more",
        });
        expect(await leases.claimNext()).toBeUndefined();
        await projector.apply([{ offset: 4n, record: {
            kind: "commit", sessionId, epoch: "3", seq: 1 as Seq, nextId: 3,
            writes: [{ type: "task", value: {
                id: 2 as TaskId<null>, conversationId: ROOT_CONVERSATION_ID, kind: "pi.compaction",
                version: 1, input: {}, background: true, abortRequested: false,
                state: { status: "terminal", outcome: { status: "completed", result: {} } },
            } }],
        } }]);
        expect(await pool.query("SELECT state,lease_id FROM pma_platform.turns WHERE id=$1", [successor.turn.id]))
            .toMatchObject({ rows: [{ state: "completed", lease_id: null }] });
        expect(await leases.claimNext()).toMatchObject({ epoch: "3", turn: { state: "running" } });
    } finally {
        try {
            await pool.query("DELETE FROM pma_platform.turns WHERE session_id=$1", [sessionId]);
            await pool.query("DELETE FROM pma_platform.user_or_agent_messages WHERE session_id=$1", [sessionId]);
            await pool.query("DELETE FROM pma_platform.conversation_settings WHERE session_id=$1", [sessionId]);
            await pool.query("DELETE FROM pma_platform.session_fencing WHERE session_id=$1", [sessionId]);
            await pool.query("DELETE FROM pi_durable.tasks WHERE session_id=$1", [sessionId]);
            await pool.query("DELETE FROM pi_durable.record_ids WHERE session_id=$1", [sessionId]);
            await pool.query("DELETE FROM pi_durable.sessions WHERE session_id=$1", [sessionId]);
            await pool.query("DELETE FROM pi_durable.projection_offsets WHERE topic=$1", [topic]);
        } finally { await pool.end(); }
    }
});
