import { commitWrites } from "@earendil-works/pi-durable/testing";
import { execFile, fork, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { setTimeout as delay } from "node:timers/promises";
import { promisify } from "node:util";
import { KafkaJS } from "@confluentinc/kafka-javascript";
import { createModels } from "@earendil-works/pi-ai/models";
import { fauxAssistantMessage, fauxProvider, fauxToolCall, type FauxResponseFactory } from "@earendil-works/pi-ai/providers/faux";
import { defineExtension, defineTool, ROOT_CONVERSATION_ID, type ConversationId, type DocumentId, type EntryId, type Seq, type TaskId, type StorageWrite, type SubmissionId } from "@earendil-works/pi-durable";
import { Pool } from "pg";
import { expect, it, vi } from "vitest";
import { KafkaSessionStorage } from "../src/kafka-storage.ts";
import { retainSessionLog } from "../src/kafka-retention.ts";
import { IdleHarnessCache, type IdleHarness } from "../src/idle-harness-cache.ts";
import { connectKafkaWriter, waitForProjection } from "../src/kafka-writer.ts";
import { PartitionProjection, projectionOffset } from "../src/postgres-projector.ts";
import { migratePostgres } from "../src/postgres.ts";
import { PlatformMailbox } from "../src/platform-mailbox.ts";
import { PlatformTurns } from "../src/platform-turns.ts";
import { startSessionWorker } from "../src/session-worker.ts";
import { startFencePublisher } from "../src/fence-publisher.ts";
import { pendingKafkaFences, SessionLeases, type TurnClaim } from "../src/session-leases.ts";
import { startWakeScheduler } from "../src/wake-scheduler.ts";
import { Type } from "typebox";
import { context, openHarness } from "./fixtures/harness.ts";

const databaseUrl = process.env.PMA_TEST_DATABASE_URL;
const brokers = process.env.PMA_TEST_KAFKA_BROKERS;
const crashPostgres = process.env.PMA_TEST_RESTART_POSTGRES;

it("sends without a batching delay and waits for Kafka's delivery report", async () => {
    const producer = new KafkaJS.Kafka({ kafkaJS: { brokers: ["localhost:9092"] } }).producer();
    const create = vi.spyOn(KafkaJS.Kafka.prototype, "producer").mockReturnValue(producer);
    vi.spyOn(producer, "connect").mockResolvedValue(undefined);
    vi.spyOn(producer, "disconnect").mockResolvedValue(undefined);
    let confirm!: (records: KafkaJS.RecordMetadata[]) => void;
    const send = vi.spyOn(producer, "send").mockReturnValue(new Promise(resolve => { confirm = resolve; }));
    try {
        const writer = await connectKafkaWriter("localhost:9092", "sessions");
        expect(create).toHaveBeenCalledWith(expect.objectContaining({
            "linger.ms": 0,
            kafkaJS: expect.objectContaining({ idempotent: true, acks: -1 }),
        }));
        const sessionId = randomUUID();
        const published = writer.publish({ kind: "fence", sessionId, epoch: "2" });
        expect(send).toHaveBeenCalledWith(expect.objectContaining({
            messages: [expect.objectContaining({ key: sessionId })],
        }));
        expect(await Promise.race([published, Promise.resolve("pending")])).toBe("pending");
        confirm([{ topicName: "sessions", partition: 1, errorCode: 0, baseOffset: "42" }]);
        await expect(published).resolves.toMatchObject({ partition: 1, offset: 42n });
        await writer.disconnect();
    } finally {
        vi.restoreAllMocks();
    }
});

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
                configEntries: [{ name: "min.insync.replicas", value: "2" },
                    { name: "cleanup.policy", value: "delete" }, { name: "retention.ms", value: "-1" },
                    { name: "retention.bytes", value: "-1" }] }],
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
    async function snapshot() {
        const { rows: [state] } = await pool.query(
            `SELECT epoch, next_seq, next_id,
                (SELECT jsonb_agg(e.record::jsonb ORDER BY e.id) FROM pi_durable.entries e WHERE e.session_id=$1) AS entries,
                (SELECT jsonb_agg(t.record::jsonb ORDER BY t.id) FROM pi_durable.tasks t WHERE t.session_id=$1) AS tasks,
                (SELECT jsonb_agg(s.record::jsonb ORDER BY s.id) FROM pi_durable.submissions s WHERE s.session_id=$1) AS submissions,
                (SELECT jsonb_agg(d.record::jsonb ORDER BY d.id) FROM pi_durable.documents d WHERE d.session_id=$1) AS documents,
                (SELECT jsonb_agg(to_jsonb(r) ORDER BY r.document_id,r.seq)
                    FROM pi_durable.document_revisions r WHERE r.session_id=$1) AS revisions
             FROM pi_durable.sessions JOIN pma_platform.session_fencing USING (session_id) WHERE session_id=$1`, [sessionId],
        );
        return state;
    }

    try {
        await migratePostgres(pool);
        const a = await grantTestLease(pool, sessionId, topic);
        startProjector();
        const storage = await KafkaSessionStorage.open(pool, writer, a, deadline);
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
            const input = { type: "input", content: "test input", requestId: "handoff" } as const;
            const original = await first.root.submit(input, context);
            await first.root.waitForIdle(context);
            expect(executions).toBe(1);
            expect(await snapshot()).toEqual(stored);
            // Reserving epoch 2 leaves the effective epoch at 1 while the Projector catches up.
            await reserveTestFence(pool, sessionId);
            startProjector();
            await storage.waitUntilProjected(deadline);
            const accepted = await snapshot();
            expect(JSON.stringify(accepted.entries)).toContain("RECOVERED_TOOL_RESULT");
            expect(accepted.epoch).toBe("1");
            await first.harness.close(context);

            const b = await takeOverTestSession(pool, writer, { sessionId, epoch: "2" }, deadline);
            const replacement = await KafkaSessionStorage.open(pool, {
                ...writer,
                // Trigger refresh with one small record. The draft case below crosses the actual byte threshold.
                async publish(record) { return { ...await writer.publish(record), bytes: 3 * 1024 * 1024 }; },
            }, b, deadline);
            const reopened = await openHarness(replacement);
            expect(JSON.stringify(await reopened.root.context(context))).toContain("Final answer");
            const retry = await reopened.root.submit(input, context);
            expect(retry.id).toBe(original.id);
            expect(await retry.wait(context)).toMatchObject({ status: "done" });
            const checkpoint = await reopened.root.commit(tx =>
                tx.appendEntry(reopened.root.id, { kind: "test.checkpoint", data: "before refresh" }), context);
            await replacement.waitUntilProjected(deadline);
            const renewal = await new SessionLeases(pool, 60_000, undefined, topic).renewWithProjection(b);
            expect(await replacement.refresh(renewal!)).toBe(true);
            const fenced = await snapshot();
            const stale = await writer.publish({
                kind: "commit", ...a, seq: Number(fenced.next_seq) as Seq, nextId: Number(fenced.next_id), writes: [],
            });
            await waitForProjection(pool, topic, stale, deadline);
            expect(await snapshot()).toEqual(fenced);
            const tailStart = await projectionOffset(pool, topic, stale.partition);

            if (crashPostgres) {
                // The synchronous reservation flushes the prefix before the asynchronous commit and fence.
                await reserveTestFence(pool, sessionId);
                const tailId = Number(fenced.next_id) as EntryId;
                const taskId = (tailId + 1) as TaskId<null>;
                const receiptId = (tailId + 2) as SubmissionId;
                await writer.publish({
                    kind: "commit", ...b, seq: Number(fenced.next_seq) as Seq, nextId: tailId + 3,
                    writes: [{ type: "entry", value: { id: tailId, conversationId: ROOT_CONVERSATION_ID,
                        kind: "test.replayed", data: "ASYNC_TAIL" } },
                    { type: "task", value: { id: taskId, conversationId: ROOT_CONVERSATION_ID, kind: "pi.tool",
                        input: {}, version: 1, abortRequested: false, background: false,
                        state: { status: "terminal", outcome: { status: "completed", result: null } } } },
                    { type: "submission", value: { id: receiptId, conversationId: ROOT_CONVERSATION_ID,
                        type: "input", status: "unanswered", requestId: "tail", reason: "interrupted" } }],
                });
                const fence = { kind: "fence", sessionId, epoch: "3" } as const;
                const boundary = await writer.publish(fence);
                await waitForProjection(pool, topic, boundary, deadline);
                const afterFence = await snapshot();
                expect(afterFence.epoch).toBe("3");
                expect(JSON.stringify(afterFence.entries)).toContain("ASYNC_TAIL");
                const child = projector!;
                child.kill("SIGSTOP");
                try {
                    await promisify(execFile)(crashPostgres, []);
                    expect(await snapshot()).toEqual(fenced);
                    expect((await replacement.entry(checkpoint.id, context))?.entry.data).toBe("before refresh");
                    expect(await pendingKafkaFences(pool, 128, topic)).toContainEqual(fence);
                    expect(await projectionOffset(pool, topic, boundary.partition)).toBe(tailStart);
                } finally {
                    child.kill("SIGCONT");
                }
                await waitForProjection(pool, topic, boundary, deadline);
                expect(child.exitCode).toBeNull();
                expect(await snapshot()).toEqual(afterFence);
                await writer.publish(fence);
                const late = await writer.publish({
                    kind: "commit", ...b, seq: Number(afterFence.next_seq) as Seq, nextId: Number(afterFence.next_id), writes: [],
                });
                await waitForProjection(pool, topic, late, deadline);
                expect(await snapshot()).toEqual(afterFence);
                const recovered = await grantTestLease(pool, sessionId, topic);
                expect(recovered.epoch).toBe("3");
                const current = await KafkaSessionStorage.open(pool, writer, recovered, deadline);
                try {
                    // A late PG read cannot make the newly projected tail visible to the previous Harness.
                    expect(await replacement.entry(tailId, context)).toBeUndefined();
                    expect(await replacement.task(taskId, context)).toBeUndefined();
                    expect(await replacement.submissionByRequest(ROOT_CONVERSATION_ID, "tail", context)).toBeUndefined();
                    expect((await replacement.scanEntries({ conversationId: ROOT_CONVERSATION_ID }, 1, undefined, context))
                        .items[0].id).toBeLessThan(tailId);
                    expect((await current.entry(tailId, context))?.entry.data).toBe("ASYNC_TAIL");
                    expect((await current.task(taskId, context))?.state.status).toBe("terminal");
                    expect(await current.submissionByRequest(ROOT_CONVERSATION_ID, "tail", context))
                        .toMatchObject({ id: receiptId, status: "unanswered" });
                    expect((await current.scanEntries({ conversationId: ROOT_CONVERSATION_ID }, 1, undefined, context))
                        .items[0].id).toBe(tailId);
                } finally {
                    await current.close(context);
                }
                expect(await new PlatformTurns(pool).finishEmpty(recovered, recovered.turn.id)).toBe(true);
            }
            await reopened.harness.close(context);
            expect(executions).toBe(1);
            await runDraftHandoff(pool, writer, topic, deadline, admin);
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

async function grantTestLease(pool: Pool, sessionId: string, topic: string): Promise<TurnClaim> {
    await pool.query("INSERT INTO pma_platform.session_fencing (session_id) VALUES ($1) ON CONFLICT DO NOTHING", [sessionId]);
    await pool.query(`
        INSERT INTO pma_platform.turns (id,session_id)
        VALUES (gen_random_uuid(),$1)
        ON CONFLICT (session_id) WHERE state IN ('queued','running') DO NOTHING
    `, [sessionId]);
    const [lease] = await new SessionLeases(pool, 3_600_000, undefined, topic).claimBatch(1, [], sessionId);
    expect(lease?.sessionId).toBe(sessionId);
    return lease;
}

async function reserveTestFence(pool: Pool, sessionId: string) {
    await pool.query("UPDATE pma_platform.session_fencing SET epoch_reserved=true WHERE session_id=$1", [sessionId]);
}

async function takeOverTestSession(pool: Pool, writer: Awaited<ReturnType<typeof connectKafkaWriter>>,
    target: { sessionId: string; epoch: string }, signal: AbortSignal) {
    const position = await writer.publish({ kind: "fence", ...target });
    await waitForProjection(pool, writer.topic, position, signal);
    const lease = await grantTestLease(pool, target.sessionId, writer.topic);
    expect(lease.epoch).toBe(target.epoch);
    return lease;
}

async function runDraftHandoff(pool: Pool, writer: Awaited<ReturnType<typeof connectKafkaWriter>>, applicationName: string,
    signal: AbortSignal, admin: KafkaJS.Admin) {
    const sessionId = randomUUID();
    async function open(epoch: string) {
        await reserveTestFence(pool, sessionId);
        const lease = await takeOverTestSession(pool, writer, { sessionId, epoch }, signal);
        return KafkaSessionStorage.open(pool, writer, lease, signal);
    }
    const firstLease = await grantTestLease(pool, sessionId, writer.topic);
    const first = await KafkaSessionStorage.open(pool, writer, firstLease, signal);
    const docId = await first.mintId<DocumentId>();
    const textPath = ["generation", "message", "content", 0, "text"] as const;
    const base = { kind: "base", version: 1, value: {} } as const;
    const projectedLive = async () => (await pool.query<{ kind: string; content: string }>(
        "SELECT kind,content FROM pi_durable.document_revisions WHERE session_id=$1 AND document_id=$2 ORDER BY seq",
        [sessionId, docId],
    )).rows.map(row => ({ kind: row.kind, content: JSON.parse(row.content) }));
    const readPostmaster = async () => (await pool.query<{ started: string }>(
        "SELECT pg_postmaster_start_time()::text AS started",
    )).rows[0].started;
    try {
        await commitWrites(first, [
            { type: "conversation", value: { id: ROOT_CONVERSATION_ID } },
            { type: "document.create", record: { id: docId, kind: "pi.live", history: "latest", fork: "initial",
                scope: { kind: "conversation", conversationId: ROOT_CONVERSATION_ID } },
            content: { ...base, value: { generation: { attempt: 1 } } } },
        ], context);
        const notes: EntryId[] = [];
        for (let i = 0; i < 4; i++) {
            const id = await first.mintId<EntryId>();
            notes.push(id);
            await commitWrites(first, [{ type: "entry", value: {
                id, conversationId: ROOT_CONVERSATION_ID, kind: "test.large", data: "x".repeat(720 * 1024),
            } }], context);
        }
        const draftSeq = await commitWrites(first, [{ type: "document.change", id: docId, content: { kind: "delta", version: 1,
            ops: [["s", ["generation", "message"], { content: [{ type: "text", text: "first" }] }]] } }], context);
        await first.waitUntilProjected(signal);
        const durable = { generation: { attempt: 1 } };
        const anchor = [{ kind: "base", content: durable }];
        expect(await projectedLive()).toEqual(anchor);
        const { rows: [owner] } = await pool.query(
            "SELECT kafka_partition FROM pma_platform.session_fencing WHERE session_id=$1", [sessionId],
        );
        const preview = await retainSessionLog(pool, admin, writer.topic);
        const boundary = preview.find(r => r.partition === owner.kafka_partition)!;
        expect(boundary.keepFrom).toBe(boundary.next);
        expect(boundary.next).toBeGreaterThan(boundary.earliest);
        expect(await retainSessionLog(pool, admin, writer.topic, true)).toEqual(preview);
        if (crashPostgres) {
            await promisify(execFile)(crashPostgres, []);
            expect(await projectedLive()).toEqual(anchor);
            expect(await projectionOffset(pool, writer.topic, boundary.partition)).toBe(BigInt(boundary.next));
            await expect.poll(async () => (await pool.query(
                "SELECT FROM pg_stat_activity WHERE application_name=$1 AND datname=current_database()", [applicationName],
            )).rowCount, { timeout: 12_000 }).toBeGreaterThan(0);
        }
        const after = await retainSessionLog(pool, admin, writer.topic);
        expect(after.find(r => r.partition === boundary.partition)?.earliest).toBe(boundary.keepFrom);
        const leases = new SessionLeases(pool, 60_000, undefined, writer.topic);
        const renewed = await leases.renewWithProjection(firstLease);
        expect(renewed?.nextSeq).toBe(String(draftSeq + 1));
        expect(await first.refresh(renewed!)).toBe(true);
        expect(first.estimatedBytes).toBeLessThan(100_000);
        expect((await first.entry(notes[0], context))?.entry.data).toHaveLength(720 * 1024);
        expect((await first.document(docId, "current", context))?.value).toMatchObject({
            generation: { message: { content: [{ text: "first" }] } },
        });
        expect(await projectedLive()).toEqual(anchor);

        const started = await readPostmaster();
        const { rows: disconnected } = await pool.query<{ closed: boolean }>(
            "SELECT pg_terminate_backend(pid) AS closed FROM pg_stat_activity WHERE application_name=$1 AND datname=current_database()",
            [applicationName],
        );
        expect(disconnected.some(row => row.closed)).toBe(true);
        await commitWrites(first, [{ type: "document.change", id: docId, content: { kind: "delta", version: 1,
            ops: [["a", textPath, " second"]] } }], context);
        await first.waitUntilProjected(signal);
        expect(await readPostmaster()).toBe(started);
        expect(await projectedLive()).toEqual(anchor);

        expect((await first.document(docId, "current", context))?.value).toMatchObject({
            generation: { message: { content: [{ text: "first second" }] } },
        });
        expect(await first.park(firstLease)).toBe(true);
        await expect(commitWrites(first, [], context)).rejects.toThrow("no active Turn lease");
        await first.close(context);
        const reopened = await KafkaSessionStorage.open(pool, writer, firstLease, signal);
        try {
            expect((await reopened.document(docId, "current", context))?.value).toEqual(durable);
        } finally {
            await reopened.close(context);
        }

        const second = await open("2");
        try {
            expect((await second.document(docId, "current", context))?.value).toEqual(durable);
            const stale: StorageWrite = { type: "document.change", id: docId, content: { kind: "base", version: 1,
                value: { generation: { attempt: 99 } } } };
            await writer.publish({ kind: "commit", sessionId, epoch: "1", nextId: docId+1,
                seq: (draftSeq+2) as Seq, writes: [stale] });
            await commitWrites(second, [{ type: "document.change", id: docId, content: { kind: "delta", version: 1,
                ops: [["s", ["generation","message"], {content: [{type:"text", text:"replacement"}]}]] } }], context);
            await second.waitUntilProjected(signal);
            expect(await projectedLive()).toEqual(anchor);

            const third = await open("3");
            try {
                expect((await third.document(docId, "current", context))?.value).toEqual(durable);
                await commitWrites(third, [{ type: "document.change", id: docId, content: base }], context);
                await third.waitUntilProjected(signal);
                expect(await projectedLive()).toEqual([{ kind: "base", content: {} }]);
                const final = await retainSessionLog(pool, admin, writer.topic, true);
                expect(final.every(row => row.keepFrom === row.next)).toBe(true);
                expect((await retainSessionLog(pool, admin, writer.topic)).every(row => row.earliest === row.next)).toBe(true);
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
                    return { output: [{ type: "text", text: "MANAGED_TOOL" }] };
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
        await expect.poll(() => worker.activeSessions).toBe(0);
        const agentMail = async () => (await pool.query(
            "SELECT id,session_id,state FROM pma_platform.user_or_agent_messages WHERE sender_id=$1 AND source='agent' ORDER BY position",
            [sessionId],
        )).rows;
        const parentInputs: string[] = [];
        const childInputs: string[] = [];
        const respond: FauxResponseFactory = ({ messages }) => {
            const inputs = JSON.stringify(messages.filter(m => m.role === "user"));
            if (inputs.includes("AGENT_ASSIGNMENT")) {
                childInputs.push(inputs);
                return fauxAssistantMessage("PRIVATE_ANSWER");
            }
            parentInputs.push(JSON.stringify(messages));
            return fauxAssistantMessage("DELEGATED");
        };
        faux.setResponses([
            fauxAssistantMessage(fauxToolCall("subagent", {
                context: "branch", name: "helper", task: "AGENT_ASSIGNMENT",
            }), { stopReason: "toolUse" }), respond, respond,
        ]);
        await stopProjection();
        try {
            await send(input, "delegate with projection paused");
            await expect.poll(() => worker.reclaimableSlots, { timeout: 5_000 }).toBe(1);
            expect(parentInputs).toHaveLength(0);
            expect(childInputs).toHaveLength(0);
            expect(await agentMail()).toEqual([]);

        } finally {
            resumeProjection();
        }
        await expect.poll(() => childInputs.length, { timeout: 15_000 }).toBe(1);
        await expect.poll(() => worker.activeSessions, { timeout: 10_000 }).toBe(0);
        expect(parentInputs).toHaveLength(1);
        expect(parentInputs[0]).not.toContain("PRIVATE_ANSWER");
        expect((await agentMail()).map(m => m.state)).toEqual(["handed_off"]);
        faux.setResponses([
            fauxAssistantMessage(fauxToolCall("send_message", {
                target: "helper", mode: "steer", message: "EXPLICIT_SECOND_INPUT",
            }), { stopReason: "toolUse" }), respond, respond,
        ]);
        const reply = await send(input, "contact helper");
        await expect.poll(() => mailbox.status(input, reply.id), { timeout: 10_000 }).toMatchObject({ submissionStatus: "done" });
        await expect.poll(() => childInputs.length, { timeout: 10_000 }).toBe(2);
        await expect.poll(() => worker.activeSessions).toBe(0);
        expect(childInputs).toHaveLength(2);
        expect(childInputs[1]).toContain("EXPLICIT_SECOND_INPUT");
        const assignments = await agentMail();
        expect(assignments).toHaveLength(2);
        expect(assignments[0].session_id).toBe(assignments[1].session_id);
        expect(assignments.map(m => m.state)).toEqual(["handed_off", "handed_off"]);
        const { rows: authors } = await pool.query(`
            SELECT record::json->'data' AS sender FROM pi_durable.entries
            WHERE session_id=$1 AND record::json->>'kind'='pma.mail' ORDER BY id
        `, [assignments[0].session_id]);
        const sender = { source: "agent", senderId: sessionId, senderName: "main" };
        expect(authors).toEqual(assignments.map(m => ({ sender: { ...sender, messageId: m.id } })));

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
        await pool.query("INSERT INTO pma_platform.session_fencing(session_id,epoch,storage_binding) VALUES($1,1,$2)", [sessionId, "kafka:"+topic]);
        await pool.query("INSERT INTO pi_durable.sessions(session_id) VALUES($1)", [sessionId]);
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
            { offset: 0n, record: { kind: "commit" as const, ...a, seq: 1 as Seq, nextId: 2,
                writes: [{ type: "conversation" as const, value: { id: ROOT_CONVERSATION_ID } }] } },
        ];
        await expect(old.apply(prefix)).rejects.toThrow("commit outcome is uncertain");
        spy.mockRestore();
        expect(await projectionOffset(pool, topic, 0)).toBe(1n);
        await reserveTestFence(pool, sessionId);
        const replacement = new PartitionProjection(pool, topic, 0, 1n);
        await replacement.apply([{ offset: 1n, record: { kind: "fence", sessionId, epoch: "2" } }]);
        await expect(old.apply(prefix)).rejects.toThrow("projection position changed");
        expect(await projectionOffset(pool, topic, 0)).toBe(2n);
        const { rows } = await pool.query(
            `SELECT epoch,epoch_reserved,next_seq FROM pi_durable.sessions JOIN pma_platform.session_fencing USING (session_id)
             WHERE session_id=$1`, [sessionId],
        );
        expect(rows).toEqual([{ epoch: "2", epoch_reserved: false, next_seq: "2" }]);
    } finally {
        await pool.end();
    }
});

it.skipIf(!databaseUrl)("keeps execution state and tool results when a deferred draft shares a commit", async () => {
    const pool = new Pool({ connectionString: databaseUrl });
    const topic = randomUUID(), sessionId = randomUUID();
    const live = 2 as DocumentId, other = 3 as DocumentId;
    const scope = { kind: "conversation", conversationId: ROOT_CONVERSATION_ID } as const;
    const base = { kind: "base", version: 1, value: { generation: { attempt: 1 } } } as const;
    const commit = (seq: number, ...writes: StorageWrite[]) => ({
        offset: BigInt(seq - 1),
        record: { sessionId, epoch: "1", kind: "commit" as const, seq: seq as Seq, nextId: 7, writes },
    });
    try {
        await migratePostgres(pool);
        const lease = await grantTestLease(pool, sessionId, topic);
        const projector = new PartitionProjection(pool, topic, 0, 0n);
        const head = commit(2, { type: "document.change", id: live, content: { kind: "delta", version: 1,
            ops: [["s", ["generation", "message"], { content: [{ text: "transient" }] }]] } });
        await projector.apply([commit(1,
            { type: "conversation", value: { id: ROOT_CONVERSATION_ID } },
            { type: "document.create", record: { id: live, kind: "pi.live", history: "latest", fork: "initial", scope }, content: base },
            { type: "document.create", record: { id: other, kind: "pi.live", key: "other", history: "rewindable", fork: "asOf", scope }, content: base },
        ), head]);
        const batch = commit(3,
            { type: "document.change", id: live, content: { kind: "delta", version: 1, ops: [
                ["a", ["generation","message","content",0,"text"], " suffix"],
                ["s", ["generation","attempt"], 2],
            ] } },
            { type: "entry", value: { id: 4 as EntryId, kind: "pi.tool-result", conversationId: ROOT_CONVERSATION_ID, data: "kept" } },
            { type: "task", value: { id: 5 as TaskId<null>, kind: "pi.generation", version: 1, conversationId: ROOT_CONVERSATION_ID,
                input: {}, abortRequested: false, background: false, state: { status: "running", checkpoint: { phase: "request" } } } },
            { type: "submission", value: { id: 6 as SubmissionId, type: "input", conversationId: ROOT_CONVERSATION_ID,
                requestId: "input", status: "placed", entry: 4 as EntryId } },
        );
        const original = structuredClone(batch);
        const replacement = new PartitionProjection(pool, topic, 0, 2n);
        await replacement.apply([batch, commit(4, { type: "document.change", id: other, content: { kind: "delta", version: 1,
            ops: [["s", ["generation", "message"], "durable"]] } })]);
        expect(batch).toEqual(original);
        expect(await projectionOffset(pool, topic, 0)).toBe(4n);
        const writer = { topic, async disconnect() {}, async publish(): Promise<never> { throw Error("unexpected write"); } };
        const restored = await KafkaSessionStorage.open(pool, writer, lease, new AbortController().signal);
        try {
            expect((await restored.document(live, "current", context))?.value).toEqual({ generation: { attempt: 2 } });
            expect((await restored.document(other, "current", context))?.value).toMatchObject({ generation: { message: "durable" } });
            expect((await restored.entry(4 as EntryId, context))?.entry.data).toBe("kept");
            expect((await restored.task(5 as TaskId<null>, context))?.state.status).toBe("running");
            expect((await restored.submission(6 as SubmissionId, context))?.status).toBe("placed");
        } finally {
            await restored.close(context);
        }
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
        offset: BigInt(seq-1), record: { ...owner, kind: "commit" as const, seq: seq as Seq, nextId: 2, writes },
    });
    try {
        await migratePostgres(pool);
        await pool.query("INSERT INTO pma_platform.session_fencing(session_id,epoch,storage_binding) VALUES($1,1,$2)", [sessionId, "kafka:"+topic]);
        await pool.query("INSERT INTO pi_durable.sessions(session_id) VALUES($1)", [sessionId]);
        const projector = new PartitionProjection(pool, topic, 0, 0n);
        await projector.apply([commit(1,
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
        expect(await projectionOffset(pool, topic, 0)).toBe(1n);

        const existingId = { type: "entry", value: { id: liveId as number as EntryId,
            conversationId: ROOT_CONVERSATION_ID, kind: "test.conflict" } } as const;
        await expect(projector.apply([draft, replace, commit(4, existingId)])).rejects.toThrow("Conflicting native record ID");
        expect(await projectionOffset(pool, topic, 0)).toBe(1n);

        await projector.apply([draft, replace, commit(4, delta(liveId, 2, "last\u0000"), delta(rewindableId, 2, "last")),
            commit(5, { type: "conversation", value: { id: branch } }, {
                type: "document.copy", record: { ...history, id: copyId, scope: { kind: "conversation", conversationId: branch } },
                source: { id: rewindableId, at: 2 as Seq },
            })]);
        expect(await projectionOffset(pool, topic, 0)).toBe(5n);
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
            const fences = await pendingKafkaFences(pool, 128, topic);
            expect(fences).toContainEqual({ kind: "fence", sessionId, epoch });
            return { kind: "fence", sessionId, epoch } as const;
        };
        const projector = new PartitionProjection(pool, topic, 0, 0n);
        expect(await pendingKafkaFences(pool, 128, topic)).not.toContainEqual({ kind: "fence", sessionId, epoch: "1" });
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
            pool, kafka: { topic, publish: failedPublish }, onError,
        });
        try {
            await expect.poll(() => onError.mock.calls).toContainEqual([unavailable]);
            expect(failedPublish).toHaveBeenCalledWith(recovery);
            expect(await reservation()).toBe(true);
            expect(await pool.query("SELECT epoch FROM pma_platform.session_fencing WHERE session_id=$1", [sessionId]))
                .toMatchObject({ rows: [{ epoch: "1" }] });
            expect(await turnState()).toBe("running");
            expect(await leases.claimNext()).toBeUndefined();
        } finally {
            await firstPublisher.close();
        }

        const publish = vi.fn(async () => ({ partition: 0, offset: 0n }));
        const replacementPublisher = startFencePublisher({ pool, kafka: { topic, publish } });
        try {
            await expect.poll(() => publish.mock.calls).toContainEqual([recovery]);
        } finally {
            await replacementPublisher.close();
        }
        // The recovery fence is the first Kafka record when the first Worker never wrote.
        await projector.apply([{ offset: 0n, record: recovery }]);
        expect(await turnState()).toBe("queued");
        expect(await pool.query("SELECT epoch,epoch_reserved,kafka_partition FROM pma_platform.session_fencing WHERE session_id=$1", [sessionId]))
            .toMatchObject({ rows: [{ epoch: "2", epoch_reserved: false, kafka_partition: 0 }] });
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
            await pool.query("DELETE FROM pma_platform.sessions WHERE session_id=$1", [sessionId]);
            await pool.query("DELETE FROM pma_platform.session_fencing WHERE session_id=$1", [sessionId]);
            await pool.query("DELETE FROM pi_durable.tasks WHERE session_id=$1", [sessionId]);
            await pool.query("DELETE FROM pi_durable.record_ids WHERE session_id=$1", [sessionId]);
            await pool.query("DELETE FROM pi_durable.sessions WHERE session_id=$1", [sessionId]);
            await pool.query("DELETE FROM pi_durable.projection_offsets WHERE topic=$1", [topic]);
        } finally { await pool.end(); }
    }
});
