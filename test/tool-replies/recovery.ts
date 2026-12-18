import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { promisify } from "node:util";
import kafka, { KafkaJS, type Message } from "@confluentinc/kafka-javascript";
import { BACKGROUND_CONTEXT as context } from "@earendil-works/chord/context";
import { createModels } from "@earendil-works/pi-ai/models";
import { fauxAssistantMessage as msg, fauxProvider, fauxToolCall } from "@earendil-works/pi-ai/providers/faux";
import { createRegistry, defineExtension, defineSignal, defineTool, Harness, ROOT_CONVERSATION_ID, type TaskId } from "@earendil-works/pi-durable";
import type { Pool } from "pg";
import { Type } from "typebox";
import { PlatformMailbox, PlatformTurns, platformMailRequestId, SessionLeases, type TurnClaim } from "../../src/index.ts";
import { KafkaSessionStorage } from "../../src/kafka-storage.ts";
import { connectKafkaWriter, type KafkaWriter } from "../../src/kafka-writer.ts";
import { PartitionProjection, projectionOffset, type ProjectionRecord } from "../../src/postgres-projector.ts";
import { decodeSessionRecord } from "../../src/session-log.ts";
import { trial } from "./database.ts";

const Ready = defineSignal({ name: "trial.ready", version: 1, schema: Type.Boolean() });
const restart = process.env.PMA_TEST_RESTART_POSTGRES;
const cases = ["early", "offline", "beforeFence", "afterFence", "lateWake", "lateReply", "noReply", "nativeDeadline", "pgCrash"] as const;

async function scenario(pool: Pool, brokers: string, out: KafkaWriter, mode: typeof cases[number]) {
    const sessionId = randomUUID();
    const target = { sessionId, conversationId: ROOT_CONVERSATION_ID };
    const agent = { model: { provider: "faux", modelId: "faux-1" } };
    const leases = new SessionLeases(pool, 120_000, undefined, out.topic);
    const timeout = AbortSignal.timeout(60_000);
    let end = 0n;
    const writer: KafkaWriter = {
        ...out, async publish(record) {
            const position = await out.publish(record);
            end = position.offset + 1n;
            return position;
        },
    };
    async function project() {
        const from = await projectionOffset(pool, out.topic, 0);
        if (from === end) return;
        const batch: ProjectionRecord[] = [];
        const reader = new kafka.KafkaConsumer({
            "metadata.broker.list": brokers, "group.id": out.topic, "enable.auto.commit": false, "auto.offset.reset": "error",
        });
        reader.setDefaultConsumeTimeout(100);
        try {
            await new Promise<void>((resolve, reject) => reader.connect(undefined, e => e ? reject(e) : resolve()));
            reader.assign([{ topic: out.topic, partition: 0, offset: Number(from) }]);
            while (from + BigInt(batch.length) < end) {
                timeout.throwIfAborted();
                const messages = await new Promise<Message[]>((resolve, reject) =>
                    reader.consume(Number(end - from) - batch.length, (e, items) => e ? reject(e) : resolve(items)));
                for (const m of messages) {
                    assert.equal(m.key?.toString(), sessionId);
                    batch.push({ offset: BigInt(m.offset), record: decodeSessionRecord(m.key, m.value) });
                }
            }
        } finally {
            if (reader.isConnected()) await new Promise<void>(resolve => reader.disconnect(() => resolve()));
        }
        assert.equal(BigInt(batch.length), end - from);
        await new PartitionProjection(pool, out.topic, 0, from).apply(batch);
    }

    const timed = ["lateWake", "lateReply", "noReply", "nativeDeadline"].includes(mode);
    const missing = mode === "lateReply" || mode === "noReply";
    const until = new Date(Date.now() + (timed ? 2500 : 60_000));
    const answers: string[][] = [];
    let dispatches = 0;
    let task: TaskId, operation: string;
    let release!: () => void;
    const gate = new Promise<void>(resolve => { release = resolve; });
    const extension = defineExtension({ name: "trial", tools: [defineTool({
        name: "job", description: "Simulated idempotent job", parameters: Type.Object({}), replay: "safe",
        async execute(_args, api, ctx) {
            task = api.taskId;
            operation = await api.memo("operation", randomUUID(), ctx);
            const ready = await api.readSignal(Ready, operation, ctx);
            if (ready) {
                const body = mode === "nativeDeadline" && ready.kind === "expired" ? null : (await pool.query(
                    "SELECT result_trial.resolve($1,$2,$3,$4) AS result", [sessionId, task, operation, until],
                )).rows[0].result;
                return { output: [{ type: "text", text: body ?? "EXPIRED" }], isError: body === null };
            }
            dispatches++;
            if (mode === "early") await gate;
            return { kind: "sleep", signals: [Ready.key(operation)], until: until.getTime() };
        },
    })] });
    async function open(lease: TurnClaim) {
        const registry = createRegistry();
        registry.install(extension);
        const faux = fauxProvider({ tokensPerSecond: 1_000_000 });
        const models = createModels();
        models.setProvider(faux.provider);
        const storage = await KafkaSessionStorage.open(pool, writer, lease, timeout);
        const harness = await Harness.open(storage, { registry, models, onWake() {} }, context);
        const root = await harness.root(context, { agent });
        faux.setResponses([
            ...(lease.epoch === "1" ? [msg(fauxToolCall("job", {}), { stopReason: "toolUse" })] : []),
            ({ messages }) => {
                answers.push(messages.flatMap(m => m.role === "toolResult" ?
                    m.content.flatMap(p => p.type === "text" ? [p.text] : []) : []));
                return msg("finished");
            },
        ]);
        return { harness, root };
    }

    const box = new PlatformMailbox(pool);
    await new PlatformTurns(pool).configure(target, agent);
    const mail = await box.accept(target, { source: "user", senderId: "u", requestKey: "1", content: "run", mode: "followUp" });
    const [a] = await leases.claimBatch(1, [], sessionId);
    const first = await open(a);
    let owner = first.harness;
    const save = async (body = "FIRST", op: string = operation) => (await pool.query(
        "SELECT result_trial.accept($1,$2,$3,$4,$5,$6) AS status", [sessionId, task, op, a.epoch, until, body],
    )).rows[0].status;
    const pending = async () => (await pool.query("SELECT * FROM result_trial.pending WHERE session_id=$1", [sessionId])).rows;
    async function deliver() {
        const [row] = await pending();
        const id = Number(row.task_id) as TaskId;
        assert.equal((await owner.getTask(id, context))?.memos?.operation, row.operation_id);
        return owner.signal(id, Ready, row.operation_id, true, context);
    }
    async function fence() {
        assert(await leases.expire(a));
        await pool.query("SELECT pma_platform.expire_turn_leases(128)");
        await writer.publish({ kind: "fence", sessionId, epoch: "2" });
    }
    const check = async () => (await pool.query(`
        SELECT (SELECT count(*)::int FROM result_trial.pending WHERE session_id=$1) AS pending,
          (SELECT count(*)::int FROM pi_durable.entries WHERE session_id=$1 AND record::json->>'kind'='pi.tool-result') AS results,
          (SELECT state FROM pma_platform.turns WHERE session_id=$1) AS turn`, [sessionId])).rows[0];

    try {
        await box.reserveSession(sessionId, a, false);
        await first.root.submit({ type: "input", content: mail.content, requestId: platformMailRequestId(mail.id) }, context);
        while (!dispatches || (mode !== "early" && owner.wake().active)) await delay(5, undefined, { signal: timeout });
        if (mode !== "early") {
            assert.equal((await owner.getTask(task!, context))?.state.status, "sleeping");
            assert.equal(owner.wake().at, until.getTime());
            await project();
        }
        if (mode === "early") {
            assert.equal((await pool.query("SELECT id FROM pi_durable.tasks WHERE session_id=$1", [sessionId])).rowCount, 0);
        }
        if (timed || mode === "offline") await owner.close(context);
        if (!missing) {
            assert.equal(await save(), "saved");
            assert.equal(await save(), "duplicate");
            assert.equal(await save("OTHER"), "conflict");
        }
        if (timed) await delay(Math.max(0, until.getTime() - Date.now() + 50));
        if (mode === "lateReply") assert.equal(await save(), "late");
        if (mode === "early" || mode === "pgCrash") {
            assert.equal(await deliver(), "delivered");
            if (mode === "early") assert.equal(await deliver(), "duplicate");
            release();
        } else {
            if (mode !== "beforeFence") await fence();
            if (mode === "beforeFence" || mode === "afterFence") {
                assert.equal(await deliver(), "delivered");
                if (mode === "beforeFence") await fence();
                await owner.close(context);
            }
            await project();
            const [b] = await leases.claimBatch(1, [], sessionId);
            assert.equal(b.turn.id, a.turn.id);
            owner = (await open(b)).harness;
            assert.equal(await save("different operation", randomUUID()), "unrecognized");
            if (!missing) {
                assert.equal(await save(), "duplicate");
                assert.equal(await deliver(), timed ? "closed" : mode === "beforeFence" ? "duplicate" : "delivered");
            }
            owner.resume();
        }
        await owner.waitForIdle(context);
        assert.equal((await pending()).length, missing ? 0 : 1);
        const start = await projectionOffset(pool, out.topic, 0);
        await project();
        const final = await check();
        assert.deepEqual(final, { pending: 0, results: 1, turn: "completed" });
        if (mode === "pgCrash" && restart) {
            await promisify(execFile)(restart, []);
            assert.deepEqual(await check(), { pending: 1, results: 0, turn: "running" });
            assert.equal(await projectionOffset(pool, out.topic, 0), start);
            await project();
            assert.deepEqual(await check(), final);
        }
        assert.equal(await save(), "closed");
        assert.equal(dispatches, 1);
        assert.deepEqual(answers.at(-1), [missing || mode === "nativeDeadline" ? "EXPIRED" : "FIRST"]);
        console.log(mode, { dispatches, answer: answers.at(-1), ...final });
    } finally {
        release();
        await owner.close(context);
    }
}

await trial(async pool => {
    const brokers = process.env.PMA_TEST_KAFKA_BROKERS;
    if (!brokers) throw new Error("Specify three test brokers using PMA_TEST_KAFKA_BROKERS");
    const topic = "pma-returns-" + randomUUID();
    const admin = new KafkaJS.Kafka({ kafkaJS: { brokers: brokers.split(",") } }).admin();
    await admin.connect();
    try {
        await admin.createTopics({ topics: [{ topic, numPartitions: 1, replicationFactor: 3,
            configEntries: [{ name: "min.insync.replicas", value: "2" }] }] });
        try {
            const writer = await connectKafkaWriter(brokers, topic);
            try {
                for (const name of cases) if (name !== "pgCrash" || restart) await scenario(pool, brokers, writer, name);
            } finally {
                await writer.disconnect();
            }
        } finally {
            await admin.deleteTopics({ topics: [topic] });
        }
    } finally {
        await admin.disconnect();
    }
});
