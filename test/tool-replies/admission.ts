import assert from "node:assert/strict";
import { execFile, fork } from "node:child_process";
import { randomUUID } from "node:crypto";
import { milliseconds, serve } from "./receiver.ts";
import { once } from "node:events";
import { setTimeout as delay } from "node:timers/promises";
import { promisify } from "node:util";
import { KafkaJS } from "@confluentinc/kafka-javascript";
import { fauxAssistantMessage, fauxToolCall } from "@earendil-works/pi-ai/providers/faux";
import { defineExtension, defineTool, ROOT_CONVERSATION_ID } from "@earendil-works/pi-durable";
import { Type } from "typebox";
import { PlatformMailbox, PlatformTurns, SessionLeases, type ToolRequest } from "../../src/index.ts";
import { connectKafkaWriter } from "../../src/kafka-writer.ts";
import { KafkaSessionStorage } from "../../src/kafka-storage.ts";
import { SessionJobs } from "../../src/tool-replies.ts";
import { context, openHarness } from "../fixtures/harness.ts";
import { trial } from "./database.ts";

const brokers = process.env.PMA_TEST_KAFKA_BROKERS;
if (!brokers) throw Error("Set PMA_TEST_KAFKA_BROKERS to the test cluster");
const topic = "admit-" + randomUUID();
const admin = new KafkaJS.Kafka({ kafkaJS: { brokers: brokers.split(",") } }).admin();
const choices = (process.env.PMA_TEST_LANES ?? "1,16,64").split(",").map(Number);
const count = Number(process.env.PMA_TEST_SAMPLES ?? 512);
const restart = process.env.PMA_TEST_RESTART_POSTGRES;
const stats = (values: number[]) => {
    values.sort((a, b) => a - b);
    return [0.5, 0.95, 0.99].map((p) => +values[Math.ceil(values.length * p) - 1].toFixed(3));
};

await admin.connect();
try {
    await admin.createTopics({
        topics: [
            {
                topic,
                numPartitions: 12,
                replicationFactor: 3,
                configEntries: [{ name: "min.insync.replicas", value: "2" }],
            },
        ],
    });
    const kafka = await connectKafkaWriter(brokers, topic);
    try {
        await trial(async (pool) => {
            const leases = new SessionLeases(pool, 180000, undefined, topic);
            const mail = new PlatformMailbox(pool);
            const turns = new PlatformTurns(pool);
            const acks = new Map<string, number>();
            const writer = {
                ...kafka,
                publish: async (record: Parameters<typeof kafka.publish>[0]) => {
                    const position = await kafka.publish(record);
                    const ack = milliseconds();
                    if (record.kind === "commit")
                        for (const w of record.writes) {
                            if (w.type !== "task") continue;
                            const op = w.value.memos?.["pma.operation"] as { id: string } | undefined;
                            if (op && !acks.has(op.id)) acks.set(op.id, ack);
                        }
                    return position;
                },
            };
            const total: number[] = [],
                gate: number[] = [],
                prepare: number[] = [],
                transport: number[] = [];
            const child = process.env.PMA_TEST_SHARED_RECEIVER
                ? undefined
                : fork(new URL("./receiver.ts", import.meta.url), ["receiver"], {
                      env: { ...process.env, PMA_TEST_DATABASE_URL: pool.options.connectionString },
                  });
            const local = child ? undefined : await serve(pool);
            const endpoint = child ? ((await once(child, "message"))[0] as string) : local!.endpoint;
            async function post(request: ToolRequest, signal: AbortSignal) {
                const response = await fetch(endpoint, { method: "POST", body: JSON.stringify(request), signal });
                assert(response.ok);
                return (await response.json()) as { decision: string; start: number; admitted: number };
            }
            let last: ToolRequest | undefined;
            async function one() {
                const sessionId = randomUUID();
                const target = { sessionId, conversationId: ROOT_CONVERSATION_ID };
                await turns.configure(target, { model: { provider: "pma-test", modelId: "faux-1" } });
                await mail.accept(target, {
                    source: "user",
                    senderId: "bench",
                    requestKey: "1",
                    content: "probe",
                    mode: "steer",
                });
                const [lease] = await leases.claimBatch(1, [], sessionId);
                assert.equal(lease.sessionId, sessionId);
                const stop = AbortSignal.timeout(15000);
                const storage = await KafkaSessionStorage.open(pool, writer, lease, stop);
                const jobs = new SessionJobs(pool, lease, () => assert.fail("Lost lease"), () => true);
                let admitted = false;
                const probe = defineExtension({
                    name: "probe",
                    tools: [
                        defineTool({
                            name: "job",
                            description: "record admission",
                            parameters: Type.Object({}),
                            replay: "safe",
                            execute: (_, api, ctx) =>
                                jobs.wait(
                                    api,
                                    ctx,
                                    120000,
                                    { name: "job", arguments: { text: "append" } },
                                    async (request) => {
                                        const submitted = milliseconds();
                                        const response = await post(request, stop);
                                        assert.equal(response.decision, "accepted");
                                        const ack = acks.get(request.address.id);
                                        assert(ack !== undefined && ack <= submitted && submitted <= response.start);
                                        prepare.push(submitted - ack);
                                        transport.push(response.start - submitted);
                                        total.push(response.admitted - ack);
                                        gate.push(response.admitted - response.start);
                                        admitted = true;
                                        last = request;
                                        return "accepted";
                                    },
                                ),
                        }),
                    ],
                });
                const { harness, root, faux } = await openHarness(storage, { extensions: [jobs.extension(), probe] });
                try {
                    faux.setResponses([fauxAssistantMessage(fauxToolCall("job", {}), { stopReason: "toolUse" })]);
                    await root.submit({ type: "input", content: "probe" }, context);
                    while (!admitted || harness.wake().active) await delay(2, undefined, { signal: stop });
                } finally {
                    await harness.close(context);
                }
            }
            try {
                for (const lanes of choices) {
                    await Promise.all(Array.from({ length: lanes }, one));
                    total.length = gate.length = prepare.length = transport.length = 0;
                    const start = performance.now();
                    await Promise.all(
                        Array.from({ length: lanes }, async (_, i) => {
                            for (; i < count; i += lanes) await one();
                        }),
                    );
                    assert.equal(total.length, count);
                    assert.equal((await pool.query("SELECT FROM pi_durable.tasks")).rowCount, 0);
                    console.log({
                        lanes,
                        count,
                        elapsed_s: ((performance.now() - start) / 1000).toFixed(2),
                        ackToDispatchMs: stats(total),
                        ackToSubmitMs: stats(prepare),
                        submitToReceiverMs: stats(transport),
                        receiverMs: stats(gate),
                    });
                }
                if (restart && last) {
                    await promisify(execFile)(restart, []);
                    assert.equal((await post(last, AbortSignal.timeout(3000))).decision, "duplicate");
                    console.log("PostgreSQL immediate shutdown and duplicate check passed");
                }
            } finally {
                local?.close();
                if (child) {
                    const exit = once(child, "exit");
                    child.disconnect();
                    await exit;
                }
            }
        });
    } finally {
        await kafka.disconnect();
    }
} finally {
    await admin.deleteTopics({ topics: [topic] });
    await admin.disconnect();
}
