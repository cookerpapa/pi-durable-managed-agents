import { Pool } from "pg";
import { once } from "node:events";
import { createModels } from "@earendil-works/pi-ai/models";
import { openaiProvider } from "@earendil-works/pi-ai/providers/openai";
import { connectKafkaWriter } from "../../src/kafka-writer.ts";
import { KafkaSessionStorage } from "../../src/kafka-storage.ts";
import { isDraftOp } from "../../src/kafka-drafts.ts";
import { runKafkaProjector } from "../../src/kafka-projector.ts";
import { PartitionProjection } from "../../src/postgres-projector.ts";
import { SessionLeases } from "../../src/session-leases.ts";
import { startSessionWorker } from "../../src/session-worker.ts";
import { sandboxClient } from "../../src/sandbox-service.ts";
import { sandboxTools } from "../../src/sandbox-tools.ts";
import { startWakeScheduler } from "../../src/wake-scheduler.ts";
import { startFencePublisher } from "../../src/fence-publisher.ts";
import { createAccountServer } from "../../src/account-api.ts";
import { openaiDefaults } from "../../src/agent-settings.ts";
import { config, meter, now } from "./meter.mjs";
import { observeWorkspace, toolTrace } from "./tool-trace.mjs";

const role = process.argv[2];
const {
    dir,
    databaseUrl,
    model,
    secret,
    origin,
    brokers,
    topic,
    schedulerUrl,
    proxy,
    executor,
    slots,
    initial,
    holdMs,
    memoryMiB,
} = config();
const pool = new Pool({ connectionString: databaseUrl, max: 10 });
let worker;
const { write, close } = meter(dir, role, () => ({
    poolWait: pool.waitingCount,
    ...(worker
        ? {
              active: worker.activeSessions,
              target: worker.targetCapacity,
              reserved: worker.reservedSlots,
              blocked: worker.memoryLimited,
              reclaimable: worker.reclaimableSlots,
              ...worker.stats,
          }
        : {}),
}));
function onError(e) {
    write("error", { role, message: String(e.message).slice(0, 120) });
    console.error(role, e);
    process.exitCode = 1;
}
const done = [];
let port;

if (role === "control") {
    const scheduler = await startWakeScheduler({
        databaseUrl,
        secret,
        liveSecret: secret,
        kafkaTopic: topic,
        host: "127.0.0.1",
        port: 0,
        onError,
    });
    port = scheduler.port;
    const kafka = await connectKafkaWriter(brokers, topic, onError);
    const publisher = startFencePublisher({ pool, kafka, onError });
    done.push(
        () => scheduler.close(),
        () => publisher.close(),
        () => kafka.disconnect(),
    );
} else if (role === "api") {
    const api = createAccountServer({
        pool,
        origin,
        secret,
        live: { secret, schedulerUrl },
        defaults: openaiDefaults(model),
    });
    port = Number(new URL(origin).port);
    api.server.listen(port, "127.0.0.1");
    await once(api.server, "listening");
    done.push(() => api.close());
} else if (role.startsWith("projector")) {
    const original = PartitionProjection.prototype.apply;
    PartitionProjection.prototype.apply = async function (batch) {
        const from = now();
        await original.call(this, batch);
        write("project", {
            from,
            p: this.partition,
            lo: Number(batch[0].offset),
            hi: Number(batch.at(-1).offset),
            n: batch.length,
        });
    };
    const stop = new AbortController();
    const running = runKafkaProjector({
        pool, topic, brokers, signal: stop.signal, onError,
        onLockRetry: (partition, attempt) => write("lockRetry", { role, partition, attempt }),
    });
    done.push(async () => {
        stop.abort();
        await running;
    });
} else if (role.startsWith("worker")) {
    const models = createModels();
    const upstream = openaiProvider();
    const catalog = upstream.getModels().map((m) => ({ ...m, baseUrl: proxy }));
    models.setProvider({
        ...upstream,
        baseUrl: proxy,
        getModels: () => catalog,
        getAllModels: () => catalog,
        auth: {
            apiKey: {
                name: "load",
                async resolve() {
                    return { auth: { apiKey: "simulation" }, source: "local" };
                },
            },
        },
    });
    const kafka = await connectKafkaWriter(brokers, topic, onError);
    const publish = kafka.publish;
    kafka.publish = async (r) => {
        const from = now(),
            pos = await publish(r);
        const changes = r.writes ?? [];
        const state = changes.filter((w) => w.type === "task").map((w) => w.value.kind + "/" + w.value.state.status);
        const entries = changes.filter((w) => w.type === "entry").map((w) => w.value);
        write("publish", {
            from,
            sid: r.sessionId,
            p: pos.partition,
            o: Number(pos.offset),
            bytes: pos.bytes,
            kind: r.kind,
            state,
            draft: changes.some(
                (w) => w.type === "document.change" && w.content.kind === "delta" && w.content.ops.some(isDraftOp),
            ),
            entries: entries.map((e) => e.kind),
            tools: toolTrace(changes),
            failed: entries.filter((e) => e.model?.some((m) => m.isError)).length,
        });
        return pos;
    };
    // Only the benchmark child measures the public commit call. Keep the original adapter and Kafka acknowledgements.
    const commit = KafkaSessionStorage.prototype.commit;
    KafkaSessionStorage.prototype.commit = async function (...args) {
        const from = now(),
            result = await commit.apply(this, args);
        write("commit", { from, sid: this.sessionId, n: args[0].length, ok: result.kind === "stored" });
        return result;
    };
    const claim = SessionLeases.prototype.claimBatch;
    SessionLeases.prototype.claimBatch = async function (...args) {
        const from = now(),
            rows = await claim.apply(this, args);
        for (const r of rows) write("claim", { from, sid: r.sessionId, epoch: r.epoch, turn: r.turn.id });
        return rows;
    };
    const renew = SessionLeases.prototype.renewWorker;
    SessionLeases.prototype.renewWorker = async function (...args) {
        const from = now(),
            r = await renew.apply(this, args);
        write("renew", { from, sid: args[0].sessionId, busy: !!r?.busy, valid: !!r });
        return r;
    };
    const sandbox = sandboxClient(executor, secret);
    worker = startSessionWorker({
        pool,
        models,
        kafka,
        usageProxy: proxy,
        agent: { model: { provider: "openai", modelId: model } },
        schedulerUrl,
        secret,
        leaseMs: 30000,
        maxSessions: slots,
        initialCapacity: initial,
        waitResidencyMs: holdMs,
        memoryBudgetBytes: memoryMiB * 1024 * 1024,
        onError,
        live: { secret, host: "127.0.0.1", port: 0 },
        sessionExtensions: (jobs) => [sandboxTools(observeWorkspace(jobs, write), sandbox)],
    });
    done.push(
        () => worker.stop(10000),
        () => kafka.disconnect(),
    );
} else throw Error("Invalid role");
process.send({ port });
process.on("message", async (cmd) => {
    if (cmd !== "stop") return;
    for (const job of done) await job();
    await pool.end();
    await close();
    process.disconnect();
});
