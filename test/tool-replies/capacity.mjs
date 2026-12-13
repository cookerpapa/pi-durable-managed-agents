import { Pool } from "pg";
import { fork } from "node:child_process";
import { createServer } from "node:http";
import { randomUUID, randomBytes } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { once } from "node:events";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { mkdtempSync, rmSync, readFileSync, writeFileSync } from "node:fs";
import { KafkaJS } from "@confluentinc/kafka-javascript";
import { createModels } from "@earendil-works/pi-ai/models";
import { fauxProvider, fauxAssistantMessage as msg, fauxToolCall } from "@earendil-works/pi-ai/providers/faux";
import { defineExtension, defineTool, GenerationTask, hook } from "@earendil-works/pi-durable";
import {
    migratePostgres,
    PlatformTurns,
    PlatformMailbox,
    SessionWakeNotifier,
    startSessionWorker,
    startWakeScheduler,
    ToolExecutor,
    ToolReplies,
    PostgresStorage,
} from "../../src/index.ts";
import { KafkaSessionStorage } from "../../src/kafka-storage.ts";
import { connectKafkaWriter } from "../../src/kafka-writer.ts";
import { runKafkaProjector } from "../../src/kafka-projector.ts";
import { startFencePublisher } from "../../src/fence-publisher.ts";
const { PMA_TEST_DATABASE_URL: base, PMA_TEST_KAFKA_BROKERS: brokers } = process.env;
const [mode, num, secs, role] = process.argv.slice(2),
    kafka = mode === "kafka",
    n = +num,
    seconds = +secs,
    workers = 8;
if (
    !["pg", "kafka"].includes(mode) ||
    !Number.isSafeInteger(n) ||
    n < workers ||
    n % workers ||
    !Number.isSafeInteger(seconds) ||
    seconds < 1 ||
    !base ||
    (kafka && !brokers)
) {
    throw Error(
        "Set PMA_TEST_DATABASE_URL and, for Kafka, PMA_TEST_KAFKA_BROKERS. Specify pg|kafka, loops (multiple of 8), seconds.",
    );
}
const db = role ? process.env.BENCH_DB : "run_" + randomUUID().replaceAll("-", "");
const topic = "cap-" + db;
const secret = role ? process.env.BENCH_SECRET : randomUUID();
const ramp = Number(process.env.PMA_TEST_RAMP_MS ?? 4800);
const warm = Number(process.env.PMA_TEST_WARM_SECONDS ?? 10);
if (![warm, ramp].every((x) => Number.isFinite(x) && x >= 0)) throw Error("Invalid ramp or warmup");

const directory = role ? process.env.BENCH_DIR : mkdtempSync(join(tmpdir(), "pma-loop-"));
const url = new URL(base);
url.pathname = "/" + db;
url.searchParams.delete("database");
const ms = () => Number(process.hrtime.bigint()) / 1e6;
const input = "Run the checks and summarize the results.";
const answer =
    "The test suite passed. The output directory contains the requested report and supporting data. Review the report before publishing and keep the run log alongside the artifacts for reproducibility.";
const agent = { model: { provider: "faux", modelId: "faux-1" } };
const reports = { parks: [], writes: [], tools: [], reply: [], finish: [], turns: [], errors: 0 };
function err(e) {
    if (++reports.errors < 5) console.error(role, e.stack ?? e);
}
const pool = new Pool({
    connectionString: url.href,
    max: role?.startsWith("p") ? 6 : role === "exec" ? 16 : role ? 24 : 12,
    application_name: "bench" + (role || "api"),
});
pool.on("error", err);
const stopped = new AbortController();
const infile = (r) => join(directory, r + ".json");
let sendMore = true;
const disconnected = () => process.exit(2);
if (role) {
    process.on("message", (m) => {
        if (m === "drain") sendMore = false;
        if (m === "stop") stopped.abort();
    });
    process.once("disconnect", disconnected);
}
const waitStop = () => once(stopped.signal, "abort");
const save = async () => {
    await pool.end();
    writeFileSync(infile(role), JSON.stringify(reports));
    process.off("disconnect", disconnected);
    process.disconnect();
};
const letter = (key) => ({ source: "user", senderId: "bench", requestKey: key, content: input, mode: "followUp" });
if (role === "exec") {
    const payload = randomBytes(12288).toString("base64");
    const replies = new ToolReplies(pool),
        wake = new SessionWakeNotifier(pool.options, err);
    const mail = new PlatformMailbox(pool, wake);
    let sends = 0,
        openJobs = 0;
    async function simulate(address) {
        const { sessionId } = address;
        const large = ++sends % 4 === 0;
        if (sendMore) await mail.accept({ sessionId, conversationId: 1 }, letter(address.id));
        await delay(50);
        const before = ms();
        const status = await replies.accept(address, large ? payload : "All tests passed.");
        if (status !== "saved") throw Error(status);
        reports.reply.push([ms(), ms() - before]);
    }
    const executor = new ToolExecutor(pool, async ({ address }) => {
        openJobs++;
        simulate(address)
            .catch(err)
            .finally(() => openJobs--);
    });
    const server = createServer(async (req, res) => {
        try {
            if (req.headers.authorization !== "Bearer " + secret) {
                res.writeHead(403).end();
                return;
            }
            let body = "";
            for await (const part of req) body += part;
            const { request, at, posted } = JSON.parse(body);
            const begin = ms();
            const result = await executor.submit(request);
            const end = ms();
            if (result !== "accepted") throw Error(result);
            reports.tools.push([end, end - at, end - posted, end - begin, request.address.sessionId]);
            res.end(result);
        } catch (e) {
            err(e);
            res.writeHead(500).end();
        }
    });
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    process.send(server.address().port);
    await waitStop();
    server.close();
    while (openJobs) await delay(10);
    await replies.close();
    await wake.close();
    await save();
} else if (role?.startsWith("p")) {
    process.send("starting");
    await runKafkaProjector({ pool, topic, brokers, signal: stopped.signal, onError: err });
    await save();
} else if (role) {
    const writer = kafka ? await connectKafkaWriter(brokers, topic, err) : undefined;
    if (writer) {
        const publish = writer.publish;
        writer.publish = async (r) => {
            const pos = await publish(r);
            if (r.kind === "work_parked") reports.parks.push(ms());
            return pos;
        };
    }
    // Time the public commit boundary inside this disposable Worker process.
    const storage = (kafka ? KafkaSessionStorage : PostgresStorage).prototype;
    const commit = storage.commit;
    storage.commit = async function (...args) {
        const a = ms(),
            r = await commit.apply(this, args),
            b = ms();
        if (r.kind !== "stored") err(r.refused);
        reports.writes.push([b, b - a, r.stored]);
        return r;
    };
    const models = createModels(),
        faux = fauxProvider({ tokensPerSecond: 12, tokenSize: { min: 4, max: 4 } });
    models.setProvider(faux.provider);
    const respond = ({ messages }) => {
        faux.appendResponses([respond]);
        const last = messages.at(-1);
        if (last.role === "toolResult") {
            if (last.isError) err(Error("tool error " + JSON.stringify(last.content).slice(0, 100)));
            return msg(answer);
        }
        if (last.role !== "user") err(Error("unexpected role " + last.role));
        return msg(fauxToolCall("echo", { text: "check" }), { stopReason: "toolUse" });
    };
    faux.setResponses(Array(32).fill(respond));
    const worker = startSessionWorker({
        pool,
        models,
        agent,
        schedulerUrl: process.env.SCHED,
        secret,
        maxSessions: n / workers,
        leaseMs: 30000,
        claimBatchSize: 8,
        kafka: writer,
        onError: err,
        sessionExtensions: (jobs) => {
            let at, commandAt;
            return [
                defineExtension({
                    name: "capacity",
                    tools: [
                        defineTool({
                            name: "echo",
                            description: "run check",
                            parameters: {
                                type: "object",
                                properties: { text: { type: "string" } },
                                required: ["text"],
                            },
                            replay: "safe",
                            execute: (args, api, ctx) =>
                                jobs.wait(api, ctx, 60000, { name: "echo", arguments: args }, async (request) => {
                                    if (!at) throw Error("No tool time");
                                    commandAt = ms();
                                    const response = await fetch(process.env.EP, {
                                        method: "POST",
                                        headers: { authorization: "Bearer " + secret },
                                        body: JSON.stringify({ request, at, posted: commandAt }),
                                        signal: AbortSignal.timeout(15000),
                                    });
                                    if (!response.ok) throw Error("Gate " + response.status);
                                    return response.text();
                                }),
                        }),
                    ],
                    hooks: [
                        hook(GenerationTask, {
                            afterResponse(m) {
                                if (m.stopReason === "toolUse") at = ms();
                            },
                            afterTools() {
                                reports.finish.push([ms(), ms() - commandAt]);
                            },
                            onYield() {
                                reports.turns.push(ms());
                            },
                        }),
                    ],
                }),
            ];
        },
    });
    process.send("ready");
    await waitStop();
    if (!(await worker.stop(12000))) err(Error("drain failed"));
    await writer?.disconnect();
    await save();
} else {
    const admin = new Pool({ connectionString: base, max: 1 });
    const k = kafka ? new KafkaJS.Kafka({ kafkaJS: { brokers: brokers.split(",") } }).admin() : null;
    const children = new Map();
    let scheduler,
        wake,
        fences,
        fw,
        created = false;
    const log = (...args) => console.log(new Date().toISOString(), mode, n, ...args);
    async function run(r, env = {}) {
        const c = fork(new URL(import.meta.url), [mode, num, secs, r], {
            env: { ...process.env, ...env, BENCH_DB: db, BENCH_DIR: directory, BENCH_SECRET: secret },
        });
        const closed = once(c, "exit");
        children.set(r, { c, closed });
        const ready = await Promise.race([
            once(c, "message", { signal: AbortSignal.timeout(25000) }),
            closed.then(() => [null]),
        ]);
        if (!ready[0]) throw Error("child failed " + r);
        return ready[0];
    }
    const stop = async (key) => {
        const { c, closed } = children.get(key);
        if (c.connected) c.send("stop");
        const [code] = await closed;
        if (code !== 0) throw Error("child " + key + " failed " + code);
    };
    try {
        await admin.query("create database " + db);
        created = true;
        if ((await pool.query("SELECT current_database() AS name")).rows[0].name !== db)
            throw Error("Unexpected trial database");
        await migratePostgres(pool);
        if (k) {
            await k.connect();
            await k.createTopics({
                topics: [
                    {
                        topic,
                        numPartitions: 12,
                        replicationFactor: 3,
                        configEntries: [{ name: "min.insync.replicas", value: "2" }],
                    },
                ],
            });
            await Promise.all([run("p1"), run("p2")]);
            fw = await connectKafkaWriter(brokers, topic, err);
            fences = startFencePublisher({ pool, kafka: fw, onError: err });
        }
        scheduler = await startWakeScheduler({
            databaseUrl: url.href,
            secret,
            kafkaTopic: kafka ? topic : undefined,
            onError: err,
        });
        const port = await run("exec");
        const keys = Array.from({ length: workers }, (_, i) => "w" + i);
        await Promise.all(
            keys.map((r) =>
                run(r, { SCHED: "ws://127.0.0.1:" + scheduler.port + "/worker", EP: "http://127.0.0.1:" + port }),
            ),
        );
        const turns = new PlatformTurns(pool);
        wake = new SessionWakeNotifier(pool.options, err);
        const mail = new PlatformMailbox(pool, wake);
        const ids = Array.from({ length: n }, () => ({ sessionId: randomUUID(), conversationId: 1 }));
        const concurrent = async (fn) => {
            let idx = 0;
            await Promise.all(
                Array.from({ length: 12 }, async () => {
                    while (idx < n) await fn(idx++);
                }),
            );
        };
        await concurrent((i) => turns.configure(ids[i], agent));
        const t0 = ms();
        log("ramp", db);
        await concurrent(async (i) => {
            await delay(Math.max(0, t0 + (ramp * i) / n - ms()));
            await mail.accept(ids[i], letter("initial"));
        });
        async function read() {
            const {
                rows: [r],
            } = await pool.query(
                `SELECT count(*) FILTER(WHERE state='running')::int active,
                        count(*) FILTER(WHERE state='completed')::int done,
                        count(*) FILTER(WHERE state='queued')::int waiting,
                        (select coalesce(sum(next_offset),0)::int from pi_durable.projection_offsets where topic=$1) projected
                 FROM pma_platform.turns`,
                [topic],
            );
            return { time: ms(), ...r };
        }
        const samples = [];
        let r = await read();
        while (r.active < n && ms() < t0 + ramp + 35000 && !r.done) {
            await delay(150);
            r = await read();
        }
        log("active", r);
        if (r.active !== n) throw Error("failed to reach requested concurrency");
        await delay(warm * 1000);
        const begin = ms();
        do {
            samples.push(await read());
            await delay(250);
        } while (ms() < begin + seconds * 1000);
        samples.push(await read());
        const end = samples.at(-1).time,
            duration = (end - begin) / 1000;
        children.get("exec").c.send("drain");
        log("end", samples.at(-1));
        let final = await read();
        while (final.done < n && ms() - end < 45000) {
            await delay(200);
            final = await read();
        }
        if (final.done !== n) throw Error("failed to drain " + JSON.stringify(final));
        await Promise.all(keys.map(stop));
        await stop("exec");
        if (k) await Promise.all([stop("p1"), stop("p2")]);
        const all = [...children.keys()].map((key) => JSON.parse(readFileSync(infile(key))));
        const writes = all.flatMap((w) => w.writes).sort((a, b) => a[0] - b[0]);
        const parks = all.flatMap((w) => w.parks);
        let offset = 0,
            total = 0;
        for (const s of samples) {
            while (offset < writes.length && writes[offset][0] <= s.time) total += writes[offset++][2];
            s.acks = total + parks.filter((t) => t <= s.time).length;
            s.lag = s.acks - s.projected;
        }
        const window = (rows) => rows.filter(([x]) => x >= begin && x < end);
        const calls = all.flatMap((w) => w.tools);
        const timings = window(calls);
        const pct = (rows, col = 1) => {
            const sorted = rows.map((x) => x[col]).sort((a, b) => a - b);
            return [0.5, 0.95, 0.99].map((p) => +sorted[Math.ceil(sorted.length * p) - 1]?.toFixed(2));
        };
        const batches = (rows) => rows.reduce((sum, r) => sum + r[2], 0);
        const state = (
            await pool.query(`SELECT (select sum(next_seq-1)::int from pi_durable.sessions) batches,
                  (select count(*)::int from pi_durable.entries where record::json->>'kind'='pi.tool-result') results,
                  (select count(*)::int from pma_platform.tool_operations) pending,
                  (select count(*)::int from pma_platform.user_or_agent_messages where state<>'handed_off') unplaced,
                  (select count(*)::int from pi_durable.submissions where status<>'done') unsettled,
                  (select count(*)::int from pma_platform.session_fencing where epoch>1) handoff`)
        ).rows[0];
        const accepted = batches(writes),
            summary = {
                mode,
                n,
                db,
                duration: +duration.toFixed(2),
                answersPerSecond: +(
                    all.flatMap((w) => w.turns).filter((t) => t >= begin && t < end).length / duration
                ).toFixed(1),
                activeMin: Math.min(...samples.map((s) => s.active)),
                unique: new Set(timings.map((t) => t[4])).size,
                bps: Math.round(batches(window(writes)) / duration),
                projected: k ? Math.round((samples.at(-1).projected - samples[0].projected) / duration) : null,
                ops: +(timings.length / duration).toFixed(1),
                commit: pct(window(writes)),
                tool: pct(timings),
                beforeMemo: pct(timings.map((r) => [r[0], r[1] - r[2]])),
                afterMemo: pct(timings, 2),
                gate: pct(timings, 3),
                reply: pct(window(all.flatMap((w) => w.reply))),
                untilResult: pct(window(all.flatMap((w) => w.finish))),
                lag: k ? [samples[0].lag, samples.at(-1).lag, Math.max(...samples.map((s) => s.lag))] : null,
                drain_s: +((final.time - end) / 1000).toFixed(1),
                accepted,
                parks: parks.length,
                dispatched: calls.length,
                final,
                state,
                errors: reports.errors + all.reduce((acc, w) => acc + w.errors, 0),
            };
        console.log("SUMMARY " + JSON.stringify(summary));
        if (process.env.PMA_TEST_REPORT)
            writeFileSync(process.env.PMA_TEST_REPORT, JSON.stringify({ summary, begin, end, samples }));
        if (
            summary.errors ||
            summary.activeMin !== n ||
            !timings.length ||
            state.batches !== accepted ||
            state.results !== calls.length ||
            (k && accepted + parks.length !== final.projected) ||
            state.pending ||
            state.unplaced ||
            state.unsettled ||
            final.done !== n ||
            state.handoff
        )
            throw Error("integrity check");
    } finally {
        for (const { c } of children.values()) if (c.exitCode === null) c.kill();
        await wake?.close();
        await fences?.close();
        await fw?.disconnect();
        await scheduler?.close();
        await pool.end();
        if (k) {
            try {
                await k.deleteTopics({ topics: [topic] });
            } finally {
                await k.disconnect();
            }
        }
        if (created) await admin.query("drop database " + db + " with (force)");
        await admin.end();
        rmSync(directory, { recursive: true, force: true });
    }
}
