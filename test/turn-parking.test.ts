import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { createModels } from "@earendil-works/pi-ai/models";
import { fauxAssistantMessage as msg, fauxProvider, fauxToolCall as call } from "@earendil-works/pi-ai/providers/faux";
import { defineExtension, defineTool, Harness, ROOT_CONVERSATION_ID } from "@earendil-works/pi-durable";
import { Pool } from "pg";
import { KafkaJS } from "@confluentinc/kafka-javascript";
import { connectKafkaWriter } from "../src/kafka-writer.ts";
import { runKafkaProjector } from "../src/kafka-projector.ts";
import { Type } from "typebox";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
    executeNextCommand, startPlatformCommands, listAgents, migratePostgres,
    historyVersion,
    changeHistory,
    PlatformMailbox,
    PlatformTurns,
    SessionLeases,
    SessionWakeNotifier,
    startSessionWorker,
    startWakeScheduler,
    ToolReplies,
    ToolExecutor,
    type ToolRequest,
    type ReplyAddress,
} from "../src/index.ts";
import type { KafkaWriter } from "../src/kafka-writer.ts";
import { PartitionProjection, type ProjectionRecord } from "../src/postgres-projector.ts";
import { decodeSessionRecord, encodeSessionRecord, type SessionRecord } from "../src/session-log.ts";
import { chooseWaits } from "../src/worker-capacity.ts";
import { startFencePublisher } from "../src/fence-publisher.ts";
import { getCurrentTools } from "@earendil-works/pi-ai/utils/transcript";
import { context, openHarness } from "./fixtures/harness.ts";
import { PostgresStorage } from "../src/storage.ts";
import { installMcp } from "../src/mcp-tools.ts";
import { SessionJobs, deliverReplies } from "../src/tool-replies.ts";
import { sandboxTools } from "../src/sandbox-tools.ts";
import { workspaceChannel, type WorkspaceTransport } from "../src/sandbox-protocol.ts";
import { commandHash } from "../src/tool-executor.ts";

const url = process.env.PMA_TEST_DATABASE_URL;
const target = () => ({ sessionId: randomUUID(), conversationId: ROOT_CONVERSATION_ID });
const agent = { model: { provider: "faux", modelId: "faux-1" } };
const runJob = () => msg(call("job", {}), { stopReason: "toolUse" });
const secret = "test";
const user = (content: string) => ({
    source: "user" as const,
    mode: "steer" as const,
    content,
    requestKey: randomUUID(),
    senderId: "alice",
});
function latch() {
    let resolve!: () => void;
    const promise = new Promise<void>((r) => {
        resolve = r;
    });
    return { promise, resolve };
}

describe.skipIf(!url)("pressure-driven Turn parking", () => {
    let pool: Pool, admin: Pool, db: string, databaseUrl: string, wake: SessionWakeNotifier;
    let mail: PlatformMailbox, turns: PlatformTurns, replies: ToolReplies;
    const cleanup: (() => Promise<unknown>)[] = [];
    beforeEach(async () => {
        admin = new Pool({ connectionString: url });
        db = "park_" + randomUUID().replaceAll("-", "");
        await admin.query("CREATE DATABASE " + db);
        const u = new URL(url!);
        u.pathname = "/" + db;
        databaseUrl = u.href;
        pool = new Pool({ connectionString: databaseUrl });
        await migratePostgres(pool);
        wake = new SessionWakeNotifier(pool.options);
        mail = new PlatformMailbox(pool, wake);
        replies = new ToolReplies(pool);
        turns = new PlatformTurns(pool, wake);
    });
    afterEach(async () => {
        while (cleanup.length) await cleanup.pop()!();
        await wake.close();
        await replies.close();
        await pool.end();
        await admin.query("DROP DATABASE " + db);
        await admin.end();
    });

    async function start(address: ReturnType<typeof target>, content = "job") {
        await turns.configure(address, agent);
        return mail.accept(address, user(content));
    }

    it("blocks cutover on live work and removes result routing on existing databases", async () => {
        const a = target();
        await start(a);
        await pool.query(`
            DROP FUNCTION pma_platform.apply_agent_command(uuid,bigint,uuid);
            CREATE FUNCTION pma_platform.route_agent_result() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'old trigger'; END $$;
            CREATE CONSTRAINT TRIGGER route_agent_result AFTER INSERT ON pi_durable.entries
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION pma_platform.route_agent_result();
        `);
        await expect(migratePostgres(pool)).rejects.toThrow("Drain Turns");
        await turns.requestStop(a.sessionId, (await turns.active(a.sessionId))!.id);
        await migratePostgres(pool);
        await migratePostgres(pool);
        const { rows } = await pool.query(`
            SELECT to_regprocedure('pma_platform.route_agent_result()') IS NULL AS removed,
                 NOT EXISTS(SELECT FROM pg_trigger WHERE tgname='route_agent_result') AS detached,
                 to_regprocedure('pma_platform.apply_agent_command(uuid,bigint,uuid)') IS NOT NULL AS installed
        `);
        expect(rows).toEqual([{ removed: true, detached: true, installed: true }]);
    });

    async function claimJob() {
        const a = target();
        const workspace = { workspaceId: "original", cwd: "/workspace" };
        await turns.configure(a, { ...agent, workspace });
        await mail.accept(a, user("append"));
        const leases = new SessionLeases(pool, 30_000, wake, "delayed");
        const claim = (await leases.claimNext())!;
        const command = { name: "append", arguments: { text: "hello", path: "out" } };
        const address: ReplyAddress = {
            id: randomUUID(),
            taskId: 12 as ReplyAddress["taskId"],
            epoch: claim.epoch,
            sessionId: a.sessionId,
            deadline: Date.now() + 30_000,
            commandHash: commandHash(command),
        };
        const request: ToolRequest = { address, command, epoch: claim.epoch, leaseId: claim.leaseId };
        return { a, workspace, claim, leases, request, address };
    }

    it("keeps both accepted results on reopen after an MCP grant disappears without offering the tool again", async () => {
        const a = target();
        await turns.configure(a, { model: { provider: "pma-test", modelId: "faux-1" } });
        const letter = await mail.accept(a, user("test"));
        const leases = new SessionLeases(pool, 30000);
        const lease = (await leases.claimNext())!;
        const name = "mcp__test_00000000000000000000__create";
        const addresses: ReplyAddress[] = [];
        const executor = new ToolExecutor(pool, async (job) => {
            addresses.push(job.address);
        });
        const jobs = new SessionJobs(pool, lease, () => {
            throw Error("refused");
        }, () => true);
        const open = async (recover: boolean) => {
            const db = await PostgresStorage.open(pool, a.sessionId, lease);
            const owner = await openHarness(db, { extensions: [jobs.extension()] });
            await installMcp(owner.registry, owner.harness, context, recover, jobs, lease, {
                catalog: async () =>
                    recover
                        ? []
                        : [
                              {
                                  name,
                                  description: "Create a ticket",
                                  parameters: { type: "object", properties: {} },
                              },
                          ],
                submit: (request) => executor.submit(request),
            });
            return owner;
        };
        const first = await open(false);
        try {
            await mail.reserveSession(a.sessionId, lease, false);
            first.faux.setResponses([
                msg(call("tool_search", { query: "ticket" }), { stopReason: "toolUse" }),
                msg([call(name, {}), call(name, {})], { stopReason: "toolUse" }),
            ]);
            await first.root.submit(
                { type: "input", content: "test", requestId: "platform-mail:" + letter.id },
                context,
            );
            await expect.poll(() => addresses.length === 2 && !first.harness.wake().active).toBe(true);
        } finally {
            await first.harness.close(context);
        }
        const next = await open(true);
        try {
            let last = "",
                names: string[] = [];
            next.faux.setResponses([
                ({ messages }) => {
                    names = getCurrentTools(messages).map((t) => t.name);
                    last = JSON.stringify(messages);
                    return msg("done");
                },
            ]);
            for (const [i, address] of addresses.entries())
                expect(await replies.accept(address, "saved-result-" + i)).toBe("saved");
            await deliverReplies(pool, a.sessionId, next.harness, context, () => false);
            next.harness.resume();
            await expect.poll(() => last).toContain("saved-result-1");
            expect(last).toContain("saved-result-0");
            expect(names).not.toContain(name);
            await next.harness.waitForIdle(context);
            expect(addresses).toHaveLength(2);
        } finally {
            await next.harness.close(context);
        }
    });

    it("saves a slow reply after parking, wakes the Turn and resumes without a second send", async () => {
        const a = target();
        await turns.configure(a, { model: { provider: "pma-test", modelId: "faux-1" } });
        const letter = await mail.accept(a, user("test"));
        const leases = new SessionLeases(pool, 30000);
        const lease = (await leases.claimNext())!;
        const requests: ToolRequest[] = [];
        let preparations = 0;
        const open = async (claim: typeof lease) => {
            const jobs = new SessionJobs(pool, claim, () => { throw Error("refused"); }, () => true);
            return openHarness(await PostgresStorage.open(pool, a.sessionId, claim), {
                extensions: [jobs.extension(), sandboxTools(jobs, {
                    async prepare() {
                        preparations++;
                        return { decision: "ready", route: { backend: "test", allocation: randomUUID(), boot: randomUUID() },
                            numbers: [randomUUID()] };
                    },
                    async execute(_route, request) {
                        requests.push(request);
                        return { decision: "pending" };
                    },
                })],
            });
        };
        const first = await open(lease);
        try {
            await mail.reserveSession(a.sessionId, lease, false);
            first.faux.setResponses([msg(call("bash", { command: "pwd" }), { stopReason: "toolUse" })]);
            await first.root.submit({ type: "input", content: "test", requestId: "platform-mail:" + letter.id }, context);
            await expect.poll(() => requests.length === 1 && !first.harness.wake().active).toBe(true);
        } finally {
            await first.harness.close(context);
        }
        const { address } = requests[0];
        expect(await turns.park(lease, address.deadline!)).toBe(true);
        expect((await turns.active(a.sessionId))?.state).toBe("sleeping");
        expect((await pool.query("SELECT FROM pma_platform.tool_operations")).rowCount).toBe(0);
        expect(await replies.saveSandbox({ ...address, id: randomUUID() }, lease.leaseId, "wrong")).toBe("unrecognized");
        expect(await replies.saveSandbox(address, lease.leaseId, "saved")).toBe("saved");
        expect(await replies.saveSandbox(address, lease.leaseId, "saved")).toBe("duplicate");
        expect(await replies.saveSandbox(address, lease.leaseId, "changed")).toBe("conflict");
        expect((await turns.active(a.sessionId))?.state).toBe("queued");
        const second = await open((await leases.claimNext())!);
        try {
            let received = "";
            second.faux.setResponses([({ messages }) => { received = JSON.stringify(messages); return msg("done"); }]);
            await deliverReplies(pool, a.sessionId, second.harness, context, () => false);
            second.harness.resume();
            await expect.poll(() => received).toContain("saved");
            await second.harness.waitForIdle(context);
            expect(requests).toHaveLength(1);
            expect(preparations).toBe(1);
            expect(await replies.saveSandbox(address, lease.leaseId, "late")).toBe("closed");
            expect((await pool.query("SELECT FROM pma_platform.tool_operations")).rowCount).toBe(0);
        } finally {
            await second.harness.close(context);
        }
    });

    it.each(["before prepare", "during prepare", "during memo"] as const)(
        "blocks a new workspace send when the local grant closes %s", async (phase) => {
            const { claim, request } = await claimJob();
            let live = phase !== "before prepare";
            const jobs = new SessionJobs(pool, claim, () => { throw Error("unexpected refusal"); }, () => live);
            let prepares = 0, sends = 0, writes = 0;
            const channel = workspaceChannel({
                async prepare() {
                    prepares++;
                    if (phase === "during prepare") live = false;
                    return { decision: "ready", numbers: [randomUUID()],
                        route: { allocation: randomUUID(), boot: randomUUID(), backend: "test" } };
                },
                async execute() { sends++; return { decision: "pending" }; },
            });
            const api = {
                taskId: request.address.taskId,
                now: Date.now,
                async memo(...args: unknown[]) {
                    if (args.length === 2) return;
                    writes++;
                    if (phase === "during memo") live = false;
                    return args[1];
                },
            } as unknown as Parameters<SessionJobs["workspace"]>[0];
            expect(await jobs.workspace(api, context, 30000, request.command, channel)).toMatchObject({
                isError: true, output: [{ text: expect.stringContaining("No command was sent") }],
            });
            expect(prepares).toBe(phase === "before prepare" ? 0 : 1);
            expect(writes).toBe(phase === "during memo" ? 1 : 0);
            expect(sends).toBe(0);
        },
    );

    it("reentering a memoized workspace Task cannot spend a second number after losing the response", async () => {
        const { claim, request } = await claimJob();
        const jobs = new SessionJobs(pool, claim, () => { throw Error("refused"); }, () => true);
        let prepares = 0, sends = 0, stored: unknown;
        const channel = workspaceChannel({
            async prepare() {
                prepares++;
                return { decision: "ready", numbers: [randomUUID()],
                    route: { allocation: randomUUID(), boot: randomUUID(), backend: "test" } };
            },
            async execute() { sends++; throw Error("HTTP response lost"); },
        });
        const api = {
            taskId: request.address.taskId,
            now: Date.now,
            async memo(...args: unknown[]) {
                if (args.length === 3) stored ??= args[1];
                return stored;
            },
        } as unknown as Parameters<SessionJobs["workspace"]>[0];
        for (let i = 0; i < 2; i++) {
            expect(await jobs.workspace(api, context, 30000, request.command, channel)).toMatchObject({
                isError: true, output: [{ text: expect.stringContaining("Outcome unknown") }],
            });
        }
        expect([prepares, sends]).toEqual([1, 1]);
    });

    it("admits once across replicas before projection, retains the Turn workspace and only signals real results", async () => {
        const { a, workspace, request, address } = await claimJob();
        await turns.configure(a, { ...agent, workspace: { ...workspace, workspaceId: "replacement" } });
        const dispatched: unknown[] = [];
        const replicas = [0, 1].map(
            () =>
                new ToolExecutor(pool, async (job) => {
                    dispatched.push(job);
                }),
        );
        expect(await replies.accept(address, "no admission")).toBe("unrecognized");
        const answers = await Promise.all(Array.from({ length: 16 }, (_, i) => replicas[i % 2].submit(request)));
        expect(answers.filter((v) => v === "accepted")).toHaveLength(1);
        expect(answers.filter((v) => v === "duplicate")).toHaveLength(15);
        expect(dispatched).toEqual([{ address, command: request.command, workspace }]);
        expect((await pool.query("SELECT * FROM pi_durable.tasks")).rowCount).toBe(0);
        expect((await mail.pendingWork([a.sessionId])).some((row) => row.conversation_id === null)).toBe(false);
        const change = { name: "append", arguments: { path: "out", text: "changed" } };
        expect(
            await replicas[0].submit({
                ...request,
                command: change,
                address: { ...address, commandHash: commandHash(change) },
            }),
        ).toBe("conflict");
        expect(await replicas[0].submit({ ...request, address: { ...address, id: randomUUID() } })).toBe("conflict");
        expect(
            await replicas[0].submit({ ...request, address: { ...address, taskId: 13 as ReplyAddress["taskId"] } }),
        ).toBe("conflict");
        expect(await replies.accept({ ...address, deadline: null }, "wrong deadline")).toBe("unrecognized");
        expect(await replies.accept(address, "saved early")).toBe("saved");
        expect(await replicas[1].submit(request)).toBe("duplicate");
        expect(dispatched).toHaveLength(1);
    });

    it.each(["stop", "lease", "reservation", "epoch", "deadline"] as const)(
        "refuses the first dispatch after a change to %s",
        async (reason) => {
            const { a, claim, leases, request, address } = await claimJob();
            const executor = new ToolExecutor(pool, async () => {
                throw Error("unauthorized dispatch");
            });
            if (reason === "stop") await turns.requestStop(a.sessionId, claim.turn.id);
            if (reason === "lease") await leases.expire(claim);
            if (reason === "reservation")
                await pool.query("UPDATE pma_platform.session_fencing SET epoch_reserved=true");
            if (reason === "epoch") request.epoch = "2";
            if (reason === "deadline") address.deadline = Date.now() - 1;
            expect(await executor.submit(request)).toBe(
                reason === "stop" ? "stopped" : reason === "deadline" ? "expired" : "fenced",
            );
            expect((await pool.query("SELECT FROM pma_platform.tool_operations")).rowCount).toBe(0);
        },
    );

    it("keeps a committed admission across an uncertain dispatch and a new lease", async () => {
        const { claim, request } = await claimJob();
        let calls = 0;
        const first = new ToolExecutor(pool, async () => {
            calls++;
            throw Error("lost reply");
        });
        await expect(first.submit(request)).rejects.toThrow("lost reply");
        const other = new ToolExecutor(pool, async () => {
            calls++;
        });
        expect(await other.submit(request)).toBe("duplicate");
        const next = randomUUID();
        await pool.query("UPDATE pma_platform.turns SET lease_id=$1 WHERE id=$2", [next, claim.turn.id]);
        expect(await other.submit(request)).toBe("fenced");
        expect(await other.submit({ ...request, leaseId: next })).toBe("duplicate");
        expect(calls).toBe(1);
    });

    async function lab(kafka = true, real = false, delayProjector = false) {
        const topic = randomUUID();
        const projection = new PartitionProjection(pool, topic, 0, 0n);
        const records: ProjectionRecord[] = [];
        let queue = Promise.resolve();
        const errors: unknown[] = [];
        const hooks = {
            topic,
            defer: false,
            beforePark: async (_r: SessionRecord) => {},
            beforeAck: async (_address: ReplyAddress) => {},
            beforeSleep: async () => {},
            beforeResult: async () => {},
            replay: "safe" as "safe" | "unsafe",
            loseDispatchAck: false,
            pressure: false,
            utilization: 0,
            initialCapacity: undefined as number | undefined,
            residency: 0,
            timeout: 120_000 as number | null,
        };
        const writer: KafkaWriter = {
            topic,
            async disconnect() {},
            async publish(record) {
                const offset = BigInt(records.length);
                const r = { offset, record: decodeSessionRecord(record.sessionId, encodeSessionRecord(record)) };
                records.push(r);
                if (hooks.defer) return { partition: 0, offset };
                const step = queue.then(async () => {
                    if (record.kind === "work_parked") await hooks.beforePark(record);
                    await projection.apply([r]);
                });
                queue = step.catch((e) => {
                    errors.push(e);
                });
                await step;
                return { partition: 0, offset };
            },
        };
        const launch = latch();
        if (!delayProjector) launch.resolve();
        let liveWriter: KafkaWriter | undefined;
        if (real) {
            const brokers = process.env.PMA_TEST_KAFKA_BROKERS!;
            const admin = new KafkaJS.Kafka({ kafkaJS: { brokers: brokers.split(",") } }).admin();
            await admin.connect();
            await admin.createTopics({
                topics: [
                    {
                        topic,
                        numPartitions: 3,
                        replicationFactor: 3,
                        configEntries: [{ name: "min.insync.replicas", value: "2" }],
                    },
                ],
            });
            cleanup.push(async () => {
                await admin.deleteTopics({ topics: [topic] });
                await admin.disconnect();
            });
            liveWriter = await connectKafkaWriter(brokers, topic);
            cleanup.push(() => liveWriter!.disconnect());
            const abort = new AbortController();
            const run = launch.promise.then(() =>
                runKafkaProjector({ pool, brokers, topic, signal: abort.signal, onError: (e) => errors.push(e) }),
            );
            cleanup.push(async () => {
                abort.abort();
                launch.resolve();
                await run;
            });
        }
        const scheduler = await startWakeScheduler({
            databaseUrl,
            secret,
            pollMs: 50,
            kafkaTopic: kafka ? topic : undefined,
            onError: (e) => errors.push(e),
        });
        let schedulerOpen = true;
        const closeScheduler = async () => {
            if (schedulerOpen) {
                schedulerOpen = false;
                await scheduler.close();
            }
        };
        cleanup.push(closeScheduler);
        if (kafka) {
            const publisher = startFencePublisher({
                pool,
                kafka: liveWriter ?? writer,
                refreshMs: 50,
                onError: (e) => errors.push(e),
            });
            cleanup.push(() => publisher.close());
        }
        const addresses: ReplyAddress[] = [];
        const requests: ToolRequest[] = [];
        const executor = new ToolExecutor(pool, async ({ address }) => {
            addresses.push(address);
            if (hooks.loseDispatchAck) throw Error("Dispatch confirmation lost");
            await hooks.beforeAck(address);
        });
        const addWorker = (maxSessions = 1, tokensPerSecond = 1_000_000, workspace?: WorkspaceTransport) => {
            const faux = fauxProvider({ tokensPerSecond });
            const models = createModels();
            models.setProvider(faux.provider);
            const worker = startSessionWorker({
                pool,
                models,
                agent,
                secret,
                maxSessions,
                leaseMs: real ? (delayProjector ? 1500 : 30000) : 3000,
                schedulerUrl: `ws://127.0.0.1:${scheduler.port}/worker`,
                kafka: kafka ? (liveWriter ?? writer) : undefined,
                onError: (e) => errors.push(e),
                initialCapacity: hooks.initialCapacity,
                waitResidencyMs: hooks.residency,
                underMemoryPressure: () => hooks.pressure,
                sampleLoad: () => ({ utilization: hooks.utilization, lagMs: 0, memory: 0.4 }),
                memoryCheckMs: 40,
                sessionExtensions: (jobs) => [
                    ...(workspace ? [sandboxTools(jobs, workspace)] : []),
                    defineExtension({
                        name: "fake",
                        tools: [
                            defineTool({
                                name: "job",
                                description: "simulated operation",
                                parameters: Type.Object({}),
                                replay: hooks.replay,
                                execute: async (args, api, ctx) => {
                                    const result = await jobs.wait(
                                        api,
                                        ctx,
                                        hooks.timeout,
                                        { name: "job", arguments: { ...args } },
                                        async (request) => {
                                            requests.push(request);
                                            return executor.submit(request);
                                        },
                                    );
                                    if (result.kind === "sleep") await hooks.beforeSleep();
                                    else await hooks.beforeResult();
                                    return result;
                                },
                            }),
                        ],
                    }),
                ],
            });
            cleanup.push(() => worker.stop(1000));
            return { faux, worker };
        };
        return {
            addWorker, projection,
            errors,
            records,
            addresses,
            requests,
            executor,
            hooks,
            scheduler,
            closeScheduler,
            writer,
            launch,
        };
    }

    function toolWrites(records: ProjectionRecord[]) {
        return records.flatMap(({ record }) => record.kind === "commit"
            ? record.writes.flatMap(write => write.type === "task" && write.value.kind === "pi.tool" ? [write.value] : [])
            : []);
    }

    it("keeps the end of Bash and the beginning of read through Pi's line limit", async () => {
        const { addWorker, errors } = await lab();
        const output = "first-row\n" + "log\n".repeat(2400) + "last-row";
        const { faux } = addWorker(1, 1_000_000, {
            async prepare() {
                return { decision: "ready", route: { backend: "test", allocation: randomUUID(), boot: randomUUID() },
                    numbers: [randomUUID(), randomUUID()] };
            },
            async execute() {
                return { decision: "inline", reply: { text: output, isError: false } };
            },
        });
        const seen = new Map<string, string>();
        faux.setResponses([
            msg([call("bash", { command: "pwd" }), call("read", { path: "log" })], { stopReason: "toolUse" }),
            ({ messages }) => {
                for (const m of messages) if (m.role === "toolResult" && m.content[0]?.type === "text")
                    seen.set(m.toolName, m.content[0].text);
                return msg("done");
            },
        ]);
        const a = target();
        const letter = await start(a);
        await expect.poll(() => mail.status(a, letter.id)).toMatchObject({ submissionStatus: "done" });
        expect(seen.get("bash")).toBe("log\n".repeat(1999) + "last-row");
        expect(seen.get("read")).toBe("first-row\n" + "log\n".repeat(1999));
        expect(errors).toEqual([]);
    });

    it("defers workspace progress across warm claims and confirms each operation before dispatch", async () => {
        const { addWorker, writer, records, errors } = await lab();
        const opened = vi.spyOn(Harness, "open");
        const progress = () => {
            const settings = opened.mock.calls.at(-1)?.[1].settings;
            return (typeof settings === "function" ? settings() : settings)?.progress;
        };
        const confirmed: ProjectionRecord[] = [];
        const publish = writer.publish;
        writer.publish = async record => {
            const ack = await publish(record);
            confirmed.push(records[Number(ack.offset)]);
            return ack;
        };
        const sent: { progress?: number; saved: unknown; id: string }[] = [], text: unknown[] = [];
        const { faux, worker } = addWorker(1, 1_000_000, {
            async prepare() {
                return { decision: "ready", route: { backend: "test", allocation: randomUUID(), boot: randomUUID() },
                    numbers: [randomUUID(), randomUUID()] };
            },
            async execute(_route, { address }) {
                const task = toolWrites(confirmed).findLast(t => t.id === address.taskId);
                sent.push({ progress: progress()?.persistWithinMs, saved: task?.memos?.["pma.operation"], id: address.id });
                return { decision: "inline", reply: { text: "ok", isError: false } };
            },
        });
        const a = target();
        try {
            for (const content of ["first", "again"]) {
                const bash = () => call("bash", { command: "pwd" });
                faux.setResponses([msg([bash(), bash()], { stopReason: "toolUse" }), () => {
                    text.push(progress());
                    return msg("done");
                }]);
                const letter = await start(a, content);
                await expect.poll(() => mail.status(a, letter.id)).toMatchObject({ submissionStatus: "done" });
                await expect.poll(() => worker.activeSessions).toBe(0);
            }
            expect(worker.stats).toMatchObject({ harnessOpens: 1, warmHarnessHits: 1 });
            expect(sent).toHaveLength(4);
            expect(new Set(sent.map(item => item.id)).size).toBe(4);
            for (const item of sent) expect(item).toMatchObject({ progress: 100, saved: { id: item.id } });
            expect(text).toEqual(Array(2).fill({ partialIntervalMs: 250, persistWithinMs: 0 }));
            expect(errors).toEqual([]);
        } finally {
            opened.mockRestore();
        }
    });

    async function commandBatch() {
        const { a, claim, address, leases, workspace } = await claimJob();
        const projector = new PartitionProjection(pool, "delayed", 0, 0n);
        const args = { task: "check", context: "fresh", name: "helper" };
        const op = { id: address.id, tool: "subagent", kind: "platform", childId: randomUUID(), messageId: randomUUID(),
            agent, arguments: args, workspace, commandHash: commandHash({ name: "subagent", arguments: args }) };
        const commit = (offset: number, terminal = false): ProjectionRecord => {
            const task = {
                id: address.taskId, kind: "pi.tool", conversationId: 1, version: 5,
                background: false, abortRequested: false, input: {},
                ...(terminal ? {} : { memos: { "pma.operation": op } }),
                state: terminal ? { status: "terminal", outcome: { status: "aborted" } }
                    : { status: "running", checkpoint: { phase: "execute" } },
            };
            return { offset: BigInt(offset), record: { kind: "commit", epoch: claim.epoch, sessionId: a.sessionId,
                seq: Number(claim.projectedNextSeq) + offset, nextId: 13,
                writes: [{ type: "task", value: task }] } as unknown as SessionRecord };
        };
        const queue = async () => (await pool.query("SELECT operation_id,state,content FROM pma_platform.tool_operations")).rows;
        return { a, claim, leases, op, commit, queue, projector };
    }

    it("admits the original command once across a handoff and rejects an obsolete writer", async () => {
        const { a, claim, leases, op, commit, projector, queue } = await commandBatch();
        await leases.expire(claim);
        await pool.query("SELECT pma_platform.expire_turn_leases(128)");
        await projector.apply([commit(0), { offset: 1n, record: { kind: "fence", epoch: "2", sessionId: a.sessionId } }]);
        expect(await queue()).toMatchObject([{ operation_id: op.id, state: "pending" }]);
        op.id = randomUUID();
        await projector.apply([commit(2)]);
        expect((await Promise.all(Array.from({ length: 6 }, () => executeNextCommand(pool)))).filter(Boolean)).toHaveLength(1);
        expect((await queue())[0]).toMatchObject({ state: "completed", content: { tool: "subagent" } });
        expect(await listAgents(pool, a.sessionId)).toHaveLength(1);
        expect((await pool.query("SELECT FROM pma_platform.user_or_agent_messages WHERE source='agent'")).rowCount).toBe(1);
    });

    it("keeps accepted work across Stop, terminal coalescing and Turn cleanup, without waking the parent", async () => {
        const { a, claim, op, commit, projector, queue } = await commandBatch();
        await turns.requestStop(a.sessionId, claim.turn.id);
        await projector.apply([commit(0), commit(1,true)]);
        await pool.query("SELECT pma_platform.settle_session_turn($1,true)",[a.sessionId]);
        expect(await turns.active(a.sessionId)).toBeUndefined();
        expect(await queue()).toMatchObject([{ state:"pending" }]);
        await turns.configure(a, { ...agent, workspace: { workspaceId:"other", cwd:"/changed" } });
        expect(await executeNextCommand(pool)).toBe(true);
        expect(await queue()).toEqual([]);
        expect(await turns.active(a.sessionId)).toBeUndefined();
        expect(await turns.active(op.childId)).toMatchObject({ state:"queued", workspace:op.workspace });
        expect(await executeNextCommand(pool)).toBe(false);
    });

    it("queues only the first matching memo, refusing a later conflicting identity", async () => {
        const { op, projector, commit, queue } = await commandBatch();
        await projector.apply([commit(0),commit(1)]);
        expect(await queue()).toHaveLength(1);
        op.id = randomUUID();
        await expect(projector.apply([commit(2)])).rejects.toThrow("Conflicting platform command");
        expect((await pool.query("SELECT next_offset FROM pi_durable.projection_offsets")).rows[0].next_offset).toBe("2");
        expect(await queue()).toHaveLength(1);
    });

    it("rolls back conflicting commands in one batch together with the offset", async () => {
        const { op, projector, commit, queue } = await commandBatch();
        const first = structuredClone(commit(0));
        op.messageId = randomUUID();
        await expect(projector.apply([first, commit(1)])).rejects.toThrow("Conflicting platform command");
        expect(await queue()).toEqual([]);
        expect((await pool.query("SELECT FROM pi_durable.projection_offsets")).rowCount).toBe(0);
    });

    it("keeps a failing command pending without starving a different Session", async () => {
        const { op, commit, projector, queue } = await commandBatch();
        await projector.apply([commit(0)]);
        const other = target();
        await turns.configure(other, agent);
        await pool.query(`
            INSERT INTO pma_platform.tool_operations(session_id,task_id,operation_id,state,content)
            SELECT $1,task_id,$2,state,content||jsonb_build_object('id',$2::uuid,'childId',gen_random_uuid(),
                'messageId',gen_random_uuid(),'workspace',null)
            FROM pma_platform.tool_operations
        `, [other.sessionId, randomUUID()]);
        const { rows: [first, second] } = await pool.query(
            "SELECT session_id,operation_id FROM pma_platform.tool_operations ORDER BY session_id");
        expect([first.operation_id, second.operation_id]).toContain(op.id);
        await pool.query(`
            CREATE FUNCTION stall_one() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'failed command'; END $$;
            CREATE TRIGGER fail_one BEFORE UPDATE OF state ON pma_platform.tool_operations
              FOR EACH ROW WHEN (OLD.session_id='${first.session_id}') EXECUTE FUNCTION stall_one()
        `);
        const errors: unknown[] = [];
        const loop = startPlatformCommands(databaseUrl, error => errors.push(error));
        try {
            await expect.poll(queue).toContainEqual(expect.objectContaining({
                operation_id: second.operation_id, state: "completed",
            }));
            expect(errors.some(e => e instanceof Error && e.message === "failed command")).toBe(true);
            expect(await listAgents(pool, first.session_id)).toHaveLength(0);
            expect(await listAgents(pool, second.session_id)).toHaveLength(1);
            await pool.query("DROP TRIGGER fail_one ON pma_platform.tool_operations");
            loop.wake();
            await expect.poll(async () => (await queue()).filter(row => row.state === "pending")).toHaveLength(0);
            expect(await listAgents(pool, first.session_id)).toHaveLength(1);
        } finally {
            await loop.close();
        }
    });

    it("reports an unrepresentable command before staging it in the Session log", async () => {
        const { addWorker, records, errors } = await lab();
        const a = target();
        const { faux } = addWorker();
        let reply = "";
        faux.setResponses([
            msg(call("subagent", { context: "fresh", task: "before\u0000after" }), { stopReason: "toolUse" }),
            ({ messages }) => { reply = JSON.stringify(messages); return msg("done"); },
        ]);
        const letter = await start(a);
        await expect.poll(() => mail.status(a, letter.id)).toMatchObject({ submissionStatus: "done" });
        expect(reply).toContain("without NUL");
        expect(toolWrites(records).some(task => task.memos?.["pma.operation"])).toBe(false);
        expect(await listAgents(pool, a.sessionId)).toHaveLength(0);
        expect(errors).toEqual([]);
    });

    it("returns permanent validation errors without leaving a command pending", async () => {
        const { op, projector, commit, queue } = await commandBatch();
        op.arguments.name = randomUUID();
        op.commandHash = commandHash({ name: op.tool, arguments: op.arguments });
        await projector.apply([commit(0)]);
        expect(await executeNextCommand(pool)).toBe(true);
        const [row] = await queue();
        expect(row.state).toBe("completed");
        expect(JSON.parse(row.content.result)).toMatchObject({ isError: true });
        expect(await executeNextCommand(pool)).toBe(false);
        expect((await pool.query("SELECT FROM pma_platform.agent_links")).rowCount).toBe(0);
    });

    it.each(["branch", "fresh"])("keeps %s parked until projection, survives a rollback, then wakes on the saved reply", async mode => {
        const { hooks, records, projection, addWorker, errors, scheduler, closeScheduler } = await lab();
        hooks.defer = true;
        const workspace = { workspaceId: "one", cwd: "/workspace/src" };
        const a = target();
        await turns.configure(a, { ...agent, workspace });
        const { worker, faux } = addWorker();
        faux.setResponses([async () => {
            await closeScheduler();
            return msg(call("subagent", { task: "help", context: mode }), { stopReason: "toolUse" });
        }]);
        await mail.accept(a, user("start"));
        await expect.poll(() => worker.reclaimableSlots).toBe(1);
        expect(await worker.stop(2_000)).toBe(true);
        expect(records.at(-1)?.record.kind).toBe("work_parked");
        expect(await listAgents(pool,a.sessionId)).toHaveLength(0);
        await pool.query(`CREATE FUNCTION reject_park() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'test rollback'; END $$;
            CREATE TRIGGER reject_park BEFORE UPDATE ON pma_platform.turns
            FOR EACH ROW WHEN (NEW.state='sleeping') EXECUTE FUNCTION reject_park()`);
        await expect(projection.apply(records)).rejects.toThrow("test rollback");
        expect((await pool.query("SELECT FROM pma_platform.tool_operations")).rowCount).toBe(0);
        expect((await pool.query("SELECT FROM pi_durable.projection_offsets")).rowCount).toBe(0);
        await pool.query("DROP TRIGGER reject_park ON pma_platform.turns");
        await projection.apply(records);
        expect((await turns.active(a.sessionId))?.state).toBe("sleeping");
        expect(await listAgents(pool,a.sessionId)).toHaveLength(0);
        hooks.defer = false;
        const replacement = await startWakeScheduler({
            databaseUrl, secret, port: scheduler.port, kafkaTopic: hooks.topic, onError: e => errors.push(e),
        });
        cleanup.push(() => replacement.close());
        await expect.poll(async () => (await turns.active(a.sessionId))?.state).toBe("queued");
        const [child] = await listAgents(pool,a.sessionId);
        expect(await turns.active(child.sessionId)).toMatchObject({ state:"queued", workspace });
        const next = addWorker(2);
        next.faux.setResponses([msg("done"), msg("done")]);
        await expect.poll(async () => (await pool.query("SELECT FROM pma_platform.turns WHERE state='completed'")).rowCount,
            { timeout: 5000 }).toBe(2);
        expect(await listAgents(pool, a.sessionId)).toHaveLength(1);
        expect((await pool.query("SELECT FROM pma_platform.tool_operations")).rowCount).toBe(0);
        expect(errors).toEqual([]);
    },12000);

    it("executes schedule writes through projection before listing, alongside a branch", async () => {
        const { addWorker, errors } = await lab();
        const a = target();
        const { faux } = addWorker(2);
        let seen = "";
        faux.setResponses([
            msg([call("subagent",{context:"branch",task:"review",name:"review"}),
                call("schedule",{action:"create",name:"daily",message:"review",after:"30m"}),
                call("schedule",{action:"list"})], {stopReason:"toolUse"}),
            ...Array.from({length:2}, () => ({messages}: {messages: unknown}) => {
                seen += JSON.stringify(messages);
                return msg("done");
            }),
        ]);
        const letter = await start(a);
        await expect.poll(() => mail.status(a,letter.id), {timeout:5000}).toMatchObject({ submissionStatus:"done" });
        expect(await listAgents(pool,a.sessionId)).toMatchObject([{name:"review"}]);
        expect(seen).toContain("daily");
        expect((await pool.query("SELECT name FROM pma_platform.schedules")).rows).toEqual([{name:"daily"}]);
        expect(errors).toEqual([]);
    },10000);

    it.each(["safe", "unsafe"] as const)("handles a reply before admission returns for a %s tool", async replay => {
        const { addWorker, hooks, records, addresses, requests, errors } = await lab();
        hooks.replay = replay;
        const { faux } = addWorker();
        const a = target();
        const statuses: string[] = [];
        hooks.beforeAck = async address => {
            statuses.push(await replies.accept(address, "early"));
            statuses.push(await replies.accept(address, "early"));
            await delay(50);
        };
        let output = "";
        faux.setResponses([runJob(), ({ messages }) => {
            output = JSON.stringify(messages);
            return msg("done");
        }]);
        await start(a);
        await expect.poll(() => turns.active(a.sessionId)).toBeUndefined();
        expect(statuses).toEqual(["saved", "duplicate"]);
        expect(output).toContain("early");
        expect(addresses).toHaveLength(1);
        expect(requests).toHaveLength(1);
        const tasks = toolWrites(records);
        expect(tasks.some(t => t.state.status === "sleeping")).toBe(replay === "unsafe");
        expect(tasks.filter(t => t.state.status === "terminal")).toHaveLength(1);
        if (replay === "safe") expect(JSON.stringify(tasks)).not.toContain("pi.signal.");
        expect((await pool.query("SELECT FROM pma_platform.tool_operations")).rowCount).toBe(0);
        expect(errors).toEqual([]);
    });

    async function saveSilently({ sessionId, taskId, id, epoch, deadline }: ReplyAddress) {
        const result = await pool.query("SELECT pma_platform.accept_tool_reply($1,$2,$3,$4,$5,$6) AS status",
            [sessionId, taskId, id, epoch, new Date(deadline!), JSON.stringify("silent result")]);
        expect(result.rows[0].status).toBe("saved");
    }

    it("preserves an unannounced result on Stop during a local wait", async () => {
        const { addWorker, addresses, records, errors } = await lab();
        const { faux, worker } = addWorker();
        const a = target();
        faux.setResponses([runJob()]);
        const first = await start(a);
        await expect.poll(() => worker.reclaimableSlots, { interval: 10 }).toBe(1);
        await saveSilently(addresses[0]);
        const turn = (await turns.active(a.sessionId))!;
        expect(await turns.requestStop(a.sessionId, turn.id)).toBe("requested");
        await expect.poll(() => turns.active(a.sessionId)).toBeUndefined();
        expect((await mail.status(a, first.id)).submissionStatus).toBe("unanswered");
        expect(toolWrites(records).some(t => t.state.status === "sleeping")).toBe(false);
        const results = await pool.query("SELECT record FROM pi_durable.entries WHERE record::json->>'kind'='pi.tool-result'");
        expect(results.rows).toEqual([{ record: expect.stringContaining("silent result") }]);
        expect(errors).toEqual([]);
    });

    it.each(["text", "image"])(
        "recovers a locally delivered %s reply when the lease expires before Pi stores its result",
        async (kind) => {
            const { addWorker, hooks, addresses, requests, records, errors } = await lab();
            const first = addWorker();
            const a = target(),
                read = latch(),
                release = latch();
            hooks.beforeResult = async () => {
                read.resolve();
                await release.promise;
            };
            first.faux.setResponses([runJob()]);
            const original = await start(a);
            try {
                await expect.poll(() => first.worker.reclaimableSlots, { interval: 10 }).toBe(1);
                const image = {
                    type: "image" as const,
                    mimeType: "image/gif",
                    data: "R0lGODlhAQABAIAAAAAAAP///ywAAAAAAQABAAACAUwAOw==",
                };
                expect(
                    await replies.accept(
                        addresses[0],
                        kind === "text" ? "only once" : { text: "only once", image, isError: false },
                    ),
                ).toBe("saved");
                await read.promise;
                expect(toolWrites(records).at(-1)?.state.status).toBe("running");
                const leases = new SessionLeases(pool, 3000, wake, hooks.topic);
                expect(await leases.expire({ sessionId: a.sessionId, ...requests[0] })).toBe(true);
                hooks.beforeResult = async () => {};
                const second = addWorker();
                let output = "";
                second.faux.setResponses([
                    ({ messages }) => {
                        output = JSON.stringify(messages);
                        return msg("recovered");
                    },
                ]);
                await expect
                    .poll(() => mail.status(a, original.id), { timeout: 5000 })
                    .toMatchObject({ submissionStatus: "done" });
                expect(output).toContain("only once");
                if (kind === "image") {
                    expect(output).toContain(image.data);
                    expect(JSON.stringify(toolWrites(records))).not.toContain(image.data);
                }
                expect(addresses).toHaveLength(1);
                expect(requests).toHaveLength(1);
                expect(toolWrites(records).filter((t) => t.state.status === "terminal")).toHaveLength(1);
                expect((await pool.query("SELECT FROM pma_platform.tool_operations")).rowCount).toBe(0);
                expect(errors).toEqual([]);
            } finally {
                release.resolve();
            }
        },
        10000,
    );

    it("delivers a fast and a sleeping sibling separately, even if the second notification is lost", async () => {
        const { addWorker, hooks, records, addresses, errors } = await lab();
        const { faux, worker } = addWorker();
        const a = target();
        const boundary = latch(), release = latch();
        hooks.beforeSleep = async () => {
            boundary.resolve();
            await release.promise;
        };
        let output = "";
        faux.setResponses([msg([call("job", {}), call("job", {})], { stopReason: "toolUse" }), ({ messages }) => {
            output = JSON.stringify(messages);
            return msg("done");
        }]);
        await start(a);
        try {
            await expect.poll(() => addresses.length, { interval: 10 }).toBe(2);
            expect(await replies.accept(addresses[0], "direct result")).toBe("saved");
            await boundary.promise;
            await saveSilently(addresses[1]);
        } finally {
            release.resolve();
        }
        await expect.poll(() => turns.active(a.sessionId)).toBeUndefined();
        const tasks = toolWrites(records);
        expect(new Set(tasks.filter(t => t.state.status === "sleeping").map(t => t.id))).toEqual(new Set([addresses[1].taskId]));
        expect(tasks.filter(t => t.state.status === "terminal")).toHaveLength(2);
        expect(output).toContain("direct result");
        expect(output).toContain("silent result");
        expect(addresses).toHaveLength(2);
        expect(worker.stats.parks).toBe(0);
        expect(errors).toEqual([]);
    });

    it("interrupts a short wait on pressure but keeps the slot until the sleep is durable", async () => {
        const { addWorker, hooks, addresses, errors, records } = await lab();
        const { faux, worker } = addWorker();
        const a = target(), b = target();
        const boundary = latch(), release = latch();
        hooks.beforeSleep = async () => {
            boundary.resolve();
            await release.promise;
        };
        faux.setResponses([runJob(), msg("B"), msg("A")]);
        await start(a);
        try {
            await expect.poll(() => worker.reclaimableSlots, { interval: 10 }).toBe(1);
            const began = performance.now();
            await start(b);
            await boundary.promise;
            expect(performance.now() - began).toBeLessThan(450);
            expect(worker.stats.parks).toBe(0);
            expect((await turns.active(b.sessionId))?.state).toBe("queued");
            expect(toolWrites(records).some(t => t.state.status === "sleeping")).toBe(false);
        } finally {
            release.resolve();
        }
        await expect.poll(() => turns.active(b.sessionId)).toBeUndefined();
        expect(worker.stats.parks).toBe(1);
        expect(await replies.accept(addresses[0], "original reply")).toBe("saved");
        await expect.poll(() => turns.active(a.sessionId)).toBeUndefined();
        expect(addresses).toHaveLength(1);
        expect(errors).toEqual([]);
    });

    it.each([false, true])(
        "only trades a real wait for queued work and continues on the same Turn (Kafka %s)",
        async (kafka) => {
            const a = target(),
                b = target(),
                { addWorker, addresses, errors, records } = await lab(kafka);
            const { worker, faux } = addWorker();
            const inputs: string[] = [];
            faux.setResponses([
                runJob(),
                msg("B"),
                ({ messages }) => {
                    inputs.push(JSON.stringify(messages));
                    return msg("A");
                },
            ]);
            const first = await start(a);
            await expect.poll(() => worker.reclaimableSlots).toBe(1);
            const original = await turns.active(a.sessionId);
            expect(original?.state).toBe("running");
            await delay(120);
            expect(worker.stats.parks).toBe(0);
            const other = await start(b, "do B");
            await expect
                .poll(() => mail.status(b, other.id), { timeout: 5000 })
                .toMatchObject({ submissionStatus: "done" });
            expect(await turns.active(a.sessionId)).toMatchObject({
                id: original!.id,
                state: "sleeping",
                wakeAt: expect.any(Date),
            });
            expect(worker.stats.parks).toBe(1);
            expect(addresses).toHaveLength(1);
            const { sessionId, taskId, ...operation } = addresses[0];
            const readMemo = async () => (await pool.query(
                "SELECT record::json #> '{memos,pma.operation}' AS memo FROM pi_durable.tasks WHERE session_id=$1 AND id=$2",
                [sessionId, taskId],
            )).rows[0].memo;
            expect(await readMemo()).toEqual(operation);
            await mail.accept(a, user("steer after tool"));
            await delay(100);
            expect((await turns.active(a.sessionId))?.state).toBe("sleeping");
            expect(await replies.accept(addresses[0], "completed once")).toBe("saved");
            await expect
                .poll(() => mail.status(a, first.id), { timeout: 5000 })
                .toMatchObject({ submissionStatus: "done" });
            expect(inputs[0]).toContain("completed once");
            expect(inputs[0]).toContain("steer after tool");
            expect(addresses).toHaveLength(1);
            expect(await readMemo()).toBeNull();
            expect(await replies.accept(addresses[0], "again")).toBe("closed");
            expect(
                (
                    await pool.query("SELECT id,state,lease_id FROM pma_platform.turns WHERE session_id=$1", [
                        a.sessionId,
                    ])
                ).rows,
            ).toEqual([{ id: original!.id, state: "completed", lease_id: null }]);
            expect(
                (await pool.query("SELECT epoch FROM pma_platform.session_fencing WHERE session_id=$1", [a.sessionId]))
                    .rows[0].epoch,
            ).toBe("1");
            expect(records.filter((r) => r.record.kind === "work_parked")).toHaveLength(kafka ? 1 : 0);
            expect(errors).toEqual([]);
        },
        10000,
    );

    it("reports uncertain delivery to Pi and never resends the command", async () => {
        const { addWorker, hooks, addresses, errors } = await lab();
        hooks.loseDispatchAck = true;
        const { faux } = addWorker();
        const a = target();
        let output = "";
        faux.setResponses([
            runJob(),
            ({ messages }) => {
                output = JSON.stringify(messages);
                return msg("check the file");
            },
        ]);
        const first = await start(a);
        await expect.poll(() => mail.status(a, first.id)).toMatchObject({ submissionStatus: "done" });
        expect(output).toContain("Outcome unknown");
        expect(addresses).toHaveLength(1);
        expect(await replies.accept(addresses[0], "late")).toBe("closed");
        expect(errors).toEqual([]);
    });

    it("offers a native continue after stopping text generation, with only one actual user input", async () => {
        const { addWorker, errors } = await lab(false);
        const { faux } = addWorker(1, 30);
        const a = target();
        const began = latch();
        let inputs: string[] = [];
        faux.setResponses([
            () => {
                began.resolve();
                return msg("working ".repeat(200));
            },
            ({ messages }) => {
                inputs = messages.filter((m) => m.role === "user").map((m) => JSON.stringify(m.content));
                return msg("ok");
            },
        ]);
        await start(a, "finish my work");
        await began.promise;
        await delay(150);
        const turn = (await turns.active(a.sessionId))!;
        await turns.requestStop(a.sessionId, turn.id);
        await expect.poll(() => turns.continuationOffer(a.sessionId)).toMatchObject({ action: "continue" });
        expect(await turns.continueAfterStop(a.sessionId, turn.id)).toBe("queued");
        await expect.poll(() => turns.active(a.sessionId)).toBeUndefined();
        expect(inputs).toEqual([expect.stringContaining("finish my work")]);
        expect(errors).toEqual([]);
    }, 10000);

    it("keeps a resident job when another Worker offers a free slot", async () => {
        const { addWorker, errors, addresses, scheduler } = await lab();
        const a = target(),
            b = target();
        const x = addWorker();
        x.faux.setResponses([runJob(), msg("finish A")]);
        const mailA = await start(a);
        await expect.poll(() => x.worker.reclaimableSlots).toBe(1);
        const y = addWorker();
        y.faux.setResponses([msg("finish B")]);
        await expect.poll(() => scheduler.waitingWorkers).toBe(1);
        const mailB = await start(b);
        await expect.poll(() => mail.status(b, mailB.id)).toMatchObject({ submissionStatus: "done" });
        expect(x.worker.stats.parks).toBe(0);
        expect(await replies.accept(addresses[0], "result")).toBe("saved");
        await expect.poll(() => mail.status(a, mailA.id)).toMatchObject({ submissionStatus: "done" });
        expect(x.worker.stats.harnessOpens).toBe(1);
        expect(errors).toEqual([]);
    });

    it("saves a result arriving between close and projection and rejects a duplicate marker", async () => {
        const { addWorker, hooks, errors, addresses, writer } = await lab();
        const { worker, faux } = addWorker();
        const a = target(),
            b = target(),
            received = latch(),
            ack = latch(),
            finish = latch();
        let marker!: SessionRecord;
        hooks.beforePark = async (record) => {
            marker = record;
            received.resolve();
            await ack.promise;
        };
        const hold = async () => {
            await finish.promise;
            return msg("finish");
        };
        faux.setResponses([runJob(), hold, hold]);
        try {
            const first = await start(a);
            await expect.poll(() => worker.reclaimableSlots).toBe(1);
            await start(b);
            await received.promise;
            expect(worker.activeSessions).toBe(1);
            expect((await turns.active(a.sessionId))?.state).toBe("running");
            expect(await replies.accept(addresses[0], "early")).toBe("saved");
            expect(await replies.accept(addresses[0], "early")).toBe("duplicate");
            expect(await replies.accept(addresses[0], "other")).toBe("conflict");
            ack.resolve();
            await expect.poll(() => worker.stats.parks).toBe(1);
            await expect.poll(async () => (await turns.active(a.sessionId))?.state).toBe("running");
            const before = (
                await pool.query("SELECT lease_id FROM pma_platform.turns WHERE session_id=$1", [a.sessionId])
            ).rows[0];
            await writer.publish(marker);
            expect(
                (await pool.query("SELECT lease_id FROM pma_platform.turns WHERE session_id=$1", [a.sessionId]))
                    .rows[0],
            ).toEqual(before);
            finish.resolve();
            await expect.poll(() => mail.status(a, first.id)).toMatchObject({ submissionStatus: "done" });
            expect(errors).toEqual([]);
        } finally {
            ack.resolve();
            finish.resolve();
        }
    }, 10000);
    it.each(["resident", "parked", "during handoff"] as const)(
        "stops a %s job and never resumes its model",
        async (phase) => {
            const { addWorker, hooks, errors, addresses } = await lab();
            const { worker, faux } = addWorker();
            const a = target();
            let generated = 0;
            const entered = latch(),
                finish = latch();
            if (phase === "during handoff")
                hooks.beforePark = async () => {
                    entered.resolve();
                    await finish.promise;
                };
            faux.setResponses([
                runJob(),
                () => {
                    generated++;
                    return msg("continue later");
                },
            ]);
            try {
                const first = await start(a);
                await expect.poll(() => worker.reclaimableSlots).toBe(1);
                const original = await turns.active(a.sessionId);
                if (phase !== "resident") hooks.pressure = true;
                if (phase === "parked")
                    await expect.poll(() => turns.active(a.sessionId)).toMatchObject({ state: "sleeping" });
                if (phase === "during handoff") await entered.promise;
                hooks.pressure = false;
                const unplaced = await mail.accept(a, user("take this back"));
                expect(await turns.requestStop(a.sessionId, original!.id)).toBe("requested");
                expect(await turns.requestStop(a.sessionId, original!.id)).toBe("already_requested");
                finish.resolve();
                await expect.poll(() => turns.active(a.sessionId), { timeout: 5000 }).toBeUndefined();
                expect(await mail.status(a, first.id)).toMatchObject({ submissionStatus: "unanswered" });
                expect(await mail.status(a, unplaced.id)).toMatchObject({ state: "withdrawn" });
                expect(generated).toBe(0);
                expect(addresses.length).toBe(1);
                const schedule = await mail.accept(a, { ...user("schedule"), source: "schedule" });
                await delay(120);
                expect(await turns.active(a.sessionId)).toBeUndefined();
                if (phase === "resident") {
                    expect(await turns.resumeMail(a.sessionId)).toBe(true);
                } else {
                    expect(await turns.continuationOffer(a.sessionId)).toEqual({
                        stoppedTurnId: original!.id,
                        action: "mail",
                    });
                    expect(await turns.continueAfterStop(a.sessionId, original!.id)).toBe("queued");
                }
                await expect.poll(() => mail.status(a, schedule.id)).toMatchObject({ submissionStatus: "done" });
                expect(await turns.requestStop(a.sessionId, original!.id)).toBe("already_requested");
                expect(generated).toBe(1);
                expect(
                    (await pool.query("SELECT FROM pi_durable.submissions WHERE record::json->>'type'='continue'"))
                        .rowCount,
                ).toBe(0);
                expect(errors).toEqual([]);
            } finally {
                finish.resolve();
            }
        },
        10000,
    );

    it.each([false, true])(
        "continues a stopped run once without adding mail or repeating the tool (Kafka %s)",
        async (kafka) => {
            const { addWorker, addresses, errors } = await lab(kafka);
            const { worker, faux } = addWorker();
            const a = target();
            const seen: string[] = [];
            faux.setResponses([
                runJob(),
                ({ messages }) => {
                    seen.push(JSON.stringify(messages));
                    return msg("continued");
                },
            ]);
            const input = await start(a, "original instruction");
            await expect.poll(() => worker.reclaimableSlots).toBe(1);
            const old = (await turns.active(a.sessionId))!;
            expect(await turns.requestStop(a.sessionId, old.id)).toBe("requested");
            await expect.poll(() => turns.active(a.sessionId)).toBeUndefined();
            expect(await turns.continuationOffer(a.sessionId)).toEqual({ stoppedTurnId: old.id, action: "continue" });
            expect(await turns.continueAfterStop(a.sessionId, randomUUID())).toBe("stale");
            const clicks = await Promise.all([1, 2].map(() => turns.continueAfterStop(a.sessionId, old.id)));
            expect(clicks.sort()).toEqual(["already_requested", "queued"]);
            await expect.poll(() => turns.active(a.sessionId)).toBeUndefined();
            expect(await turns.continueAfterStop(a.sessionId, old.id)).toBe("already_requested");
            expect(await turns.continuationOffer(a.sessionId)).toBeUndefined();
            expect(seen).toEqual([expect.stringContaining("original instruction")]);
            expect(addresses).toHaveLength(1);
            expect(await mail.status(a, input.id)).toMatchObject({ submissionStatus: "unanswered" });
            expect((await pool.query("SELECT * FROM pma_platform.user_or_agent_messages")).rowCount).toBe(1);
            expect((await pool.query("SELECT * FROM pma_platform.turns WHERE state='completed'")).rowCount).toBe(2);
            expect(
                (
                    await pool.query(
                        "SELECT record::json->>'type' AS type,status FROM pi_durable.submissions ORDER BY id",
                    )
                ).rows,
            ).toEqual([
                { type: "input", status: "unanswered" },
                { type: "continue", status: "done" },
            ]);
            expect(errors).toEqual([]);
        },
        10000,
    );

    it("invalidates native Continue while keeping automatic wake paused across a clear", async () => {
        const { addWorker, errors } = await lab(false);
        const { worker, faux } = addWorker();
        const a = target();
        const seen: string[] = [];
        faux.setResponses([runJob(), ({ messages }) => {
            seen.push(JSON.stringify(messages));
            return msg("new answer");
        }]);
        await start(a, "removed instruction");
        await expect.poll(() => worker.reclaimableSlots).toBe(1);
        const stopped = (await turns.active(a.sessionId))!;
        await turns.requestStop(a.sessionId, stopped.id);
        await expect.poll(() => turns.continuationOffer(a.sessionId)).toMatchObject({ action: "continue" });
        await changeHistory(pool, a.sessionId, {
            kind: "clear", requestId: randomUUID(), version: (await historyVersion(pool, a.sessionId))!,
        });
        expect(await turns.continuationOffer(a.sessionId)).toBeUndefined();
        expect(await turns.continueAfterStop(a.sessionId, stopped.id)).toBe("nothing_to_continue");
        await mail.accept(a, { ...user("new assignment"), source: "schedule" });
        expect(await turns.active(a.sessionId)).toBeUndefined();
        expect(await turns.resumeMail(a.sessionId)).toBe(true);
        await expect.poll(() => turns.active(a.sessionId)).toBeUndefined();
        expect(seen).toEqual([expect.stringContaining("new assignment")]);
        expect(seen[0]).not.toContain("removed instruction");
        expect(errors).toEqual([]);
    });

    it.each([false, true])("does not continue an older interrupted run after stopping unclaimed mail (Kafka %s)", async kafka => {
        const { addWorker, errors } = await lab(kafka);
        const a = target();
        const { worker, faux } = addWorker();
        faux.setResponses([runJob()]);
        await start(a, "A");
        await expect.poll(() => worker.reclaimableSlots).toBe(1);
        const first = (await turns.active(a.sessionId))!;
        expect(await turns.requestStop(a.sessionId, first.id)).toBe("requested");
        await expect.poll(() => turns.continuationOffer(a.sessionId)).toMatchObject({ action: "continue" });
        await worker.stop();
        const letter = await mail.accept(a, user("B"));
        const second = (await turns.active(a.sessionId))!;
        expect(await turns.requestStop(a.sessionId, second.id)).toBe("requested");
        expect(await turns.active(a.sessionId)).toBeUndefined();
        expect((await mail.status(a, letter.id))?.state).toBe("withdrawn");
        expect(await turns.continuationOffer(a.sessionId)).toBeUndefined();
        expect(await turns.continueAfterStop(a.sessionId, second.id)).toBe("nothing_to_continue");
        expect(await turns.continueAfterStop(a.sessionId, first.id)).toBe("stale");
        expect(errors).toEqual([]);
    });

    it("stops a job before the first claim, returns unplaced mail and accepts an explicit new input", async () => {
        const { addWorker, errors } = await lab();
        const a = target();
        const first = await start(a);
        const old = (await turns.active(a.sessionId))!;
        expect(await turns.requestStop(a.sessionId, old.id)).toBe("requested");
        expect(await turns.active(a.sessionId)).toBeUndefined();
        const { faux } = addWorker();
        faux.setResponses([msg("hello")]);
        await expect.poll(() => turns.active(a.sessionId)).toBeUndefined();
        expect(await mail.status(a, first.id)).toMatchObject({ state: "withdrawn" });
        expect(await turns.continuationOffer(a.sessionId)).toBeUndefined();
        expect(await turns.continueAfterStop(a.sessionId, old.id)).toBe("nothing_to_continue");
        const next = await mail.accept(a, user("start again"));
        await expect.poll(() => mail.status(a, next.id)).toMatchObject({ submissionStatus: "done" });
        expect(errors).toEqual([]);
    });

    it.skipIf(!process.env.PMA_TEST_KAFKA_BROKERS)(
        "recovers a continuation after losing its claimant and refuses the previous tool",
        async () => {
            const { addWorker, addresses, requests, executor, hooks, errors } = await lab(true, true);
            const a = target();
            const first = addWorker();
            first.faux.setResponses([runJob()]);
            await start(a, "first instruction");
            await expect.poll(() => first.worker.reclaimableSlots, { timeout: 15000 }).toBe(1);
            const stopped = (await turns.active(a.sessionId))!;
            await turns.requestStop(a.sessionId, stopped.id);
            await expect.poll(() => turns.active(a.sessionId), { timeout: 8000 }).toBeUndefined();
            await first.worker.stop(3000);
            expect(await turns.continueAfterStop(a.sessionId, stopped.id)).toBe("queued");
            const leases = new SessionLeases(pool, 30000, wake, hooks.topic);
            const lost = (await leases.claimNext())!;
            expect(lost.turn.continuedFrom).toBe(stopped.id);
            expect(await executor.submit(requests[0])).toBe("fenced");
            expect(await executor.submit({ ...requests[0], leaseId: lost.leaseId })).toBe("closed");
            expect(await leases.expire(lost)).toBe(true);
            await expect
                .poll(() => turns.active(a.sessionId), { timeout: 10000 })
                .toMatchObject({ id: lost.turn.id, state: "queued" });
            const next = addWorker();
            next.faux.setResponses([msg("recovered")]);
            await expect.poll(() => turns.active(a.sessionId), { timeout: 10000 }).toBeUndefined();
            expect(
                (
                    await pool.query(
                        "SELECT FROM pi_durable.submissions WHERE record::json->>'type'='continue' AND status='done'",
                    )
                ).rowCount,
            ).toBe(1);
            expect(addresses).toHaveLength(1);
            expect(errors).toEqual([]);
        },
        45000,
    );

    it.each([false, true])(
        "resumes a due timer once with or without pressure (pressure %s)",
        async (pressure) => {
            const { addWorker, addresses, hooks, errors } = await lab();
            const { worker, faux } = addWorker();
            const a = target();
            hooks.timeout = 750;
            let output = "";
            faux.setResponses([
                runJob(),
                ({ messages }) => {
                    output = JSON.stringify(messages);
                    return msg("timeout seen");
                },
            ]);
            const first = await start(a);
            await expect.poll(() => worker.reclaimableSlots).toBe(1);
            hooks.pressure = pressure;
            if (pressure) await expect.poll(() => turns.active(a.sessionId)).toMatchObject({ state: "sleeping" });
            hooks.pressure = false;
            await expect
                .poll(() => mail.status(a, first.id), { timeout: 4500 })
                .toMatchObject({ submissionStatus: "done" });
            expect(output).toContain("Timed out");
            expect(worker.stats.parks).toBe(Number(pressure));
            expect(addresses).toHaveLength(1);
            expect(errors).toEqual([]);
        },
        8000,
    );

    it("trims the completed cache before a live wait and hands waits back on drain", async () => {
        const { addWorker, addresses, hooks, errors } = await lab();
        const { worker, faux } = addWorker(2);
        const a = target(),
            b = target();
        faux.setResponses([msg("warm"), runJob()]);
        await start(a);
        await expect.poll(() => worker.stats.harnessOpens).toBe(1);
        await expect.poll(() => worker.activeSessions).toBe(0);
        await start(b);
        await expect.poll(() => worker.reclaimableSlots).toBe(1);
        hooks.pressure = true;
        await expect.poll(() => worker.stats.trimmed).toBe(1);
        hooks.pressure = false;
        await worker.stop(2_000);
        expect((await turns.active(b.sessionId))?.state).toBe("sleeping");
        expect(addresses).toHaveLength(1);
        expect(errors).toEqual([]);
    });

    it.skipIf(!process.env.PMA_TEST_KAFKA_BROKERS).each([false, true])(
        "recovers Kafka handoff with delayed projection %s",
        async (delayed) => {
            const { addWorker, addresses, errors, launch, executor, requests } = await lab(true, true, delayed);
            const a = target();
            const first = addWorker();
            first.faux.setResponses([runJob()]);
            const mailA = await start(a);
            await expect.poll(() => first.worker.reclaimableSlots, { timeout: 15000 }).toBe(1);
            const previous = await turns.active(a.sessionId);
            if (delayed) {
                expect((await pool.query("SELECT FROM pi_durable.tasks")).rowCount).toBe(0);
                expect(await executor.submit(requests[0])).toBe("duplicate");
            }
            expect(await first.worker.stop(3000)).toBe(true);
            expect(first.worker.stats.parks).toBe(1);
            if (delayed) {
                await expect
                    .poll(
                        async () =>
                            (await pool.query("SELECT epoch_reserved FROM pma_platform.session_fencing")).rows[0]
                                .epoch_reserved,
                        { timeout: 6000 },
                    )
                    .toBe(true);
                expect(await executor.submit(requests[0])).toBe("fenced");
                launch.resolve();
            }
            await expect
                .poll(() => turns.active(a.sessionId), { timeout: 15000 })
                .toMatchObject({ id: previous!.id, state: delayed ? "queued" : "sleeping" });
            expect((await pool.query("SELECT epoch FROM pma_platform.session_fencing")).rows[0].epoch).toBe(
                delayed ? "2" : "1",
            );
            expect(await replies.accept(addresses[0], "after drain")).toBe("saved");
            const second = addWorker();
            let output = "";
            second.faux.setResponses([
                ({ messages }) => {
                    output = JSON.stringify(messages);
                    return msg("done");
                },
            ]);
            await expect
                .poll(() => mail.status(a, mailA.id), { timeout: 10000 })
                .toMatchObject({ submissionStatus: "done" });
            expect(output).toContain("after drain");
            expect(addresses).toHaveLength(1);
            expect(errors).toEqual([]);
        },
        45000,
    );

    it("stops before a saved reply resumes the model, preserving the actual tool output", async () => {
        const { addWorker, addresses, errors } = await lab();
        const first = addWorker();
        first.faux.setResponses([runJob()]);
        const a = target();
        const original = await start(a);
        await expect.poll(() => first.worker.reclaimableSlots).toBe(1);
        const turn = (await turns.active(a.sessionId))!;
        expect(await first.worker.stop(1500)).toBe(true);
        expect(await replies.accept(addresses[0], "already done")).toBe("saved");
        expect(await turns.requestStop(a.sessionId, turn.id)).toBe("requested");
        const next = addWorker();
        let calls = 0;
        next.faux.setResponses([
            () => {
                calls++;
                return msg("undesired continuation");
            },
        ]);
        await expect.poll(() => turns.active(a.sessionId)).toBeUndefined();
        expect(calls).toBe(0);
        expect(await mail.status(a, original.id)).toMatchObject({ submissionStatus: "unanswered" });
        const entries = await pool.query(
            "SELECT record FROM pi_durable.entries WHERE session_id=$1 AND record::json->>'kind'='pi.tool-result'",
            [a.sessionId],
        );
        expect(entries.rows).toHaveLength(1);
        expect(entries.rows[0].record).toContain("already done");
        expect((await pool.query("SELECT * FROM pma_platform.tool_operations")).rowCount).toBe(0);
        expect(errors).toEqual([]);
    });

    it("reconnects a full Worker and recovers a timely reply after the deadline", async () => {
        const { addWorker, addresses, errors, scheduler, hooks, closeScheduler } = await lab();
        hooks.timeout = 1500;
        const { worker, faux } = addWorker();
        const a = target(),
            b = target(),
            busy = latch(),
            release = latch();
        let output = "";
        faux.setResponses([
            runJob(),
            async () => {
                busy.resolve();
                await release.promise;
                return msg("B");
            },
            ({ messages }) => {
                output = JSON.stringify(messages);
                return msg("completed");
            },
        ]);
        const first = await start(a);
        await expect.poll(() => worker.reclaimableSlots).toBe(1);
        await closeScheduler();
        const replacement = await startWakeScheduler({
            databaseUrl,
            secret,
            port: scheduler.port,
            pollMs: 50,
            kafkaTopic: hooks.topic,
        });
        cleanup.push(() => replacement.close());
        try {
            await start(b);
            await busy.promise;
            expect(await replies.accept(addresses[0], "on time")).toBe("saved");
            await delay(Math.max(0, addresses[0].deadline! - Date.now() + 80));
            release.resolve();
            await expect
                .poll(() => mail.status(a, first.id), { timeout: 4000 })
                .toMatchObject({ submissionStatus: "done" });
            expect(output).toContain("on time");
            expect(addresses).toHaveLength(1);
            expect(errors).toEqual([]);
        } finally {
            release.resolve();
        }
    }, 10000);

    it("adds capacity while full and lets an in-flight claim finish through a decrease", async () => {
        const { addWorker, hooks, errors } = await lab();
        hooks.initialCapacity = 1;
        const a = target(), b = target(), c = target();
        const release = latch(), first = latch(), second = latch();
        hooks.utilization = 0.7;
        const { worker, faux } = addWorker(2);
        faux.setResponses([
            async () => { first.resolve(); await release.promise; return msg("A"); },
            async () => { second.resolve(); await release.promise; return msg("B"); },
            msg("C"),
        ]);
        const original = SessionLeases.prototype.claimBatch;
        const entered = latch(), claimed = latch();
        const spy = vi.spyOn(SessionLeases.prototype, "claimBatch").mockImplementation(async function (this: SessionLeases, ...args) {
            const rows = await original.apply(this, args);
            if (rows.some(x => x.sessionId === b.sessionId)) {
                entered.resolve();
                await claimed.promise;
            }
            return rows;
        });
        try {
            await start(a);
            await first.promise;
            await start(b);
            expect(worker.targetCapacity).toBe(1);
            hooks.utilization = 0.3;
            await entered.promise;
            expect(worker.reservedSlots).toBe(1);
            hooks.utilization = 0.95;
            await expect.poll(() => worker.targetCapacity).toBe(1);
            claimed.resolve();
            await second.promise;
            const last = await start(c);
            await delay(160);
            expect(worker.activeSessions).toBe(2);
            expect(worker.reservedSlots).toBe(0);
            expect((await turns.active(c.sessionId))?.state).toBe("queued");
            release.resolve();
            await expect.poll(() => mail.status(c, last.id)).toMatchObject({ submissionStatus: "done" });
            expect(worker.stats.parks).toBe(0);
            expect(errors).toEqual([]);
        } finally {
            spy.mockRestore();
            release.resolve();
            claimed.resolve();
        }
    });

    it("holds a new durable wait briefly, then advertises it even with no incoming event", async () => {
        const { addWorker, hooks, addresses, errors, records } = await lab();
        hooks.residency = 450;
        const a = target(), b = target();
        const { worker, faux } = addWorker();
        faux.setResponses([runJob(), msg("B"), msg("A")]);
        const first = await start(a);
        await expect.poll(() => toolWrites(records).some(x => x.state.status === "sleeping")).toBe(true);
        const second = await start(b);
        expect(worker.reclaimableSlots).toBe(0);
        expect((await turns.active(b.sessionId))?.state).toBe("queued");
        await expect.poll(() => mail.status(b, second.id)).toMatchObject({ submissionStatus: "done" });
        expect(worker.stats.parks).toBe(1);
        expect(await replies.accept(addresses[0], "reply")).toBe("saved");
        await expect.poll(() => mail.status(a, first.id)).toMatchObject({ submissionStatus: "done" });
        expect(errors).toEqual([]);
    });

    it("finishes a short sleep in the same Harness when the reply beats the residency timer", async () => {
        const { addWorker, hooks, addresses, errors, records } = await lab();
        hooks.residency = 60_000;
        const a = target(), b = target();
        const { worker, faux } = addWorker();
        faux.setResponses([runJob(), msg("A"), msg("B")]);
        const first = await start(a);
        await expect.poll(() => toolWrites(records).some(x => x.state.status === "sleeping")).toBe(true);
        const other = await start(b);
        await delay(100);
        expect((await turns.active(b.sessionId))?.state).toBe("queued");
        expect(await replies.accept(addresses[0], "on time")).toBe("saved");
        await expect.poll(() => mail.status(a, first.id)).toMatchObject({ submissionStatus: "done" });
        await expect.poll(() => mail.status(b, other.id)).toMatchObject({ submissionStatus: "done" });
        expect(worker.stats.parks).toBe(0);
        expect(worker.stats.harnessOpens).toBe(2);
        expect(errors).toEqual([]);
    });

    it("allows urgent memory reclamation during the residency interval", async () => {
        const { addWorker, hooks, addresses, errors, records } = await lab();
        hooks.residency = 60_000;
        const a = target();
        const { worker, faux } = addWorker();
        faux.setResponses([runJob(), msg("done")]);
        const first = await start(a);
        await expect.poll(() => toolWrites(records).some(x => x.state.status === "sleeping")).toBe(true);
        expect(worker.reclaimableSlots).toBe(0);
        hooks.pressure = true;
        await expect.poll(() => turns.active(a.sessionId)).toMatchObject({ state: "sleeping" });
        expect(await replies.accept(addresses[0], "reply")).toBe("saved");
        hooks.pressure = false;
        await expect.poll(() => mail.status(a, first.id)).toMatchObject({ submissionStatus: "done" });
        expect(errors).toEqual([]);
    });

    it("does not reclaim a running model, even under memory pressure", async () => {
        const { addWorker, hooks, errors } = await lab();
        const { worker, faux } = addWorker();
        const a = target(),
            b = target(),
            busy = latch(),
            release = latch();
        faux.setResponses([
            async () => {
                busy.resolve();
                await release.promise;
                return msg("A");
            },
            msg("B"),
        ]);
        try {
            await start(a);
            await busy.promise;
            hooks.pressure = true;
            const other = await start(b);
            await delay(200);
            expect((await turns.active(b.sessionId))?.state).toBe("queued");
            expect(worker.reclaimableSlots).toBe(0);
            expect(worker.stats.parks).toBe(0);
            release.resolve();
            await expect.poll(() => worker.activeSessions).toBe(0);
            expect((await turns.active(b.sessionId))?.state).toBe("queued");
            hooks.pressure = false;
            await expect.poll(() => mail.status(b, other.id)).toMatchObject({ submissionStatus: "done" });
            expect(errors).toEqual([]);
        } finally {
            release.resolve();
        }
    });

    it("prefers far timers, then the oldest external wait, and skips busy handoffs", () => {
        const now = Date.now();
        const timer = { wait: { since: now, at: now + 60000, signal: false } };
        const older = { wait: { since: now - 3000, at: now + 100000, signal: true } };
        const newer = { wait: { since: now - 2000, at: now + 900000, signal: true } };
        const short = { wait: { since: now, at: now + 100, signal: false } };
        const candidates = [short, newer, older, { ...timer, closing: true }, { ...timer, reclaim: () => {} }, timer];
        expect(chooseWaits(candidates, 3, now)).toEqual([timer, older, newer]);
        expect(chooseWaits(candidates, 1, now + 200)).toEqual([timer]);
    });

    it("releases a signal-only wait and wakes it on a durable result", async () => {
        const { addWorker, hooks, addresses, errors } = await lab();
        hooks.timeout = null;
        const a = target();
        const { worker, faux } = addWorker();
        faux.setResponses([runJob(), msg("done")]);
        const first = await start(a);
        await expect.poll(() => worker.reclaimableSlots).toBe(1);
        hooks.pressure = true;
        await expect.poll(() => turns.active(a.sessionId)).toMatchObject({ state: "sleeping" });
        hooks.pressure = false;
        expect((await turns.active(a.sessionId))?.wakeAt).toBeUndefined();
        expect(await replies.accept(addresses[0], "no timer")).toBe("saved");
        await expect.poll(() => mail.status(a, first.id)).toMatchObject({ submissionStatus: "done" });
        expect(errors).toEqual([]);
    });

    it("releases a sleeping Pi model retry and recovers it on its original deadline", async () => {
        const { addWorker, errors } = await lab();
        const a = target(),
            b = target();
        const { worker, faux } = addWorker();
        const order: string[] = [];
        faux.setResponses([
            msg("temporary", { stopReason: "error", errorMessage: "429 Too Many Requests" }),
            ({ messages }) => {
                order.push(JSON.stringify(messages.at(-1)));
                return msg("B finished");
            },
            ({ messages }) => {
                order.push(JSON.stringify(messages));
                return msg("A recovered");
            },
        ]);
        const first = await start(a, "retry-me");
        await expect.poll(() => worker.reclaimableSlots, { timeout: 3000 }).toBe(1);
        const other = await start(b, "use-slot");
        await expect.poll(() => mail.status(b, other.id)).toMatchObject({ submissionStatus: "done" });
        expect((await turns.active(a.sessionId))?.state).toBe("sleeping");
        await expect
            .poll(() => mail.status(a, first.id), { timeout: 7000 })
            .toMatchObject({ submissionStatus: "done" });
        expect(order).toEqual([expect.stringContaining("use-slot"), expect.stringContaining("retry-me")]);
        expect(errors).toEqual([]);
    }, 12000);

    it("decodes a park record and refuses malformed identities and times", async () => {
        const s = randomUUID();
        const record = {
            kind: "work_parked",
            sessionId: s,
            epoch: "1",
            leaseId: randomUUID(),
            wakeAt: Date.now(),
        } as const;
        expect(decodeSessionRecord(s, encodeSessionRecord(record))).toEqual({ version: 1, ...record });
        for (const changes of [{ leaseId: "bad" }, { wakeAt: -1 }, { wakeAt: 2.5 }, { wakeAt: null }]) {
            expect(() =>
                decodeSessionRecord(s, Buffer.from(JSON.stringify({ version: 1, ...record, ...changes }))),
            ).toThrow();
        }
    });
});
