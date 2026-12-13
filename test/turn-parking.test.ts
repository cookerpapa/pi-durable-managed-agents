import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { createModels } from "@earendil-works/pi-ai/models";
import { fauxAssistantMessage as msg, fauxProvider, fauxToolCall as call } from "@earendil-works/pi-ai/providers/faux";
import { defineExtension, defineTool, ROOT_CONVERSATION_ID } from "@earendil-works/pi-durable";
import { Pool } from "pg";
import { KafkaJS } from "@confluentinc/kafka-javascript";
import { connectKafkaWriter } from "../src/kafka-writer.ts";
import { runKafkaProjector } from "../src/kafka-projector.ts";
import { Type } from "typebox";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import {
    migratePostgres,
    PlatformMailbox,
    PlatformTurns,
    SessionWakeNotifier,
    startSessionWorker,
    startWakeScheduler,
    ToolReplies,
    type ReplyAddress,
} from "../src/index.ts";
import type { KafkaWriter } from "../src/kafka-writer.ts";
import { PartitionProjection, type ProjectionRecord } from "../src/postgres-projector.ts";
import { decodeSessionRecord, encodeSessionRecord, type SessionRecord } from "../src/session-log.ts";
import { chooseWaits } from "../src/worker-capacity.ts";
import { startFencePublisher } from "../src/fence-publisher.ts";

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

    async function lab(kafka = true, real = false, delayProjector = false) {
        const topic = randomUUID();
        const projection = new PartitionProjection(pool, topic, 0, 0n);
        const records: ProjectionRecord[] = [];
        let queue = Promise.resolve();
        const errors: unknown[] = [];
        const hooks = {
            topic,
            beforePark: async (_r: SessionRecord) => {},
            pressure: false,
            timeout: 120_000 as number | null,
        };
        const writer: KafkaWriter = {
            topic,
            async disconnect() {},
            async *readSession() {
                throw Error("Unexpected draft");
            },
            async publish(record) {
                const offset = BigInt(records.length);
                const r = { offset, record: decodeSessionRecord(record.sessionId, encodeSessionRecord(record)) };
                records.push(r);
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
        const addWorker = (maxSessions = 1) => {
            const faux = fauxProvider({ tokensPerSecond: 1_000_000 });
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
                underMemoryPressure: () => hooks.pressure,
                memoryCheckMs: 40,
                sessionExtensions: (jobs) => [
                    defineExtension({
                        name: "fake",
                        tools: [
                            defineTool({
                                name: "job",
                                description: "simulated operation",
                                parameters: Type.Object({}),
                                replay: "safe",
                                execute: async (_, api, ctx) =>
                                    jobs.wait(api, ctx, hooks.timeout, async (address) => {
                                        addresses.push(address);
                                    }),
                            }),
                        ],
                    }),
                ],
            });
            cleanup.push(() => worker.stop(1000));
            return { faux, worker };
        };
        return { addWorker, errors, records, addresses, hooks, scheduler, closeScheduler, writer, launch };
    }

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
            await expect.poll(() => mail.status(b, other.id), { timeout: 5000 }).toMatchObject({ submissionStatus: "done" });
            expect(await turns.active(a.sessionId)).toMatchObject({
                id: original!.id,
                state: "sleeping",
                wakeAt: expect.any(Date),
            });
            expect(worker.stats.parks).toBe(1);
            expect(addresses).toHaveLength(1);
            await mail.accept(a, user("steer after tool"));
            await delay(100);
            expect((await turns.active(a.sessionId))?.state).toBe("sleeping");
            expect(await replies.accept(addresses[0], "completed once")).toBe("saved");
            await expect.poll(() => mail.status(a, first.id), { timeout: 5000 }).toMatchObject({ submissionStatus: "done" });
            expect(inputs[0]).toContain("completed once");
            expect(inputs[0]).toContain("steer after tool");
            expect(addresses).toHaveLength(1);
            expect(await replies.accept(addresses[0], "again")).toBe("closed");
            expect(
                (await pool.query("SELECT id,state,lease_id FROM pma_platform.turns WHERE session_id=$1", [a.sessionId])).rows,
            ).toEqual([{ id: original!.id, state: "completed", lease_id: null }]);
            expect(
                (await pool.query("SELECT epoch FROM pma_platform.session_fencing WHERE session_id=$1", [a.sessionId])).rows[0]
                    .epoch,
            ).toBe("1");
            expect(records.filter((r) => r.record.kind === "work_parked")).toHaveLength(kafka ? 1 : 0);
            expect(errors).toEqual([]);
        },
        10000,
    );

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
            const before = (await pool.query("SELECT lease_id FROM pma_platform.turns WHERE session_id=$1", [a.sessionId]))
                .rows[0];
            await writer.publish(marker);
            expect(
                (await pool.query("SELECT lease_id FROM pma_platform.turns WHERE session_id=$1", [a.sessionId])).rows[0],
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
                if (phase === "parked") await expect.poll(() => turns.active(a.sessionId)).toMatchObject({ state: "sleeping" });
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
                expect(await turns.resumeMail(a.sessionId)).toBe(true);
                await expect.poll(() => mail.status(a, schedule.id)).toMatchObject({ submissionStatus: "done" });
                expect(await turns.requestStop(a.sessionId, original!.id)).toBe("already_requested");
                expect(generated).toBe(1);
                expect(errors).toEqual([]);
            } finally {
                finish.resolve();
            }
        },
        10000,
    );

    it("stops a job before the first claim, returns unplaced mail and accepts an explicit new input", async () => {
        const { addWorker, errors } = await lab();
        const a = target();
        const first = await start(a);
        const old = (await turns.active(a.sessionId))!;
        expect(await turns.requestStop(a.sessionId, old.id)).toBe("requested");
        await expect(mail.accept(a, user("too soon"))).rejects.toThrow("Stop is still settling");
        const { faux } = addWorker();
        faux.setResponses([msg("hello")]);
        await expect.poll(() => turns.active(a.sessionId)).toBeUndefined();
        expect(await mail.status(a, first.id)).toMatchObject({ state: "withdrawn" });
        const next = await mail.accept(a, user("start again"));
        await expect.poll(() => mail.status(a, next.id)).toMatchObject({ submissionStatus: "done" });
        expect(errors).toEqual([]);
    });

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
            await expect.poll(() => mail.status(a, first.id), { timeout: 4500 }).toMatchObject({ submissionStatus: "done" });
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
            const { addWorker, addresses, errors, launch } = await lab(true, true, delayed);
            const a = target();
            const first = addWorker();
            first.faux.setResponses([runJob()]);
            const mailA = await start(a);
            await expect.poll(() => first.worker.reclaimableSlots, { timeout: 15000 }).toBe(1);
            const previous = await turns.active(a.sessionId);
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
            await expect.poll(() => mail.status(a, mailA.id), { timeout: 10000 }).toMatchObject({ submissionStatus: "done" });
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
        expect((await pool.query("SELECT * FROM pma_platform.pending_tool_results")).rowCount).toBe(0);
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
            await expect.poll(() => mail.status(a, first.id), { timeout: 4000 }).toMatchObject({ submissionStatus: "done" });
            expect(output).toContain("on time");
            expect(addresses).toHaveLength(1);
            expect(errors).toEqual([]);
        } finally {
            release.resolve();
        }
    }, 10000);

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
        await expect.poll(() => mail.status(a, first.id), { timeout: 7000 }).toMatchObject({ submissionStatus: "done" });
        expect(order).toEqual([expect.stringContaining("use-slot"), expect.stringContaining("retry-me")]);
        expect(errors).toEqual([]);
    }, 12000);

    it("decodes a park record and refuses malformed identities and times", async () => {
        const s = randomUUID();
        const record = { kind: "work_parked", sessionId: s, epoch: "1", leaseId: randomUUID(), wakeAt: Date.now() } as const;
        expect(decodeSessionRecord(s, encodeSessionRecord(record))).toEqual({ version: 1, ...record });
        for (const changes of [{ leaseId: "bad" }, { wakeAt: -1 }, { wakeAt: 2.5 }, { wakeAt: null }]) {
            expect(() => decodeSessionRecord(s, Buffer.from(JSON.stringify({ version: 1, ...record, ...changes })))).toThrow();
        }
    });
});
