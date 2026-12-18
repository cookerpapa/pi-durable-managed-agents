import { deliverReplies } from "../src/tool-replies.ts";
import { drivePlatform } from "./fixtures/platform.ts";
import { KafkaJS } from "@confluentinc/kafka-javascript";
import { startFencePublisher } from "../src/fence-publisher.ts";
import { runKafkaProjector } from "../src/kafka-projector.ts";
import { connectKafkaWriter, waitForProjection } from "../src/kafka-writer.ts";
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { fauxAssistantMessage as msg, fauxToolCall as call } from "@earendil-works/pi-ai/providers/faux";
import {
    AgentDoc,
    hook,
    InboxDoc,
    ProviderDoc,
    ROOT_CONVERSATION_ID,
    ToolTask,
    type Harness,
    type HookRegistration,
    type Seq,
} from "@earendil-works/pi-durable";
import { Pool } from "pg";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import {
    agentControl, executeNextCommand,
    createPlatformMailDelivery,
    forkSession,
    changeHistory,
    historyChangeStatus,
    historyVersion,
    collectHistory,
    historyGcPlan,
    listAgents,
    migratePostgres,
    PlatformMailbox,
    PlatformMailEntry,
    PlatformTurns,
    PostgresStorage,
    SessionLeases,
    type TurnClaim,
} from "../src/index.ts";
import { pendingKafkaFences } from "../src/session-leases.ts";
import { KafkaSessionStorage } from "../src/kafka-storage.ts";
import type { KafkaWriter } from "../src/kafka-writer.ts";
import { PartitionProjection, type ProjectionRecord } from "../src/postgres-projector.ts";
import { context as ctx, openHarness } from "./fixtures/harness.ts";

const sqlErrors=async(pool:Pool,id:string)=>(await pool.query<{error:string}>(`
    SELECT record::json#>>'{model,0,content,0,text}' AS error FROM pi_durable.entries WHERE session_id=$1
    AND record::json#>>'{model,0,isError}'='true'`,[id])).rows.map(r=>r.error);
const address = (sessionId: string) => ({ sessionId, conversationId: ROOT_CONVERSATION_ID });
const config = { model: { provider: "pma-test", modelId: "faux-1" }, instructions: "original instructions" };
const delegate = (name: string, mode = "branch") =>
    msg(
        call("subagent", {
            name,
            task: "assignment " + name,
            context: mode,
        }),
        { stopReason: "toolUse" },
    );
const send = (target: string, message: string, mode = "steer") => call("send_message", { target, message, mode });
const user = (content: string) => ({
    source: "user" as const,
    senderId: "u",
    requestKey: randomUUID(),
    content,
    mode: "followUp" as const,
});

describe.skipIf(!process.env.PMA_TEST_DATABASE_URL)("independently scheduled agents", () => {
    let admin: Pool, pool: Pool, db: string, mail: PlatformMailbox, turns: PlatformTurns;
    beforeEach(async () => {
        const url = new URL(process.env.PMA_TEST_DATABASE_URL!);
        admin = new Pool({ connectionString: url.href });
        db = "children_" + randomUUID().replaceAll("-", "");
        await admin.query("CREATE DATABASE " + db);
        url.pathname = "/" + db;
        pool = new Pool({ connectionString: url.href });
        await migratePostgres(pool);
        mail = new PlatformMailbox(pool);
        turns = new PlatformTurns(pool);
    });
    afterEach(async () => {
        await pool.end();
        await admin.query("DROP DATABASE " + db);
        await admin.end();
    });

    const letters = async (id: string) =>
        (
            await pool.query(
                `
        SELECT id,source,sender_id,request_key,mode,state,content::json AS body
        FROM pma_platform.user_or_agent_messages WHERE session_id=$1 ORDER BY position
    `,
                [id],
            )
        ).rows;

    function setup(kafka: boolean) {
        const topic = randomUUID();
        const log: ProjectionRecord[] = [];
        const writer: KafkaWriter = {
            topic,
            async disconnect() {},
            async *readSession() {
                throw new Error("Unexpected draft");
            },
            async publish(record) {
                const offset = BigInt(log.length);
                log.push({ record, offset });
                return { partition: 0, offset };
            },
        };
        const leases = new SessionLeases(pool, 30_000, undefined, kafka ? topic : undefined);
        const projector = new PartitionProjection(pool, topic, 0, 0n);
        let projected = 0;
        const flush = async () => {
            const end = log.length;
            await projector.apply(log.slice(projected,end));
            projected = end;
        };
        const create = async (id: string, input: string) => {
            await turns.configure(address(id), config);
            await mail.accept(address(id), user(input));
        };
        const open = async (id: string, hooks?: readonly HookRegistration[], previous?: TurnClaim, automatic = true) => {
            const lease = previous ?? (await leases.claimBatch(1, [], id))[0];
            assert.equal(lease.sessionId, id);
            const store = kafka
                ? await KafkaSessionStorage.open(pool, writer, lease, new AbortController().signal)
                : await PostgresStorage.open(pool, id, lease);
            let harness: Harness;
            const delivery = createPlatformMailDelivery(mail, id, () => harness, lease);
            const direct = agentControl(pool,lease);
            const opened = await openHarness(store, {
                hooks,
                subagents: direct,
                extensions: [delivery.extension],
            });
            harness = opened.harness;
            if (automatic) await drivePlatform(harness, ctx, { pool, sessionId: id, flush: kafka ? flush : undefined });
            harness.observeCommits({ advance: delivery.observe, end() {} });
            const start = async () => {
                await delivery.start(ctx, (await harness.inspect(ctx)).tasks.length > 0);
                harness.resume();
                await harness.waitForIdle(ctx);
            };
            return { ...opened, lease, store, start, delivery };
        };
        return { create, open, flush, log, leases, writer };
    }

    it.each([false, true])("retains a compacted fork and sibling isolation across cold starts (Kafka %s)", async (kafka) => {
        const { create, open, flush } = setup(kafka);
        const id = randomUUID();
        const seed = await openHarness(await PostgresStorage.open(pool, id));
        seed.faux.setResponses([msg("OUTDATED"), msg("retain this"), msg("SUMMARY")]);
        for (const content of ["very old ".repeat(100), "new facts".repeat(100)]) {
            await seed.root.submit({ type: "input", content }, ctx);
            await seed.root.waitForIdle(ctx);
        }
        await seed.harness.waitForTask(await seed.root.compact("summarize", ctx), ctx);
        await seed.harness.close(ctx);
        await create(id, "root request");
        const a = await open(id);
        await a.root.configure(config, ctx);
        let original: unknown;
        a.faux.setResponses([
            msg(call("echo", { text: "tool text" }), { stopReason: "toolUse" }),
            async ({ messages }) => {
                original = messages;
                await a.root.configure({ instructions: "LATE_CONFIGURATION" }, ctx);
                await a.root.commit(
                    (tx) =>
                        tx.appendEntry(a.root.id, {
                            kind: "late",
                            model: [{ role: "user", content: "LATE_PARENT", timestamp: 1 }],
                        }),
                    ctx,
                );
                return delegate("review");
            },
            msg("PARENT_DONE"),
        ]);
        await a.start();
        const provider = await a.harness.snapshot(ProviderDoc, a.root.id, ctx);
        await a.harness.close(ctx);
        if (kafka) expect(await listAgents(pool, id)).toHaveLength(1);
        await flush();
        const [b] = await listAgents(pool, id);
        const child = await open(b.sessionId);
        const first = await child.root.context(ctx);
        expect(first.messages).toEqual(original);
        expect(first.head?.kind).toBe("pi.compaction");
        expect(JSON.stringify(first.messages)).toContain("tool text");
        expect(JSON.stringify(first.messages)).not.toContain("OUTDATED");
        expect((await child.harness.snapshot(AgentDoc, child.root.id, ctx))?.instructions).toContain("original instructions");
        const inherited = (await child.root.entries({}, 100, undefined, ctx)).items;
        expect(inherited[0].id).toBe(b.forkEntryId);
        expect(JSON.stringify(inherited)).toContain("OUTDATED");
        expect(JSON.stringify(inherited)).not.toContain("LATE_PARENT");
        expect(await child.store.entry(child.root.id, inherited[0].id, ctx)).toBeDefined();
        expect((await child.store.scanTasks({}, 10, undefined, ctx)).items).toHaveLength(0);
        child.faux.setResponses([delegate("nested"), msg("B_DONE")]);
        await child.start();
        expect(await child.harness.snapshot(ProviderDoc, child.root.id, ctx)).not.toEqual(provider);
        const own = await child.root.context(ctx);
        await child.harness.close(ctx);
        await flush();
        const nested = (await listAgents(pool, id)).find((agent) => agent.name === "nested")!;
        expect(nested.parentSessionId).toBe(b.sessionId);
        expect(nested.forkEntryId!).toBeGreaterThan(b.forkEntryId!);
        const third = await open(nested.sessionId);
        const history = await third.root.context(ctx);
        expect(JSON.stringify(history.messages)).toContain("SUMMARY");
        expect(JSON.stringify(history.messages)).toContain("assignment review");
        expect(JSON.stringify(history.messages)).not.toContain("B_DONE");
        expect(history.head?.id).toBe(first.head?.id);
        const ascending: number[] = [];
        for (let cursor; ; ) {
            const page = await third.root.entries({ order: "ascending" }, 2, cursor, ctx);
            ascending.push(...page.items.map((e) => Number(e.id)));
            if (!page.next) break;
            cursor = page.next;
        }
        expect(ascending).toEqual((await third.root.entries({}, 100, undefined, ctx)).items.map((e) => e.id).reverse());
        expect(ascending.at(-1)).toBe(nested.forkEntryId);
        third.faux.setResponses([msg("done")]);
        await third.start();
        await third.harness.close(ctx);
        await flush();
        await mail.accept(address(b.sessionId), user("resume"));
        const resumed = await open(b.sessionId);
        expect((await resumed.root.context(ctx)).messages).toEqual(own.messages);
        expect(
            (await pool.query("SELECT min(id) AS first FROM pi_durable.entries WHERE session_id=$1", [b.sessionId])).rows[0]
                .first,
        ).toSatisfy((v: string) => Number(v) > b.forkEntryId!);
        await resumed.harness.close(ctx);
    });

    it.each([false, true])("checks settlement once across four tool rounds (Kafka %s)", async kafka => {
        const { create, open, flush } = setup(kafka);
        const id = randomUUID();
        await create(id, "multiple rounds");
        await pool.query(`
            CREATE SEQUENCE checks;
            ALTER FUNCTION pma_platform.settle_session_turn(uuid,boolean) RENAME TO actual_check;
            CREATE FUNCTION pma_platform.settle_session_turn(uuid,boolean) RETURNS boolean LANGUAGE plpgsql AS $$
                BEGIN PERFORM nextval('checks'); RETURN pma_platform.actual_check($1,$2); END $$;
        `);
        const a = await open(id);
        const counts: boolean[] = [];
        a.faux.setResponses([
            ...Array.from({ length: 4 }, () => msg(call("echo", { text: "test" }), { stopReason: "toolUse" })),
            async () => {
                counts.push((await pool.query("SELECT is_called FROM checks")).rows[0].is_called);
                return msg("end");
            },
        ]);
        await a.start();
        await a.harness.close(ctx);
        await flush();
        expect(counts).toEqual([false]);
        expect((await pool.query("SELECT last_value FROM checks")).rows[0].last_value).toBe("1");
        expect(await turns.active(id)).toBeUndefined();
    });

    it.each([true, false])("forks a visible ancestor answer into an independent family (Kafka %s)", async kafka => {
        const { create, open, flush } = setup(kafka);
        const id = randomUUID();
        await create(id, "input");
        const a = await open(id);
        a.faux.setResponses([msg("visible answer")]);
        await a.start();
        await a.harness.close(ctx);
        await flush();
        const answer = Number((await pool.query("SELECT max(id) id FROM pi_durable.entries WHERE session_id=$1", [id])).rows[0].id);
        await mail.accept(address(id), user("later"));
        const parent = await open(id);
        parent.faux.setResponses([delegate("reader"), msg("hidden answer")]);
        await parent.start();
        await parent.harness.close(ctx);
        await flush();
        const [b] = await listAgents(pool, id);
        const child = await open(b.sessionId);
        const through = (await child.root.entries({}, 50, undefined, ctx)).items.find(e => e.id === answer)!.id;
        const target = randomUUID();
        await expect(forkSession(pool, b.sessionId, through, target, config)).rejects.toThrow("idle");
        child.faux.setResponses([msg("second answer")]);
        await child.start();
        await child.harness.close(ctx);
        await flush();
        for (let i = 0; i < 2; ++i) expect(await forkSession(pool, b.sessionId, through, target, config)).toBe(target);
        expect(await listAgents(pool, target)).toEqual([]);
        expect(await turns.active(target)).toBeUndefined();
        expect((await pool.query("SELECT source_session_id FROM pma_platform.history_links WHERE session_id=$1 AND source_session_id<>session_id", [target])).rows)
            .toEqual([{ source_session_id: id }]);
        await expect(pool.query("DELETE FROM pi_durable.entries WHERE session_id=$1 AND id<$2", [id, through]))
            .rejects.toMatchObject({ code: "23503" });
        await expect(pool.query("DELETE FROM pma_platform.history_links WHERE session_id=$1", [target]))
            .rejects.toMatchObject({ code: "23503" });
        await expect(forkSession(pool, id, through, b.sessionId, config)).rejects.toThrow("already exists");
        await mail.accept(address(target), user("resume"));
        const fork = await open(target);
        const visible = JSON.stringify((await fork.root.context(ctx)).messages.filter(m=>m.role!=="system"));
        expect(visible).toContain("visible answer");
        expect(visible).not.toMatch(/hidden answer|later|second answer/);
        expect((await fork.harness.snapshot(AgentDoc, fork.root.id, ctx))?.instructions)
            .toBe(config.instructions);
        expect((await fork.store.scanTasks({}, 10, undefined, ctx)).items).toHaveLength(0);
        fork.faux.setResponses([msg("done")]);
        await fork.start();
        await fork.harness.close(ctx);
        await flush();
        expect(await turns.active(target)).toBeUndefined();
    });

    it("delivers in both directions under concurrent claims and reports a retired address", async () => {
        const { create, open } = setup(false);
        const id = randomUUID();
        await create(id, "start");
        const first = await open(id);
        first.faux.setResponses([delegate("helper"), msg("ok")]);
        await first.start();
        await first.harness.close(ctx);
        const [child] = await listAgents(pool, id);
        await mail.accept(address(id), user("write to helper"));
        const a = await open(id),
            b = await open(child.sessionId);
        let entered = 0;
        let release!: () => void;
        const gate = new Promise<void>((done) => {
            release = done;
        });
        const rendezvous = async (recipient: string, text: string) => {
            if (++entered === 2) release();
            await gate;
            return msg(send(recipient, text), { stopReason: "toolUse" });
        };
        a.faux.setResponses([() => rendezvous(child.sessionId, "outbound"), msg("A done")]);
        b.faux.setResponses([() => rendezvous("main", "return"), msg("B done")]);
        try {
            await Promise.all([a.start(), b.start()]);
        } finally {
            release();
            await Promise.all([a.harness.close(ctx), b.harness.close(ctx)]);
        }
        expect((await letters(id)).filter((m) => m.source === "agent").map((m) => m.body[1].text)).toEqual(["return"]);
        expect((await letters(child.sessionId)).map((m) => (typeof m.body === "string" ? m.body : m.body[1].text))).toEqual([
            "assignment helper",
            "outbound",
        ]);

        await pool.query("DELETE FROM pma_platform.sessions WHERE session_id=$1", [child.sessionId]);
        expect(await listAgents(pool, id)).toEqual([]);
        await mail.accept(address(id), user("write again"));
        const again = await open(id);
        again.faux.setResponses([msg(send(child.sessionId, "undeliverable"), { stopReason: "toolUse" }), msg("ok")]);
        await again.start();
        expect((await again.root.entries({},30,undefined,ctx)).items.some(e=>e.model?.some(m=>m.role==="toolResult"&&m.isError))).toBe(true);
        await again.harness.close(ctx);
        expect((await letters(id)).filter((m) => m.source === "system")).toHaveLength(0);
        expect(await letters(child.sessionId)).toHaveLength(2);
    });

    it("keeps a queued agent steer through writer handoff without adding a second header", async () => {
        const { create, open, flush, log, leases, writer } = setup(true);
        const id = randomUUID();
        await create(id, "delegate");
        const parent = await open(id);
        parent.faux.setResponses([
            delegate("helper"), msg(send("helper", "amendment"), { stopReason: "toolUse" }), msg("ok"),
        ]);
        await parent.start();
        await parent.harness.close(ctx);
        await flush();
        const [child] = await listAgents(pool, id);
        const first = await open(child.sessionId);
        first.faux.setResponses([msg(call("echo", { text: "tool" }), { stopReason: "toolUse" }), msg("lost")]);
        await first.start();
        await first.harness.close(ctx);
        const queued = log.findIndex(({ record }) => record.kind === "commit" && record.sessionId === child.sessionId
            && record.writes.some(w => w.type === "submission" && w.value.status === "queued"));
        expect(queued).toBeGreaterThan(0);
        log.length = queued + 1;
        await flush();
        await leases.expire(first.lease);
        await pool.query("SELECT pma_platform.expire_turn_leases(128)");
        await writer.publish({ kind: "fence", sessionId: child.sessionId, epoch: "2" });
        await flush();
        const next = await open(child.sessionId);
        try {
            const inbox = await next.harness.snapshot(InboxDoc, next.root.id, ctx);
            const [inherited] = await letters(id);
            const [assignment, amendment] = await letters(child.sessionId);
            const data = { source: "agent", senderId: id, senderName: "main", messageId: amendment.id };
            const content = [{ type: "text", text: `Message from agent ${id} ("main")\n` }, { type: "text", text: "amendment" }];
            expect(inbox?.items).toMatchObject([{ entry: { kind: "pma.mail", data }, content, mode: "steer" }]);
            next.faux.setResponses([msg("continued")]);
            await next.start();
            await flush();
            const entries = (await next.root.entries({}, 50, undefined, ctx)).items.filter(PlatformMailEntry.is);
            expect(entries).toMatchObject([
                { data, model: [{ content }] },
                { data: { ...data, messageId: assignment.id } },
                { data: { source: "user", senderId: "u", messageId: inherited.id } },
            ]);
        } finally {
            await next.harness.close(ctx);
        }
    });

    it("recovers a branch on a new generation without fencing its parent", async () => {
        const { create, open, flush, leases, writer } = setup(true);
        const id = randomUUID();
        await create(id, "delegate");
        const parent = await open(id);
        parent.faux.setResponses([delegate("branch"), msg("done")]);
        await parent.start();
        await parent.harness.close(ctx);
        await flush();
        const [child] = await listAgents(pool, id);
        const b = await open(child.sessionId);
        b.faux.setResponses([msg("first child answer")]);
        await b.start();
        await b.harness.close(ctx);
        await flush();
        await mail.accept(address(child.sessionId), user("again"));
        const next = await open(child.sessionId);
        expect(JSON.stringify((await next.root.context(ctx)).messages)).toContain("first child answer");
        await next.harness.close(ctx);
        expect(await leases.expire(next.lease)).toBe(true);
        await pool.query("SELECT pma_platform.expire_turn_leases(128)");
        await writer.publish({ kind: "fence", sessionId: child.sessionId, epoch: "2" });
        await flush();
        const replacement = await open(child.sessionId);
        expect(replacement.lease.turn.id).toBe(next.lease.turn.id);
        expect(replacement.lease.epoch).toBe("2");
        expect(JSON.stringify((await replacement.root.context(ctx)).messages)).toContain("delegate");
        replacement.faux.setResponses([msg("resumed")]);
        await replacement.start();
        await replacement.harness.close(ctx);
        await flush();
        expect((await pool.query("SELECT epoch FROM pma_platform.session_fencing WHERE session_id=$1", [id])).rows).toEqual([
            { epoch: "1" },
        ]);
    });

    it.each([false, true])("routes only effective tool arguments (Kafka %s)", async kafka => {
        const { create, open, flush } = setup(kafka);
        const id = randomUUID();
        await create(id, "test");
        const a = await open(id, [hook(ToolTask, {
            async beforeTool(c) {
                if (c.name === "send_message") return { arguments: { ...c.arguments, message: "updated" } };
                if (c.name === "subagent") return { arguments: { ...c.arguments, task: "new task" } };
            },
        })]);
        a.faux.setResponses([delegate("child"), msg(send("child", "old"), { stopReason: "toolUse" }), msg("done")]);
        await a.start();
        await a.harness.close(ctx);
        await flush();
        const [child] = await listAgents(pool, id);
        const rows = await letters(child.sessionId);
        expect(rows.map(m => typeof m.body === "string" ? m.body : m.body[1].text)).toEqual(["new task", "updated"]);
    });

    it.each([false, true])(
        "orders sends across aliases without blocking plan changes or ordinary tools (Kafka %s)",
        async (kafka) => {
            const { create, open, flush } = setup(kafka);
            const id = randomUUID();
            await create(id, "start");
            let release!: () => void;
            const hold = new Promise<void>((resolve) => {
                release = resolve;
            });
            const completed = new Set<string>();
            const a = await open(id, [
                hook(ToolTask, {
                    async beforeTool(c) {
                        if (c.id === "slow") await hold;
                        if (c.id === "blocked") return { block: "reject the middle call" };
                    },
                    async afterTool(c) {
                        completed.add(c.id);
                        return undefined;
                    },
                }),
            ]);
            a.faux.setResponses([
                delegate("helper", "fresh"),
                msg(
                    [
                        { ...send("helper", "slow", "followUp"), id: "slow" },
                        { ...send("helper", "never"), id: "blocked" },
                        { ...send("/helper", "fast"), id: "fast" },
                        {
                            ...call("schedule", {
                                action: "create",
                                name: "check",
                                after: "30m",
                                message: "verify",
                            }),
                            id: "plan",
                        },
                        { ...call("echo", { text: "independent" }), id: "echo" },
                    ],
                    { stopReason: "toolUse" },
                ),
                msg("done"),
            ]);
            const running = a.start();
            try {
                await expect
                    .poll(() => ["plan", "echo", "blocked"].every((key) => completed.has(key)))
                    .toBe(true);
                const [child] = await listAgents(pool, id);
                expect(await letters(child.sessionId)).toHaveLength(1);
                expect(completed.has("fast")).toBe(false);
            } finally {
                release();
                await running;
                await a.harness.close(ctx);
            }
            await flush();
            const [child] = await listAgents(pool, id);
            const rows = await letters(child.sessionId);
            expect(rows.map((m) => (typeof m.body === "string" ? m.body : m.body.at(-1).text))).toEqual([
                "assignment helper",
                "slow",
                "fast",
            ]);
            expect(rows.map((m) => m.mode)).toEqual(["followUp", "followUp", "steer"]);
            expect(rows.every((m) => m.sender_id === id)).toBe(true);
            expect(
                (await pool.query("SELECT FROM pma_platform.turns WHERE session_id=$1", [child.sessionId]))
                    .rowCount,
            ).toBe(1);
        },
    );

    it("waits through a delayed mail result before the next delivery", async () => {
        const { create, open, flush } = setup(true);
        const id = randomUUID();
        await create(id, "start");
        let release!: () => void;
        const hold = new Promise<void>((resolve) => {
            release = resolve;
        });
        const events: string[] = [];
        const a = await open(id, [
            hook(ToolTask, {
                async afterTool(c) {
                    if (c.id === "first") {
                        events.push("admitted");
                        await hold;
                        events.push("released");
                    }
                    if (c.id === "second") events.push("second");
                    return undefined;
                },
            }),
        ]);
        a.faux.setResponses([
            delegate("helper", "fresh"),
            msg(
                [
                    { ...send("helper", "first"), id: "first" },
                    { ...send("helper", "second"), id: "second" },
                ],
                { stopReason: "toolUse" },
            ),
            msg("done"),
        ]);
        const running = a.start();
        try {
            await expect.poll(() => events.includes("admitted")).toBe(true);
            const [child] = await listAgents(pool, id);
            expect(await letters(child.sessionId)).toHaveLength(2);
        } finally {
            release();
            await running;
            await a.harness.close(ctx);
        }
        await flush();
        expect(events).toEqual(["admitted", "released", "second"]);
    });

    it.each([false, true])(
        "orders schedule reads and writes even if the first call is slow (Kafka %s)",
        async (kafka) => {
            const { create, open, flush } = setup(kafka);
            const id = randomUUID();
            await create(id, "start");
            let release!: () => void;
            const hold = new Promise<void>((resolve) => {
                release = resolve;
            });
            const done: string[] = [];
            const a = await open(id, [
                hook(ToolTask, {
                    async beforeTool(c) {
                        if (c.id === "pause") await hold;
                        return undefined;
                    },
                    async afterTool(c) {
                        done.push(c.id);
                        return undefined;
                    },
                }),
            ]);
            a.faux.setResponses([
                msg(call("schedule", { action: "create", name: "daily", message: "check", after: "30m" }), {
                    stopReason: "toolUse",
                }),
                msg(
                    [
                        { ...call("schedule", { action: "pause", name: "daily" }), id: "pause" },
                        { ...call("schedule", { action: "list" }), id: "paused" },
                        { ...call("schedule", { action: "resume", name: "daily" }), id: "resume" },
                        { ...call("schedule", { action: "list" }), id: "enabled" },
                        { ...call("list_agents", {}), id: "directory" },
                    ],
                    { stopReason: "toolUse" },
                ),
                msg("done"),
            ]);
            const running = a.start();
            try {
                await expect.poll(() => done.includes("directory")).toBe(true);
                expect(done).not.toContain("paused");
            } finally {
                release();
                await running;
            }
            try {
                const history = (await a.root.entries({ order: "ascending" }, 50, undefined, ctx)).items;
                const results = history
                    .flatMap((e) => e.model ?? [])
                    .filter((m) => m.role === "toolResult")
                    .filter((m) => m.toolName === "schedule");
                expect(results.slice(1).map((m) => m.toolCallId)).toEqual([
                    "pause",
                    "paused",
                    "resume",
                    "enabled",
                ]);
                for (const [index, paused] of [
                    [2, true],
                    [4, false],
                ] as const) {
                    const text = results[index].content[0];
                    assert(text.type === "text");
                    expect(JSON.parse(text.text)).toMatchObject([{ name: "daily", paused }]);
                }
            } finally {
                await a.harness.close(ctx);
            }
            await flush();
        },
    );

    it.each(["pause", "resume", "delete", "update"])(
        "rejects a same-response %s by name after attempted creation",
        async (action) => {
            const { create, open, flush } = setup(true);
            const id = randomUUID();
            await create(id, "start");
            const a = await open(id);
            const make = (name: string) =>
                call("schedule", { action: "create", name, after: "30m", message: "original" });
            const change = (name: string) =>
                call("schedule", { action, name, ...(action === "update" && { message: "wrong target" }) });
            a.faux.setResponses([
                msg(make("old"), { stopReason: "toolUse" }),
                msg(
                    [
                        make(" old "),
                        make("new"),
                        change("old"),
                        change(" new "),
                        call("schedule", { action: "list" }),
                    ],
                    { stopReason: "toolUse" },
                ),
                msg("done"),
            ]);
            await a.start();
            await a.harness.close(ctx);
            await flush();
            const errors = await sqlErrors(pool, id);
            expect(errors.filter((e) => e.includes("already in use"))).toHaveLength(1);
            expect(errors.filter((e) => e.includes("intended schedule ID"))).toHaveLength(2);
            expect(
                (
                    await pool.query(
                        "SELECT name,message,paused FROM pma_platform.schedules WHERE session_id=$1 ORDER BY name",
                        [id],
                    )
                ).rows,
            ).toEqual(["new", "old"].map((name) => ({ name, message: "original", paused: false })));
        },
    );

    it.each(["missing", "outside", "conflict"])(
        "returns a direct tool error without bouncing or waking the sender on %s",
        async (mode) => {
            const { create, open, flush } = setup(true);
            const id = randomUUID(),
                other = randomUUID();
            await create(id, "start");
            if (mode === "outside") await create(other, "private");
            const a = await open(id);
            const action =
                mode === "conflict"
                    ? delegate("helper", "fresh")
                    : msg(send(other, "failed request", "followUp"), { stopReason: "toolUse" });
            let last;
            a.faux.setResponses([
                ...(mode === "conflict" ? [delegate("helper", "fresh")] : []),
                action,
                ({ messages }) => {
                    last = messages.at(-1);
                    return msg("handled");
                },
            ]);
            await a.start();
            await a.harness.close(ctx);
            expect(last).toMatchObject({ role: "toolResult", isError: true });
            expect(JSON.stringify(last)).toContain(
                mode === "conflict" ? "already in use" : "recipient is unavailable",
            );
            expect((await letters(other)).filter((m) => m.source !== "user")).toEqual([]);
            expect(await letters(id)).toHaveLength(1);
            expect(await listAgents(pool, id)).toHaveLength(mode === "conflict" ? 1 : 0);
            await flush();
            expect(await letters(id)).toHaveLength(1);
            expect(await turns.active(id)).toBeUndefined();
            expect((await pool.query("SELECT FROM pma_platform.tool_operations")).rowCount).toBe(0);
            await expect(
                mail.accept(address(id), { ...user("spoof"), source: "system" as "user" }),
            ).rejects.toThrow("source");
        },
    );

    it("upgrades the family-wide key in place and preserves every prior identity", async () => {
        await pool.query(`
            DROP FUNCTION pma_platform.agent_path(uuid), pma_platform.notify_member(uuid);
            DROP INDEX pma_platform.agent_family;
            ALTER TABLE pma_platform.agent_links DROP CONSTRAINT agent_segment,
                DROP CONSTRAINT agent_siblings, ADD UNIQUE (root_session_id,name);
            CREATE INDEX agent_children ON pma_platform.agent_links(parent_session_id);
        `);
        const root = randomUUID(),
            left = randomUUID(),
            right = randomUUID(),
            reviewer = randomUUID();
        const attach = (child: string, parent: string, task: number, name: string) =>
            pool.query("INSERT INTO pma_platform.agent_links VALUES ($1,$2,$3,$4,$5)", [
                child,
                root,
                parent,
                task,
                name,
            ]);
        await attach(left, root, 1, "front");
        await attach(right, root, 2, "back");
        await attach(reviewer, left, 3, "reviewer");
        await migratePostgres(pool);
        await migratePostgres(pool);
        await attach(randomUUID(), right, 4, "reviewer");
        await expect(attach(randomUUID(), left, 5, "reviewer")).rejects.toMatchObject({ code: "23505" });
        for (const name of ["bad/path", ".", "..", "main", "parent", "two\nlines"])
            await expect(attach(randomUUID(), left, 6, name)).rejects.toMatchObject({ code: "23514" });
        const resolved = await pool.query(
            `
            SELECT pma_platform.agent_path($1) AS address,
              pma_platform.agent_target($2, '/front/reviewer') AS id,
              pma_platform.agent_target($2, 'reviewer') AS local`,
            [reviewer, right],
        );
        expect(resolved.rows[0]).toMatchObject({ address: "/front/reviewer", id: reviewer });
        expect(resolved.rows[0].local).not.toBe(reviewer);
    });

    it.each([false, true])(
        "scopes names, discovery and replies to the sender's tree (Kafka %s)",
        async (kafka) => {
            const { create, open, flush } = setup(kafka);
            const root = randomUUID(),
                unrelated = randomUUID();
            const work = async (id: string, items: ReturnType<typeof msg>[]) => {
                const h = await open(id);
                try {
                    h.faux.setResponses([...items, msg("done")]);
                    await h.start();
                    return (await h.root.entries({}, 100, undefined, ctx)).items;
                } finally {
                    await h.harness.close(ctx);
                    await flush();
                }
            };
            const tools = (...calls: ReturnType<typeof send>[]) => msg(calls, { stopReason: "toolUse" });
            await create(root, "start");
            await create(unrelated, "outside");
            await work(root, [delegate("frontend", "fresh"), delegate("backend", "fresh")]);
            const [backend, frontend] = await listAgents(pool, root);
            await work(backend.sessionId, [delegate("reviewer", "fresh")]);
            const entries = await work(frontend.sessionId, [
                tools(
                    call("subagent", { context: "fresh", name: "reviewer", task: "check" }),
                    send("/frontend/reviewer", "ambiguous"),
                    send("/backend/reviewer", "cross"),
                ),
                tools(call("list_agents", {})),
                tools(
                    send("reviewer", "local"),
                    send("../backend/reviewer", "relative"),
                    send(unrelated, "outside"),
                    send("/backend//reviewer", "invalid"),
                    send("backend", "not a direct child"),
                ),
            ]);
            const family = await listAgents(pool, root);
            const childOf = (parent: string) => family.find((m) => m.parentSessionId === parent)!;
            const left = childOf(frontend.sessionId),
                right = childOf(backend.sessionId);
            expect(left.name).toBe("reviewer");
            expect(right.name).toBe("reviewer");
            expect(left.sessionId).not.toBe(right.sessionId);
            expect(await letters(unrelated)).toHaveLength(1);
            expect(await letters(backend.sessionId)).toHaveLength(1);
            expect((await letters(left.sessionId)).map((m) => m.body.at(-1).text ?? m.body)).toEqual([
                "check",
                "local",
            ]);
            expect((await letters(right.sessionId)).map((m) => m.body.at(-1).text ?? m.body)).toEqual([
                "assignment reviewer",
                "cross",
            ]);
            const results = entries.flatMap((e) => e.model ?? []).filter((m) => m.role === "toolResult");
            const directory = results.find((m) => m.toolName === "list_agents");
            const text = directory?.content.map((b) => (b.type === "text" ? b.text : "")).join("");
            expect(text).toContain('"/frontend"  running (you)');
            expect(text).toContain('"/frontend/reviewer"  queued');
            expect(text).toContain('"/backend/reviewer"  queued');
            expect(results.filter((r) => r.isError)).toHaveLength(5);
            expect(JSON.stringify(entries.filter((e) => e.kind === "pi.system"))).toContain("/frontend");
            await work(right.sessionId, [
                tools(send("main", "reply"), send("parent", "local reply"), send(left.sessionId, "exact")),
            ]);
            expect((await letters(left.sessionId)).at(-1).body[1].text).toBe("exact");
            expect((await letters(backend.sessionId)).at(-1).body[1].text).toBe("local reply");
            const replied = await work(root, []);
            const input = replied.find(PlatformMailEntry.is);
            expect(input?.data).toMatchObject({ senderId: right.sessionId, senderName: "/backend/reviewer" });
            expect(JSON.stringify(input?.model)).toContain("/backend/reviewer");
        },
    );

    it("never sends to a namesake created in the same response, even on a name conflict", async () => {
        const { create, open, flush } = setup(true);
        const id = randomUUID();
        await create(id, "start");
        const a = await open(id);
        const pair = () =>
            msg(
                [
                    call("subagent", { name: "review", context: "fresh", task: "original" }),
                    send("review", "ambiguous"),
                    send("other", "allowed"),
                ],
                { stopReason: "toolUse" },
            );
        a.faux.setResponses([delegate("other", "fresh"), pair(), pair(), msg("end")]);
        await a.start();
        await a.harness.close(ctx);
        const [other, review] = await listAgents(pool, id);
        expect(await letters(review.sessionId)).toHaveLength(1);
        expect(await letters(other.sessionId)).toHaveLength(3);
        await flush();
        const errors = await sqlErrors(pool, id);
        expect(errors.filter((s) => s.includes("same-name"))).toHaveLength(2);
        expect(errors.filter((s) => s.includes("already in use"))).toHaveLength(1);
    });

    it("delivers only after command projection and never re-executes a replayed result", async () => {
        const { create, open, flush, log, leases, writer } = setup(true);
        const id = randomUUID();
        await create(id, "start");
        const a = await open(id);
        a.faux.setResponses([
            delegate("helper", "fresh"),
            msg(send("helper", "second"), { stopReason: "toolUse" }),
            msg("done"),
        ]);
        await a.start();
        await a.harness.close(ctx);
        const [child] = await listAgents(pool, id);
        const saved = await letters(child.sessionId);
        expect(saved).toHaveLength(2);
        expect((await pool.query("SELECT FROM pi_durable.entries WHERE session_id=$1", [id])).rowCount).toBeGreaterThan(0);
        expect(
            (await pool.query("SELECT FROM pma_platform.tool_operations WHERE state='completed'")).rowCount,
        ).toBe(2);
        const cut = log.findIndex(
            ({ record }) =>
                record.kind === "commit" &&
                record.writes.some(
                    (w) =>
                        w.type === "entry" &&
                        w.value.kind === "pi.tool-result" &&
                        w.value.model?.[0]?.role === "toolResult" &&
                        w.value.model[0].toolName === "send_message",
                ),
        );
        expect(cut).toBeGreaterThan(0);
        await leases.expire(a.lease);
        await pool.query("SELECT pma_platform.expire_turn_leases(128)");
        log.splice(cut, 0, { offset: 0n, record: { kind: "fence", sessionId: id, epoch: "2" } });
        log.forEach((row, i) => {
            log[i] = { ...row, offset: BigInt(i) };
        });
        await flush();
        expect(await letters(child.sessionId)).toEqual(saved);
        const [b] = await leases.claimBatch(1, [], id);
        const next = await open(id, undefined, b);
        next.faux.setResponses([msg("continued")]);
        await next.start();
        await next.harness.close(ctx);
        await flush();
        expect(await letters(child.sessionId)).toEqual(saved);
        expect((await pool.query("SELECT FROM pma_platform.tool_operations")).rowCount).toBe(0);
        expect(
            (
                await pool.query("SELECT next_offset FROM pi_durable.projection_offsets WHERE topic=$1", [
                    writer.topic,
                ])
            ).rows[0].next_offset,
        ).toBe(String(log.length));
        expect(await sqlErrors(pool, id)).toEqual([]);
    });

    it("rolls back membership and retries the pending command after an initial mailbox failure", async () => {
        const { create, open, flush } = setup(true);
        const id = randomUUID();
        await create(id, "start");
        await pool.query(`CREATE FUNCTION fail_assignment() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'injected write failure'; END $$;
            CREATE TRIGGER fail_assignment BEFORE INSERT ON pma_platform.user_or_agent_messages
            FOR EACH ROW WHEN (NEW.source='agent') EXECUTE FUNCTION fail_assignment()`);
        const a = await open(id, undefined, undefined, false);
        a.faux.setResponses([delegate("helper", "fresh"), msg("end")]);
        const running = a.start();
        await expect.poll(async () => (await a.harness.inspect(ctx)).tasks.some(t =>
            t.record.kind === "pi.tool" && t.record.state.status === "sleeping")).toBe(true);
        expect(await executeNextCommand(pool)).toBe(false);
        await flush();
        await expect(executeNextCommand(pool)).rejects.toThrow("injected write failure");
        expect(await listAgents(pool, id)).toHaveLength(0);
        expect((await pool.query("SELECT state FROM pma_platform.tool_operations")).rows).toEqual([{ state: "pending" }]);
        expect((await pool.query("SELECT FROM pma_platform.sessions")).rowCount).toBe(1);
        await pool.query("DROP TRIGGER fail_assignment ON pma_platform.user_or_agent_messages");
        expect(await executeNextCommand(pool)).toBe(true);
        expect(await executeNextCommand(pool)).toBe(false);
        await deliverReplies(pool, id, a.harness, ctx, () => false);
        await running;
        await a.harness.close(ctx);
        await flush();
        expect(await listAgents(pool, id)).toHaveLength(1);
        expect((await pool.query("SELECT FROM pma_platform.tool_operations")).rowCount).toBe(0);
        expect(await sqlErrors(pool, id)).toHaveLength(0);
    });

    const version = async (id: string) => (await historyVersion(pool, id))!;
    const change = async (id: string, kind: "delete" | "clear") =>
        changeHistory(pool, id, { kind, version: await version(id), requestId: randomUUID() });

    it("protects active history and checks outstanding leases independently during edits and GC", async () => {
        const { create, open } = setup(false);
        const id = randomUUID();
        await create(id, "input");
        const a = await open(id);
        a.faux.setResponses([msg("answer")]);
        await a.start();
        const answer = (await a.root.entries({}, 1, undefined, ctx)).items[0].id;
        await a.harness.close(ctx);
        await pool.query(`
            INSERT INTO pma_platform.history_edits(request_id,root_session_id,session_id,epoch,next_seq,finished_at,gc_sources)
            VALUES(gen_random_uuid(),$1,$1,1,1,now()-interval '8 days',ARRAY[$1]::uuid[])
        `, [id]);
        const protectedHistory = async () => {
            await expect(change(id, "clear")).rejects.toThrow("idle");
            expect((await collectHistory(pool)).processed).toBe(false);
        };
        for (const state of ["queued", "running", "sleeping"]) {
            const turn = randomUUID();
            await pool.query("INSERT INTO pma_platform.turns(id,session_id,state) VALUES($1,$2,$3)", [turn,id,state]);
            await expect(forkSession(pool, id, answer, randomUUID(), config)).rejects.toThrow("idle");
            await protectedHistory();
            await pool.query("DELETE FROM pma_platform.turns WHERE id=$1", [turn]);
        }
        await pool.query("UPDATE pma_platform.turns SET lease_id=gen_random_uuid(),lease_until=now() WHERE session_id=$1", [id]);
        await protectedHistory();
        await pool.query("UPDATE pma_platform.turns SET lease_id=NULL,lease_until=NULL WHERE session_id=$1", [id]);
        expect((await collectHistory(pool)).processed).toBe(true);
        expect((await change(id, "clear")).state).toBe("completed");
    });

    it.each([false, true])("prunes, clears and retires an independent history (Kafka %s)", async (kafka) => {
        const { create, open, writer, flush } = setup(kafka);
        const id = randomUUID(),
            old = randomUUID(),
            after = randomUUID();
        const fences = async () => {
            for (const fence of await pendingKafkaFences(pool, 20, writer.topic)) {
                await writer.publish(fence);
                await writer.publish(fence);
            }
            await flush();
        };
        async function answer(session: string, output: string, expected: string[]) {
            const h = await open(session);
            try {
                const before = await h.root.entries({ order: "ascending" }, 100, undefined, ctx);
                const answers = before.items.flatMap(
                    (e) =>
                        e.model
                            ?.filter((m) => m.role === "assistant")
                            .map((m) => (m.content[0].type === "text" ? m.content[0].text : "")) ?? [],
                );
                expect(answers).toEqual(expected);
                if (session === id && output === "G") {
                    expect(await h.store.entry(h.root.id, removed, ctx)).toBeUndefined();
                    expect(JSON.stringify((await h.root.context(ctx)).messages)).not.toContain("discard");
                }
                h.faux.setResponses([msg(output)]);
                await h.start();
                return (await h.root.entries({}, 1, undefined, ctx)).items[0].id;
            } finally {
                await h.harness.close(ctx);
                await flush();
            }
        }
        await create(id, "start");
        const first = await answer(id, "A", []);
        const obsolete = await version(id);
        const payload = user("discard");
        const letter = await mail.accept(address(id), payload);
        const removed = await answer(id, "B", ["A"]);
        await forkSession(pool, id, removed, old, config);
        const request = { kind: "prune" as const, through: first, requestId: randomUUID(), version: await version(id) };
        await expect(changeHistory(pool, id, { ...request, version: obsolete })).rejects.toThrow("version");
        const submitted = await changeHistory(pool, id, request);
        expect(submitted.state).toBe(kafka ? "pending" : "completed");
        if (kafka) await expect(mail.accept(address(id), user("late"))).rejects.toThrow("changing");
        await fences();
        expect(await changeHistory(pool, id, request)).toMatchObject({ state: "completed", sessions: 1 });
        await expect(changeHistory(pool, id, { ...request, through: removed })).rejects.toThrow("already used");
        await expect(forkSession(pool, id, removed, randomUUID(), config)).rejects.toThrow("visible");
        expect(await mail.status(address(id), letter.id)).toBeUndefined();
        expect(await mail.pendingUser(address(id), "u")).toEqual([]);
        await expect(mail.accept(address(id), payload)).rejects.toThrow("removed");
        await mail.accept(address(id), user("continue"));
        const next = await answer(id, "G", ["A"]);
        expect(next).toBeGreaterThan(removed);
        await forkSession(pool, id, next, after, config);
        await change(id, "clear");
        await fences();
        await mail.accept(address(id), user("reset"));
        await answer(id, "H", []);
        await change(id, "delete");
        await fences();
        await expect(mail.accept(address(id), user("late"))).rejects.toThrow("retired");
        await expect(turns.configure(address(id), config)).rejects.toThrow("retired");
        await mail.accept(address(old), user("start old"));
        await answer(old, "old fork", ["A", "B"]);
        await mail.accept(address(after), user("start new"));
        await answer(after, "new fork", ["A", "G"]);
    });

    it("keeps an edit pending until both partitions fence and admits mail only on the surviving Session", async () => {
        const { create, open, writer, flush, log, leases } = setup(true);
        const id = randomUUID();
        await create(id, "one");
        const parent = await open(id);
        parent.faux.setResponses([delegate("reader", "fresh"), msg("done")]);
        await parent.start();
        await parent.harness.close(ctx);
        await flush();
        const [child] = await listAgents(pool, id);
        await expect(change(id, "clear")).rejects.toThrow("idle");
        const start = log.length;
        const b = await open(child.sessionId);
        b.faux.setResponses([msg("read")]);
        await b.start();
        await b.harness.close(ctx);
        const p = new PartitionProjection(pool, writer.topic, 1, 0n);
        const other = log.splice(start).map(({ record }, i) => ({ record, offset: BigInt(i) }));
        await p.apply(other);
        const edit = await change(id, "clear");
        const records = await pendingKafkaFences(pool, 10, writer.topic);
        const childFence = records.find((r) => r.sessionId === child.sessionId)!;
        await writer.publish(records.find((r) => r.sessionId === id)!);
        await flush();
        expect(await historyChangeStatus(pool, id, edit.requestId)).toMatchObject({ state: "pending", sessions: 2 });
        await expect(mail.accept(address(id), user("wait"))).rejects.toThrow("changing");
        const sender = await pool.connect();
        try {
            await sender.query("BEGIN");
            const {
                rows: [{ pid }],
            } = await sender.query("SELECT pg_backend_pid() AS pid");
            await sender.query(
                `SELECT FROM pma_platform.accept_mail($1,'schedule','plan','occurrence','followUp','"later"',gen_random_uuid())`,
                [id],
            );
            expect(await leases.claimNext()).toBeUndefined();
            expect(await listAgents(pool, id)).toHaveLength(1);
            const settlement = p.apply([{ offset: BigInt(other.length), record: childFence }]);
            await expect
                .poll(
                    async () =>
                        (await pool.query("SELECT FROM pg_stat_activity WHERE $1=ANY(pg_blocking_pids(pid))", [pid]))
                            .rowCount,
                )
                .toBe(1);
            await sender.query("COMMIT");
            await settlement;
        } finally {
            await sender.query("ROLLBACK");
            sender.release();
        }
        expect(await historyChangeStatus(pool, id, edit.requestId)).toMatchObject({ state: "completed" });
        expect(await listAgents(pool, id)).toHaveLength(0);
        expect((await leases.claimNext())?.sessionId).toBe(id);
    });

    const collect = async () => {
        await pool.query(
            "UPDATE pma_platform.history_edits SET finished_at=now()-interval '8 days' WHERE finished_at IS NOT NULL",
        );
        for (let i = 0; i < 100; ++i) {
            const gc = await collectHistory(pool, 3);
            if (!gc.processed && !gc.receipts) return;
        }
        throw new Error("History GC did not converge");
    };

    it.each(["steer", "followUp"])("retains the actual sender of %s mail through a fork and GC", async (mode) => {
        const { create, open, flush, writer } = setup(true);
        const id = randomUUID(), forkId = randomUUID();
        const name = "审查员";
        await create(id, "delegate");
        const parent = await open(id);
        parent.faux.setResponses([delegate(name, "fresh"), msg("ok")]);
        await parent.start();
        await parent.harness.close(ctx);
        await flush();
        const [child] = await listAgents(pool, id);
        const header = `Message from agent ${child.sessionId} ("/${name}")\n`;
        const spoof = await mail.accept(address(id), user(header + "copied by a user"));
        const helper = await open(child.sessionId);
        helper.faux.setResponses([
            msg(send("parent", "review done", mode), { stopReason: "toolUse" }),
            msg("private answer"),
        ]);
        await helper.start();
        const assignment = (await helper.root.entries({}, 30, undefined, ctx)).items.find(PlatformMailEntry.is);
        await helper.harness.close(ctx);
        await flush();
        expect(assignment).toMatchObject({
            data: { source: "agent", senderId: id, senderName: "main" },
            model: [{ role: "user", content: [
                { type: "text", text: expect.stringContaining('"main"') },
                { type: "text", text: "assignment " + name },
            ] }],
        });
        await mail.accept(address(id), { ...user("human steer"), mode: "steer" });
        const receiver = await open(id);
        let request;
        receiver.faux.setResponses([
            mode === "steer" ? msg(call("echo", { text: "tool" }), { stopReason: "toolUse" }) : msg("first answer"),
            ({ messages }) => {
                request = messages.filter(m => m.role === "user").slice(-2);
                return msg("final answer");
            },
        ]);
        await receiver.start();
        await receiver.delivery.deliverReserved(ctx);
        await receiver.harness.waitForIdle(ctx);
        const entries = (await receiver.root.entries({}, 50, undefined, ctx)).items;
        await receiver.harness.close(ctx);
        await flush();
        const expected = [{ type: "text", text: header }, { type: "text", text: "review done" }];
        expect(request).toMatchObject([{ content: expected }, { content: "human steer" }]);
        const original = entries.filter(PlatformMailEntry.is);
        const delivered = await letters(id);
        expect(original.map(e => e.data.messageId)).toEqual(delivered.map(m => m.id).reverse());
        expect(original.filter(e => e.data.source === "agent")).toMatchObject([{
            data: { source: "agent", senderId: child.sessionId, senderName: "/" + name },
            model: [{ role: "user", content: expected }],
        }]);
        const spoofId = (await mail.status(address(id), spoof.id))!.entryId;
        expect(entries.find(e => e.id === spoofId)).toMatchObject({
            kind: "pma.mail", data: { source: "user", senderId: "u", messageId: spoof.id },
        });
        await forkSession(pool, id, entries[0].id, forkId, config);
        await change(id, "delete");
        for (const fence of await pendingKafkaFences(pool, 20, writer.topic)) await writer.publish(fence);
        await flush();
        await collect();
        expect(await letters(id)).toEqual([]);
        expect((await pool.query("SELECT FROM pma_platform.agent_links WHERE root_session_id=$1", [id])).rowCount).toBe(0);
        await mail.accept(address(forkId), user("continue"));
        const fork = await open(forkId);
        try {
            const inherited = (await fork.root.entries({}, 50, undefined, ctx)).items;
            const shared = original.map(({ byTaskId: _task, ...entry }) => entry);
            expect(inherited.filter(PlatformMailEntry.is)).toEqual(shared);
        } finally {
            await fork.harness.close(ctx);
        }
    });

    it("keeps only referenced original Entries across a cut, two deleted ancestors and bounded GC", async () => {
        const { create, open } = setup(false);
        const source = randomUUID(),
            old = randomUUID(),
            mid = randomUUID(),
            end = randomUUID();
        async function respond(id: string, answer: string, prior?: string[]) {
            const a = await open(id);
            try {
                if (prior) {
                    const view = await a.root.context(ctx);
                    const answers = view.messages.flatMap((m) =>
                        m.role === "assistant" && m.content[0].type === "text" ? [m.content[0].text] : [],
                    );
                    expect(answers).toEqual(prior);
                    const forward: number[] = [];
                    for (let cursor; ; ) {
                        const page = await a.root.entries({ order: "ascending" }, 2, cursor, ctx);
                        forward.push(...page.items.map((e) => e.id));
                        if (!page.next) break;
                        cursor = page.next;
                    }
                    expect(forward).toEqual(
                        (await a.root.entries({}, 100, undefined, ctx)).items.map((e) => e.id).reverse(),
                    );
                }
                a.faux.setResponses([msg(answer)]);
                await a.start();
                return (await a.root.entries({}, 1, undefined, ctx)).items[0].id;
            } finally {
                await a.harness.close(ctx);
            }
        }
        await create(source, "Q1");
        const first = await respond(source, "A");
        const removedMail = user("Q2");
        await mail.accept(address(source), removedMail);
        const second = await respond(source, "B");
        await forkSession(pool, source, second, old, config);
        await changeHistory(pool, source, {
            kind: "prune",
            through: first,
            version: await version(source),
            requestId: randomUUID(),
        });
        expect((await historyGcPlan(pool)).sources).toBe(0);
        expect((await collectHistory(pool)).processed).toBe(false);
        await collect();
        const has = async (entry: number) =>
            (await pool.query("SELECT FROM pi_durable.entries WHERE session_id=$1 AND id=$2", [source, entry]))
                .rowCount;
        expect(await has(second)).toBe(1);
        await mail.accept(address(source), user("Q3"));
        const third = await respond(source, "C", ["A"]);
        await forkSession(pool, source, third, mid, config);
        await mail.accept(address(mid), user("Q4"));
        const fourth = await respond(mid, "D", ["A", "C"]);
        await forkSession(pool, mid, fourth, end, config);
        await change(source, "delete");
        await change(mid, "delete");
        await collect();
        expect(
            (await pool.query("SELECT FROM pi_durable.sessions WHERE session_id IN ($1,$2)", [source, mid])).rowCount,
        ).toBe(0);
        await mail.accept(address(old), user("old"));
        await respond(old, "X", ["A", "B"]);
        await change(old, "delete");
        await collect();
        expect(await has(second)).toBe(0);
        expect(await has(first)).toBe(1);
        await mail.accept(address(end), user("continue"));
        await respond(end, "E", ["A", "C", "D"]);
        await changeHistory(pool, end, {
            kind: "prune",
            through: first,
            version: await version(end),
            requestId: randomUUID(),
        });
        await collect();
        expect(await has(third)).toBe(0);
        await mail.accept(address(end), user("after"));
        await respond(end, "F", ["A"]);
        await change(end, "delete");
        await collect();
        expect((await pool.query("SELECT FROM pi_durable.entries")).rowCount).toBe(0);
        expect((await pool.query("SELECT FROM pma_platform.history_edits")).rowCount).toBe(0);
        await expect(mail.accept(address(source), removedMail)).rejects.toThrow("retired");
    });

    it("never resurrects cleared mail and shrinks empty gaps without recycling Pi IDs", async () => {
        const { create, open } = setup(false);
        const s = randomUUID();
        await create(s, "Q");
        const first = await open(s);
        first.faux.setResponses([msg("A")]);
        await first.start();
        const through = (await first.root.entries({}, 1, undefined, ctx)).items[0].id;
        await first.harness.close(ctx);
        const previous = user("remove");
        const accepted = await mail.accept(address(s), previous);
        const second = await open(s);
        second.faux.setResponses([msg("B")]);
        await second.start();
        const removed = (await second.root.entries({}, 1, undefined, ctx)).items[0].id;
        await second.harness.close(ctx);
        await changeHistory(pool, s, { kind: "prune", through, requestId: randomUUID(), version: await version(s) });
        await collect();
        expect(
            (await pool.query("SELECT spans::text FROM pma_platform.history_links WHERE session_id=$1", [s])).rows,
        ).toEqual([{ spans: "{[1,)}" }]);
        expect(await mail.status(address(s), accepted.id)).toBeUndefined();
        expect(await mail.pendingUser(address(s), "u")).toEqual([]);
        await expect(mail.accept(address(s), previous)).rejects.toThrow("removed");
        expect(await turns.active(s)).toBeUndefined();
        await mail.accept(address(s), user("another request"));
        const last = await open(s);
        last.faux.setResponses([msg("new")]);
        await last.start();
        expect((await last.root.entries({}, 1, undefined, ctx)).items[0].id).toBeGreaterThan(removed);
        await last.harness.close(ctx);
    });

    it("cuts a cold fork across a compaction before its first Turn without touching the source", async () => {
        const { create, open } = setup(false);
        const id = randomUUID(),
            fork = randomUUID();
        const seed = await openHarness(await PostgresStorage.open(pool, id));
        seed.faux.setResponses([msg("early answer"), msg("remove this answer"), msg("old summary")]);
        for (const content of ["early ".repeat(120), "remove this ".repeat(120)]) {
            await seed.root.submit({ type: "input", content }, ctx);
            await seed.root.waitForIdle(ctx);
        }
        const through = (await seed.root.entries({ order: "ascending" }, 100, undefined, ctx)).items.find(
            (e) => e.kind === "pi.assistant",
        )!.id;
        await seed.harness.waitForTask(await seed.root.compact("compress", ctx), ctx);
        await seed.harness.close(ctx);
        await create(id, "after compact");
        const parent = await open(id);
        parent.faux.setResponses([msg("after answer")]);
        await parent.start();
        const tail = (await parent.root.entries({}, 1, undefined, ctx)).items[0];
        expect((await parent.root.context(ctx)).head?.kind).toBe("pi.compaction");
        await parent.harness.close(ctx);
        await forkSession(pool, id, tail.id, fork, config);
        await changeHistory(pool, fork, {
            kind: "prune",
            through,
            requestId: randomUUID(),
            version: await version(fork),
        });
        expect((await pool.query("SELECT FROM pma_platform.turns WHERE session_id=$1", [fork])).rowCount).toBe(0);
        await collect();
        await mail.accept(address(fork), user("start"));
        const child = await open(fork);
        const history = await child.root.context(ctx);
        expect(history.head).toBeUndefined();
        expect(JSON.stringify(history.messages)).toContain("early answer");
        expect(JSON.stringify(history.messages)).not.toMatch(/remove this|old summary|after compact/);
        child.faux.setResponses([msg("ok")]);
        await child.start();
        await child.harness.close(ctx);
        await mail.accept(address(id), user("source"));
        const again = await open(id);
        expect(JSON.stringify((await again.root.context(ctx)).messages)).toContain("old summary");
        await again.harness.close(ctx);
    });

    it("aborts an edit if the prefix advances before its reserved fence", async () => {
        const { create, open, writer, flush } = setup(true);
        const id = randomUUID();
        await create(id, "input");
        const first = await open(id);
        first.faux.setResponses([msg("A")]);
        await first.start();
        await first.harness.close(ctx);
        await flush();
        const request = await change(id, "delete");
        const state = (await pool.query("SELECT next_seq,next_id FROM pi_durable.sessions WHERE session_id=$1", [id]))
            .rows[0];
        await writer.publish({
            kind: "commit",
            sessionId: id,
            epoch: "1",
            seq: Number(state.next_seq) as Seq,
            nextId: Number(state.next_id),
            writes: [],
        });
        await writer.publish((await pendingKafkaFences(pool, 1, writer.topic))[0]);
        await flush();
        expect((await historyChangeStatus(pool, id, request.requestId))?.state).toBe("stale");
        expect(await historyVersion(pool, id)).toBeDefined();
        await mail.accept(address(id), user("still here"));
        expect((await turns.active(id))?.state).toBe("queued");
    });

    it("retires the exact creation subtree, reserves the removed name and leaves manual forks alone", async () => {
        const { create, open } = setup(false);
        const root = randomUUID(),
            manual = randomUUID();
        async function answer(id: string, responses: ReturnType<typeof msg>[]) {
            const a = await open(id);
            a.faux.setResponses(responses);
            await a.start();
            const end = (await a.root.entries({}, 1, undefined, ctx)).items[0].id;
            await a.harness.close(ctx);
            return end;
        }
        const named = async (name: string) => (await listAgents(pool, root)).find((a) => a.name === name)!.sessionId;
        await create(root, "one");
        const cut = await answer(root, [delegate("early"), msg("A")]);
        await answer(await named("early"), [msg("early report")]);
        await mail.accept(address(root), user("two"));
        await answer(root, [delegate("later", "fresh"), msg("B")]);
        const later = await named("later");
        const point = await answer(later, [delegate("young"), msg("report")]);
        const young = await named("young");
        await forkSession(pool, later, point, manual, config);
        const request = { kind: "prune" as const, through: cut, version: await version(root), requestId: randomUUID() };
        await expect(changeHistory(pool, root, request)).rejects.toThrow("idle");
        await answer(young, [msg("C")]);
        expect(await changeHistory(pool, root, request)).toMatchObject({ sessions: 3, state: "completed" });
        await collect();
        expect((await listAgents(pool, root)).map((a) => a.name)).toEqual(["early"]);
        expect(await listAgents(pool, later)).toEqual([]);
        await expect(mail.accept(address(young), user("late"))).rejects.toThrow("retired");
        await mail.accept(address(root), user("new request"));
        await answer(root, [delegate("later", "fresh"),
            msg(send("/later/young", "late"), { stopReason: "toolUse" }), msg("done")]);
        expect((await sqlErrors(pool, root)).some(t => t.includes("recipient is unavailable"))).toBe(true);
        expect((await sqlErrors(pool,root)).some(t=>t.includes("already in use"))).toBe(true);
        expect((await letters(root)).some(m=>m.source==="system")).toBe(false);
        if (await turns.active(root)) await answer(root, [msg("settled")]);
        await change(root, "delete");
        await collect();
        await mail.accept(address(manual), user("read old fork"));
        const h = await open(manual);
        expect(JSON.stringify((await h.root.context(ctx)).messages)).toContain("report");
        await h.harness.close(ctx);
    });

    it.skipIf(!process.env.PMA_TEST_KAFKA_BROKERS)(
        "replays the history fence after a failed settlement against Kafka",
        async () => {
            const brokers = process.env.PMA_TEST_KAFKA_BROKERS!;
            const topic = "pma-history-" + randomUUID();
            const admin = new KafkaJS.Kafka({ kafkaJS: { brokers: brokers.split(",") } }).admin();
            const abort = new AbortController();
            const deadline = AbortSignal.timeout(35000);
            await admin.connect();
            await admin.createTopics({
                topics: [
                    {
                        topic,
                        numPartitions: 3,
                        replicationFactor: 3,
                        configEntries: [
                            { name: "min.insync.replicas", value: "2" },
                            { name: "retention.ms", value: "-1" },
                            { name: "retention.bytes", value: "-1" },
                        ],
                    },
                ],
            });
            const writer = await connectKafkaWriter(brokers, topic);
            const errors: unknown[] = [];
            const running = runKafkaProjector({
                pool,
                topic,
                brokers,
                signal: abort.signal,
                onError: (e) => errors.push(e),
            });
            const publisher = startFencePublisher({ pool, kafka: writer, refreshMs: 150 });
            const id = randomUUID();
            const leases = new SessionLeases(pool, 60000, undefined, topic);
            async function step(input: string, output: string) {
                await mail.accept(address(id), user(input));
                const [lease] = await leases.claimBatch(1, [], id);
                const storage = await KafkaSessionStorage.open(pool, writer, lease, deadline);
                let harness: Harness;
                const delivery = createPlatformMailDelivery(mail, id, () => harness, lease);
                const opened = await openHarness(storage, { extensions: [delivery.extension] });
                harness = opened.harness;
                harness.observeCommits({ advance: delivery.observe, end() {} });
                try {
                    opened.faux.setResponses([msg(output)]);
                    await delivery.start(ctx, false);
                    harness.resume();
                    await harness.waitForIdle(ctx);
                    await storage.waitUntilProjected(deadline);
                    return (await opened.root.entries({}, 100, undefined, ctx)).items;
                } finally {
                    await harness.close(ctx);
                }
            }
            try {
                await turns.configure(address(id), config);
                const first = (await step("first", "A"))[0];
                await step("discarded", "B");
                await pool.query(`
                CREATE SEQUENCE reject_once;
                CREATE FUNCTION reject_once() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    IF nextval('reject_once')=1 THEN RAISE EXCEPTION 'test interrupt settlement'; END IF;
                    RETURN NEW;
                END $$;
                CREATE TRIGGER reject_once BEFORE UPDATE OF finished_at ON pma_platform.history_edits
                    FOR EACH ROW EXECUTE FUNCTION reject_once();
            `);
                const cut = {
                    version: await version(id),
                    requestId: randomUUID(),
                    kind: "prune" as const,
                    through: first.id,
                };
                expect((await changeHistory(pool, id, cut)).state).toBe("pending");
                await expect
                    .poll(() => historyChangeStatus(pool, id, cut.requestId), { timeout: 20000 })
                    .toMatchObject({ state: "completed" });
                expect(errors.length).toBeGreaterThan(0);
                expect((await changeHistory(pool, id, cut)).state).toBe("completed");
                const late = await writer.publish({
                    kind: "commit",
                    sessionId: id,
                    epoch: "1",
                    seq: 1 as Seq,
                    nextId: 2,
                    writes: [],
                });
                await waitForProjection(pool, topic, late, deadline);
                const visible = JSON.stringify(await step("again", "C"));
                expect(visible).not.toContain("discarded");
                expect(visible).toContain('"text":"A"');
                expect(visible).toContain('"text":"C"');
            } finally {
                await publisher.close();
                abort.abort();
                await running;
                await writer.disconnect();
                await admin.deleteTopics({ topics: [topic] });
                await admin.disconnect();
            }
        },
        50000,
    );
});
