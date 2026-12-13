import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { fauxAssistantMessage as msg, fauxToolCall as call } from "@earendil-works/pi-ai/providers/faux";
import {
    AgentDoc,
    hook,
    ProviderDoc,
    ROOT_CONVERSATION_ID,
    ToolTask,
    type Harness,
    type HookRegistration,
} from "@earendil-works/pi-durable";
import { Pool } from "pg";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import {
    createPlatformMailDelivery,
    forkSession,
    listAgents,
    migratePostgres,
    PlatformMailbox,
    PlatformTurns,
    PostgresStorage,
    SessionLeases,
    type TurnClaim,
} from "../src/index.ts";
import { KafkaSessionStorage } from "../src/kafka-storage.ts";
import type { KafkaWriter } from "../src/kafka-writer.ts";
import { PartitionProjection, type ProjectionRecord } from "../src/postgres-projector.ts";
import { context as ctx, openHarness } from "./fixtures/harness.ts";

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
        SELECT source,sender_id,request_key,mode,state,content::json AS body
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
            await projector.apply(log.slice(projected));
            projected = log.length;
        };
        const create = async (id: string, input: string) => {
            await turns.configure(address(id), config);
            await mail.accept(address(id), user(input));
        };
        const open = async (id: string, hooks?: readonly HookRegistration[], previous?: TurnClaim) => {
            const lease = previous ?? (await leases.claimBatch(1, [], id))[0];
            assert.equal(lease.sessionId, id);
            const store = kafka
                ? await KafkaSessionStorage.open(pool, writer, lease, new AbortController().signal)
                : await PostgresStorage.open(pool, id, lease);
            let harness: Harness;
            const delivery = createPlatformMailDelivery(mail, id, () => harness, lease);
            const opened = await openHarness(store, { hooks, subagents: true, extensions: [delivery.extension] });
            harness = opened.harness;
            harness.observeCommits({ advance: delivery.observe, end() {} });
            const start = async () => {
                await delivery.start(ctx, (await harness.inspect(ctx)).tasks.length > 0);
                harness.resume();
                await harness.waitForIdle(ctx);
            };
            return { ...opened, lease, store, start };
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
        if (kafka) expect(await listAgents(pool, id)).toEqual([]);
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
        expect((await pool.query("SELECT source_session_id FROM pma_platform.history_links WHERE session_id=$1", [target])).rows)
            .toEqual([{ source_session_id: id }]);
        await expect(pool.query("DELETE FROM pi_durable.entries WHERE session_id=$1 AND id<$2", [id, through]))
            .rejects.toMatchObject({ code: "23503" });
        await expect(pool.query("DELETE FROM pma_platform.history_links WHERE session_id=$1", [target]))
            .rejects.toMatchObject({ code: "23503" });
        await expect(forkSession(pool, id, through, b.sessionId, config)).rejects.toThrow("already exists");
        await mail.accept(address(target), user("resume"));
        const fork = await open(target);
        const visible = JSON.stringify((await fork.root.context(ctx)).messages);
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

    it("delivers in both directions under concurrent claims and bounces a retired address", async () => {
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

        await pool.query("DELETE FROM pma_platform.session_settings WHERE session_id=$1", [child.sessionId]);
        expect(await listAgents(pool, id)).toEqual([]);
        await mail.accept(address(id), user("write again"));
        const again = await open(id);
        again.faux.setResponses([msg(send(child.sessionId, "undeliverable"), { stopReason: "toolUse" }), msg("ok")]);
        await again.start();
        await again.harness.close(ctx);
        expect((await letters(id)).filter((m) => m.source === "system")).toHaveLength(1);
        expect(await letters(child.sessionId)).toHaveLength(2);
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

    it("delivers parallel mail in result order", async () => {
        const { create, open, flush } = setup(true);
        const id = randomUUID();
        await create(id, "start");
        let release!: () => void;
        const hold = new Promise<void>((done) => {
            release = done;
        });
        const a = await open(id, [
            hook(ToolTask, {
                async afterTool(call) {
                    if (call.id === "slow") await hold;
                    if (call.id === "fast") setTimeout(release, 15);
                    return undefined;
                },
            }),
        ]);
        a.faux.setResponses([
            delegate("helper"),
            msg(
                [
                    { ...send("helper", "slow"), id: "slow" },
                    { ...send("helper", "fast"), id: "fast" },
                ],
                { stopReason: "toolUse" },
            ),
            msg("done"),
        ]);
        await a.start();
        await a.harness.close(ctx);
        await flush();
        const [b] = await listAgents(pool, id);
        const saved = await letters(b.sessionId);
        expect(saved.map((m) => (typeof m.body === "string" ? m.body : m.body.at(-1).text))).toEqual([
            "assignment helper",
            "fast",
            "slow",
        ]);
        expect(saved.every((m) => m.sender_id === id)).toBe(true);
        expect((await pool.query("SELECT id FROM pma_platform.turns WHERE session_id=$1", [b.sessionId])).rowCount).toBe(1);
    });

    it.each(["missing", "outside", "conflict"])("wakes the finished sender by system steer on %s", async (mode) => {
        const { create, open, flush } = setup(true);
        const id = randomUUID(),
            other = randomUUID();
        await create(id, "start");
        if (mode === "outside") await create(other, "private");
        const a = await open(id);
        const action =
            mode === "conflict"
                ? delegate("helper")
                : msg(send(other, "failed request", "followUp"), { stopReason: "toolUse" });
        a.faux.setResponses([...(mode === "conflict" ? [delegate("helper")] : []), action, msg("sender finished")]);
        await a.start();
        await a.harness.close(ctx);
        expect(await letters(id)).toHaveLength(1);
        await flush();
        const notices = (await letters(id)).filter((row) => row.source === "system");
        expect(notices).toEqual([expect.objectContaining({ mode: "steer", state: "pending", sender_id: "platform" })]);
        expect(notices[0].body).toContain(mode === "conflict" ? "assignment helper" : "failed request");
        expect((await letters(other)).filter((row) => row.source !== "user")).toEqual([]);
        expect(
            (await pool.query("SELECT state FROM pma_platform.turns WHERE session_id=$1 ORDER BY created_at", [id])).rows.map(
                (row) => row.state,
            ),
        ).toEqual(["completed", "queued"]);
        const again = await open(id);
        let received = "";
        again.faux.setResponses([
            ({ messages }) => {
                received = JSON.stringify(messages.at(-1));
                return msg("handled");
            },
        ]);
        await again.start();
        await again.harness.close(ctx);
        await flush();
        expect(received).toContain("System notice");
        expect((await letters(id)).filter((row) => row.source === "system")).toHaveLength(1);
    });

    it.each(["create", "send", "after"])("applies only the prefix before a writer fence at %s", async (cut) => {
        const { create, open, log, flush, leases } = setup(true);
        const id = randomUUID();
        await create(id, "delegate");
        const a = await open(id);
        a.faux.setResponses([delegate("child"), msg(send("child", "update"), { stopReason: "toolUse" }), msg("done")]);
        await a.start();
        await a.harness.close(ctx);
        const positions = log.flatMap(({ record }, i) =>
            record.kind === "commit" && record.writes.some((w) => w.type === "entry" && w.value.kind === "pi.tool-result")
                ? [i]
                : [],
        );
        expect(positions).toHaveLength(2);
        await leases.expire(a.lease);
        await pool.query("SELECT pma_platform.expire_turn_leases(128)");
        log.splice(cut === "create" ? positions[0] : positions[1] + Number(cut === "after"), 0, {
            offset: 0n,
            record: { kind: "fence", sessionId: id, epoch: "2" },
        });
        for (const [i, x] of log.entries()) log[i] = { ...x, offset: BigInt(i) };
        await flush();
        const children = await listAgents(pool, id);
        expect(children).toHaveLength(cut === "create" ? 0 : 1);
        if (children.length) expect(await letters(children[0].sessionId)).toHaveLength(cut === "send" ? 1 : 2);
        expect((await letters(id)).filter((m) => m.source === "system")).toHaveLength(0);
    });

    it("rolls back the child, delivery, return and cursor together on database failure", async () => {
        const { create, open, flush, writer } = setup(true);
        const id = randomUUID();
        await create(id, "go");
        const a = await open(id);
        a.faux.setResponses([
            delegate("helper"),
            msg(send("helper", "first"), { stopReason: "toolUse" }),
            msg(send("missing", "second"), { stopReason: "toolUse" }),
            msg("done"),
        ]);
        await a.start();
        await a.harness.close(ctx);
        await pool.query(`CREATE FUNCTION fail_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'injected write failure'; END $$;
            CREATE TRIGGER fail_receipt BEFORE INSERT ON pma_platform.user_or_agent_messages
            FOR EACH ROW WHEN (NEW.source='system') EXECUTE FUNCTION fail_receipt()`);
        await expect(flush()).rejects.toThrow();
        expect(await listAgents(pool, id)).toEqual([]);
        expect(await letters(id)).toHaveLength(1);
        expect((await pool.query("SELECT * FROM pi_durable.projection_offsets WHERE topic=$1", [writer.topic])).rowCount).toBe(
            0,
        );
        await pool.query("DROP TRIGGER fail_receipt ON pma_platform.user_or_agent_messages");
        await flush();
        const [child] = await listAgents(pool, id);
        expect(await letters(child.sessionId)).toHaveLength(2);
        expect((await letters(id)).filter((m) => m.source === "system")).toHaveLength(1);
    });

    it("delivers a system steer during the current run and keeps it out of user pending mail", async () => {
        const { create, open } = setup(false);
        const id = randomUUID();
        await create(id, "start");
        const a = await open(id);
        const seen: string[] = [];
        a.faux.setResponses([
            msg(send("missing", "please check"), { stopReason: "toolUse" }),
            ({ messages }) => {
                seen.push(JSON.stringify(messages.at(-1)));
                return msg("noticed");
            },
        ]);
        await a.start();
        await a.harness.close(ctx);
        expect(seen).toEqual([expect.stringContaining("Delivery failed")]);
        expect((await pool.query("SELECT state FROM pma_platform.turns")).rows).toEqual([{ state: "completed" }]);
        expect((await letters(id)).map((m) => [m.source, m.state])).toEqual([
            ["user", "handed_off"],
            ["system", "handed_off"],
        ]);
        expect(await mail.pendingUser(address(id), "u")).toEqual([]);
        await expect(mail.accept(address(id), { ...user("spoof"), source: "system" as "user" })).rejects.toThrow("source");
    });
});
