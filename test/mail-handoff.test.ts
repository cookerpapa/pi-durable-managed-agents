import { randomUUID } from "node:crypto";
import { fauxAssistantMessage, fauxToolCall } from "@earendil-works/pi-ai/providers/faux";
import { ROOT_CONVERSATION_ID, hook, ToolTask, type Harness, type HookRegistration } from "@earendil-works/pi-durable";
import { Pool } from "pg";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
    agentControl, createPlatformMailDelivery, listAgents, migratePostgres, PlatformMailbox, PlatformMailEntry, PlatformTurns,
    SessionLeases, type TurnClaim,
} from "../src/index.ts";
import { KafkaSessionStorage } from "../src/kafka-storage.ts";
import type { KafkaWriter } from "../src/kafka-writer.ts";
import { PartitionProjection, type ProjectionRecord } from "../src/postgres-projector.ts";
import { SessionQueries } from "../src/postgres.ts";
import { platformMailRequestId } from "../src/platform-mailbox.ts";
import { context, openHarness } from "./fixtures/harness.ts";

const connectionString = process.env.PMA_TEST_DATABASE_URL;
const tool = () => fauxAssistantMessage(fauxToolCall("echo", { text: "tool" }), { stopReason: "toolUse" });

describe.skipIf(!connectionString)("mail across Kafka ACK and PG projection", () => {
    let pool: Pool;
    const database = "pma_handoff_" + randomUUID().replaceAll("-", "");
    let admin: Pool;
    beforeAll(async () => {
        admin = new Pool({ connectionString });
        await admin.query("CREATE DATABASE " + database);
        const url = new URL(connectionString!);
        url.pathname = "/" + database;
        pool = new Pool({ connectionString: url.href });
        await migratePostgres(pool);
    });
    afterAll(async () => {
        await pool?.end();
        await admin.query("DROP DATABASE " + database);
        await admin.end();
    });

    async function scenario(subagents = false, secondModel = false, initialHooks?: HookRegistration[]) {
        const sessionId = randomUUID();
        const target = { sessionId, conversationId: ROOT_CONVERSATION_ID };
        const records: ProjectionRecord[] = [];
        const writer: KafkaWriter = {
            topic: randomUUID(),
            async publish(record) {
                const offset = BigInt(records.length);
                records.push({ offset, record });
                return { offset, partition: 0 };
            },
            async disconnect() {},
            async *readSession() { throw new Error("Unexpected draft"); },
        };
        const projector = new PartitionProjection(pool, writer.topic, 0, 0n);
        let projected = 0;
        async function flush(through = records.length) {
            await projector.apply(records.slice(projected, through));
            projected = through;
        }
        const mailbox = new PlatformMailbox(pool);
        const turns = new PlatformTurns(pool);
        const leases = new SessionLeases(pool, 30_000, undefined, writer.topic);
        const send = (content: string, mode: "steer" | "followUp" = "followUp") =>
            mailbox.accept(target, { source: "user", senderId: "alice", content, mode, requestKey: content });
        const status = ({ id }: { id: string }) => mailbox.status(target, id);
        const claims = async () => (await pool.query(
            "SELECT id, state FROM pma_platform.turns WHERE session_id=$1", [sessionId],
        )).rows;
        let executions = 0;
        async function open(lease: TurnClaim, hooks?: HookRegistration[]) {
            const storage = await KafkaSessionStorage.open(pool, writer, lease, new AbortController().signal);
            let harness: Harness;
            const delivery = createPlatformMailDelivery(mailbox, sessionId, () => harness, lease,
                undefined, undefined, undefined, storage.beginReservedDelivery.bind(storage), async () => (await turns.settings(target)) ?? {});
            const direct = agentControl(pool,lease);
            const opened = await openHarness(storage, {
                hooks,
                models: secondModel ? [{id:"faux-1"}, {id:"faux-2",reasoning:true}] : undefined,
                subagents: subagents ? {...direct,async submit(...args) {
                    if (args[1].cutSeq) await flush();
                    return direct.submit(...args);
                }} : undefined,
                extensions: [delivery.extension], execute: async () => { executions++; return "ok"; },
            });
            harness = opened.harness;
            harness.observeCommits({ advance: delivery.observe, end() {} });
            return { ...opened, delivery, storage };
        }
        await turns.configure(target, { model: { provider: "pma-test", modelId: "faux-1" } });
        const first = await send("M1");
        const [a] = await leases.claimBatch(1, [], sessionId);
        const initial = await open(a, initialHooks);
        const takeover = async (prefix: number) => {
            await initial.harness.close(context);
            // Keep only the writes which the first process managed to send.
            records.length = prefix;
            await flush();
            await leases.expire(a);
            await pool.query("SELECT pma_platform.expire_turn_leases(128)");
            await writer.publish({ kind: "fence", sessionId, epoch: "2" });
            await flush();
            const [b] = await leases.claimBatch(1, [], sessionId);
            expect(b).toMatchObject({ epoch: "2", turn: { id: a.turn.id } });
            return open(b);
        };
        const turn = a.turn.id;
        const start = async (worker: typeof initial) => {
            const busy = (await worker.harness.inspect(context)).tasks.length > 0;
            await worker.delivery.start(context, busy);
            worker.harness.resume();
            await worker.harness.waitForIdle(context);
        };
        return { sessionId, first, send, status, claims, records, initial, turn, start, flush, takeover, executions: () => executions };
    }

    it("resumes the in-flight model after a fence and switches only on the next independent input", async () => {
        const { sessionId, initial, start, send, records, takeover, flush, status, executions } = await scenario(false, true);
        initial.faux.setResponses([tool(), fauxAssistantMessage("not persisted")]);
        await start(initial);
        const cut = records.findIndex(({record}) => record.kind==="commit" &&
            record.writes.some(w=>w.type==="entry" && w.value.kind==="pi.tool-result"));
        expect(cut).toBeGreaterThan(0);
        await new PlatformTurns(pool).configure({ sessionId }, {
            model:{provider:"pma-test",modelId:"faux-2"},thinkingLevel:"high",instructions:"NEW PREFERENCE",
        });
        const next = await takeover(cut + 1);
        try {
            const steer = await send("M2", "steer");
            const follow = await send("M3", "followUp");
            const requests: unknown[] = [];
            next.faux.setResponses(["finish original", "use next settings"].map(text =>
                (request, options, _state, model) => {
                    requests.push([
                        model.id, options?.reasoning, JSON.stringify(request).includes("NEW PREFERENCE"),
                        request.messages.flatMap(m => m.role==="user" ? [m.content] : []),
                    ]);
                    return fauxAssistantMessage(text);
                }));
            await start(next);
            await next.delivery.deliverReserved(context);
            await next.harness.waitForIdle(context);
            await flush();
            expect(requests).toEqual([
                ["faux-1", undefined, false, ["M1","M2"]],
                ["faux-2", "high", true, ["M1","M2","M3"]],
            ]);
            expect(executions()).toBe(1);
            expect((await status(steer))?.submissionStatus).toBe("done");
            expect((await status(follow))?.submissionStatus).toBe("done");
        } finally { await next.harness.close(context); }
    });

    it.each(["waiting", "running"])("restores a %s generation's completed parallel tools in one batch", async (phase) => {
        const { initial, start, records, takeover, flush, executions, status, first } = await scenario();
        const tools = Array.from({ length: 12 }, (_, i) => ({
            ...fauxToolCall("echo", { text: String(i) }), id: "call_" + i,
        }));
        initial.faux.setResponses([fauxAssistantMessage(tools, { stopReason: "toolUse" }), fauxAssistantMessage("Done")]);
        await start(initial);
        const last = records.findLastIndex(({ record }) => record.kind === "commit"
            && record.writes.some(w => w.type === "entry" && w.value.kind === "pi.tool-result"));
        expect(last).toBeGreaterThan(0);
        const cut = last + (phase === "waiting" ? 1 : 2);
        const query = vi.spyOn(SessionQueries.prototype, "all");
        let replacement: typeof initial | undefined;
        try {
            replacement = await takeover(cut);
            let results = 0;
            replacement.faux.setResponses([({ messages }) => {
                results = messages.filter(m => m.role === "toolResult").length;
                return fauxAssistantMessage("Recovered");
            }]);
            await start(replacement);
            expect(results).toBe(12);
            expect(executions()).toBe(12);
            const reads = query.mock.calls.filter(([sql]) => /FROM pi_durable\.tasks\b/.test(sql));
            expect(reads).toHaveLength(2);
            expect(reads[1][1]).toHaveLength(12);
            await flush();
            expect(await status(first)).toMatchObject({ submissionStatus: "done" });
        } finally {
            query.mockRestore();
            await replacement?.harness.close(context);
        }
    });

    it("uses a reservation only for the current delivery and resolves a historical retry without a new run", async () => {
        const { initial, start, send, first, status, records, takeover, flush } = await scenario();
        const second = await send("M2");
        initial.faux.setResponses([fauxAssistantMessage("Answer one")]);
        await start(initial);
        const next = await takeover(records.length);
        const original = await status(first);
        const query = vi.spyOn(SessionQueries.prototype, "all");
        try {
            next.faux.setResponses([fauxAssistantMessage("Answer two")]);
            await start(next);
            const lookups = () => query.mock.calls.filter(([sql]) => sql.includes("FROM pi_durable.submissions"));
            expect(lookups()).toHaveLength(0);
            const at = records.length;
            const retry = await next.root.submit({
                type: "input", content: "M1", requestId: platformMailRequestId(first.id),
            }, context);
            expect(retry.id).toBe(original?.submissionId);
            expect(await retry.wait(context)).toMatchObject({ status: "done", entry: original?.entryId });
            expect(records).toHaveLength(at);
            expect(lookups()).toHaveLength(1);
            await flush();
            expect(await status(second)).toMatchObject({ submissionStatus: "done" });
        } finally {
            query.mockRestore();
            await next.harness.close(context);
        }
    });

    it.each(["branch", "fresh"])("recovers an acknowledged %s without posting the assignment twice", async mode => {
        const { sessionId, initial, start, records, takeover, flush, first, status } = await scenario(true);
        initial.faux.setResponses([
            fauxAssistantMessage(fauxToolCall("subagent", { task: "check", context: mode }), { stopReason: "toolUse" }),
            fauxAssistantMessage("parent answer"),
        ]);
        await start(initial);
        const cut = records.findIndex(({ record }) => record.kind === "commit" && record.writes.some(w =>
            w.type === "entry" && w.value.kind === "pi.tool-result"));
        expect(cut).toBeGreaterThan(0);
        const before = await listAgents(pool, sessionId);
        expect(before).toHaveLength(1);
        const next = await takeover(cut);
        try {
            const agents = await listAgents(pool, sessionId);
            expect(agents).toEqual(before);
            next.faux.setResponses([fauxAssistantMessage("continued")]);
            await start(next);
            await flush();
            expect(await listAgents(pool, sessionId)).toEqual(agents);
            const child = agents[0];
            const result = (await next.root.entries({}, 30, undefined, context)).items.find(
                entry => entry.kind === "pi.tool-result",
            );
            expect(result?.model?.[0]).toMatchObject({
                role: "toolResult", isError: false, details: { sessionId: child.sessionId },
            });
            expect(child.forkEntryId !== null).toBe(mode === "branch");
            expect((await pool.query("SELECT source,state FROM pma_platform.user_or_agent_messages WHERE session_id=$1",
                [child.sessionId])).rows).toEqual([{ source: "agent", state: "pending" }]);
            expect((await status(first))?.submissionStatus).toBe("done");
        } finally {
            await next.harness.close(context);
        }
    });

    it.each(["handoff", "stop"])(
        "preserves order across %s between a plan change and its result",
        async (mode) => {
            let paused = false;
            const { initial, start, takeover, records, flush, sessionId, turn } = await scenario(true, false, [
                hook(ToolTask, {
                    async afterTool(c, result, _api, ctx) {
                        if (c.id === "pause" && !result.isError) {
                            paused = true;
                            await new Promise<void>((resolve) =>
                                ctx.abortSignal!.addEventListener("abort", () => resolve(), { once: true }),
                            );
                        }
                        return undefined;
                    },
                }),
            ]);
            const plan = async () =>
                (
                    await pool.query("SELECT id,paused FROM pma_platform.schedules WHERE session_id=$1", [
                        sessionId,
                    ])
                ).rows;
            initial.faux.setResponses([
                fauxAssistantMessage(
                    fauxToolCall("schedule", {
                        action: "create",
                        name: "check",
                        message: "verify",
                        after: "30m",
                    }),
                    { stopReason: "toolUse" },
                ),
                fauxAssistantMessage(
                    [
                        { ...fauxToolCall("schedule", { action: "pause", name: "check" }), id: "pause" },
                        { ...fauxToolCall("schedule", { action: "resume", name: "check" }), id: "resume" },
                        { ...fauxToolCall("schedule", { action: "list" }), id: "list" },
                    ],
                    { stopReason: "toolUse" },
                ),
            ]);
            await initial.delivery.start(context, false);
            initial.harness.resume();
            await expect.poll(() => paused).toBe(true);
            const before = await plan();
            expect(before).toEqual([{ id: expect.any(String), paused: true }]);
            if (mode === "stop") {
                await new PlatformTurns(pool).requestStop(sessionId, turn);
                await initial.root.abort(context, { background: true });
                await initial.harness.close(context);
                await flush();
                expect(await plan()).toEqual(before);
                return;
            }
            const next = await takeover(records.length);
            try {
                next.faux.setResponses([fauxAssistantMessage("continued")]);
                await start(next);
                await flush();
                expect(await plan()).toEqual([{ id: before[0].id, paused: false }]);
                const history = (await next.root.entries({ order: "ascending" }, 50, undefined, context)).items;
                const results = history.flatMap((e) => e.model ?? []).filter((m) => m.role === "toolResult");
                expect(results.slice(1).map((m) => m.toolCallId)).toEqual(["pause", "resume", "list"]);
                expect(results.every((m) => !m.isError)).toBe(true);
                const list = results.at(-1)!.content[0];
                expect(list.type === "text" && JSON.parse(list.text)).toMatchObject(await plan());
            } finally {
                await next.harness.close(context);
            }
        },
    );

    it("replays the original reminder receipt and absolute instant after a handoff", async () => {
        const { sessionId, initial, start, records, takeover, flush } = await scenario(true);
        initial.faux.setResponses([
            fauxAssistantMessage(
                fauxToolCall("schedule", {
                    action: "create",
                    name: "deploy",
                    after: "30m",
                    message: "verify deploy",
                }),
                { stopReason: "toolUse" },
            ),
            fauxAssistantMessage("later"),
        ]);
        await start(initial);
        const lookup = async () =>
            (
                await pool.query("SELECT id,next_fire_at FROM pma_platform.schedules WHERE session_id=$1", [
                    sessionId,
                ])
            ).rows;
        const plans = await lookup();
        expect(plans).toHaveLength(1);
        const cut = records.findIndex(
            ({ record }) =>
                record.kind === "commit" &&
                record.writes.some((w) => w.type === "entry" && w.value.kind === "pi.tool-result"),
        );
        expect(cut).toBeGreaterThan(0);
        const next = await takeover(cut);
        try {
            const op = (
                await pool.query(
                    `SELECT record::json#>>'{memos,pma.operation,fireAt}' AS due FROM pi_durable.tasks
                WHERE session_id=$1 AND kind='"pi.tool"'`,
                    [sessionId],
                )
            ).rows[0];
            expect(op.due).toBe(plans[0].next_fire_at.toISOString());
            next.faux.setResponses([fauxAssistantMessage("confirmed")]);
            await start(next);
            await flush();
            expect(await lookup()).toEqual(plans);
            const result = (await next.root.entries({}, 30, undefined, context)).items.find(
                (e) => e.kind === "pi.tool-result",
            );
            expect(result?.model?.[0]).toMatchObject({ role: "toolResult", isError: false });
            expect(JSON.stringify(result)).toContain(plans[0].id);
            expect(
                (await pool.query("SELECT FROM pma_platform.tool_operations WHERE session_id=$1", [sessionId]))
                    .rowCount,
            ).toBe(0);
        } finally {
            await next.harness.close(context);
        }
    });

    it("holds the original lease through a sleeping model retry even if compaction finishes", async () => {
        const { sessionId, initial, start, records, flush, claims, turn } = await scenario();
        initial.faux.setResponses([
            fauxAssistantMessage("temporary", { stopReason: "error", errorMessage: "429 Too Many Requests" }),
            fauxAssistantMessage("recovered"),
        ]);
        try {
            await start(initial);
            const sleeping = records.findIndex(({ record }) => record.kind === "commit" &&
                record.writes.some((write) => write.type === "task" && write.value.state.status === "sleeping"));
            expect(sleeping).toBeGreaterThan(0);
            await flush(sleeping + 1);
            const client = await pool.connect();
            try {
                await client.query("BEGIN");
                await client.query(`
                    INSERT INTO pi_durable.tasks(session_id,id,conversation_id,kind,status,abort_requested,background,record)
                    VALUES ($1,1000,1,'"pi.compaction"','terminal',false,true,'{}')
                `, [sessionId]);
                await client.query("SET CONSTRAINTS ALL IMMEDIATE");
                expect((await client.query(
                    "SELECT state,lease_id IS NOT NULL AS leased FROM pma_platform.turns WHERE id=$1", [turn],
                )).rows).toEqual([{ state: "running", leased: true }]);
            } finally {
                await client.query("ROLLBACK");
                client.release();
            }
            await flush();
            expect(await claims()).toEqual([{ id: turn, state: "completed" }]);
        } finally {
            await initial.harness.close(context);
        }
    }, 12_000);

    it("adopts all steers after tools and one follow-up at yield while PG is behind", async () => {
        const { initial, start, first, send, status, claims, turn, flush } = await scenario();
        const { harness, faux, delivery } = initial;
        const follow = await send("M2");
        const steer = await send("M3", "steer");
        const last = await send("M4", "steer");
        const requests: string[][] = [];
        try {
            faux.setResponses([tool(), ...["two","three"].map((answer) => fauxAssistantMessage(answer))]
                .map((value) => ({ messages }) => {
                    requests.push(messages.flatMap((m) => m.role === "user" && typeof m.content === "string" ? [m.content] : []));
                    return value;
                }));
            await start(initial);
            await delivery.deliverReserved(context);
            await harness.waitForIdle(context);
            expect(requests).toEqual([["M1"], ["M1","M3","M4"], ["M1","M3","M4","M2"]]);
            for (const mail of [first, follow, steer, last]) expect(await status(mail)).toMatchObject({ state: "sending" });
            await flush();
            for (const mail of [first, follow, steer, last]) expect(await status(mail)).toMatchObject({ submissionStatus: "done" });
            expect(await claims()).toEqual([{ id: turn, state: "completed" }]);
        } finally {
            await harness.close(context);
        }
    });

    it.each(["before", "after"])("keeps one ordered yield batch across a crash %s its placement", async cut => {
        const { initial, start, send, status, records, takeover, flush, claims, turn } = await scenario();
        const batch = [await send("S1", "steer"), await send("F1"), await send("S2", "steer"), await send("S3", "steer")];
        const remaining = await send("F2");
        initial.faux.setResponses([fauxAssistantMessage("A0"), fauxAssistantMessage("A1")]);
        await start(initial);
        const at = records.length;
        for (const mail of batch) expect(await status(mail)).toMatchObject({ state: "sending" });
        expect(await status(remaining)).toMatchObject({ state: "pending" });
        if (cut === "after") {
            await initial.delivery.deliverReserved(context);
            await initial.harness.waitForIdle(context);
            const placement = records[at].record;
            expect(placement.kind === "commit" && placement.writes.filter(w => w.type === "submission")).toHaveLength(4);
        }
        const next = await takeover(at + Number(cut === "after"));
        const requests: string[][] = [];
        try {
            next.faux.setResponses(["A1", "A2"].map(text => ({ messages }) => {
                requests.push(messages.flatMap(m => m.role === "user" && typeof m.content === "string" ? [m.content] : []));
                return fauxAssistantMessage(text);
            }));
            await start(next);
            await next.delivery.deliverReserved(context);
            await next.harness.waitForIdle(context);
            expect(requests).toEqual([["M1","S1","F1","S2","S3"], ["M1","S1","F1","S2","S3","F2"]]);
            await flush();
            const receipts = await Promise.all([...batch, remaining].map(status));
            expect(receipts.every(r => r?.submissionStatus === "done")).toBe(true);
            expect(new Set(receipts.map(r => r?.entryId)).size).toBe(5);
            expect(await claims()).toEqual([{ id: turn, state: "completed" }]);
        } finally {
            await next.harness.close(context);
        }
    });

    it.each(["before", "after"])("reclaims a follow-up when the owner dies %s the answer commit", async (cut) => {
        const { initial, start, first, send, status, claims, records, turn, takeover, flush } = await scenario();
        const second = await send("M2");
        initial.faux.setResponses([fauxAssistantMessage("Initial answer")]);
        await start(initial);
        expect(records.some(({ record }) => record.kind === "commit" && record.writes.some(
            (w) => w.type === "submission" && w.value.status === "queued",
        ))).toBe(false);
        const replacement = await takeover(records.length - (cut === "before" ? 1 : 0));
        try {
            expect(await status(second)).toMatchObject({ state: "sending", submissionId: undefined });
            const failure = fauxAssistantMessage("Bad request", { stopReason: "error", errorMessage: "bad\u0000data" });
            replacement.faux.setResponses([...(cut === "before" ? [failure] : []), fauxAssistantMessage("Second answer")]);
            await start(replacement);
            await flush();
            if (cut === "before") {
                expect(await claims()).toEqual([{ id: turn, state: "running" }]);
                await replacement.delivery.deliverReserved(context);
                await replacement.harness.waitForIdle(context);
                await flush();
            }
            expect(await status(first)).toMatchObject({ submissionStatus: cut === "before" ? "unanswered" : "done" });
            expect(await status(second)).toMatchObject({ submissionStatus: "done", entryId: expect.any(Number) });
            expect(await claims()).toEqual([{ id: turn, state: "completed" }]);
        } finally {
            await replacement.harness.close(context);
        }
    });

    it.each(["reserved", "queued", "placed"])("takes over a %s steer batch without repeating the tool or inputs", async (cut) => {
        const { first, initial, start, send, status, claims, records, turn, takeover, flush, executions } = await scenario();
        const second = await send("M2", "steer");
        const paired = await send("M2b", "steer");
        initial.faux.setResponses([tool(), fauxAssistantMessage("Done")]);
        await start(initial);
        const queued = records.findIndex(({ record }) => record.kind === "commit" && record.writes.some(
            (w) => w.type === "submission" && w.value.status === "queued",
        ));
        expect(queued).toBeGreaterThan(0);
        const replacement = await takeover(queued + ["reserved", "queued", "placed"].indexOf(cut));
        try {
            const receipt = await status(second);
            if (cut !== "placed") expect(receipt).toMatchObject({ state: "sending", entryId: undefined });
            if (cut === "queued") expect(receipt?.submissionStatus).toBe("queued");
            const third = await send("M3", "steer");
            const requests: string[][] = [];
            replacement.faux.setResponses([1,2].map(() => ({ messages }) => {
                requests.push(messages.flatMap((m) => m.role === "user" && typeof m.content === "string" ? [m.content] : []));
                return fauxAssistantMessage("Recovered");
            }));
            await start(replacement);
            await replacement.delivery.deliverReserved(context);
            await replacement.harness.waitForIdle(context);
            await flush();
            expect(requests).toEqual([["M1","M2","M2b"], ["M1","M2","M2b","M3"]]);
            const history = await replacement.root.entries({ order: "ascending" }, 50, undefined, context);
            expect(history.items.filter(PlatformMailEntry.is).map(e => e.data.messageId))
                .toEqual([first.id, second.id, paired.id, third.id]);
            expect(executions()).toBe(1);
            expect((await status(paired))?.submissionStatus).toBe("done");
            expect((await status(second))?.submissionStatus).toBe("done");
            if (receipt?.submissionId) expect((await status(second))?.submissionId).toBe(receipt.submissionId);
            expect((await status(third))?.submissionStatus).toBe("done");
            expect(await claims()).toEqual([{ id: turn, state: "completed" }]);
        } finally {
            await replacement.harness.close(context);
        }
    });
});
