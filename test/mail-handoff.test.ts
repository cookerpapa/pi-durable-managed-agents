import { randomUUID } from "node:crypto";
import { fauxAssistantMessage, fauxToolCall } from "@earendil-works/pi-ai/providers/faux";
import { ROOT_CONVERSATION_ID, type Harness } from "@earendil-works/pi-durable";
import { Pool } from "pg";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
    createPlatformMailDelivery, migratePostgres, PlatformMailbox, PlatformTurns,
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
    beforeAll(async () => {
        pool = new Pool({ connectionString });
        await migratePostgres(pool);
    });
    afterAll(() => pool?.end());

    async function scenario(subagents = false) {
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
        async function open(lease: TurnClaim) {
            const storage = await KafkaSessionStorage.open(pool, writer, lease, new AbortController().signal);
            let harness: Harness;
            const delivery = createPlatformMailDelivery(mailbox, sessionId, () => harness, lease,
                undefined, undefined, undefined, storage.beginReservedDelivery.bind(storage));
            const opened = await openHarness(storage, {
                subagents, extensions: [delivery.extension], execute: async () => { executions++; return "ok"; },
            });
            harness = opened.harness;
            harness.observeCommits({ advance: delivery.observe, end() {} });
            return { ...opened, delivery, storage };
        }
        await turns.configure(target, { model: { provider: "pma-test", modelId: "faux-1" } });
        const first = await send("M1");
        const [a] = await leases.claimBatch(1, [], sessionId);
        const initial = await open(a);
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

    it.each(["branch", "fresh"])("reuses a %s child's settled receipt on parent recovery", async (mode) => {
        const { initial, start, records, takeover, flush, first, status } = await scenario(true);
        initial.faux.setResponses([
            fauxAssistantMessage(fauxToolCall("subagent", { task: "check", context: mode }), { stopReason: "toolUse" }),
            fauxAssistantMessage("child answer"), fauxAssistantMessage("parent answer"),
        ]);
        await start(initial);
        const cut = records.findIndex(({ record }) => record.kind === "commit" && record.writes.some(w =>
            w.type === "submission" && w.value.conversationId !== ROOT_CONVERSATION_ID && w.value.status === "done"));
        expect(cut).toBeGreaterThan(0);
        const next = await takeover(cut + 1);
        try {
            const requests: string[] = [];
            next.faux.setResponses([({ messages }) => {
                requests.push(JSON.stringify(messages.filter(m => m.role === "toolResult")));
                return fauxAssistantMessage("continued");
            }]);
            await start(next);
            expect(requests).toEqual([expect.stringContaining("child answer")]);
            const children = await next.storage.scanConversations({ ownerConversationId: ROOT_CONVERSATION_ID }, 2, undefined, context);
            expect(children.items).toHaveLength(1);
            const inputs = await next.storage.scanSubmissions({ conversationId: children.items[0].id }, 2, undefined, context);
            expect(inputs.items).toHaveLength(1);
            await flush();
            expect((await status(first))?.submissionStatus).toBe("done");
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

    it("adopts one steer after tools and the oldest remaining mail at yield while PG is behind", async () => {
        const { initial, start, first, send, status, claims, turn, flush } = await scenario();
        const { harness, faux, delivery } = initial;
        const follow = await send("M2");
        const steer = await send("M3", "steer");
        const last = await send("M4", "steer");
        const requests: string[][] = [];
        try {
            faux.setResponses([tool(), ...["two","three","four"].map((answer) => fauxAssistantMessage(answer))]
                .map((value) => ({ messages }) => {
                    requests.push(messages.flatMap((m) => m.role === "user" && typeof m.content === "string" ? [m.content] : []));
                    return value;
                }));
            await start(initial);
            for (let i = 0; i < 2; i++) {
                await delivery.deliverReserved(context);
                await harness.waitForIdle(context);
            }
            expect(requests).toEqual([["M1"], ["M1","M3"], ["M1","M3","M2"], ["M1","M3","M2","M4"]]);
            for (const mail of [first, follow, steer, last]) expect(await status(mail)).toMatchObject({ state: "sending" });
            await flush();
            for (const mail of [first, follow, steer, last]) expect(await status(mail)).toMatchObject({ submissionStatus: "done" });
            expect(await claims()).toEqual([{ id: turn, state: "completed" }]);
        } finally {
            await harness.close(context);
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

    it.each(["reserved", "queued", "placed"])("takes over a %s steer without repeating the tool or input", async (cut) => {
        const { initial, start, send, status, claims, records, turn, takeover, flush, executions } = await scenario();
        const second = await send("M2", "steer");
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
            expect(requests).toEqual([["M1","M2"], ["M1","M2","M3"]]);
            expect(executions()).toBe(1);
            expect((await status(second))?.submissionStatus).toBe("done");
            if (receipt?.submissionId) expect((await status(second))?.submissionId).toBe(receipt.submissionId);
            expect((await status(third))?.submissionStatus).toBe("done");
            expect(await claims()).toEqual([{ id: turn, state: "completed" }]);
        } finally {
            await replacement.harness.close(context);
        }
    });
});
