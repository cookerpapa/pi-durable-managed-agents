import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { Pool } from "pg";
import { BACKGROUND_CONTEXT as context } from "@earendil-works/chord/context";
import {
    ROOT_CONVERSATION_ID, UserEntry, type ConversationId, type Cursor, type DocumentId, type EntryId,
    type StorageWrite, type SubmissionId, type TaskId,
} from "@earendil-works/pi-durable";
import { openNodeSqliteStorage } from "@earendil-works/pi-durable/storage/sqlite/node";
import { commitWrites, registerStorageConformance } from "@earendil-works/pi-durable/testing";
import { KafkaSessionStorage } from "../src/kafka-storage.ts";
import type { KafkaWriter } from "../src/kafka-writer.ts";
import { migratePostgres, PostgresStorage, SessionLeaseLost, type SessionLease } from "../src/index.ts";
import { SessionQueries } from "../src/postgres.ts";
import { PartitionProjection, type ProjectionRecord } from "../src/postgres-projector.ts";
import { EntryHistoryCache } from "../src/entry-history-cache.ts";
import { openHarness } from "./fixtures/harness.ts";

registerStorageConformance({ describe, it, expect }, "native SQLite", async (use) => {
    const storage = await openNodeSqliteStorage(":memory:");
    try {
        await use(storage);
    } finally {
        await storage.close(context);
    }
});

const connectionString = process.env.PMA_TEST_DATABASE_URL;
describe.skipIf(!connectionString)("PostgreSQL", () => {
    let pool: Pool;

    beforeAll(async () => {
        pool = new Pool({ connectionString });
        await migratePostgres(pool);
    });
    afterAll(() => pool?.end());

    async function withKafkaStorage(
        use: (storage: KafkaSessionStorage, lease: SessionLease, writer: KafkaWriter) => Promise<void>,
        publish: KafkaWriter["publish"] = async () => ({ offset: 0n, partition: 0 }),
        expectedFailure?: Error,
    ) {
        const sessionId = randomUUID(), leaseId = randomUUID(), topic = randomUUID();
        await pool.query(`
            WITH f AS (INSERT INTO pma_platform.session_fencing (session_id,storage_binding) VALUES ($1,$3)),
                 s AS (INSERT INTO pi_durable.sessions (session_id) VALUES ($1))
            INSERT INTO pma_platform.turns (id,session_id,state,lease_id,lease_until)
            VALUES (gen_random_uuid(),$1,'running',$2,clock_timestamp()+interval '5 minutes')
        `, [sessionId, leaseId,"kafka:"+topic]);
        const lease = { sessionId, leaseId, epoch: "1" };
        const writer = { topic, publish, async disconnect() {}, async *readSession() {} };
        const storage = await KafkaSessionStorage.open(pool, writer, lease, new AbortController().signal);
        try {
            await use(storage, lease, writer);
        } finally {
            await pool.query("DELETE FROM pma_platform.turns WHERE session_id=$1", [sessionId]);
            if (expectedFailure) await expect(storage.close(context)).rejects.toBe(expectedFailure);
            else await storage.close(context);
        }
    }

    registerStorageConformance({ describe, it, expect }, "Kafka storage contract", withKafkaStorage);

    const note = (id: number): StorageWrite[] => [{
        type: "entry", value: { id: id as EntryId, conversationId: ROOT_CONVERSATION_ID, kind: "test.note", data: id },
    }];

    const root = ROOT_CONVERSATION_ID;
    const marker = (id: number, head: number): StorageWrite => ({
        type: "entry", value: { id: id as EntryId, conversationId: root, kind: "test.marker", head: head as EntryId },
    });

    async function withHistory(
        run: (store: KafkaSessionStorage, flush: () => Promise<void>, lease: SessionLease) => Promise<void>,
        work: StorageWrite[] = [],
    ) {
        const pending: ProjectionRecord[] = [];
        let offset = 0n;
        await withKafkaStorage(async (first, lease, writer) => {
            const projection = new PartitionProjection(pool, writer.topic, 0, 0n);
            const flush = () => projection.apply(pending.splice(0));
            await commitWrites(first, [
                { type: "conversation", value: { id: root } },
                { type: "entry", value: { id: 2 as EntryId, conversationId: root, kind: "test.old", data: "x".repeat(200_000) } },
                ...note(4), marker(5, 4), ...note(7), ...work,
            ], context);
            await first.close(context);
            await flush();
            const query = vi.spyOn(SessionQueries.prototype, "all");
            let store: KafkaSessionStorage | undefined;
            try {
                store = await KafkaSessionStorage.open(pool, writer, lease, new AbortController().signal);
                expect(query.mock.calls.some(([sql]) => sql.includes("pi_durable.entries"))).toBe(false);
                await run(store, flush, lease);
            } finally {
                query.mockRestore();
                await store?.close(context);
            }
        }, async (record) => {
            pending.push({ record, offset });
            return { partition: 0, offset: offset++ };
        });
    }

    it("loads only requested history and charges each fetched Entry once to the idle budget", () =>
        withHistory(async (store) => {
            const marker = await store.findLatestHeadMarker(root, undefined, context);
            expect(marker).toMatchObject({ id: 5, head: 4 });
            const range = await store.scanEntries({ conversationId: root, minEntryId: marker!.head }, 256, undefined, context);
            expect(range.items.map(e => e.id)).toEqual([7, 5, 4]);
            expect(store.estimatedBytes).toBeLessThan(100_000);
            expect((await store.entry(2 as EntryId, context))?.commitSeq).toBe(1);
            const charged = store.estimatedBytes;
            expect(charged).toBeGreaterThan(600_000);
            await store.scanEntries({ conversationId: root }, 10, undefined, context);
            expect(store.estimatedBytes).toBe(charged);
        }));

    it("keeps branch cutoffs and page cursors stable as the Projector catches up", () =>
        withHistory(async (store, flush) => {
            const child = 9 as ConversationId, grandchild = 12 as ConversationId, earlier = 14 as ConversationId;
            await commitWrites(store, [
                ...note(8),
                { type: "conversation", value: { id: child, parent: { conversationId: root, at: 8 as EntryId } } },
                marker(10, 8),
                { type: "entry", value: { id: 11 as EntryId, conversationId: child, kind: "test.child" } },
                { type: "conversation", value: { id: grandchild, parent: { conversationId: child, at: 11 as EntryId } } },
                { type: "entry", value: { id: 13 as EntryId, conversationId: grandchild, kind: "test.leaf" } },
                { type: "conversation", value: { id: earlier, parent: { conversationId: root, at: 4 as EntryId } } },
            ], context);
            const check = async () => {
                expect((await store.findLatestHeadMarker(root, undefined, context))?.id).toBe(10);
                expect((await store.findLatestHeadMarker(root, 9 as EntryId, context))?.id).toBe(5);
                expect((await store.findLatestHeadMarker(grandchild, undefined, context))?.id).toBe(5);
                expect(await store.findLatestHeadMarker(earlier, undefined, context)).toBeUndefined();
                expect(await store.entry(earlier, 7 as EntryId, context)).toBeUndefined();
                expect((await store.scanEntries({ conversationId: earlier }, 4, undefined, context)).items.map(e => e.id))
                    .toEqual([4, 2]);
                expect(await store.entry(grandchild, 10 as EntryId, context)).toBeUndefined();
                expect((await store.entry(grandchild, 4 as EntryId, context))?.commitSeq).toBe(1);
                expect((await store.entry(grandchild, 8 as EntryId, context))?.commitSeq).toBe(2);
                for (const order of ["ascending", "descending"] as const) {
                    let cursor: Cursor | undefined;
                    const ids = [];
                    do {
                        const page = await store.scanEntries({ conversationId: grandchild, minEntryId: 4 as EntryId,
                            order: cursor ? undefined : order }, 2, cursor, context);
                        ids.push(...page.items.map(e => e.id));
                        cursor = page.next;
                    } while (cursor);
                    expect(ids).toEqual(order === "ascending" ? [4, 5, 7, 8, 11, 13] : [13, 11, 8, 7, 5, 4]);
                }
            };
            await check();
            await flush();
            await check();
        }));

    it("merges historical settlements and live IDs in either order, including across projection", async () => {
        const child = 8 as ConversationId;
        const task = (id: number, live = false): StorageWrite => ({ type: "task", value: {
            id: id as TaskId<null>, conversationId: root, kind: "test.job", version: 1,
            input: id === 9 ? "x".repeat(100_000) : {}, background: id === 10, abortRequested: false,
            ...(live ? { state: { status: "pending", checkpoint: {} } } as const
                : { state: { status: "terminal", outcome: { status: "completed", result: null } } } as const),
        } });
        const receipt = (id: number, live = false): StorageWrite => ({ type: "submission", value: {
            id: id as SubmissionId, type: "input", conversationId: id === 16 ? child : root,
            requestId: id === 16 ? "m13" : "m" + id,
            ...(live ? { status: "placed" as const, entry: 4 as EntryId }
                : { status: "unanswered" as const, reason: "stopped", detail: id === 13 ? "y".repeat(100_000) : null }),
        } });
        await withHistory(async (store, flush) => {
            const before = store.estimatedBytes;
            expect(before).toBeLessThan(100_000);
            expect((await store.task(9 as TaskId, context))?.state.status).toBe("terminal");
            const old = await store.submissionByRequest(root, "m13", context);
            expect(old?.id).toBe(13);
            expect(await store.submission(13 as SubmissionId, context)).toEqual(old);
            expect((await store.submissionByRequest(child, "m13", context))?.id).toBe(16);
            const loaded = store.estimatedBytes;
            expect(loaded - before).toBeGreaterThan(600_000);
            await store.task(9 as TaskId, context);
            await store.submission(13 as SubmissionId, context);
            expect(store.estimatedBytes).toBe(loaded);
            await commitWrites(store, [task(10), receipt(14), task(17), receipt(18)], context);
            const check = async () => {
                expect((await store.submissionByRequest(root, "m14", context))?.status).toBe("unanswered");
                expect((await store.task(10 as TaskId, context))?.state.status).toBe("terminal");
                expect((await store.scanTasks({ status: "pending" }, 5, undefined, context)).items.map(t => t.id)).toEqual([12]);
                expect((await store.scanTasks({ background: true }, 5, undefined, context)).items.map(t => t.id)).toEqual([10]);
                for (const order of ["ascending", "descending"] as const) {
                    let cursor: Cursor | undefined;
                    const jobs = [], inputs = [];
                    do {
                        const result = await store.scanTasks({ kind: "test.job", status: "terminal", abortRequested: false,
                            order: cursor ? undefined : order }, 2, cursor, context);
                        jobs.push(...result.items.map(t => t.id));
                        cursor = result.next;
                    } while (cursor);
                    do {
                        const result = await store.scanSubmissions({ conversationId: root, status: "unanswered",
                            order: cursor ? undefined : order }, 2, cursor, context);
                        inputs.push(...result.items.map(t => t.id));
                        cursor = result.next;
                    } while (cursor);
                    expect(jobs).toEqual(order === "ascending" ? [9, 10, 11, 17] : [17, 11, 10, 9]);
                    expect(inputs).toEqual(order === "ascending" ? [13, 14, 15, 18] : [18, 15, 14, 13]);
                }
            };
            await check();
            await flush();
            await check();
        }, [{ type: "conversation", value: { id: child } }, task(9), task(10, true), task(11), task(12, true),
            receipt(13), receipt(14, true), receipt(15), receipt(16)]);
    });

    it("keeps the original history split when the same storage takes another Turn", () =>
        withHistory(async (store, flush, lease) => {
            const lookup = () => store.submissionByRequest(root, "platform-mail:test", context);
            const query = vi.mocked(SessionQueries.prototype.all);
            const lookups = () => query.mock.calls.filter(([sql]) => sql.includes("request_id")).length;
            const end = store.beginReservedDelivery(lease, root, "platform-mail:test");
            expect(await lookup()).toBeUndefined();
            expect(lookups()).toBe(0);
            end();
            expect(await lookup()).toBeUndefined();
            expect(lookups()).toBe(1);
            store.beginReservedDelivery(lease, root, "platform-mail:test");
            await commitWrites(store, note(8), context);
            await flush();
            expect(await store.park(lease)).toBe(true);
            const { rows: [metadata] } = await pool.query(
                "SELECT next_seq FROM pi_durable.sessions WHERE session_id=$1", [lease.sessionId],
            );
            const next = {
                ...lease, leaseId: randomUUID(), agentPath: "main", projectedNextSeq: metadata.next_seq,
                turn: { id: randomUUID(), sessionId: lease.sessionId, state: "running" as const,
                    model: { provider: "pma-test", modelId: "faux-1" }, workspace: null },
            };
            expect(store.rebind(next, new AbortController().signal)).toBe(true);
            expect(await lookup()).toBeUndefined();
            expect(lookups()).toBe(2);
            expect(() => store.beginReservedDelivery(lease, root, "platform-mail:test")).toThrow();
            const id = await store.mintId<EntryId>();
            expect(id).toBe(9);
            await commitWrites(store, note(id), context);
            const scan = () => store.scanEntries({ conversationId: root, minEntryId: 7 as EntryId }, 5, undefined, context);
            expect((await scan()).items.map(e => e.id)).toEqual([9, 8, 7]);
            await flush();
            expect((await scan()).items.map(e => e.id)).toEqual([9, 8, 7]);
        }));

    it("rejects allocations in the old ID range before sending, including gaps and cross-type reuse", () =>
        withHistory(async (store, flush) => {
            const receipts: number[] = [];
            const outcome = await store.commit([note(8), note(2), note(9)], (_, seq) => receipts.push(seq), context);
            expect(outcome).toMatchObject({ kind: "refused", stored: 1 });
            expect(receipts).toEqual([2]);
            await expect(commitWrites(store, note(3), context)).rejects.toThrow();
            await expect(commitWrites(store, [{ type: "task", value: {
                id: 4 as TaskId<null>, conversationId: root, kind: "test.task", version: 1, input: {},
                background: false, abortRequested: false, state: { status: "pending", checkpoint: {} },
            } }], context)).rejects.toThrow();
            expect(await commitWrites(store, note(9), context)).toBe(3);
            await flush();
        }));

    it("receipts only acknowledged Kafka batches and retires the writer after an uncertain send", async () => {
        const receipts: number[][] = [];
        const failure = new Error("ACK lost");
        let sent = 0;
        await withKafkaStorage(async (storage) => {
            const receive = (index: number, seq: number) => receipts.push([index, seq]);
            await expect(storage.commit([note(2), note(3), note(4)], receive, context)).rejects.toBe(failure);
            await expect(storage.commit([note(5)], receive, context)).rejects.toBe(failure);
            expect(await storage.entry(2 as EntryId, context)).toBeDefined();
            expect(await storage.entry(3 as EntryId, context)).toBeUndefined();
        }, async () => {
            if (++sent === 2) throw failure;
            return { offset: 0n, partition: 0 };
        }, failure);
        expect(sent).toBe(2);
        expect(receipts).toEqual([[0, 1]]);
    });

    it("does not receipt a PG prefix on an unexpected statement failure", async () => {
        const sessionId = randomUUID();
        const storage = await PostgresStorage.open(pool, sessionId);
        try {
            // A physical conflict outside Durable's record ID checks forces an SQL error in batch two.
            await pool.query("INSERT INTO pi_durable.entries VALUES ($1,3,1,NULL,1,'{}')", [sessionId]);
            const receipts: number[] = [];
            await expect(storage.commit([note(2), note(3)], (_, seq) => receipts.push(seq), context))
                .rejects.toMatchObject({ code: "23505" });
            expect(receipts).toEqual([]);
            expect(await storage.entry(2 as EntryId, context)).toBeUndefined();
        } finally {
            await storage.close(context);
        }
    });

    registerStorageConformance({ describe, it, expect }, "native storage contract", async (use) => {
        const storage = await PostgresStorage.open(pool, randomUUID());
        try {
            await use(storage);
        } finally {
            await storage.close(context);
        }
    });

    it("assigns independent IDs and commit sequences to two Sessions", async () => {
        const left = await PostgresStorage.open(pool, randomUUID());
        const right = await PostgresStorage.open(pool, randomUUID());
        try {
            const results = await Promise.all([left, right].map(async (store, index) => {
                const id = await store.mintId<EntryId>();
                const seq = await commitWrites(store, [
                    { type: "conversation", value: { id: ROOT_CONVERSATION_ID } },
                    { type: "entry", value: { id, conversationId: ROOT_CONVERSATION_ID, kind: "test.note", data: index } },
                ], context);
                return { id, seq };
            }));
            expect(results[0]).toEqual(results[1]);
            expect((await left.entry(results[0].id, context))?.entry.data).toBe(0);
            expect((await right.entry(results[1].id, context))?.entry.data).toBe(1);
        } finally {
            await Promise.all([left.close(context), right.close(context)]);
        }
    });

    it("reuses committed bodies on reopen while preserving reset and Fork visibility", async () => {
        const sessionId = randomUUID();
        const cache = new EntryHistoryCache(512 * 1024);
        const first = await openHarness(await PostgresStorage.open(pool, sessionId, undefined, cache));
        const a = "Inherited " + "a".repeat(20_000);
        let childId: Parameters<typeof first.harness.conversation>[0];
        try {
            const entries = await first.root.commit(async (tx) => {
                const written = [];
                for (const content of [a, "Before branch", "Beyond branch"]) {
                    written.push(await tx.appendEntry(UserEntry, first.root.id, {
                        model: [{ role: "user", content, timestamp: 1 }],
                    }));
                }
                return written;
            }, context);
            const child = await first.root.fork(entries[1].id, { ownership: { kind: "ownerless" } }, context);
            childId = child.id;
            await child.commit((tx) => tx.appendEntry(UserEntry, child.id, {
                model: [{ role: "user", content: "Child only", timestamp: 2 }],
            }), context);
            await first.root.reset("New root", context);
        } finally {
            await first.harness.close(context);
        }
        cache.keep(sessionId);

        async function read(reuse?: EntryHistoryCache) {
            const { harness, root } = await openHarness(await PostgresStorage.open(pool, sessionId, undefined, reuse));
            try {
                const child = (await harness.conversation(childId, context))!;
                return [(await root.context(context)).messages, (await child.context(context)).messages];
            } finally {
                await harness.close(context);
            }
        }

        const cold = await read();
        cache.begin(sessionId);
        expect(await read(cache)).toEqual(cold);
        expect(cold.map((messages) => messages.map((message) => message.content))).toEqual([
            ["New root"], [a, "Before branch", "Child only"],
        ]);
        expect(cache.stats.savedBytes).toBeGreaterThan(Buffer.byteLength(a));
    });

    it("rejects a stale writer and rolls back a failed batch without consuming a sequence", async () => {
        const sessionId = randomUUID();
        const first = await PostgresStorage.open(pool, sessionId);
        const stale = await PostgresStorage.open(pool, sessionId);
        try {
            await commitWrites(first, [{ type: "conversation", value: { id: ROOT_CONVERSATION_ID } }], context);
            await expect(commitWrites(stale, [], context)).rejects.toThrow("advanced this Session");
            const id = await first.mintId<EntryId>();
            const entry = { type: "entry" as const, value: {
                id, conversationId: ROOT_CONVERSATION_ID, kind: "test.note",
            } };
            // A fork-copy failure is discovered after entry writes inside the transaction.
            const invalid = { type: "document.copy" as const, record: {
                id: await first.mintId<import("@earendil-works/pi-durable").DocumentId>(),
                scope: { kind: "conversation" as const, conversationId: ROOT_CONVERSATION_ID },
                kind: "test.doc", history: "rewindable" as const, fork: "asOf" as const,
            } };
            await expect(commitWrites(first, [entry, {
                ...invalid,
                source: {
                    id: await first.mintId<import("@earendil-works/pi-durable").DocumentId>(),
                    at: "current",
                },
            }], context)).rejects.toThrow("Document copy");
            expect(await first.entry(id, context)).toBeUndefined();
            expect(await commitWrites(first, [entry], context)).toBe(2);
        } finally {
            await Promise.all([first.close(context), stale.close(context)]);
        }
    });

    it("commits a single document delta with the same sequence and lease checks as a mixed batch", async () => {
        const sessionId = randomUUID();
        const first = await PostgresStorage.open(pool, sessionId);
        try {
            const id = await first.mintId<DocumentId>();
            await commitWrites(first, [{
                type: "document.create",
                record: { id, scope: { kind: "session" }, kind: "test.live" },
                content: { kind: "base", version: 1, value: { text: "" } },
            }], context);

            const stale = await PostgresStorage.open(pool, sessionId);
            const delta: StorageWrite = {
                type: "document.change", id,
                content: { kind: "delta", version: 1, ops: [["s", ["text"], "draft"]] },
            };
            try {
                await expect(commitWrites(first, [{
                    ...delta, content: { ...delta.content, version: 2 },
                }], context)).rejects.toThrow("version transition requires a base");
                expect(await commitWrites(first, [delta], context)).toBe(2);
                await expect(commitWrites(stale, [delta], context)).rejects.toThrow("advanced this Session");
            } finally {
                await stale.close(context);
            }

            const leaseId = randomUUID();
            await pool.query("UPDATE pma_platform.session_fencing SET epoch=1 WHERE session_id=$1", [sessionId]);
            await pool.query(`
                INSERT INTO pma_platform.turns (id,session_id,state,lease_id,lease_until)
                VALUES (gen_random_uuid(),$1,'running',$2,clock_timestamp()+interval '30 seconds')
            `, [sessionId, leaseId]);
            await expect(commitWrites(first, [delta], context)).rejects.toBeInstanceOf(SessionLeaseLost);

            const successor = await PostgresStorage.open(pool, sessionId, { sessionId, epoch: "1", leaseId });
            try {
                expect(await successor.document(id, "current", context)).toMatchObject({
                    value: { text: "draft" }, deltasSinceBase: 1,
                });
                expect(await commitWrites(successor, [delta], context)).toBe(3);
            } finally {
                await successor.close(context);
            }
        } finally {
            await first.close(context);
        }
    });
});
