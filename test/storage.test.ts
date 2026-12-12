import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { Pool } from "pg";
import { BACKGROUND_CONTEXT as context } from "@earendil-works/chord/context";
import { ROOT_CONVERSATION_ID, UserEntry, type DocumentId, type EntryId, type StorageWrite } from "@earendil-works/pi-durable";
import { openNodeSqliteStorage } from "@earendil-works/pi-durable/storage/sqlite/node";
import { commitWrites, registerStorageConformance } from "@earendil-works/pi-durable/testing";
import { KafkaSessionStorage } from "../src/kafka-storage.ts";
import type { KafkaWriter } from "../src/kafka-writer.ts";
import { migratePostgres, PostgresStorage, SessionLeaseLost } from "../src/index.ts";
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
        use: (storage: KafkaSessionStorage) => Promise<void>,
        publish: KafkaWriter["publish"] = async () => ({ offset: 0n, partition: 0 }),
        expectedFailure?: Error,
    ) {
        const sessionId = randomUUID(), leaseId = randomUUID();
        await pool.query(`
            WITH f AS (INSERT INTO pma_platform.session_fencing (session_id) VALUES ($1)),
                 s AS (INSERT INTO pi_durable.sessions (session_id) VALUES ($1))
            INSERT INTO pma_platform.turns (id,session_id,state,model_snapshot,lease_id,lease_until)
            VALUES (gen_random_uuid(),$1,'running','{}',$2,clock_timestamp()+interval '5 minutes')
        `, [sessionId, leaseId]);
        const storage = await KafkaSessionStorage.open(pool, {
            topic: randomUUID(), publish, async disconnect() {}, async *readSession() {},
        }, { sessionId, leaseId, epoch: "1" }, new AbortController().signal);
        try {
            await use(storage);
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
                INSERT INTO pma_platform.turns (id,session_id,model_snapshot,state,lease_id,lease_until)
                VALUES (gen_random_uuid(),$1,'{}','running',$2,clock_timestamp()+interval '30 seconds')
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
