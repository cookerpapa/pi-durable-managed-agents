import { randomUUID } from "node:crypto";
import { fauxAssistantMessage } from "@earendil-works/pi-ai/providers/faux";
import { LiveDoc, type EntryId, type StorageWrite } from "@earendil-works/pi-durable";
import { commitWrites } from "@earendil-works/pi-durable/testing";
import { Pool } from "pg";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { migratePostgres, SessionLeases } from "../src/index.ts";
import { KafkaSessionStorage } from "../src/kafka-storage.ts";
import { KafkaStorageView } from "../src/kafka-storage-view.ts";
import type { KafkaWriter } from "../src/kafka-writer.ts";
import { PartitionProjection, type ProjectionRecord } from "../src/postgres-projector.ts";
import { context, openHarness } from "./fixtures/harness.ts";

function gate<T>() {
    let resolve!: (value: T) => void;
    const promise = new Promise<T>(done => { resolve = done; });
    return { promise, resolve };
}

const connectionString = process.env.PMA_TEST_DATABASE_URL;
describe.skipIf(!connectionString)("Kafka storage refresh", () => {
    const pool = new Pool({ connectionString });
    beforeAll(() => migratePostgres(pool));
    afterAll(() => pool.end());

    async function setup() {
        const sessionId = randomUUID(), topic = randomUUID();
        const controller = new AbortController();
        const records: ProjectionRecord[] = [];
        const writer: KafkaWriter = {
            topic,
            async publish(record) {
                const offset = BigInt(records.length);
                records.push({ offset, record });
                // Cross the growth threshold without sending a multi-megabyte fixture on every test.
                return { offset, partition: 0, bytes: 3 * 1024 * 1024 };
            },
            async *readSession(_sessionId, from, before) {
                yield* records.slice(Number(from), Number(before.offset));
            },
            async disconnect() {},
        };
        const leases = new SessionLeases(pool, 60_000, undefined, topic);
        const projection = new PartitionProjection(pool, topic, 0, 0n);
        let at = 0;
        await pool.query("INSERT INTO pma_platform.session_fencing (session_id) VALUES ($1)", [sessionId]);
        await pool.query("INSERT INTO pma_platform.turns (id,session_id) VALUES (gen_random_uuid(),$1)", [sessionId]);
        const [lease] = await leases.claimBatch(1, [], sessionId);
        const store = await KafkaSessionStorage.open(pool, writer, lease, controller.signal);
        const opened = await openHarness(store);
        async function flush() {
            const end = records.length;
            await projection.apply(records.slice(at, end));
            at = end;
        }
        async function confirm() {
            await flush();
            const proof = await leases.renewWithProjection(lease);
            expect(proof).toBeDefined();
            return proof!;
        }
        async function close() {
            await opened.harness.close(context);
            await pool.query("DELETE FROM pma_platform.turns WHERE session_id=$1", [sessionId]);
        }
        return { ...opened, store, writer, records, controller, leases, lease, confirm, flush, close };
    }

    it("keeps Pi's transaction IDs and deferred document changes across refreshes", async () => {
        const { store, root, harness, lease, leases, records, confirm, close } = await setup();
        const resume = gate<void>();
        try {
            expect(await store.refresh((await leases.renewWithProjection(lease))!)).toBe(false);
            const proof = await confirm();
            const allocated = gate<EntryId>();
            const work = harness.commit(async tx => {
                allocated.resolve((await tx.appendEntry(root.id, { kind: "test.first" })).id);
                await resume.promise;
                return (await tx.appendEntry(root.id, { kind: "test.second" })).id;
            }, context);
            const first = await allocated.promise;
            expect(await store.refresh(proof)).toBe(false);
            resume.resolve();
            expect(await work).toBe(first + 1);

            await expect(harness.commit(async tx => {
                await tx.appendEntry(root.id, { kind: "test.discarded" });
                throw new Error("discard");
            }, context)).rejects.toThrow("discard");
            expect(await store.refresh(await confirm())).toBe(false);
            const next = await harness.commit(tx => tx.appendEntry(root.id, { kind: "test.kept" }), context);
            expect(next.id).toBe(first + 3);
            const current = await confirm();
            const count = records.length;
            await harness.commit(async tx => {
                (await tx.doc(LiveDoc, root.id)).compactions = [];
            }, context, { persistence: { kind: "deferred", withinMs: Infinity } });
            expect(await store.refresh(current)).toBe(true);
            expect(records).toHaveLength(count);
            expect(await harness.snapshot(LiveDoc, root.id, context)).toMatchObject({ compactions: [] });
            expect((await store.entry(first, context))?.entry.kind).toBe("test.first");
            const last = await harness.commit(async tx => {
                await tx.doc(LiveDoc, root.id);
                return tx.appendEntry(root.id, { kind: "test.last" });
            }, context);
            expect(last.id).toBe(next.id + 1);
            expect(records.at(-1)?.record).toMatchObject({ seq: count + 1, epoch: lease.epoch });
            const live = await store.findDocument({ kind: "pi.live", scope: { kind: "conversation", conversationId: root.id } }, "current", context);
            expect((await store.document(live!.id, "current", context))?.value).toMatchObject({ compactions: [] });
        } finally {
            resume.resolve();
            await close();
        }
    });

    it("preserves concurrent native Conversations during a storage refresh", async () => {
        const { harness, root, faux, store, confirm, flush, close, records } = await setup();
        const release = gate<void>();
        const children = vi.fn(async () => {
            await release.promise;
            return fauxAssistantMessage("child finished");
        });
        faux.setResponses([fauxAssistantMessage("parent finished"), children, children]);
        try {
            const input = await root.submit({ type: "input", content: "delegate", requestId: "parent" }, context);
            expect((await input.wait(context)).status).toBe("done");
            const model = faux.getModel();
            for (const content of ["one", "two"]) {
                const cv = await harness.createConversation({
                    ownership: { kind: "ownerless" }, agent: { model: { provider: model.provider, modelId: model.id } },
                }, context);
                await cv.submit({ type: "input", content }, context);
            }
            await expect.poll(() => children.mock.calls.length).toBe(2);
            expect((await input.wait(context)).status).toBe("done");
            const proof = await confirm();
            const at = records.length;
            const before = await harness.inspect(context);
            expect(before.tasks).toHaveLength(2);
            expect(await store.refresh(proof)).toBe(true);
            expect(records).toHaveLength(at);
            expect((await harness.inspect(context)).tasks).toEqual(before.tasks);
            release.resolve();
            expect((await input.wait(context)).status).toBe("done");
            await harness.waitForIdle(context);
            await flush();
            expect(children).toHaveBeenCalledTimes(2);
            expect((await store.scanConversations({}, 10, undefined, context)).items).toHaveLength(3);
            expect((await store.scanSubmissions({ status: "done" }, 10, undefined, context)).items).toHaveLength(3);
            expect((await harness.inspect(context)).tasks).toHaveLength(0);
        } finally {
            release.resolve();
            await close();
        }
    });

    it("waits for overlapping deliveries of the same request to finish", async () => {
        const { store, root, confirm, lease, close } = await setup();
        try {
            const proof = await confirm();
            const first = store.beginReservedDelivery(lease, root.id, "mail");
            const second = store.beginReservedDelivery(lease, root.id, "mail");
            first();
            expect(await store.refresh(proof)).toBe(false);
            second();
            expect(await store.refresh(proof)).toBe(true);
        } finally {
            await close();
        }
    });

    it.each(["read", "write", "delivery", "expire", "park", "abort", "close"])(
        "rejects a candidate overlapping %s, even if the operation already finished", async action => {
            const { store, harness, lease, controller, confirm, close, root } = await setup();
            const proof = await confirm();
            const prepared = gate<void>();
            const release = gate<void>();
            const load = KafkaStorageView.load;
            const spy = vi.spyOn(KafkaStorageView, "load").mockImplementationOnce(async (...args) => {
                const candidate = await load(...args);
                prepared.resolve();
                await release.promise;
                return candidate;
            });
            const refresh = store.refresh(proof);
            try {
                await prepared.promise;
                expect(await store.refresh(proof)).toBe(false);
                if (action === "read") await store.scanConversations({}, 10, undefined, context);
                if (action === "write") await harness.commit(tx => tx.appendEntry(root.id, { kind: "test.late" }), context);
                if (action === "delivery") store.beginReservedDelivery(lease, root.id, "mail")();
                if (action === "park") expect(await store.park(lease)).toBe(true);
                if (action === "abort") controller.abort();
                if (action === "close") await harness.close(context);
                if (action === "expire") vi.spyOn(performance, "now").mockReturnValue(proof.deadline + 1);
                release.resolve();
                expect(await refresh).toBe(false);
                expect(spy).toHaveBeenCalledTimes(1);
            } finally {
                release.resolve();
                vi.restoreAllMocks();
                await close();
            }
        },
    );

    it("retains the writer on a failed rebuild and skips an unacknowledged batch", async () => {
        const { store, writer, root, confirm, close, records, lease } = await setup();
        const proof = await confirm();
        const ack = gate<void>();
        try {
            vi.spyOn(KafkaStorageView, "load").mockRejectedValueOnce(new Error("snapshot failed"));
            await expect(store.refresh(proof)).rejects.toThrow("snapshot failed");
            const send = writer.publish;
            vi.spyOn(writer, "publish").mockImplementationOnce(async record => {
                await ack.promise;
                return send(record);
            });
            const entry: StorageWrite = { type: "entry", value: { id: 100 as EntryId, conversationId: root.id, kind: "test.note" } };
            const writing = commitWrites(store, [entry], context);
            expect(await store.refresh(proof)).toBe(false);
            ack.resolve();
            expect(await writing).toBe(2);
            expect(records.at(-1)?.record).toMatchObject({ seq: 2, epoch: lease.epoch });
            expect(await store.refresh(await confirm())).toBe(true);
        } finally {
            ack.resolve();
            vi.restoreAllMocks();
            await close();
        }
    });
});
