import { randomUUID } from "node:crypto";
import type { Pool } from "pg";
import { afterEach, expect, it, vi } from "vitest";
import { runKafkaProjector } from "../src/kafka-projector.ts";
import { PartitionProjection } from "../src/postgres-projector.ts";
import { encodeSessionRecord } from "../src/session-log.ts";

type Rebalance = (event: { code: number }, list: { partition: number }[]) => void;

const reader = vi.hoisted(() => ({
    revoke: () => {},
    release: () => {},
    blocked: false,
    records: [] as { partition: number; key: string; value: Buffer; offset: number }[],
}));

vi.mock("@confluentinc/kafka-javascript", () => ({
    default: {
        CODES: { ERRORS: { ERR__ASSIGN_PARTITIONS: 1 } },
        KafkaConsumer: class {
            private rebalance: Rebalance;
            constructor(options: { rebalance_cb: Rebalance }) {
                this.rebalance = options.rebalance_cb;
                reader.revoke = () => this.rebalance({ code: 2 }, []);
            }
            on() {}
            connect(_options: unknown, callback: () => void) { callback(); }
            subscribe() { this.rebalance({ code: 1 }, [{ partition: 0 }]); }
            queryWatermarkOffsets(_topic: string, _part: number, _timeout: number, callback: (error: null, bounds: { lowOffset: number; highOffset: number }) => void) {
                callback(null, { lowOffset: 0, highOffset: reader.records.length });
            }
            assign() {}
            unassign() {}
            setDefaultConsumeTimeout() {}
            consume(limit: number, callback: (error: null, records: typeof reader.records) => void) {
                if (reader.records.length) callback(null, reader.records.splice(0, limit));
                else {
                    reader.blocked = true;
                    reader.release = () => callback(null, []);
                }
            }
            isConnected() { return false; }
        },
    },
}));

afterEach(() => vi.restoreAllMocks());

it.each(["drain", "partial", "elapsed", "revoke", "stop", "rollback"])("serializes queued batches across %s", async mode => {
    const key = randomUUID();
    const value = encodeSessionRecord({ kind: "fence", sessionId: key, epoch: "1" });
    const now = vi.spyOn(performance, "now").mockReturnValue(0);
    reader.blocked = false;
    reader.records = Array.from({ length: mode === "partial" || mode === "elapsed" ? 129 : 256 },
        (_, offset) => ({ key, value, partition: 0, offset }));
    const stop = new AbortController();
    const pool = { on: vi.fn(), off: vi.fn(), query: async () => ({ rows: [] }) } as unknown as Pool;
    let finish!: () => void, fail!: (error: Error) => void;
    const first = new Promise<void>((resolve, reject) => { finish = resolve; fail = reject; });
    const started: [bigint, number][] = [];
    const apply = vi.spyOn(PartitionProjection.prototype, "apply").mockImplementation(async batch => {
        started.push([batch[0].offset, batch.length]);
        if (started.length === 1) await first;
    });
    const errors: unknown[] = [];
    const running = runKafkaProjector({ pool, topic: "queued", brokers: "stub", signal: stop.signal,
        onError(error) { errors.push(error); stop.abort(); } });
    try {
        await vi.waitFor(() => expect(errors.length > 0 || reader.blocked).toBe(true), { interval: 2 });
        expect(errors).toEqual([]);
        expect(started).toEqual([[0n, 128]]);
        if (mode === "elapsed") now.mockReturnValue(51);
        if (mode === "revoke") reader.revoke();
        if (mode === "stop") stop.abort();
        if (mode === "rollback") fail(new Error("rolled back"));
        else finish();
        await Promise.allSettled([apply.mock.results[0].value]);
        await new Promise(resolve => setImmediate(resolve));
        if (mode === "drain") expect(started).toEqual([[0n, 128], [128n, 128]]);
        else if (mode === "elapsed") expect(started).toEqual([[0n, 128], [128n, 1]]);
        else expect(started).toEqual([[0n, 128]]);
        if (mode === "rollback") {
            reader.release();
            await running;
            expect(errors).toEqual([new Error("rolled back")]);
        } else expect(errors).toEqual([]);
    } finally {
        finish();
        stop.abort();
        reader.release();
        await running;
    }
});
