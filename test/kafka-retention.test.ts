import { randomUUID } from "node:crypto";
import { Pool } from "pg";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { migratePostgres } from "../src/postgres.ts";
import { retainSessionLog } from "../src/kafka-retention.ts";

const url = process.env.PMA_TEST_DATABASE_URL;
describe.skipIf(!url)("Kafka retention", () => {
    const pool = new Pool({ connectionString: url });
    beforeAll(() => migratePostgres(pool));
    afterAll(() => pool.end());

    it("uses only this topic’s projected prefix and leaves partitions without a cursor alone", async () => {
        const topic = randomUUID();
        await pool.query("INSERT INTO pi_durable.projection_offsets VALUES ($1,0,90),($1,1,30)", [topic]);
        const admin = {
            fetchTopicOffsets: async () => [0, 1, 2].map(partition => ({ partition, low:"0", high:"120", offset:"120" })),
            deleteTopicRecords: vi.fn(async () => []),
        };
        await pool.query("INSERT INTO pi_durable.projection_offsets VALUES ($1,2,60)", [randomUUID()]);
        expect(await retainSessionLog(pool,admin,topic)).toEqual([
            {partition: 0, earliest: 0, next: 90, keepFrom: 90},
            {partition: 1, earliest: 0, next: 30, keepFrom: 30},
        ]);
        expect(admin.deleteTopicRecords).not.toHaveBeenCalled();
        await retainSessionLog(pool,admin,topic,true);
        expect(admin.deleteTopicRecords).toHaveBeenCalledWith({topic, partitions:[
            { partition:0,offset:"90" },{ partition:1,offset:"30" },
        ]});
        admin.deleteTopicRecords.mockClear();
        admin.fetchTopicOffsets = async () => [
            {partition: 0, low:"0", high:"120", offset:"120"},
            {partition: 1, low:"31", high:"120", offset:"120"},
        ];
        await expect(retainSessionLog(pool,admin,topic,true)).rejects.toThrow("unavailable");
        expect(admin.deleteTopicRecords).not.toHaveBeenCalled();
    });

    it("never calls Kafka when the synchronous confirmation fails", async () => {
        const topic = randomUUID();
        await pool.query("INSERT INTO pi_durable.projection_offsets VALUES ($1,0,5)", [topic]);
        const admin = {
            fetchTopicOffsets: async () => [{ partition:0,low:"0",high:"20",offset:"20" }],
            deleteTopicRecords: vi.fn(async () => []),
        };
        const client = await pool.connect();
        const original = client.query;
        client.query = new Proxy(original, {
            apply(target, receiver, args) {
                if (args[0] !== "COMMIT") return Reflect.apply(target,receiver,args);
                return Promise.reject(new Error("lost connection"));
            },
        });
        client.release();
        await expect(retainSessionLog(pool,admin,topic,true)).rejects.toThrow("commit outcome is uncertain");
        expect(admin.deleteTopicRecords).not.toHaveBeenCalled();
    });
});
