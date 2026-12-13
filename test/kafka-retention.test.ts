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

    it("protects the earliest draft in each partition and never deletes past the projected prefix", async () => {
        const topic = randomUUID();
        await pool.query("INSERT INTO pi_durable.projection_offsets VALUES ($1,0,90),($1,1,30)", [topic]);
        const admin = {
            fetchTopicOffsets: async () => [0, 1].map(partition => ({ partition, low:"0", high:"120", offset:"120" })),
            deleteTopicRecords: vi.fn(async () => []),
        };
        for (const [binding, offset] of [[topic, 21], [topic, 55], [randomUUID(), 6]] as const) {
            const id = randomUUID();
            await pool.query("INSERT INTO pma_platform.session_fencing(session_id,storage_binding,kafka_partition) VALUES($1,$2,0)",
                [id,"kafka:"+binding]);
            await pool.query(`INSERT INTO pi_durable.documents
                (session_id,id,kind,family,key_value,scope_kind,owner_id,created_at,record,kafka_draft_start)
                VALUES ($1,2,'"pi.live"',false,'""','conversation',1,1,'{}',$2)`,
                [id,{offset:String(offset),seq:4,epoch:"2"}]);
        }
        expect(await retainSessionLog(pool,admin,topic)).toMatchObject([{keepFrom:21},{keepFrom:30}]);
        expect(admin.deleteTopicRecords).not.toHaveBeenCalled();
        await retainSessionLog(pool,admin,topic,true);
        expect(admin.deleteTopicRecords).toHaveBeenCalledWith({topic, partitions:[
            { partition:0,offset:"21" },{ partition:1,offset:"30" },
        ]});
        admin.deleteTopicRecords.mockClear();
        admin.fetchTopicOffsets = async () => [{ partition:0,low:"22",high:"120",offset:"120" }];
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
