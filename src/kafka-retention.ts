import type { KafkaJS } from "@confluentinc/kafka-javascript";
import type { Pool } from "pg";
import { inTransaction } from "./postgres.ts";
import { storageBinding } from "./session-leases.ts";

type Admin = Pick<KafkaJS.Admin, "fetchTopicOffsets" | "deleteTopicRecords">;

function offset(value: string) {
    if (!/^\d+$/.test(value) || !Number.isSafeInteger(Number(value))) throw new Error("Invalid Kafka recovery offset");
    return Number(value);
}

export async function retainSessionLog(pool: Pool, admin: Admin, topic: string, apply = false) {
    if (!topic.trim()) throw new Error("Missing Session log topic");
    const plan = await inTransaction(pool, apply ? "write" : "snapshot", async db => {
        const { rows } = await db.query<{ partition: number; next_offset: string; draft: string | null }>(`
            WITH drafts AS (
                SELECT f.kafka_partition AS partition,
                    min(CASE WHEN f.storage_binding=$2 THEN coalesce((d.kafka_draft_start->>'offset')::bigint,-1)
                             ELSE -1 END) AS draft
                FROM pi_durable.documents d LEFT JOIN pma_platform.session_fencing f USING (session_id)
                WHERE d.kafka_draft_start IS NOT NULL AND
                  (f.storage_binding=$2 OR f.storage_binding IS NULL OR f.storage_binding='postgres')
                GROUP BY f.kafka_partition
            )
            SELECT partition,next_offset,draft FROM
                (SELECT partition,next_offset FROM pi_durable.projection_offsets WHERE topic=$1) p
                FULL JOIN drafts USING (partition) ORDER BY partition
        `, [topic, storageBinding(topic)]);
        const boundaries = rows.map(r => {
            const next = offset(r.next_offset);
            const keepFrom = r.draft === null ? next : offset(r.draft);
            if (r.partition == null || (r.draft !== null && keepFrom >= next)) throw new Error("Invalid draft boundary");
            return { partition: r.partition, next, keepFrom };
        });
        if (apply && boundaries.length) {
            // A read-only COMMIT need not flush WAL. One real logged update covers the entire preceding snapshot.
            const first = boundaries[0];
            const proof = await db.query(`
                UPDATE pi_durable.projection_offsets SET next_offset=next_offset
                WHERE topic=$1 AND partition=$2 AND next_offset >= $3 AND current_setting('fsync')='on'
            `, [topic, first.partition, first.next]);
            if (proof.rowCount !== 1) throw new Error("Cannot confirm durable projection progress");
        }
        return boundaries;
    });
    const partitions = await admin.fetchTopicOffsets(topic);
    const retention = plan.map(p => {
        const bounds = partitions.find(row => row.partition === p.partition);
        if (!bounds || offset(bounds.low) > p.keepFrom || offset(bounds.high) < p.next)
            throw new Error("Required Kafka recovery range is unavailable");
        return { ...p, earliest: offset(bounds.low) };
    });
    const remove = retention.filter(p => p.earliest < p.keepFrom)
        .map(p => ({ partition: p.partition, offset: String(p.keepFrom) }));
    if (apply && remove.length) await admin.deleteTopicRecords({ topic, partitions: remove });
    return retention;
}
