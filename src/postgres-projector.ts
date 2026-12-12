import type { Pool } from "pg";
import { projectDraft, type DraftStart, type LiveDocuments } from "./kafka-drafts.ts";
import { applyNativeProjection, canBatchNativeCommit, type NativeCommit } from "./native-projection.ts";
import { inTransaction, SessionQueries } from "./postgres.ts";
import type { SessionRecord } from "./session-log.ts";
import { PostgresStorage } from "./storage.ts";

type ProjectionSession = {
    projected_epoch: string | null;
    projected_open: boolean;
    next_seq: string;
    kafka_partition: number | null;
    live_documents: LiveDocuments;
};
export type ProjectionRecord = Readonly<{ offset: bigint; record: SessionRecord }>;

export async function projectionOffset(pool: Pool, topic: string, partition: number): Promise<bigint> {
    const { rows } = await pool.query<{ next_offset: string }>(
        "SELECT next_offset FROM pi_durable.projection_offsets WHERE topic=$1 AND partition=$2",
        [topic, partition],
    );
    return BigInt(rows[0]?.next_offset ?? "0");
}

async function bindPartition(db: SessionQueries, state: ProjectionSession, partition: number, epoch: string) {
    const grant = await db.get<{ kafka_partition: number }>(
        `UPDATE pma_platform.session_fencing SET kafka_partition=$3
         WHERE session_id=$1 AND epoch >= $2 AND (kafka_partition IS NULL OR kafka_partition=$3)
         RETURNING kafka_partition`, epoch, partition,
    );
    if (!grant) throw new Error("Kafka record does not match its Session grant");
    state.kafka_partition = grant.kafka_partition;
}

export class PartitionProjection {
    private readonly pool: Pool;
    private readonly topic: string;
    private readonly partition: number;
    private next: bigint;
    private readonly sessions = new Map<string, ProjectionSession>();

    constructor(pool: Pool, topic: string, partition: number, next: bigint) {
        this.pool = pool;
        this.topic = topic;
        this.partition = partition;
        this.next = next;
    }

    async apply(batch: readonly ProjectionRecord[]): Promise<void> {
        if (!batch.length) return;
        const expected = this.next;
        let offset = expected - 1n;
        for (const message of batch) {
            if (message.offset <= offset) throw new Error("Kafka projection batch is out of order");
            offset = message.offset;
        }
        const next = offset + 1n;
        const changed = new Map<string, ProjectionSession>();
        const draftStarts = new Map<string, { session_id: string; id: number; draft: DraftStart | null }>();
        await inTransaction(this.pool, "projection", async (client) => {
            const position = [this.topic, this.partition];
            if (expected === 0n) await client.query(
                "INSERT INTO pi_durable.projection_offsets VALUES ($1,$2,0) ON CONFLICT DO NOTHING", position,
            );
            const { rows } = await client.query<{ next_offset: string }>(
                "SELECT next_offset FROM pi_durable.projection_offsets WHERE topic=$1 AND partition=$2 FOR UPDATE",
                position,
            );
            if (rows[0]?.next_offset !== expected.toString()) throw new Error("Kafka projection position changed");
            const commits: NativeCommit[] = [];
            async function flush() {
                if (!commits.length) return;
                await applyNativeProjection(client, commits);
                commits.length = 0;
            }
            for (const { offset, record } of batch) {
                const db = new SessionQueries(client, record.sessionId);
                let state = changed.get(record.sessionId);
                if (!state) {
                    const current = this.sessions.get(record.sessionId) ?? await db.get<ProjectionSession>(
                        `SELECT projected_epoch, projected_open, next_seq, kafka_partition, COALESCE((
                            SELECT jsonb_object_agg(d.id, jsonb_build_object('version', latest.version, 'draft', d.kafka_draft_start))
                            FROM pi_durable.documents d
                            LEFT JOIN LATERAL (
                                SELECT version FROM pi_durable.document_revisions r
                                WHERE (r.session_id,r.document_id)=(d.session_id,d.id) ORDER BY seq DESC LIMIT 1
                            ) latest ON true
                            WHERE d.session_id=$1 AND d.kind='"pi.live"' AND d.scope_kind='conversation' AND d.retired_at IS NULL
                        ), '{}'::jsonb) AS live_documents
                        FROM pi_durable.sessions LEFT JOIN pma_platform.session_fencing USING (session_id) WHERE session_id=$1`,
                    );
                    state = current ? { ...current, live_documents: { ...current.live_documents } }
                        : { projected_epoch: null, projected_open: false, next_seq: "1", kafka_partition: null, live_documents: {} };
                    changed.set(record.sessionId, state);
                }
                const incoming = BigInt(record.epoch);
                const applied = BigInt(state.projected_epoch ?? "0");
                if (incoming < applied) continue;
                if (record.kind === "fence") {
                    if (incoming === applied) continue;
                    await flush();
                    await bindPartition(db, state, this.partition, record.epoch);
                    await db.run(
                        `INSERT INTO pi_durable.sessions (session_id,projected_epoch,projected_open) VALUES ($1,$2,true)
                         ON CONFLICT (session_id) DO UPDATE SET projected_epoch=$2,projected_open=true`, record.epoch,
                    );
                    state.projected_epoch = record.epoch;
                    state.projected_open = true;
                    continue;
                }
                if (incoming !== applied) throw new Error("Kafka writer has no projected fence");
                if (!state.projected_open) continue;
                if (record.kind === "seal") {
                    await flush();
                    await db.run("UPDATE pi_durable.sessions SET projected_open=false WHERE session_id=$1");
                    state.projected_open = false;
                    continue;
                }
                if (record.kind !== "commit") throw new Error("Invalid Kafka record kind");
                if (String(record.seq) !== state.next_seq) throw new Error("Kafka native commit sequence is out of order");
                if (state.kafka_partition === null) await bindPartition(db, state, this.partition, record.epoch);
                else if (state.kafka_partition !== this.partition) throw new Error("Kafka Session partition changed");
                const projected = projectDraft(record, offset, state.live_documents, (id, draft) => {
                    draftStarts.set(record.sessionId + "/" + id, { session_id: record.sessionId, id, draft });
                });
                if (canBatchNativeCommit(projected)) commits.push(projected);
                else {
                    await flush();
                    await PostgresStorage.writeNativeBatch(db, projected.writes, record.seq, record.nextId);
                }
                state.next_seq = String(BigInt(record.seq) + 1n);
            }
            await flush();
            if (draftStarts.size) await client.query(
                `UPDATE pi_durable.documents d SET kafka_draft_start=r.draft
                 FROM jsonb_to_recordset($1::jsonb) AS r(session_id uuid,id bigint,draft jsonb)
                 WHERE (d.session_id,d.id)=(r.session_id,r.id)`,
                [JSON.stringify([...draftStarts.values()])],
            );
            await client.query(
                "UPDATE pi_durable.projection_offsets SET next_offset=$3 WHERE topic=$1 AND partition=$2",
                [...position, next.toString()],
            );
        });
        this.next = next;
        for (const [id, state] of changed) {
            this.sessions.delete(id);
            this.sessions.set(id, state);
        }
        while (this.sessions.size > 4096) this.sessions.delete(this.sessions.keys().next().value!);
    }
}
