import type { Pool } from "pg";
import { applyNativeProjection, canBatchNativeCommit, type NativeCommit } from "./native-projection.ts";
import { inTransaction, SessionQueries } from "./postgres.ts";
import type { SessionRecord } from "./session-log.ts";
import { PostgresStorage } from "./storage.ts";

type ProjectionSession = {
    projected_epoch: string | null;
    projected_open: boolean;
    next_seq: string;
};
export type ProjectionRecord = Readonly<{ offset: bigint; record: SessionRecord }>;

export async function projectionOffset(pool: Pool, topic: string, partition: number): Promise<bigint> {
    const { rows } = await pool.query<{ next_offset: string }>(
        "SELECT next_offset FROM pi_durable.projection_offsets WHERE topic=$1 AND partition=$2",
        [topic, partition],
    );
    return BigInt(rows[0]?.next_offset ?? "0");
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
            for (const { record } of batch) {
                const db = new SessionQueries(client, record.sessionId);
                let state = changed.get(record.sessionId);
                if (!state) {
                    const current = this.sessions.get(record.sessionId) ?? await db.get<ProjectionSession>(
                        "SELECT projected_epoch, projected_open, next_seq FROM pi_durable.sessions WHERE session_id=$1",
                    );
                    state = current ? { ...current } : { projected_epoch: null, projected_open: false, next_seq: "1" };
                    changed.set(record.sessionId, state);
                }
                const incoming = BigInt(record.epoch);
                const applied = BigInt(state.projected_epoch ?? "0");
                if (incoming < applied) continue;
                if (record.kind === "fence") {
                    if (incoming === applied) continue;
                    await flush();
                    const grant = await db.get<{ epoch: string }>(
                        "SELECT epoch FROM pma_platform.session_leases WHERE session_id=$1 FOR UPDATE",
                    );
                    if (!grant || BigInt(grant.epoch) < incoming) throw new Error("Kafka writer epoch was never granted");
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
                if (canBatchNativeCommit(record)) commits.push(record);
                else {
                    await flush();
                    await PostgresStorage.writeNativeBatch(db, record.writes, record.seq, record.nextId);
                }
                state.next_seq = String(BigInt(record.seq) + 1n);
            }
            await flush();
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
