import type { Pool, PoolClient } from "pg";
import { inTransaction } from "./postgres.ts";
import type { LogPosition, SessionRecord } from "./session-log.ts";
import type { SessionWakeNotifier } from "./session-wake-notifier.ts";
import { turnFromRow, type PlatformTurn, type TurnRow } from "./turn-record.ts";

export type SessionLease = Readonly<{ sessionId: string; epoch: string; leaseId: string }>;
export type TurnClaim = SessionLease & { turn: PlatformTurn; position?: LogPosition };

export class SessionLeaseLost extends Error {
    constructor(sessionId: string) {
        super("The Pi Session write lease is no longer valid: " + sessionId);
        this.name = "SessionLeaseLost";
    }
}

export const MAX_SESSION_CLAIM_BATCH = 128;

export async function ensureSessionFencing(client: PoolClient, sessionId: string): Promise<void> {
    await client.query(`
        INSERT INTO pma_platform.session_fencing (session_id) VALUES ($1)
        ON CONFLICT (session_id) DO NOTHING
    `, [sessionId]);
}

export async function lockSessionFencing(client: PoolClient, sessionId: string): Promise<void> {
    await ensureSessionFencing(client, sessionId);
    await client.query("SELECT session_id FROM pma_platform.session_fencing WHERE session_id=$1 FOR UPDATE", [sessionId]);
}

export async function assertSessionWrite(client: PoolClient, sessionId: string, lease?: SessionLease): Promise<void> {
    if (lease && lease.sessionId !== sessionId) throw new SessionLeaseLost(sessionId);
    const valid = await client.query<{ valid: boolean }>(
        "SELECT pma_platform.turn_writer_is_live($1,$2) AS valid", [sessionId, lease?.leaseId ?? null],
    );
    if (!valid.rows[0]?.valid) throw new SessionLeaseLost(sessionId);
}

export const claimableKafkaLease = `
    NOT l.epoch_reserved AND s.projected_open AND s.projected_epoch = l.epoch AND s.fence_offset IS NOT NULL
    AND (l.kafka_offset IS NULL OR p.next_offset > l.kafka_offset)
    AND NOT EXISTS (SELECT 1 FROM pma_platform.turns held WHERE held.session_id=l.session_id AND held.lease_id IS NOT NULL)
`;
export const claimableDirectLease = `
    NOT EXISTS (SELECT 1 FROM pma_platform.turns held
        WHERE held.session_id=l.session_id AND held.lease_id IS NOT NULL AND held.lease_until>clock_timestamp())
`;
export const kafkaLeaseProjection = (topicParameter: string) => `
    LEFT JOIN pi_durable.sessions s USING (session_id)
    LEFT JOIN pi_durable.projection_offsets p ON p.topic=${topicParameter} AND p.partition=l.kafka_partition
`;

// Only bootstrap unowned Sessions here. Expired owners are handled by the PG job.
export async function prepareKafkaFences(pool: Pool, limit: number, retryPending = true): Promise<SessionRecord[]> {
    return inTransaction(pool, "write", async (client) => {
        const reserved = await client.query<{ session_id: string; epoch: string }>(`
            WITH candidates AS MATERIALIZED (
                SELECT l.session_id FROM pma_platform.turns t
                JOIN pma_platform.session_fencing l USING (session_id)
                LEFT JOIN pi_durable.sessions s USING (session_id)
                WHERE t.state='queued' AND NOT l.epoch_reserved
                  AND (s.projected_open IS DISTINCT FROM true OR s.projected_epoch IS DISTINCT FROM l.epoch
                       OR s.fence_offset IS NULL)
                  AND NOT EXISTS (SELECT 1 FROM pma_platform.turns held WHERE held.session_id=l.session_id AND held.lease_id IS NOT NULL)
                ORDER BY l.session_id FOR UPDATE OF l SKIP LOCKED LIMIT $1
            )
            UPDATE pma_platform.session_fencing l
            SET epoch=l.epoch+1, epoch_reserved=true, kafka_partition=NULL, kafka_offset=NULL
            FROM candidates c WHERE l.session_id=c.session_id
            RETURNING l.session_id,l.epoch
        `, [limit]);
        if (!retryPending || reserved.rows.length >= limit) return reserved.rows.map(asFence);
        const pending = await client.query<{ session_id: string; epoch: string }>(`
            SELECT session_id,epoch FROM pma_platform.session_fencing
            WHERE epoch_reserved AND NOT (session_id=ANY($1::uuid[]))
            ORDER BY session_id LIMIT $2
        `, [reserved.rows.map((row) => row.session_id), limit - reserved.rows.length]);
        return [...reserved.rows, ...pending.rows].map(asFence);
    });
}

function asFence(row: { session_id: string; epoch: string }): SessionRecord {
    return { kind: "fence", sessionId: row.session_id, epoch: row.epoch };
}

export class SessionLeases {
    private readonly pool: Pool;
    private readonly wake?: SessionWakeNotifier;
    private readonly kafkaTopic?: string;
    readonly durationMs: number;

    constructor(pool: Pool, durationMs: number, wake?: SessionWakeNotifier, kafkaTopic?: string) {
        if (!Number.isSafeInteger(durationMs) || durationMs < 1) throw new Error("Invalid Turn lease duration");
        this.pool = pool;
        this.wake = wake;
        this.kafkaTopic = kafkaTopic;
        this.durationMs = durationMs;
    }

    async claimNext(excludedSessions: readonly string[] = []): Promise<TurnClaim | undefined> {
        return (await this.claimBatch(1, excludedSessions))[0];
    }

    claimBatch(limit: number, excludedSessions: readonly string[] = [], preferredSession?: string): Promise<TurnClaim[]> {
        if (!Number.isSafeInteger(limit) || limit < 1 || limit > MAX_SESSION_CLAIM_BATCH) {
            throw new Error("Invalid Turn claim batch size");
        }
        const kafka = this.kafkaTopic !== undefined;
        return inTransaction(this.pool, "write", async (client) => {
            const locked = await client.query<{ session_id: string }>(`
                SELECT l.session_id FROM pma_platform.session_fencing l
                ${kafkaLeaseProjection("$1")}
                JOIN LATERAL (
                    SELECT created_at FROM pma_platform.turns
                    WHERE session_id=l.session_id AND ${kafka ? "state='queued'" : "state IN ('queued','running')"}
                    ORDER BY created_at,id LIMIT 1
                ) t ON true
                WHERE (${kafka ? claimableKafkaLease : claimableDirectLease})
                  AND NOT (l.session_id=ANY($2::uuid[]))
                ORDER BY (l.session_id=$3::uuid) DESC NULLS LAST,t.created_at,l.session_id
                FOR UPDATE OF l SKIP LOCKED LIMIT $4
            `, [this.kafkaTopic ?? null, excludedSessions, preferredSession ?? null, limit]);
            if (locked.rows.length === 0) return [];
            let sessions = locked.rows.map((row) => row.session_id);

            if (!kafka) {
                const eligible = await client.query<{ session_id: string }>(`
                    SELECT l.session_id FROM pma_platform.session_fencing l
                    WHERE l.session_id=ANY($1::uuid[]) AND (${claimableDirectLease})
                `, [sessions]);
                const eligibleIds = new Set(eligible.rows.map((row) => row.session_id));
                sessions = sessions.filter((id) => eligibleIds.has(id));
                if (sessions.length === 0) return [];
                await client.query(`
                    UPDATE pma_platform.turns SET lease_id=NULL,lease_until=NULL,
                        state=CASE WHEN state='running' THEN 'queued' ELSE state END
                    WHERE session_id=ANY($1::uuid[])
                      AND (lease_until<=clock_timestamp() OR (lease_id IS NULL AND state='running'))
                `, [sessions]);
                await client.query("UPDATE pma_platform.session_fencing SET epoch=epoch+1 WHERE session_id=ANY($1::uuid[])", [sessions]);
            }
            await client.query("SELECT set_config('pma.lease_ms',$1,true)", [String(this.durationMs)]);
            const { rows } = await client.query<TurnRow & {
                epoch: string; lease_id: string; kafka_partition: number | null; kafka_offset: string | null;
            }>(`
                WITH candidate AS MATERIALIZED (
                    SELECT l.session_id,c.position,t.id,l.epoch,
                        coalesce(l.kafka_partition,s.fence_partition) AS kafka_partition,
                        coalesce(l.kafka_offset,s.fence_offset) AS kafka_offset
                    FROM unnest($1::uuid[]) WITH ORDINALITY c(session_id,position)
                    JOIN pma_platform.session_fencing l USING (session_id)
                    ${kafkaLeaseProjection("$2")}
                    JOIN pma_platform.turns t ON t.session_id=l.session_id AND t.state='queued'
                    WHERE ${kafka ? claimableKafkaLease : claimableDirectLease}
                ), started AS (
                    UPDATE pma_platform.turns t SET state='running'
                    FROM candidate c WHERE t.id=c.id
                    RETURNING t.*,c.epoch,c.kafka_partition,c.kafka_offset
                )
                SELECT t.* FROM started t JOIN candidate c USING (session_id)
                ORDER BY c.position
            `, [sessions, this.kafkaTopic ?? null]);
            return rows.map((claimed) => ({
                sessionId: claimed.session_id,
                epoch: claimed.epoch,
                leaseId: claimed.lease_id,
                turn: turnFromRow(claimed),
                position: claimed.kafka_partition === null || claimed.kafka_offset === null ? undefined
                    : { partition: claimed.kafka_partition, offset: BigInt(claimed.kafka_offset) },
            }));
        });
    }

    renew(lease: SessionLease): Promise<boolean> {
        return this.updateCurrent(lease, "clock_timestamp()+$3::bigint*interval '1 millisecond'", [this.durationMs]);
    }

    async finish(lease: SessionLease, recover: boolean, position?: LogPosition): Promise<boolean> {
        if (this.kafkaTopic && !recover && !position) throw new Error("Clean Kafka release requires a committed position");
        const finished = await this.updateCurrent(lease, recover ? "clock_timestamp()" : "NULL", [], position);
        if (finished) this.wake?.markDirty();
        return finished;
    }

    private updateCurrent(lease: SessionLease, deadline: string, params: number[] = [], position?: LogPosition): Promise<boolean> {
        return inTransaction(this.pool, "write", async (client) => {
            const locked = await client.query(`
                SELECT 1 FROM pma_platform.session_fencing WHERE session_id=$1 AND NOT epoch_reserved FOR UPDATE
            `, [lease.sessionId]);
            if (locked.rowCount !== 1) return false;
            const release = deadline === "NULL";
            const changed = await client.query(`
                UPDATE pma_platform.turns SET lease_until=${deadline}${release ? ",lease_id=NULL" : ""}
                WHERE session_id=$1 AND lease_id=$2::uuid AND lease_until>clock_timestamp()
                  ${release && this.kafkaTopic ? "AND state='completed'" : ""}
            `, [lease.sessionId, lease.leaseId, ...params]);
            if (changed.rowCount !== 1) return false;
            if (release && position) await client.query(`
                UPDATE pma_platform.session_fencing SET kafka_partition=$2,kafka_offset=$3 WHERE session_id=$1
            `, [lease.sessionId, position.partition, position.offset.toString()]);
            return true;
        });
    }
}
