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

export async function ensureSessionLease(client: PoolClient, sessionId: string): Promise<void> {
    await client.query(`
        INSERT INTO pma_platform.session_leases (session_id) VALUES ($1)
        ON CONFLICT (session_id) DO NOTHING
    `, [sessionId]);
}

export async function lockSessionLease(client: PoolClient, sessionId: string): Promise<void> {
    await ensureSessionLease(client, sessionId);
    await client.query("SELECT session_id FROM pma_platform.session_leases WHERE session_id=$1 FOR UPDATE", [sessionId]);
}

export async function assertSessionWrite(client: PoolClient, sessionId: string, lease?: SessionLease): Promise<void> {
    if (lease && lease.sessionId !== sessionId) throw new SessionLeaseLost(sessionId);
    const valid = await client.query(`
        WITH locked AS MATERIALIZED (
            SELECT epoch,lease_id,lease_until FROM pma_platform.session_leases
            WHERE session_id=$1 FOR UPDATE
        )
        SELECT 1 FROM locked
        WHERE ($2::uuid IS NULL AND epoch=0) OR (lease_id=$2 AND lease_until>clock_timestamp())
    `, [sessionId, lease?.leaseId ?? null]);
    if (valid.rowCount !== 1) throw new SessionLeaseLost(sessionId);
}

// Both the scheduler's discovery and the claim transaction use this admission rule.
export const claimableKafkaLease = `
    l.lease_until IS NULL AND NOT l.epoch_reserved AND s.projected_open
    AND s.projected_epoch = l.epoch AND s.fence_offset IS NOT NULL
    AND (l.kafka_offset IS NULL OR p.next_offset > l.kafka_offset)
`;
export const kafkaLeaseProjection = (topicParameter: string) => `
    LEFT JOIN pi_durable.sessions s USING (session_id)
    LEFT JOIN pi_durable.projection_offsets p ON p.topic=${topicParameter} AND p.partition=l.kafka_partition
`;

// The reservation is also the durable intent to publish. A retry uses the same epoch.
export async function prepareKafkaFences(pool: Pool, limit: number, retryPending = true): Promise<SessionRecord[]> {
    return inTransaction(pool, "write", async (client) => {
        const reserved = await client.query<{ session_id: string; epoch: string }>(`
            WITH candidates AS MATERIALIZED (
                SELECT l.session_id FROM pma_platform.session_leases l
                LEFT JOIN pi_durable.sessions s USING (session_id)
                WHERE NOT l.epoch_reserved
                  AND (l.lease_until<=clock_timestamp() OR
                       (l.lease_until IS NULL AND (s.projected_open IS DISTINCT FROM true
                         OR s.projected_epoch IS DISTINCT FROM l.epoch OR s.fence_offset IS NULL)))
                  AND EXISTS (SELECT 1 FROM pma_platform.turns t WHERE t.session_id=l.session_id
                    AND t.state IN ('queued','running'))
                ORDER BY l.session_id FOR UPDATE OF l SKIP LOCKED LIMIT $1
            )
            UPDATE pma_platform.session_leases l
            SET epoch=l.epoch+1, epoch_reserved=true, lease_until=NULL, lease_id=NULL,
                kafka_partition=NULL, kafka_offset=NULL
            FROM candidates c WHERE l.session_id=c.session_id
            RETURNING l.session_id,l.epoch
        `, [limit]);
        if (!retryPending || reserved.rows.length >= limit) return reserved.rows.map(asFence);
        const pending = await client.query<{ session_id: string; epoch: string }>(`
            SELECT session_id,epoch FROM pma_platform.session_leases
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
    readonly durationMs: number;
    private readonly kafkaTopic?: string;

    constructor(pool: Pool, durationMs: number, wake?: SessionWakeNotifier, kafkaTopic?: string) {
        if (!Number.isSafeInteger(durationMs) || durationMs < 1) throw new Error("Invalid Session lease duration");
        this.pool = pool;
        this.wake = wake;
        this.durationMs = durationMs;
        this.kafkaTopic = kafkaTopic;
    }

    async claimNext(excludedSessions: readonly string[] = []): Promise<TurnClaim | undefined> {
        return (await this.claimBatch(1, excludedSessions))[0];
    }

    claimBatch(limit: number, excludedSessions: readonly string[] = [], preferredSession?: string): Promise<TurnClaim[]> {
        if (!Number.isSafeInteger(limit) || limit < 1 || limit > MAX_SESSION_CLAIM_BATCH) {
            throw new Error("Invalid Session claim batch size");
        }
        const kafka = this.kafkaTopic !== undefined;
        return inTransaction(this.pool, "write", async (client) => {
            const locked = await client.query<{ session_id: string }>(`
                SELECT l.session_id FROM pma_platform.session_leases l
                ${kafkaLeaseProjection("$1")}
                JOIN LATERAL (
                    SELECT created_at FROM pma_platform.turns
                    WHERE session_id=l.session_id AND (${kafka ? "state='queued'" : "state IN ('queued','running')"})
                    ORDER BY created_at,id LIMIT 1
                ) t ON true
                WHERE (${kafka ? claimableKafkaLease : "l.lease_until IS NULL OR l.lease_until<=clock_timestamp()"})
                  AND NOT (l.session_id=ANY($2::uuid[]))
                ORDER BY (l.session_id=$3::uuid) DESC NULLS LAST,l.lease_until NULLS LAST,t.created_at,l.session_id
                FOR UPDATE OF l SKIP LOCKED LIMIT $4
            `, [this.kafkaTopic ?? null, excludedSessions, preferredSession ?? null, limit]);
            if (locked.rows.length === 0) return [];
            const { rows } = await client.query<TurnRow & {
                epoch: string; lease_id: string; kafka_partition: number | null; kafka_offset: string | null;
            }>(`
                WITH candidate AS MATERIALIZED (
                    SELECT l.session_id,c.position,t.id,s.fence_partition,s.fence_offset
                    FROM unnest($2::uuid[]) WITH ORDINALITY c(session_id,position)
                    JOIN pma_platform.session_leases l USING (session_id)
                    ${kafkaLeaseProjection("$3")}
                    JOIN LATERAL (
                        SELECT id FROM pma_platform.turns
                        WHERE session_id=l.session_id AND (${kafka ? "state='queued'" : "state IN ('queued','running')"})
                        ORDER BY (state='running') DESC,created_at,id LIMIT 1
                    ) t ON true
                    WHERE ${kafka ? claimableKafkaLease : "true"}
                ), claimed AS (
                    UPDATE pma_platform.session_leases l
                    SET epoch=l.epoch+${kafka ? "0" : "1"}, lease_id=gen_random_uuid(),
                        lease_until=clock_timestamp()+$1::bigint*interval '1 millisecond'
                    FROM candidate c WHERE l.session_id=c.session_id
                    RETURNING l.session_id,l.epoch,l.lease_id,
                        coalesce(l.kafka_partition,c.fence_partition) AS kafka_partition,
                        coalesce(l.kafka_offset,c.fence_offset) AS kafka_offset
                ), started AS (
                    UPDATE pma_platform.turns t SET state='running'
                    FROM candidate c JOIN claimed USING (session_id) WHERE t.id=c.id
                    RETURNING t.*,claimed.epoch,claimed.lease_id,claimed.kafka_partition,claimed.kafka_offset
                )
                SELECT t.*,m.content AS opening_content FROM started t
                JOIN candidate c USING (session_id)
                JOIN pma_platform.user_or_agent_messages m ON m.id=t.opening_message_id
                ORDER BY c.position
            `, [this.durationMs, locked.rows.map((row) => row.session_id), this.kafkaTopic ?? null]);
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
            const release = deadline === "NULL";
            const result = await client.query(`
                UPDATE pma_platform.session_leases
                SET lease_until=${deadline}${release ? ",lease_id=NULL,kafka_partition=$3,kafka_offset=$4" : ""}
                WHERE session_id=$1 AND lease_id=$2::uuid AND lease_until>clock_timestamp()
            `, [lease.sessionId, lease.leaseId, ...(release ? [position?.partition ?? null, position?.offset ?? null] : params)]);
            return result.rowCount === 1;
        });
    }
}
