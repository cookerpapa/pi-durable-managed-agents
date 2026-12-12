import type { Pool, PoolClient } from "pg";
import { inTransaction } from "./postgres.ts";
import type { SessionRecord } from "./session-log.ts";
import type { SessionWakeNotifier } from "./session-wake-notifier.ts";
import { turnFromRow, type PlatformTurn, type TurnRow } from "./turn-record.ts";

export type SessionLease = Readonly<{ sessionId: string; epoch: string; leaseId: string }>;
export type TurnClaim = SessionLease & { turn: PlatformTurn; projectedNextSeq?: string };

export class SessionLeaseLost extends Error {
    constructor(sessionId: string) {
        super("The Pi Session write lease is no longer valid: " + sessionId);
        this.name = "SessionLeaseLost";
    }
}

export const MAX_SESSION_CLAIM_BATCH = 128;

export async function ensureSessionFencing(client: PoolClient, sessionId: string): Promise<void> {
    await client.query(`
        INSERT INTO pma_platform.session_fencing (session_id,epoch) VALUES ($1,0)
        ON CONFLICT (session_id) DO NOTHING
    `, [sessionId]);
}

export async function lockSessionFencing(client: PoolClient, sessionId: string, initialEpoch: 0 | 1 = 0): Promise<void> {
    // ON CONFLICT holds the Session lock even when the epoch is already initialized.
    await client.query(`
        INSERT INTO pma_platform.session_fencing (session_id,epoch) VALUES ($1,$2)
        ON CONFLICT (session_id) DO UPDATE SET epoch=excluded.epoch
        WHERE session_fencing.epoch < excluded.epoch
    `, [sessionId, initialEpoch]);
}

export async function assertSessionWrite(client: PoolClient, sessionId: string, lease?: SessionLease): Promise<void> {
    if (lease && lease.sessionId !== sessionId) throw new SessionLeaseLost(sessionId);
    const valid = await client.query<{ valid: boolean }>(
        "SELECT pma_platform.turn_writer_is_live($1,$2) AS valid", [sessionId, lease?.leaseId ?? null],
    );
    if (!valid.rows[0]?.valid) throw new SessionLeaseLost(sessionId);
}

export const claimableKafkaLease = `
    NOT l.epoch_reserved AND ((s.projected_open AND s.projected_epoch=l.epoch)
        OR (s.projected_epoch IS NULL AND l.epoch=1))
    AND NOT EXISTS (SELECT 1 FROM pma_platform.turns held WHERE held.session_id=l.session_id AND held.lease_id IS NOT NULL)
`;
export const claimableDirectLease = `
    NOT EXISTS (SELECT 1 FROM pma_platform.turns held
        WHERE held.session_id=l.session_id AND held.lease_id IS NOT NULL AND held.lease_until>clock_timestamp())
`;
export const kafkaLeaseProjection = "LEFT JOIN pi_durable.sessions s USING (session_id)";

export async function pendingKafkaFences(pool: Pool, limit: number): Promise<SessionRecord[]> {
    const { rows } = await pool.query<{ session_id: string; epoch: string }>(`
        SELECT session_id,epoch FROM pma_platform.session_fencing
        WHERE epoch_reserved ORDER BY session_id LIMIT $1
    `, [limit]);
    return rows.map(({ session_id, epoch }) => ({ kind: "fence", sessionId: session_id, epoch }));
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
            const locked = await client.query<{ session_id: string; uninitialized: boolean }>(`
                SELECT l.session_id,s.projected_epoch IS NULL AS uninitialized FROM pma_platform.session_fencing l
                ${kafkaLeaseProjection}
                JOIN LATERAL (
                    SELECT created_at FROM pma_platform.turns
                    WHERE session_id=l.session_id AND ${kafka ? "state='queued'" : "state IN ('queued','running')"}
                    ORDER BY created_at,id LIMIT 1
                ) t ON true
                WHERE (${kafka ? claimableKafkaLease : claimableDirectLease})
                  AND NOT (l.session_id=ANY($1::uuid[]))
                ORDER BY (l.session_id=$2::uuid) DESC NULLS LAST,t.created_at,l.session_id
                FOR UPDATE OF l SKIP LOCKED LIMIT $3
            `, [excludedSessions, preferredSession ?? null, limit]);
            if (locked.rows.length === 0) return [];
            let sessions = locked.rows.map((row) => row.session_id);

            if (kafka) {
                const initial = locked.rows.filter((row) => row.uninitialized).map((row) => row.session_id);
                if (initial.length) await client.query(`
                    INSERT INTO pi_durable.sessions (session_id,projected_epoch,projected_open)
                    SELECT session_id,1,true FROM unnest($1::uuid[]) AS initial(session_id)
                    ON CONFLICT (session_id) DO UPDATE SET projected_epoch=1,projected_open=true
                    WHERE sessions.projected_epoch IS NULL
                `, [initial]);
            } else {
                const eligible = await client.query<{ session_id: string }>(`
                    SELECT l.session_id FROM pma_platform.session_fencing l
                    WHERE l.session_id=ANY($1::uuid[]) AND (${claimableDirectLease})
                `, [sessions]);
                const eligibleIds = new Set(eligible.rows.map((row) => row.session_id));
                sessions = sessions.filter((id) => eligibleIds.has(id));
                if (sessions.length === 0) return [];
                await client.query(`
                    UPDATE pma_platform.session_fencing f SET epoch=CASE
                        WHEN f.epoch=0 THEN 1
                        WHEN EXISTS (SELECT 1 FROM pma_platform.turns t
                                     WHERE t.session_id=f.session_id AND t.state IN ('running','completed')) THEN f.epoch+1
                        ELSE f.epoch END
                    WHERE f.session_id=ANY($1::uuid[])
                `, [sessions]);
                await client.query(`
                    UPDATE pma_platform.turns SET lease_id=NULL,lease_until=NULL,
                        state=CASE WHEN state='running' THEN 'queued' ELSE state END
                    WHERE session_id=ANY($1::uuid[])
                      AND (lease_until<=clock_timestamp() OR (lease_id IS NULL AND state='running'))
                `, [sessions]);
            }
            await client.query("SELECT set_config('pma.lease_ms',$1,true)", [String(this.durationMs)]);
            const { rows } = await client.query<TurnRow & {
                epoch: string; lease_id: string; projected_next_seq: string | null;
            }>(`
                WITH candidate AS MATERIALIZED (
                    SELECT l.session_id,c.position,t.id,l.epoch,s.next_seq AS projected_next_seq
                    FROM unnest($1::uuid[]) WITH ORDINALITY c(session_id,position)
                    JOIN pma_platform.session_fencing l USING (session_id)
                    ${kafkaLeaseProjection}
                    JOIN pma_platform.turns t ON t.session_id=l.session_id AND t.state='queued'
                    WHERE ${kafka ? claimableKafkaLease : claimableDirectLease}
                ), started AS (
                    UPDATE pma_platform.turns t SET state='running'
                    FROM candidate c WHERE t.id=c.id
                    RETURNING t.*,c.epoch,c.projected_next_seq
                )
                SELECT t.* FROM started t JOIN candidate c USING (session_id)
                ORDER BY c.position
            `, [sessions]);
            return rows.map((claimed) => ({
                sessionId: claimed.session_id,
                epoch: claimed.epoch,
                leaseId: claimed.lease_id,
                projectedNextSeq: kafka ? claimed.projected_next_seq ?? undefined : undefined,
                turn: turnFromRow(claimed),
            }));
        });
    }

    renew(lease: SessionLease): Promise<boolean> {
        return this.updateDeadline(lease, this.durationMs);
    }

    async expire(lease: SessionLease): Promise<boolean> {
        const expired = await this.updateDeadline(lease, 0);
        if (expired) this.wake?.markDirty();
        return expired;
    }

    private updateDeadline(lease: SessionLease, durationMs: number): Promise<boolean> {
        return inTransaction(this.pool, "write", async (client) => {
            const locked = await client.query(`
                SELECT 1 FROM pma_platform.session_fencing WHERE session_id=$1 AND NOT epoch_reserved FOR UPDATE
            `, [lease.sessionId]);
            if (locked.rowCount !== 1) return false;
            const changed = await client.query(`
                UPDATE pma_platform.turns SET lease_until=clock_timestamp()+$3::bigint*interval '1 millisecond'
                WHERE session_id=$1 AND lease_id=$2::uuid AND lease_until>clock_timestamp()
            `, [lease.sessionId, lease.leaseId, durationMs]);
            return changed.rowCount === 1;
        });
    }
}
