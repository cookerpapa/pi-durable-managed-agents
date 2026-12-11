import type { Pool, PoolClient } from "pg";
import { inTransaction } from "./postgres.ts";
import type { SessionWakeNotifier } from "./session-wake-notifier.ts";
import { turnFromRow, type PlatformTurn, type TurnRow } from "./turn-record.ts";

export type SessionLease = Readonly<{ sessionId: string; epoch: string }>;
export type TurnClaim = SessionLease & { turn: PlatformTurn };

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
            SELECT epoch,lease_until FROM pma_platform.session_leases
            WHERE session_id=$1 FOR UPDATE
        )
        SELECT 1 FROM locked WHERE epoch=$2::bigint AND (epoch=0 OR lease_until>clock_timestamp())
    `, [sessionId, lease?.epoch ?? "0"]);
    if (valid.rowCount !== 1) throw new SessionLeaseLost(sessionId);
}

export class SessionLeases {
    private readonly pool: Pool;
    private readonly wake?: SessionWakeNotifier;
    readonly durationMs: number;

    constructor(pool: Pool, durationMs: number, wake?: SessionWakeNotifier) {
        if (!Number.isSafeInteger(durationMs) || durationMs < 1) throw new Error("Invalid Session lease duration");
        this.pool = pool;
        this.wake = wake;
        this.durationMs = durationMs;
    }

    async claimNext(excludedSessions: readonly string[] = []): Promise<TurnClaim | undefined> {
        return (await this.claimBatch(1, excludedSessions))[0];
    }

    claimBatch(limit: number, excludedSessions: readonly string[] = [], preferredSession?: string): Promise<TurnClaim[]> {
        if (!Number.isSafeInteger(limit) || limit < 1 || limit > MAX_SESSION_CLAIM_BATCH) {
            throw new Error("Invalid Session claim batch size");
        }
        return inTransaction(this.pool, "write", async (client) => {
            const locked = await client.query<{ session_id: string }>(`
                SELECT l.session_id FROM pma_platform.session_leases l
                JOIN LATERAL (
                    SELECT created_at FROM pma_platform.turns
                    WHERE session_id=l.session_id AND state IN ('queued','running')
                    ORDER BY created_at,id LIMIT 1
                ) t ON true
                WHERE (l.lease_until IS NULL OR l.lease_until<=clock_timestamp())
                  AND NOT (l.session_id=ANY($1::uuid[]))
                ORDER BY (l.session_id=$3::uuid) DESC NULLS LAST,l.lease_until NULLS LAST,t.created_at,l.session_id
                FOR UPDATE OF l SKIP LOCKED LIMIT $2
            `, [excludedSessions, limit, preferredSession ?? null]);
            if (locked.rows.length === 0) return [];
            // Re-read Turns under the lease locks. Settlement can commit between
            // the selection snapshot and acquiring a lock.
            const { rows } = await client.query<TurnRow & { epoch: string }>(`
                WITH candidate AS MATERIALIZED (
                    SELECT l.session_id,l.position,t.id FROM unnest($2::uuid[]) WITH ORDINALITY l(session_id,position)
                    JOIN LATERAL (
                        SELECT id FROM pma_platform.turns
                        WHERE session_id=l.session_id AND state IN ('queued','running')
                        ORDER BY (state='running') DESC,created_at,id LIMIT 1
                    ) t ON true
                ), claimed AS (
                    UPDATE pma_platform.session_leases l
                    SET epoch=l.epoch+1, lease_until=clock_timestamp()+$1::bigint*interval '1 millisecond'
                    FROM candidate c WHERE l.session_id=c.session_id
                    RETURNING l.session_id,l.epoch
                ), started AS (
                    UPDATE pma_platform.turns t SET state='running'
                    FROM candidate c JOIN claimed USING (session_id) WHERE t.id=c.id
                    RETURNING t.*,claimed.epoch
                )
                SELECT t.*,m.content AS opening_content FROM started t
                JOIN candidate c USING (session_id)
                JOIN pma_platform.user_or_agent_messages m ON m.id=t.opening_message_id
                ORDER BY c.position
            `, [this.durationMs, locked.rows.map((row) => row.session_id)]);
            return rows.map((claimed) => ({
                sessionId: claimed.session_id,
                epoch: claimed.epoch,
                turn: turnFromRow(claimed),
            }));
        });
    }

    renew(lease: SessionLease): Promise<boolean> {
        return this.updateCurrent(lease, "clock_timestamp()+$3::bigint*interval '1 millisecond'", [this.durationMs]);
    }

    async finish(lease: SessionLease, recover: boolean): Promise<boolean> {
        const finished = await this.updateCurrent(lease, recover ? "clock_timestamp()" : "NULL");
        if (finished) this.wake?.markDirty();
        return finished;
    }

    private updateCurrent(lease: SessionLease, deadline: string, params: number[] = []): Promise<boolean> {
        return inTransaction(this.pool, "write", async (client) => {
            const result = await client.query(`
                WITH locked AS MATERIALIZED (
                    SELECT session_id,epoch,lease_until FROM pma_platform.session_leases
                    WHERE session_id=$1 FOR UPDATE
                )
                UPDATE pma_platform.session_leases l SET lease_until=${deadline}
                FROM locked WHERE l.session_id=locked.session_id
                  AND locked.epoch=$2::bigint AND locked.lease_until>clock_timestamp()
            `, [lease.sessionId, lease.epoch, ...params]);
            return result.rowCount === 1;
        });
    }
}
