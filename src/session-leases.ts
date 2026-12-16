import type { Pool, PoolClient } from "pg";
import { inTransaction } from "./postgres.ts";
import type { SessionRecord } from "./session-log.ts";
import type { SessionWakeNotifier } from "./session-wake-notifier.ts";
import { turnFromRow, type PlatformTurn, type TurnRow } from "./turn-record.ts";

export type SessionLease = Readonly<{ sessionId: string; epoch: string; leaseId: string }>;
export type RenewedProjection = Readonly<{ lease: SessionLease; nextSeq: string; deadline: number }>;
export type TurnClaim = SessionLease & {
    turn: PlatformTurn;
    agentPath: string;
    managed?: { tenant_id: string; assigned_user_id: string };
    projectedNextSeq?: string;
};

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

export function storageBinding(topic?: string) {
    if (topic !== undefined && !topic.trim()) throw new Error("Missing Kafka topic");
    return topic === undefined ? "postgres" : "kafka:" + topic;
}

const claimableKafkaLease = `
    l.epoch>0 AND NOT l.epoch_reserved
    AND NOT EXISTS (SELECT 1 FROM pma_platform.turns held WHERE held.session_id=l.session_id AND held.lease_id IS NOT NULL)
`;
const claimableDirectLease = `
    NOT l.epoch_reserved AND l.kafka_partition IS NULL AND NOT EXISTS (SELECT 1 FROM pma_platform.turns held
        WHERE held.session_id=l.session_id AND held.lease_id IS NOT NULL AND held.lease_until>clock_timestamp())
`;
const kafkaLeaseProjection = "LEFT JOIN pi_durable.sessions s USING (session_id)";
const queuedTurns = "SELECT session_id,created_at FROM pma_platform.turns WHERE state='queued'";
// Direct PG recovery also claims abandoned runs. Merge two ordered streams before applying the batch limit.
const expiredTurn = "state='running' AND (lease_id IS NULL OR lease_until<=statement_timestamp())";
const directTurns = `
    (${queuedTurns} ORDER BY created_at,session_id)
    UNION ALL
    (SELECT session_id,created_at FROM pma_platform.turns
     WHERE ${expiredTurn}
     ORDER BY created_at,session_id)
`;

export function claimableTurns(kafka: boolean, purpose: "poll" | "claim"): string {
    const checkStorage = kafka && purpose === "claim";
    // A locking scan must see the Turn itself so PG can recheck a concurrent claim before LIMIT.
    const candidates = kafka ? queuedTurns : purpose === "claim" ? queuedTurns + " OR (" + expiredTurn + ")" : directTurns;
    return `
        SELECT t.session_id${checkStorage ? ",s.session_id IS NULL AS uninitialized" : ""}
        FROM (${candidates}) t
        JOIN pma_platform.session_fencing l USING (session_id)
        ${checkStorage ? kafkaLeaseProjection : ""}
        WHERE l.retired_at IS NULL AND ${kafka ? claimableKafkaLease : claimableDirectLease}
          AND (l.storage_binding IS NULL OR l.storage_binding=${purpose === "poll" ? "$2" : "$3"})
    `;
}

export async function pendingKafkaFences(pool: Pool, limit: number, topic: string, after?: string): Promise<SessionRecord[]> {
    const { rows } = await pool.query<{ session_id: string; epoch: string }>(`
        SELECT session_id,epoch+1 AS epoch FROM pma_platform.session_fencing
        WHERE epoch_reserved AND storage_binding=$2 ${after ? "AND session_id > $3" : ""}
        ORDER BY session_id LIMIT $1
    `, [limit, storageBinding(topic), ...(after ? [after] : [])]);
    return rows.map(({ session_id, epoch }) => ({ kind: "fence", sessionId: session_id, epoch }));
}

type Renewal = { stop: boolean; busy: boolean; projection?: RenewedProjection };
type PendingRenewal = {
    lease: TurnClaim;
    refresh: boolean;
    resolve: (result?: Renewal) => void;
    reject: (error: unknown) => void;
};

export class SessionLeases {
    private renewals: PendingRenewal[] = [];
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
        const binding = storageBinding(this.kafkaTopic);
        return inTransaction(this.pool, "claim", async (client) => {
            type Candidate = { session_id: string; uninitialized?: boolean };
            const select = claimableTurns(kafka, "claim");
            // Recheck the queued Turn if another claim commits between the scan snapshot and row locking.
            const lock = "FOR UPDATE OF l,t SKIP LOCKED";
            const locked: Candidate[] = [];
            if (preferredSession) {
                const preferred = await client.query<Candidate>(`
                    ${select} AND t.session_id=$1 AND NOT (t.session_id=ANY($2::uuid[]))
                    ${lock} LIMIT 1
                `, [preferredSession, excludedSessions, binding]);
                locked.push(...preferred.rows);
            }
            if (locked.length < limit) {
                // SKIP LOCKED does not skip a Session already locked by this transaction.
                const skip = locked.length ? [...excludedSessions, locked[0].session_id] : excludedSessions;
                const rest = await client.query<Candidate>(`
                    ${select} AND NOT (t.session_id=ANY($1::uuid[]))
                    ORDER BY t.created_at,t.session_id
                    ${lock} LIMIT $2
                `, [skip, limit - locked.length, binding]);
                locked.push(...rest.rows);
            }
            if (!locked.length) return [];
            let sessions = locked.map((row) => row.session_id);

            if (kafka) {
                const initial = locked.filter((row) => row.uninitialized).map((row) => row.session_id);
                if (initial.length) await client.query(`
                    INSERT INTO pi_durable.sessions (session_id)
                    SELECT unnest($1::uuid[])
                    ON CONFLICT (session_id) DO NOTHING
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
                    UPDATE pma_platform.session_fencing f SET epoch=f.epoch+1
                    WHERE f.session_id=ANY($1::uuid[]) AND (
                        f.epoch=0 OR EXISTS (SELECT 1 FROM pma_platform.turns t
                          WHERE t.session_id=f.session_id AND t.state='running')
                    )
                `, [sessions]);
                await client.query(`
                    UPDATE pma_platform.turns SET lease_id=NULL,lease_until=NULL,
                        state=CASE WHEN state='running' THEN 'queued' ELSE state END
                    WHERE session_id=ANY($1::uuid[])
                      AND ((lease_id IS NOT NULL AND lease_until<=clock_timestamp())
                           OR (lease_id IS NULL AND state='running'))
                `, [sessions]);
            }
            await client.query(`
                WITH bound AS (
                    UPDATE pma_platform.session_fencing SET storage_binding=$3
                    WHERE session_id=ANY($2::uuid[]) AND storage_binding IS NULL
                ) SELECT set_config('pma.lease_ms',$1,true)
            `, [String(this.durationMs), sessions, binding]);
            const { rows } = await client.query<TurnRow & {
                epoch: string; lease_id: string; projected_next_seq: string | null; agent_path: string;
                tenant_id: string | null; assigned_user_id: string | null; available: boolean;
            }>(`
                WITH candidate AS MATERIALIZED (
                    SELECT l.session_id,c.position,t.id,l.epoch,s.next_seq AS projected_next_seq,
                        a.tenant_id,a.assigned_user_id,pma_platform.available(a) AS available
                    FROM unnest($1::uuid[]) WITH ORDINALITY c(session_id,position)
                    JOIN pma_platform.session_fencing l USING (session_id)
                    ${kafkaLeaseProjection}
                    LEFT JOIN pma_platform.sessions a ON a.session_id=l.session_id
                    JOIN pma_platform.turns t ON t.session_id=l.session_id AND t.state='queued'
                    WHERE l.storage_binding=$2 AND ${kafka ? claimableKafkaLease : claimableDirectLease}
                ), started AS (
                    UPDATE pma_platform.turns t SET state='running'
                    FROM candidate c WHERE t.id=c.id
                    RETURNING t.*,c.epoch,c.projected_next_seq,c.tenant_id,c.assigned_user_id,c.available
                )
                SELECT t.*,pma_platform.agent_path(t.session_id) AS agent_path FROM started t JOIN candidate c USING (session_id)
                ORDER BY c.position
            `, [sessions, binding]);
            for (const row of rows) {
                if (row.tenant_id && !row.available && !row.stop_requested) {
                    await client.query("SELECT pma_platform.request_turn_stop($1,$2)", [row.session_id, row.id]);
                    row.stop_requested = true;
                }
            }
            return rows.map((claimed) => ({
                sessionId: claimed.session_id,
                agentPath: claimed.agent_path,
                ...(claimed.tenant_id && claimed.assigned_user_id ? {
                    managed: { tenant_id: claimed.tenant_id, assigned_user_id: claimed.assigned_user_id },
                } : {}),
                epoch: claimed.epoch,
                leaseId: claimed.lease_id,
                projectedNextSeq: kafka ? claimed.projected_next_seq ?? undefined : undefined,
                turn: turnFromRow(claimed),
            }));
        });
    }

    renewWorker(lease: TurnClaim, refresh: boolean): Promise<Renewal | undefined> {
        return new Promise((resolve, reject) => {
            const group = this.renewals;
            group.push({ lease, refresh, resolve, reject });
            if (group.length === 1) queueMicrotask(() => {
                if (this.renewals === group) this.renewals = [];
                void this.renewGroup(group).catch(error => group.forEach(job => job.reject(error)));
            });
            if (group.length === 16) this.renewals = [];
        });
    }

    private async renewGroup(group: PendingRenewal[]) {
        const deadline = performance.now() + this.durationMs;
        const { rows } = await this.pool.query<{
            slot: string; must_stop: boolean; next_seq: string; busy: boolean;
        }>("SELECT * FROM pma_platform.renew_worker_leases($1,$2,$3,$4,$5,$6,$7)", [
            group.map(j => j.lease.sessionId), group.map(j => j.lease.leaseId),
            group.map(j => j.lease.epoch), group.map(j => j.refresh), group.map(j => !!j.lease.managed),
            storageBinding(this.kafkaTopic), this.durationMs,
        ]);
        const results = new Map(rows.map(row => [Number(row.slot) - 1, row]));
        for (const [index, job] of group.entries()) {
            const row = results.get(index);
            if (!row) { job.resolve(); continue; }
            try {
                const projection = job.refresh && !row.busy ? this.projection(job.lease, deadline, row.next_seq) : undefined;
                job.resolve({ stop: row.must_stop, busy: row.busy, projection });
            } catch (error) {
                job.reject(error);
            }
        }
    }

    async renew(lease: SessionLease): Promise<boolean> {
        return !!await this.updateDeadline(lease, this.durationMs);
    }

    async renewWithProjection(lease: SessionLease): Promise<RenewedProjection | undefined> {
        const deadline = performance.now() + this.durationMs;
        const row = await this.updateDeadline(lease, this.durationMs, true);
        if (!row) return;
        return this.projection(lease, deadline, row.next_seq);
    }

    private projection(lease: SessionLease, deadline: number, nextSeq?: string): RenewedProjection {
        if (nextSeq == null) throw new Error("Kafka Session metadata missing at renewal");
        return { lease, nextSeq, deadline };
    }

    async expire(lease: SessionLease): Promise<boolean> {
        const expired = !!await this.updateDeadline(lease, 0);
        if (expired) this.wake?.markDirty();
        return expired;
    }

    private updateDeadline(lease: SessionLease, durationMs: number, projection = false) {
        return inTransaction(this.pool, "write", async (client) => {
            const locked = await client.query(`
                SELECT 1 FROM pma_platform.session_fencing WHERE session_id=$1 AND epoch=$2
                    AND NOT epoch_reserved AND storage_binding=$3 FOR UPDATE
            `, [lease.sessionId, lease.epoch, storageBinding(this.kafkaTopic)]);
            if (locked.rowCount !== 1) return;
            const changed = await client.query<{ next_seq?: string }>(`
                UPDATE pma_platform.turns SET lease_until=clock_timestamp()+$3::bigint*interval '1 millisecond'
                WHERE session_id=$1 AND lease_id=$2::uuid AND state='running' AND lease_until>clock_timestamp()
                RETURNING ${projection ? "(SELECT next_seq FROM pi_durable.sessions WHERE session_id=$1)" : "NULL"} AS next_seq
            `, [lease.sessionId, lease.leaseId, durationMs]);
            return changed.rows[0];
        });
    }
}
