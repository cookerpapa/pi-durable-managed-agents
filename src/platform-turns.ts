import { ROOT_CONVERSATION_ID } from "@earendil-works/pi-durable";
import type { Pool } from "pg";
import { type MailTarget } from "./platform-mailbox.ts";
import { inTransaction } from "./postgres.ts";
import { assertSessionWrite, claimableKafkaLease, kafkaLeaseProjection, lockSessionLease, type SessionLease } from "./session-leases.ts";
import type { SessionWakeNotifier } from "./session-wake-notifier.ts";
import { turnFromRow, type TurnConfiguration, type TurnRow } from "./turn-record.ts";

export class PlatformTurns {
    private readonly pool: Pool;
    private readonly wake?: SessionWakeNotifier;

    constructor(pool: Pool, wake?: SessionWakeNotifier) {
        this.pool = pool;
        this.wake = wake;
    }

    async configure(target: MailTarget, desired: TurnConfiguration): Promise<void> {
        if (target.conversationId !== ROOT_CONVERSATION_ID) throw new Error("Platform configuration belongs to the root Pi Session");
        if (!desired.model.provider?.trim() || !desired.model.modelId?.trim()) throw new Error("A model choice is required");
        const opened = await inTransaction(this.pool, "write", async (client) => {
            await lockSessionLease(client, target.sessionId);
            await client.query(`
                INSERT INTO pma_platform.conversation_settings (session_id,conversation_id,desired_model,desired_workspace)
                VALUES ($1,$2,$3::jsonb,$4::jsonb)
                ON CONFLICT (session_id,conversation_id) DO UPDATE
                SET desired_model=excluded.desired_model,desired_workspace=excluded.desired_workspace
            `, [target.sessionId, target.conversationId, JSON.stringify(desired.model),
                desired.workspace == null ? null : JSON.stringify(desired.workspace)]);
            const { rows: [result] } = await client.query<{ id: string | null }>(
                "SELECT pma_platform.open_next_turn($1) AS id", [target.sessionId],
            );
            return result.id !== null;
        });
        if (opened) this.wake?.markDirty();
    }

    async manages(target: MailTarget): Promise<boolean> {
        const result = await this.pool.query(`
            SELECT 1 FROM pma_platform.conversation_settings WHERE session_id=$1 AND conversation_id=$2
        `, [target.sessionId, target.conversationId]);
        return result.rowCount === 1;
    }

    finishEmpty(lease: SessionLease, turnId: string) {
        return inTransaction(this.pool, "write", async (client) => {
            await assertSessionWrite(client, lease.sessionId, lease);
            const { rows: [result] } = await client.query<{ settled: boolean }>(
                `SELECT coalesce((SELECT pma_platform.settle_session_turn($1,true)
                    FROM pma_platform.turns WHERE id=$2 AND session_id=$1 AND state='running'), true) AS settled`,
                [lease.sessionId, turnId],
            );
            return result.settled;
        });
    }

    claimOwned(lease: SessionLease) {
        return inTransaction(this.pool, "write", async (client) => {
            await assertSessionWrite(client, lease.sessionId, lease);
            const { rows } = await client.query<TurnRow>(`
                WITH started AS (
                    UPDATE pma_platform.turns SET state='running'
                    WHERE session_id=$1 AND state='queued' RETURNING *
                )
                SELECT t.* FROM started t
                ORDER BY t.created_at,t.id
            `, [lease.sessionId]);
            return rows.map(turnFromRow);
        });
    }

    async running(sessionId: string) {
        const { rows } = await this.pool.query<TurnRow>(`
            SELECT t.* FROM pma_platform.turns t
            WHERE t.session_id=$1 AND t.state='running' ORDER BY t.created_at,t.id
        `, [sessionId]);
        return rows.map(turnFromRow);
    }

    async hasActive(sessionId: string): Promise<boolean> {
        const result = await this.pool.query(`
            SELECT 1 FROM pma_platform.turns WHERE session_id=$1 AND state IN ('queued','running') LIMIT 1
        `, [sessionId]);
        return result.rowCount === 1;
    }

    async pollSessions(limit: number, findClaimable: boolean, findOwned: boolean, kafkaTopic?: string) {
        const { rows: [due] } = await this.pool.query<{ claimable: string[]; ownedQueued: string[] }>(`
            SELECT CASE WHEN $3 THEN ARRAY(
                SELECT l.session_id FROM pma_platform.session_leases l
                ${kafkaLeaseProjection("$1")}
                WHERE (${kafkaTopic ? claimableKafkaLease : "l.lease_until IS NULL OR l.lease_until<=statement_timestamp()"})
                  AND EXISTS (SELECT 1 FROM pma_platform.turns t WHERE t.session_id=l.session_id
                    AND (${kafkaTopic ? "t.state='queued'" : "t.state IN ('queued','running')"}))
                ORDER BY l.session_id LIMIT $2
            ) ELSE ARRAY[]::uuid[] END AS claimable,
            CASE WHEN $4 THEN ARRAY(
                SELECT DISTINCT t.session_id FROM pma_platform.turns t
                JOIN pma_platform.session_leases l USING (session_id)
                WHERE t.state='queued' AND l.lease_until>statement_timestamp()
                ORDER BY t.session_id LIMIT $2
            ) ELSE ARRAY[]::uuid[] END AS "ownedQueued"
        `, [kafkaTopic ?? null, limit, findClaimable, findOwned]);
        return due;
    }
}
