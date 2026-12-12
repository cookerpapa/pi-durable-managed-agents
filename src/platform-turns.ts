import { ROOT_CONVERSATION_ID } from "@earendil-works/pi-durable";
import type { Pool } from "pg";
import { type MailTarget } from "./platform-mailbox.ts";
import { inTransaction } from "./postgres.ts";
import { assertSessionWrite, claimableDirectLease, claimableKafkaLease, kafkaLeaseProjection, lockSessionFencing, type SessionLease } from "./session-leases.ts";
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
            await lockSessionFencing(client, target.sessionId, 1);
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

    async leaseState(lease: SessionLease, turnId: string): Promise<"running" | "completed" | undefined> {
        const result = await this.pool.query<{ state: "running" | "completed" }>(`
            SELECT t.state FROM pma_platform.turns t JOIN pma_platform.session_fencing f USING (session_id)
            WHERE t.session_id=$1 AND t.id=$2 AND f.epoch=$4 AND NOT f.epoch_reserved
              AND ((t.state='running' AND t.lease_id=$3) OR t.state='completed')
        `, [lease.sessionId, turnId, lease.leaseId, lease.epoch]);
        return result.rows[0]?.state;
    }

    async running(sessionId: string) {
        const { rows } = await this.pool.query<TurnRow>(`
            SELECT t.* FROM pma_platform.turns t
            WHERE t.session_id=$1 AND t.state='running' ORDER BY t.created_at,t.id
        `, [sessionId]);
        return rows.map(turnFromRow);
    }

    async pollSessions(limit: number, findClaimable: boolean, kafkaTopic?: string) {
        if (!findClaimable) return { claimable: [] };
        const { rows } = await this.pool.query<{ session_id: string }>(`
            SELECT l.session_id FROM pma_platform.session_fencing l
            ${kafkaLeaseProjection}
            WHERE (${kafkaTopic ? claimableKafkaLease : claimableDirectLease})
              AND EXISTS (SELECT 1 FROM pma_platform.turns t WHERE t.session_id=l.session_id
                AND (${kafkaTopic ? "t.state='queued'" : "t.state IN ('queued','running')"}))
            ORDER BY l.session_id LIMIT $1
        `, [limit]);
        return { claimable: rows.map((row) => row.session_id) };
    }
}
