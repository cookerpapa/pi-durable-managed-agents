import type { SubmissionRecord } from "@earendil-works/pi-durable";
import type { Pool } from "pg";
import { lockPlatformMailbox, platformMailRequestId, type MailTarget } from "./platform-mailbox.ts";
import { inTransaction } from "./postgres.ts";
import { assertSessionWrite, claimableKafkaLease, kafkaLeaseProjection, lockSessionLease, type SessionLease } from "./session-leases.ts";
import type { SessionWakeNotifier } from "./session-wake-notifier.ts";
import { openNextTurns, readAdmission } from "./turn-admission.ts";
import { turnFromRow, type TurnConfiguration, type TurnRow } from "./turn-record.ts";

export class PlatformTurns {
    private readonly pool: Pool;
    private readonly wake?: SessionWakeNotifier;

    constructor(pool: Pool, wake?: SessionWakeNotifier) {
        this.pool = pool;
        this.wake = wake;
    }

    async configure(target: MailTarget, desired: TurnConfiguration): Promise<void> {
        if (!desired.model.provider?.trim() || !desired.model.modelId?.trim()) throw new Error("A model choice is required");
        const opened = await inTransaction(this.pool, "write", async (client) => {
            await lockSessionLease(client, target.sessionId);
            await lockPlatformMailbox(client, target);
            await client.query(`
                INSERT INTO pma_platform.conversation_settings (session_id,conversation_id,desired_model,desired_workspace)
                VALUES ($1,$2,$3::jsonb,$4::jsonb)
                ON CONFLICT (session_id,conversation_id) DO UPDATE
                SET desired_model=excluded.desired_model,desired_workspace=excluded.desired_workspace
            `, [target.sessionId, target.conversationId, JSON.stringify(desired.model),
                desired.workspace == null ? null : JSON.stringify(desired.workspace)]);
            const admission = await readAdmission(client, target);
            return admission.waiting && !admission.busy && (await openNextTurns(client, [target])).length > 0;
        });
        if (opened) this.wake?.markDirty();
    }

    async manages(target: MailTarget): Promise<boolean> {
        const result = await this.pool.query(`
            SELECT 1 FROM pma_platform.conversation_settings WHERE session_id=$1 AND conversation_id=$2
        `, [target.sessionId, target.conversationId]);
        return result.rowCount === 1;
    }

    async openingReceipt(turn: { sessionId: string; conversationId: MailTarget["conversationId"]; openingMessageId: string }) {
        const { rows } = await this.pool.query<{ record: string }>(`
            SELECT record FROM pi_durable.submissions WHERE session_id=$1 AND conversation_id=$2 AND request_id=$3
        `, [turn.sessionId, turn.conversationId, JSON.stringify(platformMailRequestId(turn.openingMessageId))]);
        if (rows[0]) return JSON.parse(rows[0].record) as SubmissionRecord;
    }

    async markOpeningHandedOff(turn: { id: string; sessionId: string; conversationId: MailTarget["conversationId"]; openingMessageId: string },
        lease: SessionLease): Promise<void> {
        await inTransaction(this.pool, "write", async (client) => {
            await assertSessionWrite(client, turn.sessionId, lease);
            await lockPlatformMailbox(client, turn);
            const changed = await client.query(`
                UPDATE pma_platform.user_or_agent_messages m SET state='handed_off'
                FROM pma_platform.turns t
                WHERE t.id=$3 AND t.session_id=$1 AND t.conversation_id=$2
                  AND t.opening_message_id=m.id AND m.state IN ('pending','handed_off')
                  AND EXISTS (SELECT 1 FROM pi_durable.submissions s
                      WHERE s.session_id=$1 AND s.conversation_id=$2 AND s.request_id=$4)
            `, [turn.sessionId, turn.conversationId, turn.id, JSON.stringify(platformMailRequestId(turn.openingMessageId))]);
            if (changed.rowCount !== 1) throw new Error("The opening submission is not committed for this Turn");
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
                SELECT t.*,m.content AS opening_content FROM started t
                JOIN pma_platform.user_or_agent_messages m ON m.id=t.opening_message_id
                ORDER BY t.created_at,t.id
            `, [lease.sessionId]);
            return rows.map(turnFromRow);
        });
    }

    async running(sessionId: string) {
        const { rows } = await this.pool.query<TurnRow>(`
            SELECT t.*,m.content AS opening_content FROM pma_platform.turns t
            JOIN pma_platform.user_or_agent_messages m ON m.id=t.opening_message_id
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
