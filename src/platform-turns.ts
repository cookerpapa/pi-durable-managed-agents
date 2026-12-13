import { agentInstructions } from "./agent-harness.ts";
import { ROOT_CONVERSATION_ID } from "@earendil-works/pi-durable";
import type { Pool } from "pg";
import type { MailTarget } from "./platform-mailbox.ts";
import { inTransaction } from "./postgres.ts";
import { assertSessionWrite, claimableTurns, lockSessionFencing, type SessionLease } from "./session-leases.ts";
import type { SessionWakeNotifier } from "./session-wake-notifier.ts";
import { turnFromRow, type AgentSettings, type TurnConfiguration, type TurnRow } from "./turn-record.ts";

export class PlatformTurns {
    private readonly pool: Pool;
    private readonly wake?: SessionWakeNotifier;

    constructor(pool: Pool, wake?: SessionWakeNotifier) {
        this.pool = pool;
        this.wake = wake;
    }

    async configure(target: MailTarget, desired: TurnConfiguration): Promise<void> {
        const root = target.conversationId === ROOT_CONVERSATION_ID;
        if (!root && desired.workspace !== undefined) throw new Error("Workspace settings belong to the physical Session");
        if (!desired.model.provider?.trim() || !desired.model.modelId?.trim()) throw new Error("A model choice is required");
        const opened = await inTransaction(this.pool, "write", async (client) => {
            await lockSessionFencing(client, target.sessionId, 1);
            if (!root && !(await client.query(
                "SELECT 1 FROM pi_durable.conversations WHERE session_id=$1 AND id=$2", [target.sessionId, target.conversationId],
            )).rowCount) throw new Error("Unknown Conversation");
            const { model, instructions, thinkingLevel, workspace } = desired;
            await client.query(`
                INSERT INTO pma_platform.conversation_settings AS c (session_id,conversation_id,desired_agent,desired_workspace)
                VALUES ($1,$2,$3::jsonb,$4::jsonb)
                ON CONFLICT (session_id,conversation_id) DO UPDATE
                SET desired_agent=c.desired_agent || excluded.desired_agent,
                    desired_workspace=CASE WHEN $5 THEN excluded.desired_workspace ELSE c.desired_workspace END
            `, [target.sessionId, target.conversationId, JSON.stringify({ model, instructions, thinkingLevel }),
                workspace == null ? null : JSON.stringify(workspace), workspace !== undefined]);
            const { rows: [result] } = await client.query<{ id: string | null }>(
                "SELECT pma_platform.open_next_turn($1) AS id", [target.sessionId],
            );
            return result.id !== null;
        });
        if (opened) this.wake?.markDirty();
    }

    async settings(target: MailTarget): Promise<AgentSettings | undefined> {
        const result = await this.pool.query<{ desired_agent: AgentSettings; child: boolean }>(
            `SELECT desired_agent, EXISTS(SELECT 1 FROM pma_platform.agent_links WHERE child_session_id=$1) AS child
             FROM pma_platform.conversation_settings WHERE session_id=$1 AND conversation_id=$2`,
            [target.sessionId, target.conversationId],
        );
        const row = result.rows[0];
        if (!row?.child) return row?.desired_agent;
        const { model, thinkingLevel, instructions } = row.desired_agent;
        return { model, thinkingLevel, instructions: agentInstructions(instructions) };
    }

    async active(sessionId: string) {
        const result = await this.pool.query<TurnRow>(
            "SELECT * FROM pma_platform.turns WHERE session_id=$1 AND state IN ('queued','running','sleeping')",
            [sessionId],
        );
        if (result.rows[0]) return turnFromRow(result.rows[0]);
    }

    requestStop(sessionId: string, turnId: string) {
        return inTransaction(this.pool, "write", async client => {
            const { rows } = await client.query<{ status: "stale" | "requested" | "already_requested" }>(
                "SELECT pma_platform.request_turn_stop($1,$2) AS status", [sessionId, turnId],
            );
            return rows[0].status;
        });
    }

    async continuationOffer(sessionId: string) {
        const { rows: [offer] } = await this.pool.query<{ stopped_turn: string; action: "mail" | "continue" | null }>(
            "SELECT * FROM pma_platform.continuation_offer($1)", [sessionId],
        );
        if (offer?.action) return { stoppedTurnId: offer.stopped_turn, action: offer.action };
    }

    async continueAfterStop(sessionId: string, stoppedTurnId: string) {
        const { rows: [result] } = await this.pool.query<{
            status: "queued" | "already_requested" | "stale" | "nothing_to_continue";
        }>("SELECT pma_platform.continue_after_stop($1,$2) AS status", [sessionId, stoppedTurnId]);
        if (result.status === "queued") this.wake?.markDirty();
        return result.status;
    }

    async resumeMail(sessionId: string) {
        const opened = await inTransaction(this.pool, "write", async client => {
            await lockSessionFencing(client, sessionId);
            const changed = await client.query(`
                UPDATE pma_platform.conversation_settings SET auto_wake_paused=false
                WHERE session_id=$1 AND conversation_id=1 AND auto_wake_paused AND NOT EXISTS
                  (SELECT FROM pma_platform.turns WHERE session_id=$1 AND state IN ('queued','running','sleeping'))
            `, [sessionId]);
            if (!changed.rowCount) return false;
            return (await client.query("SELECT pma_platform.open_next_turn($1) AS id",[sessionId])).rows[0].id !== null;
        });
        if (opened) this.wake?.markDirty();
        return opened;
    }

    async park(lease: SessionLease, at?: number) {
        return inTransaction(this.pool, "write", async client => {
            const { rows } = await client.query("SELECT pma_platform.park_turn($1,$2,$3,$4) AS parked",
                [lease.sessionId, lease.epoch, lease.leaseId, at === undefined ? null : new Date(at)]);
            return rows[0].parked as boolean;
        });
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
            ${claimableTurns(kafkaTopic !== undefined, "poll")}
            ORDER BY t.created_at,t.session_id LIMIT $1
        `, [limit]);
        return { claimable: rows.map((row) => row.session_id) };
    }
}
