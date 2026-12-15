import { randomUUID } from "node:crypto";
import { ROOT_CONVERSATION_ID, type ConversationId, type SubmissionRecord, type UserInput } from "@earendil-works/pi-durable";
import type { Pool, PoolClient } from "pg";
import { inTransaction } from "./postgres.ts";
import { assertSessionWrite, lockSessionFencing, type SessionLease } from "./session-leases.ts";
import type { SessionWakeNotifier } from "./session-wake-notifier.ts";
import type { UserMailMode } from "./user-mailbox.ts";

export type MailTarget = { sessionId: string; conversationId?: ConversationId };
export type ScheduledInput = { name:string; scheduledAt:string; timezone:string };
export type MailSource = "user" | "agent" | "schedule" | "system";
export type MailDraft = {
    source: "user" | "schedule";
    senderId: string;
    requestKey: string;
    mode: UserMailMode;
    content: UserInput;
};

type MailState = "pending" | "sending" | "handed_off" | "withdrawn";
type MailRow = {
    id: string;
    source: MailSource;
    sender_id: string;
    mode: UserMailMode;
    content: string;
    position: string;
    state: MailState;
    created_at: Date;
};
type MailReceiptRow = MailRow & { native_record: string | null };
type ReservationRow = MailRow & { sender_name: string | null };

const reservationFields = `m.*, CASE WHEN m.source='agent'
    THEN pma_platform.agent_path(m.sender_id::uuid) END AS sender_name`;
type EditResult = "updated" | "unchanged" | "unavailable" | "not_pending";

const nativePrefix = "platform-mail:";
export const platformMailRequestId = (id: string): string => nativePrefix + id;

const matchNativeSubmission = `s.session_id = m.session_id
    AND s.conversation_id = 1
    AND s.request_id = to_json('${nativePrefix}' || m.id::text)::text`;
export function requireRoot(target: MailTarget): void {
    if (target.conversationId !== undefined && target.conversationId !== ROOT_CONVERSATION_ID) throw new Error("Platform mail and settings require the Session root");
}

function message(row: MailRow) {
    const decoded = JSON.parse(row.content);
    const schedule: ScheduledInput | undefined = row.source==="schedule" ? decoded?.schedule : undefined;
    return {
        id: row.id,
        source: row.source,
        senderId: row.sender_id,
        mode: row.mode,
        content: (schedule ? decoded.message : decoded) as UserInput,
        ...(schedule && { schedule }),
        state: row.state,
        createdAt: row.created_at,
    };
}

function receipt(row: MailReceiptRow) {
    const native = row.native_record === null ? undefined : JSON.parse(row.native_record) as SubmissionRecord;
    return { ...message(row), submissionId: native?.id,
        submissionStatus: native?.status, entryId: native?.entry };
}

function reservation(row: ReservationRow) {
    return { ...message(row), senderName: row.sender_name };
}

function checkMode(mode: unknown): void {
    if (mode !== "steer" && mode !== "followUp") throw new Error("Invalid platform mail mode");
}

/** The platform can durably accept mail before the target has Pi storage or a Worker. */
export class PlatformMailbox {
    private readonly pool: Pool;
    private readonly wake?: SessionWakeNotifier;

    constructor(pool: Pool, wake?: SessionWakeNotifier) {
        this.pool = pool;
        this.wake = wake;
    }

    async accept(target: MailTarget, draft: MailDraft) {
        requireRoot(target);
        checkMode(draft.mode);
        if (!["user", "schedule"].includes(draft.source)) throw new Error("Invalid mail source");
        if (!draft.senderId.trim() || !draft.requestKey.trim()) throw new Error("Mail requires a sender and request key");
        const id = randomUUID();
        const { rows: [saved] } = await this.pool.query<MailRow & { opened: boolean }>(
            "SELECT (a.mail).*,a.opened FROM pma_platform.accept_mail($1,$2,$3,$4,$5,$6,$7) a",
            [target.sessionId, draft.source, draft.senderId, draft.requestKey,
                draft.mode, JSON.stringify(draft.content), id],
        );
        if (saved.id === id) this.wake?.markDirty(saved.opened ? undefined : target);
        return message(saved);
    }

    /** Look up delivery and the committed native Entry receipt in one PostgreSQL snapshot. */
    async status(target: MailTarget, id: string) {
        requireRoot(target);
        const { rows } = await this.pool.query<MailReceiptRow>(`
            SELECT m.*, s.record AS native_record FROM pma_platform.user_or_agent_messages m
            LEFT JOIN pi_durable.submissions s ON ${matchNativeSubmission}
            WHERE m.session_id=$1 AND m.id=$2 AND m.content IS NOT NULL
              AND NOT EXISTS (SELECT FROM pma_platform.session_fencing WHERE session_id=$1 AND retired_at IS NOT NULL)
        `, [target.sessionId, id]);
        return rows[0] && receipt(rows[0]);
    }

    /** Compose this with the history loader on the same PG snapshot when refreshing a page. */
    async pendingUser(target: MailTarget, userId: string, snapshot: Pool | PoolClient = this.pool) {
        requireRoot(target);
        const { rows } = await snapshot.query<MailReceiptRow>(`
            SELECT m.*, s.record AS native_record FROM pma_platform.user_or_agent_messages m
            LEFT JOIN pi_durable.submissions s ON ${matchNativeSubmission}
            WHERE m.session_id=$1 AND m.source='user' AND m.sender_id=$2 AND m.content IS NOT NULL
              AND NOT EXISTS (SELECT FROM pma_platform.session_fencing WHERE session_id=$1 AND retired_at IS NOT NULL)
              AND m.state IN ('pending', 'sending', 'handed_off')
              AND (s.status IS NULL OR s.status='queued')
            ORDER BY m.position
        `, [target.sessionId, userId]);
        return rows.map(receipt);
    }

    moveUser(
        target: MailTarget,
        userId: string,
        input: { id: string; relativeTo: string; position: "before" | "after" },
        db?: PoolClient,
    ): Promise<EditResult> {
        if (input.position !== "before" && input.position !== "after") throw new Error("Invalid move position");
        return this.write(target, async (client) => {
            const source = await this.findUser(client, target, userId, input.id);
            const anchor = await this.findUser(client, target, userId, input.relativeTo);
            if (!source || !anchor) return "unavailable";
            if (source.state !== "pending" || anchor.state !== "pending") return "not_pending";
            if (source.id === anchor.id) return "unchanged";
            const { rows } = await client.query<{ id: string; position: string }>(`
                SELECT id,position FROM pma_platform.user_or_agent_messages m
                WHERE session_id=$1 AND sender_id=$2 AND source='user' AND state='pending'
                  AND position BETWEEN LEAST($3::bigint,$4::bigint) AND GREATEST($3::bigint,$4::bigint)
                ORDER BY position
            `, [target.sessionId, userId, source.position, anchor.position]);
            const ids = rows.map((row) => row.id);
            const from = ids.indexOf(source.id);
            const insertion = ids.indexOf(anchor.id) + (input.position === "after" ? 1 : 0);
            const to = insertion - (from < insertion ? 1 : 0);
            if (from === to) return "unchanged";
            ids.splice(from, 1);
            ids.splice(to, 0, source.id);
            await client.query(`
                UPDATE pma_platform.user_or_agent_messages m SET position=v.position
                FROM unnest($2::uuid[], $3::bigint[]) AS v(id,position)
                WHERE m.session_id=$1 AND m.id=v.id AND m.position<>v.position
            `, [target.sessionId, ids, rows.map((row) => row.position)]);
            return "updated";
        }, undefined, db);
    }

    async changeUserMode(target: MailTarget, userId: string, id: string, mode: UserMailMode, db?: PoolClient): Promise<EditResult> {
        checkMode(mode);
        const changed = await this.write<EditResult>(target, async (client) => {
            const current = await this.findUser(client, target, userId, id);
            if (!current) return "unavailable";
            if (current.state !== "pending") return "not_pending";
            if (current.mode === mode) return "unchanged";
            await client.query("UPDATE pma_platform.user_or_agent_messages SET mode=$2 WHERE id=$1", [id, mode]);
            return "updated";
        }, undefined, db);
        if (!db && changed === "updated") this.wake?.markDirty(target);
        return changed;
    }

    withdrawUser(target: MailTarget, userId: string, id: string, db?: PoolClient) {
        return this.write(target, async (client) => {
            const current = await this.findUser(client, target, userId, id);
            if (!current) return { status: "unavailable" as const };
            if (current.state !== "pending" && current.state !== "withdrawn") {
                return { status: "not_pending" as const };
            }
            if (current.state === "pending") {
                await client.query("UPDATE pma_platform.user_or_agent_messages SET state='withdrawn' WHERE id=$1", [id]);
                await client.query(`
                    SELECT pma_platform.settle_session_turn($1,true)
                    WHERE EXISTS (SELECT 1 FROM pma_platform.turns WHERE session_id=$1 AND state='queued')
                `, [target.sessionId]);
            }
            return { status: "withdrawn" as const, content: message(current).content };
        }, undefined, db);
    }

    async pendingWork(ids: readonly string[]) {
        return (await this.pool.query<{ session_id: string; conversation_id: string | null; stop_id: string | null }>(`
            SELECT DISTINCT session_id,1::bigint AS conversation_id,NULL::uuid AS stop_id
            FROM pma_platform.user_or_agent_messages WHERE session_id=ANY($1::uuid[]) AND state='pending'
            UNION ALL
            SELECT session_id,NULL::bigint,id FROM pma_platform.turns
              WHERE session_id=ANY($1::uuid[]) AND state='running' AND stop_requested
            UNION ALL
            SELECT DISTINCT session_id,NULL::bigint,NULL::uuid FROM pma_platform.tool_operations
              WHERE result IS NOT NULL AND session_id=ANY($1::uuid[])
        `, [ids])).rows;
    }

    /** On takeover the projected prefix has already retired every adopted reservation. */
    reserveSession(sessionId: string, lease: SessionLease | undefined, busy: boolean) {
        return inTransaction(this.pool, "write", async (client) => {
            await assertSessionWrite(client, sessionId, lease);
            const { rows } = await client.query<ReservationRow>(`
                WITH stopped AS (
                    SELECT FROM pma_platform.turns WHERE session_id=$1 AND state='running' AND stop_requested
                ), held AS MATERIALIZED (
                    SELECT * FROM pma_platform.user_or_agent_messages
                    WHERE session_id=$1 AND state='sending' AND NOT EXISTS (SELECT FROM stopped)
                ), first_mail AS (
                    UPDATE pma_platform.user_or_agent_messages SET state='sending'
                    WHERE NOT $2 AND NOT EXISTS (SELECT FROM stopped) AND NOT EXISTS (SELECT FROM held) AND id=(
                        SELECT id FROM pma_platform.user_or_agent_messages
                        WHERE session_id=$1 AND state='pending' ORDER BY position LIMIT 1
                    ) RETURNING *
                )
                SELECT ${reservationFields} FROM (SELECT * FROM held UNION ALL SELECT * FROM first_mail) m ORDER BY position
            `, [sessionId, busy]);
            return rows.map((row) => ({ ...reservation(row), conversationId: ROOT_CONVERSATION_ID }));
        });
    }

    /** Select one stable batch in mailbox order while the same lock excludes edits and new admissions. */
    reserveBatch(target: MailTarget, boundary: "steer" | "yield" | "idle", lease?: SessionLease) {
        return this.write(target, async (client) => {
            const { rows } = await client.query<ReservationRow>(`
                WITH selected AS MATERIALIZED (
                    SELECT id FROM pma_platform.user_or_agent_messages
                    WHERE session_id=$1 AND state='pending'
                      AND NOT EXISTS (SELECT FROM pma_platform.turns WHERE session_id=$1 AND state='running' AND stop_requested)
                      AND ($2='idle' OR mode='steer' OR ($2='yield' AND id=(
                          SELECT id FROM pma_platform.user_or_agent_messages
                          WHERE session_id=$1 AND state='pending' AND mode='followUp'
                          ORDER BY position LIMIT 1)))
                    ORDER BY position LIMIT CASE WHEN $2='idle' THEN 1 END
                ), held AS (
                    UPDATE pma_platform.user_or_agent_messages SET state='sending'
                    WHERE session_id=$1 AND id IN (SELECT id FROM selected) RETURNING *
                ) SELECT ${reservationFields} FROM held m ORDER BY position
            `, [target.sessionId, boundary]);
            return rows.map(reservation);
        }, { lease });
    }

    private async findUser(client: PoolClient, target: MailTarget, userId: string, id: string) {
        return (await client.query<MailRow>(`
            SELECT m.* FROM pma_platform.user_or_agent_messages m
            WHERE session_id=$1 AND id=$2 AND source='user' AND sender_id=$3
              AND NOT pma_platform.edit_pending($1)
              AND NOT EXISTS (SELECT FROM pma_platform.session_fencing WHERE session_id=$1 AND retired_at IS NOT NULL)
        `, [target.sessionId, id, userId])).rows[0];
    }

    private write<T>(
        target: MailTarget, change: (client: PoolClient) => Promise<T>, worker?: { lease?: SessionLease },
        locked?: PoolClient,
    ): Promise<T> {
        requireRoot(target);
        if (locked) return change(locked);
        return inTransaction(this.pool, "write", async (client) => {
            if (worker) await assertSessionWrite(client, target.sessionId, worker.lease);
            else await lockSessionFencing(client, target.sessionId);
            return change(client);
        });
    }
}
