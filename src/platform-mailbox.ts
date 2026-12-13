import { randomUUID } from "node:crypto";
import type { ConversationId, SubmissionRecord, UserInput } from "@earendil-works/pi-durable";
import type { Pool, PoolClient } from "pg";
import { inTransaction } from "./postgres.ts";
import { assertSessionWrite, lockSessionFencing, type SessionLease } from "./session-leases.ts";
import type { SessionWakeNotifier } from "./session-wake-notifier.ts";
import type { UserMailMode } from "./user-mailbox.ts";

export type MailTarget = { sessionId: string; conversationId: ConversationId };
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
type EditResult = "updated" | "unchanged" | "unavailable" | "not_pending";

const nativePrefix = "platform-mail:";
export const platformMailRequestId = (id: string): string => nativePrefix + id;

const matchNativeSubmission = `s.session_id = m.session_id
    AND s.conversation_id = m.conversation_id
    AND s.request_id = to_json('${nativePrefix}' || m.id::text)::text`;
export async function lockPlatformMailbox(client: PoolClient, target: MailTarget): Promise<void> {
    await client.query("SELECT pg_advisory_xact_lock(hashtextextended($1::uuid::text || ':' || $2::bigint::text, 0))",
        [target.sessionId, target.conversationId]);
}

function message(row: MailRow) {
    return {
        id: row.id,
        source: row.source,
        senderId: row.sender_id,
        mode: row.mode,
        content: JSON.parse(row.content) as UserInput,
        state: row.state,
        createdAt: row.created_at,
    };
}

function receipt(row: MailReceiptRow) {
    const native = row.native_record === null ? undefined : JSON.parse(row.native_record) as SubmissionRecord;
    return { ...message(row), submissionId: native?.id,
        submissionStatus: native?.status, entryId: native?.entry };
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
        checkMode(draft.mode);
        if (!["user", "schedule"].includes(draft.source)) throw new Error("Invalid mail source");
        if (!draft.senderId.trim() || !draft.requestKey.trim()) throw new Error("Mail requires a sender and request key");
        const id = randomUUID();
        const { rows: [saved] } = await this.pool.query<MailRow & { opened: boolean }>(
            "SELECT (a.mail).*,a.opened FROM pma_platform.accept_mail($1,$2,$3,$4,$5,$6,$7,$8) a",
            [target.sessionId, target.conversationId, draft.source, draft.senderId, draft.requestKey,
                draft.mode, JSON.stringify(draft.content), id],
        );
        if (saved.id === id) this.wake?.markDirty(saved.opened ? undefined : target);
        return message(saved);
    }

    /** Look up delivery and the committed native Entry receipt in one PostgreSQL snapshot. */
    async status(target: MailTarget, id: string) {
        const { rows } = await this.pool.query<MailReceiptRow>(`
            SELECT m.*, s.record AS native_record FROM pma_platform.user_or_agent_messages m
            LEFT JOIN pi_durable.submissions s ON ${matchNativeSubmission}
            WHERE m.session_id=$1 AND m.conversation_id=$2 AND m.id=$3
        `, [target.sessionId, target.conversationId, id]);
        return rows[0] && receipt(rows[0]);
    }

    /** Compose this with the history loader on the same PG snapshot when refreshing a page. */
    async pendingUser(target: MailTarget, userId: string, snapshot: Pool | PoolClient = this.pool) {
        const { rows } = await snapshot.query<MailReceiptRow>(`
            SELECT m.*, s.record AS native_record FROM pma_platform.user_or_agent_messages m
            LEFT JOIN pi_durable.submissions s ON ${matchNativeSubmission}
            WHERE m.session_id=$1 AND m.conversation_id=$2 AND m.source='user' AND m.sender_id=$3
              AND m.state IN ('pending', 'sending', 'handed_off')
              AND (s.status IS NULL OR s.status='queued')
            ORDER BY m.position
        `, [target.sessionId, target.conversationId, userId]);
        return rows.map(receipt);
    }

    moveUser(
        target: MailTarget,
        userId: string,
        input: { id: string; relativeTo: string; position: "before" | "after" },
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
                WHERE session_id=$1 AND conversation_id=$2 AND sender_id=$3 AND source='user' AND state='pending'
                  AND position BETWEEN LEAST($4::bigint,$5::bigint) AND GREATEST($4::bigint,$5::bigint)
                ORDER BY position
            `, [target.sessionId, target.conversationId, userId, source.position, anchor.position]);
            const ids = rows.map((row) => row.id);
            const from = ids.indexOf(source.id);
            const insertion = ids.indexOf(anchor.id) + (input.position === "after" ? 1 : 0);
            const to = insertion - (from < insertion ? 1 : 0);
            if (from === to) return "unchanged";
            ids.splice(from, 1);
            ids.splice(to, 0, source.id);
            await client.query(`
                UPDATE pma_platform.user_or_agent_messages m SET position=v.position
                FROM unnest($3::uuid[], $4::bigint[]) AS v(id,position)
                WHERE m.session_id=$1 AND m.conversation_id=$2 AND m.id=v.id AND m.position<>v.position
            `, [target.sessionId, target.conversationId, ids, rows.map((row) => row.position)]);
            return "updated";
        });
    }

    async changeUserMode(target: MailTarget, userId: string, id: string, mode: UserMailMode): Promise<EditResult> {
        checkMode(mode);
        const changed = await this.write<EditResult>(target, async (client) => {
            const current = await this.findUser(client, target, userId, id);
            if (!current) return "unavailable";
            if (current.state !== "pending") return "not_pending";
            if (current.mode === mode) return "unchanged";
            await client.query("UPDATE pma_platform.user_or_agent_messages SET mode=$2 WHERE id=$1", [id, mode]);
            return "updated";
        });
        if (changed === "updated") this.wake?.markDirty(target);
        return changed;
    }

    withdrawUser(target: MailTarget, userId: string, id: string) {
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
        });
    }

    async pendingWork(ids: readonly string[]) {
        return (await this.pool.query<{ session_id: string; conversation_id: string | null; stop_id: string | null }>(`
            SELECT DISTINCT session_id,conversation_id,NULL::uuid AS stop_id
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
            const { rows } = await client.query<MailRow & { conversation_id: string }>(`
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
                SELECT * FROM held UNION ALL SELECT * FROM first_mail ORDER BY position
            `, [sessionId, busy]);
            return rows.map((row) => ({ ...message(row), conversationId: Number(row.conversation_id) as ConversationId }));
        });
    }

    /** Select one stable batch in mailbox order while the same lock excludes edits and new admissions. */
    reserveBatch(target: MailTarget, boundary: "steer" | "yield" | "idle", lease?: SessionLease) {
        return this.write(target, async (client) => {
            const { rows } = await client.query<MailRow>(`
                WITH selected AS MATERIALIZED (
                    SELECT id FROM pma_platform.user_or_agent_messages
                    WHERE session_id=$1 AND conversation_id=$2 AND state='pending'
                      AND NOT EXISTS (SELECT FROM pma_platform.turns WHERE session_id=$1 AND state='running' AND stop_requested)
                      AND ($3='idle' OR mode='steer' OR ($3='yield' AND id=(
                          SELECT id FROM pma_platform.user_or_agent_messages
                          WHERE session_id=$1 AND conversation_id=$2 AND state='pending' AND mode='followUp'
                          ORDER BY position LIMIT 1)))
                    ORDER BY position LIMIT CASE WHEN $3='idle' THEN 1 END
                ), held AS (
                    UPDATE pma_platform.user_or_agent_messages SET state='sending'
                    WHERE session_id=$1 AND id IN (SELECT id FROM selected) RETURNING *
                ) SELECT * FROM held ORDER BY position
            `, [target.sessionId, target.conversationId, boundary]);
            return rows.map(message);
        }, { lease });
    }

    private async findUser(client: PoolClient, target: MailTarget, userId: string, id: string) {
        return (await client.query<MailRow>(`
            SELECT m.* FROM pma_platform.user_or_agent_messages m
            WHERE session_id=$1 AND conversation_id=$2 AND id=$3 AND source='user' AND sender_id=$4
        `, [target.sessionId, target.conversationId, id, userId])).rows[0];
    }

    private write<T>(
        target: MailTarget, change: (client: PoolClient) => Promise<T>, worker?: { lease?: SessionLease },
    ): Promise<T> {
        return inTransaction(this.pool, "write", async (client) => {
            if (worker) await assertSessionWrite(client, target.sessionId, worker.lease);
            else await lockSessionFencing(client, target.sessionId);
            await lockPlatformMailbox(client, target);
            return change(client);
        });
    }
}
