import { randomUUID } from "node:crypto";
import { LiveDoc, type ConversationId, type SubmissionRecord, type UserInput } from "@earendil-works/pi-durable";
import type { Pool, PoolClient } from "pg";
import { inTransaction, SessionQueries } from "./postgres.ts";
import { assertSessionWrite, lockSessionLease, SessionLeaseLost, type SessionLease } from "./session-leases.ts";
import type { SessionWakeNotifier } from "./session-wake-notifier.ts";
import { readConversationDocument } from "./storage.ts";
import type { UserMailMode } from "./user-mailbox.ts";

export type MailTarget = { sessionId: string; conversationId: ConversationId };
export type MailSource = "user" | "agent" | "schedule";
export type MailDraft = {
    source: MailSource;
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
    opening?: boolean;
};
type MailReceiptRow = MailRow & { native_record: string | null };
type MailAdmission = MailRow & { turn_id: string | null; opened: boolean; created: boolean; needs_live_read: boolean };
type EditResult = "updated" | "unchanged" | "unavailable" | "not_pending";

const nativePrefix = "platform-mail:";
export const platformMailRequestId = (id: string): string => nativePrefix + id;

const matchNativeSubmission = `s.session_id = m.session_id
    AND s.conversation_id = m.conversation_id
    AND s.request_id = to_json('${nativePrefix}' || m.id::text)::text`;
const isOpening = `EXISTS (
    SELECT 1 FROM pma_platform.turns t WHERE t.session_id=m.session_id AND t.conversation_id=m.conversation_id
    AND t.opening_message_id=m.id AND t.state IN ('queued','running')
)`;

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
    return { ...message(row), opening: row.opening === true, submissionId: native?.id,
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

    async accept(target: MailTarget, draft: MailDraft, lease?: SessionLease) {
        checkMode(draft.mode);
        if (!draft.senderId.trim() || !draft.requestKey.trim()) throw new Error("Mail requires a sender and request key");
        if (lease && lease.sessionId !== target.sessionId) throw new SessionLeaseLost(target.sessionId);
        const values = [target.sessionId, target.conversationId, draft.source, draft.senderId, draft.requestKey,
            draft.mode, JSON.stringify(draft.content), randomUUID(), lease?.leaseId ?? null];
        async function admit(connection: Pool | PoolClient, busy: boolean | null = null) {
            try {
                const { rows: [result] } = await connection.query<MailAdmission>(`
                    SELECT (a.mail).*,a.turn_id,a.opened,a.created,a.needs_live_read
                    FROM pma_platform.accept_mail($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) a
                `, [...values, busy]);
                return result;
            } catch (error) {
                if (error instanceof Error && "code" in error && error.code === "PMA01") {
                    throw new SessionLeaseLost(target.sessionId);
                }
                throw error;
            }
        }

        let saved = await admit(this.pool);
        if (saved.needs_live_read) {
            saved = await inTransaction(this.pool, "write", async (client) => {
                if (lease) await assertSessionWrite(client, target.sessionId, lease);
                else await lockSessionLease(client, target.sessionId);
                const live = await readConversationDocument(
                    new SessionQueries(client, target.sessionId), target.conversationId, LiveDoc.definition.kind,
                );
                return admit(client, live?.value.run !== undefined);
            });
        }
        if (saved.created && (saved.opened || saved.mode === "steer")) {
            this.wake?.markDirty(saved.mode === "steer" && !saved.turn_id ? target : undefined);
        }
        return { ...message(saved), turnId: saved.turn_id };
    }

    /** Look up delivery and the committed native Entry receipt in one PostgreSQL snapshot. */
    async status(target: MailTarget, id: string) {
        const { rows } = await this.pool.query<MailReceiptRow>(`
            SELECT m.*, s.record AS native_record, ${isOpening} AS opening FROM pma_platform.user_or_agent_messages m
            LEFT JOIN pi_durable.submissions s ON ${matchNativeSubmission}
            WHERE m.session_id=$1 AND m.conversation_id=$2 AND m.id=$3
        `, [target.sessionId, target.conversationId, id]);
        return rows[0] && receipt(rows[0]);
    }

    /** Compose this with the history loader on the same PG snapshot when refreshing a page. */
    async pendingUser(target: MailTarget, userId: string, snapshot: Pool | PoolClient = this.pool) {
        const { rows } = await snapshot.query<MailReceiptRow>(`
            SELECT m.*, s.record AS native_record, ${isOpening} AS opening FROM pma_platform.user_or_agent_messages m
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
            if (source.state !== "pending" || anchor.state !== "pending" || source.opening || anchor.opening) return "not_pending";
            if (source.id === anchor.id) return "unchanged";
            const { rows } = await client.query<{ id: string; position: string }>(`
                SELECT id,position FROM pma_platform.user_or_agent_messages m
                WHERE session_id=$1 AND conversation_id=$2 AND sender_id=$3 AND source='user' AND state='pending'
                  AND position BETWEEN LEAST($4::bigint,$5::bigint) AND GREATEST($4::bigint,$5::bigint)
                  AND NOT ${isOpening}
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
            if (current.state !== "pending" || current.opening) return "not_pending";
            if (current.mode === mode) return "unchanged";
            await client.query("UPDATE pma_platform.user_or_agent_messages SET mode=$2 WHERE id=$1", [id, mode]);
            return "updated";
        });
        if (changed === "updated" && mode === "steer") this.wake?.markDirty(target);
        return changed;
    }

    withdrawUser(target: MailTarget, userId: string, id: string) {
        return this.write(target, async (client) => {
            const current = await this.findUser(client, target, userId, id);
            if (!current) return { status: "unavailable" as const };
            if (current.opening || (current.state !== "pending" && current.state !== "withdrawn")) {
                return { status: "not_pending" as const };
            }
            if (current.state === "pending") {
                await client.query("UPDATE pma_platform.user_or_agent_messages SET state='withdrawn' WHERE id=$1", [id]);
            }
            return { status: "withdrawn" as const, content: message(current).content };
        });
    }

    async pendingSteerTargets(sessionIds: readonly string[]): Promise<MailTarget[]> {
        const { rows } = await this.pool.query<{ session_id: string; conversation_id: string }>(`
            SELECT DISTINCT m.session_id,m.conversation_id FROM pma_platform.user_or_agent_messages m
            WHERE m.session_id=ANY($1::uuid[]) AND m.state IN ('pending','sending')
              AND (m.state='sending' OR m.mode='steer') AND NOT ${isOpening}
        `, [sessionIds]);
        return rows.map((row) => ({ sessionId: row.session_id, conversationId: Number(row.conversation_id) as ConversationId }));
    }

    /** A recovering owner retries the same reservation before claiming another. */
    reserve(target: MailTarget, mode?: UserMailMode, lease?: SessionLease) {
        return this.write(target, async (client) => {
            const reserved = (await client.query<MailRow & { has_more: boolean }>(`
                WITH candidates AS MATERIALIZED (
                    SELECT m.id FROM pma_platform.user_or_agent_messages m
                    WHERE session_id=$1 AND conversation_id=$2 AND state IN ('pending','sending')
                      AND (state='sending' OR $3::text IS NULL OR mode=$3)
                      AND NOT ${isOpening}
                    ORDER BY (state='sending') DESC, position LIMIT 2
                )
                SELECT m.*,count(*) OVER ()>1 AS has_more FROM candidates
                JOIN pma_platform.user_or_agent_messages m USING (id)
                ORDER BY (m.state='sending') DESC,m.position LIMIT 1
            `, [target.sessionId, target.conversationId, mode ?? null])).rows[0];
            if (!reserved) return undefined;
            if (reserved.state === "pending") {
                await client.query("UPDATE pma_platform.user_or_agent_messages SET state='sending' WHERE id=$1", [reserved.id]);
            }
            return { ...message({ ...reserved, state: "sending" }), hasMore: reserved.has_more };
        }, { lease });
    }

    async confirmDelivery(target: MailTarget, id: string, lease?: SessionLease) {
        return this.write(target, async (client) => {
            const receipt = await client.query(`
                UPDATE pma_platform.user_or_agent_messages m SET state='handed_off'
                WHERE m.session_id=$1 AND m.conversation_id=$2 AND m.id=$3 AND m.state IN ('sending','handed_off')
                  AND EXISTS (SELECT 1 FROM pi_durable.submissions s WHERE ${matchNativeSubmission})
            `, [target.sessionId, target.conversationId, id]);
            if (receipt.rowCount !== 1) throw new Error("The native mail submission is not committed");
        }, { lease });
    }

    private async findUser(client: PoolClient, target: MailTarget, userId: string, id: string) {
        return (await client.query<MailRow>(`
            SELECT m.*, ${isOpening} AS opening FROM pma_platform.user_or_agent_messages m
            WHERE session_id=$1 AND conversation_id=$2 AND id=$3 AND source='user' AND sender_id=$4
        `, [target.sessionId, target.conversationId, id, userId])).rows[0];
    }

    private write<T>(
        target: MailTarget, change: (client: PoolClient) => Promise<T>, worker?: { lease?: SessionLease },
    ): Promise<T> {
        return inTransaction(this.pool, "write", async (client) => {
            if (worker) await assertSessionWrite(client, target.sessionId, worker.lease);
            await lockPlatformMailbox(client, target);
            return change(client);
        });
    }
}
