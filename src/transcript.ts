import type { Pool } from "pg";
import type { EntryRecord } from "@earendil-works/pi-durable";
import type { Message } from "@earendil-works/pi-ai";
import { PlatformMailEntry } from "./platform-mail-delivery.ts";
import { PlatformMailbox, type ScheduledInput } from "./platform-mailbox.ts";
import { inTransaction } from "./postgres.ts";
import type { WorkspaceChoice } from "./turn-record.ts";
import { unavailableDirectory } from "./workspace-context.ts";
import { readImage } from "./read-image.ts";
import { ControlError } from "./tenant-control.ts";

export type Reader = { tenantId: string; userId: string };
export const historyWindow = 50;

type Part = { type: "text"; text: string } | { type: "toolCall"; callId: string; name: string; arguments: unknown };
export type TranscriptEntry = { position: number } & (
    | {
          type: "input";
          source: "user" | "schedule" | "agent" | "system";
          messageId?: string;
          schedule?: ScheduledInput;
          senderName?: string;
          senderSessionId?: string;
          text: string;
      }
    | { type: "assistant"; parts: Part[]; outcome: "complete" | "interrupted" | "error" | "tools" }
    | { type: "toolResult"; callId: string; name: string; text: string; failed: boolean; image?: true; agentSessionId?: string; unavailableDirectory?: WorkspaceChoice }
    | { type: "compaction" | "reset" }
);

export function visibleText(content: Message["content"]): string {
    if (typeof content === "string") return content;
    return content.map((part) => (part.type === "text" ? part.text : part.type === "image" ? "[image]" : "")).join("");
}

function agentDestination(name: string, details: unknown) {
    if (!details || typeof details !== "object") return;
    const id = name === "subagent" && "sessionId" in details ? details.sessionId
        : name === "send_message" && "recipientId" in details ? details.recipientId : undefined;
    return typeof id === "string" ? id : undefined;
}

export function displayEntry(entry: EntryRecord, local = true, confirmed = true): TranscriptEntry | undefined {
    const position = entry.id,
        m = entry.model?.[0];
    if (entry.kind === "pi.compaction") return { position, type: "compaction" };
    if (entry.kind === "pi.reset") return { position, type: "reset" };
    if (PlatformMailEntry.is(entry) && m?.role === "user") {
        const { source, messageId } = entry.data;
        const named = entry.data.source === "agent" ? entry.data.senderName : undefined;
        const schedule = entry.data.source==="schedule" ? entry.data.schedule : undefined;
        const body = (named || schedule) && Array.isArray(m.content) ? m.content.slice(1) : m.content;
        return { position, type: "input", messageId, source, senderName: named, text: visibleText(body),
            ...(schedule && {schedule}), ...(local && named && { senderSessionId: entry.data.senderId }) };
    }
    if (entry.kind === "pi.user" && m?.role === "user")
        return { position, type: "input", source: "user", text: visibleText(m.content) };
    if (entry.kind === "pi.assistant" && m?.role === "assistant" && m.stopReason !== "deferred") {
        const parts: Part[] = [];
        for (const part of m.content) {
            if (part.type === "text" && part.text) parts.push({ type: "text", text: part.text });
            if (part.type === "toolCall" && (m.stopReason === "toolUse" || m.stopReason === "stop"))
                parts.push({ type: "toolCall", callId: part.id, name: part.name, arguments: part.arguments });
        }
        const outcome =
            m.stopReason === "aborted"
                ? "interrupted"
                : m.stopReason === "error"
                  ? "error"
                  : m.stopReason === "toolUse"
                    ? "tools"
                    : "complete";
        return { position, type: "assistant", parts, outcome };
    }
    if (entry.kind === "pi.tool-result" && m?.role === "toolResult") {
        const image = !m.isError && m.toolName === "read" && m.content[0]?.type === "image";
        return {
            position,
            type: "toolResult",
            callId: m.toolCallId,
            name: m.toolName,
            text: visibleText(image ? m.content.slice(1) : m.content),
            ...(image && confirmed && { image: true as const }),
            failed: m.isError,
            ...(local && !m.isError && { agentSessionId: agentDestination(m.toolName, m.details) }),
            ...(m.isError && { unavailableDirectory: unavailableDirectory(entry) }),
        };
    }
}

export async function transcriptImage(pool: Pool, actor: Reader, sessionId: string, position: number) {
    const { rows: [row] } = await pool.query<{ record: string }>(`
        SELECT e.record FROM pma_platform.sessions s
        JOIN pma_platform.tenant_members m ON (m.tenant_id,m.user_id)=(s.tenant_id,s.assigned_user_id)
        JOIN pma_platform.session_fencing f USING (session_id)
        JOIN pma_platform.history_links h ON h.session_id=s.session_id AND $4::bigint <@ h.spans
        JOIN pi_durable.entries e ON e.session_id=h.source_session_id AND e.id=$4 AND e.conversation_id=1
        WHERE s.session_id=$1 AND s.tenant_id=$2 AND s.assigned_user_id=$3 AND m.disabled_at IS NULL
            AND f.retired_at IS NULL`, [sessionId,actor.tenantId,actor.userId,position]);
    if (!row) throw new ControlError(404);
    const entry: EntryRecord = JSON.parse(row.record);
    const message = entry.model?.[0];
    const image = entry.kind === "pi.tool-result" && message?.role === "toolResult" &&
        message.toolName === "read" && !message.isError && readImage(message.content[0]);
    if (!image) throw new ControlError(404);
    return image;
}

export async function transcriptPage(pool: Pool, actor: Reader, sessionId: string, before?: number) {
    const mailbox = new PlatformMailbox(pool);
    return inTransaction(pool, "snapshot", async (db) => {
        const {
            rows: [access],
        } = await db.query<{ leaseId: string | null; nextSeq: string; revision: string | null }>(
            `
            SELECT CASE WHEN t.lease_until>clock_timestamp() AND NOT f.epoch_reserved THEN t.lease_id END AS "leaseId",
                coalesce(p.next_seq,1) AS "nextSeq",
                CASE WHEN NOT f.epoch_reserved AND NOT pma_platform.edit_pending(s.session_id)
                  THEN f.epoch::text || '/' || coalesce(p.next_seq,1)::text END AS revision
            FROM pma_platform.sessions s JOIN pma_platform.tenant_members m
                ON (m.tenant_id,m.user_id)=(s.tenant_id,s.assigned_user_id)
            JOIN pma_platform.session_fencing f ON f.session_id=s.session_id
            LEFT JOIN pi_durable.sessions p ON p.session_id=s.session_id
            LEFT JOIN pma_platform.turns t ON t.session_id=s.session_id AND t.state='running'
            WHERE s.session_id=$1 AND s.tenant_id=$2 AND s.assigned_user_id=$3 AND m.disabled_at IS NULL
              AND f.retired_at IS NULL`,
            [sessionId, actor.tenantId, actor.userId],
        );
        if (!access) throw new ControlError(404);
        const { rows } = await db.query<{ id: string; record: string; local_seq: string | null }>(
            `
            SELECT e.id,CASE WHEN octet_length(e.record)>65536 AND
                      e.record::json #>> '{model,0,content,0,type}'='image'
                    THEN (e.record::jsonb #- '{model,0,content,0,data}')::text ELSE e.record END AS record,
                CASE WHEN h.source_session_id=$1 THEN e.commit_seq END AS local_seq
            FROM pma_platform.history_links h
            CROSS JOIN LATERAL unnest(h.spans) span
            CROSS JOIN LATERAL (
                SELECT id,record,commit_seq FROM pi_durable.entries
                WHERE session_id=h.source_session_id AND conversation_id=1
                  AND id>=lower(span) AND id<least(upper(span),$2::bigint)
                ORDER BY id DESC LIMIT $3
            ) e WHERE h.session_id=$1 ORDER BY e.id DESC LIMIT $3`,
            [sessionId, before ?? "9223372036854775807", historyWindow + 1],
        );
        const more = rows.length > historyWindow;
        if (more) rows.pop();
        const cursor = more ? Number(rows.at(-1)!.id) : null;
        let lastAnswer = 0;
        const entries: TranscriptEntry[] = [];
        for (const row of rows.reverse()) {
            const item = displayEntry(JSON.parse(row.record), row.local_seq != null);
            if (!item) continue;
            if (item.type === "assistant" && row.local_seq) lastAnswer = Number(row.local_seq);
            entries.push(item);
        }
        const pending =
            before === undefined
                ? (await mailbox.pendingUser({ sessionId }, actor.userId, db)).map(({ id, mode, content, state }) => ({
                      editable: state === "pending",
                      messageId: id,
                      mode,
                      text: visibleText(content),
                  }))
                : [];
        return {
            leaseId: access.leaseId,
            lastAnswer,
            nextSeq: Number(access.nextSeq),
            page: { sessionId, revision: access.revision, entries, before: cursor, pending },
        };
    });
}
