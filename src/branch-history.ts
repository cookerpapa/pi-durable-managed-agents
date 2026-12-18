import {
    ROOT_CONVERSATION_ID,
    type AgentState,
    type EntryId,
    type EntryRecord,
} from "@earendil-works/pi-durable";
import type { Pool, PoolClient } from "pg";
import { inTransaction, SessionQueries } from "./postgres.ts";
import { agentInstructions } from "./agent-harness.ts";
import type { TurnConfiguration } from "./turn-record.ts";

export type AgentMetadata = {
    next_id: string;
    next_seq: string;
    has_ranges: boolean;
    storage_binding: string | null;
    seed: AgentState | null;
    child: boolean;
};
export function initialAgent({ seed, child }: AgentMetadata) {
    if (!seed) return null;
    const { instructions, ...initial } = seed;
    if (child) return { ...initial, instructions: agentInstructions(instructions) };
    return instructions == null ? initial : seed;
}
export const agentMetadata = `
    SELECT s.next_id,s.next_seq,f.storage_binding,coalesce(h.spans<>'{[1,)}',false) AS has_ranges,
      CASE WHEN (a.child_session_id IS NOT NULL OR h.spans<>'{[1,)}') AND s.next_seq=1 THEN
        (SELECT desired_agent FROM pma_platform.sessions WHERE session_id=s.session_id)
      END AS seed, a.child_session_id IS NOT NULL AS child
    FROM pi_durable.sessions s
    JOIN pma_platform.session_fencing f ON f.session_id=s.session_id
    LEFT JOIN pma_platform.agent_links a ON a.child_session_id=s.session_id
    LEFT JOIN pma_platform.history_links h ON h.session_id=s.session_id AND h.source_session_id=s.session_id
    WHERE s.session_id=$1 AND f.retired_at IS NULL`;

export type Segment = { source: string; lo: number; hi: number };

export async function branchSegments(db: SessionQueries): Promise<Segment[]> {
    const rows = await db.all<{ source: string; lo: string; hi: string | null }>(`
        SELECT source_session_id AS source,lower(part) AS lo,upper(part)-1 AS hi
        FROM pma_platform.history_links,unnest(spans) part
        WHERE session_id=$1 ORDER BY lo DESC
    `);
    return rows.map(({ source, lo, hi }) => ({
        source,
        lo: Number(lo),
        hi: hi === null ? Number.MAX_SAFE_INTEGER : Number(hi),
    }));
}

export class HistoryConflict extends Error {}

export async function visibleAnswer(db: SessionQueries, through: number) {
    const entry = await db.get<{ source: string; record: string }>(
        `
        SELECT e.session_id AS source,e.record FROM pma_platform.history_links h
        JOIN pi_durable.entries e ON e.session_id=h.source_session_id AND e.conversation_id=1 AND e.id=$2
        WHERE h.session_id=$1 AND h.spans @> $2::bigint FOR SHARE OF e`,
        through,
    );
    const answer = entry && (JSON.parse(entry.record) as EntryRecord).model?.[0];
    if (
        !entry ||
        !answer ||
        answer.role !== "assistant" ||
        answer.stopReason === "toolUse" ||
        answer.stopReason === "deferred" ||
        answer.content.some((p) => p.type === "toolCall")
    )
        throw new HistoryConflict("Select a visible assistant answer");
    return entry.source;
}

/** Trusted caller authorizes the source and supplies the new family's own settings. */
export async function forkSession(
    pool: Pool,
    source: string,
    through: EntryId,
    sessionId: string,
    config: TurnConfiguration,
) {
    return inTransaction(pool, "write", (client) =>
        forkInTransaction(client, source, through, sessionId, config),
    );
}

export async function forkInTransaction(
    client: PoolClient,
    source: string,
    through: EntryId,
    sessionId: string,
    config: TurnConfiguration,
) {
    if (!Number.isSafeInteger(through) || through < 1 || !Number.isSafeInteger(through + 1))
        throw new HistoryConflict("Invalid fork point");
    if (!config.model?.provider?.trim() || !config.model.modelId?.trim())
        throw new HistoryConflict("A model choice is required");
    await client.query(`
        SELECT FROM pma_platform.tenant_members m
        JOIN pma_platform.sessions s ON (s.tenant_id,s.assigned_user_id)=(m.tenant_id,m.user_id)
        WHERE s.session_id=$1 FOR SHARE OF m
    `, [source]);
    const db = new SessionQueries(client, source);
    const parent = await db.get(`SELECT f.session_id FROM pma_platform.session_fencing f
        JOIN pma_platform.sessions USING (session_id)
        WHERE f.session_id=$1 AND pma_platform.available(sessions) AND f.retired_at IS NULL AND NOT f.epoch_reserved FOR UPDATE OF f`);
    if (!parent) throw new HistoryConflict("Unknown or recovering source Session");
    if (await db.get("SELECT 1 WHERE pma_platform.edit_pending($1)"))
        throw new HistoryConflict("History change pending");
    const origin = await visibleAnswer(db, through);
    const created = await client.query(
        `INSERT INTO pma_platform.session_fencing(session_id)
        VALUES ($1) ON CONFLICT DO NOTHING`,
        [sessionId],
    );
    if (!created.rowCount) {
        const existing = await client.query(
            `SELECT FROM pma_platform.history_links h
            WHERE h.session_id=$1 AND source_session_id=$2 AND upper(spans)-1=$3
            AND NOT EXISTS (SELECT FROM pma_platform.history_links
                WHERE session_id=$1 AND source_session_id<>$1 AND upper(spans)-1>$3)
            AND NOT EXISTS (SELECT FROM pma_platform.agent_links WHERE child_session_id=h.session_id)`,
            [sessionId, origin, through],
        );
        if (!existing.rowCount) throw new HistoryConflict("Fork target already exists");
        return sessionId;
    }
    if (await db.get("SELECT id FROM pma_platform.turns WHERE session_id=$1 AND state IN ('queued','running','sleeping')"))
        throw new HistoryConflict("Fork requires an idle source Session");
    const { model, thinkingLevel, instructions, workspace } = config;
    await client.query("INSERT INTO pi_durable.sessions(session_id,next_id) VALUES ($1,$2)", [
        sessionId,
        through + 1,
    ]);
    await client.query("SELECT pma_platform.inherit_history($1,$2,$3)", [source, sessionId, through]);
    await client.query(
        `INSERT INTO pma_platform.sessions(session_id,tenant_id,assigned_user_id,desired_agent,workspace_id,cwd)
        SELECT $1,tenant_id,assigned_user_id,$2,coalesce($3,workspace_id),coalesce($4,cwd)
        FROM pma_platform.sessions WHERE session_id=$5`,
        [sessionId, { model, thinkingLevel, instructions }, workspace?.workspaceId, workspace?.cwd, source],
    );
    return sessionId;
}

// Every inherited ID is below the child's allocator. Task attribution belongs to the source Session.
export async function readBranch(
    db: SessionQueries,
    segments: readonly Segment[],
    min: number,
    max: number,
    limit: number,
    direction: "ASC" | "DESC",
    marker: boolean,
    onRead?: (id: EntryId, bytes: number) => void,
): Promise<EntryRecord[]> {
    const ranges = segments
        .filter((s) => s.lo <= max && s.hi >= min)
        .map((s) => ({ source: s.source, lo: Math.max(s.lo, min), hi: Math.min(s.hi, max) }));
    if (!ranges.length) return [];
    const rows = await db.all<{ record: string }>(
        `
        SELECT e.record FROM jsonb_to_recordset($2::jsonb) AS origin(source uuid,lo bigint,hi bigint)
        CROSS JOIN LATERAL (
            SELECT id,record FROM pi_durable.entries
            WHERE session_id=origin.source AND conversation_id=1 AND id BETWEEN origin.lo AND origin.hi
              ${marker ? "AND head IS NOT NULL" : ""}
            ORDER BY id ${direction} LIMIT $3
        ) e
        WHERE origin.source<>$1
        ORDER BY e.id ${direction} LIMIT $3
    `,
        JSON.stringify(ranges),
        limit,
    );
    return rows.map((row) => {
        const { byTaskId: _sourceTask, ...entry } = JSON.parse(row.record) as EntryRecord;
        onRead?.(entry.id, Buffer.byteLength(row.record));
        return { ...entry, conversationId: ROOT_CONVERSATION_ID };
    });
}
