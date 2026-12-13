import { ROOT_CONVERSATION_ID, type AgentState, type EntryId, type EntryRecord } from "@earendil-works/pi-durable";
import type { SessionQueries } from "./postgres.ts";

export type AgentMetadata = { next_id: string; next_seq: string; fork_entry_id: string | null; seed: AgentState | null };
export const agentMetadata = `
    SELECT s.next_id,s.next_seq,a.fork_entry_id,
      CASE WHEN a.child_session_id IS NOT NULL AND s.next_seq=1 THEN
        (SELECT desired_agent FROM pma_platform.conversation_settings WHERE session_id=s.session_id AND conversation_id=1)
      END AS seed
    FROM pi_durable.sessions s LEFT JOIN pma_platform.agent_links a ON a.child_session_id=s.session_id
    WHERE s.session_id=$1`;

export type Segment = { source: string; lo: number; hi: number };

export async function branchSegments(db: SessionQueries): Promise<Segment[]> {
    const rows = await db.all<{ source: string; cut: string }>(`
        WITH RECURSIVE origin AS (
            SELECT parent_session_id AS source, fork_entry_id AS cut
            FROM pma_platform.agent_links WHERE child_session_id=$1 AND fork_entry_id IS NOT NULL
            UNION ALL
            SELECT a.parent_session_id, a.fork_entry_id
            FROM origin o JOIN pma_platform.agent_links a ON a.child_session_id=o.source
            WHERE a.fork_entry_id IS NOT NULL AND a.fork_entry_id<o.cut
        )
        SELECT source,cut FROM origin ORDER BY cut DESC
    `);
    return rows.map(({ source, cut }, i) => ({ source, hi: Number(cut), lo: Number(rows[i + 1]?.cut ?? 0) + 1 }));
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
