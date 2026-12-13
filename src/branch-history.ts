import { ROOT_CONVERSATION_ID, type AgentState, type EntryId, type EntryRecord } from "@earendil-works/pi-durable";
import type { Pool } from "pg";
import { inTransaction, SessionQueries } from "./postgres.ts";
import { agentInstructions } from "./agent-harness.ts";
import type { TurnConfiguration } from "./turn-record.ts";

export type AgentMetadata = {
    next_id: string;
    next_seq: string;
    fork_entry_id: string | null;
    storage_binding: string | null;
    seed: AgentState | null;
    child: boolean;
};
export function initialAgent({ seed, child }: AgentMetadata) {
    return seed && child ? { ...seed, instructions: agentInstructions(seed.instructions) } : seed;
}
export const agentMetadata = `
    SELECT s.next_id,s.next_seq,f.storage_binding,h.through_entry_id AS fork_entry_id,
      CASE WHEN (a.child_session_id IS NOT NULL OR h.session_id IS NOT NULL) AND s.next_seq=1 THEN
        (SELECT desired_agent FROM pma_platform.session_settings WHERE session_id=s.session_id)
      END AS seed, a.child_session_id IS NOT NULL AS child
    FROM pi_durable.sessions s
    JOIN pma_platform.session_fencing f ON f.session_id=s.session_id
    LEFT JOIN pma_platform.agent_links a ON a.child_session_id=s.session_id
    LEFT JOIN pma_platform.history_links h ON h.session_id=s.session_id
    WHERE s.session_id=$1`;

export type Segment = { source: string; lo: number; hi: number };

export async function branchSegments(db: SessionQueries): Promise<Segment[]> {
    const rows = await db.all<{ source: string; cut: string }>(`
        WITH RECURSIVE origin AS (
            SELECT source_session_id AS source, through_entry_id AS cut
            FROM pma_platform.history_links WHERE session_id=$1
            UNION ALL
            SELECT a.source_session_id, a.through_entry_id
            FROM origin o JOIN pma_platform.history_links a ON a.session_id=o.source
            WHERE a.through_entry_id<o.cut
        )
        SELECT source,cut FROM origin ORDER BY cut DESC
    `);
    return rows.map(({ source, cut }, i) => ({ source, hi: Number(cut), lo: Number(rows[i + 1]?.cut ?? 0) + 1 }));
}

/** Trusted caller authorizes the source and supplies the new family's own settings. */
export async function forkSession(pool: Pool, source: string, through: EntryId, sessionId: string, config: TurnConfiguration) {
    if (!Number.isSafeInteger(through) || through < 1 || !Number.isSafeInteger(through + 1)) throw new Error("Invalid fork point");
    if (!config.model?.provider?.trim() || !config.model.modelId?.trim()) throw new Error("A model choice is required");
    return inTransaction(pool, "write", async client => {
        const db = new SessionQueries(client, source);
        const parent = await db.get(`SELECT f.session_id FROM pma_platform.session_fencing f
            JOIN pma_platform.session_settings USING (session_id)
            WHERE f.session_id=$1 AND NOT f.epoch_reserved FOR UPDATE OF f`);
        if (!parent) throw new Error("Unknown or recovering source Session");
        const inherited = (await branchSegments(db)).find(s => s.lo <= through && through <= s.hi);
        const origin = inherited?.source ?? source;
        const [entry] = (await client.query<{ record: string }>(`SELECT record FROM pi_durable.entries
            WHERE session_id=$1 AND conversation_id=1 AND id=$2 FOR SHARE`, [origin, through])).rows;
        const answer = entry && (JSON.parse(entry.record) as EntryRecord).model?.[0];
        if (answer?.role !== "assistant" || answer.stopReason === "toolUse" || answer.content.some(part => part.type === "toolCall"))
            throw new Error("Select a visible assistant answer");
        const created = await client.query(`INSERT INTO pma_platform.session_fencing(session_id)
            VALUES ($1) ON CONFLICT DO NOTHING`, [sessionId]);
        if (!created.rowCount) {
            const existing = await client.query(`SELECT FROM pma_platform.history_links h
                WHERE h.session_id=$1 AND source_session_id=$2 AND through_entry_id=$3
                AND NOT EXISTS (SELECT FROM pma_platform.agent_links WHERE child_session_id=h.session_id)`,
                [sessionId, origin, through]);
            if (!existing.rowCount) throw new Error("Fork target already exists");
            return sessionId;
        }
        if (await db.get("SELECT id FROM pma_platform.turns WHERE session_id=$1 AND state<>'completed'"))
            throw new Error("Fork requires an idle source Session");
        const { model, thinkingLevel, instructions, workspace } = config;
        await client.query("INSERT INTO pi_durable.sessions(session_id,next_id) VALUES ($1,$2)", [sessionId, through + 1]);
        await client.query(`INSERT INTO pma_platform.session_settings(session_id,desired_agent,desired_workspace)
            VALUES($1,$2,$3)`, [sessionId, { model, thinkingLevel, instructions }, workspace ?? null]);
        await client.query(`INSERT INTO pma_platform.history_links(session_id,source_session_id,through_entry_id)
            VALUES ($1,$2,$3)`, [sessionId, origin, through]);
        return sessionId;
    });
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
