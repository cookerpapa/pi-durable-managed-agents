import type { Pool } from "pg";

export type AgentIdentity = {
    sessionId: string;
    parentSessionId: string;
    creationTaskId: number;
    forkEntryId: number | null;
    name: string;
};

export async function listAgents(pool: Pool, sessionId: string): Promise<AgentIdentity[]> {
    const { rows } = await pool.query(
        `
        SELECT a.child_session_id, a.parent_session_id, a.creation_task_id, h.through_entry_id AS fork_entry_id, a.name
        FROM pma_platform.agent_links a
        JOIN pma_platform.sessions c ON c.session_id=a.child_session_id
        LEFT JOIN LATERAL (
            SELECT max(upper(spans))-1 AS through_entry_id FROM pma_platform.history_links
            WHERE session_id=a.child_session_id AND source_session_id<>session_id
        ) h ON true
        WHERE EXISTS(SELECT FROM pma_platform.sessions WHERE session_id=$1)
          AND a.root_session_id=coalesce(
          (SELECT root_session_id FROM pma_platform.agent_links WHERE child_session_id=$1), $1::uuid)
        ORDER BY a.name,a.parent_session_id
    `,
        [sessionId],
    );
    return rows.map((row) => ({
        sessionId: row.child_session_id,
        name: row.name,
        parentSessionId: row.parent_session_id,
        creationTaskId: Number(row.creation_task_id),
        forkEntryId: row.fork_entry_id === null ? null : Number(row.fork_entry_id),
    }));
}
