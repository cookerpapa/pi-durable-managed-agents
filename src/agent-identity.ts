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
        SELECT a.child_session_id, a.parent_session_id, a.creation_task_id, a.fork_entry_id, a.name
        FROM pma_platform.agent_links a
        JOIN pma_platform.conversation_settings c ON c.session_id=a.child_session_id AND c.conversation_id=1
        WHERE a.root_session_id=coalesce(
          (SELECT root_session_id FROM pma_platform.agent_links WHERE child_session_id=$1), $1::uuid)
        ORDER BY a.name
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
