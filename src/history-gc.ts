import type { Pool } from "pg";
import { inTransaction, SessionQueries } from "./postgres.ts";

const due = `finished_at <= statement_timestamp() - interval '7 days'`;
const dueSources = `
    SELECT source FROM pma_platform.history_edits,unnest(gc_sources) source
    WHERE finished_at IS NOT NULL GROUP BY source
    HAVING bool_and(${due})`;

export async function historyGcPlan(pool: Pool) {
    const {
        rows: [plan],
    } = await pool.query<{ sources: number; requests: number }>(`
        SELECT (SELECT count(*)::int FROM (${dueSources}) candidates) AS sources,
          count(*)::int AS requests FROM pma_platform.history_edits
        WHERE root_session_id=session_id AND ${due}
    `);
    return plan;
}

const unreferenced = `NOT EXISTS (SELECT FROM pma_platform.history_links h
    WHERE h.source_session_id=$1 AND h.spans @> t.id)`;

const retiredTables = [
    "pma_platform.user_or_agent_messages",
    "pma_platform.turns",
    "pi_durable.tasks",
    "pi_durable.submissions",
    "pi_durable.document_revisions",
    "pi_durable.documents",
    "pi_durable.conversations",
    "pi_durable.sessions",
];

async function reclaim(db: SessionQueries, retired: boolean, limit: number) {
    let remaining = limit;
    async function remove(table: string, condition: string) {
        if (!remaining) return;
        const { n } = (await db.get<{ n: number }>(
            `
            WITH batch AS (
                SELECT t.ctid FROM ${table} t WHERE t.session_id=$1 AND ${condition} LIMIT $2
            ), removed AS (
                DELETE FROM ${table} t USING batch WHERE t.ctid=batch.ctid RETURNING 1
            ) SELECT count(*)::int AS n FROM removed
        `,
            remaining,
        ))!;
        remaining -= n;
    }
    await remove("pi_durable.entries", retired ? unreferenced : "conversation_id=1 AND " + unreferenced);
    if (retired) {
        for (const table of retiredTables) await remove(table, "true");
        await remove(
            "pi_durable.record_ids",
            `NOT EXISTS (
            SELECT FROM pi_durable.entries e WHERE e.session_id=$1 AND e.id=t.id)`,
        );
        if (remaining) {
            const { n } = (await db.get<{ n: number }>(
                `
                WITH removed AS (DELETE FROM pma_platform.agent_links WHERE child_session_id IN (
                    SELECT child_session_id FROM pma_platform.agent_links WHERE root_session_id=$1 LIMIT $2
                ) RETURNING 1) SELECT count(*)::int AS n FROM removed
            `,
                remaining,
            ))!;
            remaining -= n;
        }
    } else {
        await remove(
            "pi_durable.submissions",
            `conversation_id=1 AND status IN ('unanswered','done')
            AND (record::json->>'entry') IS NOT NULL
            AND NOT EXISTS (SELECT FROM pi_durable.entries e WHERE e.session_id=$1 AND e.id=(t.record::json->>'entry')::bigint)
            AND EXISTS (SELECT FROM pma_platform.user_or_agent_messages m WHERE m.session_id=$1
                AND m.content IS NULL AND t.request_id=to_json('platform-mail:'||m.id::text)::text)`,
        );
        await remove(
            "pi_durable.tasks",
            `conversation_id=1 AND status='terminal' AND kind IN ('"pi.tool"','"pi.generation"')
            AND (record::json#>>'{state,outcome,result,entryId}') IS NOT NULL
            AND NOT EXISTS (SELECT FROM pi_durable.entries e WHERE e.session_id=$1
                AND e.id=(t.record::json#>>'{state,outcome,result,entryId}')::bigint)
            AND NOT EXISTS (SELECT FROM pma_platform.agent_links a
                WHERE a.parent_session_id=$1 AND a.creation_task_id=t.id)
            AND NOT EXISTS (SELECT FROM pi_durable.entries e WHERE e.session_id=$1 AND (e.record::json->>'byTaskId')::bigint=t.id)`,
        );
    }
    return limit - remaining;
}

export async function collectHistory(pool: Pool, limit = 512) {
    if (!Number.isSafeInteger(limit) || limit < 1 || limit > 4096) throw new Error("Invalid history collection limit");
    return inTransaction(pool, "write", async (client) => {
        // A branch released after the snapshot must still pin its pages for this pass.
        await client.query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ");
        const {
            rows: [source],
        } = await client.query<{ session_id: string; retired: boolean }>(`
            SELECT f.session_id,f.retired_at IS NOT NULL AS retired FROM pma_platform.session_fencing f
            JOIN (${dueSources}) d ON d.source=f.session_id
            WHERE NOT f.epoch_reserved AND NOT pma_platform.edit_pending(f.session_id)
              AND NOT EXISTS (SELECT FROM pma_platform.turns
                WHERE session_id=f.session_id AND state IN ('queued','running','sleeping'))
              AND NOT EXISTS (SELECT FROM pma_platform.turns
                WHERE session_id=f.session_id AND lease_id IS NOT NULL)
              AND NOT EXISTS (SELECT FROM pi_durable.documents WHERE session_id=f.session_id AND kafka_draft_start IS NOT NULL)
            ORDER BY f.session_id FOR UPDATE OF f SKIP LOCKED LIMIT 1
        `);
        let removed = 0;
        if (source) {
            const db = new SessionQueries(client, source.session_id);
            const changed = await db.get(`SELECT FROM pma_platform.history_edits
                WHERE $1=ANY(gc_sources) AND NOT (${due}) LIMIT 1`);
            if (!changed) {
                removed = await reclaim(db, source.retired, limit);
                if (removed < limit) {
                    if (!source.retired) await db.run("SELECT pma_platform.merge_empty_gaps($1)");
                    await db.run(`UPDATE pma_platform.history_edits SET gc_sources=array_remove(gc_sources,$1)
                        WHERE $1=ANY(gc_sources) AND ${due}`);
                }
            }
        }
        const purged = await client.query(
            `
            DELETE FROM pma_platform.history_edits WHERE request_id IN (
                SELECT request_id FROM pma_platform.history_edits WHERE ${due}
                GROUP BY request_id HAVING bool_and(cardinality(gc_sources)=0) LIMIT $1
            )
        `,
            [limit],
        );
        return { removed, processed: !!source, receipts: purged.rowCount ?? 0 };
    });
}
