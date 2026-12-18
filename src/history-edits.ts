import type { EntryId } from "@earendil-works/pi-durable";
import type { Pool, PoolClient } from "pg";
import { HistoryConflict, visibleAnswer } from "./branch-history.ts";
import { inTransaction, SessionQueries } from "./postgres.ts";

export type HistoryChange = { requestId: string; version: string } & (
    | { kind: "prune"; through: EntryId }
    | { kind: "clear" }
    | { kind: "delete" }
);

export type HistoryReceipt = {
    requestId: string;
    state: "pending" | "completed" | "stale";
    sessions: number;
};

const versionQuery = `
    SELECT f.epoch::text || '/' || coalesce(p.next_seq,1)::text AS version
    FROM pma_platform.sessions c JOIN pma_platform.session_fencing f USING(session_id)
    LEFT JOIN pi_durable.sessions p USING(session_id)
    WHERE c.session_id=$1 AND NOT f.epoch_reserved AND NOT pma_platform.edit_pending($1)`;

/** Read in the same snapshot as the displayed history. */
export async function historyVersion(db: Pool | PoolClient, sessionId: string): Promise<string | undefined> {
    return (await db.query<{ version: string }>(versionQuery, [sessionId])).rows[0]?.version;
}

async function receipt(
    db: Pool | PoolClient,
    sessionId: string,
    requestId: string,
    expected?: { version: string; keep: number | null },
) {
    const {
        rows: [row],
    } = await db.query<{
        version: string;
        keep_through: string | null;
        state: HistoryReceipt["state"];
        sessions: number;
    }>(
        `
        SELECT epoch::text||'/'||next_seq::text AS version,keep_through,
          CASE WHEN finished_at IS NULL THEN 'pending' WHEN stale THEN 'stale' ELSE 'completed' END AS state,
          (SELECT count(*)::int FROM pma_platform.history_edits WHERE request_id=$2) AS sessions
        FROM pma_platform.history_edits WHERE root_session_id=session_id AND session_id=$1 AND request_id=$2
    `,
        [sessionId, requestId],
    );
    if (!row) return;
    if (
        expected &&
        (row.version !== expected.version ||
            row.keep_through !== (expected.keep === null ? null : String(expected.keep)))
    ) {
        throw new HistoryConflict("History request ID already used for a different change");
    }
    return { requestId, state: row.state, sessions: row.sessions };
}

export function historyChangeStatus(pool: Pool, sessionId: string, requestId: string) {
    return receipt(pool, sessionId, requestId);
}

/** Caller authorizes editing this Session and retiring the affected managed descendants. */
export function changeHistory(pool: Pool, sessionId: string, change: HistoryChange): Promise<HistoryReceipt> {
    return inTransaction(pool, "write", (db) => editInTransaction(db, sessionId, change));
}

export async function editInTransaction(
    db: PoolClient,
    sessionId: string,
    change: HistoryChange,
    authorize?: (members: string[]) => Promise<void>,
): Promise<HistoryReceipt> {
    let keep: number | null;
    switch (change.kind) {
        case "delete":
            keep = null;
            break;
        case "clear":
            keep = 0;
            break;
        case "prune":
            keep = change.through;
            if (!Number.isSafeInteger(keep) || keep < 1 || !Number.isSafeInteger(keep + 1))
                throw new HistoryConflict("Invalid history anchor");
            break;
        default:
            throw new HistoryConflict("Invalid history change");
    }
    const { requestId, version } = change;
    const read = () => receipt(db, sessionId, requestId, { keep, version });
    const existing = await read();
    if (existing) return existing;
    const { rows } = await db.query<{ session_id: string }>(
        `
        SELECT f.session_id FROM pma_platform.session_fencing f
        WHERE session_id IN (SELECT pma_platform.history_members($1,$2))
        ORDER BY session_id FOR UPDATE
    `,
        [sessionId, keep],
    );
    const members = rows.map((row) => row.session_id);
    const retry = await read();
    if (retry) return retry;
    if (!version || (await historyVersion(db, sessionId)) !== version)
        throw new HistoryConflict("History version changed or unavailable");
    const current = await db.query(
        `
        SELECT ARRAY(SELECT pma_platform.history_members($1,$2) ORDER BY 1)=$3::uuid[] AS same
    `,
        [sessionId, keep, members],
    );
    if (!current.rows[0].same) throw new HistoryConflict("Agent family changed");
    if (authorize) await authorize(members);
    const busy = await db.query<{ session_id: string }>(
        `
        SELECT session_id FROM pma_platform.session_fencing f WHERE session_id=ANY($1) AND (
            epoch_reserved OR retired_at IS NOT NULL OR pma_platform.edit_pending(session_id)
            OR EXISTS(SELECT FROM pma_platform.turns WHERE session_id=f.session_id
                AND (state IN ('queued','running','sleeping') OR lease_id IS NOT NULL))
            OR EXISTS(SELECT FROM pi_durable.tasks WHERE session_id=f.session_id AND status<>'terminal')
            OR EXISTS(SELECT FROM pi_durable.submissions WHERE session_id=f.session_id AND status IN ('queued','placed'))
            OR EXISTS(SELECT FROM pi_durable.documents WHERE session_id=f.session_id AND kafka_draft_start IS NOT NULL)
            OR EXISTS(SELECT FROM pma_platform.tool_operations WHERE session_id=f.session_id)
            OR EXISTS(SELECT FROM pma_platform.user_or_agent_messages WHERE session_id=f.session_id
                AND (state='sending' OR (state='pending' AND source='user')))
        ) LIMIT 1
    `,
        [members],
    );
    if (busy.rowCount) throw new HistoryConflict("History requires idle Session " + busy.rows[0].session_id);
    if (keep) await visibleAnswer(new SessionQueries(db, sessionId), keep);
    await db.query(
        `
        INSERT INTO pma_platform.history_edits(request_id,root_session_id,session_id,keep_through,epoch,next_seq)
        SELECT $1,$2,session_id,CASE WHEN session_id=$2 THEN $3::bigint END,epoch,coalesce(next_seq,1)
        FROM pma_platform.session_fencing LEFT JOIN pi_durable.sessions USING(session_id)
        WHERE session_id=ANY($4)
    `,
        [requestId, sessionId, keep, members],
    );
    await db.query(
        `
        UPDATE pma_platform.session_fencing SET
            epoch_reserved=coalesce(storage_binding LIKE 'kafka:%',false),
            epoch=CASE WHEN storage_binding LIKE 'kafka:%' THEN epoch ELSE epoch+1 END
        WHERE session_id=ANY($1)
    `,
        [members],
    );
    await db.query("SELECT pma_platform.finish_history_edit($1)", [requestId]);
    return (await read())!;
}
