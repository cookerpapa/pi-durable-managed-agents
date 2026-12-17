import { DatabaseError, Pool, type PoolClient } from "pg";
import type { PlatformOperation } from "./platform-command.ts";
import { inTransaction } from "./postgres.ts";
import { manageSchedule } from "./schedules.ts";
import { ScheduleError } from "./schedule-time.ts";

type Pending = { session_id: string; task_id: string; operation_id: string; content: PlatformOperation };
type Result = { text: string; isError: boolean; details?: unknown };

async function execute(db: PoolClient, row: Pending): Promise<Result> {
    const { session_id: session, task_id: task, operation_id: id, content: op } = row;
    if (op.tool !== "schedule") {
        const { rows: [saved] } = await db.query<{ reply: Result }>(
            "SELECT pma_platform.apply_agent_command($1,$2,$3) AS reply", [session, task, id]);
        return saved.reply;
    }
    await db.query(`
        SELECT FROM pma_platform.tenant_members m JOIN pma_platform.sessions s
          ON (s.tenant_id,s.assigned_user_id)=(m.tenant_id,m.user_id) WHERE s.session_id=$1 FOR SHARE OF m
    `, [session]);
    await db.query("SELECT FROM pma_platform.session_fencing WHERE session_id=$1 FOR UPDATE", [session]);
    const access = await db.query(`
        SELECT FROM pma_platform.sessions s JOIN pma_platform.session_fencing f USING (session_id)
        WHERE s.session_id=$1 AND f.retired_at IS NULL AND pma_platform.available(s)
            AND NOT pma_platform.edit_pending(s.session_id)
    `, [session]);
    if (!access.rowCount) return { text: "Schedules unavailable.", isError: true };
    const result = await manageSchedule(db, session, op.arguments, Date.now(), id, op.fireAt);
    return { text: JSON.stringify(result), isError: false };
}

export function executeNextCommand(pool: Pool): Promise<boolean> {
    return claimAndExecute(pool, {});
}

type Scan = { after?: [string, string] };

function claimAndExecute(pool: Pool, scan: Scan): Promise<boolean> {
    return inTransaction(pool, "write", async db => {
        const { rows: [row] } = await db.query<Pending>(`
            SELECT session_id,task_id,operation_id,content FROM pma_platform.tool_operations
            WHERE state='pending' ${scan.after ? "AND (session_id, task_id) > ($1, $2)" : ""}
            ORDER BY session_id, task_id LIMIT 1 FOR UPDATE SKIP LOCKED
        `, scan.after);
        if (!row) return false;
        scan.after = [row.session_id, row.task_id];
        await db.query("SET LOCAL lock_timeout='2s'");
        await db.query("SAVEPOINT command");
        let result: Result;
        try {
            result = await execute(db, row);
        } catch (error) {
            const invalid = error instanceof DatabaseError && ["23505", "23514", "PMA07"].includes(error.code ?? "");
            if (!(error instanceof ScheduleError) && !invalid) throw error;
            await db.query("ROLLBACK TO command");
            result = { text: error instanceof ScheduleError ? error.message : "Platform command rejected.", isError: true };
        }
        // Pair with park and settlement, including after rolling back a rejected mutation.
        await db.query("SELECT FROM pma_platform.session_fencing WHERE session_id=$1 FOR UPDATE", [row.session_id]);
        const address = [row.session_id, row.task_id, row.operation_id];
        const retired = await db.query(`
            DELETE FROM pma_platform.tool_operations o USING pi_durable.tasks t
            WHERE o.session_id=$1 AND o.task_id=$2 AND o.operation_id=$3 AND o.state='pending'
              AND t.session_id=o.session_id AND t.id=o.task_id AND t.status='terminal'
        `, address);
        if (retired.rowCount) return true;
        const saved = await db.query(`
            UPDATE pma_platform.tool_operations
            SET state='completed',content=jsonb_build_object('kind','platform','tool',content->>'tool',
                'commandHash',content->>'commandHash','result',$4::text)
            WHERE session_id=$1 AND task_id=$2 AND operation_id=$3 AND state='pending'
            RETURNING pg_notify('pma_turn_ready',json_build_array(json_build_array(session_id,'reply'))::text)
        `, [...address, JSON.stringify(result)]);
        if (saved.rowCount !== 1) throw Error("Platform command claim lost");
        return true;
    });
}

export function startPlatformCommands(databaseUrl: string, onError?: (error: unknown) => void) {
    const pool = new Pool({ connectionString: databaseUrl, max: 4, connectionTimeoutMillis: 2000, statement_timeout: 10000 });
    pool.on("error", error => onError?.(error));
    const active = new Set<Promise<void>>();
    let stopped = false, again = false;
    async function run() {
        // A rolled-back row stays pending for the next sweep. Keep unrelated work moving.
        const scan: Scan = {};
        while (!stopped) {
            const before = scan.after;
            try {
                if (!await claimAndExecute(pool, scan)) return;
            } catch (error) {
                onError?.(error);
                if (before === scan.after) return;
            }
        }
    }
    function wake() {
        if (stopped) return;
        if (active.size >= 4) { again = true; return; }
        const work = run().finally(() => {
            active.delete(work);
            if (again) { again = false; wake(); }
        });
        active.add(work);
    }
    const timer = setInterval(wake, 1000);
    wake();
    return { wake, async close() {
        stopped = true;
        clearInterval(timer);
        await Promise.all(active);
        await pool.end();
    } };
}
