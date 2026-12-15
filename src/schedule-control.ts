import type { Pool } from "pg";
import { inTransaction } from "./postgres.ts";
import { manageSchedule, schedules } from "./schedules.ts";
import { ScheduleError } from "./schedule-time.ts";
import type { SessionLease } from "./session-leases.ts";

export async function readPlans(pool: Pool, lease: SessionLease) {
    return inTransaction(pool, "snapshot", async (db) => {
        const access = await db.query(
            `
            SELECT FROM pma_platform.sessions s JOIN pma_platform.turns t USING(session_id)
            JOIN pma_platform.session_fencing f USING(session_id)
            WHERE s.session_id=$1 AND t.lease_id=$2 AND t.state='running' AND t.lease_until>clock_timestamp()
              AND NOT t.stop_requested AND f.epoch=$3 AND NOT f.epoch_reserved AND pma_platform.available(s)
        `,
            [lease.sessionId, lease.leaseId, lease.epoch],
        );
        if (!access.rowCount) throw Error("Schedules unavailable");
        return schedules(db, lease.sessionId);
    });
}

type Op = { id: string; deadline: number; commandHash: string; epoch: string; fireAt?: string };
type Result = { text: string; isError: boolean } | { decision: string };

export async function runPlanOperation(
    pool: Pool,
    lease: SessionLease,
    task: number,
    op: Op,
    args: Record<string, unknown>,
): Promise<Result> {
    const { sessionId, leaseId, epoch } = lease;
    return inTransaction(pool, "write", async (db) => {
        await db.query("SET LOCAL lock_timeout='3s'");
        await db.query(
            `SELECT FROM pma_platform.tenant_members m JOIN pma_platform.sessions s
            ON (s.tenant_id,s.assigned_user_id)=(m.tenant_id,m.user_id)
            WHERE s.session_id=$1 FOR SHARE OF m`,
            [sessionId],
        );
        const {
            rows: [row],
        } = await db.query(
            `
            SELECT decision FROM pma_platform.admit_tool($1,$2,$3,$4,$5,$6,$7,$8)
        `,
            [
                sessionId,
                task,
                op.id,
                op.epoch,
                new Date(op.deadline),
                Buffer.from(op.commandHash, "hex"),
                epoch,
                leaseId,
            ],
        );
        if (row.decision === "duplicate") {
            const {
                rows: [saved],
            } = await db.query(
                `
                SELECT result FROM pma_platform.tool_operations WHERE session_id=$1 AND task_id=$2 AND operation_id=$3
            `,
                [sessionId, task, op.id],
            );
            return saved?.result ? (JSON.parse(saved.result) as Result) : { decision: "conflict" };
        }
        if (row.decision !== "accepted") return { decision: String(row.decision) };
        let result: Result;
        try {
            const response = await manageSchedule(db, sessionId, args, Date.now(), op.id, op.fireAt);
            result = { text: JSON.stringify(response), isError: false };
        } catch (e) {
            if (!(e instanceof ScheduleError)) throw e;
            result = { text: e.message, isError: true };
        }
        const saved = await db.query(
            `
            UPDATE pma_platform.tool_operations SET result=$4
            WHERE session_id=$1 AND task_id=$2 AND operation_id=$3 AND deadline>clock_timestamp()
                AND EXISTS (SELECT FROM pma_platform.turns WHERE session_id=$1 AND lease_id=$5
                    AND lease_until>clock_timestamp() AND state='running' AND NOT stop_requested)
        `,
            [sessionId, task, op.id, JSON.stringify(result), leaseId],
        );
        if (!saved.rowCount) throw new ScheduleError("Expired schedule operation.");
        return result;
    });
}
