import type { Context } from "@earendil-works/chord/context";
import type { Harness, TaskId } from "@earendil-works/pi-durable";
import type { Pool } from "pg";
import { executeNextCommand } from "../../src/platform-executor.ts";
import { platformResult, type PlatformOperation } from "../../src/platform-command.ts";
import { deliverReplies } from "../../src/tool-replies.ts";

// Standalone Harness fixtures have no Worker or scheduler. Drive the same
// projection, control transaction and delivery when a platform Task parks.
export async function drivePlatform(harness: Harness, context: Context, db?: {
    pool: Pool; sessionId: string; flush?: () => Promise<void>;
}) {
    const seen = new Set<string>();
    let queue = Promise.resolve();
    function observe(task: { id: TaskId; state: {status: string}; memos?: object }) {
        const op = (task.memos as Record<string, PlatformOperation> | undefined)?.["pma.operation"];
        if (op?.kind !== "platform" || task.state.status !== "sleeping" || seen.has(op.id)) return;
        seen.add(op.id);
        queue = queue.then(async () => {
            if (db) {
                await db.flush?.();
                while (await executeNextCommand(db.pool)) { /* handle concurrent commands */ }
                // Another fixture may have claimed this particular row.
                await db.pool.query("SELECT FROM pma_platform.tool_operations WHERE session_id=$1 AND task_id=$2 FOR SHARE", [db.sessionId, task.id]);
                await deliverReplies(db.pool, db.sessionId, harness, context, () => false);
            } else {
                const details = { id: op.id, messageId: op.messageId ?? null, child: op.childId ?? null };
                await harness.signal(task.id, platformResult, op.id, JSON.stringify({ text:"ok", isError:false, details }), context);
            }
            harness.resume();
        }).catch(async error => {
            await harness.abortTask(task.id, context);
            throw error;
        });
    }
    harness.observeCommits({ advance(p) {
        for (const c of p.changes) if (c.type === "task") observe(c.value);
    }, end() {} });
    for (const t of (await harness.inspect(context)).tasks) observe(t.record);
}
