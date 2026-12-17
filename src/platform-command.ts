import { isDeepStrictEqual } from "node:util";
import { defineSignal, type StorageWrite } from "@earendil-works/pi-durable";
import type { JsonValue } from "@earendil-works/chord/json";
import type { PoolClient } from "pg";
import { Type } from "typebox";
import type { WorkspaceChoice } from "./turn-record.ts";
import { commandHash } from "./tool-executor.ts";

export const platformResult = defineSignal({ name: "pma.platform-result", version: 1, schema: Type.String() });
export const commandChannel = "pma_platform_command";

export type PlatformOperation = {
    kind: "platform";
    id: string;
    tool: "subagent" | "send_message" | "schedule";
    arguments: Record<string, JsonValue>;
    commandHash: string;
    workspace?: WorkspaceChoice | null;
    childId?: string;
    messageId?: string;
    agent?: JsonValue;
    fireAt?: string;
    cut?: number;
    cutSeq?: number;
};

type Intent = { session_id: string; task_id: number; operation_id: string; content: PlatformOperation };

// A later native write, including Stop, can replace this Task in the very same projection.
export function collectCommands(queue: Intent[], session: string, writes: readonly StorageWrite[]) {
    for (const write of writes) {
        if (write.type !== "task" || write.value.kind !== "pi.tool" || write.value.state.status !== "running") continue;
        const op = write.value.memos?.["pma.operation"] as PlatformOperation | undefined;
        if (op?.kind !== "platform") continue;
        if (op.commandHash !== commandHash({ name: op.tool, arguments: op.arguments }))
            throw Error("Platform command identity mismatch");
        const prior = queue.find(item => item.session_id === session && item.task_id === write.value.id);
        if (prior) {
            if (!isDeepStrictEqual(prior.content, op)) throw Error("Conflicting platform command");
            continue;
        }
        queue.push({ session_id: session, task_id: write.value.id, operation_id: op.id, content: op });
    }
}

export async function enqueueCommands(db: PoolClient, commands: Intent[]) {
    if (!commands.length) return;
    const result = await db.query(`
        WITH incoming AS (
            SELECT * FROM jsonb_to_recordset($1::jsonb)
              AS x(session_id uuid,task_id bigint,operation_id uuid,content jsonb)
        ), accepted AS (
            INSERT INTO pma_platform.tool_operations(session_id,task_id,operation_id,state,content)
            SELECT session_id,task_id,operation_id,'pending',content FROM incoming
            ON CONFLICT (session_id,task_id) DO NOTHING RETURNING 1
        )
        SELECT CASE WHEN EXISTS(SELECT FROM accepted) THEN pg_notify($2, '') END,
            EXISTS(SELECT FROM incoming i JOIN pma_platform.tool_operations o USING(session_id,task_id)
                WHERE o.operation_id<>i.operation_id OR o.content->>'commandHash' IS DISTINCT FROM i.content->>'commandHash'
                OR (o.state='pending' AND o.content<>i.content)) AS conflict
    `, [JSON.stringify(commands), commandChannel]);
    if (result.rows[0].conflict) throw Error("Conflicting platform command");
}

export type PlatformCommands = Intent[];
