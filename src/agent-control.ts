import { randomUUID } from "node:crypto";
import type { Context } from "@earendil-works/chord/context";
import type { JsonValue } from "@earendil-works/chord/json";
import {
    AgentDoc,
    type ToolExecutionApi,
    type ToolExecutionResult,
    type ToolPark,
} from "@earendil-works/pi-durable";
import type { Pool } from "pg";
import type { Schedule } from "./schedules.ts";
import { afterTime } from "./schedule-time.ts";
import { readPlans } from "./schedule-control.ts";
import { platformResult, type PlatformOperation } from "./platform-command.ts";
import type { TurnClaim } from "./session-leases.ts";
import { commandHash } from "./tool-executor.ts";

type Command =
    | { name: "schedule"; arguments: Record<string, unknown> }
    | { name: "subagent"; arguments: { task: string; context: "fresh" | "branch"; name?: string } }
    | { name: "send_message"; arguments: { target: string; message: string; mode: "steer" | "followUp" } };

type Reply = { text: string; isError: boolean; details?: JsonValue };

export type AgentControl = {
    workspace: TurnClaim["turn"]["workspace"];
    address: string;
    plans(): Promise<Schedule[]>;
    list(): Promise<{ address: string; state: string }[]>;
};

export function agentControl(
    pool: Pool,
    lease: TurnClaim,
): AgentControl {
    const { sessionId, epoch, leaseId } = lease;
    return {
        workspace: lease.turn.workspace,
        address: lease.agentPath,
        plans: () => readPlans(pool, lease),
        async list() {
            const { rows } = await pool.query<{ address: string; state: string }>(
                `WITH RECURSIVE origin AS (
                    SELECT s.tenant_id,s.assigned_user_id,coalesce(a.root_session_id,s.session_id) AS root
                    FROM pma_platform.sessions s
                    LEFT JOIN pma_platform.agent_links a ON a.child_session_id=s.session_id
                    JOIN pma_platform.turns t ON t.session_id=s.session_id
                    JOIN pma_platform.session_fencing f ON f.session_id=s.session_id
                    WHERE s.session_id=$1 AND t.state='running' AND t.lease_id=$2 AND t.lease_until>clock_timestamp()
                        AND NOT t.stop_requested AND f.epoch=$3 AND NOT f.epoch_reserved AND pma_platform.available(s)
                ), tree(id,path) AS (
                    SELECT root,''::text FROM origin
                    UNION ALL
                    SELECT a.child_session_id,tree.path||'/'||a.name
                    FROM tree JOIN pma_platform.agent_links a ON a.parent_session_id=tree.id
                    JOIN pma_platform.sessions child ON child.session_id=a.child_session_id
                )
                SELECT coalesce(nullif(tree.path,''),'main') AS address,
                    coalesce(t.state,CASE WHEN s.auto_wake_paused THEN 'paused' ELSE 'idle' END) AS state
                FROM tree JOIN pma_platform.sessions s ON s.session_id=tree.id
                CROSS JOIN origin o
                LEFT JOIN pma_platform.turns t ON t.session_id=tree.id AND t.state IN ('queued','running','sleeping')
                WHERE (s.tenant_id,s.assigned_user_id) IS NOT DISTINCT FROM (o.tenant_id,o.assigned_user_id)
                ORDER BY tree.path COLLATE "C"`,
                [sessionId, leaseId, epoch],
            );
            if (!rows.length) throw Error("Agent directory unavailable");
            return rows;
        },
    };
}

// Reject text PostgreSQL jsonb cannot represent before publishing a durable command.
function storable(value: unknown): boolean {
    if (typeof value === "string") return !/[\u0000\uD800-\uDFFF]/u.test(value);
    return !value || typeof value !== "object" ||
        Object.entries(value).every(([key, item]) => storable(key) && storable(item));
}

export async function executeAgentTool(
    control: AgentControl,
    api: ToolExecutionApi,
    context: Context,
    command: Command,
    branch?: { cut: number; cutSeq: number },
): Promise<ToolExecutionResult | ToolPark> {
    let op = await api.memo<PlatformOperation>("pma.operation", context);
    if (!op) {
        const child = command.name === "subagent";
        const agent = child && !branch ? await api.snapshot(AgentDoc, api.conversationId, context) : undefined;
        const intent: PlatformOperation = {
            id: randomUUID(),
            kind: "platform",
            arguments: command.arguments as Record<string, JsonValue>,
            commandHash: commandHash(command),
            tool: command.name,
            ...(command.name === "schedule"
                ? command.arguments.after !== undefined && {
                      fireAt: afterTime(command.arguments.after, api.now()),
                  }
                : { messageId: randomUUID() }),
            ...(child && { childId: randomUUID(), workspace: control.workspace }),
            ...branch,
            ...(agent && { agent }),
        };
        if (!storable(intent)) return {
            output: [{ type: "text", text: "Platform commands require valid Unicode text without NUL characters." }],
            isError: true,
        };
        op = await api.memo<PlatformOperation>("pma.operation", intent, context);
    }
    if (op.tool !== command.name || op.commandHash !== commandHash(command)) throw Error("Agent tool arguments changed on retry");
    const received = await api.readSignal(platformResult, op.id, context);
    if (received?.kind !== "value") return { kind: "sleep", signals: [platformResult.key(op.id)] };
    const result = JSON.parse(received.value) as Reply;
    return {
        output: [{ type: "text", text: result.text }],
        isError: result.isError,
        ...(result.details !== undefined && { details: result.details }),
    };
}
