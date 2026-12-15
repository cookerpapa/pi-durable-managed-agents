import { randomUUID } from "node:crypto";
import type { Context } from "@earendil-works/chord/context";
import type { JsonValue } from "@earendil-works/chord/json";
import {
    AgentDoc,
    type TaskId,
    type ToolExecutionApi,
    type ToolExecutionResult,
    type ToolPark,
} from "@earendil-works/pi-durable";
import { DatabaseError, type Pool } from "pg";
import type { Schedule } from "./schedules.ts";
import { afterTime } from "./schedule-time.ts";
import { readPlans, runPlanOperation } from "./schedule-control.ts";
import { historyReady } from "./branch-waits.ts";
import type { TurnClaim } from "./session-leases.ts";
import { commandHash } from "./tool-executor.ts";

type Command =
    | { name: "schedule"; arguments: Record<string, unknown> }
    | { name: "subagent"; arguments: { task: string; context: "fresh" | "branch"; name?: string } }
    | { name: "send_message"; arguments: { target: string; message: string; mode: "steer" | "followUp" } };

type Operation = {
    id: string;
    epoch: string;
    commandHash: string;
    tool: Command["name"];
    deadline: number;
    messageId?: string;
    fireAt?: string;
    childId?: string;
    cut?: number;
    cutSeq?: number;
    agent?: JsonValue;
};
type Reply = { text: string; isError: boolean; details?: JsonValue } | { decision: string };

export type AgentControl = {
    epoch: string;
    address: string;
    plans(): Promise<Schedule[]>;
    list(): Promise<{ address: string; state: string }[]>;
    submit(task: TaskId, operation: Operation, args: Command["arguments"]): Promise<Reply>;
};

export function agentControl(
    pool: Pool,
    lease: TurnClaim,
    refuse?: (reason: "stopped" | "fenced") => void,
): AgentControl {
    const { sessionId, epoch, leaseId } = lease;
    return {
        epoch,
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
        async submit(task, op, args) {
            if (op.commandHash !== commandHash({ name: op.tool, arguments: args }))
                return { decision: "conflict" };
            const invoke = async (): Promise<Reply> => {
                if (op.tool === "schedule") return runPlanOperation(pool, lease, task, op, args);
                const {
                    rows: [row],
                } = await pool.query<{ reply: Reply }>(
                    "SELECT pma_platform.run_agent_tool($1,$2,$3,$4,$5,$6) AS reply",
                    [sessionId, task, op, epoch, leaseId, args],
                );
                return row.reply;
            };
            let reply: Reply;
            try {
                reply = await invoke();
            } catch (error) {
                // Retry only the same operation on transport loss or transient contention.
                if (error instanceof DatabaseError && !/^(08|40P01|40001|55P03|57P0)/.test(error.code ?? "")) {
                    return { text: "The agent operation was rejected by the control database.", isError: true };
                }
                try {
                    reply = await invoke();
                } catch {
                    return { text: "Could not confirm the operation. Outcome unknown.", isError: true };
                }
            }
            if ("decision" in reply && (reply.decision === "stopped" || reply.decision === "fenced"))
                refuse?.(reply.decision);
            return reply;
        },
    };
}

export async function executeAgentTool(
    control: AgentControl,
    api: ToolExecutionApi,
    context: Context,
    command: Command,
    branch?: { cut: number; cutSeq: number },
): Promise<ToolExecutionResult | ToolPark> {
    let op = await api.memo<Operation>("pma.operation", context);
    if (!op) {
        const child = command.name === "subagent";
        const agent = child && !branch ? await api.snapshot(AgentDoc, api.conversationId, context) : undefined;
        op = await api.memo<Operation>(
            "pma.operation",
            {
                id: randomUUID(),
                epoch: control.epoch,
                commandHash: commandHash(command),
                tool: command.name,
                deadline: api.now() + 120_000,
                ...(command.name === "schedule"
                    ? command.arguments.after !== undefined && {
                          fireAt: afterTime(command.arguments.after, api.now()),
                      }
                    : { messageId: randomUUID() }),
                ...(child && { childId: randomUUID() }),
                ...branch,
                ...(agent && { agent }),
            },
            context,
        );
    }
    if (op.tool !== command.name) throw Error("Agent tool arguments changed on retry");
    context.abortSignal?.throwIfAborted();
    const result = await control.submit(api.taskId, op, command.arguments);
    if ("decision" in result) {
        if (result.decision === "wait_history" && op.cutSeq !== undefined && api.now() < op.deadline) {
            return { kind: "sleep", signals: [historyReady.key(randomUUID())], until: op.deadline };
        }
        const reason = result.decision === "wait_history" ? "history wait expired" : result.decision;
        return { output: [{ type: "text", text: "Agent tool refused (" + reason + ")." }], isError: true };
    }
    return {
        output: [{ type: "text", text: result.text }],
        isError: result.isError,
        ...(result.details !== undefined && { details: result.details }),
    };
}
