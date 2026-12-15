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
import { historyReady } from "./branch-waits.ts";
import type { SessionLease } from "./session-leases.ts";
import { commandHash } from "./tool-executor.ts";

type Command =
    | { name: "subagent"; arguments: { task: string; context: "fresh" | "branch"; name?: string } }
    | { name: "send_message"; arguments: { target: string; message: string; mode: "steer" | "followUp" } };

type Operation = {
    id: string;
    epoch: string;
    commandHash: string;
    tool: Command["name"];
    deadline: number;
    messageId: string;
    childId?: string;
    cut?: number;
    cutSeq?: number;
    agent?: JsonValue;
};
type Reply = { text: string; isError: boolean; details?: JsonValue } | { decision: string };

export type AgentControl = {
    epoch: string;
    submit(task: TaskId, operation: Operation, args: Command["arguments"]): Promise<Reply>;
};

export function agentControl(
    pool: Pool,
    lease: SessionLease,
    refuse?: (reason: "stopped" | "fenced") => void,
): AgentControl {
    const { sessionId, epoch, leaseId } = lease;
    return {
        epoch,
        async submit(task, op, args) {
            if (op.commandHash !== commandHash({ name: op.tool, arguments: args }))
                return { decision: "conflict" };
            const invoke = async () => {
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
                messageId: randomUUID(),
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
