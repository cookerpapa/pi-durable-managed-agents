import type { Context } from "@earendil-works/chord/context";
import {
    defineSignal,
    defineExtension,
    hook,
    ToolTask,
    type Harness,
    type TaskId,
    type ToolExecutionApi,
    type ToolExecutionResult,
    type ToolPark,
} from "@earendil-works/pi-durable";
import { randomUUID } from "node:crypto";
import { Type } from "typebox";
import type { Pool } from "pg";
import type { SessionLease } from "./session-leases.ts";
import { inTransaction } from "./postgres.ts";
import { SessionWakeNotifier } from "./session-wake-notifier.ts";
import { commandHash, type Admission, type ToolCommand, type ToolRequest } from "./tool-executor.ts";

const ready = defineSignal({ name: "pma.reply", version: 1, schema: Type.Boolean() });
const memo = "pma.operation";
type Operation = { id: string; deadline: number | null; epoch: string; commandHash: string };
export type ReplyAddress = Operation & { sessionId: string; taskId: TaskId };
type Accepted = "saved" | "late" | "duplicate" | "closed" | "unrecognized" | "conflict";

export function isReplyWait(record: {
    kind: string;
    memos?: Readonly<Record<string, unknown>>;
    state: { status: string; signals?: readonly { signal: string; key: string }[] };
}) {
    const op = record.memos?.[memo] as Operation | undefined;
    const keys = record.state.signals;
    return (
        record.kind === "pi.tool" && op && keys?.length === 1 && keys[0].signal === ready.name && keys[0].key === op.id
    );
}

export class ToolReplies {
    private readonly pool: Pool;
    private readonly hints: SessionWakeNotifier;

    constructor(pool: Pool) {
        this.pool = pool;
        this.hints = new SessionWakeNotifier(pool.options, undefined, 5);
    }

    async accept(address: ReplyAddress, text: string): Promise<Accepted> {
        const { sessionId, taskId, id, epoch, deadline } = address;
        const { rows } = await this.pool.query<{ status: Accepted }>(
            "SELECT pma_platform.accept_tool_reply($1,$2,$3,$4,$5,$6) AS status",
            [sessionId, taskId, id, epoch, deadline === null ? null : new Date(deadline), JSON.stringify(text)],
        );
        const status = rows[0].status;
        if (status === "saved" || status === "duplicate") this.hints.markReply(sessionId);
        return status;
    }

    close() {
        return this.hints.close();
    }
}

export async function deliverReplies(
    pool: Pool,
    sessionId: string,
    harness: Harness,
    context: Context,
    stopping: () => boolean,
) {
    const { rows } = await pool.query<{ task_id: string; operation_id: string }>(
        "SELECT task_id,operation_id FROM pma_platform.tool_operations WHERE result IS NOT NULL AND session_id=$1",
        [sessionId],
    );
    for (const row of rows) {
        const id = Number(row.task_id) as TaskId;
        const task = await harness.getTask(id, context);
        const op = task?.memos?.[memo] as Operation | undefined;
        if (task?.kind !== "pi.tool" || op?.id !== row.operation_id || stopping()) continue;
        await harness.signal(id, ready, op.id, true, context);
    }
}

export class SessionJobs {
    private readonly pool: Pool;
    private readonly lease: SessionLease;
    private readonly onRefusal: (reason: "fenced" | "stopped") => void;
    constructor(pool: Pool, lease: SessionLease, onRefusal: (reason: "fenced" | "stopped") => void) {
        this.pool = pool;
        this.lease = lease;
        this.onRefusal = onRefusal;
    }

    private result(id: TaskId, op: Operation) {
        return inTransaction(this.pool, "write", async (client) => {
            await client.query("SELECT 1 FROM pma_platform.session_fencing WHERE session_id=$1 FOR UPDATE", [
                this.lease.sessionId,
            ]);
            const {
                rows: [row],
            } = await client.query<{ result: string | null; remaining: number }>(
                `
                SELECT (SELECT result FROM pma_platform.tool_operations
                         WHERE session_id=$1 AND task_id=$2 AND operation_id=$3) AS result,
                       ceil(extract(epoch FROM ($4::timestamptz-clock_timestamp())) * 1000)::float8 AS remaining
            `,
                [this.lease.sessionId, id, op.id, op.deadline === null ? null : new Date(op.deadline)],
            );
            return {
                text: row.result === null ? undefined : (JSON.parse(row.result) as string),
                remaining: row.remaining,
            };
        });
    }

    async wait(
        api: ToolExecutionApi,
        context: Context,
        timeoutMs: number | null,
        command: ToolCommand,
        submit: (request: ToolRequest) => Promise<Admission>,
    ): Promise<ToolExecutionResult | ToolPark> {
        if (
            timeoutMs !== null &&
            (!Number.isSafeInteger(timeoutMs) || timeoutMs < 1 || api.now() + timeoutMs > 8.64e15)
        )
            throw new Error("Invalid job timeout");
        const op = await api.memo(
            memo,
            {
                id: randomUUID(),
                deadline: timeoutMs === null ? null : api.now() + timeoutMs,
                epoch: this.lease.epoch,
                commandHash: commandHash(command),
            },
            context,
        );
        const received = await api.readSignal(ready, op.id, context);
        if (received || (op.deadline !== null && api.now() >= op.deadline)) {
            const { text, remaining } = await this.result(api.taskId, op);
            if (text === undefined && remaining > 0) {
                // Pi already consumed this signal key. A fast local clock must not move the PG deadline.
                return { kind: "sleep", until: api.now() + remaining };
            }
            return {
                output: [{ type: "text", text: text ?? "Timed out waiting for the result. Outcome unknown." }],
                isError: text === undefined,
            };
        }
        const { sessionId, epoch, leaseId } = this.lease;
        let status: Admission;
        try {
            status = await submit({ address: { ...op, sessionId, taskId: api.taskId }, epoch, leaseId, command });
        } catch {
            const { text } = await this.result(api.taskId, op);
            return {
                output: [{ type: "text", text: text ?? "Tool delivery was not confirmed. Outcome unknown." }],
                isError: text === undefined,
            };
        }
        if (status === "fenced" || status === "stopped") {
            this.onRefusal(status);
        } else if (status !== "accepted" && status !== "duplicate") {
            return { output: [{ type: "text", text: `Tool admission refused (${status}).` }], isError: true };
        }
        return { kind: "sleep", signals: [ready.key(op.id)], ...(op.deadline === null ? {} : { until: op.deadline }) };
    }

    extension() {
        return defineExtension({
            name: "pma-jobs",
            hooks: [
                hook(ToolTask, {
                    afterTool: async (_call, result, api, context) => {
                        if (!result.diagnostics?.some((d) => d.code === "aborted")) return;
                        const op = await api.memo<Operation>(memo, context);
                        if (!op) return;
                        const { text } = await this.result(api.taskId, op);
                        return {
                            output: [{ type: "text", text: text ?? "Stopped waiting. Outcome unknown." }],
                            isError: text === undefined,
                        };
                    },
                }),
            ],
        });
    }
}
