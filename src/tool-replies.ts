import { platformResult } from "./platform-command.ts";
import type { ImageContent } from "@earendil-works/pi-ai";
import { readImage } from "./read-image.ts";
import type { Context } from "@earendil-works/chord/context";
import {
    defineSignal,
    defineExtension,
    hook,
    ToolTask,
    type CommitPublication,
    type Harness,
    type TaskId,
    type ToolExecutionApi,
    type ToolExecutionResult,
    type ToolPark,
    type ToolTaskCheckpoint,
} from "@earendil-works/pi-durable";
import { randomUUID } from "node:crypto";
import { Type } from "typebox";
import type { Pool } from "pg";
import type { WorkspaceChoice } from "./turn-record.ts";
import type { WorkspaceChannel } from "./sandbox-protocol.ts";
import type { SessionLease } from "./session-leases.ts";
import { inTransaction } from "./postgres.ts";
import { SessionWakeNotifier } from "./session-wake-notifier.ts";
import { commandHash, type Admission, type ToolCommand, type ToolRequest } from "./tool-executor.ts";

const ready = defineSignal({ name: "pma.reply", version: 1, schema: Type.Boolean() });
const memo = "pma.operation";
type Operation = { tool?: string; id: string; deadline: number | null; epoch: string; commandHash: string };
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
        record.kind === "pi.tool" && op && keys?.length === 1 && keys[0].key === op.id
        && keys[0].signal === (op.tool ? platformResult.name : ready.name)
    );
}

export type JobReply = string | { text: string; isError: boolean; image?: ImageContent; details?: ToolExecutionResult["details"]; unavailableDirectory?: WorkspaceChoice };

function toolResult(reply: JobReply | undefined, missing: string): ToolExecutionResult {
    if (typeof reply === "object" && reply.isError && reply.unavailableDirectory) {
        return {
            output: [{ type: "text", text: reply.text }],
            isError: true,
            details: { unavailableDirectory: reply.unavailableDirectory },
            control: { terminate: true },
        };
    }
    if (typeof reply === "object" && reply.image && !reply.isError) {
        const image = readImage(reply.image);
        if (!image || Buffer.byteLength(reply.text) > 40 * 1024)
            return { output: [{ type: "text", text: "Invalid or oversized image reply." }], isError: true };
        return { output: [image, { type: "text", text: reply.text }], isError: false };
    }
    const text = typeof reply === "string" ? reply : reply?.text ?? missing;
    return { output: [{ type: "text", text }], isError: reply === undefined || (typeof reply !== "string" && reply.isError),
        ...(typeof reply === "object" && reply.details !== undefined && { details: reply.details }) };
}

export class ToolReplies {
    private readonly pool: Pool;
    private readonly hints: SessionWakeNotifier;

    constructor(pool: Pool) {
        this.pool = pool;
        this.hints = new SessionWakeNotifier(pool.options, undefined, 5);
    }

    async accept(address: ReplyAddress, text: JobReply): Promise<Accepted> {
        const { sessionId, taskId, id, epoch, deadline } = address;
        const { rows } = await this.pool.query<{ status: Accepted }>(
            "SELECT pma_platform.accept_tool_reply($1,$2,$3,$4,$5,$6) AS status",
            [sessionId, taskId, id, epoch, deadline === null ? null : new Date(deadline), JSON.stringify(text)],
        );
        const status = rows[0].status;
        if (status === "saved" || status === "duplicate") this.hints.markReply(sessionId);
        return status;
    }

    async saveSandbox(address: ReplyAddress, owner: string, reply: JobReply): Promise<Accepted> {
        const { sessionId, taskId, id, epoch, deadline, commandHash } = address;
        const { rows: [row] } = await this.pool.query<{ status: Accepted }>(
            "SELECT pma_platform.save_sandbox_reply($1,$2,$3,$4,$5,$6,$7,$8) AS status",
            [sessionId, taskId, id, epoch, new Date(deadline!), Buffer.from(commandHash, "hex"), owner, JSON.stringify(reply)],
        );
        if (row.status === "saved" || row.status === "duplicate") this.hints.markReply(sessionId);
        return row.status;
    }

    close() {
        return this.hints.close();
    }
}

export const shortWaitMs = 500;

function localReply(id: string) {
    let resolve!: (text?: JobReply) => void;
    const result = new Promise<JobReply | undefined>((done) => { resolve = done; });
    return { id, result, resolve, state: "pending" as "pending" | "received" | "parking" };
}

/** One lease's waiters. PG retains the reply until Pi commits the terminal Task. */
export class ShortToolWaits {
    private readonly calls = new Map<TaskId, ReturnType<typeof localReply>>();
    private readonly timers = new Set<() => void>();
    private readonly changed: (waiting: boolean) => void;
    private readonly recheck: () => void;

    constructor(changed: (waiting: boolean) => void, recheck: () => void) {
        this.changed = changed;
        this.recheck = recheck;
    }

    observe({ changes }: CommitPublication) {
        for (const change of changes) {
            if (change.type !== "task" || change.value.kind !== "pi.tool") continue;
            const task = change.value;
            if (task.state.status !== "running") {
                if (this.calls.delete(task.id) && task.state.status === "sleeping") this.recheck();
                continue;
            }
            // Pi publishes the memo before execute can submit, even if the callback beats the admission ACK.
            const op = task.memos?.[memo] as Operation | undefined;
            const checkpoint = task.state.checkpoint as ToolTaskCheckpoint;
            if (op && !op.tool && checkpoint.phase === "execute" && checkpoint.replay === "safe" && !checkpoint.wake &&
                !this.calls.has(task.id)) this.calls.set(task.id, localReply(op.id));
        }
    }

    pendingIds() {
        return [...this.calls.values()].filter(call => call.state === "pending").map(call => call.id);
    }

    offer(task: TaskId, id: string, body: string | null) {
        const call = this.calls.get(task);
        if (!call || call.id !== id) return false;
        if (call.state === "pending") {
            if (body === null) this.recheck(); // The query began before memo publication.
            else {
                call.state = "received";
                call.resolve(JSON.parse(body) as JobReply);
            }
        }
        return true;
    }

    get parking() {
        return [...this.calls.values()].some(call => call.state === "parking");
    }

    interrupt() {
        for (const expire of this.timers) expire();
    }

    async wait(api: ToolExecutionApi, op: Operation, signal?: AbortSignal) {
        const call = this.calls.get(api.taskId);
        if (!call || call.id !== op.id) return;
        signal?.throwIfAborted();
        if (call.state === "received") return call.result;
        const expire = () => {
            if (call.state !== "pending") return;
            // Keep suppressing signals until Pi publishes sleep, then check once for any missed reply.
            call.state = "parking";
            call.resolve();
        };
        const ms = op.deadline === null ? shortWaitMs : Math.min(shortWaitMs, op.deadline - api.now());
        if (ms <= 0) return expire();
        const timer = setTimeout(expire, ms);
        signal?.addEventListener("abort", expire, { once: true });
        this.timers.add(expire);
        try {
            if (this.timers.size === 1) this.changed(true);
            const text = await call.result;
            signal?.throwIfAborted();
            return text;
        } finally {
            clearTimeout(timer);
            signal?.removeEventListener("abort", expire);
            this.timers.delete(expire);
            if (!this.timers.size) this.changed(false);
        }
    }
}

export async function deliverReplies(
    pool: Pool,
    sessionId: string,
    harness: Harness,
    context: Context,
    stopping: () => boolean,
    local?: ShortToolWaits,
) {
    const { rows } = await pool.query<{ task_id: string; operation_id: string; body: string | null }>(
        `SELECT o.task_id, o.operation_id,
                CASE WHEN o.operation_id=ANY($2::uuid[]) OR o.content->>'kind'='platform'
                     THEN o.content->>'result' END AS body
         FROM pma_platform.tool_operations o WHERE o.session_id=$1 AND o.state='completed'
            AND NOT EXISTS (SELECT FROM pi_durable.tasks t
                WHERE t.session_id=o.session_id AND t.id=o.task_id AND t.status='terminal')`,
        [sessionId, local?.pendingIds() ?? []],
    );
    for (const row of rows) {
        if (stopping()) return;
        const id = Number(row.task_id) as TaskId;
        if (local?.offer(id, row.operation_id, row.body)) continue;
        const task = await harness.getTask(id, context);
        const op = task?.memos?.[memo] as Operation | undefined;
        if (task?.kind !== "pi.tool" || op?.id !== row.operation_id || stopping()) continue;
        if (op.tool && row.body !== null) await harness.signal(id, platformResult, op.id, row.body, context);
        else if (!op.tool) await harness.signal(id, ready, op.id, true, context);
    }
}

export class SessionJobs {
    private readonly pool: Pool;
    private readonly lease: SessionLease;
    private readonly local?: ShortToolWaits;
    private readonly onRefusal: (reason: "fenced" | "stopped") => void;
    private readonly canSend: () => boolean;
    constructor(
        pool: Pool,
        lease: SessionLease,
        onRefusal: (reason: "fenced" | "stopped") => void,
        canSend: () => boolean,
        local?: ShortToolWaits,
    ) {
        this.pool = pool;
        this.lease = lease;
        this.local = local;
        this.onRefusal = onRefusal;
        this.canSend = canSend;
    }

    private async result(id: TaskId, op: Operation, signaled = false) {
        if (signaled) {
            const { rows: [hit] } = await this.pool.query<{ result: string }>(
                "SELECT content->>'result' AS result FROM pma_platform.tool_operations WHERE session_id=$1 AND task_id=$2 AND operation_id=$3 AND state='completed'",
                [this.lease.sessionId, id, op.id],
            );
            if (hit) return { text: JSON.parse(hit.result) as JobReply, remaining: 0 };
        }
        return inTransaction(this.pool, "write", async (client) => {
            await client.query("SELECT 1 FROM pma_platform.session_fencing WHERE session_id=$1 FOR UPDATE", [
                this.lease.sessionId,
            ]);
            const {
                rows: [row],
            } = await client.query<{ result: string | null; remaining: number }>(
                `
                SELECT (SELECT content->>'result' AS result FROM pma_platform.tool_operations
                         WHERE session_id=$1 AND task_id=$2 AND operation_id=$3 AND state='completed') AS result,
                       ceil(extract(epoch FROM ($4::timestamptz-clock_timestamp())) * 1000)::float8 AS remaining
            `,
                [this.lease.sessionId, id, op.id, op.deadline === null ? null : new Date(op.deadline)],
            );
            return {
                text: row.result === null ? undefined : (JSON.parse(row.result) as JobReply),
                remaining: row.remaining,
            };
        });
    }

    async receiveOnly(api: ToolExecutionApi, context: Context): Promise<ToolExecutionResult | ToolPark> {
        const op = await api.memo<Operation>(memo, context);
        if (!op || op.deadline === null) throw Error("Missing pending tool operation");
        const { text, remaining } = await this.result(api.taskId, op, !!api.wake);
        if (text !== undefined || remaining <= 0)
            return toolResult(text, "Timed out waiting for the result. Outcome unknown.");
        return { kind: "sleep", signals: [ready.key(op.id)], until: api.now() + remaining };
    }

    async workspace(
        api: ToolExecutionApi,
        context: Context,
        timeoutMs: number,
        command: ToolCommand,
        channel: WorkspaceChannel,
    ): Promise<ToolExecutionResult | ToolPark> {
        if (api.wake) return this.receiveOnly(api, context);
        const interrupted = async (op: Operation) => {
            const { text } = await this.result(api.taskId, op);
            return toolResult(text, "Tool delivery could not be confirmed. Outcome unknown. Do not automatically retry.");
        };
        const prior = await api.memo<Operation>(memo, context);
        if (prior) return interrupted(prior);

        const deadline = api.now() + timeoutMs;
        const { sessionId, epoch, leaseId } = this.lease;
        const signal = context.abortSignal;
        const notSent = () => toolResult(undefined, "Workspace dispatch stopped. No command was sent.");
        const ticket = await channel.take(this.lease, signal, timeoutMs, this.canSend).catch(() => "unavailable" as const);
        signal?.throwIfAborted();
        if (!ticket || !this.canSend()) return notSent();
        if (typeof ticket === "string") {
            if (ticket === "stopped" || ticket === "fenced") this.onRefusal(ticket);
            return toolResult(undefined, "Workspace preparation failed (" + ticket + "). No command was sent.");
        }
        const op = await api.memo(memo, { id: ticket.id, deadline, epoch, commandHash: commandHash(command) }, context);
        if (op.id !== ticket.id) return interrupted(op);
        signal?.throwIfAborted();
        if (!this.canSend()) return notSent();
        const address = { ...op, sessionId, taskId: api.taskId };
        const result = await channel.send(ticket.route, { address, epoch, leaseId, command }).catch(() => undefined);
        if (!result || result.decision === "unconfirmed") return interrupted(op);
        if (result.decision === "inline") return toolResult(result.reply, "");
        if (result.decision === "pending") return { kind: "sleep", signals: [ready.key(op.id)], until: op.deadline };
        if (result.decision === "fenced" || result.decision === "stopped") this.onRefusal(result.decision);
        return toolResult(undefined, "Workspace admission refused (" + result.decision + "). No command was sent.");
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
            const { text, remaining } = await this.result(api.taskId, op, !!received);
            if (text === undefined && remaining > 0) {
                // Pi already consumed this signal key. A fast local clock must not move the PG deadline.
                return { kind: "sleep", until: api.now() + remaining };
            }
            return toolResult(text, "Timed out waiting for the result. Outcome unknown.");
        }
        const { sessionId, epoch, leaseId } = this.lease;
        let status: Admission;
        try {
            status = await submit({ address: { ...op, sessionId, taskId: api.taskId }, epoch, leaseId, command });
        } catch {
            const { text } = await this.result(api.taskId, op);
            return toolResult(text, "Tool delivery was not confirmed. Outcome unknown.");
        }
        if (status === "fenced" || status === "stopped") {
            this.onRefusal(status);
        } else if (status !== "accepted" && status !== "duplicate") {
            return { output: [{ type: "text", text: `Tool admission refused (${status}).` }], isError: true };
        } else if (this.local) {
            const text = await this.local.wait(api, op, context.abortSignal);
            if (text !== undefined) return toolResult(text, "");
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
                        return toolResult(text, "Stopped waiting. Outcome unknown.");
                    },
                }),
            ],
        });
    }
}
