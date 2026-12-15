import { defineSignal, type Harness, type TaskId } from "@earendil-works/pi-durable";
import type { Context } from "@earendil-works/chord/context";
import { Type } from "typebox";
import type { Pool } from "pg";

export const historyReady = defineSignal({ name: "pma.history", version: 1, schema: Type.Boolean() });

type Task = {
    id: TaskId;
    kind: string;
    abortRequested?: boolean;
    memos?: Readonly<Record<string, unknown>>;
    state: { status: string; signals?: readonly { signal: string; key: string }[] };
};

export function historyWait(task: Task) {
    if (task.kind !== "pi.tool" || task.abortRequested || task.state.status !== "sleeping") return;
    const op = task.memos?.["pma.operation"] as
        | { tool?: string; cutSeq?: number; deadline?: number }
        | undefined;
    const signals = task.state.signals;
    if (
        op?.tool === "subagent" &&
        op.cutSeq &&
        op.deadline &&
        signals?.length === 1 &&
        signals[0].signal === historyReady.name
    )
        return { key: signals[0].key, seq: BigInt(op.cutSeq), deadline: op.deadline };
}

type Wait = NonNullable<ReturnType<typeof historyWait>> & {
    sessionId: string;
    wake: () => Promise<void>;
};

export class BranchWaits {
    private readonly pending = new Set<Wait>();
    private timer?: NodeJS.Timeout;
    private polling?: Promise<void>;
    private readonly pool: Pool;
    private readonly onError?: (error: unknown) => void;

    constructor(pool: Pool, onError?: (error: unknown) => void) {
        this.pool = pool;
        this.onError = onError;
    }

    attach(
        sessionId: string,
        harness: Harness,
        context: Context,
        active: () => boolean,
        fail: (error: unknown) => void,
    ) {
        const held = new Map<TaskId, Wait>();
        let closed = false;
        return {
            observe: (task: Task) => {
                if (closed || task.kind !== "pi.tool") return;
                const current = held.get(task.id);
                const next = historyWait(task);
                // A signal commit republishes the same sleeping Task before it resumes.
                if (current && current.key === next?.key) return;
                if (current) {
                    held.delete(task.id);
                    this.pending.delete(current);
                }
                if (!next || !active()) return;
                const item: Wait = {
                    ...next,
                    sessionId,
                    wake: async () => {
                        if (!active() || closed) return;
                        try {
                            await harness.signal(task.id, historyReady, next.key, true, context);
                            if (!closed && active()) harness.resume();
                        } catch (e) {
                            if (!closed && active()) fail(e);
                        }
                    },
                };
                held.set(task.id, item);
                this.pending.add(item);
                this.schedule();
            },
            close: () => {
                closed = true;
                for (const item of held.values()) this.pending.delete(item);
                held.clear();
                if (!this.pending.size) {
                    clearTimeout(this.timer);
                    this.timer = undefined;
                }
            },
        };
    }

    private schedule() {
        if (this.timer || this.polling || !this.pending.size) return;
        this.timer = setTimeout(() => {
            this.timer = undefined;
            this.polling = this.poll()
                .catch((e) => this.onError?.(e))
                .finally(() => {
                    this.polling = undefined;
                    this.schedule();
                });
        }, 1000);
    }

    private async poll() {
        const now = Date.now();
        for (const item of this.pending) if (item.deadline <= now) this.pending.delete(item);
        const waiting = [...this.pending];
        if (!waiting.length) return;
        const ids = [...new Set(waiting.map((w) => w.sessionId))];
        const { rows } = await this.pool.query<{ session_id: string; next_seq: string }>(
            "SELECT session_id,next_seq FROM pi_durable.sessions WHERE session_id=ANY($1::uuid[])",
            [ids],
        );
        const positions = new Map(rows.map((r) => [r.session_id, BigInt(r.next_seq)]));
        for (const w of waiting) {
            if (
                (positions.get(w.sessionId) ?? 0n) <= w.seq ||
                !this.pending.delete(w) ||
                w.deadline <= Date.now()
            )
                continue;
            void w.wake();
        }
    }
}
