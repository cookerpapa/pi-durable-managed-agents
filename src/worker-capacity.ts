import type { HarnessInspection } from "@earendil-works/pi-durable";
import { getHeapStatistics } from "node:v8";
import { historyWait } from "./branch-waits.ts";
import { isReplyWait } from "./tool-replies.ts";

export type Wait = { since: number; at?: number; signal: boolean };
export type PressureSlot = { wait?: Wait; reclaim?: () => void; closing?: boolean };

export function durableWait(view: HarnessInspection, at: number | undefined, since: number): Wait | undefined {
    let signal = false;
    let sleeping = false;
    for (const task of view.tasks) {
        if (task.state.kind === "waiting" || task.state.kind === "completing") continue;
        if (task.state.kind !== "sleeping" || task.record.state.status !== "sleeping") return;
        if (task.record.state.signals?.length) {
            if (!isReplyWait(task.record) && !historyWait(task.record)) return;
            signal = true;
        } else if (task.state.until === undefined) return;
        sleeping = true;
    }
    if (sleeping) return { at, signal, since };
}

// A remote job can finish long before its timeout. Prefer distant fixed timers, then oldest waits.
export function chooseWaits<T extends PressureSlot>(sessions: Iterable<T>, count: number, now = Date.now()): T[] {
    const candidates = [...sessions].filter((s) => s.wait && !s.closing && !s.reclaim && (s.wait.at ?? Infinity) > now);
    const rank = (w: Wait) => (w.signal ? 1 : (w.at ?? 0) - now > 30_000 ? 2 : 0);
    candidates.sort((a, b) => {
        const x = a.wait!,
            y = b.wait!;
        return rank(y) - rank(x) || (!x.signal && !y.signal ? y.at! - x.at! : 0) || x.since - y.since;
    });
    return candidates.slice(0, count);
}

export function memoryPressure(limit = process.constrainedMemory?.() || 0) {
    return (
        (limit > 0 && process.memoryUsage.rss() >= limit * 0.85) ||
        process.memoryUsage().heapUsed >= getHeapStatistics().heap_size_limit * 0.85
    );
}
