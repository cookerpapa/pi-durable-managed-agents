import type { HarnessInspection } from "@earendil-works/pi-durable";
import { monitorEventLoopDelay, performance } from "node:perf_hooks";
import { getHeapStatistics } from "node:v8";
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
            if (!isReplyWait(task.record)) return;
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

export function waitResidency(wait: Wait, holdMs: number, now: number): number {
    if (!wait.signal && wait.at !== undefined && wait.at - now > 30_000) return 0;
    return Math.max(0, wait.since + holdMs - now);
}

function memoryUsage(limit?: number): number {
    const budget = Math.min(limit ?? Infinity, process.constrainedMemory?.() || Infinity);
    const usage = process.memoryUsage();
    return Math.max(usage.rss / budget, usage.heapUsed / getHeapStatistics().heap_size_limit);
}

const trimAt = 0.8;
const pauseAt = 0.85;

export type Load = { utilization: number; lagMs: number; memory: number };

export function loadSampler(adaptive: boolean, budget?: number) {
    const delay = adaptive ? monitorEventLoopDelay({ resolution: 10 }) : undefined;
    let previous = performance.eventLoopUtilization();
    delay?.enable();
    return {
        read(): Load {
            const current = performance.eventLoopUtilization();
            const utilization = performance.eventLoopUtilization(current, previous).utilization;
            previous = current;
            const lagMs = delay ? delay.percentile(99) / 1e6 : 0;
            delay?.reset();
            return { utilization, lagMs, memory: memoryUsage(budget) };
        },
        close() {
            delay?.disable();
        },
    };
}

export class WorkerCapacity {
    readonly min: number;
    readonly max: number;
    target: number;
    private paused = false;
    private trim = false;
    private cool = 0;
    private hot = 0;

    constructor(max: number, initial = max) {
        if (!Number.isSafeInteger(max) || !Number.isSafeInteger(initial) || initial < 1 || initial > max)
            throw new Error("Invalid Worker capacity");
        this.min = this.target = initial;
        this.max = max;
    }

    get blocked() {
        return this.paused;
    }
    get trimIdle() {
        return this.trim;
    }

    observeMemory(memory: number) {
        this.trim = memory >= trimAt;
        this.paused = memory >= (this.paused ? trimAt : pauseAt);
    }

    available(active: number, batchSize: number) {
        return this.blocked ? 0 : Math.max(0, Math.min(batchSize, this.target - active));
    }

    canReclaim(active: number) {
        return !this.blocked && active === this.target && (this.target === this.max || !this.cool);
    }

    sample(active: number, batchSize: number, load: Load) {
        const { utilization, lagMs, memory } = load;
        this.observeMemory(memory);
        if (this.min === this.max) return;
        const nearLimit = active > 0 && active >= this.target - Math.min(batchSize, Math.floor(this.target / 8));
        const cool = utilization < 0.65 && lagMs < 20 && memory < 0.7;
        const hot = utilization >= 0.8 || lagMs >= 30 || memory >= pauseAt;
        this.cool = cool && nearLimit ? this.cool + 1 : 0;
        this.hot = hot ? this.hot + 1 : 0;
        if (this.cool >= 3) {
            this.target = Math.min(this.max, this.target + 16);
            this.cool = 0;
        } else if (this.hot >= 3) {
            this.target = Math.max(this.min, Math.floor(this.target * 0.9));
            this.hot = 0;
        }
    }
}
