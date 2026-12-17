import { MAX_RENEWAL_BATCH } from "./session-leases.ts";

type Heartbeat = {
    due: number;
    phase: number;
    renew: () => Promise<number | void> | void;
};

export class WorkerRenewals {
    private readonly groups: Set<Heartbeat>[] = [];
    private readonly period: number;
    private readonly spacing: number;
    private readonly start: number;
    private timer?: NodeJS.Timeout;
    private scheduled = Infinity;
    private active = 0;
    private closed = false;

    constructor(maxSessions: number, period: number) {
        this.period = period;
        this.spacing = period / Math.ceil(maxSessions / MAX_RENEWAL_BATCH);
        this.start = performance.now() + Math.random() * period;
    }

    private next(phase: number, began: number) {
        const earliest = began + this.period / 2;
        return phase + Math.ceil((earliest - phase) / this.period) * this.period;
    }

    track(claimedAt: number, renew: Heartbeat["renew"]) {
        let slot = this.groups.findIndex(group => group.size < MAX_RENEWAL_BATCH);
        if (slot < 0) slot = this.groups.push(new Set()) - 1;
        const group = this.groups[slot];
        const phase = this.start + slot * this.spacing;
        const job = { phase, due: this.next(phase, claimedAt), renew };
        group.add(job);
        this.schedule(job.due);
        return () => {
            if (group.delete(job) && this.groups.every(g => !g.size)) {
                clearTimeout(this.timer);
                this.scheduled = Infinity;
            }
        };
    }

    private schedule(at: number) {
        if (this.closed || this.active >= 2 || at >= this.scheduled) return;
        clearTimeout(this.timer);
        this.scheduled = at;
        this.timer = setTimeout(() => this.flush(), Math.ceil(at - performance.now()));
    }

    private flush() {
        if (this.closed || this.active >= 2) return;
        clearTimeout(this.timer);
        this.scheduled = Infinity;
        const now = performance.now();
        const due: Heartbeat[] = [];
        let next = Infinity;
        for (const group of this.groups) for (const job of group) {
            if (job.due <= now) due.push(job);
            else next = Math.min(next, job.due);
        }
        if (!due.length) return this.schedule(next);
        due.sort((a, b) => a.due - b.due);
        const batch = due.splice(0, MAX_RENEWAL_BATCH);
        this.active++;
        // Start the whole batch in one turn so SessionLeases sends a single SQL call.
        void Promise.all(batch.map(async job => {
            job.due = Infinity;
            const retryMs = await job.renew();
            job.due = retryMs === undefined ? this.next(job.phase, now) : performance.now() + retryMs;
        })).finally(() => {
            this.active--;
            this.flush();
        });
        this.schedule(due[0]?.due ?? next);
    }

    close() {
        this.closed = true;
        clearTimeout(this.timer);
        this.groups.length = 0;
    }
}
