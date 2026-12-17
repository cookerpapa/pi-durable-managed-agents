import { afterEach, beforeEach, expect, it, vi } from "vitest";
import type { Pool } from "pg";
import { SessionLeases, type TurnClaim } from "../src/session-leases.ts";
import { WorkerRenewals } from "../src/worker-renewals.ts";

beforeEach(() => {
    vi.useFakeTimers();
    vi.spyOn(Math, "random").mockReturnValue(0);
});
afterEach(() => {
    vi.restoreAllMocks();
    vi.useRealTimers();
});

it("spreads 256 simultaneous claims over a period, preserving full PG batches and Worker phase", async () => {
    const calls: { at: number; ids: string[] }[] = [];
    const leases = new SessionLeases({
        async query(_text: string, [ids]: [string[]]) {
            calls.push({ at: performance.now(), ids });
            return { rows: ids.map((_, i) => ({ slot: String(i + 1), must_stop: false, busy: false })) };
        },
    } as unknown as Pool, 30_000);
    const worker = new WorkerRenewals(256, 10_000);
    vi.mocked(Math.random).mockReturnValue(0.125);
    const other = new WorkerRenewals(16, 10_000);
    const second = vi.fn();
    other.track(0, second);
    const cancel = Array.from({ length: 256 }, (_, i) => worker.track(0, async () => {
        await leases.renewWorker({ sessionId: String(i) } as TurnClaim, false);
    }));
    await vi.advanceTimersByTimeAsync(11_249);
    expect(second).not.toHaveBeenCalled();
    await vi.advanceTimersByTimeAsync(13_750);
    expect(second).toHaveBeenCalledTimes(2);
    expect(calls.map(c => c.at)).toEqual(Array.from({ length: 32 }, (_, i) => 5_000 + 625 * i));
    for (const cycle of [calls.slice(0, 16), calls.slice(16)]) {
        expect(cycle.every(c => c.ids.length === 16)).toBe(true);
        expect(new Set(cycle.flatMap(c => c.ids)).size).toBe(256);
    }
    cancel.forEach(remove => remove());
    other.close();
    expect(vi.getTimerCount()).toBe(0);
});

it("keeps at most two batches in flight, skips released owners and stops draining on close", async () => {
    const worker = new WorkerRenewals(80, 1_000);
    const resolvers: (() => void)[] = [];
    const renew = vi.fn((_id: number) => new Promise<void>(resolve => resolvers.push(resolve)));
    const remove = Array.from({ length: 80 }, (_, i) => worker.track(0, () => renew(i)));
    await vi.advanceTimersByTimeAsync(1_500);
    expect(renew).toHaveBeenCalledTimes(32);
    // At phase zero, slots 3 and 4 went first. Slot 0 is the oldest queued group.
    remove[0]();
    for (const finish of resolvers.slice(0, 16)) finish();
    await vi.advanceTimersByTimeAsync(1);
    expect(renew).toHaveBeenCalledTimes(48);
    expect(renew).not.toHaveBeenCalledWith(0);
    expect(renew).toHaveBeenCalledWith(1);
    expect(vi.getTimerCount()).toBe(0);
    worker.close();
    for (const finish of resolvers) finish();
    await vi.advanceTimersByTimeAsync(3_000);
    expect(renew).toHaveBeenCalledTimes(48);
    expect(vi.getTimerCount()).toBe(0);
});

it("retries only busy leases, then rejoins the group without moving its regular heartbeat", async () => {
    const worker = new WorkerRenewals(16, 1_000);
    const times: number[] = [];
    const healthy = vi.fn();
    worker.track(0, healthy);
    worker.track(0, async () => {
        times.push(performance.now());
        if (times.length < 3) return 25;
    });
    const cancelled = vi.fn(async () => 25);
    const remove = worker.track(0, cancelled);
    await vi.advanceTimersByTimeAsync(1_001);
    remove();
    await vi.advanceTimersByTimeAsync(1_000);
    expect(times).toEqual([1_000, 1_025, 1_050, 2_000]);
    expect(healthy).toHaveBeenCalledTimes(2);
    expect(cancelled).toHaveBeenCalledTimes(1);
    worker.close();
});
