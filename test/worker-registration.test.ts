import { randomUUID } from "node:crypto";
import { Pool } from "pg";
import { WebSocket } from "ws";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { WorkerRegistration } from "../src/worker-registration.ts";
import { SessionWakeNotifier } from "../src/session-wake-notifier.ts";

beforeEach(() => { vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "performance"] }); });
afterEach(() => { vi.useRealTimers(); vi.restoreAllMocks(); });

const member = () => ({ sessionId: randomUUID(), epoch: "1" });
function connection() {
    const send = vi.fn(), repair = vi.fn();
    const socket = { readyState: WebSocket.OPEN, send } as unknown as WebSocket;
    return { send, repair, routes: new WorkerRegistration(socket, 550, repair) };
}

it("checks only the batch registered on its connection and repairs a late registration", async () => {
    const { routes, repair, send } = connection();
    const seen: number[] = [];
    const first = routes.claim([member()]).then(() => seen.push(1));
    const second = routes.claim([member(), member()]).then(() => seen.push(2));
    expect(send.mock.calls[0][0]).toMatch(/^claimed:1:/);
    expect(send.mock.calls[1][0]).toMatch(/^claimed:2:/);
    routes.confirm(2);
    await second;
    expect(seen).toEqual([2]);
    await vi.advanceTimersByTimeAsync(549);
    expect(seen).toEqual([2]);
    await vi.advanceTimersByTimeAsync(1);
    await first;
    expect(seen).toEqual([2,1]);
    routes.confirm(1);
    expect(repair).toHaveBeenCalledOnce();
    routes.close();
});

it("rebuilds all current routes before one reconnect scan and ignores old socket acknowledgements", async () => {
    const old = connection(), live = connection();
    const members = Array.from({ length: 129 }, member);
    const prior = old.routes.claim(members.slice(0,1));
    old.routes.close();
    await prior;
    const restored = live.routes.reconnect(members);
    expect(live.send).toHaveBeenCalledTimes(2);
    expect(live.send.mock.calls[0][0].split(",")).toHaveLength(128);
    expect(live.send.mock.calls[1][0]).toBe("owned:2:" + members[128].sessionId + "@1");
    old.routes.confirm(1);
    live.routes.confirm(2);
    await vi.advanceTimersByTimeAsync(1);
    expect(old.repair).not.toHaveBeenCalled();
    expect(live.repair).not.toHaveBeenCalled();
    live.routes.confirm(1);
    await restored;
    expect(live.repair).toHaveBeenCalledOnce();
    live.routes.close();
});

it("sends the leading wake promptly, merges subsequent targets and stays idle after the last mark", async () => {
    const query = vi.spyOn(Pool.prototype, "query").mockResolvedValue(undefined as never);
    const wake = new SessionWakeNotifier({});
    try {
        for (let i = 0; i < 384; i++) wake.markDirty();
        await vi.advanceTimersByTimeAsync(1);
        expect(query).toHaveBeenCalledOnce();
        const a = member(), b = member();
        wake.markDirty(a);
        wake.markDirty(a);
        wake.markDirty(b);
        await vi.advanceTimersByTimeAsync(23);
        expect(query).toHaveBeenCalledOnce();
        await vi.advanceTimersByTimeAsync(2);
        expect(query).toHaveBeenCalledTimes(2);
        expect(query).toHaveBeenLastCalledWith("SELECT pg_notify($1, $2)", [
            "pma_turn_ready", JSON.stringify([[a.sessionId,1],[b.sessionId,1]]),
        ]);
        await vi.advanceTimersByTimeAsync(1000);
        expect(query).toHaveBeenCalledTimes(2);
        wake.markDirty();
        await vi.advanceTimersByTimeAsync(1);
        expect(query).toHaveBeenCalledTimes(3);
    } finally {
        await wake.close();
    }
});

it("separates the 10 ms web hint from 25 ms owner hints on one connection", async () => {
    const query = vi.spyOn(Pool.prototype, "query").mockResolvedValue(undefined as never);
    const wake = new SessionWakeNotifier({});
    const a = randomUUID(), b = randomUUID();
    try {
        wake.markUserMail(a);
        expect(query).not.toHaveBeenCalled();
        await vi.advanceTimersByTimeAsync(1);
        expect(query).toHaveBeenCalledTimes(2);
        expect(query.mock.calls[0][1]).toEqual(["pma_turn_ready", JSON.stringify([[a, 1]])]);
        expect(query.mock.calls[1][1]).toEqual([[a]]);
        expect(query.mock.contexts[1]).toBe(query.mock.contexts[0]);
        wake.markUserMail(b);
        wake.markUserMail(a);
        wake.markUserMail(b);
        await vi.advanceTimersByTimeAsync(8);
        expect(query).toHaveBeenCalledTimes(2);
        await vi.advanceTimersByTimeAsync(1);
        expect(query.mock.calls[2][1]).toEqual([[b, a]]);
        await vi.advanceTimersByTimeAsync(15);
        expect(query.mock.calls[3][1]).toEqual(["pma_turn_ready", JSON.stringify([[b, 1], [a, 1]])]);
        await vi.advanceTimersByTimeAsync(500);
        expect(query).toHaveBeenCalledTimes(4);
        wake.markUserMail(a);
        await vi.advanceTimersByTimeAsync(1);
        expect(query).toHaveBeenCalledTimes(6);
    } finally {
        await wake.close();
    }
});

it("coalesces member hints and keeps the family payload when ordinary mail overlaps", async () => {
    const query = vi.spyOn(Pool.prototype, "query").mockResolvedValue(undefined as never);
    const wake = new SessionWakeNotifier({});
    const a = randomUUID(), b = randomUUID();
    wake.markMembers([a, b, a]);
    wake.markUserMail(a);
    expect(query).not.toHaveBeenCalled();
    await vi.advanceTimersByTimeAsync(1);
    expect(query).toHaveBeenCalledTimes(2);
    expect(query).toHaveBeenCalledWith(expect.stringContaining("notify_member"), [[a,b]]);
    await wake.close();
});

it("preserves web destinations on Worker overflow and drains new mail behind a failed publish", async () => {
    const query = vi.spyOn(Pool.prototype, "query").mockResolvedValue(undefined as never);
    const errors: unknown[] = [];
    const wake = new SessionWakeNotifier({}, e => errors.push(e));
    const ids = Array.from({ length: 384 }, () => randomUUID());
    let fail!: (e: Error) => void;
    const blocked = new Promise<never>((_, reject) => { fail = reject; });
    query.mockResolvedValueOnce(undefined as never).mockReturnValueOnce(blocked as never);
    for (const id of ids) wake.markUserMail(id);
    await vi.advanceTimersByTimeAsync(1);
    expect(query.mock.calls[0][1]).toEqual(["pma_turn_ready", "mail-refresh"]);
    expect(query.mock.calls[1][1]).toEqual([ids]);
    wake.markUserMail(ids[0]);
    const close = wake.close();
    const failure = Error("offline");
    fail(failure);
    await close;
    expect(errors).toEqual([failure]);
    expect(query.mock.calls.slice(2).map(c => c[1])).toContainEqual([[ids[0]]]);
    expect(query).toHaveBeenCalledTimes(4);
    wake.markUserMail(ids[0]);
    await vi.advanceTimersByTimeAsync(100);
    expect(query).toHaveBeenCalledTimes(4);
});
