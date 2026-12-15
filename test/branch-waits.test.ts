import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import type { Harness, TaskId } from "@earendil-works/pi-durable";
import type { Pool } from "pg";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { BranchWaits, historyReady } from "../src/branch-waits.ts";

function sleeping(id: number, cutSeq: number, key = String(id)) {
    return {
        id: id as TaskId,
        kind: "pi.tool",
        state: { status: "sleeping", signals: [{ signal: historyReady.name, key }] },
        memos: { "pma.operation": { tool: "subagent", cutSeq, deadline: Date.now() + 30_000 } },
    };
}
function setup() {
    const query = vi.fn(),
        fail = vi.fn(),
        signal = vi.fn(async () => "delivered"),
        resume = vi.fn();
    const waits = new BranchWaits({ query } as unknown as Pool, fail);
    const bind = (session: string) =>
        waits.attach(session, { signal, resume } as unknown as Harness, BACKGROUND_CONTEXT, () => true, fail);
    return { query, fail, signal, resume, bind };
}

beforeEach(() => {
    vi.useFakeTimers();
});
afterEach(() => {
    vi.useRealTimers();
});
const tick = () => vi.advanceTimersByTimeAsync(1000);

it("checks distinct waiting Sessions once per second, signals each matching sleep once and stops when empty", async () => {
    const { query, signal, bind, resume } = setup();
    const a = bind("a"),
        b = bind("b");
    await tick();
    expect(query).not.toHaveBeenCalled();
    a.observe(sleeping(11, 33));
    a.observe(sleeping(12, 35));
    b.observe(sleeping(11, 33, "third"));
    query.mockResolvedValueOnce({
        rows: [
            { session_id: "a", next_seq: "34" },
            { session_id: "b", next_seq: "33" },
        ],
    });
    await vi.advanceTimersByTimeAsync(999);
    expect(query).not.toHaveBeenCalled();
    await vi.advanceTimersByTimeAsync(1);
    expect(query).toHaveBeenCalledTimes(1);
    expect(query.mock.calls[0][1]).toEqual([["a", "b"]]);
    expect(signal).toHaveBeenCalledTimes(1);
    expect(signal.mock.calls[0]).toEqual([11, historyReady, "11", true, BACKGROUND_CONTEXT]);
    a.observe(sleeping(11, 33));
    query.mockResolvedValueOnce({
        rows: [
            { session_id: "a", next_seq: "40" },
            { session_id: "b", next_seq: "34" },
        ],
    });
    await tick();
    expect(resume).toHaveBeenCalledTimes(3);
    await tick();
    expect(query).toHaveBeenCalledTimes(2);
    a.close();
    b.close();
});

it("ignores late reads after handoff and cancellation, never overlaps a slow read and recovers from a transient failure", async () => {
    const { query, signal, fail, bind } = setup();
    const previous = bind("a");
    previous.observe(sleeping(7, 1));
    let resolve!: (rows: unknown) => void;
    query.mockReturnValueOnce(
        new Promise((done) => {
            resolve = done;
        }),
    );
    await tick();
    await tick();
    expect(query).toHaveBeenCalledTimes(1);
    previous.close();
    const next = bind("a");
    next.observe(sleeping(7, 1));
    next.observe(sleeping(8, 1));
    next.observe({ ...sleeping(8, 1), abortRequested: true });
    next.observe({ ...sleeping(9, 1), state: { status: "terminal", signals: [] } });
    resolve({ rows: [{ session_id: "a", next_seq: "3" }] });
    await vi.advanceTimersByTimeAsync(0);
    expect(signal).not.toHaveBeenCalled();
    query
        .mockRejectedValueOnce(Error("offline"))
        .mockResolvedValueOnce({ rows: [{ session_id: "a", next_seq: "3" }] });
    await tick();
    expect(fail).toHaveBeenCalledOnce();
    await tick();
    expect(signal).toHaveBeenCalledOnce();
    next.close();
    await tick();
    expect(query).toHaveBeenCalledTimes(3);
});
