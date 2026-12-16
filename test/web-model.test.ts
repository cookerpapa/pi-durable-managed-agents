import { expect, it } from "vitest";
import { draftPlayback, navigators, snapshot, timeline, update, type Entry, type Snapshot } from "../web/model.ts";

const input = (position: number): Entry => ({
    position,
    type: "input",
    source: "user",
    messageId: String(position),
    text: "message " + position,
});
const call = (position: number): Entry => ({
    position,
    type: "assistant",
    outcome: "tools",
    parts: [{ type: "toolCall", callId: "same", name: "read", arguments: {} }],
});
const reply = (position: number): Entry => ({
    position,
    type: "toolResult",
    callId: "same",
    name: "read",
    text: "result " + position,
    failed: false,
});
const initial: Snapshot = {
    sessionId: "a",
    revision: "1/1",
    entries: [],
    before: null,
    preview: [],
    draft: null,
    gap: false,
    pending: [{ messageId: "1", text: "message 1", mode: "steer", editable: true }],
};

it("paces only the latest live batch and immediately reconciles snapshots, corrections and Stop", () => {
    const page = snapshot(null, initial, new Set());
    const first = update(page, { entries: [], draft: { op: "replace", text: "今天下雨了" } }, 100);
    const frame = draftPlayback(first.draft!, first.draftBatch!);
    expect([100, 150, 200, 250, 300, 350].map(frame)).toEqual(["今", "今天", "今天下", "今天下雨", "今天下雨了", "今天下雨了"]);
    const next = update(first, { entries: [], draft: { op: "append", text: "👩‍💻e\u0301。" } }, 180);
    const more = draftPlayback(next.draft!, next.draftBatch!);
    expect(more(180)).toBe("今天下雨了👩‍💻");
    expect(more(340)).toBe("今天下雨了👩‍💻e\u0301");
    expect(more(430)).toBe(next.draft);
    expect(update(next, { entries: [] }, 190).draftBatch).toBe(next.draftBatch);
    expect(snapshot(next, { ...initial, draft: next.draft }, new Set()).draftBatch).toBeUndefined();
    const fixed = update(next, { entries: [], draft: { op: "replace", text: "重新回答" } }, 210);
    expect(fixed).toMatchObject({ draft: "重新回答", draftBatch: undefined });
    const stopped = update(next, { entries: [], draft: { op: "clear" } }, 220);
    expect(stopped).toMatchObject({ draft: null, draftBatch: undefined });
});

it("reconciles the pending input, preview, draft and confirmed Entries by their own identities", () => {
    const question = input(1);
    const opening = snapshot(null, initial, new Set());
    const start = update(opening, { entries: [question], draft: { op: "append", text: "hel" } }, 0);
    const more = update(start, { entries: [question], draft: { op: "append", text: "lo" } }, 0);
    expect(more.draft).toBe("hello");
    expect(more.preview).toEqual([question]);
    expect(more.pending).toEqual([]);
    expect(more.read.has("1")).toBe(false);
    const retried = update(more, { entries: [], draft: { op: "replace", text: "new" } }, 0);
    const interruption: Entry = {
        position: 2,
        type: "assistant",
        outcome: "interrupted",
        parts: [{ type: "text", text: "new" }],
    };
    const done = update(retried, { entries: [interruption], draft: { op: "clear" } }, 0);
    expect(done.draft).toBeNull();
    const confirmed = snapshot(
        done,
        { ...initial, pending: [], entries: [question, interruption] },
        new Set(["1"]),
    );
    expect(timeline(confirmed).rows).toEqual([question, interruption]);
    expect(confirmed.preview).toEqual([]);
    expect(snapshot(confirmed, { ...initial, pending: [], entries: [question] }, new Set()).entries).toEqual([
        question,
    ]);
});

it("keeps loaded older pages when a snapshot overlaps, never resurrects a trimmed suffix", () => {
    const before = snapshot(null, { ...initial, entries: [input(1), input(2), input(4)] }, new Set());
    const next = snapshot(before, { ...initial, before: 4, entries: [input(4), input(6)] }, new Set());
    expect(next.entries.map((e) => e.position)).toEqual([1, 2, 4, 6]);
    expect(next.before).toBeNull();
    expect(snapshot(next, { ...initial, entries: [input(1)] }, new Set()).entries).toEqual([input(1)]);
});

it("pairs tool replies with the nearest open call, without pairing across a gap", () => {
    const separate = timeline({ entries: [call(1)], preview: [reply(2)], gap: true });
    expect(separate.rows).toEqual([call(1), { type: "gap", position: -1 }]);
    expect(timeline({ entries: [reply(2)], preview: [], gap: false }).missingCall).toBe(true);
    const cards = timeline({ entries: [call(1), reply(2), call(3)], preview: [reply(4)], gap: false });
    expect(cards.rows).toMatchObject([
        { parts: [{ result: { position: 2 } }] },
        { parts: [{ result: { position: 4 } }] },
    ]);
});

it("moves a twenty-button window over human messages only", () => {
    const entries: Entry[] = Array.from({ length: 58 }, (_, i) => input(i + 1));
    entries.splice(1, 0, { type: "input", position: 60, source: "agent", text: "internal" });
    const { rows } = timeline({ entries, preview: [], gap: false });
    const first = navigators(rows, 0);
    expect(first.items).toHaveLength(20);
    expect(first.items[1].caption).toBe("message 2");
    const end = navigators(rows, rows.length);
    expect(end.current).toBe(58);
    expect(end.items[0].caption).toBe("message 39");
});
