import type { TranscriptEntry } from "../src/transcript.ts";

export type Entry = TranscriptEntry;
export type Mode = "steer" | "followUp";
export type Mail = { messageId: string; text: string; mode: Mode; editable: boolean };
export type ModelChoice = { id: string; name: string; thinkingLevels: string[] };
export type AgentSelection = { modelId: string; thinkingLevel: string };
export type AgentSettings = AgentSelection & { instructions: string };
export type Status = {
    agent: AgentSelection;
    workspace: { workspaceId: string; name: string | null; cwd: string };
    state: "queued" | "running" | "sleeping" | "idle";
    paused: boolean;
    stopRequested: boolean;
    control: { action: "stop" | "continue" | "mail"; target: string } | null;
};
export type Page = {
    sessionId: string;
    revision: string | null;
    before: number | null;
    entries: Entry[];
    pending: Mail[];
};
export type Snapshot = Page & { preview: Entry[]; draft: string | null; gap: boolean };
export type Update = { entries: Entry[]; draft?: { op: "clear" } | { op: "append" | "replace"; text: string } };
export type Feed = Snapshot & { read: Set<string>; draftBatch?: { from: number; received: number } };
export type Session = {
    sessionId: string;
    workspaceId: string;
    cwd: string;
    lastActiveAt: string | null;
    title: string;
    state: Status["state"] | null;
    parentSessionId: string | null;
    rootSessionId: string;
    agentName: string | null;
    paused: boolean;
};
export type Workspace = { workspaceId: string; name: string };
export type Space = { tenantId: string; personal: boolean; name: string };
export type Account = { mcpEnabled: boolean; workspaceFiles: boolean; userId: string; username: string; spaces: Space[]; models: ModelChoice[] };

function merge(previous: Entry[], latest: Entry[]) {
    if (!latest.length) return previous;
    const byId = new Map(previous.map((e) => [e.position, e]));
    for (const item of latest) byId.set(item.position, item);
    return [...byId.values()].sort((a, b) => a.position - b.position);
}

export function snapshot(previous: Feed | null, next: Snapshot, read: Set<string>): Feed {
    // A new page can overlap older, already loaded pages. Never promote previews across a disconnect.
    const positions = new Set(next.entries.map((e) => e.position));
    const keep = previous && next.before && previous.entries.some((e) => positions.has(e.position));
    const earlier = keep ? previous.entries.filter((e) => e.position < next.before!) : [];
    return {
        ...next,
        draftBatch: undefined,
        read,
        entries: earlier.concat(next.entries),
        before: keep ? previous.before : next.before,
    };
}

export function update(previous: Feed, { entries, draft }: Update, received: number): Feed {
    const placed = new Set(entries.flatMap((e) => (e.type === "input" && e.messageId ? [e.messageId] : [])));
    return {
        ...previous,
        preview: merge(previous.preview, entries),
        pending: placed.size ? previous.pending.filter((m) => !placed.has(m.messageId)) : previous.pending,
        ...draftUpdate(previous.draft, draft, received),
    };
}

function draftUpdate(previous: string | null, change: Update["draft"], received: number) {
    if (!change) return;
    if (change.op === "clear") return { draft: null, draftBatch: undefined };
    if (change.op === "replace" && previous) return { draft: change.text, draftBatch: undefined };
    const prefix = previous ?? "";
    return { draft: prefix + change.text, draftBatch: { from: prefix.length, received } };
}

const graphemes = typeof Intl.Segmenter === "function" ? new Intl.Segmenter() : undefined;
export function draftPlayback(text: string, { from, received }: NonNullable<Feed["draftBatch"]>) {
    const delta = text.slice(from);
    if (!graphemes) return () => text;
    const segments = graphemes.segment(delta);
    return (now: number) => {
        const index = Math.floor((Math.max(0, now - received) * delta.length) / 250);
        if (index >= delta.length) return text;
        const part = segments.containing(index)!;
        return text.slice(0, from + part.index + part.segment.length);
    };
}

type Result = Extract<Entry, { type: "toolResult" }>;
type Assistant = Extract<Entry, { type: "assistant" }>;
type Call = Extract<Assistant["parts"][number], { type: "toolCall" }>;
export type Row =
    | Exclude<Entry, Result | Assistant>
    | (Omit<Assistant, "parts"> & { parts: ({ type: "text"; text: string } | (Call & { result?: Result }))[] })
    | { type: "gap" | "draft"; position: number };

export function missingDirectory(feed: Feed, workspaceId: string, cwd: string) {
    // Only the latest tool round can require the user's attention.
    for (const entries of [feed.preview, ...(feed.gap ? [] : [feed.entries])]) {
        for (let i = entries.length - 1; i >= 0; i--) {
            const item = entries[i];
            if (item.type !== "toolResult") return false;
            const location = item.unavailableDirectory;
            if (location?.workspaceId === workspaceId && location.cwd === cwd) return true;
        }
    }
    return false;
}

export function timeline(feed: Pick<Feed, "entries" | "preview" | "gap">) {
    const rows: Row[] = [];
    const open = new Map<string, (Call & { result?: Result })[]>();
    let missingCall = false;
    function add(entry: Entry, preview: boolean) {
        if (entry.type === "toolResult") {
            const call = open.get(entry.callId)?.pop();
            if (call) call.result = entry;
            else if (!preview || !feed.gap) missingCall = true;
        } else if (entry.type === "assistant") {
            const parts = entry.parts.map((part) => {
                if (part.type !== "toolCall") return part;
                const call = { ...part };
                const stack = open.get(part.callId) ?? [];
                stack.push(call);
                open.set(part.callId, stack);
                return call;
            });
            rows.push({ ...entry, parts });
        } else rows.push(entry);
    }
    for (const entry of feed.entries) add(entry, false);
    if (feed.gap) {
        open.clear();
        rows.push({ type: "gap", position: -1 });
    }
    for (const entry of feed.preview) add(entry, true);
    return { rows, missingCall };
}

export function navigators(rows: Row[], index: number) {
    const all = rows.flatMap((row, i) =>
        row.type === "input" && row.source === "user"
            ? [{ index: i, caption: row.text.trim().replace(/\s+/g, " ").slice(0, 90) }]
            : [],
    );
    const here = Math.max(
        0,
        all.findLastIndex((item) => item.index <= index),
    );
    const start = Math.max(0, Math.min(here - 9, all.length - 20));
    return { current: all[here]?.index, items: all.slice(start, start + 20) };
}
