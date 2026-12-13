import type { ConversationId, EntryRecord, Seq } from "@earendil-works/pi-durable";

export const HISTORY_TTL_MS = 5 * 60_000;
export const DEFAULT_HISTORY_BYTES = 64 * 1024 * 1024;

export type CachedEntry = { entry: EntryRecord; seq: Seq; bytes: number };
type SessionEntries = { entries: Map<number, CachedEntry>; bytes: number; warmUntil: number };

export class EntryHistoryCache {
    private readonly sessions = new Map<string, SessionEntries>();
    private readonly maxBytes: number;
    private readonly notify: (sessionId: string, ttl: number) => void;
    private usedBytes = 0;
    readonly stats = { hits: 0, savedBytes: 0 };

    constructor(maxBytes = DEFAULT_HISTORY_BYTES, notify: (sessionId: string, ttl: number) => void = () => {}) {
        if (!Number.isSafeInteger(maxBytes) || maxBytes < 0) throw new Error("Invalid history cache budget");
        this.maxBytes = maxBytes;
        this.notify = notify;
    }

    private get(sessionId: string): SessionEntries | undefined {
        const history = this.sessions.get(sessionId);
        if (!history) return;
        if (history.warmUntil > 0 && history.warmUntil <= Date.now()) {
            this.discard(sessionId);
            return;
        }
        this.sessions.delete(sessionId);
        this.sessions.set(sessionId, history);
        return history;
    }

    begin(sessionId: string): void {
        const history = this.get(sessionId);
        if (history?.warmUntil) {
            history.warmUntil = 0;
            this.notify(sessionId, 0);
        }
    }

    keep(sessionId: string): void {
        const history = this.get(sessionId);
        if (!history) return;
        history.warmUntil = Date.now() + HISTORY_TTL_MS;
        this.notify(sessionId, HISTORY_TTL_MS);
    }

    advertise(): void {
        const now = Date.now();
        for (const [id, history] of this.sessions) {
            if (history.warmUntil > now) this.notify(id, history.warmUntil - now);
        }
    }

    trimIdle(): number {
        let count = 0;
        for (const [id, entry] of this.sessions) {
            if (entry.warmUntil) { this.discard(id); count++; }
        }
        return count;
    }

    discard(sessionId: string): void {
        const history = this.sessions.get(sessionId);
        if (!history) return;
        this.sessions.delete(sessionId);
        this.usedBytes -= history.bytes;
        if (history.warmUntil) this.notify(sessionId, 0);
    }

    remember(sessionId: string, row: CachedEntry): void {
        const cost = row.bytes + 96;
        if (cost > this.maxBytes) return;
        let history = this.get(sessionId);
        if (!history) {
            history = { entries: new Map(), bytes: 0, warmUntil: 0 };
            this.sessions.set(sessionId, history);
        }
        const previous = history.entries.get(row.entry.id);
        if (previous?.seq === row.seq) return;
        const added = previous ? cost - (previous.bytes + 96) : cost;
        history.entries.set(row.entry.id, row);
        history.bytes += added;
        this.usedBytes += added;
        while (this.usedBytes > this.maxBytes) this.discard(this.sessions.keys().next().value!);
    }

    page(sessionId: string, conversationId: ConversationId, lower: number, upper: number, limit: number, ascending = false) {
        const rows = [] as CachedEntry[];
        const history = this.get(sessionId);
        for (const row of history?.entries.values() ?? []) {
            const entry = row.entry;
            if (entry.conversationId === conversationId && entry.id >= lower && entry.id <= upper) rows.push(row);
        }
        rows.sort((a, b) => ascending ? a.entry.id - b.entry.id : b.entry.id - a.entry.id);
        return new Map(rows.slice(0, limit).map((row) => [row.entry.id, row]));
    }

    reused(row: CachedEntry): EntryRecord {
        this.stats.hits++;
        this.stats.savedBytes += row.bytes;
        return row.entry;
    }
}
