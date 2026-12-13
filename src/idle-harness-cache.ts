import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import type { Harness, Registry } from "@earendil-works/pi-durable";
import { HISTORY_TTL_MS } from "./entry-history-cache.ts";
import type { KafkaSessionStorage } from "./kafka-storage.ts";

export type IdleHarness = { harness: Harness; registry: Registry; storage: KafkaSessionStorage };

type IdleEntry = IdleHarness & {
    bytes: number;
    expires: number;
    timeout: ReturnType<typeof setTimeout>;
};

const MAX_IDLE_HARNESSES = 32;
const MAX_IDLE_BYTES = 64 * 1024 * 1024;

export class IdleHarnessCache {
    private readonly entries = new Map<string, IdleEntry>();
    private readonly closing = new Set<Promise<void>>();
    private bytes = 0;
    private readonly notify: (sessionId: string, ttl: number) => void;
    private readonly onError?: (error: unknown) => void;

    constructor(notify: (sessionId: string, ttl: number) => void, onError?: (error: unknown) => void) {
        this.notify = notify;
        this.onError = onError;
    }

    put(sessionId: string, value: IdleHarness): boolean {
        const bytes = value.storage.estimatedBytes;
        if (bytes > MAX_IDLE_BYTES) return false;
        this.evict(sessionId);
        while (this.entries.size >= MAX_IDLE_HARNESSES || this.bytes + bytes > MAX_IDLE_BYTES) {
            this.evict(this.entries.keys().next().value!);
        }
        const expires = Date.now() + HISTORY_TTL_MS;
        const timeout = setTimeout(() => this.evict(sessionId), HISTORY_TTL_MS);
        timeout.unref();
        this.entries.set(sessionId, { ...value, bytes, expires, timeout });
        this.bytes += bytes;
        this.notify(sessionId, HISTORY_TTL_MS);
        return true;
    }

    take(sessionId: string): IdleHarness | undefined {
        const entry = this.entries.get(sessionId);
        if (!entry) return;
        this.entries.delete(sessionId);
        clearTimeout(entry.timeout);
        this.bytes -= entry.bytes;
        this.notify(sessionId, 0);
        if (entry.expires > Date.now()) return entry;
        this.dispose(entry);
    }

    advertise(): void {
        const now = Date.now();
        for (const [id, entry] of this.entries) {
            if (entry.expires > now) this.notify(id, entry.expires - now);
        }
    }

    dispose(entry: IdleHarness): void {
        const closed = entry.harness.close(BACKGROUND_CONTEXT)
            .catch((error) => this.onError?.(error))
            .finally(() => { this.closing.delete(closed); });
        this.closing.add(closed);
    }

    get size() { return this.entries.size; }

    async close(): Promise<void> {
        for (const id of this.entries.keys()) this.evict(id);
        await Promise.all(this.closing);
    }

    private evict(sessionId: string): void {
        const entry = this.take(sessionId);
        if (entry) this.dispose(entry);
    }
}
