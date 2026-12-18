import { Pool, type PoolConfig } from "pg";
import type { MailTarget } from "./platform-mailbox.ts";

export const SESSION_WAKE_CHANNEL = "pma_turn_ready";
export const MAIL_REFRESH_FRAME = "mail-refresh";
const notificationWindowMs = 25;
const webWindowMs = 10;
const notifyMembers = "SELECT pma_platform.notify_member(id) FROM unnest($1::uuid[]) AS batch(id)";
// UUID and safe-integer pairs stay well below the PostgreSQL payload limit.
const maxMailTargets = 96;

class HintBatch {
    private readonly windowMs: number;
    private readonly send: () => Promise<void>;
    private nextSend = 0;
    private pending = false;
    private timer?: ReturnType<typeof setTimeout>;
    private publishing?: Promise<void>;
    private stopped = false;

    constructor(windowMs: number, send: () => Promise<void>) {
        this.windowMs = windowMs;
        this.send = send;
    }

    mark() {
        if (this.stopped) return;
        this.pending = true;
        if (this.timer || this.publishing) return;
        const wait = Math.max(0, Math.ceil(this.nextSend - performance.now()));
        this.timer = setTimeout(() => {
            this.timer = undefined;
            this.nextSend = performance.now() + this.windowMs;
            this.pending = false;
            this.publishing = this.send().finally(() => {
                this.publishing = undefined;
                if (this.pending) this.mark();
            });
        }, wait);
    }

    async close() {
        this.stopped = true;
        clearTimeout(this.timer);
        await this.publishing;
        if (this.pending) await this.send();
    }
}

/** Share one notifier among the writes made by a sender process. */
export class SessionWakeNotifier {
    private readonly pool: Pool;
    private readonly onError?: (error: unknown) => void;
    private readonly targets = new Map<string, [string, number | "reply"]>();
    private readonly webSessions = new Set<string>();
    private readonly members = new Set<string>();
    private readonly wakes: HintBatch;
    private readonly web: HintBatch;
    private mailOverflow = false;
    private closing?: Promise<void>;

    constructor(connection: PoolConfig, onError?: (error: unknown) => void, windowMs = notificationWindowMs) {
        this.onError = onError;
        this.pool = new Pool({
            ...connection, password: connection.password, max: 1, min: 0,
            connectionTimeoutMillis: 2_000, query_timeout: 2_000, allowExitOnIdle: true,
        });
        this.pool.on("error", (error) => this.onError?.(error));
        this.wakes = new HintBatch(windowMs, () => {
            const payload = this.mailOverflow ? MAIL_REFRESH_FRAME
                : this.targets.size === 0 ? "" : JSON.stringify([...this.targets.values()]);
            this.targets.clear();
            this.mailOverflow = false;
            return this.publish("SELECT pg_notify($1, $2)", [SESSION_WAKE_CHANNEL, payload]);
        });
        this.web = new HintBatch(webWindowMs, async () => {
            const members = [...this.members];
            const ids = [...this.webSessions].filter(id => !this.members.has(id));
            this.members.clear();
            this.webSessions.clear();
            if (members.length) await this.publish(notifyMembers, [members]);
            if (ids.length) await this.publish("SELECT pg_notify('pma_session_changed', id) FROM unnest($1::text[]) AS batch(id)", [ids]);
        });
    }

    markMembers(ids: readonly string[]): void {
        if (this.closing || !ids.length) return;
        for (const id of ids) this.members.add(id);
        this.web.mark();
    }

    markUserMail(sessionId: string): void {
        if (this.closing) return;
        this.markDirty({ sessionId });
        this.webSessions.add(sessionId);
        this.web.mark();
    }

    markDirty(target?: MailTarget): void {
        this.mark(target && [target.sessionId, target.conversationId ?? 1]);
    }

    markReply(sessionId: string): void {
        this.mark([sessionId, "reply"]);
    }

    private mark(target?: [string, number | "reply"]): void {
        if (this.closing) return;
        if (target && !this.mailOverflow) {
            this.targets.set(target.join(":"), target);
            if (this.targets.size > maxMailTargets) {
                this.targets.clear();
                this.mailOverflow = true;
            }
        }
        this.wakes.mark();
    }

    private async publish(sql: string, args: (string | string[])[]): Promise<void> {
        try {
            await this.pool.query(sql, args);
        } catch (error) {
            // The scheduler, Worker and live viewers reconcile from committed rows.
            this.onError?.(error);
        }
    }

    close(): Promise<void> {
        this.closing ??= Promise.all([this.wakes.close(), this.web.close()]).then(() => this.pool.end());
        return this.closing;
    }
}

/** Standalone storage clients can publish a committed batch without owning a long-lived notifier. */
export function membersCommitted(pool: Pool, wake: SessionWakeNotifier | undefined, ids: string[]) {
    if (!ids.length) return;
    if (wake) wake.markMembers(ids);
    else void pool.query(notifyMembers, [ids]).catch(() => { /* The viewer reconciles on heartbeat. */ });
}
