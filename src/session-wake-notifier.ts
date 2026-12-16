import { Pool, type PoolConfig } from "pg";
import type { MailTarget } from "./platform-mailbox.ts";

export const SESSION_WAKE_CHANNEL = "pma_turn_ready";
export const MAIL_REFRESH_FRAME = "mail-refresh";
const notificationWindowMs = 25;
// UUID and safe-integer pairs stay well below the PostgreSQL payload limit.
const maxMailTargets = 96;

/** Share one notifier among the writes made by a sender process. */
export class SessionWakeNotifier {
    private readonly pool: Pool;
    private readonly onError?: (error: unknown) => void;
    private dirty = false;
    private readonly targets = new Map<string, [string, number | "reply"]>();
    private readonly windowMs: number;
    private mailOverflow = false;
    private nextSend = 0;
    private timer?: ReturnType<typeof setTimeout>;
    private publishing?: Promise<void>;
    private closing?: Promise<void>;

    constructor(connection: PoolConfig, onError?: (error: unknown) => void, windowMs = notificationWindowMs) {
        this.windowMs = windowMs;
        this.onError = onError;
        this.pool = new Pool({
            ...connection, password: connection.password, max: 1, min: 0,
            connectionTimeoutMillis: 2_000, query_timeout: 2_000, allowExitOnIdle: true,
        });
        this.pool.on("error", (error) => this.onError?.(error));
    }

    markDirty(target?: MailTarget): void {
        this.mark(target && [target.sessionId, target.conversationId ?? 1]);
    }

    markReply(sessionId: string): void {
        this.mark([sessionId, "reply"]);
    }

    private mark(target?: [string, number | "reply"]): void {
        if (this.closing) return;
        this.dirty = true;
        if (target && !this.mailOverflow) {
            this.targets.set(target.join(":"), target);
            if (this.targets.size > maxMailTargets) {
                this.targets.clear();
                this.mailOverflow = true;
            }
        }
        this.schedule();
    }

    private schedule(): void {
        if (!this.dirty || this.timer || this.publishing || this.closing) return;
        const wait = Math.max(0, Math.ceil(this.nextSend - performance.now()));
        this.timer = setTimeout(() => {
            this.timer = undefined;
            this.nextSend = performance.now() + this.windowMs;
            this.dirty = false;
            const payload = this.mailOverflow ? MAIL_REFRESH_FRAME
                : this.targets.size === 0 ? "" : JSON.stringify([...this.targets.values()]);
            this.targets.clear();
            this.mailOverflow = false;
            this.publishing = this.publish(payload).finally(() => {
                this.publishing = undefined;
                this.schedule();
            });
        }, wait);
    }

    private async publish(payload: string): Promise<void> {
        try {
            await this.pool.query("SELECT pg_notify($1, $2)", [SESSION_WAKE_CHANNEL, payload]);
        } catch (error) {
            // The scheduler's reconciliation finds committed work after a lost wake.
            this.onError?.(error);
        }
    }

    close(): Promise<void> {
        clearTimeout(this.timer);
        this.closing ??= (this.publishing ?? Promise.resolve()).finally(() => this.pool.end());
        return this.closing;
    }
}
