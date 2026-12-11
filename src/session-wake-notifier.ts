import { Pool, type PoolConfig } from "pg";
import type { MailTarget } from "./platform-mailbox.ts";

export const SESSION_WAKE_CHANNEL = "pma_turn_ready";
export const STEER_REFRESH_FRAME = "steer-refresh";
const notificationWindowMs = 25;
// UUID and safe-integer pairs stay well below the PostgreSQL payload limit.
const maxSteerTargets = 96;

/** Share one notifier among the writes made by a sender process. */
export class SessionWakeNotifier {
    private readonly pool: Pool;
    private readonly onError?: (error: unknown) => void;
    private dirty = false;
    private readonly steers = new Map<string, [string, number]>();
    private steerOverflow = false;
    private timer?: ReturnType<typeof setTimeout>;
    private publishing?: Promise<void>;
    private closing?: Promise<void>;

    constructor(connection: PoolConfig, onError?: (error: unknown) => void) {
        this.onError = onError;
        this.pool = new Pool({
            ...connection, password: connection.password, max: 1, min: 0,
            connectionTimeoutMillis: 2_000, query_timeout: 2_000, allowExitOnIdle: true,
        });
        this.pool.on("error", (error) => this.onError?.(error));
    }

    markDirty(steer?: MailTarget): void {
        if (this.closing) return;
        this.dirty = true;
        if (steer && !this.steerOverflow) {
            this.steers.set(steer.sessionId + ":" + steer.conversationId, [steer.sessionId, steer.conversationId]);
            if (this.steers.size > maxSteerTargets) {
                this.steers.clear();
                this.steerOverflow = true;
            }
        }
        this.schedule();
    }

    private schedule(): void {
        if (!this.dirty || this.timer || this.publishing || this.closing) return;
        this.timer = setTimeout(() => {
            this.timer = undefined;
            this.dirty = false;
            const payload = this.steerOverflow ? STEER_REFRESH_FRAME
                : this.steers.size === 0 ? "" : JSON.stringify([...this.steers.values()]);
            this.steers.clear();
            this.steerOverflow = false;
            this.publishing = this.publish(payload).finally(() => {
                this.publishing = undefined;
                this.schedule();
            });
        }, notificationWindowMs);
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
