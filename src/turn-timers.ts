import type { Pool } from "pg";
import { MAX_SESSION_CLAIM_BATCH } from "./session-leases.ts";
import { fireSchedules } from "./schedules.ts";

export function startTurnTimers(pool: Pool, periodMs: number, onError?: (error: unknown) => void) {
    let stopped = false;
    function start(batch: () => Promise<number>) {
        let running: Promise<void> | undefined;
        async function sweep() {
            while (!stopped) {
                if ((await batch()) < MAX_SESSION_CLAIM_BATCH) return;
            }
        }
        function check() {
            running ??= sweep()
                .catch((error) => onError?.(error))
                .finally(() => {
                    running = undefined;
                });
        }
        const timer = setInterval(check, periodMs);
        check();
        return () => {
            clearInterval(timer);
            return running;
        };
    }
    const wake = start(async () => {
        const { rows } = await pool.query("SELECT pma_platform.wake_due_turns($1) AS count", [
            MAX_SESSION_CLAIM_BATCH,
        ]);
        return rows[0].count;
    });
    const plans = start(() => fireSchedules(pool, MAX_SESSION_CLAIM_BATCH));
    return async () => {
        stopped = true;
        await Promise.all([wake(), plans()]);
    };
}
