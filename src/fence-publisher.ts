import { startTurnTimers } from "./turn-timers.ts";
import { setTimeout as delay } from "node:timers/promises";
import type { Pool } from "pg";
import type { KafkaWriter } from "./kafka-writer.ts";
import type { SessionRecord } from "./session-log.ts";
import { MAX_SESSION_CLAIM_BATCH, pendingKafkaFences } from "./session-leases.ts";

export function startFencePublisher(options: {
    pool: Pool;
    kafka: Pick<KafkaWriter, "topic" | "publish">;
    refreshMs?: number;
    ackTimeoutMs?: number;
    onError?: (error: unknown) => void;
    onTimeout?: () => void;
}) {
    const abort = new AbortController();
    const pending = new Map<string, Promise<void>>();
    let slotAvailable: (() => void) | undefined;

    function publish(record: SessionRecord) {
        const key = record.sessionId;
        if (pending.has(key)) return;
        const timer = new AbortController();
        const deadline = delay(options.ackTimeoutMs ?? 30_000, undefined, { signal: timer.signal }).then(() => {
            if (!abort.signal.aborted) {
                abort.abort();
                options.onError?.(new Error("Kafka fence acknowledgement timed out"));
                options.onTimeout?.();
            }
        });
        const sent = Promise.resolve().then(() => options.kafka.publish(record));
        pending.set(key, Promise.race([sent, deadline]).then(() => {}, (error) => {
            if (!abort.signal.aborted) options.onError?.(error);
        }).finally(() => {
            timer.abort();
            pending.delete(key);
            slotAvailable?.();
        }));
    }

    async function run() {
        while (!abort.signal.aborted) {
            try {
                let after: string | undefined;
                let expiring = true;
                do {
                    if (expiring) {
                        const { rows } = await options.pool.query("SELECT pma_platform.expire_turn_leases($1) AS count",
                            [MAX_SESSION_CLAIM_BATCH]);
                        expiring = rows[0].count === MAX_SESSION_CLAIM_BATCH;
                    }
                    const records = await pendingKafkaFences(options.pool, MAX_SESSION_CLAIM_BATCH, options.kafka.topic, after);
                    for (const record of records) {
                        if (abort.signal.aborted) return;
                        if (pending.size >= MAX_SESSION_CLAIM_BATCH) {
                            await new Promise<void>((resolve) => { slotAvailable = resolve; });
                            slotAvailable = undefined;
                            if (abort.signal.aborted) return;
                        }
                        publish(record);
                    }
                    if (records.length < MAX_SESSION_CLAIM_BATCH) break;
                    after = records.at(-1)!.sessionId;
                } while (!abort.signal.aborted);
            } catch (error) {
                if (!abort.signal.aborted) options.onError?.(error);
            }
            await delay(options.refreshMs ?? 1000, undefined, { signal: abort.signal }).catch(() => {});
        }
    }

    const stopTimers = startTurnTimers(options.pool, options.refreshMs ?? 1000, options.onError);
    const publishing = run();
    return {
        async close() {
            abort.abort();
            slotAvailable?.();
            await stopTimers();
            await publishing;
            await Promise.all(pending.values());
        },
    };
}
