import { setTimeout as delay } from "node:timers/promises";
import type { Pool } from "pg";
import type { KafkaWriter } from "./kafka-writer.ts";
import { MAX_SESSION_CLAIM_BATCH, pendingKafkaFences } from "./session-leases.ts";

export function startFencePublisher(options: {
    pool: Pool;
    kafka: Pick<KafkaWriter, "publish">;
    refreshMs?: number;
    onError?: (error: unknown) => void;
}) {
    const abort = new AbortController();

    async function run() {
        while (!abort.signal.aborted) {
            try {
                await options.pool.query("SELECT pma_platform.expire_turn_leases($1)", [MAX_SESSION_CLAIM_BATCH]);
                const records = await pendingKafkaFences(options.pool, MAX_SESSION_CLAIM_BATCH);
                const results = await Promise.allSettled(records.map((record) => options.kafka.publish(record)));
                for (const result of results) if (result.status === "rejected") throw result.reason;
            } catch (error) {
                if (!abort.signal.aborted) options.onError?.(error);
            }
            await delay(options.refreshMs ?? 1000, undefined, { signal: abort.signal }).catch(() => {});
        }
    }

    const publishing = run();
    return {
        async close() {
            abort.abort();
            await publishing;
        },
    };
}
