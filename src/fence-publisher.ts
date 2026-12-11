import { setTimeout as delay } from "node:timers/promises";
import { Client, type Pool } from "pg";
import type { KafkaWriter } from "./kafka-writer.ts";
import { MAX_SESSION_CLAIM_BATCH, prepareKafkaFences } from "./session-leases.ts";
import { SESSION_WAKE_CHANNEL } from "./session-wake-notifier.ts";

export function startFencePublisher(options: {
    pool: Pool;
    databaseUrl: string;
    kafka: Pick<KafkaWriter, "publish">;
    refreshMs?: number;
    onError?: (error: unknown) => void;
}) {
    const abort = new AbortController();
    let publishing: Promise<void> | undefined;
    let requested = false;
    let refreshRequested = false;

    function request(refresh: boolean) {
        if (abort.signal.aborted) return;
        requested = true;
        refreshRequested ||= refresh;
        if (publishing) return;
        publishing = (async () => {
            while (requested && !abort.signal.aborted) {
                const refresh = refreshRequested;
                requested = refreshRequested = false;
                if (refresh) {
                    await options.pool.query("SELECT pma_platform.expire_turn_leases($1)", [MAX_SESSION_CLAIM_BATCH]);
                }
                const records = await prepareKafkaFences(options.pool, MAX_SESSION_CLAIM_BATCH, refresh);
                const results = await Promise.allSettled(records.map((record) => options.kafka.publish(record)));
                for (const result of results) if (result.status === "rejected") throw result.reason;
            }
        })().catch((error) => { if (!abort.signal.aborted) options.onError?.(error); })
            .finally(() => {
                publishing = undefined;
                if (requested) request(false);
            });
    }

    async function listen() {
        while (!abort.signal.aborted) {
            const client = new Client({ connectionString: options.databaseUrl, connectionTimeoutMillis: 2_000 });
            const disconnected = new Promise<void>((resolve) => {
                client.once("end", resolve);
                client.on("error", (error) => {
                    if (!abort.signal.aborted) options.onError?.(error);
                    resolve();
                });
            });
            const close = () => { void client.end().catch(() => {}); };
            abort.signal.addEventListener("abort", close, { once: true });
            client.on("notification", () => request(false));
            try {
                await client.connect();
                await client.query("LISTEN " + SESSION_WAKE_CHANNEL);
                request(true);
                if (!abort.signal.aborted) await disconnected;
            } catch (error) {
                if (!abort.signal.aborted) options.onError?.(error);
            } finally {
                abort.signal.removeEventListener("abort", close);
                await client.end().catch(() => {});
            }
            await delay(500, undefined, { signal: abort.signal }).catch(() => {});
        }
    }

    const listener = listen();
    const timer = setInterval(() => request(true), options.refreshMs ?? 1000);
    return {
        async close() {
            clearInterval(timer);
            abort.abort();
            await Promise.all([listener, publishing]);
        },
    };
}
