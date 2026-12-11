import { readFile } from "node:fs/promises";
import { createModels } from "@earendil-works/pi-ai/models";
import { openaiProvider } from "@earendil-works/pi-ai/providers/openai";
import { Pool } from "pg";
import { migratePostgres } from "./postgres.ts";
import { startSessionWorker } from "./session-worker.ts";
import { startWakeScheduler } from "./wake-scheduler.ts";

function required(name: string): string {
    const value = process.env[name];
    if (!value?.trim()) throw new Error("Required environment variable: " + name);
    return value;
}

function positiveInteger(name: string, fallback: number): number {
    const value = Number(process.env[name] ?? fallback);
    if (!Number.isSafeInteger(value) || value < 1) throw new Error("Invalid setting: " + name);
    return value;
}

function onShutdown(stop: () => Promise<void>): void {
    let stopping = false;
    const shutdown = () => {
        if (stopping) return;
        stopping = true;
        void stop().catch((error) => {
            console.error(error);
            process.exitCode = 1;
        });
    };
    process.once("SIGINT", shutdown);
    process.once("SIGTERM", shutdown);
}

const mode = process.argv[2] ?? "worker";
const databaseUrl = required("PMA_DATABASE_URL");
const secret = (await readFile(required("PMA_WORKER_SECRET_FILE"), "utf8")).trim();
const pool = new Pool({ connectionString: databaseUrl });

if (mode === "scheduler") {
    await migratePostgres(pool);
    await pool.end();
    const scheduler = await startWakeScheduler({
        databaseUrl,
        secret,
        host: process.env.PMA_SCHEDULER_HOST ?? "127.0.0.1",
        port: positiveInteger("PMA_SCHEDULER_PORT", 8318),
        onError: (error) => console.error(error),
    });
    console.log("Worker wake scheduler listening on port " + scheduler.port);
    onShutdown(() => scheduler.close());
} else if (mode === "worker") {
    const baseUrl = required("PMA_PROXY_BASE_URL");
    const apiKey = (await readFile(required("PMA_PROXY_API_KEY_FILE"), "utf8")).trim();
    const modelId = required("PMA_MODEL_ID");
    const upstream = openaiProvider();
    const selected = upstream.getModels().find((model) => model.id === modelId);
    if (!selected) throw new Error("The Worker model is absent from the pinned Pi catalog");
    const catalog = upstream.getModels().map((model) => ({ ...model, baseUrl }));
    const models = createModels();
    models.setProvider({
        ...upstream,
        baseUrl,
        getModels: () => catalog,
        getAllModels: () => catalog,
        auth: { apiKey: {
            name: "Local proxy key",
            async resolve() { return { auth: { apiKey }, source: "proxy key file" }; },
        } },
    });
    const worker = startSessionWorker({
        pool,
        models,
        agent: { model: { provider: selected.provider, modelId } },
        schedulerUrl: required("PMA_SCHEDULER_URL"),
        secret,
        maxSessions: positiveInteger("PMA_WORKER_HARNESSES", 4),
        claimBatchSize: positiveInteger("PMA_WORKER_CLAIM_BATCH", 8),
        leaseMs: positiveInteger("PMA_LEASE_SECONDS", 30) * 1_000,
        onError: (error) => console.error(error),
    });
    onShutdown(async () => {
        const stopped = await worker.stop(positiveInteger("PMA_DRAIN_SECONDS", 30) * 1_000);
        if (!stopped) process.exit(1);
        await pool.end();
    });
} else {
    throw new Error("Expected worker or scheduler");
}
