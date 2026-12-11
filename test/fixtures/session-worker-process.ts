import { createModels } from "@earendil-works/pi-ai/models";
import { fauxAssistantMessage, fauxProvider } from "@earendil-works/pi-ai/providers/faux";
import { Pool } from "pg";
import { startSessionWorker } from "../../src/session-worker.ts";

const name = process.argv[2];
const hold = name === "holding-worker";
const pool = new Pool({ connectionString: process.env.PMA_TEST_WORKER_DATABASE });
const faux = fauxProvider({ tokensPerSecond: 1_000_000 });
faux.setResponses(Array.from({ length: 20 }, () =>
    hold ? () => new Promise<never>(() => {}) : fauxAssistantMessage("Completed by " + name),
));
const models = createModels();
models.setProvider(faux.provider);
const model = faux.getModel();
const worker = startSessionWorker({
    pool,
    models,
    agent: { model: { provider: model.provider, modelId: model.id } },
    schedulerUrl: process.env.PMA_TEST_WORKER_SCHEDULER!,
    secret: process.env.PMA_TEST_WORKER_SECRET!,
    maxSessions: hold ? 2 : 1,
    leaseMs: 1_500,
    onError: (error) => console.error(error),
});
process.on("message", (message) => {
    if (message === "status") process.send?.({ active: worker.activeSessions, claims: worker.stats.claims });
    if (message === "stop") void worker.stop(1_000).then(async () => {
        await pool.end();
        process.disconnect();
    });
});
