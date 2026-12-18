import { mkdir, readFile } from "node:fs/promises";
import { join } from "node:path";
import { createServer } from "node:http";
import { createModels } from "@earendil-works/pi-ai/models";
import { openaiProvider } from "@earendil-works/pi-ai/providers/openai";
import { Pool } from "pg";
import type { KafkaWriter } from "./kafka-writer.ts";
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
const sandboxSecret = async () => (await readFile(required("PMA_SANDBOX_SECRET_FILE"), "utf8")).trim();
const fileSecret = async () => {
    if (!process.env.PMA_FILES_SECRET_FILE) return;
    const secret = (await readFile(required("PMA_FILES_SECRET_FILE"), "utf8")).trim();
    if (secret.length < 32) throw new Error("Use a private file service secret of at least 32 characters");
    return secret;
};
const workerSecret = async () => (await readFile(required("PMA_WORKER_SECRET_FILE"), "utf8")).trim();
const liveSecret = async () => {
    if (!process.env.PMA_LIVE_SECRET_FILE) return;
    const secret = (await readFile(required("PMA_LIVE_SECRET_FILE"), "utf8")).trim();
    if (secret.length < 32) throw new Error("Use a private live stream secret of at least 32 characters");
    return secret;
};
const pool = new Pool({
    connectionString: databaseUrl, connectionTimeoutMillis: 3000,
    idleTimeoutMillis: mode === "projector" ? 0 : 10_000,
    ...(mode === "worker" ? { statement_timeout: 10_000 } : {}),
    ...(mode === "fences" ? { statement_timeout: 10_000, query_timeout: 12_000 } : {}),
});
pool.on("error", (error) => console.error(error.message));

if (process.env.PMA_LIVENESS_PORT) {
    createServer((_request, response) => response.writeHead(204).end())
        .listen(positiveInteger("PMA_LIVENESS_PORT", 8319), "127.0.0.1").unref();
}

if (mode === "accounts" || mode === "create-user" || mode === "create-organization") {
    await migratePostgres(pool);
    const login=async()=>({
        pool,
        origin:required("PMA_PUBLIC_ORIGIN"),
        secret:(await readFile(required("PMA_AUTH_SECRET_FILE"),"utf8")).trim(),
    });
    if(mode==="accounts") {
        const { createAccountServer }=await import("./account-api.ts");
        const { openaiDefaults } = await import("./agent-settings.ts");
        const secret = await liveSecret();
        const files = await fileSecret();
        const api=createAccountServer({
            mcpEnabled: process.env.PMA_MCP_ENABLED==="true",
            files: files ? { url: required("PMA_FILES_URL"), secret: files } : undefined,
            ...await login(),allowRegistration:process.env.PMA_ALLOW_REGISTRATION==="true",
            live: secret ? {secret, schedulerUrl:required("PMA_SCHEDULER_URL")} : undefined,
            defaults:openaiDefaults(required("PMA_MODEL_ID"), process.env.PMA_MODEL_IDS),
        });
        api.server.listen(positiveInteger("PMA_API_PORT",8320),process.env.PMA_API_HOST??"127.0.0.1");
        onShutdown(async()=>{await api.close();await pool.end();});
    } else {
        try {
            let input="";
            process.stdin.setEncoding("utf8");
            for await (const chunk of process.stdin) {
                input+=chunk;
                if(input.length>4096)throw new Error("Invalid input");
            }
            const body=JSON.parse(input);
            if(mode==="create-user"){
                const { provisionUser }=await import("./authentication.ts");
                console.log(JSON.stringify(await provisionUser(await login(),body)));
            }else{
                const { createOrganization }=await import("./tenant-control.ts");
                console.log(JSON.stringify(await createOrganization(pool,body.ownerId,body.name)));
            }
        }catch{
            console.error("Provisioning failed. Check input, configuration and existing accounts.");
            process.exitCode=1;
        }finally{await pool.end();}
    }
} else if (mode === "sandbox" || mode === "init-storage") {
    const { WorkspaceStorage } = await import("./workspace-storage.ts");
    const kind=required("PMA_STORAGE_TYPE");
    if (kind!=="cephfs" && kind!=="directory") throw Error("Unknown storage type");
    const storage=new WorkspaceStorage({
        root:required("PMA_STORAGE_ROOT"), poolId:required("PMA_STORAGE_POOL_ID"),
        ceph:kind==="cephfs"?{filesystem:required("PMA_CEPH_FS"),group:required("PMA_CEPH_GROUP")}:undefined,
    });
    if(mode==="init-storage") {
        await storage.initialize();
        await pool.end();
    } else {
        await migratePostgres(pool);
        const { startSandboxService }=await import("./sandbox-service.ts");
        const backend=required("PMA_SANDBOX_BACKEND");
        const runtime=required("PMA_SANDBOX_RUNTIME");
        if(runtime!=="boxlite" && runtime!=="cube")throw Error("Unknown sandbox runtime");
        if(runtime==="cube" && kind!=="cephfs")throw Error("Cube requires a shared CephFS mount");
        const denyCidrs = process.env.PMA_SANDBOX_DENY_CIDRS?.split(",").map((s) => s.trim());
        const provider =
            runtime === "boxlite"
                ? await (
                      await import("./boxlite.ts")
                  ).boxliteProvider({
                      denyCidrs,
                      home: required("PMA_BOXLITE_HOME"),
                      image: required("PMA_BOXLITE_IMAGE"),
                      cpus: positiveInteger("PMA_BOXLITE_CPUS", 2),
                      memoryMib: positiveInteger("PMA_BOXLITE_MEMORY_MIB", 1024),
                  })
                : await (
                      await import("./cube.ts")
                  ).cubeProvider({
                      denyCidrs,
                      api: required("PMA_CUBE_API"),
                      envd: required("PMA_CUBE_ENVD_URL"),
                      template: required("PMA_CUBE_TEMPLATE"),
                      user: required("PMA_CUBE_USER"),
                      apiKey: (await readFile(required("PMA_CUBE_KEY_FILE"), "utf8")).trim(),
                      receipts: required("PMA_CUBE_RECEIPTS"),
                  });
        const files = await fileSecret();
        const fileLocks =
            process.env.PMA_FILES_LOCK_DIR ||
            join(required(runtime === "cube" ? "PMA_CUBE_RECEIPTS" : "PMA_BOXLITE_HOME"), ".pma-file-locks");
        await mkdir(fileLocks, { mode: 0o700, recursive: true });
        const { mcpRemote, publicMcpFetch } = await import("./mcp-remote.ts");
        const service = await startSandboxService({
            mcp: process.env.PMA_MCP_KEY_FILE ? {
                key: await readFile(required("PMA_MCP_KEY_FILE")),
                remote: mcpRemote(publicMcpFetch(denyCidrs)),
            } : undefined,
            fileSecret: files,
            fileLocks,
            pool,
            storage,
            provider,
            backend,
            secret: await sandboxSecret(),
            host: process.env.PMA_SANDBOX_HOST ?? "127.0.0.1",
            port: positiveInteger("PMA_SANDBOX_PORT", 8321),
            peers: process.env.PMA_SANDBOX_PEERS ? JSON.parse(process.env.PMA_SANDBOX_PEERS) : undefined,
            onError: (message) => console.error(message),
        });
        console.log("Sandbox execution service listening on port "+service.port);
        onShutdown(async()=>{await service.close();await pool.end();});
    }
} else if (mode === "history-gc") {
    const { historyGcPlan, collectHistory } = await import("./history-gc.ts");
    try {
        const plan = await historyGcPlan(pool);
        const apply = process.argv[3] === "--apply";
        let removed = 0, receipts = 0;
        if (apply) {
            const batches = positiveInteger("PMA_GC_BATCHES", 100);
            for (let i = 0; i < batches; ++i) {
                const batch = await collectHistory(pool);
                removed += batch.removed;
                receipts += batch.receipts;
                if (!batch.processed && !batch.receipts) break;
            }
        }
        console.log(JSON.stringify({ plan, apply, removed, receipts }));
    } finally {
        await pool.end();
    }
} else if (mode === "retention") {
    const { KafkaJS } = await import("@confluentinc/kafka-javascript");
    const { retainSessionLog } = await import("./kafka-retention.ts");
    const topic = required("PMA_KAFKA_TOPIC");
    const brokers = required("PMA_KAFKA_BROKERS").split(",").map(b => b.trim());
    const admin = new KafkaJS.Kafka({ kafkaJS: { brokers } }).admin();
    const apply = process.argv[3] === "--apply";
    await admin.connect();
    try {
        console.log(JSON.stringify({ topic, apply, partitions: await retainSessionLog(pool, admin, topic, apply) }));
    } finally {
        await Promise.all([admin.disconnect(), pool.end()]);
    }
} else if (mode === "projector") {
    await migratePostgres(pool);
    const controller = new AbortController();
    const { runKafkaProjector } = await import("./kafka-projector.ts");
    const running = runKafkaProjector({
        pool,
        brokers: required("PMA_KAFKA_BROKERS"),
        topic: required("PMA_KAFKA_TOPIC"),
        signal: controller.signal,
        onLockRetry: (partition, attempt) => console.warn("Projection lock timeout, retrying partition", partition, attempt),
        onError: (error) => console.error(error instanceof Error ? error.message : "Kafka projection failed"),
    });
    onShutdown(async () => {
        controller.abort();
        await running;
        await pool.end();
    });
    await running;
} else if (mode === "scheduler") {
    await migratePostgres(pool);
    await pool.end();
    const scheduler = await startWakeScheduler({
        databaseUrl,
        liveSecret: await liveSecret(),
        kafkaTopic: process.env.PMA_KAFKA_TOPIC,
        secret: await workerSecret(),
        host: process.env.PMA_SCHEDULER_HOST ?? "127.0.0.1",
        port: positiveInteger("PMA_SCHEDULER_PORT", 8318),
        onError: (error) => console.error(error),
    });
    console.log("Worker wake scheduler listening on port " + scheduler.port);
    onShutdown(() => scheduler.close());
} else if (mode === "fences") {
    await migratePostgres(pool);
    const { startFencePublisher } = await import("./fence-publisher.ts");
    const { connectKafkaWriter } = await import("./kafka-writer.ts");
    const kafka = await connectKafkaWriter(required("PMA_KAFKA_BROKERS"), required("PMA_KAFKA_TOPIC"), (error) => {
        console.error(error.message);
        process.exitCode = 1;
        process.kill(process.pid, "SIGTERM");
    });
    const publisher = startFencePublisher({
        pool, kafka, onError: (error) => console.error(error),
        onTimeout: () => process.exit(1),
    });
    onShutdown(async () => {
        const deadline = setTimeout(() => process.exit(1), 32_000);
        await publisher.close();
        await kafka.disconnect();
        await pool.end();
        clearTimeout(deadline);
    });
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
    let kafka: KafkaWriter | undefined;
    if (process.env.PMA_KAFKA_BROKERS || process.env.PMA_KAFKA_TOPIC) {
        const { connectKafkaWriter } = await import("./kafka-writer.ts");
        kafka = await connectKafkaWriter(required("PMA_KAFKA_BROKERS"), required("PMA_KAFKA_TOPIC"), (error) => {
            console.error(error.message);
            process.exitCode = 1;
            process.kill(process.pid, "SIGTERM");
        });
    }
    const memoryLimit = process.env.PMA_WORKER_MEMORY_MIB
        ? positiveInteger("PMA_WORKER_MEMORY_MIB", 1) * 1024 * 1024 : undefined;
    const endpoint = process.env.PMA_SANDBOX_URL;
    const token = endpoint ? await sandboxSecret() : undefined;
    const sandbox =
        endpoint && token ? (await import("./sandbox-service.ts")).sandboxClient(endpoint, token) : undefined;
    const skills =
        endpoint && token && sandbox
            ? {
                  submit: sandbox.submit,
                  catalog: (await import("./catalog-client.ts")).skillCatalog(endpoint, token),
              }
            : undefined;
    const { sandboxTools }=await import("./sandbox-tools.ts");
    const secret = await liveSecret();
    const worker = startSessionWorker({
        live: secret ? {secret,host:process.env.PMA_LIVE_HOST,port:positiveInteger("PMA_LIVE_PORT",8322)} : undefined,
        skills,
        mcp: process.env.PMA_MCP_ENABLED==="true" && endpoint && token && sandbox
            ? { submit: sandbox.submit, catalog: (await import("./catalog-client.ts")).mcpCatalog(endpoint, token) } : undefined,
        sessionExtensions:sandbox ? jobs=>[sandboxTools(jobs,sandbox)] : undefined,
        pool,
        models,
        usageProxy: process.env.PMA_CPA_USAGE === "true" ? baseUrl : undefined,
        kafka,
        agent: { model: { provider: selected.provider, modelId } },
        schedulerUrl: required("PMA_SCHEDULER_URL"),
        secret: await workerSecret(),
        memoryBudgetBytes: memoryLimit,
        initialCapacity: process.env.PMA_WORKER_INITIAL_HARNESSES ? positiveInteger("PMA_WORKER_INITIAL_HARNESSES", 1) : undefined,
        waitResidencyMs: Number(process.env.PMA_WORKER_WAIT_RESIDENCY_MS ?? 0),
        maxSessions: positiveInteger("PMA_WORKER_HARNESSES", 4),
        viewGrowthLimitBytes: positiveInteger("PMA_VIEW_GROWTH_MIB", 32) * 1024 * 1024,
        claimBatchSize: positiveInteger("PMA_WORKER_CLAIM_BATCH", 8),
        leaseMs: positiveInteger("PMA_LEASE_SECONDS", 30) * 1_000,
        cleanupTimeoutMs: positiveInteger("PMA_CLEANUP_SECONDS", 30) * 1_000,
        retireDrainMs: positiveInteger("PMA_RETIRE_DRAIN_SECONDS", 60) * 1_000,
        onError: (error) => console.error(error),
    });
    void worker.retired.then(() => process.exit(1));
    onShutdown(async () => {
        const graceMs = positiveInteger("PMA_DRAIN_SECONDS", 30) * 1_000;
        const deadline = setTimeout(() => process.exit(1), graceMs + 5_000);
        const stopped = await worker.stop(graceMs);
        if (!stopped) process.exit(1);
        await kafka?.disconnect();
        await pool.end();
        clearTimeout(deadline);
    });
} else {
    throw new Error("Expected accounts, sandbox, init-storage, create-user, create-organization, worker, scheduler, fences, projector, retention or history-gc");
}
