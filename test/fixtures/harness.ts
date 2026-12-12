import { randomUUID } from "node:crypto";
import { BACKGROUND_CONTEXT as context } from "@earendil-works/chord/context";
import { createModels } from "@earendil-works/pi-ai/models";
import { fauxProvider } from "@earendil-works/pi-ai/providers/faux";
import {
    createRegistry,
    defineExtension,
    defineTool,
    Harness,
    type Extension,
    type HookRegistration,
    type Storage,
} from "@earendil-works/pi-durable";
import { openNodeSqliteStorage } from "@earendil-works/pi-durable/storage/sqlite/node";
import { Pool } from "pg";
import { Type } from "typebox";
import { createSubagentExtension, PostgresStorage, type PlatformSend } from "../../src/index.ts";

export { context };
export type Target = { kind: "sqlite"; path: string } | { kind: "postgres"; sessionId: string };

export async function openTarget(target: Target, pool?: Pool): Promise<Storage> {
    if (target.kind === "sqlite") return openNodeSqliteStorage(target.path);
    if (!pool) throw new Error("PostgreSQL test requires a pool");
    return PostgresStorage.open(pool, target.sessionId);
}

export async function openHarness(storage: Storage, options: {
    slow?: boolean;
    replay?: "safe" | "unsafe";
    subagents?: boolean;
    post?: PlatformSend;
    hooks?: readonly HookRegistration[];
    extensions?: readonly Extension[];
    execute?: (operationId: string, text: string) => Promise<string>;
} = {}) {
    const faux = fauxProvider({
        api: "pma-test-model",
        provider: "pma-test",
        tokensPerSecond: options.slow ? 12 : 1_000_000,
        tokenSize: { min: 4, max: 4 },
    });
    const models = createModels();
    models.setProvider(faux.provider);
    const registry = createRegistry();
    registry.install(defineExtension({
        name: "prototype-fixture",
        hooks: options.hooks ?? [],
        tools: [defineTool({
            name: "echo",
            description: "Return a test value",
            parameters: Type.Object({ text: Type.String() }),
            replay: options.replay ?? "safe",
            execute: async ({ text }, api, toolContext) => {
                const operationId = await api.memo("operation-id", randomUUID(), toolContext);
                const result = options.execute ? await options.execute(operationId, text) : text;
                return { output: [{ type: "text", text: result }] };
            },
        })],
    }));
    let harness: Harness;
    if (options.subagents) registry.install(createSubagentExtension(storage, options.post ?? (async draft => {
        const recipient = await harness.conversation(draft.target, context);
        if (!recipient) throw new Error("Missing fixture recipient");
        return String((await recipient.submit({
            type: "input", content: draft.content, requestId: draft.requestKey, whenBusy: draft.mode,
        }, context)).id);
    })));
    for (const extension of options.extensions ?? []) registry.install(extension);
    harness = await Harness.open(storage, {
        models,
        registry,
        settings: { steeringMode: "all", followUpMode: "one-at-a-time", progress: { persistWithinMs: 0 }, compaction: { enabled: false, keepRecentTokens: 40 } },
    }, context);
    const model = faux.getModel();
    const root = await harness.root(context, { agent: { model: { provider: model.provider, modelId: model.id } } });
    return { harness, root, faux };
}
