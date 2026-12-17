import { drivePlatform } from "./fixtures/platform.ts";
import { randomBytes, randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import assert from "node:assert/strict";
import { BACKGROUND_CONTEXT as context } from "@earendil-works/chord/context";
import { createModels, hasApi } from "@earendil-works/pi-ai/models";
import { openaiProvider } from "@earendil-works/pi-ai/providers/openai";
import { createRegistry, Harness, ROOT_CONVERSATION_ID } from "@earendil-works/pi-durable";
import { Pool } from "pg";
import {
    createPlatformMailDelivery,
    agentControl,
    createSubagentExtension,
    listAgents,
    migratePostgres,
    PlatformMailbox,
    PlatformTurns,
    PostgresStorage,
    openAgentHarness,
    SessionLeases,
} from "../src/index.ts";

function required(name: string): string {
    const value = process.env[name];
    if (!value) throw new Error("Required environment variable: " + name);
    return value;
}

const baseUrl = required("PMA_PROXY_BASE_URL");
const apiKey = (await readFile(required("PMA_PROXY_API_KEY_FILE"), "utf8")).trim();
const modelId = required("PMA_MODEL_ID");
const upstream = openaiProvider();
const catalogModel = upstream.getModels().find((item) => item.id === modelId);
if (!catalogModel) throw new Error("The selected model is absent from the pinned Pi catalog");
const model = { ...catalogModel, baseUrl };
const models = createModels();
let requests = 0;
models.setProvider({
    ...upstream,
    baseUrl,
    getModels: () => [model],
    getAllModels: () => [model],
    streamSimple(selected, input, options) {
        if (++requests > 4) throw new Error("The live smoke test exceeded its request budget");
        if (!hasApi(selected, "openai-responses")) throw new Error("Expected an OpenAI Responses model");
        return upstream.streamSimple(selected, input, options);
    },
    auth: {
        apiKey: {
            name: "Local proxy key",
            async resolve() {
                return { auth: { apiKey }, source: "proxy key file" };
            },
        },
    },
});

const pool = new Pool({ connectionString: required("PMA_TEST_DATABASE_URL") });
try {
    await migratePostgres(pool);
    for (const mode of ["branch", "fresh"] as const) {
        requests = 0;
        const sessionId = randomUUID();
        const mailbox = new PlatformMailbox(pool);
        const target = { sessionId, conversationId: ROOT_CONVERSATION_ID };
        const agent = { model: { provider: model.provider, modelId }, thinkingLevel: "low" as const };
        const leases = new SessionLeases(pool, 300_000);
        await new PlatformTurns(pool).configure(target, agent);
        const marker = "MARKER_" + randomBytes(8).toString("hex");
        const childTask =
            "Find the line beginning PARENT_CODE in the conversation history. If present return its value. Otherwise return ABSENT. Answer in plain text without calling tools.";
        await mailbox.accept(target, {
            source: "user",
            senderId: "test",
            requestKey: "delegate",
            mode: "followUp",
            content: [
                "PARENT_CODE = " + marker,
                "If this is your current assignment, first call subagent with context " + mode + ".",
                "Use this exact task string, without adding any other information: " + childTask,
                "Once the tool returns, give a short final answer.",
            ].join("\n"),
        });
        const [lease] = await leases.claimBatch(1, [], sessionId);
        assert.equal(lease.sessionId, sessionId);
        const storage = await PostgresStorage.open(pool, sessionId, lease);
        const registry = createRegistry();
        const delivery = createPlatformMailDelivery(mailbox, sessionId, () => harness, lease);
        registry.install(delivery.extension);
        registry.install(createSubagentExtension(storage, agentControl(pool, lease)));
        const harness = await Harness.open(
            storage,
            {
                models,
                registry,
                settings: { compaction: { enabled: false }, retry: { enabled: false } },
            },
            context,
        );
        try {
            const root = await harness.root(context, { agent });
            await drivePlatform(harness, context, { pool, sessionId });
            harness.observeCommits({ advance: delivery.observe, end() {} });
            await delivery.start(context, false);
            await harness.waitForIdle(context);
            const children = await listAgents(pool, sessionId);
            assert.equal(children.length, 1, "Exactly one delegate should be created");
            const [child] = children;
            assert.equal(child.forkEntryId !== null, mode === "branch");
            const [childLease] = await leases.claimBatch(1, [], child.sessionId);
            assert.equal(childLease.sessionId, child.sessionId);
            const childStorage = await PostgresStorage.open(pool, child.sessionId, childLease);
            const childRegistry = createRegistry();
            const childMail = createPlatformMailDelivery(mailbox, child.sessionId, () => childHarness, childLease);
            childRegistry.install(childMail.extension);
            childRegistry.install(createSubagentExtension(childStorage, agentControl(pool, childLease)));
            const childHarness = await openAgentHarness(
                childStorage,
                {
                    models,
                    registry: childRegistry,
                    settings: { compaction: { enabled: false }, retry: { enabled: false } },
                },
                context,
            );
            try {
                await drivePlatform(childHarness, context, { pool, sessionId: childLease.sessionId });
                childHarness.observeCommits({ advance: childMail.observe, end() {} });
                await childMail.start(context, false);
                await childHarness.waitForIdle(context);
                const { items } = await childStorage.scanSubmissions(
                    { conversationId: ROOT_CONVERSATION_ID },
                    3,
                    undefined,
                    context,
                );
                assert.equal(items.length, 1);
                const [adopted] = items;
                if (adopted.type !== "input" || adopted.status !== "done") throw new Error("The child did not finish");
                const childInput = await childStorage.entry(adopted.entry, context);
                assert.ok(!JSON.stringify(childInput).includes(marker), "The tool arguments leaked the parent's marker");
                const answer = JSON.stringify(await childStorage.entry(adopted.answer, context));
                assert.ok(
                    answer.includes(mode === "branch" ? marker : "ABSENT"),
                    "The child returned the wrong context result",
                );
                assert.equal(answer.includes(marker), mode === "branch", "Fresh history exposed the parent's marker");
            } finally {
                await childHarness.close(context);
            }
            const history = await root.entries({}, 50, undefined, context);
            const toolResult = history.items.find((entry) => entry.kind === "pi.tool-result");
            const confirmation = toolResult?.model?.[0];
            assert.ok(confirmation?.role === "toolResult" && !confirmation.isError);
            assert.ok(JSON.stringify(confirmation.content).includes(child.sessionId));
            assert.ok(!JSON.stringify(toolResult).includes(mode === "branch" ? marker : "ABSENT"));
            console.log(mode + " passed through CLIProxyAPI with model " + modelId);
        } finally {
            await harness.close(context);
        }
    }
} finally {
    await pool.end();
}
