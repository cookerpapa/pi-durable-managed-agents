import { randomBytes, randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import assert from "node:assert/strict";
import { BACKGROUND_CONTEXT as context } from "@earendil-works/chord/context";
import { createModels, hasApi } from "@earendil-works/pi-ai/models";
import { openaiProvider } from "@earendil-works/pi-ai/providers/openai";
import { createRegistry, Harness } from "@earendil-works/pi-durable";
import { Pool } from "pg";
import { createPlatformMailDelivery, createSubagentExtension, listAgents, migratePostgres, PlatformMailbox, PostgresStorage } from "../src/index.ts";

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
    auth: { apiKey: {
        name: "Local proxy key",
        async resolve() {
            return { auth: { apiKey }, source: "proxy key file" };
        },
    } },
});

const pool = new Pool({ connectionString: required("PMA_TEST_DATABASE_URL") });
try {
    await migratePostgres(pool);
    for (const mode of ["branch", "fresh"] as const) {
        requests = 0;
        const sessionId = randomUUID();
        const storage = await PostgresStorage.open(pool, sessionId);
        const registry = createRegistry();
        const mailbox = new PlatformMailbox(pool);
        let harness: Harness;
        const delivery = createPlatformMailDelivery(mailbox, sessionId, () => harness);
        registry.install(delivery.extension);
        registry.install(createSubagentExtension(storage, async draft => (await mailbox.accept({
            sessionId, conversationId: draft.target,
        }, {
            source: "agent", senderId: String(draft.sender), mode: draft.mode,
            requestKey: draft.requestKey, content: draft.content,
        })).id));
        harness = await Harness.open(storage, {
            models,
            registry,
            settings: { compaction: { enabled: false }, retry: { enabled: false } },
        }, context);
        try {
            const root = await harness.root(context, {
                agent: { model: { provider: model.provider, modelId }, thinkingLevel: "low" },
            });
            const marker = "MARKER_" + randomBytes(8).toString("hex");
            const childTask = "Find the line beginning PARENT_CODE in the conversation history. If present return its value. Otherwise return ABSENT. Answer in plain text without calling tools.";
            const input = await root.submit({
                type: "input",
                content: [
                    "PARENT_CODE = " + marker,
                    "If this is your current assignment, first call subagent with context " + mode + ".",
                    "Use this exact task string, without adding any other information: " + childTask,
                    "Once the tool returns, give a short final answer.",
                ].join("\n"),
            }, context);
            const settled = await input.wait(context);
            assert.equal(settled.status, "done",
                "The parent must acknowledge delegation" + (settled.reason ? " (" + settled.reason + ")" : ""));
            const children = await listAgents(storage, context);
            assert.equal(children.length, 1, "Exactly one delegate should be created");
            const child = await storage.conversation(children[0].conversationId, context);
            assert.ok(child);
            harness.observeCommits({ advance: delivery.observe, end() {} });
            await delivery.deliverIdle(child.id, context);
            await harness.waitForIdle(context);
            assert.equal(child.parent?.conversationId, mode === "branch" ? root.id : undefined);
            const submissions = (await storage.scanSubmissions({ conversationId: child.id }, 3, undefined, context)).items;
            const adopted = submissions[0];
            assert.equal(submissions.length, 1);
            assert.equal(adopted.status, "done");
            if (adopted.type !== "input" || adopted.status !== "done") throw new Error("The child did not finish");
            const childInput = await storage.entry(child.id, adopted.entry, context);
            assert.ok(!JSON.stringify(childInput).includes(marker), "The tool arguments leaked the parent's marker");
            const answer = JSON.stringify(await storage.entry(child.id, adopted.answer, context));
            assert.ok(answer.includes(mode === "branch" ? marker : "ABSENT"), "The child returned the wrong context result");
            assert.equal(answer.includes(marker), mode === "branch", "Fresh history exposed the parent's marker");
            const history = await root.entries({}, 50, undefined, context);
            const toolResult = history.items.find((entry) => entry.kind === "pi.tool-result");
            assert.ok(JSON.stringify(toolResult).includes("Assignment delivered"));
            assert.ok(!JSON.stringify(toolResult).includes(mode === "branch" ? marker : "ABSENT"));
            console.log(mode + " passed through CLIProxyAPI with model " + modelId);
        } finally {
            await harness.close(context);
        }
    }
} finally {
    await pool.end();
}
