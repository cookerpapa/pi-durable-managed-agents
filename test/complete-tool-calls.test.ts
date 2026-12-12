import { BACKGROUND_CONTEXT as context } from "@earendil-works/chord/context";
import { createAssistantMessageEventStream, type AssistantMessage } from "@earendil-works/pi-ai";
import { createModels, type Models } from "@earendil-works/pi-ai/models";
import { fauxAssistantMessage, fauxProvider, fauxToolCall } from "@earendil-works/pi-ai/providers/faux";
import { createRegistry, defineExtension, defineTool, Harness, type StorageWrite } from "@earendil-works/pi-durable";
import { openNodeSqliteStorage } from "@earendil-works/pi-durable/storage/sqlite/node";
import { Type } from "typebox";
import { expect, it, vi } from "vitest";
import { withCompleteToolCalls } from "../src/complete-tool-calls.ts";

const draft = fauxToolCall("echo", { text: "unfinished-arguments" }, { id: "call-1" });
const complete = fauxToolCall("echo", { text: "complete arguments" }, { id: "call-1" });
const before = { type: "text" as const, text: "Before the call." };
const after = { type: "text" as const, text: "After the call." };

async function openControlledHarness() {
    const storage = await openNodeSqliteStorage(":memory:");
    const writes: StorageWrite[] = [];
    const commit = storage.commit.bind(storage);
    storage.commit = async (batches, receive, context) => {
        return commit(batches, (index, seq) => {
            writes.push(...structuredClone(batches[index]));
            receive(index, seq);
        }, context);
    };

    const base = createModels();
    const faux = fauxProvider({ tokensPerSecond: 1_000_000 });
    faux.setResponses([fauxAssistantMessage("Done.")]);
    base.setProvider(faux.provider);
    const source = createAssistantMessageEventStream();
    let notifyStarted!: () => void;
    const started = new Promise<void>((resolve) => { notifyStarted = resolve; });
    const partial = fauxAssistantMessage([before, draft, after], { stopReason: "pending" });
    let first = true;

    function finish(stopReason: Exclude<AssistantMessage["stopReason"], "pending">, tool = draft) {
        const message = fauxAssistantMessage([before, tool, after], { stopReason });
        source.push(stopReason === "error" || stopReason === "aborted"
            ? { type: "error", reason: stopReason, error: message }
            : { type: "done", reason: stopReason, message });
        source.end(message);
    }

    const models = new Proxy(base, {
        get(target, key) {
            const value = Reflect.get(target, key, target);
            if (key === "streamSimple") {
                return (...args: Parameters<Models["streamSimple"]>) => {
                    if (!first) return target.streamSimple(...args);
                    first = false;
                    args[2]?.signal?.addEventListener("abort", () => finish("aborted"), { once: true });
                    notifyStarted();
                    return source;
                };
            }
            return typeof value === "function" ? value.bind(target) : value;
        },
    });
    const execute = vi.fn(async ({ text }: { text: string }) => ({ output: [{ type: "text" as const, text }] }));
    const registry = createRegistry();
    registry.install(defineExtension({
        name: "tool-stream-test",
        tools: [defineTool({ name: "echo", description: "Echo text", parameters: Type.Object({ text: Type.String() }), execute })],
    }));
    const harness = await Harness.open(storage, { registry, models: withCompleteToolCalls(models), settings: {
        retry: { enabled: false }, progress: { persistWithinMs: 0 },
    } }, context);
    const model = faux.getModel();
    const root = await harness.root(context, { agent: { model: { provider: model.provider, modelId: model.id } } });

    async function emitDraft() {
        await root.submit({ type: "input", content: "Check this." }, context);
        await started;
        source.push({ type: "toolcall_start", contentIndex: 1, partial });
        source.push({ type: "toolcall_delta", contentIndex: 1, delta: "unfinished", partial });
        source.push({ type: "toolcall_end", contentIndex: 1, toolCall: draft, partial });
        source.push({ type: "text_end", contentIndex: 2, content: after.text, partial });
        await vi.waitFor(() => expect(JSON.stringify(writes)).toContain(after.text));
    }
    return { root, harness, writes, execute, emitDraft, finish };
}

it("streams text and keeps tool arguments out of native writes until a successful terminal response", async () => {
    const { root, harness, writes, execute, emitDraft, finish } = await openControlledHarness();
    try {
        await emitDraft();
        expect(JSON.stringify(writes)).toContain(before.text);
        expect(JSON.stringify(writes)).not.toContain('"type":"toolCall"');
        expect(JSON.stringify(writes)).not.toContain(draft.arguments.text);
        expect(execute).not.toHaveBeenCalled();

        finish("toolUse", complete);
        await root.waitForIdle(context);
        expect(execute).toHaveBeenCalledExactlyOnceWith(complete.arguments, expect.anything(), expect.anything());
        const assistantEntries = writes.flatMap((write) =>
            write.type === "entry" && write.value.kind === "pi.assistant" ? write.value.model ?? [] : []);
        expect(assistantEntries).toEqual(expect.arrayContaining([
            expect.objectContaining({ content: [before, complete, after] }),
        ]));
        expect(JSON.stringify(writes)).not.toContain(draft.arguments.text);
    } finally {
        await harness.close(context);
    }
});

it.each(["length", "error", "aborted"] as const)("keeps tool arguments out of native writes when the response ends with %s", async (reason) => {
    const { root, harness, writes, execute, emitDraft, finish } = await openControlledHarness();
    try {
        await emitDraft();
        if (reason === "aborted") await root.abort(context);
        else finish(reason);
        await root.waitForIdle(context);
        expect(execute).not.toHaveBeenCalled();
        expect(JSON.stringify(writes)).not.toContain('"type":"toolCall"');
        expect(JSON.stringify(writes)).not.toContain(draft.arguments.text);
    } finally {
        await harness.close(context);
    }
});
