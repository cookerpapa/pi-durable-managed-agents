import { fauxAssistantMessage, fauxToolCall } from "@earendil-works/pi-ai/providers/faux";
import { hook, LiveDoc, ToolTask, type LiveState } from "@earendil-works/pi-durable";
import { Pool } from "pg";
import { echoAgentOperation, context, openHarness, openTarget, type Target } from "./harness.ts";

const target = JSON.parse(process.argv[2]) as Target;
const mode = process.argv[3];
const pool = target.kind === "postgres" ? new Pool({ connectionString: process.env.PMA_TEST_DATABASE_URL }) : undefined;
const store = await openTarget(target, pool);
const { harness, root, faux } = await openHarness(store, {
    slow: mode === "partial",
    replay: mode === "unsafe" ? "unsafe" : "safe",
    subagents: mode === "subagent" || mode === "send_message" ? echoAgentOperation : undefined,
    hooks: mode === "send_message" || mode === "subagent" ? [hook(ToolTask, {
        async afterTool(call, result) {
            if (call.name !== mode || result.isError) return;
            process.send?.({ details: result.details });
            return new Promise<never>(() => {});
        },
    })] : [],
    async execute(operationId) {
        process.send?.({ operationId });
        return new Promise<never>(() => {});
    },
});

if (mode === "send_message" || mode === "subagent") {
    const args: Record<string, string> = mode === "send_message"
        ? { target: "other", mode: "steer", message: "MESSAGE_SURVIVES_CRASH" }
        : { task: "Resume this child task", context: "branch" };
    faux.setResponses([fauxAssistantMessage(fauxToolCall(mode, args), { stopReason: "toolUse" })]);
} else {
    faux.setResponses(mode === "partial"
        ? [fauxAssistantMessage("Visible draft. ".repeat(100))]
        : [fauxAssistantMessage(fauxToolCall("echo", { text: "incomplete tool" }), { stopReason: "toolUse" })]);
}
if (mode === "partial") {
    // A snapshot can lead the durable commit, even with a zero persistence window.
    const observation = harness.observeCommits({
        advance({ changes }) {
            for (const change of changes) {
                if (change.type !== "document" || change.kind !== "change" || change.record.kind !== LiveDoc.definition.kind) continue;
                const live = change.value as LiveState;
                const text = live.generation?.message?.content.find((item) => item.type === "text")?.text;
                if (text?.startsWith("Visible draft.")) {
                    observation.detach();
                    process.send?.({ text });
                    return;
                }
            }
        },
        end() {},
    });
}
await root.submit({ type: "input", content: "Begin the crash test", requestId: "crash-test" }, context);

// The parent terminates this process without running Harness.close().
setInterval(() => {}, 60_000);
