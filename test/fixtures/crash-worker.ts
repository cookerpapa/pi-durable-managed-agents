import { fauxAssistantMessage, fauxToolCall, type FauxResponseFactory } from "@earendil-works/pi-ai/providers/faux";
import { hook, LiveDoc, ROOT_CONVERSATION_ID, ToolTask, type LiveState } from "@earendil-works/pi-durable";
import { listAgents } from "../../src/index.ts";
import { Pool } from "pg";
import { context, openHarness, openTarget, type Target } from "./harness.ts";

const target = JSON.parse(process.argv[2]) as Target;
const mode = process.argv[3];
const pool = target.kind === "postgres" ? new Pool({ connectionString: process.env.PMA_TEST_DATABASE_URL }) : undefined;
const store = await openTarget(target, pool);
const { harness, root, faux } = await openHarness(store, {
    slow: mode === "partial",
    replay: mode === "unsafe" ? "unsafe" : "safe",
    subagents: mode === "subagent" || mode === "send_message",
    hooks: mode === "send_message" ? [hook(ToolTask, {
        async afterTool(call, result) {
            if (call.name !== "send_message" || result.isError) return;
            const queued = await store.scanSubmissions({
                conversationId: ROOT_CONVERSATION_ID,
            }, 5, undefined, context);
            const received = queued.items.find((submission) => submission.requestId?.startsWith("send_message:"));
            if (!received) throw new Error("The send receipt must follow durable admission");
            process.send?.({ submissionId: received.id });
            // Kill after admission, before Pi commits the sender's tool result.
            return new Promise<never>(() => {});
        },
    })] : [],
    async execute(operationId) {
        process.send?.({ operationId });
        return new Promise<never>(() => {});
    },
});

if (mode === "send_message") {
    const respond: FauxResponseFactory = ({ messages }) => {
        if (JSON.stringify(messages).includes("Begin the crash test")) return new Promise<never>(() => {});
        return fauxAssistantMessage(fauxToolCall("send_message", {
            target: "parent", mode: "steer", message: "MESSAGE_SURVIVES_CRASH",
        }), { stopReason: "toolUse" });
    };
    faux.setResponses([
        fauxAssistantMessage(fauxToolCall("subagent", {
            task: "Send your parent an update", context: "fresh",
        }), { stopReason: "toolUse" }), respond, respond,
    ]);
} else if (mode === "subagent") {
    const respond: FauxResponseFactory = async ({ messages }) => {
        if (messages.some(m => m.role === "toolResult")) return fauxAssistantMessage("DELEGATED");
        const childId = (await listAgents(store, context))[0]?.conversationId;
        if (childId === undefined) throw new Error("Branch did not create a child");
        const inputs = await store.scanSubmissions({ conversationId: childId, status: "placed" }, 2, undefined, context);
        const submissionId = inputs.items[0]?.id;
        if (submissionId === undefined) throw new Error("Subagent did not adopt the task");
        process.send?.({ childId, submissionId });
        return new Promise<never>(() => {});
    };
    faux.setResponses([
        fauxAssistantMessage(fauxToolCall("subagent", {
            task: "Resume this child task", context: "branch",
        }), { stopReason: "toolUse" }), respond, respond,
    ]);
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
