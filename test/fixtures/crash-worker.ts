import { fauxAssistantMessage, fauxToolCall } from "@earendil-works/pi-ai/providers/faux";
import { hook, LiveDoc, ROOT_CONVERSATION_ID, ToolTask } from "@earendil-works/pi-durable";
import { Pool } from "pg";
import { setTimeout } from "node:timers/promises";
import { context, openHarness, openTarget, type Target } from "./harness.ts";

const target = JSON.parse(process.argv[2]) as Target;
const mode = process.argv[3];
const pool = target.kind === "postgres" ? new Pool({ connectionString: process.env.PMA_TEST_DATABASE_URL }) : undefined;
const store = await openTarget(target, pool);
const { harness, root, faux } = await openHarness(store, {
    slow: mode === "partial",
    subagents: mode === "subagent" || mode === "send_message",
    hooks: mode === "send_message" ? [hook(ToolTask, {
        async afterTool(call, result) {
            if (call.name !== "send_message" || result.isError) return;
            const queued = await store.scanSubmissions({
                conversationId: ROOT_CONVERSATION_ID,
                status: "queued",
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
    faux.setResponses([
        fauxAssistantMessage(fauxToolCall("subagent", {
            task: "Send your parent an update",
            context: "fresh",
        }), { stopReason: "toolUse" }),
        fauxAssistantMessage(fauxToolCall("send_message", {
            target: "parent",
            mode: "steer",
            message: "MESSAGE_SURVIVES_CRASH",
        }), { stopReason: "toolUse" }),
    ]);
} else if (mode === "subagent") {
    faux.setResponses([
        fauxAssistantMessage(fauxToolCall("subagent", {
            task: "Resume this child task",
            context: "branch",
        }), { stopReason: "toolUse" }),
        async () => {
            const children = await store.scanConversations({ ownerConversationId: root.id }, 2, undefined, context);
            const childId = children.items[0]?.id;
            if (childId === undefined) throw new Error("Branch did not create a child");
            const inputs = await store.scanSubmissions({ conversationId: childId, status: "placed" }, 2, undefined, context);
            const submissionId = inputs.items[0]?.id;
            if (submissionId === undefined) throw new Error("Subagent did not adopt the task");
            process.send?.({ childId, submissionId });
            return new Promise<never>(() => {});
        },
    ]);
} else {
    faux.setResponses(mode === "partial"
        ? [fauxAssistantMessage("Visible draft. ".repeat(100))]
        : [fauxAssistantMessage(fauxToolCall("echo", { text: "incomplete tool" }), { stopReason: "toolUse" })]);
}
await root.submit({ type: "input", content: "Begin the crash test", requestId: "crash-test" }, context);

if (mode === "partial") {
    while (true) {
        const live = await harness.snapshot(LiveDoc, root.id, context);
        const text = live?.generation?.message?.content.find((item) => item.type === "text")?.text;
        if (text && text.startsWith("Visible draft.")) {
            process.send?.({ text });
            break;
        }
        await setTimeout(20);
    }
}

// The parent terminates this process without running Harness.close().
setInterval(() => {}, 60_000);
