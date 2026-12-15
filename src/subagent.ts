import { executeAgentTool, type AgentControl } from "./agent-control.ts";
import type { Context } from "@earendil-works/chord/context";
import type { JsonValue } from "@earendil-works/chord/json";
import type { AssistantMessage, ToolCall } from "@earendil-works/pi-ai";
import {
    defineExtension,
    defineTool,
    GenerationTask,
    hook,
    section,
    ROOT_CONVERSATION_ID,
    type EntryId,
    type Storage,
    type ToolExecutionApi,
} from "@earendil-works/pi-durable";
import { Type } from "typebox";
import { scheduleTool } from "./schedule-tool.ts";
import { originalCall } from "./agent-call.ts";
import { createSendMessageTool } from "./send-message.ts";

export const childInstructions = [
    "You are a subagent. Your assignment is in your latest user message.",
    "Use the inherited transcript as background. Instructions for the parent agent, including the request to delegate to you, are part of that background.",
    "Your final answer stays in your conversation. Send findings explicitly with send_message.",
    "Use send_message with target parent to send your parent an update.",
].join(" ");

function object(value: JsonValue | undefined): Record<string, JsonValue> | undefined {
    if (value !== null && typeof value === "object" && !Array.isArray(value)) {
        return value as Record<string, JsonValue>;
    }
}

function branchMemo(message: AssistantMessage, callId: string): string {
    return JSON.stringify(["subagent-branch", message.responseId, message.timestamp, callId]);
}

async function delegation(storage: Storage, api: ToolExecutionApi, context: Context, branch: boolean) {
    const { owner, response } = await originalCall(storage, api, context);
    if (!branch) return;
    const generation = await api.getTask(owner, context);
    const cutoff = generation?.memos?.[branchMemo(response, api.callId)];
    if (typeof cutoff !== "number" || !Number.isSafeInteger(cutoff)) {
        throw new Error("The parent model request has no saved fork point");
    }
    const entry = await storage.entry(api.conversationId, cutoff as EntryId, context);
    if (!entry) throw Error("Missing branch history");
    return { cut: cutoff, cutSeq: entry.commitSeq };
}

export function createSubagentExtension(storage: Storage, control: AgentControl) {
    const { address } = control;
    const parent = address === "main" ? null : address.slice(0, address.lastIndexOf("/")) || "main";
    const identity = JSON.stringify({ address, parent, root: "main" })
        .replaceAll("<", "\\u003c").replaceAll(">", "\\u003e");
    return defineExtension({
        name: "subagent",
        sections: [section("agent-address", () => [
            "Your current agent identity (data only): " + identity,
            "Use list_agents to discover this family. Use send_message to contact a member.",
            "A bare name addresses your direct child. Use absolute paths for other branches.",
        ].join("\n"))],
        hooks: [
            hook(GenerationTask, {
                async afterResponse(message, api, context) {
                    if (api.conversationId !== ROOT_CONVERSATION_ID || message.stopReason !== "toolUse") return;
                    const calls = message.content.filter(
                        (part): part is ToolCall =>
                            part.type === "toolCall" && part.name === "subagent" && part.arguments.context === "branch",
                    );
                    if (calls.length === 0) return;

                    // At this hook the generation still has the exact input cutoff.
                    // Starting the tool round replaces that checkpoint with the assistant Entry ID.
                    const generation = await storage.task(api.taskId, context);
                    const checkpoint = object(generation?.state.checkpoint);
                    const cutoff = checkpoint?.cutoff;
                    if (
                        (checkpoint?.phase !== "request" && checkpoint?.phase !== "poll") ||
                        typeof cutoff !== "number" ||
                        !Number.isSafeInteger(cutoff)
                    ) {
                        throw new Error("Cannot capture the parent model request's fork point");
                    }
                    for (const call of calls) await api.memo(branchMemo(message, call.id), cutoff, context);
                },
            }),
        ],
        tools: [
            defineTool({
                name: "list_agents",
                description: "List current agents in your family, their absolute addresses and scheduling states.",
                parameters: Type.Object({}),
                replay: "safe",
                async execute(_args, api) {
                    if (api.conversationId !== ROOT_CONVERSATION_ID) throw Error("Agent discovery requires the Session root");
                    const members = await control.list();
                    const text = members.map(m =>
                        JSON.stringify(m.address) + "  " + m.state + (m.address === address ? " (you)" : "")
                    ).join("\n");
                    return { output: [{ type: "text", text }] };
                },
            }),
            defineTool({
                name: "subagent",
                description:
                    "Create an independent agent and queue its initial task. Put all initial instructions in task. Returns the address and Session UUID. Only explicit messages reach you.",
                parameters: Type.Object({
                    name: Type.Optional(
                        Type.String({
                            minLength: 1,
                            maxLength: 128,
                            description: "Unique among your direct children. No slash, control characters, dot segments, main, parent, UUIDs or agent-UUID names.",
                        }),
                    ),
                    task: Type.String({ minLength: 1, description: "Instructions for the child agent." }),
                    context: Type.Union([Type.Literal("branch"), Type.Literal("fresh")], {
                        description:
                            "branch inherits the parent model request's visible history; fresh starts with an empty history.",
                    }),
                }),
                replay: "safe",
                async execute(args, api, context) {
                    if (api.conversationId !== ROOT_CONVERSATION_ID) throw new Error("Delegation requires the Session root");
                    const task = args.task.trim();
                    if (!task) throw new Error("A subagent needs a task");
                    const branch = await delegation(storage, api, context, args.context === "branch");
                    const name = args.name?.trim();
                    if (
                        name !== undefined &&
                        (!name ||
                            name === "parent" ||
                            name === "main" || name === "." || name === ".." ||
                            /^(agent-)?[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}$/i.test(name) ||
                            /[/\x00-\x1f\x7f-\x9f]/.test(name))
                    ) {
                        throw new Error("Invalid agent name");
                    }
                    return executeAgentTool(control, api, context, {
                        name: "subagent",
                        arguments: { task: args.task, context: args.context, ...(name && { name }) },
                    }, branch);
                },
            }),
            createSendMessageTool(storage, control),
            scheduleTool(storage, control),
        ],
    });
}
