import { randomUUID } from "node:crypto";
import type { Context } from "@earendil-works/chord/context";
import type { JsonValue } from "@earendil-works/chord/json";
import type { AssistantMessage, ToolCall } from "@earendil-works/pi-ai";
import {
    defineExtension,
    defineTool,
    GenerationTask,
    hook,
    type EntryId,
    type Storage,
    type ToolExecutionApi,
} from "@earendil-works/pi-durable";
import { Type } from "typebox";
import { sendMessageTool } from "./send-message.ts";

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

async function forkPoint(storage: Storage, api: ToolExecutionApi, context: Context): Promise<EntryId> {
    const tool = await api.getTask(api.taskId, context);
    const assistant = object(tool?.input)?.assistant;
    if (tool?.owner === undefined || typeof assistant !== "number") {
        throw new Error("The subagent call has no parent model response");
    }
    const source = await storage.entry(api.conversationId, assistant as EntryId, context);
    const response = source?.entry.model?.find((message): message is AssistantMessage => message.role === "assistant");
    if (!response) throw new Error("The parent model response is missing");
    const generation = await api.getTask(tool.owner, context);
    const cutoff = generation?.memos?.[branchMemo(response, api.callId)];
    if (typeof cutoff !== "number" || !Number.isSafeInteger(cutoff)) {
        throw new Error("The parent model request has no saved fork point");
    }
    return cutoff as EntryId;
}

export function createSubagentExtension(storage: Storage) {
    return defineExtension({
        name: "subagent",
        hooks: [
            hook(GenerationTask, {
                async afterResponse(message, api, context) {
                    if (message.stopReason !== "toolUse") return;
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
                name: "subagent",
                description:
                    "Submit a request for an independent agent. Returns its Session UUID. Failures arrive by mail. Only explicit messages reach you.",
                parameters: Type.Object({
                    name: Type.Optional(
                        Type.String({
                            minLength: 1,
                            maxLength: 128,
                            description: "Unique name in this family. main, parent, UUIDs and agent-UUID names are reserved.",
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
                    const task = args.task.trim();
                    if (!task) throw new Error("A subagent needs a task");
                    const at = args.context === "branch" ? await forkPoint(storage, api, context) : undefined;
                    const name = args.name?.trim();
                    if (
                        name !== undefined &&
                        (!name ||
                            name === "parent" ||
                            name === "main" ||
                            /^(agent-)?[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}$/i.test(name) ||
                            name.includes("\0"))
                    ) {
                        throw new Error("Invalid agent name");
                    }
                    const { sessionId, messageId } = await api.memo(
                        "pma.child",
                        { sessionId: randomUUID(), messageId: randomUUID() },
                        context,
                    );
                    const label = name ?? "agent-" + sessionId;
                    return {
                        output: [
                            {
                                type: "text",
                                text:
                                    "Delegation submitted for " +
                                    label +
                                    " (Session " +
                                    sessionId +
                                    "). Failures will be reported by mail.",
                            },
                        ],
                        details: {
                            agentChild: { sessionId, messageId, name: label, ...(at === undefined ? {} : { cut: at }) },
                        },
                    };
                },
            }),
            sendMessageTool,
        ],
    });
}
