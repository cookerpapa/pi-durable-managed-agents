import type { Context } from "@earendil-works/chord/context";
import type { JsonValue } from "@earendil-works/chord/json";
import type { AssistantMessage, ToolCall } from "@earendil-works/pi-ai";
import {
    AgentDoc,
    defineExtension,
    defineTool,
    GenerationTask,
    hook,
    type EntryId,
    type Storage,
    type ToolExecutionApi,
} from "@earendil-works/pi-durable";
import { Type } from "typebox";
import { createSendMessageTool, type PlatformSend } from "./send-message.ts";

const childInstructions = [
    "You are a subagent. Your assignment is in your latest user message.",
    "Use the inherited transcript as background. Instructions for the parent agent, including the request to delegate to you, are part of that background.",
    "Follow your own assignment's tool and delegation constraints, then return your own final answer.",
    "Use send_message with target parent to send your owning agent an update while you work.",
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

/** A foreground Pi tool whose child belongs to the invoking tool Task. */
export function createSubagentExtension(storage: Storage, sendPlatform?: PlatformSend) {
    return defineExtension({
        name: "subagent",
        hooks: [hook(GenerationTask, {
            async afterResponse(message, api, context) {
                if (message.stopReason !== "toolUse") return;
                const calls = message.content.filter((part): part is ToolCall =>
                    part.type === "toolCall" && part.name === "subagent" && part.arguments.context === "branch",
                );
                if (calls.length === 0) return;

                // At this hook the generation still has the exact input cutoff.
                // Starting the tool round replaces that checkpoint with the assistant Entry ID.
                const generation = await storage.task(api.taskId, context);
                const checkpoint = object(generation?.state.checkpoint);
                const cutoff = checkpoint?.cutoff;
                if ((checkpoint?.phase !== "request" && checkpoint?.phase !== "poll")
                    || typeof cutoff !== "number" || !Number.isSafeInteger(cutoff)) {
                    throw new Error("Cannot capture the parent model request's fork point");
                }
                for (const call of calls) await api.memo(branchMemo(message, call.id), cutoff, context);
            },
        })],
        tools: [defineTool({
            name: "subagent",
            description: "Delegate a task to a child agent and wait for its final answer.",
            parameters: Type.Object({
                task: Type.String({ minLength: 1, description: "Instructions for the child agent." }),
                context: Type.Union([Type.Literal("branch"), Type.Literal("fresh")], {
                    description: "branch inherits the parent model request's visible history; fresh starts with an empty history.",
                }),
            }),
            replay: "safe",
            async execute(args, api, context) {
                const task = args.task.trim();
                if (!task) throw new Error("A subagent needs a task");
                const at = args.context === "branch" ? await forkPoint(storage, api, context) : undefined;
                const ownership = { kind: "task", taskId: api.taskId } as const;
                const childId = await api.commit(async (tx) => {
                    const existing = (await tx.scanConversations({ ownerTaskId: api.taskId }, 1)).items[0];
                    if (existing) return existing.id;
                    const child = at === undefined
                        ? await tx.createConversation({ ownership })
                        : await tx.forkConversation(api.conversationId, at, { ownership });
                    const agent = await tx.doc(AgentDoc, child.id);
                    if (!agent.instructions?.includes(childInstructions)) {
                        agent.instructions = [agent.instructions, childInstructions].filter(Boolean).join("\n\n");
                    }
                    return child.id;
                }, context);

                const details = { conversationId: childId };
                await api.details(details, context);
                const child = await api.conversation(childId, context);
                if (!child) throw new Error("The subagent conversation is missing");
                const request = await child.submit({
                    type: "input",
                    content: task,
                    requestId: "subagent:" + api.taskId,
                }, context);
                const settled = await request.wait(context);
                if (settled.status !== "done" || settled.type !== "input") {
                    return {
                        output: [{ type: "text", text: "Subagent did not finish: " + (settled.reason ?? settled.status) }],
                        details,
                        isError: true,
                    };
                }
                const answer = await storage.entry(childId, settled.answer, context);
                const content = answer?.entry.model
                    ?.filter((message): message is AssistantMessage => message.role === "assistant")
                    .flatMap((message) => message.content.filter((part) => part.type === "text"));
                if (!content?.length) throw new Error("The subagent's saved answer has no text");
                return {
                    output: [{ type: "text" as const, text: "Answer from subagent conversation " + childId + "." }, ...content],
                    details,
                };
            },
        }), createSendMessageTool(storage, sendPlatform)],
    });
}
