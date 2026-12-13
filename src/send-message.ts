import { randomUUID } from "node:crypto";
import type { Context } from "@earendil-works/chord/context";
import type { AssistantMessage } from "@earendil-works/pi-ai";
import { defineTool, ROOT_CONVERSATION_ID, type EntryId, type Storage, type ToolExecutionApi } from "@earendil-works/pi-durable";
import { Type } from "typebox";

export async function originalCall(storage: Storage, api: ToolExecutionApi, context: Context) {
    const tool = await api.getTask(api.taskId, context);
    const input = tool?.input;
    const id = input && typeof input === "object" && "assistant" in input ? input.assistant : undefined;
    if (!tool?.owner || typeof id !== "number") throw new Error("Platform tools require a model call");
    const entry = await storage.entry(api.conversationId, id as EntryId, context);
    const response = entry?.entry.model?.find((m): m is AssistantMessage => m.role === "assistant");
    const call = response?.content.find(p => p.type === "toolCall" && p.id === api.callId);
    if (!response || call?.type !== "toolCall") throw new Error("Missing original platform tool call");
    return { owner: tool.owner, response, args: call.arguments };
}

export function createSendMessageTool(storage: Storage) {
    return defineTool({
        name: "send_message",
        description: "Submit mail to this agent family. Delivery failures arrive as system messages.",
        parameters: Type.Object({
            target: Type.String({ minLength: 1, maxLength: 128, description: "Agent Session UUID, name, main or parent." }),
            mode: Type.Union([Type.Literal("steer"), Type.Literal("followUp")]),
            message: Type.String({ minLength: 1 }),
        }),
        replay: "safe",
        async execute(args, api, context) {
            if (api.conversationId !== ROOT_CONVERSATION_ID) throw new Error("Agent mail requires the Session root");
            const target = args.target.trim();
            if (!target || !args.message.trim() || target.includes("\0")) throw new Error("A message needs a target and text");
            const { args: original } = await originalCall(storage, api, context);
            const messageId = await api.memo("pma.message", randomUUID(), context);
            return {
                output: [
                    { type: "text", text: "Message submitted for delivery to " + target + ". Failures will be reported by mail." },
                ],
                details: {
                    agentMail: {
                        messageId, target, mode: args.mode,
                        ...(original.message === args.message ? {} : { message: args.message }),
                    },
                },
            };
        },
    });
}
