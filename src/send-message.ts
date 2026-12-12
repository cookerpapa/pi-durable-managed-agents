import { defineTool, ROOT_CONVERSATION_ID, type ConversationId, type Storage, type ToolExecutionResult } from "@earendil-works/pi-durable";
import { Type } from "typebox";
import { AgentIdentityDoc, listAgents } from "./agent-identity.ts";
import type { UserMailMode } from "./user-mailbox.ts";

export type PlatformSend = (draft: {
    target: ConversationId; sender: ConversationId; requestKey: string; mode: UserMailMode; content: string;
}) => Promise<string>;

export function createSendMessageTool(storage: Storage, post: PlatformSend) {
    return defineTool({
        name: "send_message",
        description: "Send mail to an agent in this Session. Returns on delivery to the mailbox.",
        parameters: Type.Object({
            target: Type.Union([Type.String({ minLength: 1 }), Type.Integer({ minimum: 1, maximum: Number.MAX_SAFE_INTEGER })],
                { description: "Conversation ID, agent name, main or parent." }),
            mode: Type.Union([Type.Literal("steer"), Type.Literal("followUp")], {
                description: "A busy recipient adopts steers at a tool boundary and a follow-up after its answer.",
            }),
            message: Type.String({ minLength: 1 }),
        }),
        replay: "safe",
        async execute(args, api, context): Promise<ToolExecutionResult> {
            const message = args.message.trim();
            if (!message) throw new Error("A message needs text");
            const target = args.target;
            const id = typeof target === "number" ? target as ConversationId
                : target === "main" ? ROOT_CONVERSATION_ID
                : target === "parent" ? (await api.snapshot(AgentIdentityDoc, api.conversationId, context))?.parentConversationId
                : (await listAgents(storage, context)).find(agent => agent.name === target)?.conversationId;
            if (!id || !await api.conversation(id, context)) throw new Error("Unknown agent in this Session");
            const messageId = await post({
                target: id, sender: api.conversationId, requestKey: "send_message:" + api.taskId, mode: args.mode,
                content: "Message from agent conversation " + api.conversationId + "\n\n" + message,
            });
            return {
                output: [{ type: "text", text: "Message delivered to conversation " + id + "." }],
                details: { conversationId: id, messageId },
            };
        },
    });
}
