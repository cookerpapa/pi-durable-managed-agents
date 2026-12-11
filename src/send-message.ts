import { defineTool, type ConversationId, type Storage, type ToolExecutionResult } from "@earendil-works/pi-durable";
import { Type } from "typebox";
import type { UserMailMode } from "./user-mailbox.ts";

export type PlatformSend = (draft: {
    target: ConversationId; sender: ConversationId; requestKey: string; mode: UserMailMode; content: string;
}) => Promise<string | undefined>;

export function createSendMessageTool(storage: Storage, sendPlatform?: PlatformSend) {
    return defineTool({
        name: "send_message",
        description: "Send a durable message to another agent in this Pi Session. Returns when the target has accepted it.",
        parameters: Type.Object({
            target: Type.Union([
                Type.Literal("parent"),
                Type.Integer({ minimum: 1, maximum: Number.MAX_SAFE_INTEGER }),
            ], { description: "Use the target Conversation ID, or parent for your owning agent." }),
            mode: Type.Union([Type.Literal("steer"), Type.Literal("followUp")], {
                description: "A busy recipient adopts steer at a tool boundary and followUp after its current answer.",
            }),
            message: Type.String({ minLength: 1 }),
        }),
        replay: "safe",
        async execute(args, api, context): Promise<ToolExecutionResult> {
            const message = args.message.trim();
            if (!message) throw new Error("A message needs text");

            let targetId: ConversationId;
            if (args.target === "parent") {
                const sender = await storage.conversation(api.conversationId, context);
                if (!sender?.owner) throw new Error("This conversation has no owning agent");
                targetId = sender.owner.conversationId;
            } else {
                targetId = args.target as ConversationId;
            }
            const target = await api.conversation(targetId, context);
            if (!target) throw new Error("The target conversation does not exist in this Pi Session");

            const content = "Message from agent conversation " + api.conversationId + "\n\n" + message;
            const requestKey = "send_message:" + api.taskId;
            const messageId = await sendPlatform?.({ target: targetId, sender: api.conversationId, mode: args.mode, content, requestKey });
            if (messageId) return {
                content: [{ type: "text", text: "Message delivered to conversation " + targetId + "." }],
                details: { conversationId: targetId, messageId },
            };
            // submit() waits for durable admission, including when the receiver is busy.
            // Waiting for placement here could deadlock a child whose parent awaits its result.
            const submission = await target.submit({
                type: "input",
                content,
                whenBusy: args.mode,
                requestId: requestKey,
            }, context);
            return {
                content: [{
                    type: "text",
                    text: "Message accepted by conversation " + targetId + " as submission " + submission.id + ".",
                }],
                details: { conversationId: targetId, submissionId: submission.id },
            };
        },
    });
}
