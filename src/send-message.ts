import { randomUUID } from "node:crypto";
import { defineTool } from "@earendil-works/pi-durable";
import { Type } from "typebox";

export const sendMessageTool = defineTool({
    name: "send_message",
    description: "Submit mail to this agent family. Delivery failures arrive as system messages.",
    parameters: Type.Object({
        target: Type.String({ minLength: 1, maxLength: 128, description: "Agent Session UUID, name, main or parent." }),
        mode: Type.Union([Type.Literal("steer"), Type.Literal("followUp")]),
        message: Type.String({ minLength: 1 }),
    }),
    replay: "safe",
    async execute(args, api, context) {
        const target = args.target.trim();
        if (!target || !args.message.trim() || target.includes("\0")) throw new Error("A message needs a target and text");
        const messageId = await api.memo("pma.message", randomUUID(), context);
        return {
            output: [
                { type: "text", text: "Message submitted for delivery to " + target + ". Failures will be reported by mail." },
            ],
            details: { agentMail: { messageId, target, mode: args.mode } },
        };
    },
});
