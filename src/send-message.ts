import { executeAgentTool, type AgentControl } from "./agent-control.ts";
import { originalCall, waitForEarlierCalls } from "./agent-call.ts";
import { defineTool, ROOT_CONVERSATION_ID, type Storage } from "@earendil-works/pi-durable";
import { Type } from "typebox";

export function createSendMessageTool(storage: Storage, control: AgentControl) {
    return defineTool({
        name: "send_message",
        description:
            "Deliver mail within this agent family. Messages in one response are delivered in order. Success confirms mailbox delivery. Use list_agents for addresses. Wait for creation before sending.",
        parameters: Type.Object({
            target: Type.String({
                minLength: 1,
                description:
                    "main, parent, a direct child name, absolute /path/to/agent or family Session UUID.",
            }),
            mode: Type.Union([Type.Literal("steer"), Type.Literal("followUp")]),
            message: Type.String({ minLength: 1 }),
        }),
        replay: "safe",
        async execute(args, api, context) {
            if (api.conversationId !== ROOT_CONVERSATION_ID)
                throw new Error("Agent mail requires the Session root");
            await waitForEarlierCalls(api, context);
            const target = args.target.trim();
            if (!target || !args.message.trim() || target.includes("\0"))
                throw new Error("A message needs a target and text");
            const { response } = await originalCall(storage, api, context);
            const prefix = control.address === "main" ? "/" : control.address + "/";
            if (
                response.content.some((part) => {
                    if (
                        part.type !== "toolCall" ||
                        part.name !== "subagent" ||
                        typeof part.arguments.name !== "string"
                    )
                        return false;
                    const name = part.arguments.name.trim();
                    return target === name || target === prefix + name;
                })
            ) {
                throw Error(
                    "A same-name agent is being created in this response. Send later using its returned Session UUID.",
                );
            }
            return executeAgentTool(control, api, context, {
                name: "send_message",
                arguments: { ...args, target },
            });
        },
    });
}
