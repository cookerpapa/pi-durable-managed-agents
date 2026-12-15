import { executeAgentTool, type AgentControl } from "./agent-control.ts";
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
    return { owner: tool.owner, response };
}

export function createSendMessageTool(storage: Storage, control: AgentControl) {
    return defineTool({
        name: "send_message",
        description: "Deliver mail within this agent family. Success confirms delivery to the mailbox. Use list_agents for addresses. Wait for creation before sending.",
        parameters: Type.Object({
            target: Type.String({ minLength: 1, description: "main, parent, a direct child name, absolute /path/to/agent or family Session UUID." }),
            mode: Type.Union([Type.Literal("steer"), Type.Literal("followUp")]),
            message: Type.String({ minLength: 1 }),
        }),
        replay: "safe",
        async execute(args, api, context) {
            if (api.conversationId !== ROOT_CONVERSATION_ID) throw new Error("Agent mail requires the Session root");
            const target = args.target.trim();
            if (!target || !args.message.trim() || target.includes("\0")) throw new Error("A message needs a target and text");
            const { response } = await originalCall(storage, api, context);
            const prefix = control.address === "main" ? "/" : control.address + "/";
            if (response.content.some(part => {
                if (part.type !== "toolCall" || part.name !== "subagent" || typeof part.arguments.name !== "string") return false;
                const name = part.arguments.name.trim();
                return target === name || target === prefix + name;
            })) {
                throw Error("A same-name agent is being created in this response. Send later using its returned Session UUID.");
            }
            return executeAgentTool(control, api, context, {
                name: "send_message", arguments: { ...args, target },
            });
        },
    });
}
