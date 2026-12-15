import { defineTool, ROOT_CONVERSATION_ID, type Storage } from "@earendil-works/pi-durable";
import { Type } from "typebox";
import { originalCall, waitForEarlierCalls } from "./agent-call.ts";
import { executeAgentTool, type AgentControl } from "./agent-control.ts";

export function scheduleTool(storage: Storage, control: AgentControl) {
    return defineTool({
        name: "schedule",
        description:
            "Manage this agent's own reminders. Create with name, message and one of after, at or cron. Use followUp by default. A busy recurring plan skips overlapping occurrences. Stop holds mail. Pausing or deleting a plan leaves previously delivered mail intact. Use list to inspect plans. Identify an existing plan by id or exact name. Calls run in order. After creating a plan, wait for the result and use its ID in a later response to change it.",
        parameters: Type.Object(
            {
                action: Type.Union(
                    (["create", "list", "update", "pause", "resume", "delete"] as const).map((a) =>
                        Type.Literal(a),
                    ),
                ),
                id: Type.Optional(Type.String({ description: "Existing schedule UUID." })),
                name: Type.Optional(
                    Type.String({ maxLength: 128, description: "Unique within this Session." }),
                ),
                renameTo: Type.Optional(Type.String({ maxLength: 128 })),
                message: Type.Optional(
                    Type.String({
                        maxLength: 16000,
                        description: "Instructions delivered at the planned time.",
                    }),
                ),
                after: Type.Optional(Type.String({ description: "Once after 30m, 2h or 1d." })),
                at: Type.Optional(Type.String({ description: "Once at an ISO instant with UTC offset or Z." })),
                cron: Type.Optional(
                    Type.String({
                        description: "Five numeric fields, at least five minutes apart. E.g. 0 9 * * 1-5.",
                    }),
                ),
                timezone: Type.Optional(
                    Type.String({
                        description: "IANA zone required for recurring schedules, e.g. Asia/Shanghai.",
                    }),
                ),
                mode: Type.Optional(Type.Union([Type.Literal("steer"), Type.Literal("followUp")])),
            },
            { additionalProperties: false },
        ),
        replay: "safe",
        async execute(args, api, context) {
            if (api.conversationId !== ROOT_CONVERSATION_ID)
                throw Error("Scheduling requires the Session root");
            const hasEarlier = await waitForEarlierCalls(api, context);
            if (args.action === "list") {
                if (Object.keys(args).length !== 1) throw Error("list only accepts action");
                return { output: [{ type: "text", text: JSON.stringify(await control.plans()) }] };
            }
            if (hasEarlier && args.action !== "create" && args.name !== undefined) {
                const name = args.name.trim();
                const { response, call } = await originalCall(storage, api, context);
                for (const part of response.content) {
                    if (part === call) break;
                    if (part.type !== "toolCall" || part.name !== "schedule") continue;
                    if (
                        part.arguments.action === "create" &&
                        typeof part.arguments.name === "string" &&
                        part.arguments.name.trim() === name
                    ) {
                        throw Error(
                            "This response already attempted to create that schedule. Check the result and use the intended schedule ID in a later response.",
                        );
                    }
                }
            }
            return executeAgentTool(control, api, context, { name: "schedule", arguments: args });
        },
    });
}
