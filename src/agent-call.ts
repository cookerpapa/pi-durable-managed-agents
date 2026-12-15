import type { Context } from "@earendil-works/chord/context";
import type { AssistantMessage } from "@earendil-works/pi-ai";
import { LiveDoc, type EntryId, type Storage, type ToolExecutionApi } from "@earendil-works/pi-durable";

export async function originalCall(storage: Storage, api: ToolExecutionApi, context: Context) {
    const tool = await api.getTask(api.taskId, context);
    const input = tool?.input;
    const id = input && typeof input === "object" && "assistant" in input ? input.assistant : undefined;
    if (!tool?.owner || typeof id !== "number") throw new Error("Platform tools require a model call");
    const entry = await storage.entry(api.conversationId, id as EntryId, context);
    const response = entry?.entry.model?.find((m): m is AssistantMessage => m.role === "assistant");
    const call = response?.content.find((p) => p.type === "toolCall" && p.id === api.callId);
    if (!response || call?.type !== "toolCall") throw new Error("Missing original platform tool call");
    return { owner: tool.owner, response, call };
}

export async function waitForEarlierCalls(api: ToolExecutionApi, context: Context) {
    const slots = (await api.snapshot(LiveDoc, api.conversationId, context))?.tools ?? [];
    const index = slots.findIndex((slot) => slot.taskId === api.taskId);
    if (index < 0) throw Error("Missing current model tool slot");

    // A rejected call can already be done while an earlier call is still running.
    const previous = slots.slice(0, index).filter((slot) => slot.name === slots[index].name);
    for (const earlier of previous) {
        if (earlier.status === "done") continue;
        if (earlier.taskId === undefined) throw Error("Missing earlier tool task");
        await api.waitForTask(earlier.taskId, context);
    }
    context.abortSignal?.throwIfAborted();
    return previous.length > 0;
}
