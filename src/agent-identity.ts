import { defineDoc, ROOT_CONVERSATION_ID, type ConversationId, type Cursor, type Storage, type TaskId } from "@earendil-works/pi-durable";
import type { Context } from "@earendil-works/chord/context";

type AgentIdentity = { name: string; parentConversationId: ConversationId; creationTaskId: TaskId };

export const AgentIdentityDoc = defineDoc<Partial<AgentIdentity>>({
    kind: "pma.agent", scope: "conversation", version: 1, history: "latest", fork: "initial",
    initial: () => ({}), checkpointWhen: () => true,
});

export async function listAgents(storage: Storage, context: Context) {
    const agents: ({ conversationId: ConversationId } & AgentIdentity)[] = [];
    let cursor: Cursor | undefined;
    do {
        const page = await storage.scanConversations({}, 128, cursor, context);
        for (const { id } of page.items) {
            if (id === ROOT_CONVERSATION_ID) continue;
            const doc = await storage.findDocument({
                scope: { kind: "conversation", conversationId: id }, kind: AgentIdentityDoc.definition.kind,
            }, "current", context);
            if (!doc) continue;
            const record = await storage.document(doc.id, "current", context);
            if (record?.value.creationTaskId) agents.push({ ...record.value as AgentIdentity, conversationId: id });
        }
        cursor = page.next;
    } while (cursor);
    return agents;
}
