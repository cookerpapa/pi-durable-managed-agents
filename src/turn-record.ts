import type { ConversationId, ModelRef, UserInput } from "@earendil-works/pi-durable";

export type WorkspaceChoice = { workspaceId: string; cwd: string; sandboxType: string };
export type TurnConfiguration = { model: ModelRef; workspace?: WorkspaceChoice | null };
export type TurnState = "queued" | "running" | "completed" | "unanswered";

export type TurnRow = {
    id: string;
    session_id: string;
    conversation_id: string;
    opening_message_id: string;
    opening_content: string;
    model_snapshot: ModelRef;
    workspace_snapshot: WorkspaceChoice | null;
    state: TurnState;
};

export function turnFromRow(row: TurnRow) {
    return {
        id: row.id,
        sessionId: row.session_id,
        conversationId: Number(row.conversation_id) as ConversationId,
        openingMessageId: row.opening_message_id,
        openingContent: JSON.parse(row.opening_content) as UserInput,
        model: row.model_snapshot,
        workspace: row.workspace_snapshot,
        state: row.state,
    };
}

export type PlatformTurn = ReturnType<typeof turnFromRow>;
