import type { ModelRef } from "@earendil-works/pi-durable";

export type WorkspaceChoice = { workspaceId: string; cwd: string; sandboxType: string };
export type TurnConfiguration = { model: ModelRef; workspace?: WorkspaceChoice | null };
export type TurnState = "queued" | "running" | "completed";

export type TurnRow = {
    id: string;
    session_id: string;
    model_snapshot: ModelRef;
    workspace_snapshot: WorkspaceChoice | null;
    state: TurnState;
};

export function turnFromRow(row: TurnRow) {
    return {
        id: row.id,
        sessionId: row.session_id,
        model: row.model_snapshot,
        workspace: row.workspace_snapshot,
        state: row.state,
    };
}

export type PlatformTurn = ReturnType<typeof turnFromRow>;
