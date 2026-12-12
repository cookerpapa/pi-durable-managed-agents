import type { AgentChange, ModelRef } from "@earendil-works/pi-durable";

export type WorkspaceChoice = { workspaceId: string; cwd: string; sandboxType: string };
export type AgentSettings = Pick<AgentChange, "thinkingLevel" | "instructions"> & { model: ModelRef };
export type TurnConfiguration = AgentSettings & { workspace?: WorkspaceChoice | null };
export type TurnState = "queued" | "running" | "completed";

export type TurnRow = {
    id: string;
    session_id: string;
    workspace_snapshot: WorkspaceChoice | null;
    state: TurnState;
};

export function turnFromRow(row: TurnRow) {
    return {
        id: row.id,
        sessionId: row.session_id,
        workspace: row.workspace_snapshot,
        state: row.state,
    };
}

export type PlatformTurn = ReturnType<typeof turnFromRow>;
