import type { AgentChange, ModelRef } from "@earendil-works/pi-durable";

export type WorkspaceChoice = { workspaceId: string; cwd: string; sandboxType: string };
export type AgentSettings = Pick<AgentChange, "thinkingLevel" | "instructions"> & { model: ModelRef };
export type TurnConfiguration = AgentSettings & { workspace?: WorkspaceChoice | null };
export type TurnState = "queued" | "running" | "sleeping" | "completed";

export type TurnRow = {
    id: string;
    session_id: string;
    workspace_snapshot: WorkspaceChoice | null;
    state: TurnState;
    stop_requested: boolean;
    continued_from: string | null;
    wake_at: Date | null;
};

export function turnFromRow(row: TurnRow) {
    return {
        id: row.id,
        sessionId: row.session_id,
        workspace: row.workspace_snapshot,
        state: row.state,
        ...(row.stop_requested ? { stopRequested: true } : {}),
        ...(row.continued_from ? { continuedFrom: row.continued_from } : {}),
        ...(row.wake_at ? { wakeAt: row.wake_at } : {}),
    };
}

export type PlatformTurn = ReturnType<typeof turnFromRow>;
