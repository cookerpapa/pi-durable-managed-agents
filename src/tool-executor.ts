import { createHash } from "node:crypto";
import type { Pool } from "pg";
import type { ReplyAddress } from "./tool-replies.ts";
import type { WorkspaceChoice } from "./turn-record.ts";

export type ToolCommand = {
    name: string;
    arguments: Record<string, unknown>;
    imageLimits?: { maxWidth: number; maxHeight: number; maxBytes: number };
};
export type ToolRequest = { address: ReplyAddress; epoch: string; leaseId: string; command: ToolCommand };
export type Admission = "accepted" | "duplicate" | "fenced" | "stopped" | "conflict" | "closed" | "expired";
type Admitted = {
    allocation?: string;
    instance?: string;
    address: ReplyAddress;
    command: ToolCommand;
    workspace: WorkspaceChoice | null;
};

export function commandHash(command: ToolCommand) {
    const encoded = JSON.stringify(command, (_, value) => {
        if (typeof value !== "object" || value === null || Array.isArray(value)) return value;
        return Object.fromEntries(
            Object.keys(value)
                .sort()
                .map((k) => [k, value[k]]),
        );
    });
    return createHash("sha256").update(encoded).digest("hex");
}

/** Trusted receiver. Only the transaction winner may issue the external command. */
export class ToolExecutor {
    private readonly pool: Pool;
    private readonly dispatch: (job: Admitted) => Promise<void>;

    private readonly sandbox?: { backend: string; storage: string };
    constructor(
        pool: Pool,
        dispatch: (job: Admitted) => Promise<void>,
        sandbox?: { backend: string; storage: string },
    ) {
        this.sandbox = sandbox;
        this.pool = pool;
        this.dispatch = dispatch;
    }

    async submit(request: ToolRequest): Promise<Admission> {
        const { address, epoch, leaseId, command } = structuredClone(request);
        const { sessionId, taskId, id, epoch: issued, deadline } = address;
        const digest = commandHash(command);
        if (digest !== address.commandHash) return "conflict";
        const {
            rows: [row],
        } = await this.pool.query<{
            decision: Admission | "guest" | "preparing" | "unavailable" | "retired";
            target?: string;
            instance?: string;
            workspace: WorkspaceChoice | null;
        }>("SELECT * FROM pma_platform.admit_tool($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)", [
            sessionId,
            taskId,
            id,
            issued,
            deadline === null ? null : new Date(deadline),
            Buffer.from(digest, "hex"),
            epoch,
            leaseId,
            this.sandbox?.backend,
            this.sandbox?.storage,
        ]);
        if (
            row.decision === "guest" ||
            row.decision === "preparing" ||
            row.decision === "unavailable" ||
            row.decision === "retired"
        ) {
            await this.dispatch({
                address,
                command,
                workspace: row.workspace,
                allocation: row.target,
                instance: row.instance,
            });
            return "accepted";
        }
        if (row.decision === "accepted") await this.dispatch({ address, command, workspace: row.workspace });
        return row.decision;
    }
}
