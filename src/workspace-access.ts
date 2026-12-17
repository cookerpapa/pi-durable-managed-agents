import type { Pool, PoolClient } from "pg";
import type { FileAccess } from "./file-transfer.ts";
import type { FileOwner } from "./resource-manager.ts";
import type { SessionLease } from "./session-leases.ts";
import type { ReplyAddress } from "./tool-replies.ts";
import { ControlError, uuid } from "./tenant-control.ts";

export type Access = { viewer: FileAccess } | { lease: SessionLease } | { job: ReplyAddress };
type Location = FileOwner & { receipt: string | null; pool: string | null };

export async function workspaceAccess(db: Pool | PoolClient, who: Access): Promise<Location> {
    const viewer = "viewer" in who ? who.viewer : undefined;
    const claim = "lease" in who ? who.lease : undefined;
    const job = "job" in who ? who.job : undefined;
    const {
        rows: [member],
    } = await db.query<Location>(
        `
        SELECT w.tenant_id AS "tenantId", w.assigned_user_id AS "userId",w.workspace_id AS "workspaceId",
               w.storage_receipt AS receipt,w.storage_pool_id AS pool
        FROM pma_platform.workspaces w JOIN pma_platform.tenant_members m
          ON (w.tenant_id,w.assigned_user_id)=(m.tenant_id,m.user_id)
        ${
            viewer
                ? `JOIN pma_auth.session l ON l."userId"=m.user_id AND l.id=$1 AND l."expiresAt">clock_timestamp()
          WHERE w.tenant_id=$2 AND w.assigned_user_id=$3 AND w.workspace_id=$4`
                : `JOIN pma_platform.sessions s ON (s.tenant_id,s.assigned_user_id,s.workspace_id)=
             (w.tenant_id,w.assigned_user_id,w.workspace_id)
           JOIN pma_platform.turns t ON t.session_id=s.session_id AND t.state IN ('queued','running','sleeping')
           JOIN pma_platform.session_fencing f ON f.session_id=s.session_id
           WHERE s.session_id=$1 AND NOT t.stop_requested AND f.retired_at IS NULL
             AND t.workspace_snapshot->>'workspaceId'=w.workspace_id
             AND ${
                 claim
                     ? `t.state='running' AND t.lease_id=$2 AND t.lease_until>clock_timestamp()
                    AND f.epoch=$3 AND NOT f.epoch_reserved`
                     : `EXISTS (SELECT FROM pma_platform.tool_operations o WHERE o.session_id=s.session_id
                 AND o.task_id=$2 AND o.operation_id=$3 AND o.state='waiting'
                 AND o.content->>'kind'='remote' AND (o.content->>'deadline')::timestamptz>clock_timestamp()
                 AND NOT EXISTS (SELECT FROM pi_durable.tasks x WHERE x.session_id=o.session_id
                     AND x.id=o.task_id AND x.status='terminal'))`
             }`
        }
        AND m.disabled_at IS NULL AND w.deleted_at IS NULL`,
        viewer
            ? [viewer.loginId, viewer.tenantId, viewer.userId, viewer.workspaceId]
            : claim
              ? [uuid(claim.sessionId), uuid(claim.leaseId), claim.epoch]
              : [job!.sessionId, job!.taskId, job!.id],
    );
    if (!member) throw new ControlError(404);
    return member;
}
