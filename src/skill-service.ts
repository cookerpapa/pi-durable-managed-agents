import { spawn } from "node:child_process";
import { once } from "node:events";
import { fileURLToPath } from "node:url";
import { json } from "node:stream/consumers";
import type { FileAccess } from "./file-transfer.ts";
import type { FileOwner, ResourceManager } from "./resource-manager.ts";
import type { SessionLease } from "./session-leases.ts";
import type { ReplyAddress } from "./tool-replies.ts";
import { ControlError, uuid } from "./tenant-control.ts";
import { githubSkill, skillRequest, type SkillItem, type SkillScope } from "./skill-source.ts";

const helper = fileURLToPath(new URL("./skill-files.py", import.meta.url));
type Access = { viewer: FileAccess } | { lease: SessionLease } | { job: ReplyAddress };
type Location = FileOwner & { receipt: string | null; pool: string | null };

async function authorize(manager: ResourceManager, who: Access): Promise<Location> {
    const viewer = "viewer" in who ? who.viewer : undefined;
    const claim = "lease" in who ? who.lease : undefined;
    const job = "job" in who ? who.job : undefined;
    const {
        rows: [member],
    } = await manager.options.pool.query<Location>(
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
                 AND o.task_id=$2 AND o.operation_id=$3 AND o.result IS NULL AND o.deadline>clock_timestamp())`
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
    if (member.pool && member.pool !== manager.options.storage.poolId) throw new ControlError(503);
    return member;
}

type Result = { status: number; items?: SkillItem[]; name?: string };
async function operate(input: object, lock?: number): Promise<Result> {
    const proc = spawn("/usr/bin/python3", ["-I", helper], {
        cwd: "/",
        env: {},
        timeout: 10000,
        killSignal: "SIGKILL",
        stdio: ["pipe", "pipe", "ignore", ...(lock === undefined ? [] : [lock])],
    });
    proc.stdin!.on("error", () => {});
    const done = once(proc, "close");
    proc.stdin!.end(JSON.stringify(input));
    const [result, [code]] = await Promise.all([json(proc.stdout!) as Promise<Result>, done]);
    if (code !== 0 || !result.status) throw new ControlError(503);
    if (result.status !== 200) throw new ControlError(result.status);
    return result;
}

function location(scope: SkillScope, name: string) {
    return (scope === "user" ? "/skills/" : "/workspace/.agents/skills/") + name + "/SKILL.md";
}

export async function serveSkills(manager: ResourceManager, who: Access, value: unknown) {
    const command = skillRequest(value);
    if ("lease" in who && command.action !== "list") throw new ControlError(403);
    const { storage } = manager.options;
    const owner = await authorize(manager, who);
    const mutation = command.action === "install" || command.action === "remove";
    const source = command.action === "install" ? command.source : undefined;
    const local = source?.startsWith("/workspace/");
    const remote =
        source && !local && command.action === "install" ? await githubSkill(source, command.ref) : undefined;
    const user = await storage.userSkills(
        owner.tenantId,
        owner.userId,
        command.action === "install" && command.scope === "user",
    );
    const workspace = owner.receipt ? (await storage.volume(owner.workspaceId, owner.receipt)).path : undefined;
    if (!mutation) {
        if (!user && !workspace) return { items: [] };
        const { items } = await operate({ action: "list", workspace, user });
        return { items: items!.map((item) => ({ ...item, path: location(item.scope, item.name) })) };
    }
    if (
        (local && !workspace) ||
        (command.action === "remove" && !(command.scope === "user" ? user : workspace))
    )
        throw new ControlError(404);
    const publish = async (path?: string, lock?: number) => {
        const latest = await authorize(manager, who);
        if (
            latest.workspaceId !== owner.workspaceId ||
            latest.userId !== owner.userId ||
            latest.tenantId !== owner.tenantId
        )
            throw new ControlError(409);
        const { name } = await operate(
            {
                ...command,
                workspace: path,
                user,
                source: local ? source!.slice(11) : undefined,
                files: remote?.files,
            },
            lock,
        );
        return { name, scope: command.scope, path: location(command.scope, name!), commit: remote?.commit };
    };
    if (command.scope === "user") return publish(workspace);
    return manager.withUpload(owner, (volume, lock) => publish(volume.path, lock));
}
