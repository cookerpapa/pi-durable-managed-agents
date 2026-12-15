import { spawn } from "node:child_process";
import { once } from "node:events";
import { fileURLToPath } from "node:url";
import { json } from "node:stream/consumers";
import type { ResourceManager } from "./resource-manager.ts";
import { ControlError } from "./tenant-control.ts";
import { workspaceAccess, type Access } from "./workspace-access.ts";
import { githubSkill, skillRequest, type SkillItem, type SkillScope } from "./skill-source.ts";

const helper = fileURLToPath(new URL("./skill-files.py", import.meta.url));
async function authorize(manager: ResourceManager, who: Access) {
    const member = await workspaceAccess(manager.options.pool, who);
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
