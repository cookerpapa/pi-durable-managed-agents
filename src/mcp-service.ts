import { createCipheriv, createDecipheriv, randomBytes, randomUUID } from "node:crypto";
import { createMcpToolName } from "@earendil-works/pi-mcp";
import type { Pool } from "pg";
import { inTransaction } from "./postgres.ts";
import type { FileAccess } from "./file-transfer.ts";
import { mcpEndpoint, type McpRemote, type McpTool } from "./mcp-remote.ts";
import type { SessionLease } from "./session-leases.ts";
import { ControlError, uuid } from "./tenant-control.ts";
import type { ToolCommand } from "./tool-executor.ts";
import type { ReplyAddress } from "./tool-replies.ts";
import { workspaceAccess } from "./workspace-access.ts";

type Connection = {
    id: string;
    name: string;
    endpoint: string;
    credential: Buffer | null;
    tools: McpTool[];
};
type Grant = Connection & { revision: string };
type Owner = Pick<FileAccess, "tenantId" | "userId">;
export type McpSettings = { key: Buffer; remote: McpRemote };

function aad(owner: Owner, id: string, endpoint: string) {
    return Buffer.from(JSON.stringify([owner.tenantId, owner.userId, id, endpoint]));
}

function encrypt(key: Buffer, token: string, identity: Buffer) {
    if (!token) return null;
    const nonce = randomBytes(12);
    const cipher = createCipheriv("aes-256-gcm", key, nonce);
    cipher.setAAD(identity);
    return Buffer.concat([nonce, cipher.update(token), cipher.final(), cipher.getAuthTag()]);
}

function target(key: Buffer, owner: Owner, { id, endpoint, credential }: Connection) {
    if (!credential) return { endpoint, token: "" };
    const cipher = createDecipheriv("aes-256-gcm", key, credential.subarray(0, 12));
    cipher.setAAD(aad(owner, id, endpoint));
    cipher.setAuthTag(credential.subarray(-16));
    return {
        endpoint,
        token: Buffer.concat([cipher.update(credential.subarray(12, -16)), cipher.final()]).toString(),
    };
}

function offered(grant: Pick<Grant, "name" | "revision" | "tools">) {
    const names = new Set<string>();
    const prefix = grant.name + "_" + grant.revision.replaceAll("-", "").slice(0, 20);
    return grant.tools.map((tool) => {
        const name = createMcpToolName(prefix, tool.name, (n) => names.has(n));
        if (names.has(name)) throw Error("Ambiguous MCP tool");
        names.add(name);
        return { ...tool, name };
    });
}

export function mcpService(pool: Pool, { key, remote }: McpSettings) {
    if (key.length !== 32) throw Error("MCP needs a dedicated 32-byte encryption key");
    async function manage(viewer: FileAccess, command: Record<string, unknown>) {
        if (!command || typeof command !== "object") throw new ControlError(400);
        const { tenantId, userId, workspaceId } = await workspaceAccess(pool, { viewer });
        const owner = { tenantId, userId };
        const { action, name, token = "" } = command;
        const actor = [tenantId, userId];
        const id = action === "add" ? randomUUID() : action === "list" ? undefined : uuid(command.id);
        let fresh: McpTool[] | undefined;
        let endpoint: string | undefined;
        if (action === "add" || action === "refresh") {
            if (typeof token !== "string" || (token && !/^[\x21-\x7e]{1,4096}$/.test(token)))
                throw new ControlError(400);
            let dest;
            if (action === "add") {
                if (typeof name !== "string" || !/^[a-z][a-z0-9_]{0,19}$/.test(name))
                    throw new ControlError(400);
                endpoint = mcpEndpoint(command.endpoint);
                dest = { endpoint, token };
            } else {
                const {
                    rows: [row],
                } = await pool.query<Connection>(
                    "SELECT id,endpoint,credential FROM pma_platform.mcp_connections WHERE tenant_id=$1 AND user_id=$2 AND id=$3",
                    [...actor, id],
                );
                if (!row) throw new ControlError(404);
                dest = target(key, owner, row);
            }
            try {
                fresh = await remote.list(dest);
            } catch (e) {
                throw e instanceof ControlError ? e : new ControlError(502);
            }
        }
        if (action !== "list")
            await inTransaction(pool, "write", async (db) => {
                await workspaceAccess(db, { viewer });
                if (action === "add") {
                    const saved = await db.query(
                        `INSERT INTO pma_platform.mcp_connections
                    (tenant_id,user_id,id,name,endpoint,credential,tools) VALUES($1,$2,$3,$4,$5,$6,$7)
                    ON CONFLICT (tenant_id,user_id,name) DO NOTHING`,
                        [
                            ...actor,
                            id,
                            name,
                            endpoint,
                            encrypt(key, token as string, aad(owner, id!, endpoint!)),
                            JSON.stringify(fresh),
                        ],
                    );
                    if (!saved.rowCount) throw new ControlError(409);
                    return;
                }
                if (
                    !(
                        await db.query(
                            "SELECT FROM pma_platform.mcp_connections WHERE tenant_id=$1 AND user_id=$2 AND id=$3 FOR UPDATE",
                            [...actor, id],
                        )
                    ).rowCount
                )
                    throw new ControlError(404);
                switch (action) {
                    case "grant":
                        await db.query(
                            "INSERT INTO pma_platform.mcp_grants(workspace_id,connection_id) VALUES($1,$2) ON CONFLICT DO NOTHING",
                            [workspaceId, id],
                        );
                        break;
                    case "revoke":
                        await db.query(
                            "DELETE FROM pma_platform.mcp_grants WHERE workspace_id=$1 AND connection_id=$2",
                            [workspaceId, id],
                        );
                        break;
                    case "delete":
                        await db.query("DELETE FROM pma_platform.mcp_connections WHERE id=$1", [id]);
                        break;
                    case "refresh":
                        if (
                            (
                                await db.query(
                                    "UPDATE pma_platform.mcp_connections SET tools=$2 WHERE id=$1 AND tools<>$2::jsonb",
                                    [id, JSON.stringify(fresh)],
                                )
                            ).rowCount
                        )
                            await db.query(
                                "UPDATE pma_platform.mcp_grants SET revision=gen_random_uuid() WHERE connection_id=$1",
                                [id],
                            );
                        break;
                    default:
                        throw new ControlError(400);
                }
            });
        const { rows } = await pool.query(
            `
            SELECT c.id,c.name,c.endpoint,(c.credential IS NOT NULL) AS authenticated,
              ARRAY(SELECT tool->>'name' FROM jsonb_array_elements(c.tools) tool) AS tools,
              EXISTS (SELECT FROM pma_platform.mcp_grants g WHERE g.connection_id=c.id AND g.workspace_id=$3) AS enabled
            FROM pma_platform.mcp_connections c WHERE c.tenant_id=$1 AND c.user_id=$2 ORDER BY c.name`,
            [...actor, workspaceId],
        );
        return { connections: rows };
    }

    async function catalog(lease: SessionLease) {
        const owner = await workspaceAccess(pool, { lease });
        const { rows } = await pool.query<Grant>(
            `
            SELECT c.name,c.tools,g.revision FROM pma_platform.mcp_grants g
            JOIN pma_platform.mcp_connections c ON g.connection_id=c.id
            WHERE g.workspace_id=$1 AND c.tenant_id=$2 AND c.user_id=$3 ORDER BY c.name`,
            [owner.workspaceId, owner.tenantId, owner.userId],
        );
        return { items: rows.flatMap(offered) };
    }

    async function call(job: ReplyAddress, command: ToolCommand) {
        const refused = {
            text: "MCP connection changed or unavailable. No tool request sent.",
            isError: true,
        };
        const owner = await workspaceAccess(pool, { job });
        const {
            rows: [grant],
        } = await pool.query<Grant>(
            `
            SELECT c.*,g.revision FROM pma_platform.mcp_grants g
            JOIN pma_platform.mcp_connections c ON g.connection_id=c.id
            WHERE g.workspace_id=$1 AND c.tenant_id=$2 AND c.user_id=$3 AND
              starts_with($4, 'mcp__'||c.name||'_'||left(replace(g.revision::text,'-',''),20)||'__')`,
            [owner.workspaceId, owner.tenantId, owner.userId, command.name],
        );
        if (!grant) return refused;
        const index = offered(grant).findIndex((t) => t.name === command.name);
        if (index === -1) return refused;
        return remote.call(
            target(key, owner, grant),
            grant.tools[index].name,
            command.arguments,
            job.deadline!,
            async () => {
                const latest = await workspaceAccess(pool, { job });
                return (
                    latest.workspaceId === owner.workspaceId &&
                    !!(
                        await pool.query(
                            "SELECT FROM pma_platform.mcp_grants WHERE workspace_id=$1 AND connection_id=$2 AND revision=$3",
                            [owner.workspaceId, grant.id, grant.revision],
                        )
                    ).rowCount
                );
            },
        );
    }
    return { manage, catalog, call };
}
