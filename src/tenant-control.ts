import { randomUUID } from "node:crypto";
import { posix } from "node:path";
import type { Pool, PoolClient } from "pg";
import { inTransaction } from "./postgres.ts";
import type { SessionWakeNotifier } from "./session-wake-notifier.ts";
import type { AgentSettings } from "./turn-record.ts";

export class ControlError extends Error {
    readonly status: number;
    constructor(status: number) {
        super("Request refused");
        this.status = status;
    }
}

export function uuid(value: unknown): string {
    if (typeof value !== "string" || !/^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i.test(value))
        throw new ControlError(400);
    return value.toLowerCase();
}

function name(value: unknown) {
    if (typeof value !== "string" || !value.trim() || value.length > 128 || value.includes("\0"))
        throw new ControlError(400);
    return value.trim();
}

export async function createOrganization(pool: Pool, owner: string, label: string) {
    return inTransaction(pool, "write", async (db) => {
        const {
            rows: [row],
        } = await db.query<{ tenant_id: string }>(
            "INSERT INTO pma_platform.tenants(name) VALUES ($1) RETURNING tenant_id",
            [name(label)],
        );
        await db.query("INSERT INTO pma_platform.tenant_members(tenant_id,user_id,role) VALUES ($1,$2,'admin')", [
            row.tenant_id,
            uuid(owner),
        ]);
        return { tenantId: row.tenant_id };
    });
}

type Body = Record<string, unknown>;
type Actor = { tenantId: string; userId: string };
export type SessionDefaults = { agent: AgentSettings };

async function workspace(db: PoolClient, actor: Actor, input: Body) {
    const id = input.workspaceId === undefined ? null : uuid(input.workspaceId);
    const cwd = input.cwd === undefined ? "/workspace" : input.cwd;
    if (
        typeof cwd !== "string" ||
        cwd.includes("\0") ||
        cwd.length > 4096 ||
        !(cwd === "/workspace" || cwd.startsWith("/workspace/")) ||
        cwd.split("/").includes("..")
    )
        throw new ControlError(400);
    const {
        rows: [row],
    } = await db.query<{ workspace_id: string }>(
        `
        SELECT workspace_id FROM pma_platform.workspaces
        WHERE tenant_id=$1 AND assigned_user_id=$2 AND deleted_at IS NULL
          AND CASE WHEN $3::text IS NULL THEN name='Default' ELSE workspace_id=$3 END FOR SHARE
    `,
        [actor.tenantId, actor.userId, id],
    );
    if (!row) throw new ControlError(404);
    return { id: row.workspace_id, cwd: posix.normalize(cwd) };
}

async function ownSession(db: PoolClient, actor: Actor, sessionId: string) {
    const locked = await db.query(
        `
        SELECT FROM pma_platform.sessions s JOIN pma_platform.session_fencing f USING(session_id)
        WHERE s.session_id=$1 AND tenant_id=$2 AND assigned_user_id=$3 AND f.retired_at IS NULL
        FOR UPDATE OF f
    `,
        [sessionId, actor.tenantId, actor.userId],
    );
    if (!locked.rowCount) throw new ControlError(404);
    if ((await db.query("SELECT WHERE pma_platform.edit_pending($1)", [sessionId])).rowCount)
        throw new ControlError(409);
}

async function send(db: PoolClient, actor: Actor, sessionId: string, body: Body, initial: SessionDefaults | undefined) {
    const { mode, content } = body;
    if ((mode !== "steer" && mode !== "followUp") || typeof content !== "string" || !content.trim())
        throw new ControlError(400);
    const key = uuid(body.requestKey);
    const { tenantId, userId } = actor;
    const created =
        initial &&
        (
            await db.query(
                `INSERT INTO pma_platform.session_fencing(session_id)
        VALUES($1) ON CONFLICT DO NOTHING`,
                [sessionId],
            )
        ).rowCount;
    if (created && initial) {
        const w = await workspace(db, actor, body);
        await db.query(
            `INSERT INTO pma_platform.sessions
            (session_id,tenant_id,assigned_user_id,desired_agent,workspace_id,cwd)
            VALUES ($1,$2,$3,$4,$5,$6)`,
            [sessionId, tenantId, userId, initial.agent, w.id, w.cwd],
        );
    } else {
        await ownSession(db, actor, sessionId);
        if (initial) {
            const existing = await db.query(
                `SELECT FROM pma_platform.user_or_agent_messages
                WHERE session_id=$1 AND source='user' AND sender_id=$2 AND request_key=$3`,
                [sessionId, userId, key],
            );
            if (!existing.rowCount) throw new ControlError(409);
        }
    }
    const proposed = randomUUID();
    const {
        rows: [receipt],
    } = await db.query<{ id: string; opened: boolean }>(
        `
        SELECT (a.mail).id,a.opened FROM pma_platform.accept_mail($1,'user',$2,$3,$4,$5,$6) a
    `,
        [sessionId, userId, key, mode, JSON.stringify(content), proposed],
    );
    return { sessionId, messageId: receipt.id, notify: receipt.id === proposed, opened: receipt.opened };
}

export class TenantControl {
    private readonly pool: Pool;
    private readonly wake?: SessionWakeNotifier;
    private readonly defaults: SessionDefaults;

    constructor(pool: Pool, defaults: SessionDefaults, wake?: SessionWakeNotifier) {
        this.pool = pool;
        this.defaults = defaults;
        this.wake = wake;
    }

    async spaces(userId: string) {
        const { rows } = await this.pool.query(
            `
            SELECT t.tenant_id AS "tenantId",t.name,t.personal,m.role FROM pma_platform.tenant_members m
            JOIN pma_platform.tenants t USING(tenant_id) WHERE m.user_id=$1 AND m.disabled_at IS NULL
            ORDER BY t.personal DESC,t.tenant_id`,
            [userId],
        );
        return rows;
    }

    async request(actor: Actor, method: string, parts: string[], body: Body) {
        const { userId, tenantId } = actor;
        const response = await inTransaction(this.pool, "write", async (db) => {
            const {
                rows: [membership],
            } = await db.query<{ role: string; personal: boolean }>(
                `
                SELECT m.role,t.personal FROM pma_platform.tenant_members m JOIN pma_platform.tenants t USING(tenant_id)
                WHERE m.tenant_id=$1 AND m.user_id=$2 AND m.disabled_at IS NULL FOR SHARE OF m`,
                [tenantId, userId],
            );
            if (!membership) throw new ControlError(404);
            const [resource, target, operation] = parts;
            if (resource === "members" && method === "POST" && parts.length === 3) {
                if (membership.role !== "admin" || membership.personal) throw new ControlError(403);
                const member = uuid(target);
                if (member === userId) throw new ControlError(403);
                if (operation === "add") {
                    await db.query(
                        "INSERT INTO pma_platform.tenant_members(tenant_id,user_id,role) VALUES ($1,$2,'member') ON CONFLICT DO NOTHING",
                        [tenantId, member],
                    );
                } else if (operation === "disable" || operation === "enable") {
                    const count = await db.query(
                        `UPDATE pma_platform.tenant_members
                        SET disabled_at=CASE WHEN $3 THEN coalesce(disabled_at,now()) ELSE NULL END
                        WHERE tenant_id=$1 AND user_id=$2 AND role='member'`,
                        [tenantId, member, operation === "disable"],
                    );
                    if (!count.rowCount) throw new ControlError(404);
                } else throw new ControlError(404);
                return { ok: true };
            }
            if (resource === "workspaces" && method === "POST" && operation === "delete" && parts.length === 3) {
                const result = await db.query(
                    `UPDATE pma_platform.workspaces SET deleted_at=coalesce(deleted_at,clock_timestamp())
                     WHERE tenant_id=$1 AND assigned_user_id=$2 AND workspace_id=$3 AND name<>'Default'`,
                    [tenantId, userId, uuid(target)],
                );
                if (!result.rowCount) throw new ControlError(404);
                return { ok:true };
            }
            if (resource === "workspaces" && parts.length === 1) {
                if (method === "GET")
                    return (
                        await db.query(
                            `SELECT workspace_id AS "workspaceId",name FROM pma_platform.workspaces
                    WHERE tenant_id=$1 AND assigned_user_id=$2 AND deleted_at IS NULL ORDER BY created_at,workspace_id`,
                            [tenantId, userId],
                        )
                    ).rows;
                if (method === "POST")
                    return (
                        await db.query(
                            `INSERT INTO pma_platform.workspaces(tenant_id,assigned_user_id,name)
                    VALUES($1,$2,$3) RETURNING workspace_id AS "workspaceId",name`,
                            [tenantId, userId, name(body.name)],
                        )
                    ).rows[0];
            }
            if (resource !== "sessions") throw new ControlError(404);
            if (method === "GET" && parts.length === 1) {
                return (
                    await db.query(
                        `SELECT s.session_id AS "sessionId",s.workspace_id AS "workspaceId",s.cwd,s.auto_wake_paused AS paused,
                    t.id AS "turnId",t.state FROM pma_platform.sessions s LEFT JOIN pma_platform.turns t
                    ON t.session_id=s.session_id AND t.state<>'completed' WHERE s.tenant_id=$1 AND s.assigned_user_id=$2
                    ORDER BY s.session_id`,
                        [tenantId, userId],
                    )
                ).rows;
            }
            if (method !== "POST") throw new ControlError(404);
            if (parts.length === 1) return send(db, actor, uuid(body.sessionId), body, this.defaults);
            if (parts.length !== 3) throw new ControlError(404);
            const sessionId = uuid(target);
            if (operation === "messages") return send(db, actor, sessionId, body, undefined);
            await ownSession(db, actor, sessionId);
            if (operation === "workspace") {
                const w = await workspace(db, actor, body);
                await db.query("UPDATE pma_platform.sessions SET workspace_id=$2,cwd=$3 WHERE session_id=$1", [
                    sessionId,
                    w.id,
                    w.cwd,
                ]);
                return { workspaceId: w.id, cwd: w.cwd };
            }
            if (operation === "stop" || operation === "continue") {
                const fn = operation === "stop" ? "request_turn_stop" : "continue_after_stop";
                return (await db.query(`SELECT pma_platform.${fn}($1,$2) AS status`, [sessionId, uuid(body.turnId)]))
                    .rows[0];
            }
            throw new ControlError(404);
        });
        if (response.notify !== undefined) {
            if (response.notify) this.wake?.markDirty(response.opened ? undefined : { sessionId: response.sessionId });
            return { sessionId: response.sessionId, messageId: response.messageId };
        }
        return response;
    }
}
