import { randomUUID } from "node:crypto";
import { posix } from "node:path";
import type { EntryId } from "@earendil-works/pi-durable";
import { forkInTransaction, HistoryConflict } from "./branch-history.ts";
import { editInTransaction } from "./history-edits.ts";
import { PlatformMailbox } from "./platform-mailbox.ts";
import type { Pool, PoolClient } from "pg";
import { inTransaction } from "./postgres.ts";
import { membersCommitted, type SessionWakeNotifier } from "./session-wake-notifier.ts";
import type { AgentSettings } from "./turn-record.ts";
import { manageSchedule } from "./schedules.ts";
import { changeSettings, type SessionDefaults } from "./agent-settings.ts";
import { userInstructions } from "./agent-harness.ts";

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
        await db.query(
            "INSERT INTO pma_platform.tenant_members(tenant_id,user_id,role) VALUES ($1,$2,'admin')",
            [row.tenant_id, uuid(owner)],
        );
        return { tenantId: row.tenant_id };
    });
}

type Body = Record<string, unknown>;
type Actor = { tenantId: string; userId: string };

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
    // Read the choice after obtaining the Session lock, including when another tab just changed it.
    const { rows: [choice] } = await db.query<{ workspaceId: string; cwd: string; editing: boolean }>(
        'SELECT workspace_id AS "workspaceId",cwd,pma_platform.edit_pending($1) AS editing FROM pma_platform.sessions WHERE session_id=$1',
        [sessionId],
    );
    if (!choice) throw new ControlError(404);
    if (choice.editing) throw new ControlError(409);
    return choice;
}

async function send(
    db: PoolClient,
    actor: Actor,
    sessionId: string,
    body: Body,
    initial: SessionDefaults | undefined,
) {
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
        const agent =
            body.agent === undefined ? initial.agent : changeSettings(initial.agent, body.agent, initial);
        if (!agent) throw new ControlError(400);
        const w = await workspace(db, actor, body);
        await db.query(
            `INSERT INTO pma_platform.sessions
            (session_id,tenant_id,assigned_user_id,desired_agent,workspace_id,cwd)
            VALUES ($1,$2,$3,$4,$5,$6)`,
            [sessionId, tenantId, userId, agent, w.id, w.cwd],
        );
    } else {
        const current = await ownSession(db, actor, sessionId);
        const stale = (body.workspaceId !== undefined && body.workspaceId !== current.workspaceId) ||
            (body.cwd !== undefined && body.cwd !== current.cwd);
        if (initial || stale) {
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
        SELECT (a.mail).id,a.opened
        FROM pma_platform.accept_mail($1,'user',$2,$3,$4,$5,$6) a
    `,
        [sessionId, userId, key, mode, JSON.stringify(content), proposed],
    );
    return { sessionId, messageId: receipt.id, notify: receipt.id === proposed, opened: receipt.opened };
}

async function readAgent(db: PoolClient, actor: Actor, id: string) {
    const {
        rows: [row],
    } = await db.query<{ desired_agent: AgentSettings; child: boolean }>(
        `SELECT s.desired_agent, a.child_session_id IS NOT NULL AS child
         FROM pma_platform.sessions s LEFT JOIN pma_platform.agent_links a ON a.child_session_id=s.session_id
         WHERE s.session_id=$1 AND s.tenant_id=$2 AND s.assigned_user_id=$3`,
        [id, actor.tenantId, actor.userId],
    );
    if (!row) throw new ControlError(404);
    const agent = row.desired_agent;
    return row.child ? { ...agent, instructions: userInstructions(agent.instructions) || undefined } : agent;
}

function publicAgent(agent: AgentSettings) {
    return {
        modelId: agent.model.modelId,
        thinkingLevel: agent.thinkingLevel ?? "off",
        instructions: agent.instructions ?? "",
    };
}

async function sessionList(db: PoolClient, actor: Actor, member?: string) {
    const { rows } = await db.query(
        `
        SELECT s.session_id AS "sessionId",s.workspace_id AS "workspaceId",s.cwd,s.auto_wake_paused AS paused,
            t.id AS "turnId",t.state, a.name AS "agentName",a.parent_session_id AS "parentSessionId",
            coalesce(a.root_session_id,s.session_id) AS "rootSessionId",
            (SELECT CASE WHEN strpos(m.content,'\\u')>0 THEN m.content
                         WHEN left(m.content,1)='"' THEN to_json(left(m.content::json #>> '{}',192))::text END
                FROM pma_platform.user_or_agent_messages m WHERE m.session_id=s.session_id
                AND m.source='user' AND m.content IS NOT NULL AND m.state<>'withdrawn'
                ORDER BY m.created_at,m.id LIMIT 1) AS first_mail,
            (SELECT m.created_at FROM pma_platform.user_or_agent_messages m WHERE m.session_id=s.session_id
                AND m.source='user' AND m.content IS NOT NULL AND m.state<>'withdrawn'
                ORDER BY m.created_at DESC,m.id DESC LIMIT 1) AS "lastActiveAt"
        FROM pma_platform.sessions s
        LEFT JOIN pma_platform.turns t ON t.session_id=s.session_id AND t.state IN ('queued','running','sleeping')
        LEFT JOIN pma_platform.agent_links a ON a.child_session_id=s.session_id
        WHERE s.tenant_id=$1 AND s.assigned_user_id=$2
        ${member ? `AND s.session_id IN (
            WITH family AS (
                SELECT coalesce(l.root_session_id,p.session_id) AS root
                FROM pma_platform.sessions p LEFT JOIN pma_platform.agent_links l ON l.child_session_id=p.session_id
                WHERE p.session_id=$3 AND p.tenant_id=$1 AND p.assigned_user_id=$2
            )
            SELECT root FROM family UNION ALL
            SELECT child_session_id FROM pma_platform.agent_links JOIN family ON root_session_id=root
        )` : ""}
        ORDER BY "lastActiveAt" DESC NULLS LAST,s.session_id`,
        member ? [actor.tenantId, actor.userId, member] : [actor.tenantId, actor.userId],
    );
    if (member && !rows.length) throw new ControlError(404);
    return rows.map(({ first_mail, ...row }) => {
        const first = first_mail && JSON.parse(first_mail);
        const title =
            row.agentName ||
            (typeof first === "string" && first.slice(0, 192).replace(/\s+/g, " ").trim()) ||
            "";
        return { ...row, title: [...title].slice(0, 96).join("") };
    });
}

async function editMail(
    db: PoolClient,
    mailbox: PlatformMailbox,
    sessionId: string,
    userId: string,
    body: Body,
) {
    if (body.action === "returned") {
        if (!Array.isArray(body.ids)) throw new ControlError(400);
        const { rows } = await db.query(
            `
            SELECT content FROM pma_platform.user_or_agent_messages
            WHERE session_id=$1 AND sender_id=$2 AND source='user' AND state='withdrawn'
                AND id=ANY($3::uuid[]) AND content IS NOT NULL ORDER BY position`,
            [sessionId, userId, body.ids.map(uuid)],
        );
        return { returned: rows.map((row) => JSON.parse(row.content)) };
    }
    const target = { sessionId },
        id = uuid(body.messageId);
    let status, content;
    if (body.action === "withdraw") {
        ({ status, content } = await mailbox.withdrawUser(target, userId, id, db));
    } else if (body.action === "mode" && (body.mode === "steer" || body.mode === "followUp")) {
        status = await mailbox.changeUserMode(target, userId, id, body.mode, db);
    } else if (body.action === "move" && (body.position === "before" || body.position === "after")) {
        status = await mailbox.moveUser(
            target,
            userId,
            {
                id,
                relativeTo: uuid(body.relativeTo),
                position: body.position,
            },
            db,
        );
    } else throw new ControlError(400);
    if (status === "unavailable") throw new ControlError(404);
    if (status === "not_pending") throw new ControlError(409);
    await db.query("SELECT pg_notify('pma_session_changed',$1)", [sessionId]);
    return { status, content };
}

async function historyAction(
    db: PoolClient,
    actor: Actor,
    sessionId: string,
    operation: "fork" | "prune",
    body: Body,
) {
    const position = body.position;
    if (typeof position !== "number" || !Number.isSafeInteger(position) || position < 1)
        throw new ControlError(400);
    const through = position as EntryId;
    const owned = async (ids: string[]) => {
        const result = await db.query(
            "SELECT FROM pma_platform.sessions WHERE session_id=ANY($1) AND tenant_id=$2 AND assigned_user_id=$3",
            [ids, actor.tenantId, actor.userId],
        );
        if (result.rowCount !== ids.length) throw new ControlError(404);
    };
    try {
        if (operation === "fork") {
            await ownSession(db, actor, sessionId);
            const agent = await readAgent(db, actor, sessionId);
            const fork = await forkInTransaction(db, sessionId, through, uuid(body.sessionId), agent);
            await owned([fork]);
            return { sessionId: fork };
        }
        if (typeof body.revision !== "string" || !body.revision) throw new ControlError(400);
        await owned([sessionId]);
        const result = await editInTransaction(
            db,
            sessionId,
            {
                kind: "prune",
                through,
                requestId: uuid(body.requestKey),
                version: body.revision,
            },
            async (ids) => {
                await owned(ids);
            },
        );
        if (result.state === "stale") throw new ControlError(409);
        if (result.state === "pending")
            await db.query("SELECT pg_notify('pma_session_changed',$1)", [sessionId]);
        return result;
    } catch (error) {
        if (error instanceof HistoryConflict) throw new ControlError(409);
        throw error;
    }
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
            if (
                resource === "workspaces" &&
                method === "POST" &&
                operation === "delete" &&
                parts.length === 3
            ) {
                // Take Session locks before the workspace lock, in the same order as tool admission.
                await db.query(
                    `SELECT pma_platform.request_turn_stop(s.session_id,t.id)
                     FROM pma_platform.sessions s JOIN pma_platform.turns t USING (session_id)
                     WHERE s.tenant_id=$1 AND s.assigned_user_id=$2 AND s.workspace_id=$3
                       AND t.state IN ('queued','running','sleeping') AND t.workspace_snapshot->>'workspaceId'=$3
                     ORDER BY s.session_id`,
                    [tenantId, userId, uuid(target)],
                );
                const result = await db.query(
                    `UPDATE pma_platform.workspaces SET deleted_at=coalesce(deleted_at,clock_timestamp())
                     WHERE tenant_id=$1 AND assigned_user_id=$2 AND workspace_id=$3 AND name<>'Default'`,
                    [tenantId, userId, uuid(target)],
                );
                if (!result.rowCount) throw new ControlError(404);
                await db.query(
                    "SELECT pg_notify('pma_session_changed',session_id::text) FROM pma_platform.sessions WHERE workspace_id=$1",
                    [uuid(target)],
                );
                return { ok: true };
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
            if (parts.length === 3 && operation === "schedules") {
                const session = uuid(target);
                await ownSession(db, actor, session);
                return manageSchedule(db, session, method === "GET" ? { action: "list" } : body);
            }
            if (method === "GET" && parts.length === 1) return sessionList(db, actor);
            if (method === "GET" && parts.length === 3 && operation === "family")
                return sessionList(db, actor, uuid(target));
            if (method === "GET" && parts.length === 3 && operation === "agent")
                return publicAgent(await readAgent(db, actor, uuid(target)));
            if (method !== "POST") throw new ControlError(404);
            if (parts.length === 1) return send(db, actor, uuid(body.sessionId), body, this.defaults);
            if (parts.length !== 3) throw new ControlError(404);
            const sessionId = uuid(target);
            if (operation === "messages") {
                if (body.agent !== undefined) throw new ControlError(400);
                return send(db, actor, sessionId, body, undefined);
            }
            if (operation === "fork" || operation === "prune")
                return historyAction(db, actor, sessionId, operation, body);
            await ownSession(db, actor, sessionId);
            if (operation === "agent") {
                const agent = changeSettings(await readAgent(db, actor, sessionId), body, this.defaults);
                if (!agent) throw new ControlError(400);
                const result = await db.query(
                    "UPDATE pma_platform.sessions SET desired_agent=$2 WHERE session_id=$1 AND desired_agent IS DISTINCT FROM $2",
                    [sessionId, agent],
                );
                if (result.rowCount) await db.query("SELECT pg_notify('pma_session_changed',$1)", [sessionId]);
                return publicAgent(agent);
            }
            if (operation === "mail")
                return editMail(db, new PlatformMailbox(this.pool), sessionId, userId, body);
            if (operation === "workspace") {
                const w = await workspace(db, actor, body);
                await db.query("UPDATE pma_platform.sessions SET workspace_id=$2,cwd=$3 WHERE session_id=$1", [
                    sessionId,
                    w.id,
                    w.cwd,
                ]);
                await db.query("SELECT pg_notify('pma_session_changed',$1)", [sessionId]);
                return { workspaceId: w.id, cwd: w.cwd };
            }
            if (operation === "stop" || operation === "continue") {
                const fn = operation === "stop" ? "request_turn_stop" : "continue_after_stop";
                return (
                    await db.query(`SELECT pma_platform.${fn}($1,$2) AS status`, [sessionId, uuid(body.turnId)])
                ).rows[0];
            }
            throw new ControlError(404);
        });
        if (parts[2] === "mail" && body.action === "mode" && response.status === "updated")
            this.wake?.markDirty({ sessionId: parts[1] });
        if (response.notify !== undefined) {
            if (response.notify) {
                if (response.opened) {
                    this.wake?.markDirty();
                    membersCommitted(this.pool, this.wake, [response.sessionId]);
                } else this.wake?.markUserMail(response.sessionId);
            }
            return { sessionId: response.sessionId, messageId: response.messageId };
        }
        return response;
    }
}
