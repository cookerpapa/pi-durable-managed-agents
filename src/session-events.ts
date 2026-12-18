import type { ServerResponse } from "node:http";
import { Client, type Pool } from "pg";
import { ControlError } from "./tenant-control.ts";
import { LiveSessions, type LiveAccess } from "./live-session.ts";

type Access = { tenantId: string; userId: string; loginId: string; expiresAt: number };
type State = {
    sessionId: string;
    leaseId: string | null;
    agent: { modelId: string; thinkingLevel: string };
    workspace: { workspaceId: string; name: string | null; cwd: string };
    state: "idle" | "queued" | "running" | "sleeping";
    paused: boolean;
    stopRequested: boolean;
    control: { action: "stop" | "continue" | "mail"; target: string } | null;
};
type Read = { sessionId: string; messageId: string; entryId: number };
type Viewer = {
    access: Access;
    res: ServerResponse;
    initial?: Map<string, Read>;
    replayed?: Set<string>;
    dirty: boolean;
    previous?: string;
    lease?: string | null;
    transcript: boolean;
    watchMail?: boolean;
};

const stateQuery = `
    SELECT s.session_id AS "sessionId", coalesce(t.state,'idle') AS state,
           CASE WHEN t.lease_until>clock_timestamp() THEN t.lease_id END AS "leaseId",
           json_build_object('workspaceId',s.workspace_id,'name',w.name,'cwd',s.cwd) AS workspace,
           json_build_object('modelId',s.desired_agent#>>'{model,modelId}',
               'thinkingLevel',coalesce(s.desired_agent->>'thinkingLevel','off')) AS agent,
           s.auto_wake_paused AS paused, coalesce(t.stop_requested,false) AS "stopRequested",
           CASE WHEN NOT t.stop_requested THEN json_build_object('action','stop','target',t.id)
                WHEN t.id IS NULL AND s.auto_wake_paused THEN (
                    SELECT json_build_object('action',action,'target',stopped_turn)
                    FROM pma_platform.continuation_offer(s.session_id) WHERE action IS NOT NULL
                ) END AS control
    FROM pma_platform.sessions s
    JOIN pma_platform.tenant_members m ON m.tenant_id=s.tenant_id AND m.user_id=s.assigned_user_id
    LEFT JOIN pma_platform.workspaces w ON w.workspace_id=s.workspace_id AND w.deleted_at IS NULL
    LEFT JOIN pma_platform.turns t ON t.session_id=s.session_id AND t.state IN ('queued','running','sleeping')
    WHERE s.session_id=ANY($1::uuid[]) AND m.disabled_at IS NULL`;

function write(viewer: Viewer, frame: string) {
    const { res, access } = viewer;
    if (res.destroyed || res.writableEnded) return;
    if (Date.now() >= access.expiresAt) return res.end();
    if (res.writableLength > 8 * 1024 * 1024) return res.destroy();
    res.write(frame);
}

function state(viewer: Viewer, { sessionId, state, paused, stopRequested, agent, workspace, control, leaseId }: State) {
    const rebind = viewer.lease !== leaseId;
    viewer.lease = leaseId;
    viewer.watchMail = viewer.transcript && state !== "idle";
    const data = JSON.stringify({
        sessionId,
        state,
        paused,
        stopRequested,
        control: viewer.transcript ? control : undefined,
        agent: viewer.transcript ? agent : undefined,
        workspace: viewer.transcript ? workspace : undefined,
    });
    if (viewer.previous === data) return rebind;
    viewer.previous = data;
    write(viewer, `event: session.state\ndata: ${data}\n\n`);
    return true;
}

function read(viewer: Viewer, value: Read) {
    if (viewer.replayed?.delete(value.messageId)) return;
    if (viewer.initial) {
        viewer.initial.set(value.messageId, value);
        if (viewer.initial.size > 256) viewer.res.destroy();
    } else {
        write(viewer, `event: mail.read\ndata: ${JSON.stringify(value)}\n\n`);
    }
}

export class SessionEvents {
    private readonly pool: Pool;
    private readonly live: LiveSessions;
    private readonly viewers = new Map<string, Set<Viewer>>();
    private readonly families = new Map<string, Set<Viewer>>();
    private readonly activeFamily = new Map<string, string>();
    private readonly pendingFamilies = new Set<string>();
    private readonly dirty = new Map<string, boolean>();
    private listener?: { client: Client; ready: Promise<unknown> };
    private refreshing = false;
    private closed = false;
    private repairing?: Promise<void>;
    private readonly heartbeat = setInterval(() => {
        const viewed: [string, string][] = [];
        for (const [id, group] of this.viewers) {
            this.queueState(id, false);
            let sender: string | undefined;
            for (const viewer of group) {
                if (viewer.initial) continue;
                write(viewer, ": keep-alive\n\n");
                if (viewer.watchMail && !viewer.res.destroyed && !viewer.res.writableEnded)
                    sender = viewer.access.userId;
            }
            if (sender) viewed.push([id, sender]);
        }
        if (this.families.size && !this.repairing) {
            const repairs = [this.reconcileFamilies()];
            if (viewed.length) repairs.push(this.live.reconcileMail(viewed));
            this.repairing = Promise.allSettled(repairs).then(() => { this.repairing = undefined; });
        }
    }, 15_000).unref();

    constructor(pool: Pool, access?: LiveAccess) {
        this.pool = pool;
        this.live = new LiveSessions(pool, access);
    }

    private listen() {
        if (this.closed) throw new ControlError(503);
        if (this.listener) return this.listener;
        const options = this.pool.options;
        const client = new Client({
            ...options,
            password: options.password,
            application_name: "pma-session-events",
            connectionTimeoutMillis: 3000,
            query_timeout: 5000,
            keepAlive: true,
        });
        const lost = () => {
            if (this.listener?.client !== client) return;
            this.listener = undefined;
            this.disconnect();
            void client.end().catch(() => {});
        };
        client.on("error", lost);
        client.once("end", lost);
        client.on("notification", ({ channel, payload }) => {
            if (!payload || this.listener?.client !== client) return;
            if (channel === "pma_schedule_changed") {
                for (const viewer of this.viewers.get(payload) ?? []) {
                    if (viewer.transcript && !viewer.initial)
                        write(viewer, "event: schedules.changed\ndata: {}\n\n");
                }
                return;
            }
            if (channel === "pma_session_changed") {
                const [id, root] = payload.split(":");
                this.changed(id);
                if (root && this.families.has(root)) this.familyChanged(root);
            }
            if (channel === "pma_stream_revoked") this.disconnect(payload);
            if (channel !== "pma_mail_read") return;
            let receipt: Read;
            try {
                receipt = JSON.parse(payload);
            } catch {
                return;
            }
            if (!receipt || typeof receipt.messageId !== "string" || !Number.isSafeInteger(receipt.entryId))
                return;
            const { sessionId, messageId, entryId } = receipt;
            const group = this.viewers.get(sessionId);
            if (group) for (const viewer of group) read(viewer, { sessionId, messageId, entryId });
            this.live.placed(sessionId, messageId);
        });
        const ready = client
            .connect()
            .then(() =>
                client.query("LISTEN pma_mail_read; LISTEN pma_session_changed; LISTEN pma_schedule_changed; LISTEN pma_stream_revoked"),
            )
            .catch((error) => {
                lost();
                throw error;
            });
        return (this.listener = { client, ready });
    }

    async subscribe(
        res: ServerResponse,
        access: Access,
        sessionId: string,
        pending: string[],
        transcript: boolean,
    ) {
        const listener = this.listen();
        await listener.ready;
        if (this.listener !== listener) throw new ControlError(503);
        if (res.destroyed) return;
        const initial = new Map<string, Read>();
        const viewer: Viewer = { access, res, initial, dirty: false, transcript };
        const group = this.viewers.get(sessionId) ?? new Set<Viewer>();
        this.viewers.set(sessionId, group);
        group.add(viewer);
        let family: string | undefined;
        const remove = () => {
            if (family) {
                const subscribers = this.families.get(family);
                subscribers?.delete(viewer);
                if (!subscribers?.size) {
                    this.families.delete(family);
                    this.activeFamily.delete(family);
                }
            }
            group.delete(viewer);
            if (!group.size && this.viewers.get(sessionId) === group) this.viewers.delete(sessionId);
        };
        res.once("close", remove);
        try {
            // LISTEN and register first. A receipt racing the snapshot can arrive by both paths.
            const {
                rows: [snapshot],
            } = await this.pool.query<State & { reads: Read[] | null; root: string }>(
                `
                WITH allowed AS (${stateQuery}
                  AND s.tenant_id=$2 AND s.assigned_user_id=$3 AND EXISTS (
                    SELECT FROM pma_auth.session l WHERE l.id=$4 AND l."userId"=$3 AND l."expiresAt">clock_timestamp()))
                SELECT allowed.*, coalesce((SELECT root_session_id FROM pma_platform.agent_links
                    WHERE child_session_id=allowed."sessionId"),allowed."sessionId") AS root, (
                    SELECT json_agg(json_build_object('sessionId',m.session_id,'messageId',m.id,
                               'entryId',pma_platform.mail_entry_id(r.record)))
                    FROM pma_platform.user_or_agent_messages m JOIN pi_durable.submissions r
                      ON r.session_id=m.session_id AND r.conversation_id=1
                      AND r.request_id=to_json('platform-mail:'||m.id::text)::text
                    WHERE m.session_id=allowed."sessionId" AND m.source='user' AND m.sender_id=$3::uuid::text
                      AND m.id=ANY($5::uuid[]) AND m.content IS NOT NULL AND m.state='handed_off'
                ) AS reads FROM allowed
            `,
                [[sessionId], access.tenantId, access.userId, access.loginId, pending],
            );
            if (res.writableEnded || res.destroyed) return;
            if (!snapshot) throw new ControlError(404);
            const { reads, root, ...current } = snapshot;
            if (transcript) {
                family = root;
                const subscribers = this.families.get(root) ?? new Set<Viewer>();
                subscribers.add(viewer);
                this.families.set(root, subscribers);
            }
            for (const receipt of reads ?? [])
                if (receipt.entryId != null) initial.set(receipt.messageId, receipt);
            res.writeHead(200, {
                "Content-Type": "text/event-stream; charset=utf-8",
                "Cache-Control": "no-store, no-transform",
                "X-Accel-Buffering": "no",
            });
            viewer.initial = undefined;
            state(viewer, current);
            for (const receipt of initial.values()) read(viewer, receipt);
            if (reads?.length) viewer.replayed = new Set(initial.keys());
            if (transcript && !res.destroyed && !res.writableEnded) {
                const detach = this.live.subscribe(
                    access,
                    sessionId,
                    current.leaseId,
                    (frame) => write(viewer, frame),
                    () => {
                        for (const peer of group) peer.res.end();
                    },
                );
                res.once("close", detach);
            }
            if (viewer.dirty) this.changed(sessionId);
        } catch (error) {
            remove();
            throw error;
        }
    }

    private familyChanged(root: string) {
        if (!this.pendingFamilies.size) setImmediate(() => {
            for (const id of this.pendingFamilies)
                for (const viewer of this.families.get(id) ?? [])
                    write(viewer, "event: family.changed\ndata: {}\n\n");
            this.pendingFamilies.clear();
        });
        this.pendingFamilies.add(root);
    }

    private async reconcileFamilies() {
        const roots = [...this.families.keys()];
        for (let i = 0; i < roots.length; i += 256) {
            const batch = roots.slice(i, i + 256);
            const { rows } = await this.pool.query<{ root: string; active: string }>(`
                WITH children AS (
                    SELECT root_session_id root, child_session_id member
                    FROM pma_platform.agent_links WHERE root_session_id=ANY($1::uuid[])
                ), members AS (
                    SELECT root, member FROM children UNION ALL SELECT DISTINCT root, root FROM children
                )
                SELECT root, string_agg(t.id::text || t.state, ',' ORDER BY t.id) active
                FROM members m JOIN pma_platform.turns t ON t.session_id=m.member
                WHERE t.state IN ('queued','running','sleeping') GROUP BY root
            `, [batch]);
            const latest = new Map(rows.map(r => [r.root, r.active]));
            for (const id of batch) {
                if (!this.families.has(id)) continue;
                const active = latest.get(id) ?? "";
                if ((this.activeFamily.get(id) ?? "") !== active) this.familyChanged(id);
                this.activeFamily.set(id, active);
            }
        }
    }

    private changed(sessionId: string) {
        if (!this.viewers.has(sessionId)) return;
        this.queueState(sessionId, true);
    }

    private queueState(sessionId: string, notified: boolean) {
        if (notified || !this.dirty.has(sessionId)) this.dirty.set(sessionId, notified);
        if (this.refreshing) return;
        this.refreshing = true;
        setImmediate(() => void this.refresh());
    }

    private async refresh() {
        try {
            while (this.dirty.size) {
                const groups = new Map<string, { viewers: Viewer[]; notified: boolean }>();
                for (const [id, notified] of this.dirty) {
                    this.dirty.delete(id);
                    const viewers = this.viewers.get(id);
                    if (!viewers) continue;
                    const ready: Viewer[] = [];
                    for (const viewer of viewers) {
                        if (viewer.initial) viewer.dirty = true;
                        else ready.push(viewer);
                    }
                    if (ready.length) groups.set(id, { viewers: ready, notified });
                    if (groups.size === 256) break;
                }
                if (!groups.size) continue;
                const { rows } = await this.pool.query<State>(stateQuery, [[...groups.keys()]]);
                const latest = new Map(rows.map((s) => [s.sessionId, s]));
                for (const [id, { viewers, notified }] of groups) {
                    const current = latest.get(id);
                    let repair = false;
                    for (const viewer of viewers) {
                        if (!current) viewer.res.end();
                        else if (state(viewer, current) && viewer.transcript) repair = true;
                    }
                    if (current && (notified || repair)) this.live.changed(id);
                }
            }
        } catch {
            this.disconnect();
        } finally {
            this.refreshing = false;
        }
    }

    private disconnect(key?: string) {
        for (const group of this.viewers.values())
            for (const { access, res } of group) {
                if (!key || access.loginId === key || access.tenantId + "/" + access.userId === key) {
                    if (res.headersSent) res.end();
                    else res.destroy();
                }
            }
    }

    async revoke(loginId: string) {
        this.disconnect(loginId);
        await this.pool.query("SELECT pg_notify('pma_stream_revoked',$1)", [loginId]);
    }

    async close() {
        this.closed = true;
        clearInterval(this.heartbeat);
        this.live.close();
        this.disconnect();
        const listener = this.listener;
        this.listener = undefined;
        await listener?.client.end();
        await this.repairing;
    }
}
