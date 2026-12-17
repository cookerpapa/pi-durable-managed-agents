import { randomUUID } from "node:crypto";
import type { ResourceManager } from "./resource-manager.ts";
import type { SessionLease } from "./session-leases.ts";
import { batchSize, lifetimeMs, sandboxClient, type Delivery, type Preparation, type Route } from "./sandbox-protocol.ts";
import { runGuest, sessionLabel } from "./sandbox-provider.ts";
import { commandHash, type ToolRequest } from "./tool-executor.ts";
import { shortWaitMs, type ToolReplies } from "./tool-replies.ts";
import type { WorkspaceChoice } from "./turn-record.ts";

type Batch = { owner: SessionLease; allocation: string; expires: number; activated: boolean };
const maxNumbers = 262144;
const maxPerLease = batchSize * 4;

// Each command gets one new primary snapshot. The Task memo may still be in Kafka.
const authorizeCommand = `
    SELECT t.workspace_snapshot AS workspace, x.instance_id AS instance,
      CASE
        WHEN pg_is_in_recovery() OR f.session_id IS NULL OR t.id IS NULL OR t.lease_until<=clock_timestamp()
            THEN 'fenced'
        WHEN m.user_id IS NULL OR w.workspace_id IS NULL
            OR pma_platform.workspace_choice(s) IS DISTINCT FROM t.workspace_snapshot THEN 'stopped'
        WHEN r.kind<>'"pi.tool"' OR (op.memo IS NOT NULL AND NOT (op.memo @> jsonb_build_object(
                'id',q.operation_id,'epoch',q.epoch::text,'commandHash',q.digest,
                'deadline',(extract(epoch FROM q.due)*1000)::bigint)))
            OR EXISTS (SELECT FROM pma_platform.tool_operations o WHERE o.session_id=q.session_id
                AND (o.task_id=q.task_id OR o.operation_id=q.operation_id)) THEN 'conflict'
        WHEN x.instance_id IS NULL THEN 'unavailable'
        WHEN q.due IS NULL OR q.due<=clock_timestamp() THEN 'expired'
        ELSE 'guest'
      END AS decision
    FROM (VALUES ($1::uuid,$2::bigint,$3::uuid,$4::timestamptz,$5::text,$6::uuid,$7::uuid,$8::bigint,$9::uuid,$10::text))
        q(session_id,epoch,lease_id,due,backend,storage,allocation,task_id,operation_id,digest)
    LEFT JOIN pma_platform.session_fencing f ON f.session_id=q.session_id AND f.epoch=q.epoch
        AND NOT f.epoch_reserved AND f.retired_at IS NULL
    LEFT JOIN pma_platform.turns t ON t.session_id=q.session_id AND t.lease_id=q.lease_id AND t.state='running'
    LEFT JOIN pma_platform.sessions s ON s.session_id=q.session_id
    LEFT JOIN pma_platform.tenant_members m ON m.tenant_id=s.tenant_id AND m.user_id=s.assigned_user_id AND m.disabled_at IS NULL
    LEFT JOIN pma_platform.workspaces w ON w.workspace_id=s.workspace_id AND w.tenant_id=s.tenant_id
        AND w.assigned_user_id=s.assigned_user_id AND w.deleted_at IS NULL AND w.storage_pool_id=q.storage
    LEFT JOIN pma_platform.sandbox_turn_uses u ON u.turn_id=t.id AND u.allocation_id=q.allocation AND u.release_at IS NULL
    LEFT JOIN pma_platform.workspace_allocations x ON x.allocation_id=u.allocation_id AND x.backend_id=q.backend
        AND x.workspace_id=w.workspace_id AND x.phase='ready' AND x.recheck_id IS NULL
    LEFT JOIN pi_durable.tasks r ON r.session_id=q.session_id AND r.id=q.task_id
    CROSS JOIN LATERAL (SELECT (r.record::json #> '{memos,pma.operation}')::jsonb AS memo) op
`;

async function within<T>(work: Promise<T>, ms: number) {
    let timer: NodeJS.Timeout | undefined;
    try {
        return await Promise.race([work, new Promise<undefined>(resolve => {
            timer = setTimeout(() => resolve(undefined), ms);
        })]);
    } finally {
        clearTimeout(timer);
    }
}

export function sandboxDispatch(
    manager: ResourceManager,
    replies: ToolReplies,
    track: (job: Promise<unknown>) => void,
    secret: string,
    peers?: Record<string, string>,
) {
    const { pool, backend, storage, provider } = manager.options;
    const boot = randomUUID();
    const unused = new Map<string, Batch>();
    const counts = new Map<string, number>();

    function consume(id: string, grant: Batch) {
        unused.delete(id);
        const key = grant.owner.leaseId;
        const left = counts.get(key)! - 1;
        if (left) counts.set(key, left);
        else counts.delete(key);
    }

    const peer = (id: string, forwarded: boolean) => !forwarded && peers && Object.hasOwn(peers, id)
        ? sandboxClient(peers[id], secret, true) : undefined;

    function issue(owner: SessionLease, allocation: string, activated: boolean): Preparation {
        const now = performance.now();
        for (const [id, grant] of unused) {
            if (grant.expires > now) break;
            consume(id, grant);
        }
        const requested = (counts.get(owner.leaseId) ?? 0) + batchSize;
        if (unused.size + batchSize > maxNumbers || requested > maxPerLease) return { decision: "unavailable" };
        counts.set(owner.leaseId, requested);
        const grant = { owner, allocation, activated, expires: now + lifetimeMs };
        const numbers = Array.from({ length: batchSize }, () => randomUUID());
        for (const id of numbers) unused.set(id, grant);
        return { decision: "ready", route: { backend, boot, allocation }, numbers };
    }

    async function prepare(owner: SessionLease, forwarded: boolean): Promise<Preparation> {
        const { sessionId, epoch, leaseId } = owner;
        let row;
        try {
            const result = await pool.query<{ route: string; target: string }>(
                "SELECT * FROM pma_platform.prepare_sandbox($1,$2,$3,$4,$5)",
                [sessionId, epoch, leaseId, backend, storage.poolId],
            );
            row = result.rows[0];
        } catch (error) {
            const { code, detail } = error as { code?: string; detail?: string };
            if (code === "PMA92") return { decision: "fenced" };
            if (code === "PMA93" && detail) {
                const next = peer(detail, forwarded);
                return next ? next.prepare(owner) : { decision: "unavailable" };
            }
            throw error;
        }
        switch (row.route) {
            case "fenced": case "stopped": return { decision: row.route };
            case "wait":
                await manager.waitForChange(row.target, 1000);
                return { decision: "preparing" };
            case "preparing": {
                const target = await within(manager.reconcile(row.target), 8000);
                if (target) return issue(owner, target.allocation, true);
                await manager.waitForChange(row.target, 1000);
                return { decision: "preparing" };
            }
            case "guest": return issue(owner, row.target, false);
            default: return { decision: "unavailable" };
        }
    }

    async function execute(route: Route, request: ToolRequest, forwarded: boolean): Promise<Delivery> {
        if (route.backend !== backend) {
            const next = peer(route.backend, forwarded);
            return next ? next.execute(route, request) : { decision: "unconfirmed" };
        }
        const { address, command, epoch, leaseId } = request;
        const { id, sessionId, taskId, deadline } = address;
        const grant = unused.get(id);
        if (!grant || route.boot !== boot || route.allocation !== grant.allocation ||
            grant.owner.sessionId !== sessionId || grant.owner.leaseId !== leaseId ||
            grant.owner.epoch !== epoch || grant.expires <= performance.now()) return { decision: "unconfirmed" };
        if (address.epoch !== epoch || deadline === null || address.commandHash !== commandHash(command))
            return { decision: "conflict" };
        // Nothing asynchronous may separate the lookup and consumption of the number.
        consume(id, grant);
        const { rows: [gate] } = await pool.query<{
            decision: "guest" | "stopped" | "fenced" | "expired" | "unavailable" | "conflict";
            workspace: WorkspaceChoice;
            instance: string;
        }>({
            name: "pma-workspace-command",
            text: authorizeCommand,
            values: [sessionId, epoch, leaseId, new Date(deadline), backend, storage.poolId, route.allocation,
                taskId, id, address.commandHash],
        });
        if (gate.decision !== "guest") return { decision: gate.decision };
        const target = { allocation: route.allocation, instance: gate.instance };
        const notice = grant.activated
            ? "Environment activated. Only /workspace persists across replacements. Check temporary files, packages and processes.\n"
            : "";
        grant.activated = false;
        const work = runGuest(provider, target, gate.workspace.cwd, command, deadline).then(result => {
            const label = "[Sandbox " + sessionLabel(target.allocation) + "] " + notice;
            const text = command.name === "bash"
                ? result.text + (result.text.endsWith("\n") ? "" : "\n") + label.trimEnd()
                : label + result.text;
            return result.cwdUnavailable
                ? { text, isError: true, unavailableDirectory: gate.workspace }
                : { ...result, text };
        }, async () => {
            await manager.unavailable(target);
            return { text: "Guest response lost. Outcome unknown. Inspect the workspace before repeating the action.", isError: true };
        });
        const reply = await within(work, shortWaitMs);
        if (reply) return { decision: "inline", reply };
        track(work.then(result => replies.saveSandbox(address, leaseId, result)));
        return { decision: "pending" };
    }
    return { prepare, execute };
}
