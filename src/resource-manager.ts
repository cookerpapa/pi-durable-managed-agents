import { EventEmitter, once } from "node:events";
import { setTimeout as delay } from "node:timers/promises";
import { checkLockDirectory, fileLock } from "./file-lock.ts";
import { ControlError } from "./tenant-control.ts";
import type { Pool, PoolClient } from "pg";
import { verifyMount, type Instance, type SandboxProvider } from "./sandbox-provider.ts";
import { WorkspaceStorage, type Volume } from "./workspace-storage.ts";
import { inTransaction } from "./postgres.ts";

type Allocation = {
    allocation_id: string;
    workspace_id: string;
    tenant_id: string;
    assigned_user_id: string;
    phase: "reserved" | "starting" | "ready" | "retiring" | "upload";
    instance_id: string | null;
    recheck_id: string | null;
    storage_receipt: string | null;
    deleted_at: Date | null;
};
export type FileOwner = { tenantId: string; userId: string; workspaceId: string };
export type ManagerOptions = {
    fileLocks?: string;
    pool: Pool;
    storage: WorkspaceStorage;
    provider: SandboxProvider;
    backend: string;
    onError?: (message: string) => void;
};

const allocationSql =
    "SELECT a.*, w.storage_receipt,w.deleted_at,w.tenant_id,w.assigned_user_id FROM pma_platform.workspace_allocations a " +
    "JOIN pma_platform.workspaces w USING(workspace_id) WHERE backend_id=$1 AND storage_pool_id=$2 AND allocation_id=$3";

export class ResourceManager {
    readonly options: ManagerOptions;
    private readonly running = new Map<string, Promise<Instance | undefined>>();
    private listener?: PoolClient;
    private timer?: NodeJS.Timeout;
    private sweeping?: Promise<void>;
    private stopping = false;
    private readonly changes = new EventEmitter().setMaxListeners(0);
    private cleanupCursor: string | null = null;
    private cursor: string | null = null;

    constructor(options: ManagerOptions) {
        if (!/^[a-zA-Z0-9_.-]{1,100}$/.test(options.backend)) throw Error("Invalid backend identity");
        this.options = options;
    }

    async start() {
        await this.options.storage.check();
        if (this.options.fileLocks) await checkLockDirectory(this.options.fileLocks);
        await this.listen();
        this.timer = setInterval(() => this.wake(), 1000);
        this.wake();
    }

    async waitForChange(id: string, ms: number) {
        const signal = AbortSignal.timeout(ms);
        try {
            await once(this.changes, id, { signal });
        } catch (e) {
            if (!signal.aborted) throw e;
        }
    }

    private async listen() {
        const client = await this.options.pool.connect();
        this.listener = client;
        client.on("notification", (msg) => {
            if (msg.payload) this.changes.emit(msg.payload);
            this.wake();
        });
        client.on("error", () => {
            if (this.listener === client) {
                this.listener = undefined;
                client.release(true);
                this.options.onError?.("Allocation listener disconnected. Using reconciliation.");
            }
        });
        try {
            await client.query("LISTEN pma_allocation");
        } catch (e) {
            if (this.listener === client) {
                this.listener = undefined;
                client.release(true);
            }
            throw e;
        }
    }

    private wake() {
        if (!this.stopping && !this.sweeping)
            this.sweeping = this.sweep()
                .catch(() => this.options.onError?.("Resource reconciliation failed"))
                .finally(() => {
                    this.sweeping = undefined;
                });
    }

    async close() {
        this.stopping = true;
        clearInterval(this.timer);
        await this.sweeping;
        const listener = this.listener;
        this.listener = undefined;
        listener?.release(true);
        await Promise.allSettled(this.running.values());
        await this.options.provider.close();
    }

    async sweep() {
        const { pool, backend, storage } = this.options;
        if (this.timer && !this.listener && !this.stopping) await this.listen();
        for (let i = 0; i < 8; i++) {
            const batch = await pool.query("SELECT * FROM pma_platform.expire_sandbox_uses()");
            if (!batch.rowCount) break;
        }
        const { rows } = await pool.query<{ allocation_id: string }>(
            "SELECT allocation_id FROM pma_platform.workspace_allocations WHERE backend_id=$1 " +
                "AND (phase IN ('reserved','starting','retiring') OR recheck_id IS NOT NULL OR ($3 AND phase='upload')) " +
                "AND ($2::uuid IS NULL OR allocation_id>$2) ORDER BY allocation_id LIMIT 32",
            [backend, this.cursor, Boolean(this.options.fileLocks)],
        );
        this.cursor = rows.length === 32 ? rows.at(-1)!.allocation_id : null;
        for (let i = 0; i < rows.length && !this.stopping; i += 4) {
            await Promise.all(rows.slice(i, i + 4).map((r) => this.reconcile(r.allocation_id)));
        }
        const deleted = await pool.query<{ workspace_id: string }>(
            "SELECT workspace_id FROM pma_platform.workspaces w WHERE storage_pool_id=$1 AND deleted_at IS NOT NULL " +
                "AND NOT EXISTS (SELECT FROM pma_platform.workspace_allocations a WHERE a.workspace_id=w.workspace_id) " +
                "AND ($2::text IS NULL OR w.workspace_id>$2) ORDER BY workspace_id LIMIT 16",
            [storage.poolId, this.cleanupCursor],
        );
        this.cleanupCursor = deleted.rowCount === 16 ? deleted.rows.at(-1)!.workspace_id : null;
        for (const row of deleted.rows)
            await this.cleanup(row.workspace_id).catch(() =>
                this.options.onError?.("Workspace cleanup still pending"),
            );
    }

    // Serialize storage preparation and physical cleanup across service restarts.
    // No database transaction spans an external call.
    private async exclusive<T>(w: string, run: (db: PoolClient) => Promise<T>) {
        const db = await this.options.pool.connect();
        let discard = false;
        const onError = () => {
            discard = true;
        };
        db.on("error", onError);
        try {
            if (
                !(await db.query("SELECT pg_try_advisory_lock(hashtextextended($1, 52)) AS ok", [w])).rows[0].ok
            )
                return;
            try {
                await db.query("SET synchronous_commit=on");
                return await run(db);
            } finally {
                try {
                    await db.query("SELECT pg_advisory_unlock(hashtextextended($1, 52))", [w]);
                    await db.query("RESET synchronous_commit");
                } catch {
                    discard = true;
                }
            }
        } finally {
            db.off("error", onError);
            db.release(discard);
        }
    }

    private async cleanup(w: string) {
        const { storage } = this.options;
        await this.exclusive(w, async (db) => {
            const {
                rows: [row],
            } = await db.query(
                "SELECT storage_receipt FROM pma_platform.workspaces WHERE workspace_id=$1 AND deleted_at IS NOT NULL " +
                    "AND storage_pool_id=$2 AND NOT EXISTS (SELECT FROM pma_platform.workspace_allocations WHERE workspace_id=$1)",
                [w, storage.poolId],
            );
            if (!row) return;
            await storage.destroy(w, row.storage_receipt);
            await db.query(
                "UPDATE pma_platform.workspaces SET storage_pool_id=NULL,storage_receipt=NULL WHERE workspace_id=$1 " +
                    "AND storage_pool_id=$2 AND deleted_at IS NOT NULL AND storage_receipt IS NOT DISTINCT FROM $3",
                [w, storage.poolId, row.storage_receipt],
            );
        });
    }

    async load(id: string, db: Pool | PoolClient = this.options.pool) {
        const { backend, storage } = this.options;
        return (await db.query<Allocation>(allocationSql, [backend, storage.poolId, id])).rows[0] as
            | Allocation
            | undefined;
    }

    async withUpload<T>(owner: FileOwner, publish: (volume: Volume, lock: number) => Promise<T>): Promise<T> {
        const { fileLocks } = this.options;
        if (!fileLocks) throw Error("File service disabled");
        const until = Date.now() + 5000;
        do {
            const guard = await fileLock(fileLocks, owner.workspaceId);
            if (!guard) {
                await delay(50);
                continue;
            }
            let waiting: string;
            try {
                const route = await this.reserveUpload(owner);
                if (route.route === "wait") waiting = route.id;
                else {
                    try {
                        return await publish(route.volume, guard.fd);
                    } finally {
                        if (route.allocation) await this.finishUpload(route.allocation);
                    }
                }
            } finally {
                await guard.close();
            }
            await this.waitForChange(waiting, Math.min(750, Math.max(1, until - Date.now())));
        } while (!this.stopping && Date.now() < until);
        throw Error("Workspace busy");
    }

    private async reserveUpload(
        owner: FileOwner,
    ): Promise<{ route: "publish"; allocation?: string; volume: Volume } | { route: "wait"; id: string }> {
        const { pool, backend, storage } = this.options;
        const w = owner.workspaceId;
        const route = await inTransaction(pool, "write", async (db) => {
            const checked = await db.query(
                "SELECT FROM pma_platform.tenant_members m JOIN pma_platform.workspaces w " +
                    "ON (m.tenant_id,m.user_id)=(w.tenant_id,w.assigned_user_id) " +
                    "WHERE w.workspace_id=$1 AND m.tenant_id=$2 AND m.user_id=$3 " +
                    "AND w.deleted_at IS NULL AND m.disabled_at IS NULL FOR SHARE OF m",
                [w, owner.tenantId, owner.userId],
            );
            if (!checked.rowCount) throw new ControlError(404);
            return (
                await db.query("SELECT * FROM pma_platform.bind_workspace($1,NULL,$2,$3)", [
                    w,
                    backend,
                    storage.poolId,
                ])
            ).rows[0];
        });
        if (route.route === "wait") return { route: "wait", id: route.target };
        if (route.route === "guest") {
            const item = await this.load(route.target);
            if (
                !item?.storage_receipt ||
                item.phase !== "ready" ||
                item.deleted_at ||
                item.recheck_id ||
                item.workspace_id !== w ||
                item.instance_id !== route.instance
            )
                throw Error("Workspace unavailable");
            return { route: "publish", volume: await storage.volume(w, item.storage_receipt) };
        }
        if (route.route !== "direct" && route.route !== "initialize") throw Error("Workspace unavailable");
        try {
            const item = await this.load(route.target);
            if (!item || item.deleted_at) throw Error("Upload no longer authorized");
            const volume = await storage.volume(w, item.storage_receipt);
            if (!item.storage_receipt)
                await inTransaction(pool, "write", async (db) => {
                    const checked = await db.query(
                        "UPDATE pma_platform.workspaces w SET storage_receipt=$2 WHERE w.workspace_id=$1 " +
                            "AND (storage_receipt IS NULL OR storage_receipt=$2) AND deleted_at IS NULL " +
                            "AND EXISTS (SELECT FROM pma_platform.workspace_allocations WHERE workspace_id=$1 AND allocation_id=$3 AND phase='upload')",
                        [w, volume.receipt, route.target],
                    );
                    if (!checked.rowCount) throw Error("Upload no longer authorized");
                });
            return { route: "publish", allocation: route.target, volume };
        } catch (e) {
            await this.finishUpload(route.target);
            throw e;
        }
    }

    private async finishUpload(id: string) {
        return inTransaction(
            this.options.pool,
            "write",
            async (db) =>
                (
                    await db.query(
                        "DELETE FROM pma_platform.workspace_allocations WHERE allocation_id=$1 AND backend_id=$2 AND phase='upload'",
                        [id, this.options.backend],
                    )
                ).rowCount === 1,
        );
    }

    async unavailable(target: Instance) {
        await this.options.pool.query(
            "UPDATE pma_platform.workspace_allocations SET recheck_id=gen_random_uuid() " +
                "WHERE allocation_id=$1 AND backend_id=$2 AND instance_id=$3",
            [target.allocation, this.options.backend, target.instance],
        );
    }

    reconcile(id: string): Promise<Instance | undefined> {
        const existing = this.running.get(id);
        if (existing) return existing;
        const job = this.manage(id)
            .catch(() => {
                this.options.onError?.("Sandbox verification pending for allocation " + id);
                return undefined;
            })
            .finally(() => this.running.delete(id));
        this.running.set(id, job);
        return job;
    }

    private async manage(id: string) {
        const { provider, backend, storage } = this.options;
        const initial = await this.load(id);
        if (!initial) return;
        if (initial.phase === "upload") {
            if (!this.options.fileLocks) return;
            const guard = await fileLock(this.options.fileLocks, initial.workspace_id);
            if (guard) {
                try {
                    await this.finishUpload(id);
                } finally {
                    await guard.close();
                }
            }
            return;
        }
        return this.exclusive(initial.workspace_id, async (db) => {
            const row = await this.load(id, db);
            if (!row || row.phase === "upload") return;
            const w = row.workspace_id;
            if (row.phase === "ready" && !row.recheck_id) return { allocation: id, instance: row.instance_id! };

            let instance = row.instance_id;
            let verified = false;
            if (row.phase === "reserved") {
                const volume = await storage.volume(w, row.storage_receipt);
                volume.skills = await storage.userSkills(row.tenant_id, row.assigned_user_id);
                if (!row.storage_receipt)
                    await db.query(
                        "UPDATE pma_platform.workspaces SET storage_receipt=$3 WHERE workspace_id=$1 AND storage_pool_id=$2 AND storage_receipt IS NULL",
                        [w, storage.poolId, volume.receipt],
                    );
                const issued = await db.query(
                    "UPDATE pma_platform.workspace_allocations a SET phase='starting' FROM pma_platform.workspaces w " +
                        "WHERE a.allocation_id=$1 AND a.backend_id=$2 AND a.phase='reserved' AND w.workspace_id=a.workspace_id " +
                        "AND w.storage_receipt=$3 AND w.deleted_at IS NULL AND a.recheck_id IS NULL RETURNING a.allocation_id",
                    [id, backend, volume.receipt],
                );
                if (!issued.rowCount) return;
                instance = await provider.create(id, volume);
            } else if (!instance) {
                instance = (await provider.find(id)) ?? null;
                if (!instance || !row.storage_receipt) return;
                // A name lookup alone cannot authorize ownership, even for cleanup.
                const original = await storage.volume(w, row.storage_receipt);
                original.skills = await storage.userSkills(row.tenant_id, row.assigned_user_id, false);
                if (!original.skills) return;
                await verifyMount(provider, { allocation: id, instance }, original);
                verified = true;
            }
            const target = { allocation: id, instance };
            const state = await provider.inspect(target);
            if (state === "unknown") return;
            if (!row.instance_id) {
                const saved = await db.query(
                    "UPDATE pma_platform.workspace_allocations SET instance_id=$2 WHERE allocation_id=$1 AND instance_id IS NULL " +
                        "AND backend_id=$3 AND phase IN ('starting','retiring')",
                    [id, instance, backend],
                );
                if (!saved.rowCount) return;
            }
            const current = await this.load(id, db);
            if (!current || current.instance_id !== instance) return;
            if (state === "stopped" || current.phase === "retiring") {
                const closing = await db.query(
                    "UPDATE pma_platform.workspace_allocations SET phase='retiring',recheck_id=NULL " +
                        "WHERE allocation_id=$1 AND instance_id=$2 AND backend_id=$3 AND recheck_id IS NOT DISTINCT FROM $4",
                    [id, instance, backend, row.recheck_id],
                );
                if (!closing.rowCount) return;
                await provider.destroy(target);
                await db.query(
                    "DELETE FROM pma_platform.workspace_allocations WHERE allocation_id=$1 AND instance_id=$2 " +
                        "AND backend_id=$3 AND phase='retiring'",
                    [id, instance, backend],
                );
                return;
            }
            if (!current.storage_receipt) return;
            const volume = await storage.volume(w, current.storage_receipt);
            if (!verified) {
                volume.skills = await storage.userSkills(row.tenant_id, row.assigned_user_id, false);
                if (!volume.skills) return;
                await verifyMount(provider, target, volume);
            }
            const ready = await db.query(
                "UPDATE pma_platform.workspace_allocations SET phase='ready',recheck_id=NULL WHERE allocation_id=$1 " +
                    "AND backend_id=$2 AND instance_id=$3 AND phase IN ('starting','ready') AND recheck_id IS NOT DISTINCT FROM $4",
                [id, backend, instance, row.recheck_id],
            );
            return ready.rowCount ? target : undefined;
        });
    }
}
