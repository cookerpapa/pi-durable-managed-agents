import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { randomUUID as id } from "node:crypto";
import { mkdir, mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Pool } from "pg";
import type { TaskId } from "@earendil-works/pi-durable";
import { provisionUser } from "../src/authentication.ts";
import { TenantControl } from "../src/tenant-control.ts";
import { commandHash, type ToolRequest } from "../src/tool-executor.ts";
import { fileLock } from "../src/file-lock.ts";
import { ResourceManager } from "../src/resource-manager.ts";
import { WorkspaceStorage } from "../src/workspace-storage.ts";
import type { SandboxProvider } from "../src/sandbox-provider.ts";
import { SessionLeases, migratePostgres, type TurnClaim } from "../src/index.ts";
import { sandboxClient, startSandboxService } from "../src/sandbox-service.ts";

const db = process.env.PMA_TEST_DATABASE_URL;
describe.skipIf(!db)("workspace ownership", () => {
    let pool: Pool,
        admin: Pool,
        name: string,
        dir: string,
        w: string,
        storage: WorkspaceStorage,
        service: ResourceManager;
    let createCount: number,
        sent: number,
        deleted: number,
        disk: string,
        state: "running" | "unknown" | "stopped";
    let provider: SandboxProvider;
    const sql = async (text: string, ...args: unknown[]) => (await pool.query(text, args)).rows;
    const current = async () =>
        (await sql("SELECT * FROM pma_platform.workspace_allocations WHERE workspace_id=$1", w))[0];
    const uses = () => sql("SELECT * FROM pma_platform.sandbox_turn_uses");
    const binding = async (turn: string, backend = "local") =>
        (
            await sql(
                "SELECT * FROM pma_platform.bind_workspace($1,$2,$3,$4)",
                w,
                turn,
                backend,
                storage.poolId,
            )
        )[0];
    const finish = async (l: TurnClaim) =>
        sql(
            "UPDATE pma_platform.turns SET state='completed',lease_id=NULL,lease_until=NULL,finished_at=clock_timestamp() WHERE id=$1",
            l.turn.id,
        );
    const expire = () =>
        sql("UPDATE pma_platform.sandbox_turn_uses SET release_at=now() WHERE release_at IS NOT NULL");
    const prepare = async (lease: TurnClaim) => (await sql(
        "SELECT * FROM pma_platform.prepare_sandbox($1,$2,$3,'local',$4)",
        lease.sessionId, lease.epoch, lease.leaseId, storage.poolId,
    ))[0];
    function request(l: TurnClaim, task = 17): ToolRequest {
        const command = { name: "bash", arguments: { command: "pwd" } };
        return {
            address: {
                sessionId: l.sessionId,
                id: id(),
                taskId: task as TaskId,
                epoch: l.epoch,
                deadline: Date.now() + 60000,
                commandHash: commandHash(command),
            },
            epoch: l.epoch,
            leaseId: l.leaseId,
            command,
        };
    }
    let start: () => Promise<TurnClaim>;
    beforeEach(async () => {
        const url = new URL(db!);
        admin = new Pool({ connectionString: db });
        name = "manager_" + id().replaceAll("-", "");
        await admin.query("CREATE DATABASE " + name);
        url.pathname = "/" + name;
        pool = new Pool({ connectionString: url.href, max: 18 });
        await migratePostgres(pool);
        const { userId } = await provisionUser(
            { pool, secret: id(), origin: "https://test.invalid" },
            { username: "tester", password: id() },
        );
        const [workspace] = await sql(
            "SELECT workspace_id,tenant_id FROM pma_platform.workspaces WHERE assigned_user_id=$1",
            userId,
        );
        w = workspace.workspace_id;
        const tc = new TenantControl(pool, { agent: { model: { provider: "fake", modelId: "faux-1" } } });
        const leases = new SessionLeases(pool, 30000);
        start = async () => {
            const sessionId = id();
            await tc.request({ tenantId: workspace.tenant_id, userId }, "POST", ["sessions"], {
                sessionId,
                requestKey: id(),
                workspaceId: w,
                content: "test",
                mode: "steer",
            });
            const [a] = await leases.claimBatch(1, [], sessionId);
            return a;
        };
        state = "running";
        sent = 0;
        createCount = 0;
        deleted = 0;
        dir = await mkdtemp(join(tmpdir(), "manager-"));
        storage = new WorkspaceStorage({ root: dir, poolId: id() });
        await storage.initialize();
        provider = {
            async create(_, v) {
                createCount++;
                disk = v.path;
                return "box";
            },
            async inspect() {
                return state;
            },
            async find() {
                return undefined;
            },
            async destroy() {
                deleted++;
            },
            async execute(_, p) {
                const payload = JSON.parse(Buffer.from(p.args.at(-1)!, "base64").toString());
                if (typeof payload === "string") return readFile(join(disk, payload), "utf8");
                sent++;
                return JSON.stringify({ text: "ok", isError: false });
            },
            async close() {},
        };
        const fileLocks = join(dir, "locks");
        await mkdir(fileLocks, { mode: 0o700 });
        service = new ResourceManager({ pool, storage, provider, backend: "local", fileLocks });
    });
    afterEach(async () => {
        await service.close();
        await pool.end();
        await admin.query("DROP DATABASE " + name);
        await admin.end();
        await rm(dir, { recursive: true, force: true });
    });
    it("removes the old workspace admission function only after drain", async () => {
        const a = await start();
        const signature = "pma_platform.check_sandbox_dispatch(uuid,bigint,uuid,bigint,uuid,timestamptz,bytea,text,uuid,uuid)";
        await sql(`CREATE FUNCTION ${signature} RETURNS boolean LANGUAGE sql AS 'SELECT false'`);
        await expect(migratePostgres(pool)).rejects.toThrow("Drain Turns");
        await finish(a);
        await migratePostgres(pool);
        await migratePostgres(pool);
        expect(await sql("SELECT to_regprocedure($1) IS NULL AS removed", signature)).toEqual([{ removed: true }]);
    });

    it("excludes first boot only during publication and keeps a ready sandbox's original expiry", async () => {
        const [account] = await sql(
            "SELECT tenant_id,assigned_user_id FROM pma_platform.workspaces WHERE workspace_id=$1",
            w,
        );
        const actor = { workspaceId: w, tenantId: account.tenant_id, userId: account.assigned_user_id };
        await expect(service.withUpload({ ...actor, userId: id() }, async () => {})).rejects.toThrow();
        const a = await start();
        const receipt = await service.withUpload(actor, async (volume) => {
            expect(createCount).toBe(0);
            expect((await current()).phase).toBe("upload");
            await service.sweep();
            expect((await current()).phase).toBe("upload");
            expect((await prepare(a)).route).toBe("wait");
            expect(await sql("SELECT FROM pma_platform.tool_operations")).toHaveLength(0);
            return volume.receipt;
        });
        expect(await current()).toBeUndefined();
        expect((await prepare(a)).route).toBe("preparing");
        await service.sweep();
        await finish(a);
        const first = await current(),
            deadline = await uses();
        expect(first.phase).toBe("ready");
        await service.withUpload(actor, async (volume) => {
            expect(volume.receipt).toBe(receipt);
            expect(await current()).toEqual(first);
        });
        expect(await uses()).toEqual(deadline);
        expect(createCount).toBe(1);
    });

    it("only the owning backend can reap a cold reservation after the writer releases its lock", async () => {
        const lock = (await fileLock(service.options.fileLocks!, w))!;
        const [{ target }] = await sql(
            "SELECT * FROM pma_platform.bind_workspace($1,null,'local',$2)",
            w,
            storage.poolId,
        );
        try {
            await service.sweep();
            expect((await current()).allocation_id).toBe(target);
        } finally {
            await lock.close();
        }
        const other = new ResourceManager({ ...service.options, backend: "other" });
        await other.sweep();
        expect((await current()).allocation_id).toBe(target);
        await service.sweep();
        expect(await current()).toBeUndefined();
        const [newOwner] = await sql(
            "SELECT * FROM pma_platform.bind_workspace($1,null,'local',$2)",
            w,
            storage.poolId,
        );
        await service.reconcile(target);
        expect((await current()).allocation_id).toBe(newOwner.target);
        await service.sweep();
        expect(await current()).toBeUndefined();
    });

    it("shares concurrent first use, keeps the other Turn, and retires only once", async () => {
        const [a, b] = [await start(), await start()];
        const [l, r] = await Promise.all([binding(a.turn.id), binding(b.turn.id)]);
        expect(r.target).toBe(l.target);
        const second = new ResourceManager(service.options);
        await Promise.all([service.reconcile(l.target), second.reconcile(r.target)]);
        expect(createCount).toBe(1);
        expect((await current()).phase).toBe("ready");
        expect((await binding(a.turn.id)).target).toBe(l.target);
        expect(await uses()).toHaveLength(2);
        await finish(a);
        expect(
            (
                await sql(
                    "SELECT u.release_at-t.finished_at=interval '30 minutes' AS ok FROM pma_platform.sandbox_turn_uses u JOIN pma_platform.turns t ON t.id=u.turn_id WHERE t.id=$1",
                    a.turn.id,
                )
            )[0].ok,
        ).toBe(true);
        await expire();
        await service.sweep();
        expect(await uses()).toHaveLength(1);
        expect(deleted).toBe(0);
        await finish(b);
        await expire();
        await Promise.all([service.sweep(), second.sweep()]);
        expect(deleted).toBe(1);
        expect(await current()).toBeUndefined();
        await second.close();
    });
    it("admits two first uses of a ready sandbox concurrently while excluding expiry", async () => {
        const [a, b, c] = [await start(), await start(), await start()];
        const { target } = await binding(a.turn.id);
        await service.reconcile(target);
        await finish(a);
        await expire();
        const first = await pool.connect(), second = await pool.connect();
        try {
            await first.query("BEGIN");
            await second.query("BEGIN");
            await second.query("SET LOCAL lock_timeout='500ms'");
            const prepare = "SELECT * FROM pma_platform.prepare_sandbox($1,$2,$3,'local',$4)";
            for (const [client, claim] of [[first, b], [second, c]] as const) {
                const result = await client.query(prepare, [claim.sessionId, claim.epoch, claim.leaseId, storage.poolId]);
                expect(result.rows[0]).toMatchObject({ route: "guest", target });
            }
            expect(await sql("SELECT * FROM pma_platform.expire_sandbox_uses(32)")).toHaveLength(0);
            await first.query("COMMIT");
            await second.query("ROLLBACK");
            expect(await sql("SELECT * FROM pma_platform.expire_sandbox_uses(32)")).toMatchObject([{ action: "kept" }]);
            expect((await uses()).map(row => row.turn_id)).toEqual([b.turn.id]);
        } finally {
            await first.query("ROLLBACK");
            await second.query("ROLLBACK");
            first.release();
            second.release();
        }
    });

    it.each(["expiry", "deletion", "removed", "recheck"] as const)(
        "rechecks a ready sandbox when %s wins the race with a new Turn",
        async reason => {
            const a = await start(), b = await start();
            const { target } = await binding(a.turn.id);
            await service.reconcile(target);
            await finish(a);
            await expire();
            const owner = await pool.connect(), binder = await pool.connect();
            try {
                const pid = (await binder.query("SELECT pg_backend_pid() AS pid")).rows[0].pid;
                await owner.query("BEGIN");
                if (reason === "deletion") {
                    await owner.query("UPDATE pma_platform.workspaces SET deleted_at=now() WHERE workspace_id=$1", [w]);
                } else if (reason === "recheck") {
                    await owner.query("UPDATE pma_platform.workspace_allocations SET recheck_id=gen_random_uuid() WHERE allocation_id=$1", [target]);
                } else {
                    expect((await owner.query("SELECT * FROM pma_platform.expire_sandbox_uses(32)")).rows)
                        .toMatchObject([{ action: "retiring" }]);
                    if (reason === "removed") {
                        await owner.query("DELETE FROM pma_platform.workspace_allocations WHERE allocation_id=$1", [target]);
                    }
                }
                const pending = binder.query("SELECT * FROM pma_platform.bind_workspace($1,$2,'local',$3)",
                    [w, b.turn.id, storage.poolId]);
                await expect.poll(async () => (await sql("SELECT cardinality(pg_blocking_pids($1)) AS n", pid))[0].n)
                    .toBeGreaterThan(0);
                await owner.query("COMMIT");
                const result = (await pending).rows[0];
                if (reason === "deletion") expect(result.route).toBe("retired");
                else if (reason === "recheck") expect(result.route).toBe("unavailable");
                else expect(result).toMatchObject({ route: "wait", target });
                expect((await uses()).some(row => row.turn_id === b.turn.id)).toBe(false);
            } finally {
                await owner.query("ROLLBACK");
                owner.release();
                binder.release();
            }
        },
    );

    it("settles overlapping completions and blocks direct uploads on an unreachable host", async () => {
        const [a, b] = [await start(), await start()];
        const { target } = await binding(a.turn.id);
        await binding(b.turn.id);
        const live = (await service.reconcile(target))!;
        state = "unknown";
        await service.unavailable(live);
        const old = (await current()).recheck_id;
        await service.unavailable(live);
        await sql("update pma_platform.workspace_allocations set recheck_id=null where recheck_id=$1", old);
        expect((await current()).recheck_id).toBeTruthy();
        expect(
            (
                await sql(
                    "select route from pma_platform.bind_workspace($1,null,'local',$2)",
                    w,
                    storage.poolId,
                )
            )[0].route,
        ).toBe("unavailable");
        await Promise.all([finish(a), finish(b)]);
        await expire();
        await service.sweep();
        expect((await current()).phase).toBe("retiring");
        expect(deleted).toBe(0);
        state = "running";
        await service.sweep();
        expect(deleted).toBe(1);
    });
    it("does not retry an uncertain create or turn an empty lookup into physical absence", async () => {
        const a = await start();
        provider.create = async () => {
            createCount++;
            throw Error("response lost");
        };
        await binding(a.turn.id);
        await service.sweep();
        await service.sweep();
        expect(createCount).toBe(1);
        expect((await current()).phase).toBe("starting");
        await finish(a);
        await expire();
        await service.sweep();
        expect((await current()).phase).toBe("retiring");
        expect(deleted).toBe(0);
    });
    it("never reopens a deleted workspace when creation completes late", async () => {
        const { target } = await binding((await start()).turn.id);
        provider.create = async () => {
            await sql("UPDATE pma_platform.workspaces SET deleted_at=now() WHERE workspace_id=$1", w);
            return "late";
        };
        expect(await service.reconcile(target)).toBeUndefined();
        expect(deleted).toBe(1);
        expect(await current()).toBeUndefined();
        await service.sweep();
        expect(
            (await sql("SELECT storage_receipt FROM pma_platform.workspaces WHERE workspace_id=$1", w))[0]
                .storage_receipt,
        ).toBeNull();
    });
    it("admits in-flight workspace calls across Stop and Task completion only while the same lease is valid", async () => {
        const a = await start(), secret = id();
        const server = await startSandboxService({ ...service.options, secret });
        try {
            const client = sandboxClient("http://127.0.0.1:" + server.port, secret);
            const batch = await client.prepare(a);
            if (batch.decision !== "ready") throw Error(batch.decision);
            const issue = (task: number) => {
                const req = request(a, task);
                req.address.id = batch.numbers.pop()!;
                return req;
            };
            const first = issue(17);
            await expect(client.submit(first)).rejects.toThrow("unavailable");
            expect((await client.execute({ ...batch.route, allocation: id() }, first)).decision).toBe("unconfirmed");
            expect((await client.execute(batch.route, first)).decision).toBe("inline");
            expect((await client.execute(batch.route, first)).decision).toBe("unconfirmed");
            const late = issue(18);
            late.address.deadline = Date.now() - 1;
            expect((await client.execute(batch.route, late)).decision).toBe("expired");
            const inFlight = issue(19);
            await sql(`INSERT INTO pi_durable.tasks(session_id,id,conversation_id,kind,status,abort_requested,background,record)
                VALUES($1,19,1,'"pi.tool"','terminal',false,false,'{}')`, a.sessionId);
            await sql("SELECT pma_platform.request_turn_stop($1,$2)", a.sessionId, a.turn.id);
            expect((await client.execute(batch.route, inFlight)).decision).toBe("inline");
            expect((await client.execute(batch.route, inFlight)).decision).toBe("unconfirmed");
            await finish(a);
            expect((await client.execute(batch.route, issue(20))).decision).toBe("fenced");
            expect(sent).toBe(2);
            expect(await sql("select from pma_platform.tool_operations")).toHaveLength(0);
        } finally {
            await server.close();
        }
    });
    it("uses a fresh statement snapshot for each command and honors committed membership revocation", async () => {
        const a = await start(), secret = id();
        const server = await startSandboxService({ ...service.options, secret });
        const lock = await pool.connect();
        try {
            const client = sandboxClient("http://127.0.0.1:" + server.port, secret);
            const batch = await client.prepare(a);
            if (batch.decision !== "ready") throw Error(batch.decision);
            const send = (task: number) => {
                const r = request(a, task);
                r.address.id = batch.numbers.pop()!;
                return client.execute(batch.route, r);
            };
            await lock.query("BEGIN");
            await lock.query("UPDATE pma_platform.tenant_members SET disabled_at=clock_timestamp()");
            expect((await send(23)).decision).toBe("inline");
            await lock.query("COMMIT");
            expect((await send(24)).decision).toBe("stopped");
            expect((await client.prepare(a)).decision).toBe("stopped");
            expect(sent).toBe(1);
        } finally {
            lock.release(true);
            await server.close();
        }
    });

    it("checks the projected operation identity and rejects a conflicting or saved operation", async () => {
        const a = await start(), secret = id();
        const server = await startSandboxService({ ...service.options, secret });
        try {
            const client = sandboxClient("http://127.0.0.1:" + server.port, secret);
            const batch = await client.prepare(a);
            if (batch.decision !== "ready") throw Error(batch.decision);
            let task = 20;
            for (const delta of [{}, { id: id() }, { epoch: "99" }, { deadline: 1 }, { commandHash: "wrong" }]) {
                const r = request(a, ++task);
                r.address.id = batch.numbers.pop()!;
                const { id: op, deadline, epoch, commandHash } = r.address;
                const memo = { id: op, deadline, epoch, commandHash, ...delta };
                await sql(`INSERT INTO pi_durable.tasks(session_id,id,conversation_id,kind,status,abort_requested,background,record)
                    VALUES($1,$2,1,'"pi.tool"','running',false,false,$3)`, a.sessionId, task,
                    JSON.stringify({ memos: { "pma.operation": memo } }));
                expect((await client.execute(batch.route, r)).decision).toBe(task === 21 ? "inline" : "conflict");
            }
            const saved = request(a, ++task);
            saved.address.id = batch.numbers.pop()!;
            await sql(`INSERT INTO pma_platform.tool_operations(session_id,task_id,operation_id,issued_epoch,request_hash,result)
                VALUES($1,$2,$3,$4,$5,'{}')`, a.sessionId, task, saved.address.id, a.epoch,
                Buffer.from(saved.address.commandHash, "hex"));
            expect((await client.execute(batch.route, saved)).decision).toBe("conflict");
            expect(sent).toBe(1);
        } finally {
            await server.close();
        }
    });

    it.each(["new lease", "expired", "reserved", "epoch", "retired", "workspace"] as const)(
        "rejects a previously issued number after a change to %s", async (change) => {
            const a = await start(), secret = id();
            const server = await startSandboxService({ ...service.options, secret });
            try {
                const client = sandboxClient("http://127.0.0.1:" + server.port, secret);
                const batch = await client.prepare(a);
                if (batch.decision !== "ready") throw Error(batch.decision);
                const r = request(a);
                r.address.id = batch.numbers.pop()!;
                switch (change) {
                    case "new lease": await sql("UPDATE pma_platform.turns SET lease_id=gen_random_uuid()"); break;
                    case "expired": await sql("UPDATE pma_platform.turns SET lease_until=clock_timestamp()"); break;
                    case "reserved": await sql("UPDATE pma_platform.session_fencing SET epoch_reserved=true"); break;
                    case "epoch": await sql("UPDATE pma_platform.session_fencing SET epoch=epoch+1"); break;
                    case "retired": await sql("UPDATE pma_platform.session_fencing SET retired_at=clock_timestamp()"); break;
                    case "workspace": await sql("UPDATE pma_platform.workspaces SET deleted_at=now() WHERE workspace_id=$1", w); break;
                }
                expect((await client.execute(batch.route, r)).decision).toBe(change === "workspace" ? "stopped" : "fenced");
                expect(sent).toBe(0);
            } finally {
                await server.close();
            }
        },
    );

    it("bounds outstanding numbers per lease and expires them even when they were never used", async () => {
        const a = await start(), b = await start(), secret = id();
        const server = await startSandboxService({ ...service.options, secret });
        const time = vi.spyOn(performance, "now");
        try {
            const client = sandboxClient("http://127.0.0.1:" + server.port, secret);
            const first = await client.prepare(a);
            if (first.decision !== "ready") throw Error(first.decision);
            for (let i = 0; i < 3; i++) expect((await client.prepare(a)).decision).toBe("ready");
            expect((await client.prepare(a)).decision).toBe("unavailable");
            expect((await client.prepare(b)).decision).toBe("ready");
            const op = request(a);
            op.address.id = first.numbers[0];
            time.mockReturnValue(performance.now() + 61_000);
            expect((await client.execute(first.route, op)).decision).toBe("unconfirmed");
            expect((await client.prepare(a)).decision).toBe("ready");
            expect(sent).toBe(0);
        } finally {
            time.mockRestore();
            await server.close();
        }
    });
    it("requires fresh numbers after restart and never moves a command to a new allocation", async () => {
        const a = await start(), secret = id();
        const launch = () => startSandboxService({ ...service.options, secret });
        const client = (port: number) => sandboxClient("http://127.0.0.1:" + port, secret);
        const original = await launch();
        const issued = await client(original.port).prepare(a);
        await original.close();
        if (issued.decision !== "ready") throw Error(issued.decision);
        const next = await launch();
        try {
            const receiver = client(next.port);
            const req = request(a);
            req.address.id = issued.numbers.pop()!;
            expect((await receiver.execute(issued.route, req)).decision).toBe("unconfirmed");
            const fresh = await receiver.prepare(a);
            if (fresh.decision !== "ready") throw Error(fresh.decision);
            expect(fresh.route.boot).not.toBe(issued.route.boot);
            expect(fresh.route.allocation).toBe(issued.route.allocation);
            expect((await receiver.execute(fresh.route, req)).decision).toBe("unconfirmed");
            const late = request(a, 18);
            late.address.id = fresh.numbers.pop()!;
            await sql("DELETE FROM pma_platform.sandbox_turn_uses");
            await sql("DELETE FROM pma_platform.workspace_allocations");
            const replacement = await receiver.prepare(a);
            if (replacement.decision !== "ready") throw Error(replacement.decision);
            expect(replacement.route.allocation).not.toBe(fresh.route.allocation);
            expect((await receiver.execute(fresh.route, late)).decision).toBe("unavailable");
            expect((await receiver.execute(replacement.route, late)).decision).toBe("unconfirmed");
            const newTask = request(a, 19);
            newTask.address.id = replacement.numbers.pop()!;
            expect((await receiver.execute(replacement.route, newTask)).decision).toBe("inline");
            expect(sent).toBe(1);
        } finally {
            await next.close();
        }
    });
    it("routes to the existing owner before admission and leaves an ambiguous send unknown", async () => {
        const a = await start(),
            secret = id();
        const server = await startSandboxService({ ...service.options, secret });
        const other = await startSandboxService({
            ...service.options,
            backend: "other",
            secret,
            peers: { local: "http://127.0.0.1:" + server.port },
        });
        try {
            const { target } = await binding(a.turn.id);
            await server.manager.reconcile(target);
            const client = sandboxClient("http://127.0.0.1:" + other.port, secret);
            const direct = sandboxClient("http://127.0.0.1:" + server.port, secret);
            const batch = await client.prepare(a);
            if (batch.decision !== "ready") throw Error(batch.decision);
            expect(batch.route.backend).toBe("local");
            const r = request(a);
            r.address.id = batch.numbers.pop()!;
            provider.execute = async () => {
                sent++;
                state = "unknown";
                throw Error("guest response lost");
            };
            const results = await Promise.all(Array.from({length: 10}, (_, i) =>
                (i % 2 ? client : direct).execute(batch.route, r)));
            expect(results.filter(r => r.decision === "unconfirmed")).toHaveLength(9);
            expect(results.find(r => r.decision === "inline")).toMatchObject({
                reply: { isError: true, text: expect.stringContaining("Outcome unknown") },
            });
            await expect.poll(async () => (await current()).recheck_id).toBeTruthy();
            expect(await sql("select from pma_platform.tool_operations")).toHaveLength(0);
            expect(sent).toBe(1);
        } finally {
            await other.close();
            await server.close();
        }
    });
});
