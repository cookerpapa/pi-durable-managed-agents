import { commandHash, ToolExecutor } from "../src/tool-executor.ts";
import type { TaskId } from "@earendil-works/pi-durable";
import { createModels } from "@earendil-works/pi-ai/models";
import {
    fauxProvider,
    fauxAssistantMessage as message,
    fauxToolCall as tool,
} from "@earendil-works/pi-ai/providers/faux";
import { withCompleteToolCalls } from "../src/complete-tool-calls.ts";
import { randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import type { AddressInfo } from "node:net";
import { Pool } from "pg";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { createAccountServer } from "../src/account-api.ts";
import { provisionUser, accountAuthentication } from "../src/authentication.ts";
import { createOrganization } from "../src/tenant-control.ts";
import {
    startWakeScheduler,
    startSessionWorker,
    forkSession,
    listAgents,
    migratePostgres,
    PlatformTurns,
    SessionLeases,
    PlatformMailbox,
} from "../src/index.ts";

const origin = "https://chat.example";
const defaults = { agent: { model: { provider: "pma-test", modelId: "faux-1" } } };
const credentials = (username: string) => ({ username, password: randomBytes(24).toString("hex") });
const letter = (content: string) => ({ sessionId: randomUUID(), requestKey: randomUUID(), content, mode: "followUp" });
const base = process.env.PMA_TEST_DATABASE_URL;
describe.skipIf(!base)("account and tenant boundaries", () => {
    let databaseUrl: string;
    let admin: Pool,
        pool: Pool,
        db: string,
        secret: string,
        service: ReturnType<typeof createAccountServer>,
        url: string;
    const settings = () => ({ pool, origin, secret, defaults });
    async function listen(open?: boolean) {
        service = createAccountServer({ ...settings(), allowRegistration: open });
        service.server.listen(0, "127.0.0.1");
        await once(service.server, "listening");
        url = "http://127.0.0.1:" + (service.server.address() as AddressInfo).port;
    }
    beforeEach(async () => {
        secret = randomBytes(32).toString("hex");
        const source = new URL(base!);
        admin = new Pool({ connectionString: source.href });
        db = "accounts_" + randomUUID().replaceAll("-", "");
        await admin.query("CREATE DATABASE " + db);
        source.pathname = "/" + db;
        databaseUrl = source.href;
        pool = new Pool({ connectionString: databaseUrl });
        await migratePostgres(pool);
        await migratePostgres(pool);
    });
    afterEach(async () => {
        await service?.close();
        await pool.end();
        await admin.query("DROP DATABASE " + db);
        await admin.end();
    });
    function call(path: string, cookie = "", body?: object, site = origin) {
        return fetch(url + "/v1/" + path, {
            method: body ? "POST" : "GET",
            headers: { "content-type": "application/json", origin: site, cookie },
            body: body ? JSON.stringify(body) : undefined,
        });
    }
    async function login(values: ReturnType<typeof credentials>) {
        const response = await call("auth/login", "", values);
        expect(response.status).toBe(204);
        expect(await response.text()).toBe("");
        const cookie = response.headers.get("set-cookie")!;
        expect(cookie).toMatch(/HttpOnly/i);
        expect(cookie).toMatch(/Secure/i);
        return cookie.split(";")[0];
    }
    async function account(username: string) {
        const values = credentials(username);
        const { userId } = await provisionUser(settings(), values);
        const cookie = await login(values);
        const me = await (await call("me", cookie)).json();
        expect(me.userId).toBe(userId);
        expect(me.spaces).toHaveLength(1);
        return { cookie, userId, tenant: me.spaces[0].tenantId };
    }
    it("keeps registration closed by default and provisions a personal space with the operator command", async () => {
        await accountAuthentication(settings()).checkSchema();
        await listen();
        expect((await call("auth/register", "", credentials("first"))).status).toBe(403);
        expect((await fetch(url + "/api/auth/sign-up/email", { method: "POST", headers: { origin } })).status).toBe(
            404,
        );
        const { cookie, tenant } = await account("First");
        const workspaces = await (await call("tenants/" + tenant + "/workspaces", cookie)).json();
        expect(workspaces).toEqual([{ name: "Default", workspaceId: expect.any(String) }]);
        expect((await call("auth/logout", cookie, {}, "https://other.example")).status).toBe(403);
        expect((await call("auth/logout", cookie, {})).status).toBe(204);
        expect((await call("me", cookie)).status).toBe(401);
        expect((await pool.query("SELECT FROM pma_platform.sessions")).rowCount).toBe(0);
    });
    it("uses one atomic sign-up for user, password, membership and workspace", async () => {
        await listen(true);
        const details = credentials("test_user");
        await pool.query(`CREATE FUNCTION fail_credentials() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'Reject credential insertion'; END $$;
            CREATE TRIGGER fail_credentials BEFORE INSERT ON pma_auth.account FOR EACH ROW EXECUTE FUNCTION fail_credentials()`);
        expect((await call("auth/register", "", details)).ok).toBe(false);
        for (const table of [
            'pma_auth."user"',
            "pma_auth.account",
            "pma_platform.tenant_members",
            "pma_platform.tenants",
            "pma_platform.workspaces",
        ]) {
            expect((await pool.query("SELECT FROM " + table)).rowCount).toBe(0);
        }
        await pool.query("DROP TRIGGER fail_credentials ON pma_auth.account");
        const statuses = await Promise.all([1, 2].map(async () => (await call("auth/register", "", details)).status));
        expect(statuses.filter((x) => x === 201)).toHaveLength(1);
        expect((await pool.query("SELECT FROM pma_platform.workspaces")).rowCount).toBe(1);
        await login(details);
        expect((await call("auth/login", "", credentials("test_user"))).status).toBe(401);
    });
    it("allocates the first Turn exactly once with the authenticated member's Default and stops only their organization work", async () => {
        await listen();
        const a = await account("admin1"),
            b = await account("worker1");
        const { tenantId } = await createOrganization(pool, a.userId, "Acme");
        const org = "tenants/" + tenantId + "/";
        const member = org + "members/" + b.userId + "/";
        const personal = "tenants/" + b.tenant + "/";
        expect((await call(org + "sessions", b.cookie)).status).toBe(404);
        expect((await call(member + "add", a.cookie, {})).status).toBe(200);
        const [w1] = await (await call(org + "workspaces", a.cookie)).json();
        const [w2] = await (await call(org + "workspaces", b.cookie)).json();
        const [w3] = await (await call(personal + "workspaces", b.cookie)).json();
        for (const workspaceId of [w1.workspaceId, w3.workspaceId]) {
            expect((await call(org + "sessions", b.cookie, { ...letter("no"), workspaceId })).status).toBe(404);
        }
        expect((await pool.query("SELECT FROM pma_platform.session_fencing")).rowCount).toBe(0);
        const msg = letter("one");
        const endpoint = org + "sessions/" + msg.sessionId + "/";
        const posted = await Promise.all(
            [1, 2].map(() => call(org + "sessions", b.cookie, { ...msg, senderId: a.userId })),
        );
        expect(posted.map((r) => r.status)).toEqual([200, 200]);
        expect(await posted[0].json()).toEqual(await posted[1].json());
        expect((await pool.query("SELECT sender_id FROM pma_platform.user_or_agent_messages")).rows).toEqual([
            { sender_id: b.userId },
        ]);
        expect(
            (await pool.query("SELECT workspace_snapshot->>'workspaceId' AS w FROM pma_platform.turns")).rows,
        ).toEqual([{ w: w2.workspaceId }]);
        expect(await (await call(org + "sessions", a.cookie)).json()).toEqual([]);
        expect((await call(endpoint + "messages", a.cookie, letter("hidden"))).status).toBe(404);
        expect((await call(endpoint + "workspace", b.cookie, { workspaceId: w1.workspaceId })).status).toBe(404);
        expect((await call(endpoint + "workspace", b.cookie, { cwd: "/workspace/../etc" })).status).toBe(400);
        expect((await call(endpoint + "workspace", b.cookie, { cwd: "/workspace/new" })).status).toBe(409);
        expect((await call(member + "disable", b.cookie, {})).status).toBe(403);
        const own = letter("own");
        expect((await call(personal + "sessions", b.cookie, own)).status).toBe(200);
        expect((await call(member + "disable", a.cookie, {})).status).toBe(200);
        const turns = new PlatformTurns(pool);
        expect(await turns.active(msg.sessionId)).toBeUndefined();
        expect((await turns.active(own.sessionId))?.state).toBe("queued");
        expect((await call(endpoint + "messages", b.cookie, letter("disabled"))).status).toBe(404);
        expect((await call(member + "enable", a.cookie, {})).status).toBe(200);
        await new PlatformMailbox(pool).accept(
            { sessionId: msg.sessionId },
            { source: "schedule", senderId: "daily", requestKey: "date", content: "later", mode: "steer" },
        );
        expect(await turns.active(msg.sessionId)).toBeUndefined();
        expect((await call(endpoint + "messages", b.cookie, letter("new"))).status).toBe(200);
        const [active] = await new SessionLeases(pool, 30000).claimBatch(1, [], msg.sessionId);
        expect(active.sessionId).toBe(msg.sessionId);
        await call(member + "disable", a.cookie, {});
        expect((await turns.active(msg.sessionId))?.stopRequested).toBe(true);
        const command = { name: "echo", arguments: { text: "late" } };
        const executor = new ToolExecutor(pool, async () => {
            throw new Error("Disabled work must not dispatch");
        });
        const address = {
            sessionId: msg.sessionId,
            id: randomUUID(),
            taskId: 42 as TaskId,
            epoch: active.epoch,
            deadline: Date.now() + 30000,
            commandHash: commandHash(command),
        };
        expect(await executor.submit({ address, command, epoch: active.epoch, leaseId: active.leaseId })).toBe(
            "stopped",
        );
        await expect(
            new PlatformMailbox(pool).accept(
                { sessionId: msg.sessionId },
                { source: "schedule", senderId: "daily", requestKey: "tomorrow", content: "late", mode: "steer" },
            ),
        ).rejects.toMatchObject({ code: "PMA07" });
    });

    it("upgrades shared workspace snapshots without changing each Turn's directory or authorization", async () => {
        await listen();
        const { cookie, tenant } = await account("workspace_owner");
        const prefix = "tenants/" + tenant + "/";
        const [shared] = await (await call(prefix + "workspaces", cookie)).json();
        const jobs = ["api", "ui", "docs"].map((folder) => ({ ...letter(folder), cwd: "/workspace/" + folder }));
        for (const job of jobs) expect((await call(prefix + "sessions", cookie, job)).status).toBe(200);
        await pool.query(`
            UPDATE pma_platform.user_or_agent_messages SET state='handed_off';
            UPDATE pma_platform.turns SET state='sleeping',wake_at=now()+interval '1 hour'
                WHERE workspace_snapshot->>'cwd'='/workspace/ui';
            UPDATE pma_platform.turns SET state='completed',finished_at=now()
                WHERE workspace_snapshot->>'cwd'='/workspace/docs'
        `);
        const readTurns = async () => (await pool.query(`
            SELECT session_id,id,state,workspace_snapshot,wake_at,finished_at
            FROM pma_platform.turns ORDER BY session_id
        `)).rows;
        const before = await readTurns();
        expect(before.map(t => t.state).sort()).toEqual(["completed", "queued", "sleeping"]);
        await pool.query(`
            ALTER TABLE pma_platform.sessions DROP CONSTRAINT assigned_workspace_required, ADD COLUMN sandbox_type text;
            UPDATE pma_platform.sessions SET sandbox_type=CASE WHEN cwd='/workspace/ui' THEN 'boxlite' ELSE 'cube' END;
            ALTER TABLE pma_platform.sessions ADD CHECK
                (tenant_id IS NULL OR (workspace_id IS NOT NULL AND cwd IS NOT NULL AND sandbox_type IS NOT NULL));
            UPDATE pma_platform.turns t SET workspace_snapshot=t.workspace_snapshot||jsonb_build_object('sandboxType',s.sandbox_type)
                FROM pma_platform.sessions s WHERE s.session_id=t.session_id;
            UPDATE pma_platform.session_fencing SET epoch_reserved=true
        `);
        await expect(migratePostgres(pool)).rejects.toThrow("Drain writers");
        expect((await readTurns()).every(t => t.workspace_snapshot.sandboxType)).toBe(true);
        await pool.query("UPDATE pma_platform.session_fencing SET epoch_reserved=false");
        await migratePostgres(pool);
        await migratePostgres(pool);
        expect(await readTurns()).toEqual(before);
        expect((await pool.query(`SELECT FROM information_schema.columns WHERE table_schema='pma_platform'
            AND table_name='sessions' AND column_name='sandbox_type'`)).rowCount).toBe(0);
        const lease = (await new SessionLeases(pool, 30000).claimNext())!;
        const workspace = { workspaceId: shared.workspaceId, cwd: jobs[0].cwd };
        expect(lease.turn.workspace).toEqual(workspace);
        const command = { name: "echo", arguments: { text: "test" } };
        const dispatch: unknown[] = [];
        const executor = new ToolExecutor(pool, async job => { dispatch.push(job.workspace); });
        const address = { sessionId: lease.sessionId, id: randomUUID(), taskId: 42 as TaskId, epoch: lease.epoch,
            deadline: Date.now()+30000, commandHash: commandHash(command) };
        const request = { address, command, epoch: lease.epoch, leaseId: lease.leaseId };
        expect(await executor.submit(request)).toBe("accepted");
        expect(await executor.submit(request)).toBe("duplicate");
        expect(dispatch).toEqual([workspace]);
    });

    it("runs the initial message and keeps delegated agents and forks with their assigned member", async () => {
        await listen();
        const a = await account("one"),
            b = await account("two");
        const prefix = "tenants/" + a.tenant + "/";
        const [own] = await (await call(prefix + "workspaces", a.cookie)).json();
        const [other] = await (await call("tenants/" + b.tenant + "/workspaces", b.cookie)).json();
        const source = letter("review");
        const errors: unknown[] = [];
        const scheduler = await startWakeScheduler({ databaseUrl, secret });
        const models = createModels();
        const faux = fauxProvider({ api: "pma-test-model", provider: "pma-test", tokensPerSecond: 1_000_000 });
        models.setProvider(faux.provider);
        faux.setResponses([
            message(tool("subagent", { name: "helper", context: "branch", task: "review" }), { stopReason: "toolUse" }),
            message("done"),
            message("done"),
        ]);
        const worker = startSessionWorker({
            pool,
            models,
            agent: defaults.agent,
            secret,
            maxSessions: 2,
            leaseMs: 30000,
            schedulerUrl: `ws://127.0.0.1:${scheduler.port}/worker`,
            onError: (e) => errors.push(e),
        });
        try {
            const spoofedId = randomUUID();
            const response = await call(prefix + "sessions", a.cookie, { ...source, senderId: b.userId, messageId: spoofedId });
            expect(response.status).toBe(200);
            const accepted = await response.json();
            expect(accepted).toEqual({ sessionId: source.sessionId, messageId: expect.any(String) });
            expect(accepted.messageId).not.toBe(spoofedId);
            expect(await (await call(prefix + "sessions", a.cookie, source)).json()).toEqual(accepted);
            await expect
                .poll(
                    async () => (await pool.query("SELECT FROM pma_platform.turns WHERE state='completed'")).rowCount,
                    { timeout: 5000 },
                )
                .toBe(2);
            const { rows: inputs } = await pool.query(`
                SELECT record::json->'data' AS mail FROM pi_durable.entries
                WHERE session_id=$1 AND record::json->>'kind'='pma.mail'
            `, [source.sessionId]);
            expect(inputs).toEqual([{ mail: { source: "user", senderId: a.userId, messageId: accepted.messageId } }]);
            const [child] = await listAgents(pool, source.sessionId);
            expect(child.parentSessionId).toBe(source.sessionId);
            const answer = Number(
                (
                    await pool.query("SELECT max(id) AS last FROM pi_durable.entries WHERE session_id=$1", [
                        source.sessionId,
                    ])
                ).rows[0].last,
            );
            const fork = randomUUID();
            await forkSession(
                pool,
                source.sessionId,
                answer as import("@earendil-works/pi-durable").EntryId,
                fork,
                defaults.agent,
            );
            const rows = await (await call(prefix + "sessions", a.cookie)).json();
            expect(rows.map((s: { workspaceId: string }) => s.workspaceId)).toEqual(Array(3).fill(own.workspaceId));
            await expect(
                forkSession(
                    pool,
                    source.sessionId,
                    answer as import("@earendil-works/pi-durable").EntryId,
                    randomUUID(),
                    {
                        ...defaults.agent,
                        workspace: { workspaceId: other.workspaceId, cwd: "/workspace" },
                    },
                ),
            ).rejects.toMatchObject({ code: "PMA07" });
            expect(errors).toEqual([]);
        } finally {
            await worker.stop(1500);
            await scheduler.close();
        }
    });
    it("refuses generation and compaction at the model port before reaching the provider", async () => {
        const models = createModels();
        const faux = fauxProvider();
        models.setProvider(faux.provider);
        const gated = withCompleteToolCalls(models, true, async () => false);
        const ctx = { messages: [] };
        const stream = gated.streamSimple(faux.getModel(), ctx);
        expect((await stream.result()).stopReason).toBe("aborted");
        expect((await gated.completeSimple(faux.getModel(), ctx)).stopReason).toBe("aborted");
        expect(faux.state.callCount).toBe(0);
    });
});
