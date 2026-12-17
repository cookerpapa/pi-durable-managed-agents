import { createHash, randomBytes, randomUUID as uuid } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, mkdir, readdir, readFile, rm, symlink, writeFile } from "node:fs/promises";
import { request } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Pool } from "pg";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createAccountServer } from "../src/account-api.ts";
import { provisionUser } from "../src/authentication.ts";
import { SessionLeases } from "../src/session-leases.ts";
import { PlatformTurns } from "../src/platform-turns.ts";
import { commandHash } from "../src/tool-executor.ts";
import { mcpCatalog, skillCatalog } from "../src/catalog-client.ts";
import { sandboxClient } from "../src/sandbox-service.ts";
import type { TaskId } from "@earendil-works/pi-durable";
import { migratePostgres } from "../src/postgres.ts";
import { startSandboxService } from "../src/sandbox-service.ts";
import { WorkspaceStorage } from "../src/workspace-storage.ts";
import { maxUpload } from "../src/file-transfer.ts";

const base = process.env.PMA_TEST_DATABASE_URL;
describe.skipIf(!base)("workspace file service", () => {
    let admin: Pool, pool: Pool, root: string, privateUrl: string, url: string;
    let api: ReturnType<typeof createAccountServer>, sandbox: Awaited<ReturnType<typeof startSandboxService>>;
    const database = "files_" + uuid().replaceAll("-", "");
    const origin = "https://files.example",
        secret = uuid(),
        fileSecret = uuid();
    const mcpToken = uuid();
    const mcpCalls: string[] = [];
    let beforeCall = async () => {};
    let cookie: string, other: string, tenant: string;
    const action = async (path: string, body?: object, login = cookie) =>
        fetch(url + path, {
            method: body ? "POST" : "GET",
            headers: { origin, cookie: login, "content-type": "application/json" },
            body: body ? JSON.stringify(body) : undefined,
        });
    const dir = async () =>
        (await (await action("tenants/" + tenant + "/workspaces", { name: uuid() })).json())
            .workspaceId as string;
    const endpoint = (w: string) => "tenants/" + tenant + "/workspaces/" + w;
    const upload = (w: string, path: string, bytes: Uint8Array, login = cookie, site = origin) =>
        fetch(url + endpoint(w) + "/files?path=" + encodeURIComponent(path), {
            method: "POST",
            headers: { cookie: login, origin: site, "content-type": "application/octet-stream" },
            body: Buffer.from(bytes),
        });
    const get = (w: string, path: string, login = cookie) =>
        action(endpoint(w) + "/download?path=" + encodeURIComponent(path), undefined, login);
    const list = async (w: string, path = "") =>
        (await action(endpoint(w) + "/files?path=" + encodeURIComponent(path))).json();

    beforeAll(async () => {
        admin = new Pool({ connectionString: base });
        await admin.query("CREATE DATABASE " + database);
        const u = new URL(base!);
        u.pathname = "/" + database;
        pool = new Pool({ connectionString: u.href });
        await migratePostgres(pool);
        root = await mkdtemp(join(tmpdir(), "files-"));
        const storage = new WorkspaceStorage({ poolId: uuid(), root });
        await storage.initialize();
        const fileLocks = join(root, "locks");
        await mkdir(fileLocks, { mode: 0o700 });
        const unexpected = async () => {
            throw Error("No VM expected");
        };
        sandbox = await startSandboxService({
            pool,
            backend: "files",
            mcp: {
                key: randomBytes(32),
                remote: {
                    async list({ token }) {
                        if (token !== mcpToken) throw Error("Unauthorized");
                        return [
                            {
                                name: "create_issue",
                                description: "Create issue",
                                parameters: { type: "object", properties: {} },
                            },
                        ];
                    },
                    async call({ token }, name, _args, _deadline, allowed) {
                        if (token !== mcpToken) throw Error("Invalid credential");
                        await beforeCall();
                        if (!(await allowed())) return { isError: true, text: "Revoked" };
                        mcpCalls.push(name);
                        return { text: "Created #42", isError: false };
                    },
                },
            },
            storage,
            fileLocks,
            secret,
            fileSecret,
            provider: {
                create: unexpected,
                find: unexpected,
                inspect: unexpected,
                destroy: unexpected,
                execute: unexpected,
                close: async () => {},
            },
        });
        privateUrl = "http://127.0.0.1:" + sandbox.port;
        const settings = {
            pool,
            origin,
            secret: uuid(),
            defaults: { agent: { model: { provider: "local", modelId: "test" } } },
        };
        api = createAccountServer({ ...settings, mcpEnabled:true, files: { url: privateUrl, secret: fileSecret } });
        api.server.listen(0, "127.0.0.1");
        await once(api.server, "listening");
        url = "http://127.0.0.1:" + (api.server.address() as AddressInfo).port + "/v1/";
        async function account(username: string) {
            const credentials = { username, password: uuid() };
            await provisionUser(settings, credentials);
            const login = await action("auth/login", credentials, "");
            return login.headers.get("set-cookie")!.split(";")[0];
        }
        cookie = await account("writer");
        other = await account("another");
        tenant = (await (await action("me")).json()).spaces[0].tenantId;
    }, 15000);
    afterAll(async () => {
        await api?.close();
        await sandbox?.close();
        await pool.end();
        await admin.query("DROP DATABASE " + database);
        await admin.end();
        await rm(root, { recursive: true });
    });

    it("installs Skill folders atomically, scopes them by owner and needs no VM", async () => {
        const w = await dir(),
            sibling = await dir();
        const skills = (w: string, body?: object, login = cookie) =>
            action(endpoint(w) + "/skills", body, login);
        const getItems = async (w: string) => {
            const r = await skills(w);
            expect(r.status).toBe(200);
            return (await r.json()).items;
        };
        expect(await getItems(w)).toEqual([]);
        expect(await readdir(root)).not.toContain(w);
        await upload(w, "start", new Uint8Array(1));
        const base = join(root, w, "data", "pkg");
        await mkdir(join(base, "scripts"), { recursive: true });
        const header = "---\nname: review\ndescription: Code review\n---\nRead only on demand.";
        await writeFile(join(base, "SKILL.md"), header);
        await writeFile(join(base, "scripts", "example.sh"), "echo example", { mode: 0o755 });
        const install = { action: "install", source: "/workspace/pkg" };
        expect((await skills(w, install, other)).status).toBe(404);
        expect((await skills(w, { ...install, source: "/workspace/../pkg" })).status).toBe(400);
        const pair = await Promise.all([skills(w, install), skills(w, install)]);
        expect(pair.map((r) => r.status).sort()).toEqual([200, 409]);
        expect((await get(w, ".agents/skills/review/scripts/example.sh")).status).toBe(200);
        expect(await getItems(sibling)).toEqual([]);
        const promote = { ...install, scope: "user" };
        expect((await skills(w, promote)).status).toBe(200);
        expect((await skills(w, promote)).status).toBe(409);
        expect(await getItems(w)).toMatchObject([
            { scope: "workspace", name: "review", path: "/workspace/.agents/skills/review/SKILL.md" },
            { scope: "user", name: "review", path: "/skills/review/SKILL.md" },
        ]);
        expect(await getItems(sibling)).toMatchObject([{ scope: "user", name: "review" }]);
        expect((await skills(sibling, undefined, other)).status).toBe(404);
        const otherTenant = (await (await action("me", undefined, other)).json()).spaces[0].tenantId;
        const path = "tenants/" + otherTenant + "/workspaces";
        const [otherSpace] = await (await action(path, undefined, other)).json();
        expect(
            (await (await action(path + "/" + otherSpace.workspaceId + "/skills", undefined, other)).json())
                .items,
        ).toEqual([]);
        expect((await skills(w, { action: "remove", name: "review" })).status).toBe(200);
        expect((await skills(sibling, { action: "remove", name: "review", scope: "user" })).status).toBe(200);
        await symlink("/etc/passwd", join(base, "bad"));
        expect((await skills(w, promote)).status).toBe(400);
        expect((await skills(w, install)).status).toBe(400);
        expect(await getItems(w)).toEqual([]);
        expect(await getItems(sibling)).toEqual([]);
        expect((await pool.query("SELECT FROM pma_platform.workspace_allocations")).rowCount).toBe(0);
    });

    it("streams a binary file through the signed-in account without a VM or Turn", async () => {
        const w = await dir();
        expect(await list(w)).toEqual({ items: [], after: null });
        expect(await readdir(root)).not.toContain(w);
        const bytes = randomBytes(2 * 1024 * 1024 + 29);
        const name = "文件 % #1.zip";
        const result = await upload(w, name, bytes);
        expect(result.status).toBe(201);
        expect(await result.json()).toEqual({
            path: name,
            size: bytes.length,
            sha256: createHash("sha256").update(bytes).digest("hex"),
        });
        expect((await list(w)).items).toEqual([{ kind: "file", name, size: bytes.length }]);
        const back = await get(w, name);
        expect(back.status).toBe(200);
        expect(back.headers.get("content-disposition")).toContain("attachment;");
        expect(Buffer.from(await back.arrayBuffer()).equals(bytes)).toBe(true);
        expect((await upload(w, name, Buffer.from("new"))).status).toBe(409);
        expect((await readFile(join(root, w, "data", name))).equals(bytes)).toBe(true);
        expect((await upload(w, "empty", Buffer.alloc(0))).status).toBe(201);
        expect((await get(w, "empty")).status).toBe(200);
        expect(await readdir(join(root, w, "incoming"))).toEqual([]);
        for (const table of ["workspace_allocations", "turns", "tool_operations"])
            expect((await pool.query("SELECT FROM pma_platform." + table)).rowCount).toBe(0);
    }, 12000);

    it("keeps the tool token, other users, traversal, special paths and symlinks outside the file API", async () => {
        const w = await dir();
        expect((await action(endpoint(w) + "/files", undefined, other)).status).toBe(404);
        expect((await get(w, "a", "")).status).toBe(401);
        expect((await upload(w, "test", Buffer.from("x"), other)).status).toBe(404);
        expect((await upload(w, "test", Buffer.from("x"), cookie, "https://other.example")).status).toBe(403);
        expect(
            (
                await fetch(privateUrl + "/files?operation=list", {
                    headers: { authorization: "Bearer " + secret },
                })
            ).status,
        ).toBe(401);
        expect(
            (
                await fetch(privateUrl + "/tools", {
                    method: "POST",
                    headers: { authorization: "Bearer " + fileSecret },
                })
            ).status,
        ).toBe(401);
        for (const path of ["../.pma-volume", "/workspace/a", "x//y", "x/./y", "x\\y", "a\0b"]) {
            expect((await upload(w, path, Buffer.from("x"))).status).toBe(400);
            expect((await get(w, path)).status).toBe(400);
        }
        expect((await upload(w, "first", Buffer.from("x"))).status).toBe(201);
        const home = join(root, w, "data");
        await symlink(join(root, w), join(home, "external"));
        await symlink(join(root, w, ".pma-volume"), join(home, "marker"));
        expect((await get(w, "marker")).status).toBe(400);
        expect((await upload(w, "marker", Buffer.from("x"))).status).toBe(409);
        expect((await upload(w, "external/test", Buffer.from("x"))).status).toBe(400);
        expect((await get(w, "external/.pma-volume")).status).toBe(400);
        expect((await action(endpoint(w) + "/files?path=external")).status).toBe(400);
        expect((await list(w)).items.find((item: { name: string }) => item.name === "external").kind).toBe(
            "other",
        );
        await mkdir(join(home, "目录"));
        const statuses = await Promise.all(
            ["left", "right"].map(async (v) => (await upload(w, "目录/new", Buffer.from(v))).status),
        );
        expect(statuses.sort()).toEqual([201, 409]);
        expect(["left", "right"]).toContain(await (await get(w, "目录/new")).text());
        expect((await list(w, "目录")).items[0].name).toBe("new");
    });

    it("uses the last visible name as the exclusive continuation for each directory page", async () => {
        const w = await dir();
        expect((await upload(w, "000", Buffer.alloc(0))).status).toBe(201);
        const data = join(root, w, "data");
        for (let i = 1; i <= 201; i++) await writeFile(join(data, String(i).padStart(3, "0")), String(i));
        const page = await list(w);
        expect(page.items).toHaveLength(200);
        expect(page.after).toBe("199");
        const next = await (await action(endpoint(w) + "/files?after=" + page.after)).json();
        expect(next.after).toBeNull();
        expect(next.items.map((file: { name: string }) => file.name)).toEqual(["200", "201"]);
        expect((await action(endpoint(w) + "/files?after=%00")).status).toBe(400);
        expect((await action(endpoint(w) + "/files?path=missing")).status).toBe(404);
        expect((await upload(w, "missing/file", Buffer.from("x"))).status).toBe(404);
    });

    function slow(w: string, size: number) {
        const req = request(url + endpoint(w) + "/files?path=slow", {
            method: "POST",
            headers: { origin, cookie, "content-length": size, "content-type": "application/octet-stream" },
        });
        req.on("error", () => {});
        return req;
    }
    it("holds no allocation during transfer and refuses publication after deletion", async () => {
        const w = await dir();
        const req = slow(w, 8);
        const response = once(req, "response");
        req.write("1234");
        await expect.poll(() => readdir(join(root, w)).catch(() => [])).toContain("incoming");
        expect((await pool.query("SELECT FROM pma_platform.workspace_allocations")).rowCount).toBe(0);
        expect((await list(w)).items).toEqual([]);
        expect((await action(endpoint(w) + "/delete", {})).status).toBe(200);
        req.end("5678");
        const [reply] = await response;
        expect(reply.statusCode).toBe(404);
        reply.resume();
        await sandbox.manager.sweep();
        await expect.poll(async () => (await readdir(root)).includes(w)).toBe(false);
        await expect
            .poll(
                async () =>
                    (
                        await pool.query(
                            "SELECT storage_receipt FROM pma_platform.workspaces WHERE workspace_id=$1",
                            [w],
                        )
                    ).rows[0].storage_receipt,
            )
            .toBeNull();
    });
    it("rejects oversized transfers early and never publishes an interrupted body", async () => {
        const w = await dir();
        const big = slow(w, maxUpload + 1);
        const status = once(big, "response");
        big.flushHeaders();
        const [reply] = await status;
        expect(reply.statusCode).toBe(413);
        reply.resume();
        big.destroy();
        const req = slow(w, 128);
        req.write("partial");
        await expect.poll(() => readdir(join(root, w)).catch(() => [])).toContain("incoming");
        req.destroy();
        expect((await list(w)).items).toEqual([]);
        expect(await readdir(join(root, w, "incoming"))).toEqual([]);
        expect((await upload(w, "slow", Buffer.from("retry"))).status).toBe(201);
    });

    it("checks Worker ownership, accepts one Skill operation and denies another after Stop", async () => {
        const w = await dir();
        await upload(w, "seed", new Uint8Array(1));
        const originDir = join(root, w, "data", "demo");
        await mkdir(originDir);
        await writeFile(join(originDir, "SKILL.md"), "---\nname: demo\ndescription: A test\n---\nbody");
        const sessionId = uuid();
        const first = await action("tenants/" + tenant + "/sessions", {
            sessionId,
            requestKey: uuid(),
            workspaceId: w,
            content: "test",
            mode: "steer",
        });
        expect(first.status).toBe(200);
        const [lease] = await new SessionLeases(pool, 30000).claimBatch(1, [], sessionId);
        const catalog = skillCatalog(privateUrl, secret);
        expect(await catalog(lease)).toEqual([]);
        await expect(catalog({ ...lease, leaseId: uuid() })).rejects.toThrow();
        await expect(skillCatalog(privateUrl, fileSecret)(lease)).rejects.toThrow();
        const send = sandboxClient(privateUrl, secret).submit;
        const command = { name: "skill", arguments: { action: "install", source: "/workspace/demo" } };
        const address = {
            sessionId,
            epoch: lease.epoch,
            taskId: 12 as TaskId,
            id: uuid(),
            deadline: Date.now() + 90000,
            commandHash: commandHash(command),
        };
        const request = { address, epoch: lease.epoch, leaseId: lease.leaseId, command };
        expect(await send(request)).toBe("accepted");
        expect(await send(request)).toBe("duplicate");
        await expect
            .poll(async () => await catalog(lease))
            .toMatchObject([{ name: "demo", scope: "workspace" }]);
        expect(
            (await pool.query("SELECT FROM pma_platform.tool_operations WHERE session_id=$1", [sessionId]))
                .rowCount,
        ).toBe(1);
        const turns = new PlatformTurns(pool);
        await turns.requestStop(sessionId, lease.turn.id);
        expect(await send({ ...request, address: { ...address, taskId: 13 as TaskId, id: uuid() } })).toBe(
            "stopped",
        );
        await expect(catalog(lease)).rejects.toThrow();
    });

    it("shares only explicitly granted MCP connections and fences stale tool names", async () => {
        const a = await dir(),
            b = await dir();
        const mcp = (w: string, body?: object, login = cookie) => action(endpoint(w) + "/mcp", body, login);
        const add = { action: "add", name: "gitlab", endpoint: "https://git.example/mcp", token: mcpToken };
        const response = await mcp(a, add);
        expect(response.status).toBe(200);
        const data = await response.json();
        expect(JSON.stringify(data)).not.toContain(mcpToken);
        const [conn] = data.connections;
        expect(conn).toMatchObject({ enabled: false, authenticated: true, tools: ["create_issue"] });
        const {
            rows: [row],
        } = await pool.query("SELECT credential FROM pma_platform.mcp_connections WHERE id=$1", [conn.id]);
        expect(row.credential.includes(mcpToken)).toBe(false);
        const op = (action: string) => ({ action, id: conn.id });
        expect((await mcp(a, op("grant"), other)).status).toBe(404);
        const otherTenant = (await (await action("me", undefined, other)).json()).spaces[0].tenantId;
        const otherPath = "tenants/" + otherTenant + "/workspaces";
        const [foreign] = await (await action(otherPath, undefined, other)).json();
        expect(
            (await action(otherPath + "/" + foreign.workspaceId + "/mcp", op("grant"), other)).status,
        ).toBe(404);
        const start = async (workspaceId: string) => {
            const sessionId = uuid();
            expect(
                (
                    await action("tenants/" + tenant + "/sessions", {
                        sessionId,
                        requestKey: uuid(),
                        workspaceId,
                        content: "test",
                        mode: "steer",
                    })
                ).status,
            ).toBe(200);
            const [lease] = await new SessionLeases(pool, 30000).claimBatch(1, [], sessionId);
            return lease;
        };
        const first = await start(a),
            second = await start(a),
            sibling = await start(b);
        const catalog = mcpCatalog(privateUrl, secret);
        expect(await catalog(first)).toEqual([]);
        expect((await mcp(a, op("grant"))).ok).toBe(true);
        const tools = await catalog(first);
        expect(tools).toHaveLength(1);
        expect(JSON.stringify(tools)).not.toContain(mcpToken);
        expect(JSON.stringify(tools)).not.toContain(add.endpoint);
        expect(await catalog(second)).toEqual(tools);
        expect(await catalog(sibling)).toEqual([]);
        await expect(catalog({ ...first, leaseId: uuid() })).rejects.toThrow();
        await expect(mcpCatalog(privateUrl, fileSecret)(first)).rejects.toThrow();
        const send = sandboxClient(privateUrl, secret).submit;
        async function invoke(taskId: number, name: string, lease = first) {
            const { sessionId, leaseId, epoch } = lease;
            const command = { name, arguments: {} };
            const address = {
                sessionId,
                epoch,
                taskId: taskId as TaskId,
                id: uuid(),
                deadline: Date.now() + 50000,
                commandHash: commandHash(command),
            };
            const req = { address, command, epoch, leaseId };
            expect(await send(req)).toBe("accepted");
            expect(await send(req)).toBe("duplicate");
            const result = async () =>
                (
                    await pool.query(
                        "SELECT content->>'result' AS result FROM pma_platform.tool_operations WHERE session_id=$1 AND task_id=$2",
                        [sessionId, taskId],
                    )
                ).rows[0]?.result;
            await expect.poll(result).toBeTruthy();
            return JSON.parse(await result());
        }
        expect(await invoke(13, tools[0].name)).toEqual({ isError: false, text: "Created #42" });
        expect((await invoke(14, tools[0].name, sibling)).isError).toBe(true);
        beforeCall = async () => {
            await mcp(a, op("revoke"));
        };
        expect((await invoke(15, tools[0].name)).text).toBe("Revoked");
        beforeCall = async () => {};
        expect(await catalog(first)).toEqual([]);
        await mcp(a, op("grant"));
        expect((await catalog(first))[0].name).not.toBe(tools[0].name);
        expect((await invoke(16, tools[0].name)).isError).toBe(true);
        expect(mcpCalls).toEqual(["create_issue"]);
        await mcp(b, op("grant"));
        expect((await catalog(sibling))[0].name).not.toBe((await catalog(first))[0].name);
        expect((await mcp(a, op("refresh"))).ok).toBe(true);
        expect((await mcp(b, op("delete"))).ok).toBe(true);
        expect(await catalog(first)).toEqual([]);
        expect(await catalog(sibling)).toEqual([]);
        expect(
            (await pool.query("SELECT FROM pma_platform.mcp_grants WHERE connection_id=$1", [conn.id]))
                .rowCount,
        ).toBe(0);
        expect(await readdir(root)).not.toContain(a);
    });

    it("rechecks the login when the last bytes arrive", async () => {
        const w = await dir();
        const req = slow(w, 8);
        const response = once(req, "response");
        req.write("1234");
        await expect.poll(() => readdir(join(root, w)).catch(() => [])).toContain("incoming");
        expect((await action("auth/logout", {})).ok).toBe(true);
        req.end("5678");
        const [reply] = await response;
        expect(reply.statusCode).toBe(404);
        reply.resume();
        expect(await readdir(join(root, w, "data"))).toEqual([]);
    });
});
