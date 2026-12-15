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
        api = createAccountServer({ ...settings, files: { url: privateUrl, secret: fileSecret } });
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
