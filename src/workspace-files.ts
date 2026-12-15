import { spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { once } from "node:events";
import { constants, promises as fs } from "node:fs";
import type { IncomingMessage, ServerResponse } from "node:http";
import { dirname, join } from "node:path";
import { json } from "node:stream/consumers";
import { pipeline } from "node:stream/promises";
import { fileURLToPath } from "node:url";
import { uploadSize, type FileAccess } from "./file-transfer.ts";
import type { ResourceManager } from "./resource-manager.ts";
import { ControlError, uuid } from "./tenant-control.ts";

const helper = fileURLToPath(new URL("./workspace-files.py", import.meta.url));
// Linux O_TMPFILE includes O_DIRECTORY. Node 24 exports only the latter.
const temporary = 0o20000000 | constants.O_DIRECTORY | constants.O_RDWR | constants.O_NOFOLLOW;

async function access(manager: ResourceManager, owner: FileAccess) {
    const { pool, storage } = manager.options;
    const {
        rows: [row],
    } = await pool.query<{ storage_pool_id: string | null; storage_receipt: string | null }>(
        `SELECT w.storage_pool_id,w.storage_receipt FROM pma_platform.workspaces w
         JOIN pma_platform.tenant_members m ON (w.tenant_id,w.assigned_user_id)=(m.tenant_id,m.user_id)
         JOIN pma_auth.session l ON l."userId"=m.user_id
         WHERE w.workspace_id=$1 AND m.tenant_id=$2 AND m.user_id=$3 AND l.id=$4 AND l."expiresAt">clock_timestamp()
           AND w.deleted_at IS NULL AND m.disabled_at IS NULL`,
        [owner.workspaceId, owner.tenantId, owner.userId, owner.loginId],
    );
    if (!row) throw new ControlError(404);
    if (row.storage_pool_id && row.storage_pool_id !== storage.poolId) throw new ControlError(503);
    return row.storage_receipt;
}

async function operate(
    root: string,
    operation: string,
    path: string,
    cursor: string,
    res: ServerResponse,
    fds: number[] = [],
) {
    const child = spawn("/usr/bin/python3", ["-I", helper, root, operation, path, cursor], {
        env: {},
        cwd: "/",
        stdio: ["ignore", "pipe", "ignore", "pipe", ...fds],
    });
    const done = once(child, "close").then(
        ([code]) => code,
        () => -1,
    );
    const output = child.stdout!;
    const stop = () => {
        child.kill("SIGKILL");
    };
    if (operation !== "publish") res.once("close", stop);
    try {
        const head = (await json(child.stdio[3] as NodeJS.ReadableStream)) as {
            status: number;
            size?: number;
            items?: unknown[];
            after?: string | null;
        };
        if (head.status >= 400) throw new ControlError(head.status);
        if (operation === "download") {
            res.writeHead(200, { "Content-Type": "application/octet-stream", "Content-Length": head.size! });
            await pipeline(output, res, { end: false });
        }
        if ((await done) !== 0) throw new ControlError(503);
        return head;
    } finally {
        res.off("close", stop);
        if (child.exitCode === null && child.signalCode === null) stop();
        await done;
    }
}

export async function serveFiles(manager: ResourceManager, req: IncomingMessage, res: ServerResponse) {
    const query = new URL(req.url!, "http://localhost").searchParams;
    const owner = {
        tenantId: uuid(query.get("tenantId")),
        userId: uuid(query.get("userId")),
        workspaceId: uuid(query.get("workspaceId")),
        loginId: uuid(query.get("loginId")),
    };
    const path = query.get("path") ?? "",
        operation = query.get("operation");
    const upload = operation === "publish";
    if (
        req.method !== (upload ? "POST" : "GET") ||
        (!upload && operation !== "list" && operation !== "download")
    )
        throw new ControlError(405);
    if (
        (!path && operation !== "list") ||
        Buffer.byteLength(path) > 4096 ||
        /[\0-\x1f\x7f\\]/.test(path) ||
        (path && path.split("/").some((p) => !p || p === "." || p === ".." || Buffer.byteLength(p) > 255))
    )
        throw new ControlError(400);
    const cursor = query.get("after") ?? "";
    if (cursor && (operation !== "list" || Buffer.byteLength(cursor) > 255 || /[\0-\x1f\x7f\\/]/.test(cursor)))
        throw new ControlError(400);
    const length = upload ? uploadSize(req) : 0;
    const receipt = await access(manager, owner);
    const volume = receipt
        ? await manager.options.storage.volume(owner.workspaceId, receipt)
        : upload
          ? await manager.withUpload(owner, async (volume) => volume)
          : undefined;
    res.setHeader("Content-Type", "application/json");
    if (!upload) {
        if (!volume) {
            if (path) throw new ControlError(404);
            return res.end(JSON.stringify({ items: [], after: null }));
        }
        const result = await operate(volume.path, operation!, path, cursor, res);
        return res.end(
            operation === "list" ? JSON.stringify({ items: result.items, after: result.after }) : undefined,
        );
    }
    const incoming = join(dirname(volume!.path), "incoming");
    try {
        await fs.mkdir(incoming, { mode: 0o700 });
    } catch (e) {
        if ((e as NodeJS.ErrnoException).code !== "EEXIST") throw e;
    }
    const file = await fs.open(incoming, temporary, 0o600);
    try {
        const hash = createHash("sha256");
        let size = 0;
        for await (const chunk of req) {
            size += chunk.length;
            if (size > length) throw new ControlError(413);
            hash.update(chunk);
            await file.writeFile(chunk);
        }
        if (!req.complete || size !== length || res.destroyed) throw new ControlError(400);
        await file.sync();
        await manager.withUpload(owner, async (current, lock) => {
            if (
                res.destroyed ||
                current.receipt !== volume!.receipt ||
                (await access(manager, owner)) !== current.receipt
            )
                throw new ControlError(409);
            await operate(current.path, "publish", path, "", res, [file.fd, lock]);
        });
        res.statusCode = 201;
        res.end(JSON.stringify({ path, size, sha256: hash.digest("hex") }));
    } finally {
        await file.close();
    }
}
