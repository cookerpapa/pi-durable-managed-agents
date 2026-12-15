import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdir, open, readFile, realpath, rm, stat, statfs } from "node:fs/promises";
import { join, resolve, sep } from "node:path";
import { promisify } from "node:util";
import { uuid } from "./tenant-control.ts";

const execute = promisify(execFile);
export type Volume = { workspaceId: string; receipt: string; path: string; skills?: string };
export type StorageOptions = { root: string; poolId: string; ceph?: { filesystem: string; group: string } };

async function createMarker(path: string, identity: string) {
    const file = await open(path, "wx", 0o600);
    try {
        await file.writeFile(identity);
        await file.sync();
    } finally {
        await file.close();
    }
}

async function syncDirectory(path: string) {
    const handle = await open(path, "r");
    try {
        await handle.sync();
    } finally {
        await handle.close();
    }
}

/** Only the data subdirectory is ever exposed to a VM. The parent is infrastructure-owned. */
export class WorkspaceStorage {
    readonly poolId: string;
    private readonly root: string;
    private readonly ceph: StorageOptions["ceph"];

    constructor(options: StorageOptions) {
        this.root = resolve(options.root);
        this.poolId = uuid(options.poolId);
        this.ceph = options.ceph;
        if (
            this.root === "/" ||
            !options.root.startsWith("/") ||
            (this.ceph &&
                ![this.ceph.filesystem, this.ceph.group].every((s) => /^[a-zA-Z0-9_][\w.-]*$/.test(s)))
        )
            throw Error("Invalid workspace storage configuration");
    }

    private async checkRoot() {
        if (
            (await realpath(this.root)) !== this.root ||
            (this.ceph && (await statfs(this.root)).type !== 0x00c36400)
        )
            throw Error("Wrong workspace mount");
    }

    /** Explicit operator action. Never initialize a pool as a side effect of opening a volume. */
    async initialize() {
        await this.checkRoot();
        await createMarker(join(this.root, ".pma-pool"), this.poolId);
        await syncDirectory(this.root);
    }

    async check() {
        await this.checkRoot();
        if ((await readFile(join(this.root, ".pma-pool"), "utf8")) !== this.poolId)
            throw Error("Wrong workspace storage pool");
    }

    private async subvolume(action: "create" | "getpath" | "rm", id: string) {
        const { filesystem, group } = this.ceph!;
        const args = ["fs", "subvolume", action, filesystem, id, "--group_name", group];
        if (action === "create")
            args.push(
                "--namespace-isolated",
                "--mode",
                "0711",
                "--uid",
                String(process.getuid!()),
                "--gid",
                String(process.getgid!()),
            );
        return (await execute("ceph", args, { timeout: 30_000, maxBuffer: 8192 })).stdout.trim();
    }

    private async location(id: string) {
        const path = this.ceph ? join(this.root, await this.subvolume("getpath", id)) : join(this.root, id);
        if (!path.startsWith(this.root + sep) || (this.ceph && !path.split(sep).includes(id)))
            throw Error("Unexpected workspace location");
        return path;
    }

    async userSkills(tenantId: string, userId: string, create = true): Promise<string | undefined> {
        await this.check();
        let folder = this.root;
        for (const part of [".pma-skills", uuid(tenantId), uuid(userId), "data"]) {
            folder = join(folder, part);
            if (create)
                await mkdir(folder, { mode: 0o700 }).catch((e) => {
                    if (e.code !== "EEXIST") throw e;
                });
            try {
                if ((await realpath(folder)) !== folder || !(await stat(folder)).isDirectory())
                    throw Error("Unexpected personal skill directory");
            } catch (e) {
                if (!create && (e as NodeJS.ErrnoException).code === "ENOENT") return;
                throw e;
            }
        }
        return folder;
    }

    async volume(workspaceId: string, expected: string | null): Promise<Volume> {
        const id = uuid(workspaceId);
        await this.check();
        if (this.ceph && !expected) await this.subvolume("create", id);
        const base = await this.location(id);
        if (!expected && !this.ceph) await mkdir(base, { recursive: true, mode: 0o700 });
        if ((await realpath(base)) !== base) throw Error("Workspace parent changed");
        const marker = join(base, ".pma-volume");
        const path = join(base, "data");
        if (!expected) await mkdir(path, { recursive: true, mode: 0o700 });
        if ((await realpath(path)) !== path) throw Error("Workspace data directory changed");
        const directory = await stat(path, { bigint: true });
        if (!directory.isDirectory()) throw Error("Invalid workspace data directory");
        if (!expected) {
            // Recover a prepared volume even when the first PG confirmation was lost.
            try {
                await createMarker(marker, [id, randomUUID(), directory.ino].join("/"));
            } catch (e) {
                if ((e as NodeJS.ErrnoException).code !== "EEXIST") throw e;
            }
            await syncDirectory(base);
            if (!this.ceph) await syncDirectory(this.root);
        }
        if ((await realpath(marker)) !== marker) throw Error("Invalid volume identity file");
        const [owner, receipt, inode, extra] = (await readFile(marker, "utf8")).split("/");
        if (
            owner !== id ||
            extra !== undefined ||
            inode !== String(directory.ino) ||
            uuid(receipt) !== receipt ||
            (expected && expected !== receipt)
        )
            throw Error("Workspace volume identity mismatch");
        return { workspaceId: id, receipt, path };
    }

    async destroy(workspaceId: string, receipt: string | null) {
        await this.check();
        // A reservation may have been deleted before storage preparation ever ran.
        if (!receipt) {
            try {
                const base = await this.location(uuid(workspaceId));
                const actual = await realpath(base);
                if (actual !== base) throw Error("Unexpected volume");
                const contents = await readFile(join(base, ".pma-volume"), "utf8");
                receipt = uuid(contents.split("/")[1]);
            } catch (e) {
                const error = e as NodeJS.ErrnoException & { stderr?: string };
                if (
                    error.code === "ENOENT" &&
                    !this.ceph &&
                    !(await stat(join(this.root, workspaceId)).catch((err: NodeJS.ErrnoException) => {
                        if (err.code !== "ENOENT") throw err;
                        return undefined;
                    }))
                )
                    return;
                if (this.ceph && error.stderr?.includes("Error ENOENT: subvolume '")) return;
                throw e;
            }
        }
        const volume = await this.volume(workspaceId, receipt);
        if (this.ceph) await this.subvolume("rm", volume.workspaceId);
        else await rm(join(this.root, volume.workspaceId), { recursive: true });
    }
}
