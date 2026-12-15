import { spawn } from "node:child_process";
import { once } from "node:events";
import { constants, promises as fs } from "node:fs";
import { join } from "node:path";
import { uuid } from "./tenant-control.ts";

export async function checkLockDirectory(directory: string) {
    const info = await fs.stat(directory);
    if (
        !info.isDirectory() ||
        (info.mode & 0o077) !== 0 ||
        info.uid !== process.getuid!() ||
        (await fs.realpath(directory)) !== directory
    )
        throw Error("Use a private, absolute lock directory owned by the sandbox service");
}

// flock(1) locks the open description shared with this process and the final file helper.
export async function fileLock(directory: string, workspace: string) {
    const fd = await fs.open(
        join(directory, uuid(workspace)),
        constants.O_RDWR | constants.O_CREAT | constants.O_NOFOLLOW,
        0o600,
    );
    try {
        const child = spawn("/usr/bin/flock", ["-n", "-E", "75", "3"], {
            stdio: ["ignore", "ignore", "ignore", fd.fd],
            env: {},
        });
        const [code] = await once(child, "close");
        if (code === 0) return fd;
        if (code !== 75) throw Error("Cannot check workspace file lock");
    } catch (error) {
        await fd.close();
        throw error;
    }
    await fd.close();
}
