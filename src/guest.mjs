// Sent as a fixed program to Node inside the guest. No platform dependencies or credentials.
import { spawn } from "node:child_process";
import { open, mkdir, rename, unlink, realpath, stat } from "node:fs/promises";
import { dirname, join } from "node:path";
import { randomUUID } from "node:crypto";

const { command, cwd, timeoutMs } = JSON.parse(Buffer.from(process.argv[1], "base64").toString());
const limit = 32 * 1024;
const fileLimit = 2 * 1024 * 1024;
const shortened = "\n[Output truncated]";
function bounded(text) {
    const bytes = Buffer.from(text);
    return bytes.length <= limit ? text : bytes.subarray(0, limit).toString() + shortened;
}
function bash(script) {
    return new Promise((resolve, reject) => {
        const child = spawn("/bin/bash", ["--noprofile", "--norc", "-c", script], {
            stdio: ["ignore", "pipe", "pipe"],
            detached: true,
        });
        let length = 0,
            timedOut = false;
        const chunks = [];
        const capture = (chunk) => {
            if (length < limit) chunks.push(chunk.subarray(0, limit - length));
            length += chunk.length;
        };
        child.stdout.on("data", capture);
        child.stderr.on("data", capture);
        const timer = setTimeout(() => {
            timedOut = true;
            if (child.pid && child.exitCode === null && !child.signalCode) {
                try {
                    process.kill(-child.pid, "SIGKILL");
                } catch {}
            }
            child.stdout.destroy();
            child.stderr.destroy();
        }, timeoutMs);
        child.once("error", reject);
        child.once("close", (status, signal) => {
            clearTimeout(timer);
            let text = Buffer.concat(chunks).toString();
            if (length > limit) text += shortened;
            if (timedOut) text += "\nCommand timed out. Partial effects may remain.";
            else if (status !== 0) text += "\nExit " + (status ?? signal);
            resolve({ text: text || "(no output)", isError: timedOut || status !== 0 });
        });
    });
}
async function read(path) {
    const file = await open(path, "r");
    try {
        const st = await file.stat();
        if (!st.isFile() || st.size > fileLimit) throw Error("Expected a regular text file up to 2 MiB");
        const data = Buffer.alloc(fileLimit + 1);
        let n = 0;
        while (n < data.length) {
            const { bytesRead } = await file.read(data, n, data.length - n);
            if (!bytesRead) break;
            n += bytesRead;
        }
        if (n > fileLimit || data.subarray(0, n).includes(0)) throw Error("Unsupported binary or oversized file");
        return new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(data.subarray(0, n));
    } finally {
        await file.close();
    }
}
async function write(path, content) {
    await mkdir(dirname(path), { recursive: true });
    let mode = 0o644;
    try {
        path = await realpath(path);
        const current = await stat(path);
        if (!current.isFile()) throw Error("Not a regular file");
        mode = current.mode & 0o777;
    } catch (e) {
        if (e.code !== "ENOENT") throw e;
    }
    const temp = join(dirname(path), ".pma-" + randomUUID());
    const fd = await open(temp, "wx", mode);
    try {
        try {
            await fd.writeFile(content);
            await fd.sync();
        } finally {
            await fd.close();
        }
        await rename(temp, path);
    } catch (e) {
        await unlink(temp).catch(() => {});
        throw e;
    }
    return { text: "Wrote " + Buffer.byteLength(content) + " bytes.", isError: false };
}
async function run() {
    try {
        process.chdir(cwd);
    } catch {
        return {
            cwdUnavailable: true,
            text: "Working directory unavailable: " + cwd + ". Choose an existing directory before continuing.",
            isError: true,
        };
    }
    const args = command.arguments;
    switch (command.name) {
        case "bash":
            return bash(args.command);
        case "write":
            return write(args.path, args.content);
        case "read": {
            const text = await read(args.path);
            const index = (args.offset ?? 1) - 1;
            const lines = text.split("\n");
            if (index >= lines.length) throw Error("Offset past end of file");
            return {
                text: bounded(lines.slice(index, args.limit ? index + args.limit : undefined).join("\n")),
                isError: false,
            };
        }
        case "edit": {
            const text = await read(args.path);
            const first = text.indexOf(args.oldText);
            if (!args.oldText || first === -1 || text.indexOf(args.oldText, first + 1) !== -1)
                throw Error("oldText must match exactly once");
            return write(args.path, text.slice(0, first) + args.newText + text.slice(first + args.oldText.length));
        }
        default:
            throw Error("Unsupported tool");
    }
}
const reply = await run().catch((e) => ({ text: bounded(String(e.message)), isError: true }));
process.stdout.write(JSON.stringify(reply));
