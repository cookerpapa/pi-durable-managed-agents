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
    if (bytes.length <= limit) return text;
    let end = limit;
    while ((bytes[end] & 0xc0) === 0x80) end--;
    return bytes.toString("utf8", 0, end) + shortened;
}

function outputTail() {
    const window = Buffer.alloc(limit);
    let end = 0, length = 0;
    function capture(text) {
        const chunk = Buffer.from(text);
        length += chunk.length;
        if (chunk.length >= limit) {
            chunk.copy(window, 0, chunk.length - limit);
            end = 0;
            return;
        }
        const written = chunk.copy(window, end);
        if (written < chunk.length) chunk.copy(window, 0, written);
        end = (end + chunk.length) % limit;
    }
    function result() {
        if (length <= limit) return window.toString("utf8", 0, length);
        const tail = Buffer.concat([window.subarray(end), window.subarray(0, end)]);
        let start = 0;
        while ((tail[start] & 0xc0) === 0x80) start++;
        return tail.toString("utf8", start) + shortened;
    }
    return { capture, result };
}

function bash(script) {
    return new Promise((resolve, reject) => {
        const child = spawn("/bin/bash", ["--noprofile", "--norc", "-c", script], {
            stdio: ["ignore", "pipe", "pipe"],
            detached: true,
        });
        let timedOut = false;
        const tail = outputTail();
        child.stdout.setEncoding("utf8").on("data", tail.capture);
        child.stderr.setEncoding("utf8").on("data", tail.capture);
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
            let text = tail.result();
            if (timedOut) text += "\nCommand timed out. Partial effects may remain.";
            else if (status !== 0) text += "\nExit " + (status ?? signal);
            resolve({ text: text || "(no output)", isError: timedOut || status !== 0 });
        });
    });
}
async function read(path, limits) {
    const file = await open(path, "r");
    try {
        const st = await file.stat();
        const max = limits ? 32 * 1024 * 1024 : fileLimit;
        if (!st.isFile() || st.size > max)
            throw Error(limits ? "Expected a regular file up to 32 MiB for images or 2 MiB for text" : "Expected a regular text file up to 2 MiB");
        const data = Buffer.alloc(st.size + 1);
        let n = 0;
        while (n < data.length) {
            const { bytesRead } = await file.read(data, n, data.length - n);
            if (!bytesRead) break;
            n += bytesRead;
        }
        if (n !== st.size) throw Error("File size changed while reading");
        const bytes = data.subarray(0, n);
        if (limits) {
            const base = "file:///opt/pma/node_modules/@earendil-works/pi-durable/dist/";
            const { detectSupportedImageMimeType, imageDimensions } = await import(base + "tools/image.js");
            const type = detectSupportedImageMimeType(bytes);
            if (type) {
                const dimensions = imageDimensions(bytes, type);
                if (dimensions && dimensions.width * dimensions.height > 64_000_000)
                    throw Error("Image exceeds 64 megapixels");
                const { createNodePiImages } = await import(base + "images/pi-images/node.js");
                const processor = await createNodePiImages({ worker: false });
                const prepared = await processor.prepare(bytes, type, limits);
                if (!prepared || prepared.data.length > limits.maxBytes) throw Error("Unable to decode image within model limits");
                const { data, mimeType, resized } = prepared;
                let text = "Read image file [" + mimeType + "].";
                if (resized) text += " Resized from " + resized.from.width + "x" + resized.from.height
                    + " to " + resized.to.width + "x" + resized.to.height + ".";
                return { text, isError: false, image: { type: "image", mimeType, data } };
            }
        }
        if (n > fileLimit || bytes.includes(0)) throw Error("Unsupported binary or oversized file");
        return new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(bytes);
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
            const text = await read(args.path, command.imageLimits);
            if (typeof text !== "string") return text;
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
