import { randomUUID, randomBytes } from "node:crypto";
import { readFile, mkdir } from "node:fs/promises";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { crc32, deflateSync } from "node:zlib";
import { Pool } from "pg";
import { startSandboxService } from "../../src/sandbox-service.ts";
import { WorkspaceStorage } from "../../src/workspace-storage.ts";
import { config, meter, now } from "./meter.mjs";

function chunk(name, payload) {
    const header = Buffer.alloc(8);
    header.writeUInt32BE(payload.length);
    header.write(name, 4);
    const check = Buffer.alloc(4);
    check.writeUInt32BE(crc32(payload, crc32(header.subarray(4))));
    return Buffer.concat([header, payload, check]);
}
function raster() {
    const header = Buffer.alloc(13);
    header.writeUInt32BE(256);
    header.writeUInt32BE(192, 4);
    header[8] = 8;
    header[9] = 2;
    const pixels = randomBytes(769 * 192);
    for (let i = 0; i < pixels.length; i += 769) pixels[i] = 0;
    const data = Buffer.concat([
        Buffer.from("89504e470d0a1a0a", "hex"),
        chunk("IHDR", header),
        chunk("IDAT", deflateSync(pixels)),
        chunk("IEND", Buffer.alloc(0)),
    ]);
    return { type: "image", mimeType: "image/png", data: data.toString("base64") };
}

const { dir, secret, databaseUrl, pace, scratch, lateReplies } = config();
const pool = new Pool({ connectionString: databaseUrl, max: 10 });
await mkdir(join(scratch, "volumes"), { mode: 0o700 });
const storage = new WorkspaceStorage({ root: join(scratch, "volumes"), poolId: randomUUID() });
await storage.initialize();
const disks = new Map(),
    waiters = new Set(),
    image = raster();
const { write, close } = meter(dir, "execution", () => ({ pending: waiters.size, waiting: pool.waitingCount }));
let draining = false;
const provider = {
    async create(id, volume) {
        disks.set(id, volume.path);
        return "bench-" + id;
    },
    async inspect() {
        return "running";
    },
    async find() {},
    async destroy(id) {
        disks.delete(id);
    },
    async close() {},
    async execute(target, processSpec) {
        const input = JSON.parse(Buffer.from(processSpec.args.at(-1), "base64"));
        if (typeof input === "string") {
            if (!/^\.pma-check-[\da-f-]+$/.test(input)) throw Error("Unexpected probe");
            return readFile(join(disks.get(target.allocation), input), "utf8");
        }
        const cmd = input.command;
        const match = /load_(\d+)_(\d+)_(\d+)/.exec(cmd.arguments.command ?? cmd.arguments.path);
        if (!match) throw Error("Unexpected simulated command");
        const [key, ms, size] = match.slice(1).map(Number);
        const from = now();
        const limit = lateReplies ? Infinity : input.timeoutMs;
        const timer = new AbortController();
        waiters.add(timer);
        try {
            if (!draining) await delay(Math.min(ms * pace, limit), undefined, { signal: timer.signal });
        } catch (e) {
            if (!timer.signal.aborted) throw e;
        } finally {
            waiters.delete(timer);
        }
        const text = size
            ? "src/server.ts:42  check completed successfully.\n".repeat(Math.ceil(size / 46)).slice(0, size)
            : "Screen capture";
        const timeout = ms * pace > limit;
        const body = JSON.stringify(
            timeout
                ? { text: "Simulated command timed out", isError: true }
                : { text, isError: false, ...(!size ? { image } : {}) },
        );
        write("guest", {
            from,
            key,
            name: cmd.name,
            ms,
            timeout,
            bytes: Buffer.byteLength(body),
            image: !size,
            draining,
        });
        return body;
    },
};
const service = await startSandboxService({
    pool,
    storage,
    provider,
    backend: "synthetic",
    secret,
    onError: (e) => {
        console.error(e);
        process.exitCode = 1;
    },
});
process.send({ port: service.port });
process.on("message", async (cmd) => {
    if (cmd === "drain") {
        draining = true;
        for (const timer of waiters) timer.abort();
    }
    if (cmd === "stop") {
        await service.close();
        await pool.end();
        await close();
        process.disconnect();
    }
});
