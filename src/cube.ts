import { mkdir, open, readFile, stat, unlink } from "node:fs/promises";
import { join } from "node:path";
import { publicEgress } from "./public-egress.ts";
import { uuid } from "./tenant-control.ts";
import type { Instance, SandboxProvider } from "./sandbox-provider.ts";

export type CubeOptions = {
    api: string;
    apiKey: string;
    template: string;
    envd: string;
    user: string;
    receipts: string;
    denyCidrs?: string[];
};
type Receipt = { sandboxID: string; trafficAccessToken?: string; envdAccessToken?: string };

function url(value: string) {
    const u = new URL(value);
    if (
        u.username ||
        u.password ||
        (u.protocol !== "https:" && !(u.protocol === "http:" && u.hostname === "127.0.0.1"))
    )
        throw Error("Invalid Cube endpoint");
    return u;
}

async function body(response: Response, limit: number) {
    if (!response.ok || !response.body) {
        await response.body?.cancel();
        throw Error("Cube response unavailable");
    }
    let n = 0;
    const chunks: Buffer[] = [];
    for await (const chunk of response.body) {
        n += chunk.byteLength;
        if (n > limit) throw Error("Cube response too large");
        chunks.push(Buffer.from(chunk));
    }
    return Buffer.concat(chunks);
}

// Cube envd's Connect server stream has both a process exit and a transport terminator.
function output(data: Buffer) {
    const chunks: Buffer[] = [];
    let offset = 0,
        started = false,
        exited = false;
    while (offset + 5 <= data.length) {
        const flags = data[offset],
            len = data.readUInt32BE(offset + 1);
        offset += 5;
        if (offset + len > data.length) break;
        const envelope = JSON.parse(data.toString("utf8", offset, offset + len));
        offset += len;
        if (flags === 2 && !envelope.error && exited && offset === data.length)
            return Buffer.concat(chunks).toString();
        if (flags !== 0 || !envelope.event || exited) break;
        const { start, data: payload, end } = envelope.event;
        if (start && !started) started = true;
        else if (payload?.stdout && started) chunks.push(Buffer.from(payload.stdout, "base64"));
        else if (end && started && end.exited && !end.error && !end.exitCode) exited = true;
        else if (!envelope.event.keepalive && !payload?.stderr) break;
    }
    throw Error("Incomplete guest result");
}

export async function cubeProvider(config: CubeOptions): Promise<SandboxProvider> {
    if (
        !config.apiKey ||
        !config.template ||
        !config.envd.includes("{id}") ||
        !/^[a-z_][a-z0-9_-]*$/.test(config.user) ||
        config.user === "root"
    )
        throw Error("Invalid Cube configuration");
    const api = url(config.api);
    url(config.envd.replace("{id}", "example"));
    await mkdir(config.receipts, { recursive: true, mode: 0o700 });
    const dir = await stat(config.receipts);
    if (dir.mode & 0o077 || dir.uid !== process.getuid?.())
        throw Error("Private Cube receipt directory required");
    const path = (id: string) => join(config.receipts, uuid(id) + ".json");
    const control = (route: string, method = "GET", value?: unknown) =>
        fetch(new URL(route, api), {
            method,
            redirect: "error",
            signal: AbortSignal.timeout(60000),
            headers: { "X-API-Key": config.apiKey, "content-type": "application/json" },
            body: value === undefined ? undefined : JSON.stringify(value),
        });
    async function receipt(a: string): Promise<Receipt> {
        const info = JSON.parse(await readFile(path(a), "utf8"));
        if (!/^[A-Za-z0-9_-]{1,128}$/.test(info?.sandboxID ?? "")) throw Error("Invalid Cube receipt");
        return info;
    }
    const { deny } = publicEgress(config.denyCidrs);
    async function exact(target: Instance) {
        const info = await receipt(target.allocation);
        if (info.sandboxID !== target.instance) throw Error("Cube identity mismatch");
        return info;
    }
    return {
        async create(allocation, volume) {
            const response = await control("/sandboxes", "POST", {
                templateID: config.template,
                timeout: -1,
                restartPolicy: "Never",
                autoPause: false,
                autoResume: false,
                allow_internet_access: true,
                network: { allowPublicTraffic: false, denyOut: deny },
                metadata: {
                    pmaAllocation: allocation,
                    "host-mount": JSON.stringify([
                        {
                            hostPath: volume.path,
                            mountPath: "/workspace",
                            readOnly: false,
                        },
                        ...(volume.skills
                            ? [{ hostPath: volume.skills, mountPath: "/skills", readOnly: true }]
                            : []),
                    ]),
                },
            });
            const { sandboxID, trafficAccessToken, envdAccessToken } = JSON.parse(
                (await body(response, 65536)).toString(),
            );
            if (typeof sandboxID !== "string" || !/^[a-zA-Z0-9_-]{1,128}$/.test(sandboxID))
                throw Error("Invalid Cube instance");
            const file = await open(path(allocation), "wx", 0o600);
            try {
                await file.writeFile(JSON.stringify({ sandboxID, trafficAccessToken, envdAccessToken }));
                await file.sync();
            } finally {
                await file.close();
            }
            return sandboxID;
        },
        async find(allocation) {
            // A filtered list can omit unreachable nodes. Only our saved create response proves ownership.
            try {
                return (await receipt(allocation)).sandboxID;
            } catch (e) {
                if ((e as NodeJS.ErrnoException).code === "ENOENT") return;
                throw e;
            }
        },
        async inspect(target) {
            await exact(target);
            const detail = JSON.parse(
                (await body(await control("/sandboxes/" + target.instance), 262144)).toString(),
            );
            if (
                detail.sandboxID !== target.instance ||
                detail.metadata?.pmaAllocation !== target.allocation ||
                detail.allowInternetAccess !== true ||
                !Array.isArray(detail.network?.denyOut) ||
                !deny.every((range) => detail.network.denyOut.includes(range)) ||
                (detail.network.allowOut?.length ?? 0) > 0 ||
                (detail.network.rules?.length ?? 0) > 0 ||
                detail.network?.allowPublicTraffic !== false ||
                detail.endAtStatus !== "never"
            )
                return "unknown";
            return detail.state === "running" ? "running" : "unknown";
        },
        async execute(target, process) {
            const access = await exact(target);
            const token = access.trafficAccessToken;
            if (!token) throw Error("Missing private ingress credential");
            const host = url(config.envd.replace("{id}", target.instance));
            const input = Buffer.from(
                JSON.stringify({
                    process: { cmd: "/usr/bin/node", args: process.args, cwd: "/" },
                    stdin: false,
                }),
            );
            const head = Buffer.alloc(5);
            head.writeUInt32BE(input.length, 1);
            const response = await fetch(new URL("process.Process/Start", host.href.replace(/\/?$/, "/")), {
                method: "POST",
                redirect: "error",
                signal: AbortSignal.timeout(process.timeout),
                headers: {
                    "Content-Type": "application/connect+json",
                    "Connect-Protocol-Version": "1",
                    "Connect-Timeout-Ms": String(process.timeout),
                    "Cube-Traffic-Access-Token": token,
                    "E2b-Traffic-Access-Token": token,
                    ...(access.envdAccessToken ? { "X-Access-Token": access.envdAccessToken } : {}),
                    Authorization: "Basic " + Buffer.from(config.user + ":").toString("base64"),
                },
                body: Buffer.concat([head, input]),
            });
            return output(await body(response, process.imageRead ? 8 * 1024 * 1024 : 512 * 1024));
        },
        async destroy(target) {
            await exact(target);
            const result = await control("/sandboxes/" + target.instance, "DELETE");
            await result.body?.cancel();
            if (result.status !== 204) throw Error("Cube deletion not confirmed");
            await unlink(path(target.allocation));
        },
        async close() {},
    };
}
