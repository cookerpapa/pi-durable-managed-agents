import { createServer } from "node:http";
import { timingSafeEqual } from "node:crypto";
import { once } from "node:events";
import { type ManagerOptions, ResourceManager } from "./resource-manager.ts";
import { ToolExecutor } from "./tool-executor.ts";
import { ToolReplies } from "./tool-replies.ts";
import { type Result } from "./sandbox-provider.ts";
import { mcpService, type McpSettings } from "./mcp-service.ts";
import { serveSkills } from "./skill-service.ts";
import { serveFiles } from "./workspace-files.ts";
import { ControlError } from "./tenant-control.ts";
import { isToolRequest } from "./sandbox-tools.ts";

import { isLease, isRoute } from "./sandbox-protocol.ts";
import { sandboxDispatch } from "./sandbox-dispatch.ts";
export { sandboxClient } from "./sandbox-protocol.ts";

type Options = ManagerOptions & {
    secret: string;
    fileSecret?: string;
    mcp?: McpSettings;
    host?: string;
    port?: number;
    peers?: Record<string, string>;
};
const failed = (text: string): Result => ({ text, isError: true });

export async function startSandboxService(options: Options) {
    const { pool, secret } = options;
    if (secret.length < 32) throw Error("Dedicated sandbox secret is required");
    if (
        options.fileSecret !== undefined &&
        (!options.fileLocks || options.fileSecret.length < 32 || options.fileSecret === secret)
    )
        throw Error("Use a dedicated file credential and lock directory");
    const fileKey = options.fileSecret && Buffer.from("Bearer " + options.fileSecret);
    const manager = new ResourceManager(options);
    const replies = new ToolReplies(pool);
    const pending = new Set<Promise<void>>();
    const expected = Buffer.from("Bearer " + secret);
    let stopped = false;

    function track(job: Promise<unknown>) {
        const promise = job.then(() => {}, () => options.onError?.("Failed to save tool reply"));
        pending.add(promise);
        void promise.finally(() => pending.delete(promise));
    }
    const dispatch = sandboxDispatch(manager, replies, track, secret, options.peers);
    const mcp = options.mcp && mcpService(pool,options.mcp);
    const hosted = new ToolExecutor(pool, async ({ address, command }) => {
        const job = async () => {
            let result: Result;
            if (command.name.startsWith("mcp__")) {
                try {
                    result = mcp ? await mcp.call(address,command) : failed("MCP unavailable. No request sent.");
                } catch {
                    result = failed("MCP call could not be confirmed. Outcome unknown. Do not retry automatically.");
                }
                await replies.accept(address, result);
                return;
            }
            try {
                const installed = await serveSkills(manager, { job: address }, command.arguments);
                result = { text: JSON.stringify(installed), isError: false };
            } catch (error) {
                const code = error instanceof ControlError ? error.status : 503;
                result = failed(
                    code === 409
                        ? "Skill already exists or workspace changed. No overwrite."
                        : code === 404
                          ? "Skill or source not found or unavailable."
                          : code === 400
                            ? "Invalid package, path or SKILL.md."
                            : code === 413
                              ? "Skill exceeds size limits."
                              : "Could not confirm Skill operation. Refresh the list to check.",
                );
            }
            await replies.accept(address, result);
        };
        track(job());
    });

    const limits = {
        headersTimeout: 15000,
        requestTimeout: fileKey ? 300000 : 15000,
        maxHeaderSize: fileKey ? 16384 : 4096,
    };
    const server = createServer(limits, async (req, res) => {
        const auth = Buffer.from(req.headers.authorization ?? "");
        const files = req.url?.startsWith("/files?");
        const browserSkills = req.url === "/files/skills";
        const browserMcp = req.url === "/files/mcp";
        const token = files || browserSkills || browserMcp ? fileKey : expected;
        if (!token || auth.length !== token.length || !timingSafeEqual(auth, token)) {
            res.writeHead(401).end();
            return;
        }
        if (!stopped && files) {
            try {
                await serveFiles(manager, req, res);
            } catch (error) {
                if (res.headersSent || res.destroyed) return res.destroy();
                const { code } = error as NodeJS.ErrnoException;
                const status = code === "ENOSPC" || code === "EDQUOT" ? 507 : 503;
                res.writeHead(error instanceof ControlError ? error.status : status).end();
            }
            return;
        }
        const catalog = req.url === "/skills";
        if (stopped || (!browserSkills && !catalog && !browserMcp && req.url !== "/mcp" && req.url !== "/tools" && req.url !== "/prepare") || req.method !== "POST") {
            res.writeHead(404).end();
            return;
        }
        try {
            const chunks: Buffer[] = [];
            let bytes = 0;
            for await (const chunk of req) {
                bytes += chunk.length;
                if (bytes > 100000) {
                    res.writeHead(413).end();
                    return;
                }
                chunks.push(chunk);
            }
            const body = JSON.parse(Buffer.concat(chunks).toString());
            if (browserMcp || req.url === "/mcp") {
                if (!mcp) throw new ControlError(404);
                if (!body || (browserMcp ? !body.viewer : !body.lease)) throw new ControlError(400);
                const data = browserMcp ? await mcp.manage(body.viewer,body.command) : await mcp.catalog(body.lease);
                res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify(data));
                return;
            }
            if (browserSkills || catalog) {
                if (!body || (browserSkills ? !body.viewer : !body.lease)) throw new ControlError(400);
                const data = await serveSkills(
                    manager,
                    browserSkills ? { viewer: body.viewer } : { lease: body.lease },
                    browserSkills ? body.command : { action: "list" },
                );
                res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify(data));
                return;
            }
            const forwarded = req.headers["pma-forwarded"] !== undefined;
            let result;
            if (req.url === "/prepare") {
                if (!isLease(body)) throw new ControlError(400);
                result = await dispatch.prepare(body, forwarded);
            } else if (isToolRequest(body) && (body.command.name === "skill" || body.command.name.startsWith("mcp__"))) {
                result = { decision: await hosted.submit(body) };
            } else {
                if (!isRoute(body?.route) || !isToolRequest(body.request) ||
                    body.request.command.name === "skill" || body.request.command.name.startsWith("mcp__"))
                    throw new ControlError(400);
                result = await dispatch.execute(body.route, body.request, forwarded);
            }
            res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify(result));
        } catch (e) {
            res.writeHead(e instanceof ControlError ? e.status : e instanceof SyntaxError ? 400 : 503).end();
        }
    });
    try {
        await manager.start();
        server.listen(options.port ?? 0, options.host ?? "127.0.0.1");
        await once(server, "listening");
    } catch (e) {
        await manager.close();
        await replies.close();
        throw e;
    }
    const address = server.address();
    if (!address || typeof address === "string") throw Error("No HTTP port");
    return {
        port: address.port,
        manager,
        async close() {
            stopped = true;
            await new Promise<void>((resolve) => server.close(() => resolve()));
            await Promise.allSettled(pending);
            await manager.close();
            await replies.close();
        },
    };
}
