import { createServer } from "node:http";
import { timingSafeEqual } from "node:crypto";
import { once } from "node:events";
import { type ManagerOptions, ResourceManager } from "./resource-manager.ts";
import { ToolExecutor, type ToolRequest, type Admission } from "./tool-executor.ts";
import { ToolReplies } from "./tool-replies.ts";
import { runGuest, sessionLabel, type Instance, type Result } from "./sandbox-provider.ts";
import { mcpService, type McpSettings } from "./mcp-service.ts";
import { serveSkills } from "./skill-service.ts";
import { serveFiles } from "./workspace-files.ts";
import { ControlError } from "./tenant-control.ts";
import { isToolRequest } from "./sandbox-tools.ts";

const outcomes: Admission[] = ["accepted", "duplicate", "expired", "closed", "conflict", "fenced", "stopped"];
export function sandboxClient(url: string, secret: string, forwarded = false) {
    const endpoint = new URL("/tools", url);
    if (
        endpoint.username ||
        endpoint.password ||
        secret.length < 32 ||
        (endpoint.protocol !== "https:" &&
            !(endpoint.protocol === "http:" && ["localhost", "127.0.0.1", "[::1]"].includes(endpoint.hostname)))
    )
        throw Error("Invalid sandbox endpoint");
    return async (request: ToolRequest): Promise<Admission> => {
        const response = await fetch(endpoint, {
            method: "POST",
            redirect: "error",
            signal: AbortSignal.timeout(15000),
            headers: {
                authorization: "Bearer " + secret,
                "content-type": "application/json",
                ...(forwarded ? { "pma-forwarded": "1" } : {}),
            },
            body: JSON.stringify(request),
        });
        if (!response.ok) {
            await response.body?.cancel();
            throw Error("Sandbox service unavailable");
        }
        const { decision } = (await response.json()) as { decision: Admission };
        if (!outcomes.includes(decision)) throw Error("Invalid admission response");
        return decision;
    };
}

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
    const { pool, backend, provider, storage, secret } = options;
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

    async function execute(
        id: string,
        instance: string | undefined,
        request: Pick<ToolRequest, "address" | "command">,
        cwd: string,
    ): Promise<Result> {
        let target: Instance | undefined = instance ? { allocation: id, instance } : undefined;
        if (!target) {
            target = await manager.reconcile(id);
            if (!target) return failed("Sandbox preparation not confirmed. No command was sent.");
            const stillActive = await pool.query(
                "SELECT FROM pma_platform.tool_operations o JOIN pma_platform.turns t ON t.session_id=o.session_id " +
                    "JOIN pma_platform.sandbox_turn_uses u ON u.turn_id=t.id " +
                    "JOIN pma_platform.workspace_allocations a USING(allocation_id) " +
                    "WHERE o.session_id=$1 AND o.operation_id=$2 AND o.result IS NULL AND u.allocation_id=$3 AND u.release_at IS NULL " +
                    "AND NOT t.stop_requested AND a.phase='ready' AND a.recheck_id IS NULL AND a.instance_id=$4",
                [request.address.sessionId, request.address.id, id, target.instance],
            );
            if (!stillActive.rowCount) return failed("Workspace use ended before dispatch.");
        }
        try {
            const result = await runGuest(provider, target, cwd, request.command, request.address.deadline!);
            const notice = instance
                ? ""
                : "Environment activated. Only /workspace persists across replacements. Check temporary files, packages and processes.\n";
            return { ...result, text: "[Sandbox " + sessionLabel(id) + "] " + notice + result.text };
        } catch {
            await manager.unavailable(target);
            return failed(
                "Guest response lost. Outcome unknown. Inspect the workspace before repeating the action.",
            );
        }
    }

    const executor = new ToolExecutor(
        pool,
        async (job) => {
            const { address, workspace, allocation, instance, command } = job;
            const run = async () => {
                let result: Result;
                try {
                    result =
                        allocation && workspace
                            ? await execute(allocation, instance, { address, command }, workspace.cwd)
                            : failed("Workspace temporarily unavailable. No command was sent.");
                } catch {
                    result = failed("Tool delivery could not be verified. Outcome unknown.");
                }
                await replies.accept(
                    address,
                    result.cwdUnavailable && workspace
                        ? { text: result.text, isError: true, unavailableDirectory: workspace }
                        : result,
                );
            };
            const promise = run().catch(() => options.onError?.("Failed to save a sandbox reply"));
            pending.add(promise);
            void promise.finally(() => pending.delete(promise));
        },
        { backend, storage: storage.poolId },
    );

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
        const promise = job().catch(() => options.onError?.("Failed to save hosted tool reply"));
        pending.add(promise);
        void promise.finally(() => pending.delete(promise));
    });

    async function submit(request: ToolRequest, forwarded: boolean): Promise<Admission> {
        if (request.command.name === "skill" || request.command.name.startsWith("mcp__")) return hosted.submit(request);
        const until = Math.min(Date.now() + 10000, request.address.deadline!);
        for (;;) {
            try {
                return await executor.submit(request);
            } catch (e) {
                const { code, detail } = e as { code?: string; detail?: string };
                if (code === "PMA91") return "expired";
                if (code === "PMA92") return "fenced";
                if (
                    code === "PMA93" &&
                    !forwarded &&
                    detail &&
                    options.peers &&
                    Object.hasOwn(options.peers, detail)
                )
                    return sandboxClient(options.peers[detail], secret, true)(request);
                if (code !== "PMA90") throw e; // Only a proven rollback may be retried.
                if (stopped || Date.now() >= until) return "expired";
                await manager.waitForChange(detail!, Math.max(1, Math.min(until - Date.now(), 1500)));
            }
        }
    }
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
        if (stopped || (!browserSkills && !catalog && !browserMcp && req.url !== "/mcp" && req.url !== "/tools") || req.method !== "POST") {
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
            const request: unknown = body;
            if (!isToolRequest(request)) {
                res.writeHead(400).end();
                return;
            }
            const decision = await submit(request, !!req.headers["pma-forwarded"]);
            res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify({ decision }));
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
