import { randomUUID } from "node:crypto";
import { describe, expect, it } from "vitest";
import { mcpEndpoint, mcpRemote, publicMcpFetch } from "../src/mcp-remote.ts";
import { exampleMcp } from "./fixtures/mcp.ts";

describe("Remote MCP tools", () => {
    const endpoint = "https://tools.example/mcp";
    const token = randomUUID();
    const target = { endpoint, token };
    const allow = async () => true;
    it("limits requests to validated public HTTPS destinations", async () => {
        expect(mcpEndpoint(endpoint)).toBe(endpoint);
        for (const value of [
            "file:///tmp/service",
            "http://host.example",
            "https://127.0.0.1/",
            "https://[::1]/",
            "https://user:token@host.example",
            "https://service.example:8080",
            "https://service.example?q=token",
            "https://service.example/#token",
        ]) {
            expect(() => mcpEndpoint(value)).toThrow();
        }
        await expect(publicMcpFetch()("https://localhost")).rejects.toThrow();
    });

    it("keeps alternative argument types and rejects unsafe nested schemas", async () => {
        const remote = exampleMcp(token, async () => "ok");
        const tools = await remote.list(target);
        expect(tools.some(item => item.name === "recursive")).toBe(false);
        expect(tools[0].parameters).toMatchObject({
            properties: {
                project: { anyOf: [{ type: "string" }, { type: "array", items: { type: "string" } }] },
            },
        });
    });

    it("limits the catalog to safe input shapes and filters credentials from the result", async () => {
        const remote = exampleMcp(token, async () => endpoint + " " + token + " done");
        expect((await remote.list(target)).map((t) => t.name)).toEqual(["create_issue", "list_projects"]);
        expect(
            await remote.call(target, "create_issue", { title: "demo" }, Date.now() + 3000, allow),
        ).toEqual({ isError: false, text: "[endpoint] [credential] done" });
        await expect(remote.list({ ...target, token: "wrong" })).rejects.toThrow();
    });

    it("revalidates after initialization and does not retry after a lost reply", async () => {
        let calls = 0;
        const remote = exampleMcp(token, async () => {
            calls++;
            throw Error("Lost HTTP response");
        });
        const refused = await remote.call(target, "create_issue", {}, Date.now() + 3000, async () => false);
        expect(refused.isError).toBe(true);
        expect(calls).toBe(0);
        await expect(remote.call(target, "create_issue", {}, Date.now() + 3000, allow)).rejects.toThrow();
        expect(calls).toBe(1);
    });

    it("suppresses Pi MCP's automatic second tools/call on a stateless header mismatch", async () => {
        const methods: string[] = [];
        const remote = mcpRemote(async (_url, init) => {
            const { id, method } = JSON.parse(String(init?.body));
            methods.push(method);
            const respond = (result: unknown) => Response.json({ jsonrpc: "2.0", id, result });
            switch (method) {
                case "initialize":
                    return respond({
                        protocolVersion: "2026-07-28",
                        capabilities: { tools: {} },
                        serverInfo: { name: "test", version: "1" },
                    });
                case "server/discover":
                    return respond({ supportedVersions: ["2026-07-28"], capabilities: { tools: {} } });
                case "tools/list":
                    return respond({ tools: [] });
                case "tools/call":
                    return Response.json({
                        jsonrpc: "2.0",
                        id,
                        error: { code: -32020, message: "header mismatch" },
                    });
                default:
                    throw Error("Unexpected method");
            }
        });
        await expect(remote.call(target, "create", {}, Date.now() + 3000, allow)).rejects.toThrow();
        expect(methods.filter((m) => m === "tools/call")).toHaveLength(1);
        expect(methods).toContain("tools/list");
    });
});
