import type { McpFetch } from "@earendil-works/pi-mcp";
import { mcpRemote } from "../../src/mcp-remote.ts";

export function exampleMcp(token: string, perform: (name: string) => Promise<string>) {
    const http: McpFetch = async (_url, init) => {
        if (new Headers(init?.headers).get("authorization") !== "Bearer " + token)
            return new Response(null, { status: 401 });
        const { id, method, params } = JSON.parse(String(init?.body));
        if (id === undefined) return new Response(null, { status: 202 });
        const respond = (result: unknown) => Response.json({ jsonrpc: "2.0", id, result });
        switch (method) {
            case "initialize":
                return respond({
                    protocolVersion: params.protocolVersion,
                    capabilities: { tools: {} },
                    serverInfo: { name: "demo", version: "1" },
                });
            case "tools/list":
                return respond({
                    tools: [
                        {
                            name: "create_issue",
                            description: "Create a GitLab issue",
                            inputSchema: {
                                type: "object",
                                properties: {
                                    title: { type: "string" },
                                    project: {
                                        anyOf: [{ type: "string" }, { type: "array", items: { type: "string" } }],
                                    },
                                },
                                required: ["title"],
                            },
                        },
                        {
                            name: "list_projects",
                            description: "List projects",
                            inputSchema: { type: "object", properties: {} },
                        },
                        {
                            name: "recursive",
                            inputSchema: { type: "object", properties: { item: { anyOf: [{ $ref: "#" }] } } },
                        },
                    ],
                });
            case "tools/call":
                return respond({ content: [{ type: "text", text: await perform(params.name) }] });
            default:
                throw Error("Unexpected method");
        }
    };
    return mcpRemote(http);
}
