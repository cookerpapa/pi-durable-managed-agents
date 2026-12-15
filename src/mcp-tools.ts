import type { Context } from "@earendil-works/chord/context";
import {
    defineExtension,
    defineTool,
    GenerationTask,
    hook,
    LiveDoc,
    ROOT_CONVERSATION_ID,
    type Harness,
    type Registry,
    type TaskId,
} from "@earendil-works/pi-durable";
import { createToolSearchTool } from "@earendil-works/pi-durable/tool-search";
import type { McpTool } from "./mcp-remote.ts";
import type { SessionLease } from "./session-leases.ts";
import type { Admission, ToolRequest } from "./tool-executor.ts";
import type { SessionJobs } from "./tool-replies.ts";

export type McpAccess = {
    catalog(lease: SessionLease): Promise<McpTool[]>;
    submit(request: ToolRequest): Promise<Admission>;
};

export async function installMcp(
    registry: Registry,
    harness: Harness,
    context: Context,
    busy: boolean,
    jobs: SessionJobs,
    lease: SessionLease,
    access: McpAccess,
) {
    const items = await access.catalog(lease).catch(() => []);
    const tools = items.map((item) =>
        defineTool({
            ...item,
            deferred: true,
            replay: "safe",
            async execute(args, api, ctx) {
                const command = { name: item.name, arguments: args as Record<string, unknown> };
                if (Buffer.byteLength(JSON.stringify(command)) > 80000)
                    return {
                        output: [{ type: "text", text: "MCP arguments exceed 80,000 bytes." }],
                        isError: true,
                    };
                return jobs.wait(api, ctx, 75000, command, access.submit);
            },
        }),
    );
    registry.install(
        defineExtension({ name: "pma-mcp", tools: tools.length ? [createToolSearchTool(), ...tools] : [] }),
    );

    // Pi resolves a parked call by name before letting it consume its signal.
    const missing = new Map<string, Set<TaskId>>();
    if (busy) {
        const live = await harness.snapshot(LiveDoc, ROOT_CONVERSATION_ID, context);
        for (const { name, taskId, status } of live?.tools ?? []) {
            if (
                status === "done" ||
                !taskId ||
                !name.startsWith("mcp__") ||
                items.some((t) => t.name === name)
            )
                continue;
            if (!(await harness.getTask(taskId, context))?.memos?.["pma.operation"]) continue;
            if (!missing.has(name)) missing.set(name, new Set());
            missing.get(name)!.add(taskId);
        }
    }
    const receipts = defineExtension({
        name: "pma-mcp-replies",
        tools: [...missing].map(([name, ids]) =>
            defineTool({
                name,
                description: "Receive an outstanding MCP result",
                parameters: { type: "object", properties: {} },
                replay: "safe",
                deferred: true,
                async execute(_args, api, ctx) {
                    if (!ids.has(api.taskId)) throw Error("MCP connection unavailable");
                    return jobs.receiveOnly(api, ctx);
                },
            }),
        ),
        hooks: missing.size
            ? [
                  hook(GenerationTask, {
                      afterTools: () => {
                          registry.uninstall(receipts);
                          return undefined;
                      },
                  }),
              ]
            : [],
    });
    registry.install(receipts);
}
