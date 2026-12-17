import { defineExtension, defineTool, type LiveState } from "@earendil-works/pi-durable";
import { DEFAULT_IMAGE_LIMITS, imageLimits } from "@earendil-works/pi-durable/tools";
import { Type } from "typebox";
import { Value } from "typebox/value";
import { skillRequest } from "./skill-source.ts";
import type { SessionJobs } from "./tool-replies.ts";
import { workspaceChannel, type WorkspaceTransport } from "./sandbox-protocol.ts";
import type { ToolCommand, ToolRequest } from "./tool-executor.ts";

const path = Type.String({ minLength: 1, maxLength: 4096 });
const parameters = {
    bash: Type.Object(
        {
            command: Type.String({ minLength: 1 }),
            timeout: Type.Optional(Type.Integer({ minimum: 1, maximum: 600 })),
        },
        { additionalProperties: false },
    ),
    read: Type.Object(
        {
            path,
            offset: Type.Optional(Type.Integer({ minimum: 1 })),
            limit: Type.Optional(Type.Integer({ minimum: 1 })),
        },
        { additionalProperties: false },
    ),
    write: Type.Object({ path, content: Type.String() }, { additionalProperties: false }),
    edit: Type.Object(
        { path, oldText: Type.String({ minLength: 1 }), newText: Type.String() },
        { additionalProperties: false },
    ),
};
const descriptions = {
    bash: "Run Bash in the current directory. Timeout is in seconds. Returns the tail of combined stdout and stderr, up to 32 KiB and 2,000 lines. Only /workspace survives sandbox replacement. A different sandbox label means temporary state and processes may have changed.",
    read: "Read an image (PNG, JPEG, WebP, GIF or BMP up to 32 MiB) or a UTF-8 text file up to 2 MiB. Images are fitted to model limits. Text uses a 1-based line offset and is capped at 32 KiB.",
    write: "Write a UTF-8 file, creating parent directories. Replaces an existing file.",
    edit: "Replace exactly one occurrence of oldText with newText in a UTF-8 file.",
};
const names = Object.keys(parameters) as (keyof typeof parameters)[];

export function deferWorkspaceProgress(live: LiveState | undefined): boolean {
    return !!live?.tools?.length && !live.generation && !live.compactions?.length && !live.nestedTools?.length &&
        live.tools.every(slot => !slot.unoffered && Object.hasOwn(parameters, slot.name));
}

const uuid = Type.String({ pattern: "^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$" });
const epoch = Type.String({ pattern: "^[1-9][0-9]{0,18}$" });
const envelope = Type.Object(
    {
        address: Type.Object(
            {
                sessionId: uuid,
                taskId: Type.Integer({ minimum: 1, maximum: Number.MAX_SAFE_INTEGER }),
                id: uuid,
                epoch,
                deadline: Type.Integer({ minimum: 1, maximum: 8640000000000000 }),
                commandHash: Type.String({ pattern: "^[a-f0-9]{64}$" }),
            },
            { additionalProperties: false },
        ),
        epoch,
        leaseId: uuid,
        command: Type.Object(
            {
                name: Type.String(), arguments: Type.Object({}),
                imageLimits: Type.Optional(Type.Object({
                    maxWidth: Type.Integer({ minimum: 1, maximum: DEFAULT_IMAGE_LIMITS.maxWidth }),
                    maxHeight: Type.Integer({ minimum: 1, maximum: DEFAULT_IMAGE_LIMITS.maxHeight }),
                    maxBytes: Type.Integer({ minimum: 1, maximum: DEFAULT_IMAGE_LIMITS.maxBytes }),
                }, { additionalProperties: false })),
            },
            { additionalProperties: false },
        ),
    },
    { additionalProperties: false },
);

export function isToolRequest(value: unknown): value is ToolRequest {
    if (!Value.Check(envelope, value)) return false;
    const { command, address } = value;
    if (command.imageLimits && command.name !== "read") return false;
    if (command.name.startsWith("mcp__"))
        return /^mcp__[a-z][a-z0-9_]{0,19}_[0-9a-f]{20}__\w+$/.test(command.name) &&
            command.name.length <= 64 && address.deadline <= Date.now() + 80000 &&
            Buffer.byteLength(JSON.stringify(command)) <= 80000;
    if (command.name === "skill") {
        try {
            const { action } = skillRequest(command.arguments);
            return (
                (action === "install" || action === "remove") && address.deadline <= Date.now() + 120000 + 5000
            );
        } catch {
            return false;
        }
    }
    return (
        address.deadline <= Date.now() + 720000 &&
        names.some((name) => name === command.name && Value.Check(parameters[name], command.arguments)) &&
        Buffer.byteLength(JSON.stringify(command)) <= 80000
    );
}

export function sandboxTools(jobs: SessionJobs, transport: WorkspaceTransport) {
    const channel = workspaceChannel(transport);
    return defineExtension({
        name: "pma-workspace",
        tools: names.map((name) =>
            defineTool({
                name,
                description: descriptions[name],
                parameters: parameters[name],
                outputLimits: { retain: name === "bash" ? "tail" : "head" },
                replay: "safe",
                async execute(args, api, ctx) {
                    const command: ToolCommand = { name, arguments: args };
                    if (name === "read") {
                        const ref = (await api.agent(ctx)).model;
                        const limits = imageLimits(ref && api.models.getModel(ref.provider, ref.modelId));
                        command.imageLimits = {
                            maxWidth: Math.min(limits.maxWidth, DEFAULT_IMAGE_LIMITS.maxWidth),
                            maxHeight: Math.min(limits.maxHeight, DEFAULT_IMAGE_LIMITS.maxHeight),
                            maxBytes: Math.min(limits.maxBytes, DEFAULT_IMAGE_LIMITS.maxBytes),
                        };
                    }
                    if (Buffer.byteLength(JSON.stringify(command)) > 80000)
                        return {
                            output: [
                                {
                                    type: "text" as const,
                                    text: "Tool input exceeds 80,000 bytes. Use smaller edits.",
                                },
                            ],
                            isError: true,
                        };
                    const seconds = "timeout" in args ? Number(args.timeout ?? 120) : 120;
                    return jobs.workspace(api, ctx, (seconds + 60) * 1000, command, channel);
                },
            }),
        ),
    });
}
