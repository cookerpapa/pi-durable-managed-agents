import { fork } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { Pool } from "pg";
import { fauxAssistantMessage, fauxToolCall } from "@earendil-works/pi-ai/providers/faux";
import { workspaceContext } from "../src/workspace-context.ts";
import { migratePostgres } from "../src/index.ts";
import { echoAgentOperation, context, openHarness, openTarget, type Target } from "./fixtures/harness.ts";

const connectionString = process.env.PMA_TEST_DATABASE_URL;
const fixture = fileURLToPath(new URL("./fixtures/crash-worker.ts", import.meta.url));

type CrashProgress = { text?: string; operationId?: string; details?: unknown };

async function crashWorker(target: Target, mode: "partial" | "tool" | "unsafe" | "subagent" | "send_message"): Promise<CrashProgress> {
    const child = fork(fixture, [JSON.stringify(target), mode], {
        execArgv: [],
        stdio: ["ignore", "ignore", "pipe", "ipc"],
    });
    let errorOutput = "";
    child.stderr?.setEncoding("utf8").on("data", (chunk: string) => { errorOutput += chunk; });
    const exited = once(child, "exit");
    const timeout = AbortSignal.timeout(8_000);
    try {
        return await Promise.race([
            once(child, "message", { signal: timeout }).then(([message]) => message as CrashProgress),
            exited.then(([code, signal]) => { throw new Error(`Crash worker exited early (${code ?? signal}): ${errorOutput}`); }),
        ]);
    } finally {
        child.kill("SIGKILL");
        await exited;
    }
}

for (const kind of ["sqlite", "postgres"] as const) {
    describe.skipIf(kind === "postgres" && !connectionString)(`Harness on ${kind}`, () => {
        let pool: Pool | undefined;
        let directory: string;

        beforeAll(async () => {
            directory = await mkdtemp(join(tmpdir(), "pma-storage-"));
            if (kind === "postgres") {
                pool = new Pool({ connectionString });
                await migratePostgres(pool);
            }
        });

        afterAll(async () => {
            await pool?.end();
            if (directory) await rm(directory, { recursive: true });
        });

        function target(): Target {
            const id = randomUUID();
            return kind === "sqlite" ? { kind, path: join(directory, id + ".sqlite") } : { kind, sessionId: id };
        }

        it("reopens tool results and compaction and preserves the fork's original entry IDs", async () => {
            const destination = target();
            const { root, harness, faux } = await openHarness(await openTarget(destination, pool));
            let forkId: import("@earendil-works/pi-durable").ConversationId;
            try {
                faux.setResponses([
                    fauxAssistantMessage(fauxToolCall("echo", { text: "tool-result" }), { stopReason: "toolUse" }),
                    fauxAssistantMessage("EARLY_ANSWER"),
                    fauxAssistantMessage("LATEST_ANSWER"),
                ]);
                const first = await root.submit({ type: "input", content: "OLD_HISTORY ".repeat(170) }, context);
                expect((await first.wait(context)).status).toBe("done");
                const before = (await root.entries({}, 100, undefined, context)).items;
                const point = before.find((entry) => entry.kind === "pi.assistant" && JSON.stringify(entry.model).includes("EARLY_ANSWER"));
                expect(point).toBeDefined();
                expect(before.some((entry) => entry.kind === "pi.tool-result" && JSON.stringify(entry.model).includes("tool-result"))).toBe(true);

                const second = await root.submit({ type: "input", content: "New context" }, context);
                expect((await second.wait(context)).status).toBe("done");
                const branch = await root.fork(point!.id, { ownership: { kind: "ownerless" } }, context);
                forkId = branch.id;
                expect((await branch.entries({}, 100, undefined, context)).items.map(({ id }) => id))
                    .toEqual(before.filter(({ id }) => id <= point!.id).map(({ id }) => id));

                faux.setResponses([fauxAssistantMessage("COMPACTED_SUMMARY")]);
                const task = await root.compact("Keep the key facts", context);
                expect((await harness.waitForTask(task, context)).state.outcome?.status).toBe("completed");
                await root.waitForIdle(context);
            } finally {
                await harness.close(context);
            }

            const reopened = await openHarness(await openTarget(destination, pool));
            try {
                const view = await reopened.root.context(context);
                expect(view.entries.some((entry) => entry.kind === "pi.compaction")).toBe(true);
                expect(JSON.stringify(view.messages)).toContain("COMPACTED_SUMMARY");
                expect(JSON.stringify(view.messages)).not.toContain("OLD_HISTORY");
                const branch = await reopened.harness.conversation(forkId, context);
                const branchView = await branch?.context(context);
                expect(JSON.stringify(branchView?.messages)).toContain("OLD_HISTORY");
                expect(JSON.stringify(branchView?.messages)).not.toContain("LATEST_ANSWER");
            } finally {
                await reopened.harness.close(context);
            }
        }, 12_000);

        it("uses the current workspace after compaction and cold reopen without re-emitting it on every input", async () => {
            const destination = target();
            const cwd = "/workspace/source";
            const a = { workspaceId: randomUUID(), cwd };
            const b = { workspaceId: randomUUID(), cwd };
            const first = await openHarness(await openTarget(destination, pool), { extensions: [workspaceContext(a)] });
            try {
                await first.root.configure({ cwd, instructions: "Custom instruction" }, context);
                first.faux.setResponses([
                    fauxAssistantMessage("early"), fauxAssistantMessage("answer"), fauxAssistantMessage("summary"),
                ]);
                for (const content of ["early context ".repeat(190), "second"]) {
                    const input = await first.root.submit({ type: "input", content }, context);
                    await input.wait(context);
                }
                const task = await first.root.compact("Summarize", context);
                expect((await first.harness.waitForTask(task, context)).state.outcome?.status).toBe("completed");
                await first.root.waitForIdle(context);
                const entries = await first.root.entries({}, 100, undefined, context);
                expect(entries.items.some(item => item.kind === "pi.compaction")).toBe(true);
                expect(entries.items.filter(item => item.kind === "pi.system")).toHaveLength(1);
            } finally {
                await first.harness.close(context);
            }

            const next = await openHarness(await openTarget(destination, pool), { extensions: [workspaceContext(b)] });
            try {
                const prompts: string[] = [];
                next.faux.setResponses(["first", "second"].map(text => ({ messages }) => {
                    prompts.push(JSON.stringify(messages.filter(m => m.role === "system")));
                    return fauxAssistantMessage(text);
                }));
                for (const content of ["continue", "next"]) {
                    const input = await next.root.submit({ type: "input", content }, context);
                    expect((await input.wait(context)).status).toBe("done");
                }
                expect(prompts).toHaveLength(2);
                for (const prompt of prompts) {
                    expect(prompt).toContain(b.workspaceId);
                    expect(prompt).not.toContain(a.workspaceId);
                    expect(prompt).toContain(cwd);
                    expect(prompt).toContain("Custom instruction");
                }
                const entries = await next.root.entries({}, 100, undefined, context);
                expect(entries.items.filter(item => item.kind === "pi.system")).toHaveLength(2);
            } finally {
                await next.harness.close(context);
            }
        });

        it("recovers a persisted half answer after a hard process stop", async () => {
            const destination = target();
            const { text } = await crashWorker(destination, "partial");
            expect(text).toContain("Visible draft.");
            const { root, harness, faux } = await openHarness(await openTarget(destination, pool));
            try {
                faux.setResponses([fauxAssistantMessage("Recovered answer")]);
                harness.resume();
                await root.waitForIdle(context);
                const entries = (await root.entries({}, 100, undefined, context)).items;
                const messages = entries.flatMap((entry) => entry.model ?? []);
                const aborted = messages.find((message) => message.role === "assistant" && message.stopReason === "aborted");
                expect(JSON.stringify(aborted)).toContain(text);
                expect(JSON.stringify(messages)).toContain("Recovered answer");
                expect(JSON.stringify((await root.context(context)).messages)).not.toContain("Visible draft.");
            } finally {
                await harness.close(context);
            }
        }, 12_000);

        it("resumes a pending tool Task using the same durable operation memo", async () => {
            const destination = target();
            const { operationId } = await crashWorker(destination, "tool");
            expect(operationId).toMatch(/^[0-9a-f-]{36}$/);
            const calls: string[] = [];
            const { root, harness, faux } = await openHarness(await openTarget(destination, pool), {
                async execute(id) {
                    calls.push(id);
                    return "Recovered tool " + id;
                },
            });
            try {
                faux.setResponses([fauxAssistantMessage("Used recovered result")]);
                harness.resume();
                await root.waitForIdle(context);
                expect(calls).toEqual([operationId]);
                const entries = (await root.entries({}, 100, undefined, context)).items;
                const results = entries.filter((entry) => entry.kind === "pi.tool-result");
                expect(results).toHaveLength(1);
                expect(JSON.stringify(results[0])).toContain("Recovered tool " + operationId);
            } finally {
                await harness.close(context);
            }
        }, 12_000);

        it("does not replay a call saved as unsafe even if the new registration is safe", async () => {
            const destination = target();
            expect((await crashWorker(destination, "unsafe")).operationId).toBeDefined();
            let executions = 0;
            const { root, harness, faux } = await openHarness(await openTarget(destination, pool), {
                execute: async () => { executions++; return "duplicate"; },
            });
            try {
                faux.setResponses([fauxAssistantMessage("The outcome is unknown")]);
                harness.resume();
                await root.waitForIdle(context);
                expect(executions).toBe(0);
                const results = (await root.entries({}, 100, undefined, context)).items.filter(e => e.kind === "pi.tool-result");
                expect(results).toHaveLength(1);
                expect(JSON.stringify(results[0])).toContain("interrupted");
            } finally {
                await harness.close(context);
            }
        }, 12_000);

        it.each(["subagent", "send_message"] as const)("keeps the same %s identity if killed before the Tool Result", async mode => {
            const destination = target();
            const { details } = await crashWorker(destination, mode);
            expect(details).toBeDefined();
            const storage = await openTarget(destination, pool);
            const { harness, root, faux } = await openHarness(storage, { subagents: echoAgentOperation });
            try {
                faux.setResponses([fauxAssistantMessage("Recovered")]);
                harness.resume();
                await harness.waitForIdle(context);
                const entries = (await root.entries({}, 100, undefined, context)).items;
                const results = entries.filter(entry => entry.kind === "pi.tool-result");
                expect(results).toHaveLength(1);
                expect(results[0].model?.[0]).toMatchObject({ toolName: mode, details, isError: false });
                expect((await storage.scanConversations({}, 10, undefined, context)).items).toHaveLength(1);
            } finally {
                await harness.close(context);
            }
        }, 12_000);
    });
}
