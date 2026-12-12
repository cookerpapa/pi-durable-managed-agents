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
import type { ConversationId } from "@earendil-works/pi-durable";
import { migratePostgres } from "../src/index.ts";
import { context, openHarness, openTarget, type Target } from "./fixtures/harness.ts";

const connectionString = process.env.PMA_TEST_DATABASE_URL;
const fixture = fileURLToPath(new URL("./fixtures/crash-worker.ts", import.meta.url));

type CrashProgress = { text?: string; operationId?: string; childId?: number; submissionId?: number };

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

        it.each(["branch", "fresh"] as const)("delegates using %s context", async (mode) => {
            const storage = await openTarget(target(), pool);
            const { harness, root, faux } = await openHarness(storage, { subagents: true });
            let childContext = "";
            let parentResult = "";
            try {
                faux.setResponses([
                    async () => {
                        // A write during the parent's request belongs to the parent after the fork point.
                        await root.commit((tx) => tx.appendEntry(root.id, {
                            kind: "test.later",
                            model: [{ role: "user", content: "LATE_PARENT_MARKER", timestamp: Date.now() }],
                        }), context);
                        return fauxAssistantMessage(fauxToolCall("subagent", {
                            task: "Inspect the example",
                            context: mode,
                        }), { stopReason: "toolUse" });
                    },
                    (request) => {
                        childContext = JSON.stringify(request.messages);
                        return fauxAssistantMessage("CHILD_FINAL_ANSWER");
                    },
                    (request) => {
                        parentResult = JSON.stringify(request.messages.filter((message) => message.role === "toolResult"));
                        return fauxAssistantMessage("PARENT_FINAL_ANSWER");
                    },
                ]);
                const input = await root.submit({ type: "input", content: "PARENT_HISTORY_MARKER" }, context);
                expect((await input.wait(context)).status).toBe("done");
                expect(childContext).toContain("Inspect the example");
                expect(childContext).toContain("Your assignment is in your latest user message");
                expect(childContext).not.toContain("LATE_PARENT_MARKER");
                expect(childContext.includes("PARENT_HISTORY_MARKER")).toBe(mode === "branch");
                expect(parentResult).toContain("CHILD_FINAL_ANSWER");
                const children = await storage.scanConversations({ ownerConversationId: root.id }, 2, undefined, context);
                expect(children.items).toHaveLength(1);
                expect(children.items[0]?.parent?.conversationId).toBe(mode === "branch" ? root.id : undefined);
            } finally {
                await harness.close(context);
            }
        }, 12_000);

        it("reuses a branch and its submission when the Harness dies while the child is running", async () => {
            const destination = target();
            const progress = await crashWorker(destination, "subagent");
            expect(progress.childId).toBeTypeOf("number");
            expect(progress.submissionId).toBeTypeOf("number");
            const storage = await openTarget(destination, pool);
            const { harness, root, faux } = await openHarness(storage, { subagents: true });
            try {
                faux.setResponses([
                    fauxAssistantMessage("ORIGINAL_CHILD_FINISHED"),
                    fauxAssistantMessage("PARENT_RESUMED"),
                ]);
                harness.resume();
                await root.waitForIdle(context);
                const children = await storage.scanConversations({ ownerConversationId: root.id }, 10, undefined, context);
                expect(children.items.map((child) => child.id)).toEqual([progress.childId]);
                const inputs = await storage.scanSubmissions({
                    conversationId: progress.childId as ConversationId,
                }, 10, undefined, context);
                expect(inputs.items.map((input) => [input.id, input.status])).toEqual([[progress.submissionId, "done"]]);
                const entries = (await root.entries({}, 100, undefined, context)).items;
                expect(JSON.stringify(entries.filter((entry) => entry.kind === "pi.tool-result"))).toContain("ORIGINAL_CHILD_FINISHED");
                expect(JSON.stringify(entries)).toContain("PARENT_RESUMED");
            } finally {
                await harness.close(context);
            }
        }, 12_000);

        it("lets a child delegate under its own Conversation", async () => {
            const storage = await openTarget(target(), pool);
            const { harness, root, faux } = await openHarness(storage, { subagents: true });
            const subagentCall = (task: string, mode: string) =>
                fauxAssistantMessage(fauxToolCall("subagent", { task, context: mode }), { stopReason: "toolUse" });
            try {
                faux.setResponses([
                    subagentCall("Parent's assignment", "branch"),
                    subagentCall("Child's assignment", "fresh"),
                    fauxAssistantMessage("GRANDCHILD_FINISHED"),
                    fauxAssistantMessage("CHILD_FINISHED"),
                    fauxAssistantMessage("ROOT_FINISHED"),
                ]);
                const input = await root.submit({ type: "input", content: "Delegate twice" }, context);
                expect((await input.wait(context)).status).toBe("done");
                const children = await storage.scanConversations({ ownerConversationId: root.id }, 2, undefined, context);
                expect(children.items).toHaveLength(1);
                const child = children.items[0];
                const grandchildren = await storage.scanConversations({ ownerConversationId: child.id }, 2, undefined, context);
                expect(grandchildren.items).toHaveLength(1);
                const grandchild = grandchildren.items[0];
                expect(grandchild.parent).toBeUndefined();
                const childHistory = await storage.scanEntries({ conversationId: child.id }, 50, undefined, context);
                expect(JSON.stringify(childHistory.items.filter((entry) => entry.kind === "pi.tool-result")))
                    .toContain("GRANDCHILD_FINISHED");
            } finally {
                await harness.close(context);
            }
        }, 12_000);

        it.each(["steer", "followUp"] as const)(
            "admits a child's %s while its parent is waiting for the child",
            async (mode) => {
                const storage = await openTarget(target(), pool);
                const { harness, root, faux } = await openHarness(storage, { subagents: true });
                let parentSawUpdate = false;
                let followUpSawUpdate = false;
                let queuedWhileChildWasWorking = false;
                try {
                    faux.setResponses([
                        fauxAssistantMessage(fauxToolCall("subagent", {
                            task: "Send an update and finish",
                            context: "fresh",
                        }), { stopReason: "toolUse" }),
                        fauxAssistantMessage(fauxToolCall("send_message", {
                            target: "parent",
                            mode,
                            message: "CHILD_UPDATE",
                        }), { stopReason: "toolUse" }),
                        async (request) => {
                            expect(JSON.stringify(request.messages)).toContain("Message accepted by conversation");
                            const queued = await storage.scanSubmissions({
                                conversationId: root.id,
                                status: "queued",
                            }, 5, undefined, context);
                            queuedWhileChildWasWorking = queued.items.some((item) => item.requestId?.startsWith("send_message:"));
                            return fauxAssistantMessage("CHILD_FINISHED_SENDING");
                        },
                        (request) => {
                            parentSawUpdate = JSON.stringify(request.messages).includes("CHILD_UPDATE");
                            return fauxAssistantMessage("PARENT_FIRST_ANSWER");
                        },
                        (request) => {
                            followUpSawUpdate = JSON.stringify(request.messages).includes("CHILD_UPDATE");
                            return fauxAssistantMessage("PARENT_FOLLOW_UP_ANSWER");
                        },
                    ]);
                    const started = await root.submit({ type: "input", content: "Coordinate with a child" }, context);
                    expect((await started.wait(context)).status).toBe("done");
                    await root.waitForIdle(context);
                    expect(queuedWhileChildWasWorking).toBe(true);
                    expect(parentSawUpdate).toBe(mode === "steer");
                    expect(followUpSawUpdate).toBe(mode === "followUp");
                    const history = (await root.entries({}, 50, undefined, context)).items;
                    const messages = history.filter((entry) => entry.kind === "pi.user"
                        && JSON.stringify(entry.model).includes("CHILD_UPDATE"));
                    expect(messages).toHaveLength(1);
                    expect(JSON.stringify(messages[0])).toContain("Message from agent conversation");
                    expect(history.some((entry) => entry.kind === "pi.tool-result"
                        && JSON.stringify(entry.model).includes("Answer from subagent conversation"))).toBe(true);
                } finally {
                    await harness.close(context);
                }
            },
            12_000,
        );

        it("starts an idle target identified by its Conversation ID", async () => {
            const storage = await openTarget(target(), pool);
            const { harness, root, faux } = await openHarness(storage, { subagents: true });
            try {
                const receiver = await harness.createConversation({
                    ownership: { kind: "ownerless" },
                    agent: { model: { provider: faux.getModel().provider, modelId: faux.getModel().id } },
                }, context);
                const answer = (request: { messages: readonly import("@earendil-works/pi-ai").Message[] }) =>
                    fauxAssistantMessage(JSON.stringify(request.messages).includes("IDLE_TARGET_MESSAGE")
                        && !request.messages.some((message) => message.role === "toolResult")
                        ? "RECEIVER_RESPONDED"
                        : "SENDER_RESPONDED");
                faux.setResponses([
                    fauxAssistantMessage(fauxToolCall("send_message", {
                        target: receiver.id,
                        mode: "followUp",
                        message: "IDLE_TARGET_MESSAGE",
                    }), { stopReason: "toolUse" }),
                    answer,
                    answer,
                ]);
                const sent = await root.submit({ type: "input", content: "Send by Conversation ID" }, context);
                expect((await sent.wait(context)).status).toBe("done");
                await receiver.waitForIdle(context);
                const transcript = (await receiver.entries({}, 50, undefined, context)).items;
                expect(JSON.stringify(transcript)).toContain("RECEIVER_RESPONDED");
                const deliveries = await storage.scanSubmissions({ conversationId: receiver.id }, 5, undefined, context);
                expect(deliveries.items.map((item) => item.status)).toEqual(["done"]);
            } finally {
                await harness.close(context);
            }
        }, 12_000);

        it("does not send a second message when the sender dies before recording its receipt", async () => {
            const destination = target();
            const progress = await crashWorker(destination, "send_message");
            expect(progress.submissionId).toBeTypeOf("number");
            const storage = await openTarget(destination, pool);
            const { harness, root, faux } = await openHarness(storage, { subagents: true });
            try {
                faux.setResponses([
                    fauxAssistantMessage("RECOVERED_CHILD_FINISHED"),
                    fauxAssistantMessage("RECOVERED_PARENT_RECEIVED"),
                ]);
                harness.resume();
                await root.waitForIdle(context);
                const submissions = await storage.scanSubmissions({ conversationId: root.id }, 10, undefined, context);
                const deliveries = submissions.items.filter((item) => item.requestId?.startsWith("send_message:"));
                expect(deliveries.map(({ id, status }) => [id, status])).toEqual([[progress.submissionId, "done"]]);
                const history = (await root.entries({}, 100, undefined, context)).items;
                expect(history.filter((entry) => entry.kind === "pi.user"
                    && JSON.stringify(entry.model).includes("MESSAGE_SURVIVES_CRASH"))).toHaveLength(1);
                expect(JSON.stringify(history)).toContain("RECOVERED_PARENT_RECEIVED");
            } finally {
                await harness.close(context);
            }
        }, 12_000);
    });
}
