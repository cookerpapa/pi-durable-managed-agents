import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { Pool } from "pg";
import { fauxAssistantMessage, fauxToolCall } from "@earendil-works/pi-ai/providers/faux";
import type { AssistantMessage } from "@earendil-works/pi-ai";
import { InboxDoc } from "@earendil-works/pi-durable";
import { createUserMailbox, migratePostgres } from "../src/index.ts";
import { context, openHarness, openTarget, type Target } from "./fixtures/harness.ts";

const connectionString = process.env.PMA_TEST_DATABASE_URL;

function deferredAnswer() {
    let resolve!: (answer: AssistantMessage) => void;
    const promise = new Promise<AssistantMessage>((done) => { resolve = done; });
    return { promise, resolve };
}

for (const kind of ["sqlite", "postgres"] as const) {
    describe.skipIf(kind === "postgres" && !connectionString)(`user mailbox on ${kind}`, () => {
        let pool: Pool | undefined;
        let directory: string;

        beforeAll(async () => {
            directory = await mkdtemp(join(tmpdir(), "pma-user-mail-"));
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

        it("moves a queued input both ways, changes its boundary, and returns a withdrawn draft", async () => {
            const storage = await openTarget(target(), pool);
            const { harness, root, faux } = await openHarness(storage);
            const mailbox = createUserMailbox({ harness, storage, conversation: root, userId: "alice" });
            const firstResponse = deferredAnswer();
            const seenInputs: string[][] = [];
            try {
                faux.setResponses([
                    () => firstResponse.promise,
                    ...[1, 2].map(() => ({ messages }: { messages: readonly import("@earendil-works/pi-ai").Message[] }) => {
                        seenInputs.push(messages.flatMap((message) =>
                            message.role === "user" && typeof message.content === "string" ? [message.content] : [],
                        ));
                        return fauxAssistantMessage("Done");
                    }),
                ]);
                const active = await mailbox.submit({ requestId: "start", mode: "followUp", content: "Current work" }, context);
                expect((await active.status(context)).status).toBe("placed");
                const a = await mailbox.submit({ requestId: "a", mode: "followUp", content: "A" }, context);
                const b = await mailbox.submit({ requestId: "b", mode: "followUp", content: "B" }, context);
                const c = await mailbox.submit({ requestId: "c", mode: "steer", content: "Return this draft" }, context);
                expect((await mailbox.pending(context)).map((item) => item.id)).toEqual([a.id, b.id, c.id]);

                const moveUp = { id: b.id, relativeTo: a.id, position: "before" } as const;
                expect(await mailbox.move(moveUp, context)).toBe("updated");
                expect(await mailbox.move(moveUp, context)).toBe("unchanged");
                expect((await mailbox.pending(context)).map((item) => item.id)).toEqual([b.id, a.id, c.id]);
                expect(await mailbox.move({ id: b.id, relativeTo: a.id, position: "after" }, context)).toBe("updated");
                expect((await mailbox.pending(context)).map((item) => item.id)).toEqual([a.id, b.id, c.id]);

                expect(await mailbox.move({ id: a.id, relativeTo: b.id, position: "after" }, context)).toBe("updated");
                expect(await mailbox.changeMode(b.id, "steer", context)).toBe("updated");
                expect(await mailbox.withdraw(c.id, context)).toEqual({ status: "aborted", content: "Return this draft" });
                expect((await c.status(context))).toMatchObject({ status: "unanswered", reason: "aborted" });
                const document = await storage.findDocument({ kind: InboxDoc.definition.kind, scope: {
                    kind: "conversation", conversationId: root.id,
                } }, "current", context);
                const saved = await storage.document(document!.id, "current", context);
                expect(saved?.value.items).toEqual([
                    { id: b.id, mode: "steer", content: "B" },
                    { id: a.id, mode: "followUp", content: "A" },
                ]);

                firstResponse.resolve(fauxAssistantMessage(fauxToolCall("echo", { text: "tool boundary" }), {
                    stopReason: "toolUse",
                }));
                await root.waitForIdle(context);
                expect(seenInputs).toEqual([["Current work", "B"], ["Current work", "B", "A"]]);
                expect((await b.status(context)).status).toBe("done");
                expect((await a.status(context)).status).toBe("done");
                expect(await mailbox.pending(context)).toEqual([]);
            } finally {
                firstResponse.resolve(fauxAssistantMessage("Done"));
                await harness.close(context);
            }
        }, 12_000);

        it("deduplicates a user request and exposes only that user's editable inputs", async () => {
            const storage = await openTarget(target(), pool);
            const { harness, root, faux } = await openHarness(storage);
            const alice = createUserMailbox({ harness, storage, conversation: root, userId: "alice" });
            const bob = createUserMailbox({ harness, storage, conversation: root, userId: "alice:other" });
            const firstResponse = deferredAnswer();
            try {
                faux.setResponses([() => firstResponse.promise]);
                await alice.submit({ requestId: "start", mode: "steer", content: "Current work" }, context);
                const request = { requestId: "queued", mode: "followUp" as const, content: "Alice's draft" };
                const mine = await alice.submit(request, context);
                expect((await alice.submit(request, context)).id).toBe(mine.id);
                const other = await bob.submit({ ...request, content: "Another user's draft" }, context);
                const agent = await root.submit({
                    type: "input",
                    content: "An agent's message",
                    whenBusy: "steer",
                    requestId: "send_message:17",
                }, context);
                expect(other.id).not.toBe(mine.id);
                expect(await alice.pending(context)).toEqual([{ id: mine.id, mode: "followUp", content: "Alice's draft" }]);
                expect(await alice.move({ id: mine.id, relativeTo: other.id, position: "before" }, context)).toBe("unavailable");
                expect(await alice.changeMode(other.id, "steer", context)).toBe("unavailable");
                expect(await alice.withdraw(agent.id, context)).toEqual({ status: "unavailable" });
                const separate = await harness.createConversation({ ownership: { kind: "ownerless" } }, context);
                const otherConversation = createUserMailbox({ harness, storage, conversation: separate, userId: "alice" });
                expect(await otherConversation.withdraw(mine.id, context)).toEqual({ status: "unavailable" });
                expect((await other.status(context)).status).toBe("queued");
                expect((await agent.status(context)).status).toBe("queued");
            } finally {
                firstResponse.resolve(fauxAssistantMessage("Done"));
                await harness.close(context);
            }
        }, 12_000);

        it("returns the native outcome when the input has already been adopted", async () => {
            const storage = await openTarget(target(), pool);
            const { harness, root, faux } = await openHarness(storage);
            const mailbox = createUserMailbox({ harness, storage, conversation: root, userId: "alice" });
            const firstResponse = deferredAnswer();
            try {
                faux.setResponses([() => firstResponse.promise]);
                const adopted = await mailbox.submit({ requestId: "placed", mode: "steer", content: "First message" }, context);
                const waiting = await mailbox.submit({ requestId: "queued", mode: "followUp", content: "Second message" }, context);
                expect(await mailbox.changeMode(adopted.id, "followUp", context)).toBe("not_queued");
                expect(await mailbox.move({ id: waiting.id, relativeTo: adopted.id, position: "before" }, context)).toBe("not_queued");
                expect(await mailbox.withdraw(adopted.id, context)).toEqual({ status: "already_placed" });
                expect(await mailbox.pending(context)).toEqual([{ id: waiting.id, mode: "followUp", content: "Second message" }]);
            } finally {
                firstResponse.resolve(fauxAssistantMessage("Done"));
                await harness.close(context);
            }
        }, 12_000);
    });
}
