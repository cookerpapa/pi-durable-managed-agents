import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { Pool } from "pg";
import { ROOT_CONVERSATION_ID, type Harness } from "@earendil-works/pi-durable";
import type { AssistantMessage } from "@earendil-works/pi-ai";
import { fauxAssistantMessage, fauxToolCall } from "@earendil-works/pi-ai/providers/faux";
import {
    createPlatformMailDelivery,
    migratePostgres,
    PlatformMailEntry,
    PlatformMailbox,
    platformMailRequestId,
    PostgresStorage,
    type MailTarget,
    type UserMailMode,
} from "../src/index.ts";
import { context, openHarness } from "./fixtures/harness.ts";
import { MailHints } from "../src/mail-hints.ts";

const connectionString = process.env.PMA_TEST_DATABASE_URL;

function target(): Required<MailTarget> {
    return { sessionId: randomUUID(), conversationId: ROOT_CONVERSATION_ID };
}

function user(requestKey: string, content: string, mode: UserMailMode = "followUp") {
    return { source: "user" as const, senderId: "alice", requestKey, mode, content };
}

describe.skipIf(!connectionString)("platform mail admission", () => {
    let pool: Pool;
    let mailbox: PlatformMailbox;

    beforeAll(async () => {
        pool = new Pool({ connectionString });
        await migratePostgres(pool);
        mailbox = new PlatformMailbox(pool);
    });
    afterAll(() => pool?.end());

    async function openWorker(address: MailTarget, hints?: MailHints) {
        const storage = await PostgresStorage.open(pool, address.sessionId);
        let harness: Harness;
        const delivery = createPlatformMailDelivery(mailbox, address.sessionId, () => harness, undefined, hints);
        const opened = await openHarness(storage, { extensions: [delivery.extension] });
        harness = opened.harness;
        harness.observeCommits({ advance: delivery.observe, end() {} });
        return { ...opened, storage, delivery };
    }

    it("binds request keys to the input, independent of later edits and withdrawal", async () => {
        const address = target();
        const draft = user("same", "original");
        const saved = await mailbox.accept(address, draft);
        await mailbox.changeUserMode(address, "alice", saved.id, "steer");
        expect(await mailbox.accept(address, draft)).toMatchObject({ id: saved.id, mode: "steer" });
        await expect(mailbox.accept(address, { ...draft, content: "replacement" })).rejects.toMatchObject({ code: "PMA04" });
        await mailbox.withdrawUser(address, "alice", saved.id);
        expect(await mailbox.accept(address, draft)).toMatchObject({ id: saved.id, state: "withdrawn" });
        await expect(mailbox.accept(address, { ...draft, content: "replacement" })).rejects.toMatchObject({ code: "PMA04" });
        expect(await mailbox.pendingUser(address, "alice")).toEqual([]);
    });

    it("serializes conflicting retries on the Session even before a Worker exists", async () => {
        const session = { sessionId: randomUUID() };
        const results = await Promise.allSettled(["one", "two"].map(text => mailbox.accept(session, user("key", text))));
        expect(results.filter(r => r.status === "fulfilled")).toHaveLength(1);
        expect(results.find(r => r.status === "rejected")).toMatchObject({ reason: { code: "PMA04" } });
        expect(await mailbox.pendingUser(session, "alice")).toHaveLength(1);
    });

    it("accepts, edits and dispatches mail even if no Pi Session existed when it arrived", async () => {
        const address = target();
        const [a, repeated] = await Promise.all([
            mailbox.accept(address, user("a", "Original first")),
            mailbox.accept(address, user("a", "Original first")),
        ]);
        expect(repeated.id).toBe(a.id);
        const b = await mailbox.accept(address, user("b", "Reordered first"));
        const c = await mailbox.accept(address, user("c", "Restore my draft"));
        expect((await pool.query("SELECT 1 FROM pi_durable.sessions WHERE session_id=$1", [address.sessionId])).rowCount).toBe(0);
        expect((await mailbox.status(address, a.id))?.state).toBe("pending");
        expect(await mailbox.moveUser(address, "alice", { id: b.id, relativeTo: a.id, position: "before" })).toBe("updated");
        expect(await mailbox.changeUserMode(address, "alice", b.id, "steer")).toBe("updated");
        expect(await mailbox.withdrawUser(address, "alice", c.id)).toEqual({ status: "withdrawn", content: "Restore my draft" });
        expect((await mailbox.pendingUser(address, "alice")).map((item) => item.id)).toEqual([b.id, a.id]);
        expect((await mailbox.status(address, b.id))?.entryId).toBeUndefined();

        const { root, harness, faux, delivery } = await openWorker(address);
        try {
            const inputs: string[][] = [];
            faux.setResponses([0, 1].map(() => ({ messages }) => {
                inputs.push(messages.flatMap((msg) => msg.role === "user" && typeof msg.content === "string" ? [msg.content] : []));
                return fauxAssistantMessage("Done");
            }));
            const delivered = await delivery.deliverIdle(root.id, context);
            const first = await mailbox.status(address, b.id);
            expect(first).toMatchObject({ state: "handed_off", submissionId: delivered, mode: "steer" });
            expect(first?.entryId).toBeTypeOf("number");
            await root.waitForIdle(context);
            expect(await mailbox.status(address, a.id)).toMatchObject({ state: "sending", submissionId: undefined });
            await delivery.deliverReserved(context);
            await root.waitForIdle(context);
            expect((await mailbox.status(address, a.id))?.entryId).toBeTypeOf("number");
            expect((await mailbox.pendingUser(address, "alice"))).toEqual([]);
            expect(inputs).toEqual([["Reordered first"], ["Reordered first", "Original first"]]);
        } finally {
            await harness.close(context);
        }
    });

    it("matches identical inputs to their own delivery IDs as each leaves the pending view", async () => {
        const address = target();
        const first = await mailbox.accept(address, user("one", "same"));
        const second = await mailbox.accept(address, user("two", "same"));
        expect(second.id).not.toBe(first.id);
        const { root, harness, delivery, faux } = await openWorker(address);
        const pending = async () => (await mailbox.pendingUser(address, "alice")).map(m => m.id);
        const adopted = async () => (await root.entries({ order: "ascending" }, 50, undefined, context)).items
            .filter(PlatformMailEntry.is).map(e => e.data.messageId);
        let release!: (answer: AssistantMessage) => void;
        const held = new Promise<AssistantMessage>(resolve => { release = resolve; });
        try {
            faux.setResponses([() => held, fauxAssistantMessage("ok")]);
            expect(await pending()).toEqual([first.id, second.id]);
            await delivery.deliverIdle(root.id, context);
            expect(await mailbox.status(address, first.id)).toMatchObject({ submissionStatus: "placed" });
            expect(await pending()).toEqual([second.id]);
            expect(await adopted()).toEqual([first.id]);
            release(fauxAssistantMessage("ok"));
            await root.waitForIdle(context);
            await delivery.deliverReserved(context);
            await root.waitForIdle(context);
            expect(await pending()).toEqual([]);
            expect(await adopted()).toEqual([first.id, second.id]);
            const inputs = (await root.context(context)).messages.filter(m => m.role === "user");
            expect(inputs).toEqual([first, second].map(() => ({ role: "user", content: "same", timestamp: expect.any(Number) })));
        } finally {
            release(fauxAssistantMessage("ok"));
            await harness.close(context);
        }
    });

    it("hands steer and follow-up to the right native boundary and drops adopted mail from the pending view", async () => {
        const address = target();
        const { root, harness, faux, delivery } = await openWorker(address);
        let release!: (answer: AssistantMessage) => void;
        const first = new Promise<AssistantMessage>((resolve) => { release = resolve; });
        const requestInputs: string[][] = [];
        try {
            faux.setResponses([
                () => first,
                ...[1, 2].map(() => ({ messages }: { messages: readonly import("@earendil-works/pi-ai").Message[] }) => {
                    requestInputs.push(messages.flatMap((msg) => msg.role === "user" && typeof msg.content === "string" ? [msg.content] : []));
                    return fauxAssistantMessage("Done");
                }),
            ]);
            await root.submit({ type: "input", content: "Current work" }, context);
            const a = await mailbox.accept(address, user("a", "FOLLOW_UP"));
            const b = await mailbox.accept(address, user("b", "STEER", "steer"));
            expect((await mailbox.pendingUser(address, "alice")).map(({ id, state, entryId }) => [id, state, entryId]))
                .toEqual([[a.id, "pending", undefined], [b.id, "pending", undefined]]);
            release(fauxAssistantMessage(fauxToolCall("echo", { text: "running tool" }), { stopReason: "toolUse" }));
            await root.waitForIdle(context);
            expect(await mailbox.status(address, b.id)).toMatchObject({ submissionStatus: "done" });
            expect(await mailbox.status(address, a.id)).toMatchObject({ state: "sending", submissionId: undefined });
            await delivery.deliverReserved(context);
            await root.waitForIdle(context);
            expect(requestInputs).toEqual([["Current work", "STEER"], ["Current work", "STEER", "FOLLOW_UP"]]);
            expect((await mailbox.status(address, b.id))?.entryId).toBeTypeOf("number");
            expect((await mailbox.status(address, a.id))?.entryId).toBeTypeOf("number");
            expect(await mailbox.pendingUser(address, "alice")).toEqual([]);
        } finally {
            release(fauxAssistantMessage("Done"));
            await harness.close(context);
        }
    });

    it("rechecks a late follow-up when its recipient finishes and a sibling stays busy", async () => {
        const address = target();
        const hints = new MailHints();
        const { root, harness, faux, delivery } = await openWorker(address, hints);
        const model = faux.getModel();
        const sibling = await harness.createConversation({
            ownership: { kind: "ownerless" }, agent: { model: { provider: model.provider, modelId: model.id } },
        }, context);
        let release!: (message: AssistantMessage) => void;
        const held = new Promise<AssistantMessage>(resolve => { release = resolve; });
        const started = vi.fn(() => held);
        faux.setResponses([started, fauxAssistantMessage("First answer"), fauxAssistantMessage("Second answer")]);
        const original = mailbox.reserveBatch.bind(mailbox);
        let late: string | undefined;
        const reserve = vi.spyOn(mailbox, "reserveBatch").mockImplementation(async (...args) => {
            const batch = await original(...args);
            if (args[0].conversationId === root.id && args[1] === "yield" && !late) {
                late = (await mailbox.accept(address, user("late", "arrived after yield"))).id;
                hints.mark(root.id);
                await delivery.deliverNotified(context);
            }
            return batch;
        });
        try {
            await sibling.submit({ type: "input", content: "Long sibling run" }, context);
            await expect.poll(() => started.mock.calls.length).toBe(1);
            await root.submit({ type: "input", content: "First" }, context);
            await root.waitForIdle(context);
            expect(await mailbox.status(address, late!)).toMatchObject({ state: "pending" });
            await delivery.deliverNotified(context);
            await root.waitForIdle(context);
            expect(await mailbox.status(address, late!)).toMatchObject({ submissionStatus: "done" });
            expect((await harness.inspect(context)).tasks).toHaveLength(1);
        } finally {
            reserve.mockRestore();
            release(fauxAssistantMessage("Released"));
            await harness.close(context);
        }
    });

    it("skips 100 empty tool boundaries and preserves a steer arriving during selection", async () => {
        const address = target();
        const hints = new MailHints();
        const { root, harness, faux } = await openWorker(address, hints);
        const original = mailbox.reserveBatch.bind(mailbox);
        let first: string | undefined;
        let second: string | undefined;
        let third: string | undefined;
        let emptyQueries: number | undefined;
        const reserve = vi.spyOn(mailbox, "reserveBatch").mockImplementation(async (...args) => {
            const selected = await original(...args);
            if (selected[0]?.id === first && !third) {
                expect(selected.map(item => item.id)).toEqual([first, second]);
                third = (await mailbox.accept(address, user("third", "third steer", "steer"))).id;
                hints.mark(address.conversationId);
            }
            return selected;
        });
        const steerQueries = () => reserve.mock.calls.filter((args) => args[1] === "steer").length;
        const tool = (text: string) => fauxAssistantMessage(fauxToolCall("echo", { text }), { stopReason: "toolUse" });
        try {
            faux.setResponses([
                ...Array.from({ length: 100 }, (_, index) => tool("empty boundary " + index)),
                async () => {
                    emptyQueries = steerQueries();
                    first = (await mailbox.accept(address, user("first", "first steer", "steer"))).id;
                    second = (await mailbox.accept(address, user("second", "second steer", "steer"))).id;
                    hints.mark(address.conversationId);
                    return tool("first steer boundary");
                },
                tool("second steer boundary"),
                tool("third steer boundary"),
                tool("empty after all steers"),
                fauxAssistantMessage("Done"),
            ]);
            await root.submit({ type: "input", content: "Run the tool rounds" }, context);
            await root.waitForIdle(context);
            expect(emptyQueries).toBe(0);
            expect(steerQueries()).toBe(2);
            expect(await mailbox.status(address, first!)).toMatchObject({ submissionStatus: "done" });
            expect(await mailbox.status(address, second!)).toMatchObject({ submissionStatus: "done" });
            expect(await mailbox.status(address, third!)).toMatchObject({ submissionStatus: "done" });
        } finally {
            reserve.mockRestore();
            await harness.close(context);
        }
    }, 30_000);

    it("records the native receipt and platform handoff atomically", async () => {
        const address = target();
        const accepted = await mailbox.accept(address, user("send", "DELIVER_ONCE"));
        const firstWorker = await openHarness(await PostgresStorage.open(pool, address.sessionId));
        let originalId: number;
        try {
            expect((await mailbox.reserveBatch(address, "idle"))[0]?.id).toBe(accepted.id);
            expect(await mailbox.status(address, accepted.id)).toMatchObject({ state: "sending", submissionId: undefined });
            expect(await mailbox.withdrawUser(address, "alice", accepted.id)).toEqual({ status: "not_pending" });
            firstWorker.faux.setResponses([fauxAssistantMessage("Read the message")]);
            const native = await firstWorker.root.submit({
                type: "input", content: "DELIVER_ONCE", requestId: platformMailRequestId(accepted.id),
            }, context);
            originalId = native.id;
            await firstWorker.root.waitForIdle(context);
            expect(await mailbox.status(address, accepted.id)).toMatchObject({ state: "handed_off", submissionId: originalId });
            expect((await mailbox.status(address, accepted.id))?.entryId).toBeTypeOf("number");
            expect(await mailbox.pendingUser(address, "alice")).toEqual([]);
        } finally {
            await firstWorker.harness.close(context);
        }

        const worker = await openWorker(address);
        try {
            expect(await worker.delivery.deliverIdle(worker.root.id, context)).toBeUndefined();
            expect((await mailbox.status(address, accepted.id))?.state).toBe("handed_off");
            const history = await worker.root.entries({}, 50, undefined, context);
            expect(history.items.filter((entry) => entry.kind === "pi.user" && JSON.stringify(entry).includes("DELIVER_ONCE")))
                .toHaveLength(1);
        } finally {
            await worker.harness.close(context);
        }
    });

    it("accepts a scheduled occurrence once and keeps non-user mail out of the user's editable view", async () => {
        const address = target();
        const occurrence = {
            source: "schedule" as const, senderId: "daily-plan", requestKey: "2030-01-01T12:00:00Z",
            mode: "followUp" as const, content: "DAILY_REPORT",
        };
        const scheduled = await mailbox.accept(address, occurrence);
        expect((await mailbox.accept(address, occurrence)).id).toBe(scheduled.id);
        expect(await mailbox.pendingUser(address, "alice")).toEqual([]);
        expect(await mailbox.changeUserMode(address, "alice", scheduled.id, "steer")).toBe("unavailable");
        expect(await mailbox.withdrawUser(address, "alice", scheduled.id)).toEqual({ status: "unavailable" });
        const worker = await openWorker(address);
        try {
            worker.faux.setResponses([fauxAssistantMessage("Scheduled report")]);
            await worker.delivery.deliverIdle(worker.root.id, context);
            await worker.root.waitForIdle(context);
            expect(await mailbox.status(address, scheduled.id)).toMatchObject({ state: "handed_off", submissionStatus: "done" });
            expect((await worker.root.entries({}, 10, undefined, context)).items).toContainEqual(expect.objectContaining({
                kind: "pma.mail", data: { source: "schedule", senderId: "daily-plan", messageId: scheduled.id },
            }));
        } finally {
            await worker.harness.close(context);
        }
    });
});
