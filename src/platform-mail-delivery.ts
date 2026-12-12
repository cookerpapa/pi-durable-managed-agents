import type { Context } from "@earendil-works/chord/context";
import {
    ConversationBusy,
    defineExtension,
    GenerationTask,
    hook,
    InboxDoc,
    LiveDoc,
    UserEntry,
    type CommitPublication,
    type Conversation,
    type ConversationId,
    type Harness,
} from "@earendil-works/pi-durable";
import { platformMailRequestId, type MailDraft, type PlatformMailbox } from "./platform-mailbox.ts";
import type { SessionLease } from "./session-leases.ts";
import type { SteerHints } from "./steer-hints.ts";

type Reservation = { id: string } & Pick<MailDraft, "mode" | "content">;

// A failed generation can leave a queued input with no run to place it.
// Re-submitting its request ID would only return the same queued receipt.
async function resumeQueued(conversation: Conversation, requestId: string, context: Context) {
    const id = conversation.id;
    return conversation.commit(async (tx) => {
        const receipt = await tx.submissionByRequest(id, requestId);
        if (receipt?.status !== "queued" || receipt.type !== "input") return;
        const live = await tx.doc(LiveDoc, id);
        if (live.run) return;
        const inbox = await tx.doc(InboxDoc, id);
        const index = inbox.items.findIndex((item) => item.id === receipt.id);
        const item = inbox.items[index];
        if (!item || item.mode === "write") throw new Error("Missing queued platform input");
        const entry = await tx.appendEntry(UserEntry, id, {
            model: [{ role: "user", content: item.content, timestamp: Date.now() }],
        });
        tx.placeSubmission(receipt.id, entry.id);
        inbox.items.splice(index, 1);
        const taskId = await tx.createTask(GenerationTask, {}, { ownership: { kind: "conversation" }, conversationId: id });
        live.run = { taskId, inputs: [receipt.id], first: entry.id, turns: 0 };
        delete live.runFailure;
        return receipt.id;
    }, context);
}

export function createPlatformMailDelivery(
    mailbox: PlatformMailbox,
    sessionId: string,
    getHarness: () => Harness,
    lease?: SessionLease,
    steerHints?: SteerHints,
    signal?: AbortSignal,
    onReservationError?: (error: unknown) => void,
    beginDelivery?: (lease: SessionLease, id: ConversationId, requestId: string) => () => void,
) {
    const reserved = new Map<ConversationId, Reservation[]>();

    function remember(id: ConversationId, mail: Reservation) {
        const queue = reserved.get(id) ?? [];
        queue.push(mail);
        reserved.set(id, queue);
    }

    function observe({ changes }: CommitPublication) {
        for (const change of changes) {
            if (change.type !== "submission" || change.value.status === "queued") continue;
            const { conversationId, requestId } = change.value;
            const queue = reserved.get(conversationId);
            if (!queue) continue;
            const index = queue.findIndex((mail) => platformMailRequestId(mail.id) === requestId);
            if (index >= 0) queue.splice(index, 1);
            if (!queue.length) reserved.delete(conversationId);
        }
    }

    async function submit(id: ConversationId, mail: Reservation, context: Context, steer = false) {
        signal?.throwIfAborted();
        const harness = getHarness();
        const conversation = await harness.conversation(id, context);
        if (!conversation) throw new Error("The target Pi Conversation is not open");
        const requestId = platformMailRequestId(mail.id);
        if (!steer && (await harness.snapshot(LiveDoc, id, context))?.run) return;
        // Projection retires a reservation in the same transaction as adoption.
        const endDelivery = lease && beginDelivery?.(lease, id, requestId);
        try {
            if (!steer && (await harness.snapshot(InboxDoc, id, context))?.items.length) {
                const resumed = await resumeQueued(conversation, requestId, context);
                if (resumed !== undefined) return resumed;
            }
            signal?.throwIfAborted();
            const submission = await conversation.submit({
                type: "input", content: mail.content, whenBusy: steer ? "steer" : "reject", requestId,
            }, context);
            return submission.id;
        } catch (error) {
            if (!steer && error instanceof ConversationBusy) return;
            throw error;
        } finally {
            endDelivery?.();
        }
    }

    async function reserve(id: ConversationId, boundary?: "steer" | "yield") {
        signal?.throwIfAborted();
        const mail = await mailbox.reserve({ sessionId, conversationId: id }, boundary, lease).catch((error) => {
            // A lost COMMIT response can leave a reservation only the next owner knows about.
            onReservationError?.(error);
            throw error;
        });
        if (mail) remember(id, mail);
        return mail;
    }

    async function deliverReserved(context: Context) {
        for (const [id, queue] of reserved) await submit(id, queue[0], context);
    }

    return {
        observe,
        deliverReserved,
        extension: defineExtension({
            name: "platform-mail",
            hooks: [hook(GenerationTask, {
                async afterTools(_assistant, _results, api, context): Promise<undefined> {
                    const id = api.conversationId;
                    const existing = reserved.get(id)?.[0];
                    const hint = steerHints?.get(id);
                    if (existing && existing.mode !== "steer") return;
                    if (!existing && steerHints && !hint) return;
                    const inbox = await api.snapshot(InboxDoc, id, context);
                    if (inbox?.items.some((item) => item.mode === "steer")) return;
                    if (existing) {
                        await submit(id, existing, context, true);
                        return;
                    }
                    const mail = await reserve(id, "steer");
                    if (mail) await submit(id, mail, context, true);
                    if (hint && !mail?.hasMore) steerHints?.clear(id, hint);
                },
                async onYield(_answer, api) {
                    if (!reserved.has(api.conversationId)) await reserve(api.conversationId, "yield");
                    return undefined;
                },
            })],
        }),
        async deliverIdle(id: ConversationId, context: Context) {
            const mail = reserved.get(id)?.[0] ?? await reserve(id);
            if (mail) return submit(id, mail, context);
        },
        async start(context: Context, busy: boolean, prepare?: () => Promise<void>) {
            signal?.throwIfAborted();
            const initial = await mailbox.reserveSession(sessionId, lease, busy);
            if (!initial.length) return false;
            for (const mail of initial) remember(mail.conversationId, mail);
            await prepare?.();
            await deliverReserved(context);
            return true;
        },
    };
}
