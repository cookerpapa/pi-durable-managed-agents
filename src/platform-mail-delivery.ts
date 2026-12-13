import type { Context } from "@earendil-works/chord/context";
import {
    ROOT_CONVERSATION_ID, configure, defineExtension, GenerationTask, hook, InboxDoc, LiveDoc, UserEntry,
    type AgentChange, type CommitPublication, type Conversation, type ConversationId, type Harness, type SubmissionId, type Tx,
} from "@earendil-works/pi-durable";
import { platformMailRequestId, type MailDraft, type MailSource, type PlatformMailbox } from "./platform-mailbox.ts";
import type { SessionLease } from "./session-leases.ts";
import type { MailHints } from "./mail-hints.ts";

type Reservation = { id: string; source: MailSource } & Pick<MailDraft, "mode" | "content">;
type Selected = Reservation & { requestId: string };

async function admitBatch(tx: Tx, recipient: Conversation, selected: Selected[], steer: boolean, change?: AgentChange) {
    const id = recipient.id;
    const live = await tx.doc(LiveDoc, id);
    if (steer !== (live.run !== undefined)) return;
    const inbox = await tx.doc(InboxDoc, id);
    if (change) await configure(tx, id, change);
    if (selected.length === 1 && !inbox.items.length) {
        const { content, requestId } = selected[0];
        return recipient.admit(tx, { type: "input", content, requestId, onAbort: selected[0].source === "user" ? "withdraw" : "keep", whenBusy: steer ? "steer" : "reject" });
    }

    // Pi allows one admit per transaction. Stage the whole selection with its public Tx primitives.
    const receipts = [];
    for (const mail of selected) receipts.push(await tx.submissionByRequest(id, mail.requestId));
    const now = Date.now();
    const inputs: SubmissionId[] = [];
    let first;
    for (const [index, mail] of selected.entries()) {
        const existing = receipts[index];
        if (existing && (existing.status !== "queued" || existing.type !== "input")) continue;
        const { requestId, content } = mail;
        if (steer) {
            if (existing) continue;
            const receipt = await tx.createSubmission({ type: "input", conversationId: id, requestId, status: "queued" });
            inbox.items.push({ id: receipt.id, mode: "steer", content, ...(mail.source === "user" ? {} : { onAbort: "keep" as const }) });
            continue;
        }
        const entry = await tx.appendEntry(UserEntry, id, {
            model: [{ role: "user", content, timestamp: now }],
        });
        first ??= entry.id;
        if (existing) {
            const at = inbox.items.findIndex(item => item.id === existing.id && item.mode !== "write");
            if (at < 0) throw new Error("Missing queued platform input");
            inbox.items.splice(at, 1);
            tx.placeSubmission(existing.id, entry.id);
            inputs.push(existing.id);
        } else {
            const receipt = await tx.createSubmission({
                type: "input", conversationId: id, requestId, status: "placed", entry: entry.id,
            });
            inputs.push(receipt.id);
        }
    }
    if (inputs.length) {
        const taskId = await tx.createTask(GenerationTask, {}, { ownership: { kind: "conversation" }, conversationId: id });
        live.run = { taskId, inputs, first, turns: 0 };
        delete live.runFailure;
    }
    return inputs[0];
}

export function createPlatformMailDelivery(
    mailbox: PlatformMailbox,
    sessionId: string,
    getHarness: () => Harness,
    lease?: SessionLease,
    hints?: MailHints,
    signal?: AbortSignal,
    onDeliveryError?: (error: unknown) => void,
    beginDelivery?: (lease: SessionLease, id: ConversationId, requestId: string) => () => void,
    settings?: (id: ConversationId) => Promise<AgentChange>,
) {
    let closed = false;
    const reserved = new Map<ConversationId, Reservation[]>();

    function remember(id: ConversationId, mail: Reservation) {
        const queue = reserved.get(id) ?? [];
        queue.push(mail);
        reserved.set(id, queue);
    }

    function observe({ changes }: CommitPublication) {
        for (const change of changes) {
            if (change.type === "task" && change.value.kind === "pi.generation" && change.value.state.status === "terminal") {
                hints?.recheck(change.value.conversationId);
            }
            if (change.type !== "submission" || change.value.status === "queued") continue;
            const { conversationId, requestId } = change.value;
            const queue = reserved.get(conversationId);
            if (!queue) continue;
            const index = queue.findIndex(mail => platformMailRequestId(mail.id) === requestId);
            if (index >= 0) queue.splice(index, 1);
            if (!queue.length) reserved.delete(conversationId);
        }
    }

    async function reserve(id: ConversationId, boundary: "steer" | "yield" | "idle") {
        signal?.throwIfAborted();
        const batch = await mailbox.reserveBatch({ sessionId, conversationId: id }, boundary, lease).catch(error => {
            onDeliveryError?.(error);
            throw error;
        });
        for (const mail of batch) remember(id, mail);
        return batch;
    }

    async function submit(id: ConversationId, batch: readonly Reservation[], context: Context, steer = false) {
        if (closed || !batch.length) return;
        signal?.throwIfAborted();
        const harness = getHarness();
        if (!steer && (await harness.snapshot(LiveDoc, id, context))?.run) return;
        const recipient = await harness.conversation(id, context);
        if (!recipient) throw new Error("Missing recipient Conversation");
        const selected = batch.map(mail => ({ ...mail, requestId: platformMailRequestId(mail.id) }));
        const change = steer ? undefined : await settings?.(id);
        const end: (() => void)[] = [];
        try {
            signal?.throwIfAborted();
            if (lease && beginDelivery) for (const mail of selected) end.push(beginDelivery(lease, id, mail.requestId));
            if (closed) return;
            return await recipient.commit(tx => closed ? Promise.resolve(undefined) : admitBatch(tx, recipient, selected, steer, change), context);
        } finally {
            for (const finish of end) finish();
        }
    }

    async function deliverIdle(id: ConversationId, context: Context) {
        if ((await getHarness().snapshot(LiveDoc, id, context))?.run) return;
        return submit(id, reserved.get(id) ?? await reserve(id, "idle"), context);
    }

    async function deliverReserved(context: Context) {
        for (const [id, queue] of [...reserved]) await submit(id, queue, context);
    }

    return {
        observe, deliverIdle, deliverReserved,
        async continueRun(turnId: string, context: Context) {
            const root = await getHarness().root(context);
            const change = await settings?.(root.id);
            const requestId = "platform-continue:" + turnId;
            signal?.throwIfAborted();
            if (closed) return false;
            return root.commit(async tx => {
                if (closed || await tx.submissionByRequest(root.id, requestId)) return false;
                if ((await tx.doc(LiveDoc, root.id)).runFailure?.reason !== "aborted") return false;
                if (change) await configure(tx, root.id, change);
                if (closed) return false;
                await root.admit(tx, { type: "continue", requestId });
                return true;
            }, context);
        },
        close() { closed = true; },
        get hasReservations() { return reserved.size > 0; },
        async deliverNotified(context: Context) {
            if (!hints) return;
            for (const id of hints.takeIdleChecks()) {
                const h = getHarness();
                if (id !== ROOT_CONVERSATION_ID || reserved.has(id) || (await h.snapshot(LiveDoc, id, context))?.run) continue;
                if (!(await h.inspect(context)).tasks.length) return;
                await submit(id, await reserve(id, "idle"), context);
            }
        },
        extension: defineExtension({
            name: "platform-mail",
            hooks: [hook(GenerationTask, {
                async afterTools(_assistant, _results, api, context): Promise<undefined> {
                    if (closed || api.conversationId !== ROOT_CONVERSATION_ID) return;
                    const id = api.conversationId;
                    const hint = hints?.get(id);
                    const held = reserved.get(id);
                    if (!held && hints && !hint) return;
                    const batch = held ? held.filter(m => m.mode === "steer") : await reserve(id, "steer");
                    await submit(id, batch, context, true).catch(error => {
                        onDeliveryError?.(error);
                        throw error;
                    });
                    if (hint) hints?.clear(id, hint);
                },
                async onYield(_answer, api): Promise<undefined> {
                    if (closed || api.conversationId !== ROOT_CONVERSATION_ID) return;
                    const id = api.conversationId;
                    if (reserved.has(id)) return;
                    const hint = hints?.get(id);
                    await reserve(id, "yield");
                    if (hint) hints?.clear(id, hint);
                },
            })],
        }),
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
